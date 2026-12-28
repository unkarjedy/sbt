/*
 * sbt
 * Copyright 2023, Scala center
 * Copyright 2011 - 2022, Lightbend, Inc.
 * Copyright 2008 - 2010, Mark Harrah
 * Licensed under Apache License 2.0 (see LICENSE)
 */

package sbt.internal.util

import java.io.InputStream
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.atomic.{ AtomicBoolean, AtomicReference }
import org.jline.utils.ClosedException
import org.jline.terminal.{ Terminal => JTerminal }
import org.scalatest.funsuite.AnyFunSuite

/** Exercises the real JLine adapter with controlled input and wrapper lifetimes.
 * Closing one wrapper must affect its own active read and leave unrelated owners usable.
 */
class JLineInputSpec extends AnyFunSuite {
  private def withReader[A](input: InputStream)(body: (InputTestFixture, JTerminal) => A): A = {
    val fixture = new InputTestFixture
    val terminal = JLine3.wrapTerminal(new Terminal.DefaultTerminal {
      override def inputStream: InputStream = input
    })
    try body(fixture, terminal)
    finally {
      terminal.close()
      fixture.close()
    }
  }

  for (text <- List("i", "ä", "😂")) {
    test(s"completed $text survives interruption and retry on the live reader") {
      val bytes = (text + "q").getBytes(UTF_8).map(_ & 0xff)
      val length = text.getBytes(UTF_8).length
      withReader(new InputStream {
        private var position = 0
        override def read(): Int = {
          val result = if (position < bytes.length) bytes(position) else -1
          position += 1
          if (position == length) Thread.currentThread().interrupt()
          result
        }
      }) { (f, term) =>
        f.run {
          intercept[InterruptedException](term.reader().read())
          assert(term.reader().read() == text.codePointAt(0))
          assert(term.reader().read() == 'q'.toInt)
        }
      }
    }
  }

  for ((text, interruptedAt) <- List(("ä", 1), ("😂", 1), ("😂", 3))) {
    test(s"partial $text survives interruption at byte $interruptedAt") {
      val bytes = (text + "q").getBytes(UTF_8).map(_ & 0xff)
      withReader(new InputStream {
        private var position = 0
        private var interrupted = false
        override def read(): Int = {
          if (!interrupted && position == interruptedAt) {
            interrupted = true
            throw new InterruptedException
          }
          val result = if (position < bytes.length) bytes(position) else -1
          position += 1
          result
        }
      }) { (f, term) =>
        f.run {
          intercept[InterruptedException](term.reader().read())
          assert(term.reader().read() == text.codePointAt(0))
          assert(term.reader().read() == 'q'.toInt)
        }
      }
    }
  }

  test("closing after a completed fill does not interrupt the caller") {
    withReader(new InputStream { def read(): Int = 105 }) { (f, term) =>
      f.run {
        assert(term.reader().read() == 105)
        term.close()
        assert(!Thread.currentThread().isInterrupted)
      }
    }
  }

  test("buffered reads report interruption consistently") {
    withReader(new InputStream { def read(): Int = throw new InterruptedException }) { (f, term) =>
      f.run {
        intercept[InterruptedException](term.reader().readBuffered(new Array[Char](4), 0, 4, 0L))
      }
    }
  }

  test("closing an active fill cancels its caller and permanently closes the wrapper") {
    val fixture = new InputTestFixture
    val entered = fixture.gate()
    val release = fixture.gate()
    val sourceClosed = new AtomicBoolean
    val source = new InputStream {
      override def read(): Int = {
        entered.countDown()
        release.await()
        105
      }

      override def close(): Unit = sourceClosed.set(true)
    }
    val terminal = JLine3.wrapTerminal(new Terminal.DefaultTerminal {
      override def inputStream: InputStream = source
    })
    try {
      val caller = fixture.start(intercept[InterruptedException](terminal.reader().read()))
      fixture.await(entered)
      fixture.run(terminal.close())
      caller.result()
      fixture.run {
        intercept[ClosedException](terminal.reader().read())
        terminal.close()
        assert(!Thread.currentThread().isInterrupted)
      }
      assert(!sourceClosed.get())
    } finally {
      terminal.close()
      fixture.close()
    }
  }

  test("a second interruption cannot strand a live reader") {
    withReader(new InputStream {
      private var first = true
      override def read(): Int = {
        if (first) {
          first = false
          Thread.currentThread().interrupt()
          throw new InterruptedException
        }
        113
      }
    }) { (f, term) =>
      f.run {
        intercept[InterruptedException](term.reader().read())
        assert(Thread.interrupted()) // Observe and clear the pending second interruption.
        assert(term.reader().read() == 113)
      }
    }
  }

  test("closing an idle wrapper does not cancel another wrapper's active read") {
    val f = new InputTestFixture
    val entered = f.gate()
    val release = f.gate()
    val stream = f.stream(new InputStream {
      override def read(): Int = { entered.countDown(); release.await(); 105 }
    })
    val source = new Terminal.DefaultTerminal { override def inputStream: InputStream = stream }
    val idle = JLine3.wrapTerminal(source)
    val active = JLine3.wrapTerminal(source)
    try {
      val caller = f.start(active.reader().read())
      f.await(entered)
      idle.close()
      release.countDown()
      assert(caller.result() == 105)
    } finally {
      idle.close(); active.close(); f.close()
    }
  }

  test("closing a wrapper cancels its direct input read without closing the source") {
    val f = new InputTestFixture
    val entered = f.gate()
    val release = f.gate()
    val stream = f.stream(new InputStream {
      override def read(): Int = { entered.countDown(); release.await(); 105 }
    })
    val terminal = JLine3.wrapTerminal(new Terminal.DefaultTerminal {
      override def inputStream: InputStream = stream
    })
    try {
      val caller = f.start(intercept[ClosedException](terminal.input().read()))
      f.await(entered)
      terminal.close()
      caller.result()
      release.countDown()
      assert(f.run(stream.read()) == 105)
      f.run(intercept[ClosedException](terminal.input().read()))
    } finally {
      terminal.close(); f.close()
    }
  }

  test("closing a queued wrapper leaves another wrapper's active read alone") {
    val f = new InputTestFixture
    val entered = f.gate()
    val release = f.gate()
    val queued = f.gate()
    val queuedThread = new AtomicReference[Thread]
    val stream = f.stream(
      new InputStream {
        override def read(): Int = {
          entered.countDown()
          release.await()
          105
        }
      },
      onRead = () => if (Thread.currentThread() == queuedThread.get()) queued.countDown()
    )
    val source = new Terminal.DefaultTerminal { override def inputStream: InputStream = stream }
    val first = JLine3.wrapTerminal(source)
    val second = JLine3.wrapTerminal(source)
    try {
      val active = f.start(first.reader().read())
      f.await(entered)
      val waiting = f.start {
        queuedThread.set(Thread.currentThread())
        intercept[InterruptedException](second.reader().read())
      }
      f.await(queued)
      second.close()
      waiting.result()
      assert(active.underlying.isAlive)
      release.countDown()
      assert(active.result() == 105)
    } finally {
      first.close(); second.close(); f.close()
    }
  }

  test("repeated wrapper cancellation retires demand without closing the source") {
    val f = new InputTestFixture
    val entered = f.gate()
    val release = f.gate()
    val accepted = new AtomicReference[java.util.concurrent.CountDownLatch]
    val demand = new LinkedBlockingQueue[Unit] {
      override def put(value: Unit): Unit = {
        super.put(value)
        accepted.get().countDown()
      }
    }
    val stream = f.stream(new InputStream {
      override def read(): Int = {
        entered.countDown()
        release.await()
        105
      }
    }, demand = demand)
    val source = new Terminal.DefaultTerminal { override def inputStream: InputStream = stream }
    try {
      for (i <- 1 to 5) {
        accepted.set(f.gate())
        val wrapper = JLine3.wrapTerminal(source)
        try {
          val caller = f.start(intercept[InterruptedException](wrapper.reader().read()))
          f.await(accepted.get())
          if (i == 1) f.await(entered)
          wrapper.close()
          caller.result()
          assert(demand.isEmpty)
        } finally wrapper.close()
      }

      release.countDown()
      assert(f.run(stream.read()) == 105)
    } finally f.close()
  }
}
