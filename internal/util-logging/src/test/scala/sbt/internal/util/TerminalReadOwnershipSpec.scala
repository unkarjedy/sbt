/*
 * sbt
 * Copyright 2023, Scala center
 * Copyright 2011 - 2022, Lightbend, Inc.
 * Copyright 2008 - 2010, Mark Harrah
 * Licensed under Apache License 2.0 (see LICENSE)
 */

package sbt.internal.util

import java.io.{ ByteArrayInputStream, InputStream }
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.atomic.{ AtomicInteger, AtomicReference }
import org.scalatest.funsuite.AnyFunSuite

/** Holds a source read in flight while canceling or completing serialized readers.
 * Checks that lock contention stays cancelable and abandoned demand cannot accumulate.
 */
class TerminalReadOwnershipSpec extends AnyFunSuite {
  private def withFixture[A](body: InputTestFixture => A): A = {
    val fixture = new InputTestFixture
    try body(fixture)
    finally fixture.close()
  }

  test("interrupting a queued reader does not wait for or cancel the active reader") {
    withFixture { f =>
      val entered = f.gate()
      val release = f.gate()
      val queued = f.gate()
      val stream = f.stream(new InputStream {
        override def read(): Int = {
          entered.countDown()
          release.await()
          105
        }
      })

      val active = f.start(stream.read())
      f.await(entered)
      val waiting = f.start {
        queued.countDown()
        intercept[InterruptedException](stream.read())
      }
      f.await(queued)
      waiting.underlying.interrupt()
      waiting.result()
      assert(active.underlying.isAlive)
      release.countDown()
      assert(active.result() == 105)
    }
  }

  test("a canceled contended read leaves buffered input for a live reader") {
    withFixture { f =>
      val delivering = f.gate()
      val release = f.gate()
      val stream = f.stream(new ByteArrayInputStream(Array.emptyByteArray))
      stream.write(105, 113)
      val result = new LinkedBlockingQueue[Integer] {
        override def add(value: Integer): Boolean = {
          delivering.countDown()
          release.await()
          super.add(value)
        }
      }

      val active = f.start(stream.read(result))
      f.await(delivering)
      f.run {
        Thread.currentThread().interrupt()
        intercept[InterruptedException](stream.read())
      }
      release.countDown()
      active.result()
      assert(result.poll() == Integer.valueOf(105))
      assert(f.run(stream.read()) == 113)
    }
  }

  test("interrupted reads retire their unclaimed source demand") {
    withFixture { f =>
      val entered = f.gate()
      val release = f.gate()
      val admitted = new AtomicReference[java.util.concurrent.CountDownLatch]
      val demand = new LinkedBlockingQueue[Unit] {
        override def put(value: Unit): Unit = {
          super.put(value)
          admitted.get().countDown()
        }
      }
      val stream = f.stream(new InputStream {
        override def read(): Int = {
          entered.countDown()
          release.await()
          105
        }
      }, demand = demand)

      for (i <- 1 to 5) {
        val accepted = f.gate()
        admitted.set(accepted)

        val caller = f.start(intercept[InterruptedException](stream.read()))
        f.await(accepted)
        if (i == 1) f.await(entered)
        caller.underlying.interrupt()
        caller.result()
        assert(demand.isEmpty, s"Outstanding demand after cancellation $i: ${demand.size()}")
      }

      release.countDown()
      assert(f.run(stream.read()) == 105)
    }
  }

  test("a successful read retires demand when an earlier source read supplies its byte") {
    withFixture { f =>
      val entered = f.gate()
      val release = f.gate()
      val secondAdmitted = f.gate()
      val beforeNextTake = f.gate()
      val resumeNextTake = f.gate()
      val puts = new AtomicInteger
      val takes = new AtomicInteger
      val demand = new LinkedBlockingQueue[Unit] {
        override def put(value: Unit): Unit = {
          super.put(value)
          if (puts.incrementAndGet() == 2) secondAdmitted.countDown()
        }

        override def take(): Unit = {
          if (takes.incrementAndGet() == 2) {
            beforeNextTake.countDown()
            resumeNextTake.await()
          }
          super.take()
        }
      }
      val stream = f.stream(new InputStream {
        override def read(): Int = {
          entered.countDown()
          release.await()
          105
        }
      }, demand = demand)

      val first = f.start(intercept[InterruptedException](stream.read()))
      f.await(entered)
      first.underlying.interrupt()
      first.result()
      val second = f.start(stream.read())
      f.await(secondAdmitted)
      release.countDown()
      f.await(beforeNextTake)
      assert(second.result() == 105)
      assert(demand.isEmpty)
      resumeNextTake.countDown()
    }
  }
}
