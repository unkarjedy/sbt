/*
 * sbt
 * Copyright 2023, Scala center
 * Copyright 2011 - 2022, Lightbend, Inc.
 * Copyright 2008 - 2010, Mark Harrah
 * Licensed under Apache License 2.0 (see LICENSE)
 */

package sbt.internal.util

import java.io.InputStream
import java.util.concurrent.{ LinkedBlockingQueue, Executors, TimeUnit }
import sbt.internal.util.complete.Parser
import org.scalatest.funsuite.AnyFunSuite

/** Exercises the real prompt caller, which creates and closes a fresh JLine wrapper per read.
 * Reuse the caller and source across prompts so leaked interrupts or demand cannot hide in teardown.
 */
class LineReaderInputSpec extends AnyFunSuite {
  // Wait for actual demand admission before interrupting the caller. Canceling the shared stream
  // here would clear its queue itself and mask missing cleanup in the normal caller path.
  private def check(cancelledPrompts: Int): Unit = {
    val bytes = new LinkedBlockingQueue[Integer]
    val accepted = new LinkedBlockingQueue[Integer]
    val demand = new LinkedBlockingQueue[Unit] {
      override def put(value: Unit): Unit = {
        super.put(value)
        Util.ignoreResult(accepted.add(1))
      }
    }
    val outcome = new LinkedBlockingQueue[Either[Throwable, Unit]]
    val executor = Executors.newSingleThreadExecutor(r => new Thread(r, "line-input-test-producer"))
    val stream = new Terminal.WriteableInputStream(new InputStream {
      override def read(): Int = bytes.take().toInt
    }, "line-input-test", executor, demand)
    val terminal = new Terminal.DefaultTerminal {
      override def inputStream: InputStream = stream

      override def getWidth: Int = 80

      override def getHeight: Int = 24
    }
    val reader = LineReader.createReader(None, Parser.success(()), terminal, JLine3.wrapTerminal)
    val caller = new Thread(() => {
      try {
        for (_ <- 0 until cancelledPrompts) {
          intercept[InterruptedException](reader.readLine("> "))
          assert(!Thread.currentThread().isInterrupted)
          assert(demand.isEmpty)
        }

        for (command <- List("hello ä", "next")) {
          bytes.addAll(
            java.util.Arrays.asList(
              command.concat("\n").getBytes("UTF-8").map(b => Integer.valueOf(b & 0xff)): _*
            )
          )
          assert(reader.readLine("> ").contains(command))
          assert(!Thread.currentThread().isInterrupted)
        }

        Util.ignoreResult(outcome.add(Right(())))
      } catch { case error: Throwable => Util.ignoreResult(outcome.add(Left(error))) } finally {
        Thread.interrupted(); ()
      }
    }, "line-input-test-caller")
    caller.setDaemon(true)
    try {
      caller.start()

      for (_ <- 0 until cancelledPrompts) {
        assert(accepted.poll(5, TimeUnit.SECONDS) != null, "Read did not admit input demand")
        caller.interrupt()
      }

      val result = outcome.poll(5, TimeUnit.SECONDS)
      assert(result != null, caller.getStackTrace.mkString("\n"))
      result match {
        case Left(error) => throw error
        case _           =>
      }
    } finally {
      caller.interrupt()
      reader.close()
      stream.close()
      executor.shutdownNow()
      caller.join(5000)
      assert(!caller.isAlive, caller.getStackTrace.mkString("\n"))
      assert(executor.awaitTermination(5, TimeUnit.SECONDS), "Source worker did not stop")
      ()
    }
  }

  // Control case: even successful wrapper closure must leave the reused caller and terminal
  // ready for the next Unicode/ASCII prompt.
  test("consecutive prompts preserve input without interrupting the reused caller") { check(0) }

  // Cancel one admitted prompt, then read normally through a fresh wrapper on the same terminal.
  // The canceled wrapper must neither close the source nor leave a stale caller interrupt.
  test("canceling a prompt leaves the terminal usable for the next prompt") { check(1) }

  // Keep a source read outstanding across repeated canceled prompts. Each abandoned caller must
  // retire unclaimed demand before the subsequent healthy prompts are allowed to proceed.
  test("repeated prompt cancellation retires demand before the next prompt") { check(3) }
}
