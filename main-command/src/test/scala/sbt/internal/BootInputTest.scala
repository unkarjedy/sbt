/*
 * sbt
 * Copyright 2023, Scala center
 * Copyright 2011 - 2022, Lightbend, Inc.
 * Copyright 2008 - 2010, Mark Harrah
 * Licensed under Apache License 2.0 (see LICENSE)
 */

package sbt.internal

import java.util.concurrent.{ CountDownLatch, TimeUnit }
import scala.jdk.CollectionConverters.*
import verify.BasicTestSuite

object BootInputTest extends BasicTestSuite:
  private val noClients = -2

  private def handback(input: BootInput, client: BootInput.Client): java.util.List[Integer] =
    input.retire(client)
    input.claimPending(client)

  private def withInput(body: (BootInput, BootTestThreads) => Unit): Unit =
    val input = new BootInput
    val workers = new BootTestThreads
    try body(input, workers)
    finally
      input.close()
      workers.close()

  test("consumed bytes publish despite interruption and preserve FIFO across clients") {
    withInput: (input, workers) =>
      val a = input.register()
      val b = input.register()

      // Force interruption between source consumption and delivery, without a second routing queue.
      Thread.currentThread().interrupt()
      try
        input.publish(a, 105)
        input.publish(b, 113)
        input.publish(a, 10)
        assert(Thread.currentThread().isInterrupted)
      finally Thread.interrupted()

      assert(List(input.read(), input.read(), input.read()) == List(105, 113, 10))
      assert(handback(input, a).isEmpty)
      assert(handback(input, b).isEmpty)
      assert(input.read() == noClients)
  }

  test("interruption before a buffered read leaves every byte available for retry") {
    withInput: (input, workers) =>
      val client = input.register()
      input.publish(client, 105)
      input.publish(client, 113)
      Thread.currentThread().interrupt()
      val interrupted =
        try
          input.read()
          false
        catch case _: InterruptedException => true
        finally Thread.interrupted()

      assert(interrupted)
      assert(input.read() == 105)
      assert(input.read() == 113)
  }

  test("cancelling a waiting reader retires demand without losing a subsequent byte") {
    withInput: (input, workers) =>
      val client = input.register()
      val (thread, waiting) = workers.start:
        try
          input.read()
          false
        catch case _: InterruptedException => true

      // awaitDemand is the gate proving that read reached its interruptible wait.
      assert(workers.result(workers.start(input.awaitDemand(client))._2))
      thread.interrupt()
      assert(workers.result(waiting))
      input.publish(client, 105)
      assert(input.read() == 105)

      val (_, next) = workers.start(input.read())
      assert(workers.result(workers.start(input.awaitDemand(client))._2))
      input.publish(client, 113)
      assert(workers.result(next) == 113)
  }

  test("returning one client's input cannot strand another client behind a stale token") {
    withInput: (input, workers) =>
      val a = input.register()
      val b = input.register()
      input.publish(a, 105)
      input.publish(b, 113)
      input.publish(a, 10)
      val returned = handback(input, a).asScala.toList

      assert(returned == List(105, 10))
      assert(input.read() == 113)
      handback(input, b)
      assert(input.read() == noClients)
  }

  test("a server claim and a handback claim never duplicate the same byte") {
    withInput: (input, workers) =>
      val client = input.register()
      input.publish(client, 105)
      input.publish(client, 113)
      input.retire(client)
      assert(input.read() == 105)
      assert(input.claimPending(client).asScala.toList == List(113))
      assert(input.read() == noClients)
      assert(handback(input, client).isEmpty)
  }

  test("stopping permits an in-flight publication before producer retirement") {
    withInput: (input, workers) =>
      val client = input.register()
      input.publish(client, 105)
      input.stop(client)
      assert(!input.awaitDemand(client))

      // This is a byte consumed before stop but delivered only after stop begins.
      input.publish(client, 113)
      assert(handback(input, client).asScala.toList == List(105, 113))
      assert(input.read() == noClients)
  }

  test("EOF or a source failure keeps already consumed bytes readable") {
    withInput: (input, workers) =>
      val client = input.register()
      input.publish(client, 105)
      input.publish(client, 10)
      input.retire(client)
      assert(input.read() == 105)
      assert(input.read() == 10)
      assert(input.read() == noClients)
  }

  test("last-client retirement wakes a waiting reader") {
    withInput: (input, workers) =>
      val client = input.register()
      val (_, waiting) = workers.start(input.read())
      assert(workers.result(workers.start(input.awaitDemand(client))._2))
      input.retire(client)
      assert(workers.result(waiting) == noClients)
  }

  test("close wakes consumer and producer waits and rejects later registration") {
    withInput: (input, workers) =>
      val client = input.register()
      val entered = new CountDownLatch(1)
      val (_, producer) = workers.start:
        entered.countDown()
        input.awaitDemand(client)
      assert(entered.await(10, TimeUnit.SECONDS))
      input.close()
      assert(!workers.result(producer))
      assert(input.read() == noClients)
      val rejected =
        try
          input.register()
          false
        catch case _: IllegalStateException => true
      assert(rejected)

    withInput: (input, workers) =>
      val client = input.register()
      val (_, consumer) = workers.start(input.read())
      assert(workers.result(workers.start(input.awaitDemand(client))._2))
      input.close()
      assert(workers.result(consumer) == noClients)
  }
end BootInputTest
