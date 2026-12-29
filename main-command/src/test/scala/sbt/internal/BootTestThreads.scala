/*
 * sbt
 * Copyright 2023, Scala center
 * Copyright 2011 - 2022, Lightbend, Inc.
 * Copyright 2008 - 2010, Mark Harrah
 * Licensed under Apache License 2.0 (see LICENSE)
 */

package sbt.internal

import java.util.concurrent.{ CountDownLatch, FutureTask, TimeUnit }
import scala.collection.mutable.ListBuffer

/** Owns gated test workers so failures release sources and cannot leak blocked background threads. */
private[internal] class BootTestThreads extends AutoCloseable:
  private val threads = ListBuffer.empty[Thread]
  private val gates = ListBuffer.empty[CountDownLatch]

  def gate(): CountDownLatch =
    val latch = new CountDownLatch(1)
    gates += latch
    latch

  def start[A](body: => A): (Thread, FutureTask[A]) =
    val task = new FutureTask[A](() => body)
    val thread = new Thread(task, "boot-input-test")
    thread.setDaemon(true)
    threads += thread
    thread.start()
    (thread, task)

  def result[A](task: FutureTask[A]): A = task.get(10, TimeUnit.SECONDS)

  override def close(): Unit =
    gates.foreach(_.countDown())
    threads.foreach(_.interrupt())
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
    threads.foreach: thread =>
      val remaining = math.max(1L, deadline - System.nanoTime())
      TimeUnit.NANOSECONDS.timedJoin(thread, remaining)
      assert(!thread.isAlive, s"Leaked worker: ${thread.getName}: ${thread.getStackTrace.toList}")
end BootTestThreads
