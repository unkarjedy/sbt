/*
 * sbt
 * Copyright 2023, Scala center
 * Copyright 2011 - 2022, Lightbend, Inc.
 * Copyright 2008 - 2010, Mark Harrah
 * Licensed under Apache License 2.0 (see LICENSE)
 */

package sbt.internal

import java.io.{ IOException, InputStream, OutputStream }
import java.net.{ StandardProtocolFamily, UnixDomainSocketAddress }
import java.nio.channels.{ Channels, SocketChannel }
import java.nio.file.{ Files, Path }
import java.util.concurrent.{ CountDownLatch, LinkedBlockingQueue, TimeUnit }
import scala.collection.mutable.ListBuffer
import scala.util.Using
import verify.BasicTestSuite

object BootServerSocketInputTest extends BasicTestSuite:
  private def await(latch: CountDownLatch): Unit = assert(latch.await(10, TimeUnit.SECONDS))

  private class Source extends InputStream:
    val reads = new LinkedBlockingQueue[() => Int]

    override def read(): Int =
      val next = reads.take()
      next()

    def offer(value: Int): Unit =
      reads.add(() => value); ()
  end Source

  private class Output extends OutputStream:
    val bytes = new LinkedBlockingQueue[Integer]

    override def write(value: Int): Unit =
      bytes.add(value); ()

    def through(marker: Int): List[Int] =
      val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
      val received = ListBuffer.empty[Int]
      var done = false
      while !done do
        val next = bytes.poll(math.max(0L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS)
        assert(next != null, s"Missing marker $marker after $received")
        received += next.intValue
        done = next.intValue == marker
      received.toList
  end Output

  private class Fixture(val server: BootServerSocket) extends BootTestThreads:
    private val clientsClosed = ListBuffer.empty[CountDownLatch]

    def attach(source: Source, output: Output): (AutoCloseable, CountDownLatch) =
      attach(source, output, () => ())

    def attach(
        source: Source,
        output: Output,
        afterClose: () => Unit
    ): (AutoCloseable, CountDownLatch) =
      val stopped = new CountDownLatch(1)
      val closed = new CountDownLatch(1)
      clientsClosed += closed
      val client = server.attach(
        source,
        output,
        () =>
          stopped.countDown(); source.offer(-1)
        ,
        () =>
          closed.countDown(); afterClose()
      )
      (client, stopped)

    def attach(channel: SocketChannel): Unit =
      val closed = new CountDownLatch(1)
      clientsClosed += closed
      server.attach(
        BootServerSocket.socketInput(channel),
        Channels.newOutputStream(channel),
        () =>
          channel.shutdownInput(); ()
        ,
        () =>
          channel.close(); closed.countDown()
      )
      ()

    override def close(): Unit =
      server.close()
      super.close()
      clientsClosed.foreach(await)
  end Fixture

  private def withServer(body: (Fixture, Path) => Unit): Unit = withServer(5000)(body)

  private def withServer(closeTimeoutMillis: Long)(body: (Fixture, Path) => Unit): Unit =
    val base = Files.createTempDirectory("boot-input").toRealPath()
    val token = base.toString.hashCode.toLong ^ System.nanoTime()
    val config = new xsbti.AppConfiguration:
      def arguments(): Array[String] = Array.empty
      def baseDirectory(): java.io.File = base.toFile
      def provider(): xsbti.AppProvider = null
    val socket = Path.of(BootServerSocket.socketLocation(base, token))
    val fixture = new Fixture(new BootServerSocket(config, token, closeTimeoutMillis))
    try body(fixture, socket)
    finally
      try fixture.close()
      finally
        Files.deleteIfExists(base)
        Files.deleteIfExists(socket.getParent)

  test("close waits for the in-flight consumed byte before sending the return frame") {
    withServer: (fixture, _) =>
      val source = new Source
      val output = new Output
      val consumed = fixture.gate()
      val release = fixture.gate()
      val (client, stopped) = fixture.attach(source, output)
      val (reader, waiting) = fixture.start(fixture.server.inputStream().read())
      output.through(5)
      source.reads.add: () =>
        consumed.countDown()
        await(release)
        105
      await(consumed)

      // Retire consumer demand while the source owns a byte but has not published it yet.
      reader.interrupt()
      assert(fixture.result(waiting) == -1)
      client.close()
      await(stopped)
      assert(!output.bytes.contains(Integer.valueOf(3)))
      release.countDown()
      assert(output.through(3) == List(2, 105, 3))
      assert(fixture.server.inputStream().read() == -2)
  }

  test("interruption after source consumption returns the byte once and retires the client") {
    withServer: (fixture, _) =>
      val source = new Source
      val output = new Output:
        override def write(value: Int): Unit =
          // A channel would close on interrupt; final handback must clear and later restore it.
          if Thread.currentThread().isInterrupted then throw new IOException("interrupted write")
          super.write(value)
      fixture.attach(source, output)
      val consumed = fixture.gate()
      val release = fixture.gate()
      val (reader, waiting) = fixture.start(fixture.server.inputStream().read())
      output.through(5)
      source.reads.add: () =>
        consumed.countDown()
        await(release)
        Thread.currentThread().interrupt()
        105
      await(consumed)
      reader.interrupt()
      assert(fixture.result(waiting) == -1)
      release.countDown()
      assert(output.through(3) == List(2, 105, 3))
      assert(fixture.server.inputStream().read() == -2)
  }

  test("cancelling a server read preserves its client and buffered input for the next read") {
    withServer: (fixture, _) =>
      val source = new Source
      val output = new Output
      val (_, stopped) = fixture.attach(source, output)
      val (reader, waiting) = fixture.start(fixture.server.inputStream().read())
      output.through(5)
      reader.interrupt()
      assert(fixture.result(waiting) == -1)
      assert(stopped.getCount == 1)

      source.offer(105)
      assert(fixture.result(fixture.start(fixture.server.inputStream().read())._2) == 105)
      val (_, next) = fixture.start(fixture.server.inputStream().read())
      source.offer(113)
      assert(fixture.result(next) == 113)
  }

  test("EOF and source failure deregister the last client and wake a pending read") {
    for fail <- List(false, true) do
      withServer: (fixture, _) =>
        val source = new Source
        val output = new Output
        fixture.attach(source, output)
        val (_, waiting) = fixture.start(fixture.server.inputStream().read())
        output.through(5)

        // Neither EOF nor an I/O failure should leave a phantom connected client.
        source.reads.add(() => if fail then throw new IOException("source failed") else -1)
        assert(fixture.result(waiting) == -2)
        assert(fixture.server.inputStream().read() == -2)
  }

  test("closing an idle client needs no consumer demand and emits a single return frame") {
    withServer: (fixture, _) =>
      val source = new Source
      val output = new Output
      val (client, stopped) = fixture.attach(source, output)
      client.close()
      client.close()
      await(stopped)
      assert(output.through(2).last == 2)
      assert(output.through(3) == List(3))
      assert(fixture.server.inputStream().read() == -2)
  }

  test("EOF closes transport before waiting for a blocked output writer") {
    withServer: (fixture, _) =>
      val source = new Source
      val writing = fixture.gate()
      val release = fixture.gate()
      val closed = fixture.gate()
      val output = new Output:
        override def write(value: Int): Unit =
          if value == 65 then
            writing.countDown()
            await(release)
          super.write(value)
      fixture.attach(
        source,
        output,
        () =>
          closed.countDown(); release.countDown()
      )
      val (_, waiting) = fixture.start(fixture.server.inputStream().read())
      output.through(5)
      val (_, writer) = fixture.start(fixture.server.outputStream().write(65))
      await(writing)

      // EOF must close the socket to release a writer whose peer has stopped reading output.
      source.offer(-1)
      assert(fixture.result(waiting) == -2)
      await(closed)
      fixture.result(writer)
  }

  test("shutdown expires a stalled handback and closes the transport to release its writer") {
    withServer(0): (fixture, _) =>
      val source = new Source
      val writing = fixture.gate()
      val release = fixture.gate()
      val closed = fixture.gate()
      val closes = new java.util.concurrent.atomic.AtomicInteger
      val output = new Output:
        override def write(value: Int): Unit =
          if value == 65 then
            writing.countDown()
            await(release)
          super.write(value)
      val (client, _) = fixture.attach(
        source,
        output,
        () =>
          closes.incrementAndGet(); closed.countDown(); release.countDown()
      )
      val (_, waiting) = fixture.start(fixture.server.inputStream().read())
      output.through(5)
      val (_, writer) = fixture.start(fixture.server.outputStream().write(65))
      await(writing)

      // First retire the producer into handback while a broadcast holds its output lock.
      client.close()
      assert(fixture.result(waiting) == -2)

      // Zero grace expires after the gates prove the stall, without a timing sleep.
      fixture.server.close()
      await(closed)
      fixture.result(writer)
      assert(fixture.result(waiting) == -2)
      assert(closes.get() == 1)
  }

  test("an interrupted closer preserves its flag and lets the producer finish handback") {
    withServer: (fixture, _) =>
      val source = new Source
      val output = new Output
      fixture.attach(source, output)
      val (_, closing) = fixture.start:
        Thread.currentThread().interrupt()
        fixture.server.close()
        Thread.currentThread().isInterrupted
      assert(fixture.result(closing))
      assert(output.through(2).last == 2)
      assert(output.through(3) == List(3))
  }

  test("known output failure preserves consumed input for the running server") {
    withServer: (fixture, _) =>
      val source = new Source
      val consumed = fixture.gate()
      val release = fixture.gate()
      val closed = fixture.gate()
      val fail = new java.util.concurrent.atomic.AtomicBoolean(false)
      val output = new Output:
        override def write(value: Int): Unit =
          if fail.get() then throw new IOException("output failed")
          super.write(value)
      fixture.attach(source, output, () => closed.countDown())
      val (reader, waiting) = fixture.start(fixture.server.inputStream().read())
      output.through(5)
      source.reads.add: () =>
        consumed.countDown()
        await(release)
        105
      await(consumed)
      reader.interrupt()
      assert(fixture.result(waiting) == -1)

      // Failure precedes the late publication: these bytes must never be claimed for failed output.
      fail.set(true)
      fixture.server.outputStream().write(65)
      release.countDown()
      await(closed)
      assert(fixture.server.inputStream().read() == 105)
      assert(fixture.server.inputStream().read() == -2)
  }

  test("output failure stops its reader and a closed server rejects new clients") {
    withServer: (fixture, _) =>
      val source = new Source
      val fail = new java.util.concurrent.atomic.AtomicBoolean(false)
      val output = new Output:
        override def write(value: Int): Unit =
          if fail.get() then throw new IOException("output failed")
          super.write(value)
      val (_, stopped) = fixture.attach(source, output)
      val (_, waiting) = fixture.start(fixture.server.inputStream().read())
      output.through(5)
      fail.set(true)
      fixture.server.outputStream().write(65)
      await(stopped)
      assert(fixture.result(waiting) == -2)

      // Rejection after close owns and closes the offered transport without starting a worker.
      fixture.server.close()
      fixture.attach(new Source, new Output)
      assert(fixture.server.inputStream().read() == -2)
  }

  test("socket half-close wakes an outstanding read while leaving output open for handback") {
    withServer: (fixture, socket) =>
      val transport = socket.resolveSibling("transport.sock")
      try
        Using
          .Manager: use =>
            val listener = use(BootServerSocket.newChannel(transport.toString))
            val channel = use(SocketChannel.open(StandardProtocolFamily.UNIX))
            channel.connect(UnixDomainSocketAddress.of(transport))
            fixture.attach(listener.accept())
            val remote = Channels.newInputStream(channel)
            val (_, handshake) = fixture.start:
              var value = remote.read()
              while value != 5 && value != -1 do value = remote.read()
              value
            val (_, waiting) = fixture.start(fixture.server.inputStream().read())
            assert(fixture.result(handshake) == 5)

            // Output must remain usable while the client is waiting for input as well as after stop.
            val (_, output) = fixture.start(fixture.server.outputStream().write(65))
            assert(fixture.result(fixture.start(remote.read())._2) == 65)
            fixture.result(output)

            // A real blocking Channels read must end without closing the channel's output half.
            fixture.server.close()
            assert(fixture.result(waiting) == -2)
            val (_, returned) = fixture.start(List(remote.read(), remote.read(), remote.read()))
            assert(fixture.result(returned) == List(2, 3, -1))
          .get
      finally Files.deleteIfExists(transport)
      end try
  }
end BootServerSocketInputTest
