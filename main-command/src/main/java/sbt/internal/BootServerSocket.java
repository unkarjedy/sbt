/*
 * sbt
 * Copyright 2023, Scala center
 * Copyright 2011 - 2022, Lightbend, Inc.
 * Copyright 2008 - 2010, Mark Harrah
 * Licensed under Apache License 2.0 (see LICENSE)
 */

package sbt.internal;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UnsupportedEncodingException;
import java.net.StandardProtocolFamily;
import java.net.UnixDomainSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import sbt.internal.util.Terminal;
import xsbti.AppConfiguration;

/**
 * A BootServerSocket is used for remote clients to connect to sbt for io while sbt is still loading
 * the build. There are two scenarios in which this functionality is needed:
 *
 * <p>1. client a starts an sbt server and then client b tries to connect to the server before the
 * server has loaded. Presently, client b will try to start a new server even though there is one
 * booting. This can cause a java process leak because the second server launched by client b is
 * unable to create a server because there is an existing portfile by the time it starts up.
 *
 * <p>2. a remote client initiates a reboot command. Reboot causes sbt to shutdown the server which
 * makes the client disconnect. Since sbt does not start the server until the project has
 * successfully loaded, there is no way for the client to see the output of the server. This is
 * particularly problematic if loading fails because the server will be stuck waiting for input that
 * will not be forthcoming.
 *
 * <p>To address these issues, the BootServerSocket can be used to immediately create a server
 * socket before sbt even starts loading the build. It works by creating a local Unix domain socket
 * at a path under XDG_RUNTIME_DIR (or java.io.tmpdir) on all platforms, including Windows 10+ which
 * supports AF_UNIX via JDK 16+. If the server can't create a server socket because there is already
 * one running, it either prompts the user if they want to start a new server even if there is
 * already one running if there is a console available or exits with the status code 2 which
 * indicates that there is another sbt process starting up.
 *
 * <p>Once the server socket is created, it listens for new client connections. When a client
 * connects, the server will forward its input and output to the client via Terminal.setBootStreams
 * which updates the Terminal.proxyOutputStream to forward all bytes written to the
 * BootServerSocket's outputStream which in turn writes the output to each of the connected clients.
 * Input is handed similarly.
 *
 * <p>When the server finishes loading, it closes the boot server socket.
 *
 * <p>BootServerSocket is implemented in java so that it can be classloaded as quickly as possible.
 */
public class BootServerSocket implements AutoCloseable {
  private ServerSocketChannel serverChannel = null;
  private final AtomicBoolean closed = new AtomicBoolean(false);
  private final AtomicBoolean running = new AtomicBoolean(false);
  private final AtomicInteger threadId = new AtomicInteger(1);
  private final Future<?> acceptFuture;
  private final ExecutorService service =
      Executors.newCachedThreadPool(
          r -> new Thread(r, "boot-server-socket-thread-" + threadId.getAndIncrement()));
  private final Set<ClientSocket> clientSockets = ConcurrentHashMap.newKeySet();
  private final Object lock = new Object();
  private final BootInput input = new BootInput();
  private final Path socketFile;
  private final long closeTimeoutNanos;

  /**
   * One producer owns source reads through retirement and handback; close only requests a stop.
   * Handback covers consumed bytes. Unread input and delivery after output failure are
   * unacknowledged.
   */
  @SuppressWarnings("deprecation")
  private class ClientSocket implements AutoCloseable {
    private final InputStream in;
    private final OutputStream out;
    private final Closeable stopInput;
    private final Closeable closeable;
    private final BootInput.Client client = input.register();
    private final Object outputLock = new Object();
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final AtomicBoolean transportClosed = new AtomicBoolean(false);
    private final AtomicBoolean outputFailed = new AtomicBoolean(false);

    private ClientSocket(
        final InputStream in,
        final OutputStream out,
        final Closeable stopInput,
        final Closeable closeable) {
      this.in = in;
      this.out = out;
      this.stopInput = stopInput;
      this.closeable = closeable;
    }

    private void start() {
      try {
        service.execute(this::run);
      } catch (final RejectedExecutionException e) {
        finish(true);
      }
    }

    private void run() {
      boolean returnInput = true;
      try {
        replayOutput();
        returnInput = readInput();
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      } catch (final IOException e) {
        returnInput = false;
      } finally {
        finish(returnInput);
      }
    }

    private void replayOutput() {
      Terminal.console()
          .getLines()
          .foreach(
              l -> {
                write(
                    (l + System.lineSeparator()).getBytes(java.nio.charset.StandardCharsets.UTF_8));
                return 0;
              });
    }

    /** Local shutdown permits handback; remote EOF leaves buffered input for server reads. */
    private boolean readInput() throws IOException, InterruptedException {
      while (input.awaitDemand(client)) {
        synchronized (outputLock) {
          if (closed.get()) break;
          out.write(5);
        }
        final int b = in.read();
        if (b == -1) return closed.get();
        input.publish(client, b);
      }
      return true;
    }

    private void write(final int i) {
      synchronized (outputLock) {
        try {
          if (!closed.get()) out.write(i);
        } catch (final IOException e) {
          outputFailed.set(true);
          close();
        }
      }
    }

    private void write(final byte[] b) {
      write(b, 0, b.length);
    }

    private void write(final byte[] b, final int offset, final int len) {
      synchronized (outputLock) {
        try {
          if (!closed.get()) out.write(b, offset, len);
        } catch (final IOException e) {
          outputFailed.set(true);
          close();
        }
      }
    }

    private void flush() {
      synchronized (outputLock) {
        try {
          if (!closed.get()) out.flush();
        } catch (final IOException e) {
          outputFailed.set(true);
          close();
        }
      }
    }

    @SuppressWarnings("EmptyCatchBlock")
    private void finish(final boolean returnInput) {
      // Cancellation ends acquisition, but must not interrupt the final return frame on a channel.
      final boolean interrupted = Thread.interrupted();
      closed.set(true);
      input.retire(client);
      try {
        // EOF/error cleanup must close the transport without waiting behind a blocked writer.
        if (returnInput) returnPendingInput();
      } catch (final IOException e) {
        // Handback is unacknowledged; retrying a partial frame could duplicate delivered bytes.
      } finally {
        // Keep retiring clients in shutdown snapshots until their transport can release any writer.
        closeTransport();
        clientSockets.remove(this);
        if (interrupted) Thread.currentThread().interrupt();
      }
    }

    /** A broadcast can fail while we wait for this lock; check health before claiming bytes. */
    private void returnPendingInput() throws IOException {
      synchronized (outputLock) {
        if (!outputFailed.get()) {
          final List<Integer> pending = input.claimPending(client);
          out.write(2);
          for (final int b : pending) out.write(b);
          out.write(3);
          out.flush();
        }
      }
    }

    /** Normal completion and forced shutdown share this path, which never acquires outputLock. */
    @SuppressWarnings("EmptyCatchBlock")
    private void closeTransport() {
      if (transportClosed.compareAndSet(false, true)) {
        try {
          closeable.close();
        } catch (final IOException e) {
        }
      }
    }

    @SuppressWarnings("EmptyCatchBlock")
    @Override
    public void close() {
      if (closed.compareAndSet(false, true)) {
        input.stop(client);
        try {
          // Interrupting the socket read closes both halves. Half-close input so the producer can
          // publish its last consumed byte and still write the handback frame.
          stopInput.close();
        } catch (final IOException e) {
        }
      }
    }
  }

  /**
   * The stream and half-close dependencies are separate primarily so tests can gate source reads
   * and shutdown. stopInput must wake a pending read without closing output; closeable closes both.
   */
  AutoCloseable attach(
      final InputStream in,
      final OutputStream out,
      final Closeable stopInput,
      final Closeable closeable)
      throws IOException {
    final ClientSocket client;
    synchronized (input) {
      if (closed.get()) {
        client = null;
      } else {
        client = new ClientSocket(in, out, stopInput, closeable);
        clientSockets.add(client);
      }
    }
    if (client == null) {
      closeable.close();
      return () -> {};
    }
    client.start();
    return client;
  }

  /**
   * Blocking SocketChannels support concurrent read/write, but Channels adapters share
   * blockingLock. Read the channel directly so waiting for input cannot block prompts or other
   * client output.
   */
  static InputStream socketInput(final SocketChannel channel) {
    return new InputStream() {
      private final ByteBuffer byteBuffer = ByteBuffer.allocate(1);

      @Override
      public synchronized int read() throws IOException {
        byteBuffer.clear();
        return channel.read(byteBuffer) == -1 ? -1 : byteBuffer.get(0) & 0xff;
      }
    };
  }

  public InputStream inputStream() {
    return inputStream;
  }

  private final InputStream inputStream =
      new InputStream() {
        @Override
        public int read() {
          try {
            return input.read();
          } catch (final InterruptedException e) {
            return -1;
          }
        }
      };

  private final OutputStream outputStream =
      new OutputStream() {
        @Override
        public void write(final int b) {
          synchronized (lock) {
            clientSockets.forEach(cs -> cs.write(b));
          }
        }

        @Override
        public void write(final byte[] b) {
          write(b, 0, b.length);
        }

        @Override
        public void write(final byte[] b, final int offset, final int len) {
          synchronized (lock) {
            clientSockets.forEach(cs -> cs.write(b, offset, len));
          }
        }

        @Override
        public void flush() {
          synchronized (lock) {
            clientSockets.forEach(cs -> cs.flush());
          }
        }
      };

  public OutputStream outputStream() {
    return outputStream;
  }

  // Blocking accept; close() interrupts it via AsynchronousCloseException.
  private final Runnable acceptRunnable =
      () -> {
        while (running.get()) {
          try {
            final SocketChannel sc = serverChannel.accept();
            if (sc != null) {
              attach(socketInput(sc), Channels.newOutputStream(sc), sc::shutdownInput, sc);
            }
          } catch (final IOException e) {
            running.set(false);
          }
        }
      };

  public BootServerSocket(final AppConfiguration configuration, final long farmHash)
      throws ServerAlreadyBootingException, IOException {
    this(configuration, farmHash, 5000);
  }

  /** The grace period is injectable so tests can expire shutdown after a gated output stall. */
  BootServerSocket(
      final AppConfiguration configuration, final long farmHash, final long closeTimeoutMillis)
      throws ServerAlreadyBootingException, IOException {
    if (closeTimeoutMillis < 0)
      throw new IllegalArgumentException("Negative shutdown grace period");
    closeTimeoutNanos = TimeUnit.MILLISECONDS.toNanos(closeTimeoutMillis);
    final Path base = configuration.baseDirectory().toPath().toRealPath();
    final String socketPath = socketLocation(base, farmHash);
    final Path target = Paths.get(socketPath).getParent();
    if (!Files.isDirectory(target)) Files.createDirectories(target);
    socketFile = Paths.get(socketPath);
    serverChannel = newChannel(socketPath);
    running.set(true);
    acceptFuture = service.submit(acceptRunnable);
  }

  public static String socketLocation(final Path base, final long farmHash)
      throws UnsupportedEncodingException, IOException {
    final String runtimeDir =
        System.getenv().getOrDefault("XDG_RUNTIME_DIR", System.getProperty("java.io.tmpdir"));
    final Path locationForSocket =
        Paths.get(runtimeDir).resolve(".sbt").resolve("sbt-socket" + farmHash);
    return locationForSocket.resolve("sbt-load.sock").toString();
  }

  public static String namedPipeLocation(final long farmHash) {
    return "sbt-load" + farmHash;
  }

  /** Allows five seconds for input handback, then closes stalled peers to finish shutdown. */
  @SuppressWarnings("EmptyCatchBlock")
  @Override
  public void close() {
    if (closed.compareAndSet(false, true)) {
      running.set(false);
      final List<ClientSocket> clients;
      synchronized (input) {
        input.close();
        clients = new ArrayList<>(clientSockets);
      }
      clients.forEach(ClientSocket::close);
      if (acceptFuture != null) acceptFuture.cancel(true);
      try {
        serverChannel.close();
      } catch (final IOException e) {
      }
      try {
        if (socketFile != null) Files.deleteIfExists(socketFile);
      } catch (final IOException e) {
      }
      finishClients(clients);
    }
  }

  private void finishClients(final List<ClientSocket> clients) {
    service.shutdown();
    final long start = System.nanoTime();
    boolean interrupted = false;
    try {
      while (!service.isTerminated()) {
        final long remaining = closeTimeoutNanos - (System.nanoTime() - start);
        if (remaining <= 0) {
          // A producer can wait behind a broadcast's output lock. Close the socket first to release
          // that writer; interrupting the producer alone cannot release a monitor wait.
          clients.forEach(ClientSocket::closeTransport);
          service.shutdownNow();
          break;
        }
        try {
          service.awaitTermination(remaining, TimeUnit.NANOSECONDS);
        } catch (final InterruptedException e) {
          // Finish bounded cleanup without interrupting the reader that owns the return frame.
          interrupted = true;
        }
      }
    } finally {
      if (interrupted) Thread.currentThread().interrupt();
    }
  }

  /**
   * Creates a Unix domain ServerSocketChannel at the given path, replacing any stale socket file.
   * Throws ServerAlreadyBootingException if the channel cannot be bound.
   */
  static ServerSocketChannel newChannel(final String sock) throws ServerAlreadyBootingException {
    try {
      Files.deleteIfExists(Paths.get(sock));
      final ServerSocketChannel channel = ServerSocketChannel.open(StandardProtocolFamily.UNIX);
      channel.bind(UnixDomainSocketAddress.of(sock));
      return channel;
    } catch (final IOException e) {
      throw new ServerAlreadyBootingException(e);
    }
  }
}
