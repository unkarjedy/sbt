/*
 * sbt
 * Copyright 2023, Scala center
 * Copyright 2011 - 2022, Lightbend, Inc.
 * Copyright 2008 - 2010, Mark Harrah
 * Licensed under Apache License 2.0 (see LICENSE)
 */

package sbt.internal;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import sbt.internal.util.Terminal;

/**
 * Owns boot input until a server read or a retiring client claims it. One monitor makes each byte
 * claim atomic; socket reads, writes and shutdown never run under this monitor.
 */
final class BootInput {
  static final class Client {
    private boolean stopping;
  }

  private static final class Byte {
    final Client client;
    final int value;

    Byte(final Client client, final int value) {
      this.client = client;
      this.value = value;
    }
  }

  private final Set<Client> clients = new HashSet<>();
  private final ArrayDeque<Byte> pending = new ArrayDeque<>();
  private int demand;
  private boolean closed;

  synchronized Client register() {
    if (closed) throw new IllegalStateException("Boot input is closed");
    final Client client = new Client();
    clients.add(client);
    return client;
  }

  synchronized boolean awaitDemand(final Client client) throws InterruptedException {
    while (!closed && !client.stopping && demand == 0) wait();
    return !closed && !client.stopping;
  }

  synchronized void publish(final Client client, final int value) {
    // Publication after consumption must not observe or clear the producer's interrupt flag.
    pending.addLast(new Byte(client, value));
    notifyAll();
  }

  synchronized int read() throws InterruptedException {
    if (Thread.interrupted()) throw new InterruptedException();
    demand++;
    notifyAll();
    try {
      while (!closed && pending.isEmpty() && !clients.isEmpty()) wait();
      return closed || pending.isEmpty()
          ? Terminal.NO_BOOT_CLIENTS_CONNECTED()
          : pending.removeFirst().value;
    } finally {
      demand--;
    }
  }

  synchronized void stop(final Client client) {
    client.stopping = true;
    notifyAll();
  }

  /** Only the producer retires: a source read already in flight must publish first. */
  synchronized void retire(final Client client) {
    stop(client);
    clients.remove(client);
    notifyAll();
  }

  /**
   * Claim only after acquiring output ownership, so a known output failure leaves bytes readable.
   */
  synchronized List<Integer> claimPending(final Client client) {
    final List<Integer> result = new ArrayList<>();
    final Iterator<Byte> iterator = pending.iterator();
    while (iterator.hasNext()) {
      final Byte next = iterator.next();
      if (next.client == client) {
        result.add(next.value);
        iterator.remove();
      }
    }
    return result;
  }

  synchronized void close() {
    closed = true;
    notifyAll();
  }
}
