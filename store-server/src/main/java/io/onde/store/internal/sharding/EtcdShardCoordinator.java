/*
 * Copyright (c) 2026 Aryamind SARL. All rights reserved.
 *
 * This file is part of Onde commercial software.
 * Use is governed by the proprietary license at the repository root
 * (see LICENSE file). Commercial license terms apply.
 *
 * Unauthorized copying, distribution, modification, or use of this
 * file, via any medium, is strictly prohibited.
 */
package io.onde.store.internal.sharding;

import io.etcd.jetcd.ByteSequence;
import io.etcd.jetcd.Client;
import io.etcd.jetcd.KV;
import io.etcd.jetcd.KeyValue;
import io.etcd.jetcd.Watch;
import io.etcd.jetcd.kv.GetResponse;
import io.etcd.jetcd.kv.TxnResponse;
import io.etcd.jetcd.op.Cmp;
import io.etcd.jetcd.op.CmpTarget;
import io.etcd.jetcd.op.Op;
import io.etcd.jetcd.options.PutOption;
import io.etcd.jetcd.watch.WatchEvent;
import io.onde.store.internal.coordination.EtcdUnavailableException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.IntConsumer;

/**
 * Production {@link ShardCoordinator} backed by a jetcd {@link Client} (T5 §10.1, prompt 04.04).
 *
 * <p>Stores the shard count as the ASCII-encoded integer at {@code
 * /onde/producers/{producerId}/shard_count}. {@link #tryAdvanceShardCount(String, int, int)} runs a
 * single etcd transaction comparing on either {@code modRevision == 0} (initial publish) or the
 * current decoded value, so two nodes attempting to grow the count at the same time both witness a
 * deterministic outcome — exactly one transaction lands.
 *
 * <p>Mirrors {@link io.onde.store.internal.coordination.EtcdCoordinator}'s approach for the primary
 * record (mod-revision CAS, RPC timeout, marked-failure surfacing as {@link
 * EtcdUnavailableException}). The watch helper hops to a virtual-thread executor so a slow consumer
 * can never block jetcd's watch event loop.
 */
public final class EtcdShardCoordinator implements ShardCoordinator, AutoCloseable {

    public static final Duration DEFAULT_RPC_TIMEOUT = Duration.ofSeconds(2);

    private final Client client;
    private final boolean ownsClient;
    private final Duration rpcTimeout;

    /** Virtual-thread pool for watch callbacks — same convention as EtcdCoordinator. */
    private final ExecutorService watchDispatcher = Executors.newVirtualThreadPerTaskExecutor();

    private EtcdShardCoordinator(Client client, boolean ownsClient, Duration rpcTimeout) {
        this.client = client;
        this.ownsClient = ownsClient;
        this.rpcTimeout = rpcTimeout;
    }

    /** Wrap an externally-managed jetcd client. The client is NOT closed by {@link #close()}. */
    public static EtcdShardCoordinator wrap(Client client, Duration rpcTimeout) {
        return new EtcdShardCoordinator(
                Objects.requireNonNull(client, "client"), false, rpcTimeout);
    }

    /**
     * Connect a fresh jetcd client to {@code endpoint}. The client IS closed by {@link #close()}.
     */
    public static EtcdShardCoordinator connect(String endpoint, Duration rpcTimeout) {
        Objects.requireNonNull(endpoint, "endpoint");
        Client c = Client.builder().endpoints(endpoint).build();
        return new EtcdShardCoordinator(c, true, rpcTimeout);
    }

    @Override
    public int currentShardCount(String producerId) {
        Objects.requireNonNull(producerId, "producerId");
        ByteSequence key = countKey(producerId);
        try {
            GetResponse resp =
                    client.getKVClient().get(key).get(rpcTimeout.toMillis(), TimeUnit.MILLISECONDS);
            if (resp.getCount() == 0) {
                return 1;
            }
            return decode(resp.getKvs().get(0));
        } catch (TimeoutException | ExecutionException e) {
            throw new EtcdUnavailableException(
                    "shard-count read failed for " + producerId + ": " + e.getMessage(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new EtcdUnavailableException("interrupted during shard-count read", e);
        }
    }

    @Override
    public boolean tryAdvanceShardCount(String producerId, int expected, int proposed) {
        Objects.requireNonNull(producerId, "producerId");
        if (expected < 1) {
            throw new IllegalArgumentException("expected must be >= 1, got " + expected);
        }
        if (proposed <= expected) {
            throw new IllegalArgumentException(
                    "proposed (" + proposed + ") must exceed expected (" + expected + ")");
        }
        ByteSequence key = countKey(producerId);
        ByteSequence newValue = encode(proposed);
        KV kv = client.getKVClient();
        try {
            TxnResponse resp;
            if (expected == 1) {
                // First-ever advance — accept either "key absent" (initial bootstrap) or "key
                // present with value 1". Two If clauses can't be ANDed in a single Txn; so check
                // the cheap path first (key absent) and fall through to the value-equals path on
                // a miss. Race-safe because the second path's Txn is itself atomic.
                resp =
                        kv.txn()
                                .If(new Cmp(key, Cmp.Op.EQUAL, CmpTarget.modRevision(0)))
                                .Then(Op.put(key, newValue, PutOption.DEFAULT))
                                .commit()
                                .get(rpcTimeout.toMillis(), TimeUnit.MILLISECONDS);
                if (resp.isSucceeded()) {
                    return true;
                }
                // Key already exists — fall through to value CAS.
            }
            ByteSequence expectedValue = encode(expected);
            resp =
                    kv.txn()
                            .If(new Cmp(key, Cmp.Op.EQUAL, CmpTarget.value(expectedValue)))
                            .Then(Op.put(key, newValue, PutOption.DEFAULT))
                            .commit()
                            .get(rpcTimeout.toMillis(), TimeUnit.MILLISECONDS);
            return resp.isSucceeded();
        } catch (TimeoutException | ExecutionException e) {
            throw new EtcdUnavailableException(
                    "shard-count CAS failed for " + producerId + ": " + e.getMessage(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new EtcdUnavailableException("interrupted during shard-count CAS", e);
        }
    }

    @Override
    public AutoCloseable watchShardCount(String producerId, IntConsumer onChange) {
        Objects.requireNonNull(producerId, "producerId");
        Objects.requireNonNull(onChange, "onChange");
        ByteSequence key = countKey(producerId);
        Watch.Watcher watcher =
                client.getWatchClient()
                        .watch(
                                key,
                                response ->
                                        watchDispatcher.execute(
                                                () -> dispatch(response.getEvents(), onChange)));
        return watcher::close;
    }

    private static void dispatch(List<WatchEvent> events, IntConsumer onChange) {
        for (WatchEvent ev : events) {
            if (ev.getEventType() == WatchEvent.EventType.DELETE) {
                continue;
            }
            try {
                int next = decode(ev.getKeyValue());
                onChange.accept(next);
            } catch (RuntimeException e) {
                System.err.println(
                        "[shard-watch] dropped malformed shard_count payload: "
                                + e.getClass().getSimpleName());
            }
        }
    }

    @Override
    public void close() {
        watchDispatcher.shutdownNow();
        if (ownsClient) {
            client.close();
        }
    }

    private static ByteSequence countKey(String producerId) {
        return ByteSequence.from(
                ("/onde/producers/" + producerId + "/shard_count")
                        .getBytes(StandardCharsets.UTF_8));
    }

    private static ByteSequence encode(int n) {
        return ByteSequence.from(Integer.toString(n).getBytes(StandardCharsets.US_ASCII));
    }

    private static int decode(KeyValue kv) {
        String s = kv.getValue().toString(StandardCharsets.US_ASCII);
        return Integer.parseInt(s);
    }
}
