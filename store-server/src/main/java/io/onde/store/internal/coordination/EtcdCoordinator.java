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
package io.onde.store.internal.coordination;

import com.google.protobuf.InvalidProtocolBufferException;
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
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.onde.proto.coordination.ActiveSetRecord;
import io.onde.proto.coordination.PrimaryRecord;
import io.onde.store.coordination.CoordinationStore;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * etcd-backed coordinator for primary fencing AND multi-backup membership (T6 §11.1, T29, prompt
 * 02.07). See the {@link CoordinationStore} javadoc for the three address spaces.
 *
 * <h2>Failure model</h2>
 *
 * <p>Per T29: "If etcd is down, existing producers write and replicate normally. Only new joins and
 * ring changes are affected." Reads and writes here throw {@link EtcdUnavailableException} on
 * connection failure or RPC timeout. Callers that want to proceed despite an etcd outage (the
 * primary's self-check is the canonical example) must catch this and apply their own
 * "allow-on-unavailable" policy.
 */
public final class EtcdCoordinator implements CoordinationStore, AutoCloseable {

    /** Default per-RPC deadline. etcd is on the LAN; 2s is a generous failure budget. */
    public static final Duration DEFAULT_RPC_TIMEOUT = Duration.ofSeconds(2);

    private final Client client;
    private final boolean ownsClient;
    private final Duration rpcTimeout;

    /**
     * Virtual-thread pool for watch callbacks. jetcd dispatches Watch.Listener.onNext on its own
     * executor; we hop to a virtual thread before invoking user code so a slow consumer doesn't
     * block the watch event loop.
     */
    private final ExecutorService watchDispatcher = Executors.newVirtualThreadPerTaskExecutor();

    /**
     * Reachability tracking (prompt 02.10, Gap C). Toggled by every synchronous etcd RPC: success
     * sets {@code etcdReachable=true} and refreshes {@code lastSuccessNanos}; failure (timeout,
     * connection error, deadline exceeded) sets {@code etcdReachable=false}. Exposed via {@link
     * #isEtcdReachable()} and {@link #lastSuccessAgeSeconds()} so callers can publish Micrometer
     * gauges. Initial state is "reachable, age 0" — the first RPC will refresh.
     */
    private final AtomicBoolean etcdReachable = new AtomicBoolean(true);

    private final AtomicLong lastSuccessNanos = new AtomicLong(System.nanoTime());

    private EtcdCoordinator(Client client, boolean ownsClient, Duration rpcTimeout) {
        this.client = client;
        this.ownsClient = ownsClient;
        this.rpcTimeout = rpcTimeout;
    }

    /** Whether the most recent etcd RPC succeeded. {@code true} until proven otherwise. */
    public boolean isEtcdReachable() {
        return etcdReachable.get();
    }

    /**
     * Seconds since the most recent successful etcd RPC. Drives the {@code
     * onde.coordination.etcd.last_success_age_seconds} gauge.
     */
    public double lastSuccessAgeSeconds() {
        long deltaNanos = System.nanoTime() - lastSuccessNanos.get();
        if (deltaNanos < 0L) {
            // Monotonic clock should not regress, but guard anyway.
            deltaNanos = 0L;
        }
        return deltaNanos / 1_000_000_000.0;
    }

    /**
     * Bind {@code onde.coordination.etcd.reachable} (1=reachable, 0=unreachable) and {@code
     * onde.coordination.etcd.last_success_age_seconds} on {@code registry} so operators can alert
     * on partial coordination outages (T29, prompt 02.10 Gap C).
     */
    public void registerMetrics(MeterRegistry registry, String nodeId) {
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(nodeId, "nodeId");
        Tags tags = Tags.of("node_id", nodeId);
        Gauge.builder(
                        "onde.coordination.etcd.reachable",
                        this,
                        c -> c.isEtcdReachable() ? 1.0 : 0.0)
                .description(
                        "1 if the most recent synchronous etcd RPC succeeded, 0 otherwise. Per"
                                + " T29, an etcd outage doesn't freeze the data plane — but it"
                                + " stops new joins, ring changes, and primary promotions.")
                .tags(tags)
                .register(registry);
        Gauge.builder(
                        "onde.coordination.etcd.last_success_age_seconds",
                        this,
                        EtcdCoordinator::lastSuccessAgeSeconds)
                .description(
                        "Seconds since the last successful synchronous etcd RPC from this node."
                                + " A growing value with reachable=0 indicates a sustained etcd"
                                + " partition.")
                .tags(tags)
                .register(registry);
    }

    private void markSuccess() {
        lastSuccessNanos.set(System.nanoTime());
        etcdReachable.set(true);
    }

    private void markFailure() {
        etcdReachable.set(false);
    }

    /** Default budget for the startup reachability probe. */
    private static final Duration STARTUP_PROBE_TIMEOUT = Duration.ofSeconds(5);

    /** Connect to a single etcd endpoint, e.g. {@code "http://127.0.0.1:2379"}. */
    public static EtcdCoordinator connect(String endpoint) {
        return connect(endpoint, DEFAULT_RPC_TIMEOUT);
    }

    /**
     * Connect and synchronously probe the endpoint before returning (prompt 02.10c follow-up —
     * config audit fix #4). jetcd is lazy: an unreachable or malformed endpoint string would
     * otherwise surface only on the first failover RPC, possibly hours after process startup. The
     * probe issues a single GET against a sentinel key to confirm the channel is wired and etcd is
     * responding, and translates failures into a clear {@link IllegalStateException} that fails the
     * process at boot rather than silently parking the cluster on the first promotion.
     *
     * <p>The probe budget is fixed at {@link #STARTUP_PROBE_TIMEOUT} (5s) — independent of the
     * per-RPC {@code rpcTimeout} so a deployment with a tight RPC budget still gets a generous
     * one-shot reachability check at boot.
     *
     * @throws IllegalStateException if etcd is unreachable, the endpoint is malformed, or the probe
     *     fails for any other reason
     */
    public static EtcdCoordinator connect(String endpoint, Duration rpcTimeout) {
        Objects.requireNonNull(endpoint, "endpoint");
        io.onde.store.internal.ConfigValidation.requirePositive(rpcTimeout, "rpcTimeout");
        Client c = Client.builder().endpoints(endpoint).build();
        try {
            c.getKVClient()
                    .get(ByteSequence.from("/onde/_probe", StandardCharsets.UTF_8))
                    .get(STARTUP_PROBE_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            c.close();
            throw new IllegalStateException(
                    "etcd endpoint "
                            + endpoint
                            + " did not respond within "
                            + STARTUP_PROBE_TIMEOUT.toMillis()
                            + "ms. Verify the endpoint is reachable and etcd is healthy.",
                    e);
        } catch (InterruptedException e) {
            c.close();
            Thread.currentThread().interrupt();
            throw new IllegalStateException(
                    "interrupted while probing etcd endpoint " + endpoint, e);
        } catch (RuntimeException | java.util.concurrent.ExecutionException e) {
            c.close();
            throw new IllegalStateException(
                    "etcd connection to "
                            + endpoint
                            + " failed: "
                            + e.getClass().getSimpleName()
                            + ": "
                            + e.getMessage(),
                    e);
        }
        return new EtcdCoordinator(c, true, rpcTimeout);
    }

    /** Test seam — wrap an externally-managed jetcd client. */
    public static EtcdCoordinator wrap(Client client, Duration rpcTimeout) {
        return new EtcdCoordinator(Objects.requireNonNull(client, "client"), false, rpcTimeout);
    }

    // -------------------------------------------------------------------------
    // Primary election
    // -------------------------------------------------------------------------

    @Override
    public boolean tryBecomePrimary(
            String producerId, long expectedGeneration, long newGeneration, String thisNodeId) {
        Objects.requireNonNull(producerId, "producerId");
        Objects.requireNonNull(thisNodeId, "thisNodeId");
        if (expectedGeneration < 0 || newGeneration <= expectedGeneration) {
            throw new IllegalArgumentException(
                    "newGeneration must be > expectedGeneration ≥ 0; got expected="
                            + expectedGeneration
                            + ", new="
                            + newGeneration);
        }
        ByteSequence key = primaryKey(producerId);
        ByteSequence value = encode(thisNodeId, newGeneration);
        KV kv = client.getKVClient();
        try {
            TxnResponse response;
            if (expectedGeneration == 0) {
                response =
                        kv.txn()
                                .If(new Cmp(key, Cmp.Op.EQUAL, CmpTarget.modRevision(0)))
                                .Then(Op.put(key, value, PutOption.DEFAULT))
                                .commit()
                                .get(rpcTimeout.toMillis(), TimeUnit.MILLISECONDS);
                markSuccess();
                return response.isSucceeded();
            }
            Optional<PrimaryRecord> current = readCurrent(kv, key);
            if (current.isEmpty() || current.get().getGeneration() != expectedGeneration) {
                return false;
            }
            ByteSequence currentEncoded =
                    encode(current.get().getNodeId(), current.get().getGeneration());
            response =
                    kv.txn()
                            .If(new Cmp(key, Cmp.Op.EQUAL, CmpTarget.value(currentEncoded)))
                            .Then(Op.put(key, value, PutOption.DEFAULT))
                            .commit()
                            .get(rpcTimeout.toMillis(), TimeUnit.MILLISECONDS);
            markSuccess();
            return response.isSucceeded();
        } catch (TimeoutException | ExecutionException e) {
            markFailure();
            throw new EtcdUnavailableException(
                    "etcd CAS failed for " + producerId + ": " + e.getMessage(), e);
        } catch (InterruptedException e) {
            markFailure();
            Thread.currentThread().interrupt();
            throw new EtcdUnavailableException("interrupted during etcd CAS", e);
        }
    }

    @Override
    public Optional<PrimaryRecord> getCurrentPrimary(String producerId) {
        Objects.requireNonNull(producerId, "producerId");
        try {
            Optional<PrimaryRecord> result =
                    readCurrent(client.getKVClient(), primaryKey(producerId));
            markSuccess();
            return result;
        } catch (TimeoutException | ExecutionException e) {
            markFailure();
            throw new EtcdUnavailableException(
                    "etcd read failed for " + producerId + ": " + e.getMessage(), e);
        } catch (InterruptedException e) {
            markFailure();
            Thread.currentThread().interrupt();
            throw new EtcdUnavailableException("interrupted during etcd read", e);
        }
    }

    @Override
    public long getCurrentGeneration(String producerId) {
        return CoordinationStore.super.getCurrentGeneration(producerId);
    }

    // -------------------------------------------------------------------------
    // Backup membership (prompt 02.07)
    // -------------------------------------------------------------------------

    /**
     * Atomically mutate the backup list under {@code /onde/cluster/backups/{producerId}} via an
     * etcd Txn keyed on {@code modRevision}. We retry the transaction on conflict — the list grows
     * and shrinks slowly, so unbounded retries are not a concern.
     */
    private void mutateBackupList(
            String producerId, java.util.function.UnaryOperator<List<String>> op) {
        ByteSequence key = backupKey(producerId);
        KV kv = client.getKVClient();
        try {
            for (int attempt = 0; attempt < 16; attempt++) {
                GetResponse get = kv.get(key).get(rpcTimeout.toMillis(), TimeUnit.MILLISECONDS);
                long modRev;
                List<String> current;
                if (get.getCount() == 0) {
                    modRev = 0L;
                    current = List.of();
                } else {
                    KeyValue kvEntry = get.getKvs().get(0);
                    modRev = kvEntry.getModRevision();
                    current =
                            JsonStrings.decodeArray(
                                    kvEntry.getValue().toString(StandardCharsets.UTF_8));
                }
                List<String> next = op.apply(current);
                if (next.equals(current)) {
                    return;
                }
                ByteSequence nextValue =
                        ByteSequence.from(
                                JsonStrings.encodeArray(next).getBytes(StandardCharsets.UTF_8));
                TxnResponse txn =
                        kv.txn()
                                .If(new Cmp(key, Cmp.Op.EQUAL, CmpTarget.modRevision(modRev)))
                                .Then(Op.put(key, nextValue, PutOption.DEFAULT))
                                .commit()
                                .get(rpcTimeout.toMillis(), TimeUnit.MILLISECONDS);
                if (txn.isSucceeded()) {
                    markSuccess();
                    return;
                }
                // Lost the race; re-read and try again.
            }
            throw new EtcdUnavailableException(
                    "exhausted CAS retries mutating backup list for " + producerId,
                    new IllegalStateException("16 attempts"));
        } catch (TimeoutException | ExecutionException e) {
            markFailure();
            throw new EtcdUnavailableException(
                    "backup-list mutation failed for " + producerId + ": " + e.getMessage(), e);
        } catch (InterruptedException e) {
            markFailure();
            Thread.currentThread().interrupt();
            throw new EtcdUnavailableException("interrupted during backup-list mutation", e);
        }
    }

    @Override
    public void registerBackup(String producerId, String nodeId) {
        Objects.requireNonNull(producerId, "producerId");
        Objects.requireNonNull(nodeId, "nodeId");
        mutateBackupList(
                producerId,
                current -> {
                    LinkedHashSet<String> set = new LinkedHashSet<>(current);
                    set.add(nodeId);
                    return new ArrayList<>(set);
                });
    }

    @Override
    public void deregisterBackup(String producerId, String nodeId) {
        Objects.requireNonNull(producerId, "producerId");
        Objects.requireNonNull(nodeId, "nodeId");
        mutateBackupList(
                producerId,
                current -> {
                    if (!current.contains(nodeId)) {
                        return current;
                    }
                    List<String> next = new ArrayList<>(current);
                    next.remove(nodeId);
                    return next;
                });
    }

    @Override
    public List<String> listBackups(String producerId) {
        Objects.requireNonNull(producerId, "producerId");
        ByteSequence key = backupKey(producerId);
        try {
            GetResponse response =
                    client.getKVClient().get(key).get(rpcTimeout.toMillis(), TimeUnit.MILLISECONDS);
            markSuccess();
            if (response.getCount() == 0) {
                return List.of();
            }
            String json = response.getKvs().get(0).getValue().toString(StandardCharsets.UTF_8);
            return JsonStrings.decodeArray(json);
        } catch (TimeoutException | ExecutionException e) {
            markFailure();
            throw new EtcdUnavailableException(
                    "backup list read failed for " + producerId + ": " + e.getMessage(), e);
        } catch (InterruptedException e) {
            markFailure();
            Thread.currentThread().interrupt();
            throw new EtcdUnavailableException("interrupted during backup list read", e);
        }
    }

    @Override
    public AutoCloseable watchBackups(String producerId, Consumer<List<String>> onChange) {
        Objects.requireNonNull(producerId, "producerId");
        Objects.requireNonNull(onChange, "onChange");
        ByteSequence key = backupKey(producerId);
        Watch.Watcher watcher =
                client.getWatchClient()
                        .watch(
                                key,
                                response ->
                                        watchDispatcher.execute(
                                                () ->
                                                        dispatchBackupEvents(
                                                                response.getEvents(), onChange)));
        return watcher::close;
    }

    private void dispatchBackupEvents(List<WatchEvent> events, Consumer<List<String>> onChange) {
        for (WatchEvent event : events) {
            try {
                List<String> next;
                if (event.getEventType() == WatchEvent.EventType.DELETE) {
                    next = List.of();
                } else {
                    String json = event.getKeyValue().getValue().toString(StandardCharsets.UTF_8);
                    next = JsonStrings.decodeArray(json);
                }
                onChange.accept(next);
            } catch (RuntimeException ignored) {
                // The user's callback is responsible for its own exceptions; never crash the
                // watch dispatcher on a single bad payload.
            }
        }
    }

    @Override
    public AutoCloseable watchPrimary(String producerId, Consumer<PrimaryRecord> onChange) {
        Objects.requireNonNull(producerId, "producerId");
        Objects.requireNonNull(onChange, "onChange");
        ByteSequence key = primaryKey(producerId);
        Watch.Watcher watcher =
                client.getWatchClient()
                        .watch(
                                key,
                                response ->
                                        watchDispatcher.execute(
                                                () ->
                                                        dispatchPrimaryEvents(
                                                                response.getEvents(), onChange)));
        return watcher::close;
    }

    private void dispatchPrimaryEvents(List<WatchEvent> events, Consumer<PrimaryRecord> onChange) {
        for (WatchEvent event : events) {
            if (event.getEventType() == WatchEvent.EventType.DELETE) {
                continue;
            }
            try {
                byte[] bytes = event.getKeyValue().getValue().getBytes();
                PrimaryRecord record = PrimaryRecord.parseFrom(bytes);
                onChange.accept(record);
            } catch (InvalidProtocolBufferException | RuntimeException e) {
                // Log but do not crash the watch dispatcher — same rationale as
                // dispatchBackupEvents. Visible to operators so a sustained corrupt-payload
                // stream surfaces here before downstream verifiers flag missing provenance.
                System.err.println(
                        "[etcd-dispatch] dropped malformed payload: "
                                + e.getClass().getSimpleName());
            }
        }
    }

    // -------------------------------------------------------------------------
    // Node endpoints (prompt 02.07)
    // -------------------------------------------------------------------------

    @Override
    public void registerNodeEndpoint(String nodeId, String endpoint) {
        Objects.requireNonNull(nodeId, "nodeId");
        Objects.requireNonNull(endpoint, "endpoint");
        ByteSequence key = nodeKey(nodeId);
        ByteSequence value = ByteSequence.from(endpoint.getBytes(StandardCharsets.UTF_8));
        try {
            client.getKVClient().put(key, value).get(rpcTimeout.toMillis(), TimeUnit.MILLISECONDS);
            markSuccess();
        } catch (TimeoutException | ExecutionException e) {
            markFailure();
            throw new EtcdUnavailableException(
                    "registerNodeEndpoint failed for " + nodeId + ": " + e.getMessage(), e);
        } catch (InterruptedException e) {
            markFailure();
            Thread.currentThread().interrupt();
            throw new EtcdUnavailableException("interrupted during registerNodeEndpoint", e);
        }
    }

    @Override
    public Optional<String> getNodeEndpoint(String nodeId) {
        Objects.requireNonNull(nodeId, "nodeId");
        ByteSequence key = nodeKey(nodeId);
        try {
            GetResponse response =
                    client.getKVClient().get(key).get(rpcTimeout.toMillis(), TimeUnit.MILLISECONDS);
            markSuccess();
            if (response.getCount() == 0) {
                return Optional.empty();
            }
            return Optional.of(
                    response.getKvs().get(0).getValue().toString(StandardCharsets.UTF_8));
        } catch (TimeoutException | ExecutionException e) {
            markFailure();
            throw new EtcdUnavailableException(
                    "getNodeEndpoint failed for " + nodeId + ": " + e.getMessage(), e);
        } catch (InterruptedException e) {
            markFailure();
            Thread.currentThread().interrupt();
            throw new EtcdUnavailableException("interrupted during getNodeEndpoint", e);
        }
    }

    // -------------------------------------------------------------------------
    // Active set (prompt 02.07b)
    // -------------------------------------------------------------------------

    @Override
    public Optional<ActiveSet> getActiveSet(String producerId) {
        Objects.requireNonNull(producerId, "producerId");
        ByteSequence key = activeSetKey(producerId);
        try {
            GetResponse response =
                    client.getKVClient().get(key).get(rpcTimeout.toMillis(), TimeUnit.MILLISECONDS);
            markSuccess();
            if (response.getCount() == 0) {
                return Optional.empty();
            }
            byte[] valueBytes = response.getKvs().get(0).getValue().getBytes();
            try {
                return Optional.of(ActiveSet.fromProto(ActiveSetRecord.parseFrom(valueBytes)));
            } catch (InvalidProtocolBufferException e) {
                throw new EtcdUnavailableException(
                        "corrupt ActiveSetRecord at " + key.toString(StandardCharsets.UTF_8), e);
            }
        } catch (TimeoutException | ExecutionException e) {
            markFailure();
            throw new EtcdUnavailableException(
                    "active-set read failed for " + producerId + ": " + e.getMessage(), e);
        } catch (InterruptedException e) {
            markFailure();
            Thread.currentThread().interrupt();
            throw new EtcdUnavailableException("interrupted during active-set read", e);
        }
    }

    @Override
    public boolean compareAndSwapActiveSet(
            String producerId, long expectedGeneration, ActiveSet next) {
        Objects.requireNonNull(producerId, "producerId");
        Objects.requireNonNull(next, "next");
        if (expectedGeneration < 0) {
            throw new IllegalArgumentException(
                    "expectedGeneration must be non-negative: " + expectedGeneration);
        }
        if (next.generation() <= expectedGeneration) {
            throw new IllegalArgumentException(
                    "next generation "
                            + next.generation()
                            + " must be > expected "
                            + expectedGeneration);
        }
        ByteSequence key = activeSetKey(producerId);
        ByteSequence value = ByteSequence.from(next.toProto().toByteArray());
        KV kv = client.getKVClient();
        try {
            TxnResponse response;
            if (expectedGeneration == 0) {
                // Initial write — succeed only if the key is currently absent.
                response =
                        kv.txn()
                                .If(new Cmp(key, Cmp.Op.EQUAL, CmpTarget.modRevision(0)))
                                .Then(Op.put(key, value, PutOption.DEFAULT))
                                .commit()
                                .get(rpcTimeout.toMillis(), TimeUnit.MILLISECONDS);
                markSuccess();
                return response.isSucceeded();
            }
            // CAS path — read the current value, verify generation matches what we expect, then
            // commit the new value comparing against the exact bytes we just read. Same pattern
            // as tryBecomePrimary so behaviour is uniform across the two CAS paths.
            Optional<ActiveSet> current = getActiveSet(producerId);
            if (current.isEmpty() || current.get().generation() != expectedGeneration) {
                return false;
            }
            ByteSequence currentBytes = ByteSequence.from(current.get().toProto().toByteArray());
            response =
                    kv.txn()
                            .If(new Cmp(key, Cmp.Op.EQUAL, CmpTarget.value(currentBytes)))
                            .Then(Op.put(key, value, PutOption.DEFAULT))
                            .commit()
                            .get(rpcTimeout.toMillis(), TimeUnit.MILLISECONDS);
            markSuccess();
            return response.isSucceeded();
        } catch (TimeoutException | ExecutionException e) {
            markFailure();
            throw new EtcdUnavailableException(
                    "active-set CAS failed for " + producerId + ": " + e.getMessage(), e);
        } catch (InterruptedException e) {
            markFailure();
            Thread.currentThread().interrupt();
            throw new EtcdUnavailableException("interrupted during active-set CAS", e);
        }
    }

    @Override
    public AutoCloseable watchActiveSet(String producerId, Consumer<ActiveSet> onChange) {
        Objects.requireNonNull(producerId, "producerId");
        Objects.requireNonNull(onChange, "onChange");
        ByteSequence key = activeSetKey(producerId);
        Watch.Watcher watcher =
                client.getWatchClient()
                        .watch(
                                key,
                                response ->
                                        watchDispatcher.execute(
                                                () ->
                                                        dispatchActiveSetEvents(
                                                                response.getEvents(), onChange)));
        return watcher::close;
    }

    private void dispatchActiveSetEvents(List<WatchEvent> events, Consumer<ActiveSet> onChange) {
        for (WatchEvent event : events) {
            if (event.getEventType() == WatchEvent.EventType.DELETE) {
                continue;
            }
            try {
                byte[] bytes = event.getKeyValue().getValue().getBytes();
                ActiveSet record = ActiveSet.fromProto(ActiveSetRecord.parseFrom(bytes));
                onChange.accept(record);
            } catch (InvalidProtocolBufferException | RuntimeException e) {
                // Log but do not crash the watch dispatcher — same rationale as
                // dispatchBackupEvents.
                System.err.println(
                        "[etcd-dispatch] dropped malformed payload: "
                                + e.getClass().getSimpleName());
            }
        }
    }

    // -------------------------------------------------------------------------
    // Lifecycle / helpers
    // -------------------------------------------------------------------------

    // -------------------------------------------------------------------------
    // Migration lock (prompt 04.05)
    // -------------------------------------------------------------------------

    /**
     * In-process map from {@code lock-token → leaseId} so {@link #releaseMigrationLock} can revoke
     * the etcd lease (and therefore release the lock key) without re-reading the lock value. The
     * lock token is the source of truth — etcd may still hold a stale entry under TTL race
     * conditions, but the holder's revoke call clears it deterministically.
     */
    private final java.util.Map<String, Long> migrationLockLeases =
            new java.util.concurrent.ConcurrentHashMap<>();

    @Override
    public Optional<String> tryAcquireMigrationLock(
            String producerId, String holderNodeId, Duration ttl) {
        Objects.requireNonNull(producerId, "producerId");
        Objects.requireNonNull(holderNodeId, "holderNodeId");
        Objects.requireNonNull(ttl, "ttl");
        if (ttl.isZero() || ttl.isNegative()) {
            throw new IllegalArgumentException("ttl must be positive");
        }
        ByteSequence key = migrationLockKey(producerId);
        String token = java.util.UUID.randomUUID().toString();
        ByteSequence value =
                ByteSequence.from((holderNodeId + ":" + token).getBytes(StandardCharsets.UTF_8));
        try {
            long leaseId =
                    client.getLeaseClient()
                            .grant(ttl.toSeconds())
                            .get(rpcTimeout.toMillis(), TimeUnit.MILLISECONDS)
                            .getID();
            PutOption putOpt = PutOption.builder().withLeaseId(leaseId).build();
            TxnResponse resp =
                    client.getKVClient()
                            .txn()
                            .If(new Cmp(key, Cmp.Op.EQUAL, CmpTarget.modRevision(0)))
                            .Then(Op.put(key, value, putOpt))
                            .commit()
                            .get(rpcTimeout.toMillis(), TimeUnit.MILLISECONDS);
            markSuccess();
            if (!resp.isSucceeded()) {
                // Another holder already has the lock — revoke our just-granted lease so we
                // don't leak it on the server side.
                client.getLeaseClient().revoke(leaseId);
                return Optional.empty();
            }
            migrationLockLeases.put(token, leaseId);
            return Optional.of(token);
        } catch (TimeoutException | ExecutionException e) {
            markFailure();
            throw new EtcdUnavailableException(
                    "migration-lock acquire failed for " + producerId + ": " + e.getMessage(), e);
        } catch (InterruptedException e) {
            markFailure();
            Thread.currentThread().interrupt();
            throw new EtcdUnavailableException("interrupted during migration-lock acquire", e);
        }
    }

    @Override
    public void releaseMigrationLock(String producerId, String lockToken) {
        Objects.requireNonNull(producerId, "producerId");
        Objects.requireNonNull(lockToken, "lockToken");
        Long leaseId = migrationLockLeases.remove(lockToken);
        if (leaseId == null) {
            // Token unknown to this process — either already released or acquired by a different
            // process. No-op is correct per the interface contract.
            return;
        }
        try {
            client.getLeaseClient()
                    .revoke(leaseId)
                    .get(rpcTimeout.toMillis(), TimeUnit.MILLISECONDS);
            markSuccess();
        } catch (TimeoutException | ExecutionException e) {
            markFailure();
            // Lease revocation failed — the lock will still expire when the TTL elapses, so we
            // surface this as a non-fatal log line. A lingering migration lock is preferable to a
            // crashed release path.
            System.err.println(
                    "[migration-lock] revoke failed for "
                            + producerId
                            + ": "
                            + e.getClass().getSimpleName()
                            + ": "
                            + e.getMessage()
                            + " — TTL will expire it");
        } catch (InterruptedException e) {
            markFailure();
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public Optional<String> currentMigrationLockHolder(String producerId) {
        Objects.requireNonNull(producerId, "producerId");
        ByteSequence key = migrationLockKey(producerId);
        try {
            GetResponse resp =
                    client.getKVClient().get(key).get(rpcTimeout.toMillis(), TimeUnit.MILLISECONDS);
            markSuccess();
            if (resp.getCount() == 0) {
                return Optional.empty();
            }
            String value = resp.getKvs().get(0).getValue().toString(StandardCharsets.UTF_8);
            // Stored form is "holderNodeId:token" — strip the token.
            int colon = value.indexOf(':');
            return Optional.of(colon < 0 ? value : value.substring(0, colon));
        } catch (TimeoutException | ExecutionException e) {
            markFailure();
            throw new EtcdUnavailableException(
                    "migration-lock holder read failed for " + producerId + ": " + e.getMessage(),
                    e);
        } catch (InterruptedException e) {
            markFailure();
            Thread.currentThread().interrupt();
            throw new EtcdUnavailableException("interrupted during migration-lock read", e);
        }
    }

    private static ByteSequence migrationLockKey(String producerId) {
        return ByteSequence.from(
                ("/onde/migrations/" + producerId).getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public void close() {
        watchDispatcher.shutdownNow();
        if (ownsClient) {
            client.close();
        }
    }

    private Optional<PrimaryRecord> readCurrent(KV kv, ByteSequence key)
            throws InterruptedException, ExecutionException, TimeoutException {
        GetResponse response = kv.get(key).get(rpcTimeout.toMillis(), TimeUnit.MILLISECONDS);
        if (response.getCount() == 0) {
            return Optional.empty();
        }
        byte[] valueBytes = response.getKvs().get(0).getValue().getBytes();
        try {
            return Optional.of(PrimaryRecord.parseFrom(valueBytes));
        } catch (InvalidProtocolBufferException e) {
            throw new EtcdUnavailableException(
                    "corrupt PrimaryRecord at " + key.toString(StandardCharsets.UTF_8), e);
        }
    }

    private static ByteSequence primaryKey(String producerId) {
        return ByteSequence.from(
                ("/onde/producers/" + producerId + "/primary").getBytes(StandardCharsets.UTF_8));
    }

    private static ByteSequence backupKey(String producerId) {
        return ByteSequence.from(
                ("/onde/cluster/backups/" + producerId).getBytes(StandardCharsets.UTF_8));
    }

    private static ByteSequence nodeKey(String nodeId) {
        return ByteSequence.from(
                ("/onde/cluster/nodes/" + nodeId).getBytes(StandardCharsets.UTF_8));
    }

    private static ByteSequence activeSetKey(String producerId) {
        return ByteSequence.from(
                ("/onde/cluster/active-set/" + producerId).getBytes(StandardCharsets.UTF_8));
    }

    private static ByteSequence encode(String nodeId, long generation) {
        PrimaryRecord record =
                PrimaryRecord.newBuilder().setNodeId(nodeId).setGeneration(generation).build();
        return ByteSequence.from(record.toByteArray());
    }
}
