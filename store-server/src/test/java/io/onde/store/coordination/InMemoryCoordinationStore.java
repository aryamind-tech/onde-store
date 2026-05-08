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
package io.onde.store.coordination;

import io.onde.proto.coordination.PrimaryRecord;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import io.onde.store.internal.coordination.ActiveSet;
import io.onde.store.internal.coordination.EtcdCoordinator;
import io.onde.store.internal.coordination.EtcdUnavailableException;
/**
 * Test double for {@link CoordinationStore}. Holds a {@link ConcurrentHashMap} keyed by producerId
 * for primary records, plus per-producer backup lists and per-node endpoints. CAS via {@link
 * Map#compute}; watches via in-process listener lists invoked synchronously on mutation.
 *
 * <p>{@link #setUnavailable} flips the store into "etcd is down" mode where every read/write throws
 * {@link EtcdUnavailableException} — used to verify the open-on-unavailable policy.
 */
public class InMemoryCoordinationStore implements CoordinationStore {

    private final Map<String, PrimaryRecord> records = new ConcurrentHashMap<>();
    private final Map<String, List<String>> backups = new ConcurrentHashMap<>();
    private final Map<String, String> nodeEndpoints = new ConcurrentHashMap<>();
    private final Map<String, ActiveSet> activeSets = new ConcurrentHashMap<>();
    private final Map<String, CopyOnWriteArrayList<Consumer<List<String>>>> backupWatchers =
            new ConcurrentHashMap<>();
    private final Map<String, CopyOnWriteArrayList<Consumer<PrimaryRecord>>> primaryWatchers =
            new ConcurrentHashMap<>();
    private final Map<String, CopyOnWriteArrayList<Consumer<ActiveSet>>> activeSetWatchers =
            new ConcurrentHashMap<>();
    private final AtomicBoolean unavailable = new AtomicBoolean(false);

    public void setUnavailable(boolean unavailable) {
        this.unavailable.set(unavailable);
    }

    @Override
    public boolean tryBecomePrimary(
            String producerId, long expectedGeneration, long newGeneration, String thisNodeId) {
        if (unavailable.get()) {
            throw new EtcdUnavailableException("simulated outage", new RuntimeException());
        }
        boolean[] won = new boolean[1];
        PrimaryRecord[] newRecord = new PrimaryRecord[1];
        records.compute(
                producerId,
                (k, current) -> {
                    long currentGen = current == null ? 0L : current.getGeneration();
                    if (currentGen != expectedGeneration) {
                        won[0] = false;
                        return current;
                    }
                    won[0] = true;
                    newRecord[0] =
                            PrimaryRecord.newBuilder()
                                    .setNodeId(thisNodeId)
                                    .setGeneration(newGeneration)
                                    .build();
                    return newRecord[0];
                });
        if (won[0]) {
            firePrimaryWatchers(producerId, newRecord[0]);
        }
        return won[0];
    }

    @Override
    public Optional<PrimaryRecord> getCurrentPrimary(String producerId) {
        if (unavailable.get()) {
            throw new EtcdUnavailableException("simulated outage", new RuntimeException());
        }
        return Optional.ofNullable(records.get(producerId));
    }

    @Override
    public void registerBackup(String producerId, String nodeId) {
        if (unavailable.get()) {
            throw new EtcdUnavailableException("simulated outage", new RuntimeException());
        }
        List<String> snapshot;
        synchronized (backups) {
            LinkedHashSet<String> set =
                    new LinkedHashSet<>(backups.getOrDefault(producerId, List.of()));
            set.add(nodeId);
            snapshot = List.copyOf(new ArrayList<>(set));
            backups.put(producerId, snapshot);
        }
        fireBackupWatchers(producerId, snapshot);
    }

    @Override
    public void deregisterBackup(String producerId, String nodeId) {
        if (unavailable.get()) {
            throw new EtcdUnavailableException("simulated outage", new RuntimeException());
        }
        List<String> snapshot;
        synchronized (backups) {
            List<String> current = backups.getOrDefault(producerId, List.of());
            if (!current.contains(nodeId)) {
                return;
            }
            List<String> next = new ArrayList<>(current);
            next.remove(nodeId);
            snapshot = List.copyOf(next);
            backups.put(producerId, snapshot);
        }
        fireBackupWatchers(producerId, snapshot);
    }

    @Override
    public List<String> listBackups(String producerId) {
        if (unavailable.get()) {
            throw new EtcdUnavailableException("simulated outage", new RuntimeException());
        }
        return List.copyOf(backups.getOrDefault(producerId, List.of()));
    }

    @Override
    public AutoCloseable watchBackups(String producerId, Consumer<List<String>> onChange) {
        backupWatchers.computeIfAbsent(producerId, k -> new CopyOnWriteArrayList<>()).add(onChange);
        return () ->
                backupWatchers
                        .getOrDefault(producerId, new CopyOnWriteArrayList<>())
                        .remove(onChange);
    }

    @Override
    public AutoCloseable watchPrimary(String producerId, Consumer<PrimaryRecord> onChange) {
        primaryWatchers
                .computeIfAbsent(producerId, k -> new CopyOnWriteArrayList<>())
                .add(onChange);
        return () ->
                primaryWatchers
                        .getOrDefault(producerId, new CopyOnWriteArrayList<>())
                        .remove(onChange);
    }

    @Override
    public void registerNodeEndpoint(String nodeId, String endpoint) {
        if (unavailable.get()) {
            throw new EtcdUnavailableException("simulated outage", new RuntimeException());
        }
        nodeEndpoints.put(nodeId, endpoint);
    }

    @Override
    public Optional<String> getNodeEndpoint(String nodeId) {
        if (unavailable.get()) {
            throw new EtcdUnavailableException("simulated outage", new RuntimeException());
        }
        return Optional.ofNullable(nodeEndpoints.get(nodeId));
    }

    @Override
    public Optional<ActiveSet> getActiveSet(String producerId) {
        if (unavailable.get()) {
            throw new EtcdUnavailableException("simulated outage", new RuntimeException());
        }
        return Optional.ofNullable(activeSets.get(producerId));
    }

    @Override
    public boolean compareAndSwapActiveSet(
            String producerId, long expectedGeneration, ActiveSet next) {
        if (unavailable.get()) {
            throw new EtcdUnavailableException("simulated outage", new RuntimeException());
        }
        boolean[] won = new boolean[1];
        ActiveSet[] applied = new ActiveSet[1];
        activeSets.compute(
                producerId,
                (k, current) -> {
                    long currentGen = current == null ? 0L : current.generation();
                    if (currentGen != expectedGeneration) {
                        won[0] = false;
                        return current;
                    }
                    won[0] = true;
                    applied[0] = next;
                    return next;
                });
        if (won[0]) {
            fireActiveSetWatchers(producerId, applied[0]);
        }
        return won[0];
    }

    @Override
    public AutoCloseable watchActiveSet(String producerId, Consumer<ActiveSet> onChange) {
        activeSetWatchers
                .computeIfAbsent(producerId, k -> new CopyOnWriteArrayList<>())
                .add(onChange);
        return () ->
                activeSetWatchers
                        .getOrDefault(producerId, new CopyOnWriteArrayList<>())
                        .remove(onChange);
    }

    private void fireActiveSetWatchers(String producerId, ActiveSet snapshot) {
        CopyOnWriteArrayList<Consumer<ActiveSet>> watchers = activeSetWatchers.get(producerId);
        if (watchers == null) {
            return;
        }
        for (Consumer<ActiveSet> w : watchers) {
            try {
                w.accept(snapshot);
            } catch (RuntimeException ignored) {
                // best-effort
            }
        }
    }

    private void fireBackupWatchers(String producerId, List<String> snapshot) {
        CopyOnWriteArrayList<Consumer<List<String>>> watchers = backupWatchers.get(producerId);
        if (watchers == null) {
            return;
        }
        for (Consumer<List<String>> w : watchers) {
            try {
                w.accept(snapshot);
            } catch (RuntimeException ignored) {
                // best-effort, mirror EtcdCoordinator behaviour
            }
        }
    }

    private void firePrimaryWatchers(String producerId, PrimaryRecord record) {
        CopyOnWriteArrayList<Consumer<PrimaryRecord>> watchers = primaryWatchers.get(producerId);
        if (watchers == null) {
            return;
        }
        for (Consumer<PrimaryRecord> w : watchers) {
            try {
                w.accept(record);
            } catch (RuntimeException ignored) {
                // best-effort
            }
        }
    }

    // -------------------------------------------------------------------------
    // Migration lock (prompt 04.05)
    // -------------------------------------------------------------------------

    private final java.util.Map<String, MigrationLockEntry> migrationLocks =
            new ConcurrentHashMap<>();

    private record MigrationLockEntry(String token, String holderNodeId) {}

    @Override
    public Optional<String> tryAcquireMigrationLock(
            String producerId, String holderNodeId, java.time.Duration ttl) {
        if (unavailable.get()) {
            throw new EtcdUnavailableException("simulated outage", new RuntimeException());
        }
        String token = java.util.UUID.randomUUID().toString();
        MigrationLockEntry entry = new MigrationLockEntry(token, holderNodeId);
        MigrationLockEntry prior = migrationLocks.putIfAbsent(producerId, entry);
        if (prior != null) {
            return Optional.empty();
        }
        return Optional.of(token);
    }

    @Override
    public void releaseMigrationLock(String producerId, String lockToken) {
        if (unavailable.get()) {
            throw new EtcdUnavailableException("simulated outage", new RuntimeException());
        }
        migrationLocks.compute(
                producerId,
                (k, current) -> {
                    if (current == null || !current.token().equals(lockToken)) {
                        return current;
                    }
                    return null;
                });
    }

    @Override
    public Optional<String> currentMigrationLockHolder(String producerId) {
        if (unavailable.get()) {
            throw new EtcdUnavailableException("simulated outage", new RuntimeException());
        }
        MigrationLockEntry entry = migrationLocks.get(producerId);
        return entry == null ? Optional.empty() : Optional.of(entry.holderNodeId());
    }
}
