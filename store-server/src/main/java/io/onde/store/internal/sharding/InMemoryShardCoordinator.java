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

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntConsumer;

/**
 * In-process implementation of {@link ShardCoordinator}. Used by tests and single-node deployments
 * where there are no peers to coordinate with — the CAS still runs, just against a local atomic.
 *
 * <p>Watches fire synchronously on the mutating thread. Suitable for tests; production setups with
 * multiple watchers should prefer {@link EtcdShardCoordinator}.
 */
public final class InMemoryShardCoordinator implements ShardCoordinator {

    private final Map<String, AtomicInteger> counts = new ConcurrentHashMap<>();
    private final Map<String, CopyOnWriteArrayList<IntConsumer>> watchers =
            new ConcurrentHashMap<>();

    @Override
    public int currentShardCount(String producerId) {
        Objects.requireNonNull(producerId, "producerId");
        AtomicInteger n = counts.get(producerId);
        return n == null ? 1 : n.get();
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
        AtomicInteger n = counts.computeIfAbsent(producerId, k -> new AtomicInteger(1));
        if (!n.compareAndSet(expected, proposed)) {
            return false;
        }
        fireWatchers(producerId, proposed);
        return true;
    }

    @Override
    public AutoCloseable watchShardCount(String producerId, IntConsumer onChange) {
        Objects.requireNonNull(producerId, "producerId");
        Objects.requireNonNull(onChange, "onChange");
        CopyOnWriteArrayList<IntConsumer> list =
                watchers.computeIfAbsent(producerId, k -> new CopyOnWriteArrayList<>());
        list.add(onChange);
        return () -> list.remove(onChange);
    }

    private void fireWatchers(String producerId, int newCount) {
        CopyOnWriteArrayList<IntConsumer> list = watchers.get(producerId);
        if (list == null) {
            return;
        }
        for (IntConsumer c : list) {
            try {
                c.accept(newCount);
            } catch (RuntimeException ignored) {
                // Watcher exceptions never block other watchers — same convention as
                // InMemoryCoordinationStore in coordination/.
            }
        }
    }
}
