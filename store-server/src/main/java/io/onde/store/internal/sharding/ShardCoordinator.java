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

import java.util.function.IntConsumer;

/**
 * Cluster-wide agreement on the current shard count for a producer (T5 §10.1, prompt 04.04).
 *
 * <p>When {@link ShardManager} crosses the auto-split threshold it has to coordinate with peers —
 * every node serving the same producerId needs to agree on "this producer now has N shards" before
 * any one of them starts routing keys to the new shard. This interface is the seam: a single {@link
 * #tryAdvanceShardCount(String, int, int)} CAS that promotes the count from {@code expected} to
 * {@code proposed}, and a watch hook so peers learn about the new count.
 *
 * <h2>Implementations</h2>
 *
 * <ul>
 *   <li>{@link InMemoryShardCoordinator} — single-process, used by tests and single-node setups
 *       where there's nothing to coordinate.
 *   <li>{@link EtcdShardCoordinator} — production: stores the count under {@code
 *       /onde/producers/{producerId}/shard_count} via a jetcd CAS transaction. Per the prompt,
 *       "shard creation requires coordination — one-time etcd operation per new shard".
 * </ul>
 */
public interface ShardCoordinator {

    /**
     * Read the current shard count for {@code producerId}. Returns 1 (the minimum) if no shard
     * count has been published yet — every producer starts with one shard.
     */
    int currentShardCount(String producerId);

    /**
     * Atomically advance the shard count from {@code expected} to {@code proposed}. Returns {@code
     * true} on success; {@code false} if a concurrent peer already advanced past {@code expected}.
     *
     * @throws IllegalArgumentException if {@code proposed <= expected} or {@code expected < 1}
     */
    boolean tryAdvanceShardCount(String producerId, int expected, int proposed);

    /**
     * Watch shard-count changes for {@code producerId}. {@code onChange} fires once per advance
     * with the new count. The returned {@link AutoCloseable} cancels the watch.
     */
    AutoCloseable watchShardCount(String producerId, IntConsumer onChange);
}
