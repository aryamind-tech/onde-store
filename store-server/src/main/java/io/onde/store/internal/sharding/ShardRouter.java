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

import java.util.Objects;
import java.util.zip.CRC32;

/**
 * Deterministic event-key → shard-index routing for {@link ShardManager} (T5 §10.1, prompt 04.04).
 *
 * <p>Routing is {@code CRC32(eventKey) % numShards} — fast, deterministic, and gives a roughly
 * uniform distribution across shards on typical key sets. Same {@code (eventKey, numShards)} pair
 * always returns the same shard, so per-key ordering is preserved <em>within a stable shard
 * count</em>. When the framework auto-splits to add a new shard, some keys legitimately re-route to
 * the new shard for subsequent writes — the per-shard hash chain still proves total order on each
 * shard, and cross-shard ordering is causal-only via {@code intended_after} (T5 §10.1).
 *
 * <p><strong>Caveat — keys move on resharding.</strong> CRC32-mod-N is not a stable consistent
 * hash: doubling N means roughly half the key universe re-routes. Onde's contract is per-shard
 * total order, not per-key global order, so this is acceptable; downstream consumers that need
 * strict per-key ordering across resharding events should use {@code intended_after} causal
 * predecessors (T2.5.3 L2). A future optimisation could swap in a Karger-style ring to minimise key
 * motion, but it is out of scope for this prompt.
 */
public final class ShardRouter {

    private ShardRouter() {
        // utility class — not instantiable
    }

    /**
     * Compute the shard index for the given event key.
     *
     * @param eventKey non-null routing key — typically the developer-provided event key (e.g. an
     *     account-id or order-id). Empty bytes are accepted and route to a stable shard.
     * @param numShards positive shard count
     * @return shard index in {@code [0, numShards)}
     * @throws IllegalArgumentException if {@code numShards <= 0}
     */
    public static int route(byte[] eventKey, int numShards) {
        Objects.requireNonNull(eventKey, "eventKey");
        if (numShards <= 0) {
            throw new IllegalArgumentException("numShards must be positive, got " + numShards);
        }
        if (numShards == 1) {
            return 0;
        }
        CRC32 crc = new CRC32();
        crc.update(eventKey, 0, eventKey.length);
        // CRC32 returns an unsigned int packed into a long. Take it mod numShards directly — the
        // value is non-negative so % yields a non-negative result.
        return (int) (crc.getValue() % numShards);
    }
}
