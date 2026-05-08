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
package io.onde.store.sharding;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

import io.onde.store.internal.sharding.ShardManager;
/**
 * Consumer-side declaration that selects which producer (and optionally which shard) a method or
 * type subscribes to (T5 §10.1, prompt 04.04).
 *
 * <h2>Variants</h2>
 *
 * <ul>
 *   <li>{@code @OndeConsumer(from = "payments")} — consumes from <em>all</em> shards. The merged
 *       stream has total order <strong>per shard only</strong>; cross-shard ordering is causal (via
 *       {@code intended_after}) or undefined.
 *   <li>{@code @OndeConsumer(from = "payments", shard = 3)} — consumes from a single shard. Total
 *       order is preserved within that shard. Use when the consumer logic actually depends on a
 *       single ordered stream and the developer has chosen the routing key carefully so all
 *       relevant events land on the same shard.
 * </ul>
 *
 * <h2>Why this is a marker today</h2>
 *
 * <p>This annotation declares the consumer's contract; the runtime processor that wires annotated
 * methods to a live event stream is part of the broader Onde consumer framework and is not in scope
 * for prompt 04.04. The shard-manager API surface ({@link ShardManager#events()} and {@link
 * ShardManager#events(int)}) is what the eventual processor will call under the hood — exposing it
 * now keeps the shard-aware boundary stable for whoever lands the processor next.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target({ElementType.METHOD, ElementType.TYPE})
public @interface OndeConsumer {

    /** Producer id this consumer subscribes to (e.g. {@code "payments"}). Required. */
    String from();

    /**
     * Specific shard index, or {@link #ALL_SHARDS} (the default) to consume from every shard via
     * the merged stream.
     */
    int shard() default ALL_SHARDS;

    /** Sentinel for {@link #shard()} meaning "subscribe to every shard". */
    int ALL_SHARDS = -1;
}
