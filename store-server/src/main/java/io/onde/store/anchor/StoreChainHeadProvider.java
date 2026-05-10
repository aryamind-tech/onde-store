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
package io.onde.store.anchor;

import java.util.List;

/**
 * SPI for sampling the current chain head of every producer hosted by this Store node (D50.3,
 * prompt 09.14). The store implements this against its in-memory ProducerContext map; tests provide
 * a fixed-state implementation.
 *
 * <p>The Store may host many producers per node; on each anchor tick the scheduler walks the
 * configured producer set (via {@link #producerIds()}) and emits one anchor per producer that has a
 * non-null chain head. Producers with no events yet are skipped silently — anchors are meaningless
 * for an empty chain.
 */
public interface StoreChainHeadProvider {

    /** All producer ids hosted by this node that should receive periodic anchors. */
    List<String> producerIds();

    /** 32-byte SHA-256 chain-head bytes for the named producer; null if no events yet. */
    byte[] currentHeadHash(String producerId);

    /** Current HLC value to use for the anchor event on the named producer. */
    long currentHlc(String producerId);
}
