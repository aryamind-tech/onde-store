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

import io.onde.store.anchor.StoreTimeAnchoringConfig.TsaEndpoint;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Periodic anchor scheduler for the Store (D50.3, prompt 09.14). Same wire-up as {@code
 * io.onde.witness.core.anchor.TimeAnchorScheduler} but multi-producer aware: on each tick the
 * scheduler iterates {@link StoreChainHeadProvider#producerIds()} and emits one (or {@code
 * redundancy}) anchor per producer with a non-null chain head.
 *
 * <p>Restart-resume preservation: anchors are ordinary lifecycle leaves on each producer's chain.
 * On Store restart, the scheduler simply restarts ticking — the next tick after restart will append
 * a new anchor to whatever chain head is current at restart time. There is no per-producer "next
 * anchor due" durable state to preserve; the cadence is statistical, not deadline-bound.
 *
 * <p>Per D50.3, TSA failures are logged-and-skipped: a TSA outage must not block chain writes.
 */
public final class StoreTimeAnchorScheduler implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(StoreTimeAnchorScheduler.class);

    private final StoreTimeAnchoringConfig config;
    private final StoreChainHeadProvider chainHeadProvider;
    private final StoreTsaClient tsaClient;
    private final StoreAnchorEmitter emitter;
    private final AtomicInteger ticksFired = new AtomicInteger();
    private final AtomicInteger anchorsEmitted = new AtomicInteger();

    private ScheduledExecutorService executor;

    public StoreTimeAnchorScheduler(
            StoreTimeAnchoringConfig config,
            StoreChainHeadProvider chainHeadProvider,
            StoreTsaClient tsaClient,
            StoreAnchorEmitter emitter) {
        this.config = Objects.requireNonNull(config, "config");
        this.chainHeadProvider = Objects.requireNonNull(chainHeadProvider, "chainHeadProvider");
        this.tsaClient = Objects.requireNonNull(tsaClient, "tsaClient");
        this.emitter = Objects.requireNonNull(emitter, "emitter");
    }

    public synchronized void start() {
        if (!config.enabled()) {
            LOG.info("time anchoring disabled — store scheduler not started");
            return;
        }
        if (executor != null) {
            return;
        }
        executor =
                Executors.newSingleThreadScheduledExecutor(
                        r -> {
                            Thread t = new Thread(r, "onde-store-time-anchor");
                            t.setDaemon(true);
                            return t;
                        });
        long cadenceMs = config.cadence().toMillis();
        executor.scheduleAtFixedRate(this::tickSafe, cadenceMs, cadenceMs, TimeUnit.MILLISECONDS);
        LOG.info(
                "store time anchor scheduler started: cadence={}, redundancy={}, tsa_endpoints={}",
                config.cadence(),
                config.redundancy(),
                config.tsaEndpoints().size());
    }

    @Override
    public synchronized void close() {
        if (executor != null) {
            executor.shutdownNow();
            executor = null;
        }
    }

    /** Run one anchor cycle across all hosted producers. Tests call this directly. */
    public void tick() {
        ticksFired.incrementAndGet();
        if (!config.enabled()) {
            return;
        }
        for (String producerId : chainHeadProvider.producerIds()) {
            byte[] head = chainHeadProvider.currentHeadHash(producerId);
            if (head == null) {
                LOG.debug("no chain head for producer {} — skipping", producerId);
                continue;
            }
            byte[] digest = sha256(head);
            long hlc = chainHeadProvider.currentHlc(producerId);
            int wanted = Math.min(config.redundancy(), config.tsaEndpoints().size());
            int succeeded = 0;
            int attempted = 0;
            for (int i = 0; i < config.tsaEndpoints().size() && succeeded < wanted; i++) {
                TsaEndpoint endpoint = config.tsaEndpoints().get(i);
                attempted++;
                try {
                    byte[] token = tsaClient.requestToken(endpoint, digest);
                    emitter.emitAnchor(producerId, head, token, endpoint.identity(), hlc);
                    anchorsEmitted.incrementAndGet();
                    succeeded++;
                } catch (StoreTsaClient.TsaClientException e) {
                    LOG.warn(
                            "TSA {} failed during anchor tick for producer {} ({}); continuing",
                            endpoint.identity(),
                            producerId,
                            e.getMessage());
                } catch (RuntimeException e) {
                    LOG.warn(
                            "TSA {} threw {} during anchor tick for producer {}; continuing",
                            endpoint.identity(),
                            e.getClass().getSimpleName(),
                            producerId);
                }
            }
            if (succeeded == 0 && attempted > 0) {
                LOG.warn(
                        "all {} TSA(s) failed for producer {} this tick; chain integrity"
                                + " unaffected",
                        attempted,
                        producerId);
            }
        }
    }

    public int ticksFired() {
        return ticksFired.get();
    }

    public int anchorsEmitted() {
        return anchorsEmitted.get();
    }

    private void tickSafe() {
        try {
            tick();
        } catch (Throwable t) {
            LOG.error("unexpected error during anchor tick", t);
        }
    }

    private static byte[] sha256(byte[] in) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            return md.digest(in);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
}
