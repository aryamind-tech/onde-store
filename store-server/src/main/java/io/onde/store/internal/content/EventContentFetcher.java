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
package io.onde.store.internal.content;

import io.onde.protocol.content.ContentRef;
import io.onde.protocol.content.ContentRefCodec;
import io.onde.protocol.content.OndeContent;
import io.onde.protocol.content.PayloadMode;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.store.producer.ProducerContext;
import io.onde.verify.content.ContentVerifier;
import java.util.Iterator;
import java.util.Objects;

/**
 * Service-layer fetcher for the {@code GET /events/{id}/content} surface (PM.01, spec v2.4).
 *
 * <p>Given an event hash, walks the chain to find the event, decodes its {@link ContentRef} if it
 * is a by-reference event, and runs full content verification through {@link ContentVerifier}.
 * Returns a structured {@link Result} carrying the verification outcome and (for verified fetches)
 * the {@link ContentRef} the consumer can use to obtain the bytes themselves.
 *
 * <p><strong>Transport binding (follow-up).</strong> The gRPC RPC and REST endpoint that wrap this
 * fetcher land in a separate prompt — they require {@code onde_node_service.proto} to gain a {@code
 * FetchEventContent} RPC and a streaming bytes response, plus the SDK / CLI client surfaces. The
 * fetcher itself is transport-agnostic so those bindings can land independently.
 */
public final class EventContentFetcher {

    private final ProducerContext context;
    private final ContentVerifier verifier;

    public EventContentFetcher(ProducerContext context, ContentVerifier verifier) {
        this.context = Objects.requireNonNull(context, "context");
        this.verifier = Objects.requireNonNull(verifier, "verifier");
    }

    /** Look up {@code eventHash} in the chain and return the full-content verification outcome. */
    public Result fetch(EventHash eventHash) {
        Objects.requireNonNull(eventHash, "eventHash");
        OndeEvent found = findByHash(eventHash);
        if (found == null) {
            return Result.notFound(eventHash);
        }
        if (OndeContent.payloadMode(found) != PayloadMode.BY_REFERENCE) {
            return Result.notByReference(found);
        }
        ContentRef ref;
        try {
            ref = ContentRefCodec.decode(found.payload());
        } catch (IllegalArgumentException e) {
            return Result.malformedRef(found, e.getMessage());
        }
        ContentVerifier.Result vr = verifier.verify(ref);
        return Result.fromVerifierResult(found, ref, vr);
    }

    private OndeEvent findByHash(EventHash target) {
        Iterator<OndeEvent> it = context.events();
        while (it.hasNext()) {
            OndeEvent e = it.next();
            if (e.hash().equals(target)) {
                return e;
            }
        }
        return null;
    }

    /**
     * Outcome of {@link #fetch}. Use {@link Outcome} for control flow; callers that want to
     * actually read content bytes use {@link #ref()} on a {@code VERIFIED} result and resolve the
     * URI themselves (the fetcher already verified the hash matched, so this is safe).
     */
    public record Result(
            Outcome outcome,
            EventHash eventHash,
            OndeEvent event,
            ContentRef ref,
            ContentVerifier.Result verification,
            String message) {

        public Result {
            Objects.requireNonNull(outcome, "outcome");
            Objects.requireNonNull(eventHash, "eventHash");
            Objects.requireNonNull(message, "message");
        }

        public boolean ok() {
            return outcome == Outcome.VERIFIED;
        }

        static Result notFound(EventHash hash) {
            return new Result(
                    Outcome.NOT_FOUND, hash, null, null, null, "no event with hash " + hash);
        }

        static Result notByReference(OndeEvent event) {
            return new Result(
                    Outcome.NOT_BY_REFERENCE,
                    event.hash(),
                    event,
                    null,
                    null,
                    "event is inline; the chain already carries the bytes — no resolution needed");
        }

        static Result malformedRef(OndeEvent event, String detail) {
            return new Result(
                    Outcome.MALFORMED_REF,
                    event.hash(),
                    event,
                    null,
                    null,
                    "by-reference event but payload does not decode as ContentRef: " + detail);
        }

        static Result fromVerifierResult(
                OndeEvent event, ContentRef ref, ContentVerifier.Result vr) {
            Outcome outcome =
                    switch (vr.outcome()) {
                        case VERIFIED -> Outcome.VERIFIED;
                        case HASH_MISMATCH -> Outcome.REFERENTIAL_INTEGRITY_BROKEN;
                        case SIZE_MISMATCH -> Outcome.REFERENTIAL_INTEGRITY_BROKEN;
                        case UNSUPPORTED_SCHEME -> Outcome.UNSUPPORTED_SCHEME;
                        case RESOLVER_FAILED -> Outcome.RESOLVER_FAILED;
                    };
            return new Result(outcome, event.hash(), event, ref, vr, vr.message());
        }
    }

    public enum Outcome {
        VERIFIED,
        NOT_FOUND,
        NOT_BY_REFERENCE,
        MALFORMED_REF,
        UNSUPPORTED_SCHEME,
        RESOLVER_FAILED,
        /**
         * Hash or size mismatch between the resolved content and the chain-bound ContentRef. The
         * audit trail is intact — the customer's storage layer is the side that diverged.
         */
        REFERENTIAL_INTEGRITY_BROKEN
    }
}
