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
package io.onde.store.tag;

import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.tag.OndeTag;
import io.onde.protocol.tag.TagAlreadyExistsException;
import io.onde.protocol.tag.TagEventCodec;
import io.onde.protocol.tag.TagName;
import io.onde.protocol.tag.TagProducerId;
import io.onde.protocol.tag.proto.TagEvent;
import io.onde.store.producer.ProducerContext;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Producer-side tag-registry handle (T17, prompt 04.02). Returned by {@link
 * ProducerContext#tags()}; combines a create path (writes to the {@code tags/<producerId>} sibling
 * chain) with lookup and list paths.
 *
 * <h2>Create flow</h2>
 *
 * <ol>
 *   <li>Validate the tag name via {@link TagName#validate}.
 *   <li>Walk the sibling chain to confirm no existing tag uses this name. Reject duplicates with
 *       {@link TagAlreadyExistsException} — tags are immutable.
 *   <li>Encode the {@link TagEvent} payload (with {@code "OTC1"} magic).
 *   <li>Append to the {@code tags/<producerId>} chain via the sibling {@link ProducerContext}. The
 *       append + CAS provide invariant I2 (no chain break) for the tags chain — same guarantee data
 *       chains have. The OndeEvent's ECDSA signature over the canonical preimage is the
 *       authoritative attribution; the {@code signed_by} field on the TagEvent is a fast-inspection
 *       convenience.
 * </ol>
 *
 * <h2>Lookup &amp; list flows</h2>
 *
 * <p>Both walk the tags chain end-to-end. The chain is small (one entry per tag — typically tens or
 * low hundreds per producer over a multi-year horizon), so a linear scan is fine and avoids needing
 * a separate name → hash index. If a producer ever publishes more than a few thousand tags, an
 * in-memory cache should be added — out of scope for this prompt.
 *
 * <p>{@link #lookup(String)} short-circuits at the first match (chain order is insertion order, and
 * duplicate names are rejected at create time, so the first match is the only match).
 */
public final class TagRegistry {

    private final ProducerContext dataContext;
    private final ProducerContext tagsChainContext;

    /**
     * Construct a registry bound to a data chain and its tags-chain sibling. Normally the caller
     * does NOT invoke this directly — {@link ProducerContext#tags()} wires the two together.
     * Exposed so dual-context production setups and tests can attach a registry to a pair of
     * contexts they manage themselves.
     */
    public TagRegistry(ProducerContext dataContext, ProducerContext tagsChainContext) {
        this.dataContext = Objects.requireNonNull(dataContext, "dataContext");
        this.tagsChainContext = Objects.requireNonNull(tagsChainContext, "tagsChainContext");
        if (!TagProducerId.forProducer(dataContext.producerId())
                .equals(tagsChainContext.producerId())) {
            throw new IllegalArgumentException(
                    "tagsChainContext producerId must be "
                            + TagProducerId.forProducer(dataContext.producerId())
                            + " but was "
                            + tagsChainContext.producerId());
        }
    }

    /**
     * Create a new tag. Validates the name, rejects duplicates, signs and appends a {@code
     * tag.created} event to the {@code tags/<producerId>} chain.
     *
     * @param name validated tag name (1–{@link TagName#MAX_LENGTH} chars, alnum + dashes)
     * @param targetChain producerId of the chain being tagged
     * @param targetHash 32-byte hash of the tagged event
     * @param note optional human description; null and empty both encode as the empty string
     * @return the created {@link OndeTag}
     * @throws TagAlreadyExistsException if a tag with this name already exists
     * @throws IllegalArgumentException if any argument violates its contract
     */
    public OndeTag create(String name, String targetChain, EventHash targetHash, String note)
            throws IOException {
        TagName.validate(name);
        Objects.requireNonNull(targetChain, "targetChain");
        Objects.requireNonNull(targetHash, "targetHash");

        if (lookup(name).isPresent()) {
            throw new TagAlreadyExistsException(
                    "tag '"
                            + name
                            + "' already exists on chain "
                            + tagsChainContext.producerId()
                            + " — tags are immutable, choose a different name");
        }

        byte[] signedBy = dataContext.producerKeyFingerprint();
        byte[] payload =
                TagEventCodec.encode(name, targetChain, targetHash.toByteArray(), note, signedBy);
        tagsChainContext.writeEvent(payload);

        return new OndeTag(name, targetChain, targetHash, note == null ? "" : note, signedBy);
    }

    /**
     * Look up a tag by name on this producer's tags chain. Returns the first match; duplicate names
     * cannot exist because {@link #create} rejects them.
     */
    public Optional<OndeTag> lookup(String name) {
        if (name == null || name.isEmpty()) {
            return Optional.empty();
        }
        for (Iterator<OndeEvent> it = tagsChainContext.events(); it.hasNext(); ) {
            OndeEvent event = it.next();
            byte[] payload = event.payload();
            if (!TagEventCodec.isTagPayload(payload)) {
                continue;
            }
            Optional<TagEvent> parsed = TagEventCodec.tryDecode(payload);
            if (parsed.isEmpty()) {
                continue;
            }
            if (name.equals(parsed.get().getName())) {
                return Optional.of(OndeTag.from(parsed.get()));
            }
        }
        return Optional.empty();
    }

    /**
     * List every tag on this producer's tags chain, in chain (insertion) order. Returns an empty
     * list if no tags have been created.
     */
    public List<OndeTag> list() {
        List<OndeTag> out = new ArrayList<>();
        for (Iterator<OndeEvent> it = tagsChainContext.events(); it.hasNext(); ) {
            OndeEvent event = it.next();
            byte[] payload = event.payload();
            if (!TagEventCodec.isTagPayload(payload)) {
                continue;
            }
            Optional<TagEvent> parsed = TagEventCodec.tryDecode(payload);
            if (parsed.isEmpty()) {
                continue;
            }
            out.add(OndeTag.from(parsed.get()));
        }
        return out;
    }

    /** The underlying tags-chain context — exposed for tests and Onde Witness proof generation. */
    public ProducerContext tagsChain() {
        return tagsChainContext;
    }
}
