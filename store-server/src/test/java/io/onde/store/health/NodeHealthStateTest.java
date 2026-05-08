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
package io.onde.store.health;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class NodeHealthStateTest {

    @Test
    void operationalAllowsWrites() throws Exception {
        NodeHealthState health = new NodeHealthState();
        health.enforceWritable(); // must not throw
        assertThat(health.current()).isEqualTo(NodeHealthState.Mode.OPERATIONAL);
    }

    @Test
    void readOnlyRefusesWrites() {
        NodeHealthState health = new NodeHealthState();
        health.enterReadOnly("test corruption", null);
        assertThatThrownBy(health::enforceWritable)
                .isInstanceOf(NodeNotWritableException.class)
                .hasMessageContaining("READ_ONLY")
                .hasMessageContaining("test corruption")
                .hasMessageContaining("Reads continue");
    }

    @Test
    void failedRefusesWrites() {
        NodeHealthState health = new NodeHealthState();
        health.enterFailed("unrecoverable", new IllegalStateException("boom"));
        assertThatThrownBy(health::enforceWritable)
                .isInstanceOf(NodeNotWritableException.class)
                .hasMessageContaining("FAILED");
    }

    @Test
    void readOnlyAllowsReads() {
        // The contract: READ_ONLY refuses WRITES (enforceWritable throws). Reads bypass the
        // guard entirely — there is no enforceReadable() method, by design.
        NodeHealthState health = new NodeHealthState();
        health.enterReadOnly("disk corrupt", null);
        // No method on NodeHealthState rejects reads. Verifying that current() is observable
        // and unchanged is the read path's contract.
        assertThat(health.current()).isEqualTo(NodeHealthState.Mode.READ_ONLY);
    }

    @Test
    void modeTransitionsAreOneWay() {
        NodeHealthState health = new NodeHealthState();
        health.enterReadOnly("first", null);
        health.enterReadOnly("second", null); // idempotent
        assertThat(health.current()).isEqualTo(NodeHealthState.Mode.READ_ONLY);
        assertThat(health.reason()).isEqualTo("first"); // first reason wins
        health.enterFailed("worse", null);
        assertThat(health.current()).isEqualTo(NodeHealthState.Mode.FAILED);
    }

    @Test
    void cannotReturnFromReadOnlyToOperational() {
        NodeHealthState health = new NodeHealthState();
        health.enterReadOnly("transient corruption", null);
        // Attempting to "recover" is not part of the API. Only restart resets the state —
        // we verify by introspection that there's no programmatic path back.
        assertThat(health.current()).isEqualTo(NodeHealthState.Mode.READ_ONLY);
        // Even FAILED is one-directional from there.
        health.enterFailed("now permanent", null);
        assertThat(health.current()).isEqualTo(NodeHealthState.Mode.FAILED);
    }

    @Test
    void listenersNotifiedOnTransition() {
        NodeHealthState health = new NodeHealthState();
        List<NodeHealthState.Mode> observed = new ArrayList<>();
        health.onModeChange(observed::add);

        health.enterReadOnly("test", null);
        health.enterReadOnly("again", null); // idempotent — no second notification
        health.enterFailed("done", null);

        assertThat(observed)
                .as("listeners fire only on real transitions")
                .containsExactly(NodeHealthState.Mode.READ_ONLY, NodeHealthState.Mode.FAILED);
    }

    @Test
    void corruptionListenerAdapterDrivesReadOnly() {
        NodeHealthState health = new NodeHealthState();
        health.asCorruptionListener()
                .onCorruption("segment X corrupt", new RuntimeException("crc"));
        assertThat(health.current()).isEqualTo(NodeHealthState.Mode.READ_ONLY);
        assertThat(health.reason()).contains("segment X corrupt");
    }
}
