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
package io.onde.store.internal.coordination;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import org.junit.jupiter.api.Test;

import io.onde.store.internal.coordination.JsonStrings;
class JsonStringsTest {

    @Test
    void emptyArrayRoundTrips() {
        assertThat(JsonStrings.encodeArray(List.of())).isEqualTo("[]");
        assertThat(JsonStrings.decodeArray("[]")).isEmpty();
    }

    @Test
    void singleStringRoundTrips() {
        String encoded = JsonStrings.encodeArray(List.of("node-1"));
        assertThat(encoded).isEqualTo("[\"node-1\"]");
        assertThat(JsonStrings.decodeArray(encoded)).containsExactly("node-1");
    }

    @Test
    void multipleStringsRoundTrip() {
        List<String> in = List.of("node-2", "node-3", "node-4");
        assertThat(JsonStrings.decodeArray(JsonStrings.encodeArray(in))).isEqualTo(in);
    }

    @Test
    void escapesQuotesAndBackslashes() {
        List<String> in = List.of("with\"quote", "with\\backslash");
        String encoded = JsonStrings.encodeArray(in);
        assertThat(JsonStrings.decodeArray(encoded)).isEqualTo(in);
    }

    @Test
    void rejectsMalformedJson() {
        assertThatThrownBy(() -> JsonStrings.decodeArray("not-an-array"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> JsonStrings.decodeArray("[\"unterminated"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void toleratesWhitespace() {
        assertThat(JsonStrings.decodeArray("[ \"a\" , \"b\" ]")).containsExactly("a", "b");
    }
}
