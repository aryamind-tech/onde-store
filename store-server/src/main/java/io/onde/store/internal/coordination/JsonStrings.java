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

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Tiny JSON encoder/decoder for {@code List<String>} only — purpose-built for the etcd payload at
 * {@code /onde/cluster/backups/{producerId}}. We avoid adding Jackson here for two simple reasons:
 * the schema is fixed (a flat array of strings, no escaping concerns beyond the basics) and pulling
 * a transitive JSON binding into the coordination plane would add a failure mode for a 12-line
 * problem.
 *
 * <p>Strings are escaped only against backslash and quote — we do not produce or accept unicode
 * escapes. Backup nodeIds in Onde are operator-supplied identifiers and live in the printable ASCII
 * range; anything outside that is a configuration error worth failing loudly on.
 */
final class JsonStrings {

    private JsonStrings() {}

    static String encodeArray(List<String> items) {
        Objects.requireNonNull(items, "items");
        StringBuilder sb = new StringBuilder().append('[');
        for (int i = 0; i < items.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append('"').append(escape(items.get(i))).append('"');
        }
        return sb.append(']').toString();
    }

    static List<String> decodeArray(String json) {
        Objects.requireNonNull(json, "json");
        String trimmed = json.trim();
        if (trimmed.isEmpty()) {
            return List.of();
        }
        if (trimmed.charAt(0) != '[' || trimmed.charAt(trimmed.length() - 1) != ']') {
            throw new IllegalArgumentException("not a JSON array: " + json);
        }
        String body = trimmed.substring(1, trimmed.length() - 1).trim();
        if (body.isEmpty()) {
            return List.of();
        }
        List<String> out = new ArrayList<>();
        int i = 0;
        while (i < body.length()) {
            while (i < body.length() && Character.isWhitespace(body.charAt(i))) {
                i++;
            }
            if (i >= body.length()) {
                break;
            }
            if (body.charAt(i) != '"') {
                throw new IllegalArgumentException("expected '\"' at offset " + i + ": " + json);
            }
            i++; // open quote
            StringBuilder token = new StringBuilder();
            while (i < body.length() && body.charAt(i) != '"') {
                char c = body.charAt(i);
                if (c == '\\' && i + 1 < body.length()) {
                    char n = body.charAt(i + 1);
                    if (n == '"' || n == '\\') {
                        token.append(n);
                        i += 2;
                        continue;
                    }
                }
                token.append(c);
                i++;
            }
            if (i >= body.length()) {
                throw new IllegalArgumentException("unterminated string in " + json);
            }
            i++; // close quote
            out.add(token.toString());
            while (i < body.length() && Character.isWhitespace(body.charAt(i))) {
                i++;
            }
            if (i < body.length()) {
                if (body.charAt(i) != ',') {
                    throw new IllegalArgumentException(
                            "expected ',' between elements at offset " + i + ": " + json);
                }
                i++;
            }
        }
        return out;
    }

    private static String escape(String s) {
        StringBuilder sb = new StringBuilder(s.length());
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '"' || c == '\\') {
                sb.append('\\');
            }
            sb.append(c);
        }
        return sb.toString();
    }
}
