/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.fineract.bi.ingestion.loadgen;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.Iterator;
import java.util.zip.GZIPInputStream;
import org.apache.fineract.bi.ingestion.contract.Contract;

final class KeyVerifier {

    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(KeyVerifier.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    record Row(String table, String source, long key, long lsn, boolean deleted) {
    }

    private KeyVerifier() {
    }

    static Row parse(String line, long base) {
        String[] fields = line.split(",", -1);
        if (fields.length != 5 || !(fields[4].equals("true") || fields[4].equals("false"))) {
            throw new IllegalArgumentException("Invalid per-key truth row");
        }
        Row row = new Row(fields[0], fields[1], Long.parseLong(fields[2]), Long.parseLong(fields[3]),
                Boolean.parseBoolean(fields[4]));
        if (row.key() <= 0 || row.lsn() <= base) {
            throw new IllegalArgumentException("Invalid key or stale LSN in per-key truth");
        }
        return row;
    }

    static boolean matches(Row expected, String tenant, String actualTenant, long key, long lsn,
            boolean deleted, JsonNode actual) throws Exception {
        if (tenant == null || !tenant.equals(actualTenant) || key != expected.key()
                || lsn != expected.lsn() || deleted != expected.deleted()) {
            return false;
        }
        if (!deleted) {
            StringBuilder payload = new StringBuilder();
            SyntheticPayloads.row(payload, expected.table(), key, lsn, 0, 0);
            JsonNode generated = MAPPER.readTree(payload.toString());
            for (Iterator<String> names = generated.fieldNames(); names.hasNext();) {
                String name = names.next();
                JsonNode value = generated.get(name);
                if (value.isTextual() && value.asText().matches("-?[0-9]+\\.[0-9]{6}")) {
                    JsonNode stored = actual.get(name);
                    if (stored == null || stored.isNull() || new java.math.BigDecimal(value.asText())
                            .compareTo(new java.math.BigDecimal(stored.asText())) != 0) {
                        return false;
                    }
                }
            }
        }
        return true;
    }

    static long check(Connection connection, Contract contract, JsonNode truth, Path truthPath) throws Exception {
        String filename = truth.path("keys_file").asText();
        if (filename.isBlank() || filename.equals(".") || filename.equals("..")
                || filename.contains("/") || filename.contains("\\") || filename.contains(":")
                || Path.of(filename).isAbsolute() || !truth.has("key_count")) {
            throw new IllegalArgumentException("Missing or invalid per-key truth metadata; regenerate ground truth");
        }
        Path keys = truthPath.toAbsolutePath().resolveSibling(filename);
        long base = truth.path("base_lsn").asLong();
        long declared = 0;
        for (JsonNode table : truth.path("tables")) {
            for (JsonNode source : table) {
                declared += source.path("live").asLong() + source.path("deleted").asLong();
            }
        }
        if (declared != truth.path("key_count").asLong()) {
            throw new IllegalArgumentException("Per-key count does not match aggregate truth");
        }
        long count = 0;
        long mismatches = 0;
        try (BufferedReader input = new BufferedReader(new InputStreamReader(
                new GZIPInputStream(Files.newInputStream(keys)), StandardCharsets.UTF_8))) {
            if (!("base_lsn," + base).equals(input.readLine())
                    || !"table,source_id,key,lsn,deleted".equals(input.readLine())) {
                throw new IllegalArgumentException("Per-key truth header or base_lsn does not match");
            }
            String line = input.readLine();
            for (Iterator<String> tables = truth.path("tables").fieldNames(); tables.hasNext();) {
                String table = tables.next();
                var tc = contract.requireTable(table);
                java.util.Map<String, long[]> totals = new java.util.HashMap<>();
                String sql = "SELECT r.source_id, r.tenant_id, r." + tc.primaryKey()
                        + ", r._source_lsn, r._is_deleted, to_jsonb(r)::text, s.tenant_id FROM raw."
                        + tc.rawTable() + " r LEFT JOIN meta.source_registry s ON s.source_id = r.source_id"
                        + " WHERE r.source_id LIKE ? AND r._source_lsn > ? ORDER BY r.source_id COLLATE \"C\", r."
                        + tc.primaryKey() + ", r.tenant_id COLLATE \"C\"";
                try (PreparedStatement ps = connection.prepareStatement(sql)) {
                    ps.setString(1, truth.path("source_prefix").asText() + "-%");
                    ps.setLong(2, base);
                    ps.setFetchSize(1000);
                    try (ResultSet rs = ps.executeQuery()) {
                        boolean hasActual = rs.next();
                        Row previous = null;
                        while (line != null && parse(line, base).table().equals(table)) {
                            Row expected = parse(line, base);
                            if (previous != null && (previous.source().compareTo(expected.source()) > 0
                                    || previous.source().equals(expected.source()) && previous.key() >= expected.key())) {
                                throw new IllegalArgumentException("Duplicate or unsorted per-key truth");
                            }
                            int comparison = hasActual ? compare(rs, expected) : 1;
                            while (hasActual && comparison < 0) {
                                mismatches++;
                                hasActual = rs.next();
                                comparison = hasActual ? compare(rs, expected) : 1;
                            }
                            if (!hasActual || comparison > 0) {
                                mismatches++;
                                if (mismatches <= 10) {
                                    LOG.warn("Missing warehouse row {}/{}/{}", table, expected.source(), expected.key());
                                }
                            } else {
                                if (!matches(expected, rs.getString(7), rs.getString(2), rs.getLong(3),
                                        rs.getLong(4), rs.getBoolean(5), MAPPER.readTree(rs.getString(6)))) {
                                    mismatches++;
                                    if (mismatches <= 10) {
                                        LOG.warn("Row differs {}/{}/{} expected LSN {} deleted {}", table,
                                                expected.source(), expected.key(), expected.lsn(), expected.deleted());
                                    }
                                }
                                hasActual = rs.next();
                            }
                            long[] aggregate = totals.computeIfAbsent(expected.source(), source -> new long[4]);
                            aggregate[expected.deleted() ? 1 : 0]++;
                            if (!expected.deleted()) {
                                aggregate[2] += expected.lsn() - base;
                                if (table.equals("m_loan_transaction")) {
                                    aggregate[3] += SyntheticPayloads.amountCents(expected.lsn());
                                }
                            }
                            previous = expected;
                            count++;
                            line = input.readLine();
                        }
                        while (hasActual) {
                            mismatches++;
                            hasActual = rs.next();
                        }
                    }
                }
                for (JsonNode expected : truth.path("tables").path(table)) {
                    long[] actual = totals.remove(expected.path("source_id").asText());
                    if (actual == null || actual[0] != expected.path("live").asLong()
                            || actual[1] != expected.path("deleted").asLong()
                            || actual[2] != expected.path("lsn_sum").asLong()
                            || actual[3] != expected.path("amount_cents_sum").asLong()) {
                        throw new IllegalArgumentException("Per-key truth differs from aggregate truth for " + table);
                    }
                }
                if (!totals.isEmpty()) {
                    throw new IllegalArgumentException("Unexpected source in per-key truth for " + table);
                }
            }
            if (line != null || count != truth.path("key_count").asLong()) {
                throw new IllegalArgumentException("Incomplete or unexpected per-key truth rows");
            }
        }
        return mismatches;
    }

    private static int compare(ResultSet actual, Row expected) throws Exception {
        int source = actual.getString(1).compareTo(expected.source());
        return source == 0 ? Long.compare(actual.getLong(3), expected.key()) : source;
    }
}
