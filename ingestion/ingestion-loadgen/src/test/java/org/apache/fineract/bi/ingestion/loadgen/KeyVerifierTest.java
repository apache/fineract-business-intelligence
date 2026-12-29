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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.fineract.bi.ingestion.contract.ContractLoader;
import org.testng.annotations.Test;

public class KeyVerifierTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    public void validatesLiveMoneyAndDeletedMetadata() throws Exception {
        for (String table : List.of("m_loan", "m_loan_transaction", "m_loan_repayment_schedule", "m_client")) {
            var expected = new KeyVerifier.Row(table, "s-00000", 1, 109, false);
            StringBuilder payload = new StringBuilder();
            SyntheticPayloads.row(payload, table, 1, 109, 0, 0);
            ObjectNode row = (ObjectNode) MAPPER.readTree(payload.toString());
            assertThat(KeyVerifier.matches(expected, "tenant", "tenant", 1, 109, false, row)).isTrue();
            assertThat(KeyVerifier.matches(expected, "tenant", "wrong", 1, 109, false, row)).isFalse();
            assertThat(KeyVerifier.matches(expected, "tenant", "tenant", 1, 108, false, row)).isFalse();
            assertThat(KeyVerifier.matches(expected, "tenant", "tenant", 1, 109, true, row)).isFalse();
            if (!table.equals("m_client")) {
                String field = table.equals("m_loan_transaction") ? "amount" : "principal_amount";
                row.put(field, "0");
                assertThat(KeyVerifier.matches(expected, "tenant", "tenant", 1, 109, false, row)).isFalse();
            }
            var deleted = new KeyVerifier.Row(table, "s-00000", 1, 110, true);
            assertThat(KeyVerifier.matches(deleted, "tenant", "tenant", 1, 110, true, row)).isTrue();
            assertThat(KeyVerifier.matches(deleted, "tenant", "tenant", 1, 109, true, row)).isFalse();
        }
    }

    @Test
    public void streamsTruthAndDetectsSwappedMissingUnexpectedAndDuplicateRows() throws Exception {
        Path directory = Files.createTempDirectory("key-verifier");
        Path keys = directory.resolve("truth.keys.csv.gz");
        try {
            GroundTruth ground = new GroundTruth(1, List.of("m_client"), 3, 100);
            ground.record(0, 0, 0, 101, false);
            ground.record(0, 0, 1, 102, true);
            ground.record(0, 0, 0, 100, true);
            ground.record(0, 0, 0, 101, false);
            ObjectNode truth = MAPPER.createObjectNode();
            truth.put("base_lsn", 100);
            truth.put("source_prefix", "s");
            truth.put("keys_file", keys.getFileName().toString());
            truth.put("key_count", ground.writeKeys(keys, "s"));
            ObjectNode totals = truth.putObject("tables").putArray("m_client").addObject();
            totals.put("source_id", "s-00000");
            totals.put("lsn_sum", 1);
            totals.put("live", 1);
            totals.put("deleted", 1);
            List<Object[]> rows = new ArrayList<>();
            rows.add(new Object[] {"s-00000", "tenant", 1L, 101L, false, "{}", "tenant"});
            rows.add(new Object[] {"s-00000", "tenant", 2L, 102L, true, "{}", "tenant"});
            assertThat(check(directory, truth, rows)).isZero();
            rows.get(0)[3] = 102L;
            rows.get(1)[3] = 101L;
            assertThat(check(directory, truth, rows)).isEqualTo(2);
            rows.get(0)[3] = 101L;
            rows.get(1)[3] = 102L;
            rows.get(0)[1] = "wrong";
            assertThat(check(directory, truth, rows)).isEqualTo(1);
            rows.get(0)[1] = "tenant";
            rows.add(rows.get(1).clone());
            assertThat(check(directory, truth, rows)).isEqualTo(1);
            rows.remove(2);
            rows.remove(1);
            assertThat(check(directory, truth, rows)).isEqualTo(1);
            rows.add(new Object[] {"s-00000", "tenant", 3L, 103L, false, "{}", "tenant"});
            assertThat(check(directory, truth, rows)).isEqualTo(2);
            truth.put("base_lsn", 99);
            assertThatThrownBy(() -> check(directory, truth, rows)).isInstanceOf(IllegalArgumentException.class);
            truth.put("base_lsn", 100);
            byte[] compressed = Files.readAllBytes(keys);
            Files.write(keys, java.util.Arrays.copyOf(compressed, compressed.length / 2));
            assertThatThrownBy(() -> check(directory, truth, rows)).isInstanceOf(Exception.class);
            Files.delete(keys);
            assertThatThrownBy(() -> check(directory, truth, rows)).isInstanceOf(Exception.class);
        } finally {
            Files.deleteIfExists(keys);
            Files.deleteIfExists(directory);
        }
    }

    @Test
    public void rejectsBalancedMoneyChanges() throws Exception {
        long totalBefore = 0;
        long totalAfter = 0;
        for (int key = 1; key <= 2; key++) {
            long lsn = 100 + key;
            long cents = SyntheticPayloads.amountCents(lsn);
            StringBuilder payload = new StringBuilder();
            SyntheticPayloads.row(payload, "m_loan_transaction", key, lsn, 0, 0);
            ObjectNode row = (ObjectNode) MAPPER.readTree(payload.toString());
            long changed = cents + (key == 1 ? 500 : -500);
            row.put("amount", SyntheticPayloads.money(changed));
            totalBefore += cents;
            totalAfter += changed;
            assertThat(KeyVerifier.matches(new KeyVerifier.Row("m_loan_transaction", "s", key, lsn, false),
                    "tenant", "tenant", key, lsn, false, row)).isFalse();
        }
        assertThat(totalAfter).isEqualTo(totalBefore);
    }

    @Test
    public void normalVerifierStopsAfterThreeMismatchedScans() throws Exception {
        Path directory = Files.createTempDirectory("verifier-retries");
        Path keys = directory.resolve("keys.gz");
        Path truthFile = directory.resolve("truth.json");
        Path report = directory.resolve("report.json");
        AtomicInteger scans = new AtomicInteger();
        GroundTruth ground = new GroundTruth(1, List.of("m_client"), 1, 100);
        ground.record(0, 0, 0, 101, false);
        ObjectNode truth = MAPPER.createObjectNode();
        truth.put("base_lsn", 100);
        truth.put("source_prefix", "s");
        truth.put("keys_file", "keys.gz");
        truth.put("key_count", ground.writeKeys(keys, "s"));
        truth.put("started_at_epoch_ms", System.currentTimeMillis() - 1000);
        ObjectNode totals = truth.putObject("tables").putArray("m_client").addObject();
        totals.put("source_id", "s-00000");
        totals.put("live", 1);
        totals.put("deleted", 0);
        totals.put("lsn_sum", 1);
        totals.put("amount_cents_sum", 0);
        MAPPER.writeValue(truthFile.toFile(), truth);
        Connection connection = (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(),
                new Class<?>[] {Connection.class}, (proxy, method, args) -> {
                    if (method.getName().equals("prepareStatement")) {
                        String sql = (String) args[0];
                        if (sql.contains("to_jsonb")) {
                            scans.incrementAndGet();
                            return statement(java.util.Collections.singletonList(
                                    new Object[] {"s-00000", "wrong", 1L, 101L, false, "{}", "tenant"}));
                        }
                        if (sql.contains("percentile_cont")) {
                            return statement(List.of());
                        }
                        return statement(java.util.Collections.singletonList(new Object[] {"s-00000", 1L, 0L, 1L, 0L}));
                    }
                    return null;
                });
        java.sql.Driver driver = new java.sql.Driver() {
            public Connection connect(String url, java.util.Properties properties) {
                return acceptsURL(url) ? connection : null;
            }
            public boolean acceptsURL(String url) {
                return url.equals("jdbc:key-verifier-test");
            }
            public java.sql.DriverPropertyInfo[] getPropertyInfo(String url, java.util.Properties properties) {
                return new java.sql.DriverPropertyInfo[0];
            }
            public int getMajorVersion() { return 1; }
            public int getMinorVersion() { return 0; }
            public boolean jdbcCompliant() { return false; }
            public java.util.logging.Logger getParentLogger() { return java.util.logging.Logger.getGlobal(); }
        };
        java.sql.DriverManager.registerDriver(driver);
        try {
            int code = Verifier.run(new Args(new String[] {"--db-url=jdbc:key-verifier-test",
                "--ground-truth=" + truthFile, "--report=" + report, "--poll-ms=1", "--timeout-sec=30"}),
                    ContractLoader.load(Path.of("../../contracts/fineract_tables.json")));
            assertThat(code).isEqualTo(1);
            assertThat(scans.get()).isEqualTo(3);
            assertThat(MAPPER.readTree(report.toFile()).path("mismatched_rows").asLong()).isEqualTo(1);
        } finally {
            java.sql.DriverManager.deregisterDriver(driver);
            Files.deleteIfExists(report);
            Files.deleteIfExists(truthFile);
            Files.deleteIfExists(keys);
            Files.deleteIfExists(directory);
        }
    }

    @Test
    public void rejectsKeyPathsOutsideTheTruthDirectory() throws Exception {
        Path directory = Path.of("unused-truth-directory");
        for (String filename : List.of("../keys.gz", "sub/keys.gz", "..\\keys.gz", "sub\\keys.gz",
                "/keys.gz", "C:\\keys.gz", "C:keys.gz", ".", "..")) {
            ObjectNode truth = MAPPER.createObjectNode();
            truth.put("keys_file", filename);
            truth.put("key_count", 0);
            assertThatThrownBy(() -> check(directory, truth, List.of()))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("invalid per-key truth metadata");
        }
    }

    private long check(Path directory, ObjectNode truth, List<Object[]> rows) throws Exception {
        var contract = ContractLoader.load(Path.of("../../contracts/fineract_tables.json"));
        Connection connection = (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(),
                new Class<?>[] {Connection.class}, (proxy, method, args) -> {
                    if (method.getName().equals("prepareStatement")) {
                        assertThat((String) args[0]).contains("meta.source_registry", "_source_lsn > ?");
                        return statement(rows);
                    }
                    return null;
                });
        return KeyVerifier.check(connection, contract, truth, directory.resolve("truth.json"));
    }

    private PreparedStatement statement(List<Object[]> rows) {
        AtomicInteger index = new AtomicInteger(-1);
        ResultSet result = (ResultSet) Proxy.newProxyInstance(ResultSet.class.getClassLoader(),
                new Class<?>[] {ResultSet.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "next" -> index.incrementAndGet() < rows.size();
                    case "getString" -> String.valueOf(rows.get(index.get())[(int) args[0] - 1]);
                    case "getLong", "getBoolean" -> rows.get(index.get())[(int) args[0] - 1];
                    default -> null;
                });
        return (PreparedStatement) Proxy.newProxyInstance(PreparedStatement.class.getClassLoader(),
                new Class<?>[] {PreparedStatement.class}, (proxy, method, args) -> {
                    if (method.getName().equals("setFetchSize")) {
                        assertThat(args[0]).isEqualTo(1000);
                    }
                    return method.getName().equals("executeQuery") ? result : null;
                });
    }
}
