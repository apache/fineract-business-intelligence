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
package org.apache.fineract.bi.ingestion.app;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import org.apache.fineract.bi.ingestion.contract.Contract;
import org.apache.fineract.bi.ingestion.contract.ContractLoader;
import org.apache.fineract.bi.ingestion.routing.OwnershipCache;
import org.apache.fineract.bi.ingestion.routing.OwnershipSnapshot;
import org.apache.fineract.bi.ingestion.routing.Route;
import org.apache.fineract.bi.ingestion.sink.FencedWriteException;
import org.apache.fineract.bi.ingestion.sink.SkipCheck;
import org.apache.fineract.bi.ingestion.sink.WarehouseWriter;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;
import org.testng.SkipException;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * A change for a table the Kafka engine does not own must be skipped with the epoch the warehouse
 * holds for that table, so {@code verifySkips} accepts it. Before the fix the ownership cache only
 * loaded KAFKA rows, the skip carried epoch 0, and every such batch was fenced again and again.
 */
public class OwnershipSkipPostgresTest {

    private static final Path ROOT = Path.of("../..");
    private static final String SOURCE = "bank-py";

    private PostgreSQLContainer postgres;
    private HikariDataSource engineSource;
    private Contract contract;

    @BeforeClass
    public void start() throws Exception {
        if (!DockerClientFactory.instance().isDockerAvailable()) {
            throw new SkipException("Docker is not available");
        }
        contract = ContractLoader.load(ROOT.resolve("contracts/fineract_tables.json"));
        postgres = new PostgreSQLContainer(DockerImageName.parse("postgres:18.3"))
                .withDatabaseName("analytics")
                .withUsername("analytics_admin")
                .withPassword("ci-only")
                .withCopyFileToContainer(MountableFile.forHostPath(ROOT.resolve("warehouse/schema")), "/schema")
                .withCopyFileToContainer(MountableFile.forHostPath(ROOT.resolve("contracts")), "/contracts");
        postgres.start();
        admin("psql -U analytics_admin -d analytics -v ON_ERROR_STOP=1 -q "
                + "-c \"CREATE ROLE analytics_engine LOGIN PASSWORD 'engine-only'\"");
        admin("cd /schema && psql -U analytics_admin -d analytics -v ON_ERROR_STOP=1 -q "
                + "-f platform.sql -f access_control.sql");
        admin("psql -U analytics_admin -d analytics -v ON_ERROR_STOP=1 -q "
                + "-c \"SELECT meta.load_table_contract(pg_read_file('/contracts/fineract_tables.json')::jsonb)\" "
                + "-c \"SELECT meta.provision_raw_tables()\"");
        admin("psql -U analytics_admin -d analytics -v ON_ERROR_STOP=1 -q -c \""
                + "GRANT USAGE ON SCHEMA raw, raw_shadow, meta TO analytics_engine; "
                + "GRANT TEMPORARY ON DATABASE analytics TO analytics_engine; "
                + "GRANT SELECT ON ALL TABLES IN SCHEMA meta TO analytics_engine\"");
        update("INSERT INTO meta.source_registry (source_id, tenant_id, lifecycle_state) VALUES ('" + SOURCE
                + "', 'tenant-py', 'ACTIVE')");
        // A source the Python extractor owns; its epoch has moved on, as it does after any transition.
        update("INSERT INTO meta.ingestion_ownership (source_id, table_name, engine, epoch) VALUES ('" + SOURCE
                + "', 'm_loan', 'PYTHON', 4)");

        HikariConfig hc = new HikariConfig();
        hc.setJdbcUrl(postgres.getJdbcUrl());
        hc.setUsername("analytics_engine");
        hc.setPassword("engine-only");
        hc.setMaximumPoolSize(2);
        hc.setAutoCommit(false);
        engineSource = new HikariDataSource(hc);
    }

    @AfterClass(alwaysRun = true)
    public void stop() {
        if (engineSource != null) {
            engineSource.close();
        }
        if (postgres != null) {
            postgres.stop();
        }
    }

    @Test
    public void tablesOwnedByAnotherEngineAreSkippedWithTheirEpoch() throws Exception {
        OwnershipSnapshot snap = new OwnershipCache(engineSource, 0).refresh(true);
        Route route = snap.route(SOURCE, "m_loan");
        assertThat(route.target()).isEqualTo(Route.Target.SKIP);
        assertThat(route.epoch()).isEqualTo(4L);

        WarehouseWriter writer = new WarehouseWriter(contract, OwnershipSnapshot.ENGINE);
        try (Connection c = engineSource.getConnection()) {
            writer.write(c, List.of(), List.of(), "g-skip",
                    List.of(new SkipCheck(SOURCE, "m_loan", route.epoch())));
        }
    }

    @Test
    public void aSkipWithAnOldEpochIsStillFenced() throws Exception {
        WarehouseWriter writer = new WarehouseWriter(contract, OwnershipSnapshot.ENGINE);
        try (Connection c = engineSource.getConnection()) {
            assertThatThrownBy(() -> writer.write(c, List.of(), List.of(), "g-skip",
                    List.of(new SkipCheck(SOURCE, "m_loan", 3L))))
                    .isInstanceOf(FencedWriteException.class);
        }
    }

    private void admin(String command) throws Exception {
        ExecResult r = postgres.execInContainer("sh", "-c", command);
        if (r.getExitCode() != 0) {
            throw new IllegalStateException("warehouse bootstrap failed: " + command + "\n" + r.getStderr());
        }
    }

    private void update(String sql) throws SQLException {
        try (Connection c = postgres.createConnection(""); Statement s = c.createStatement()) {
            s.execute(sql);
        }
    }
}
