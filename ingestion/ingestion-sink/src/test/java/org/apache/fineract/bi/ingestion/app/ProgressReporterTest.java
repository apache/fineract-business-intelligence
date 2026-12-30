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

import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LoggerContext;
import org.testng.annotations.Test;

public class ProgressReporterTest {

    private static final String SOURCE = "source-a";
    private static final String TABLE = "m_loan";
    private static final String TARGET = "PROD";

    @Test(timeOut = 30000)
    public void concurrentUpdatesAndRepeatedFlushesPreserveProgressAndAuditTotals() throws Exception {
        RecordingDataSource dataSource = new RecordingDataSource();
        ProgressReporter reporter = new ProgressReporter(dataSource.proxy(), "writer-a");
        int workerCount = 8;
        int updatesPerWorker = 3_000;
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService workers = Executors.newFixedThreadPool(workerCount);
        ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
        try {
            timer.scheduleWithFixedDelay(reporter::flush, 0, 1, TimeUnit.MILLISECONDS);
            List<Future<?>> updates = new ArrayList<>();
            for (int worker = 0; worker < workerCount; worker++) {
                updates.add(workers.submit(() -> {
                    await(start);
                    for (int i = 0; i < updatesPerWorker; i++) {
                        record(reporter, 1);
                    }
                }));
            }
            start.countDown();
            for (Future<?> update : updates) {
                update.get(20, TimeUnit.SECONDS);
            }
        } finally {
            workers.shutdownNow();
            timer.shutdownNow();
            workers.awaitTermination(5, TimeUnit.SECONDS);
            timer.awaitTermination(5, TimeUnit.SECONDS);
        }
        reporter.flush();

        long expected = (long) workerCount * updatesPerWorker;
        assertThat(dataSource.progressRows()).isEqualTo(expected);
        assertThat(dataSource.auditConsumed()).isEqualTo(expected);
        assertThat(dataSource.auditApplied()).isEqualTo(expected);
    }

    @Test(timeOut = 30000)
    public void failedFlushRestoresCountersAlongsideConcurrentUpdates() throws Exception {
        RecordingDataSource dataSource = new RecordingDataSource();
        dataSource.blockNextExecute();
        dataSource.failNextExecute(new SQLException("injected database failure"));
        ProgressReporter reporter = new ProgressReporter(dataSource.proxy(), "writer-a");
        record(reporter, 1);

        int workerCount = 8;
        int updatesPerWorker = 2_500;
        ExecutorService executor = Executors.newFixedThreadPool(workerCount + 1);
        try {
            Future<?> flush = executor.submit(reporter::flush);
            assertThat(dataSource.awaitExecuteStarted()).isTrue();

            CountDownLatch start = new CountDownLatch(1);
            List<Future<?>> updates = new ArrayList<>();
            for (int worker = 0; worker < workerCount; worker++) {
                updates.add(executor.submit(() -> {
                    await(start);
                    for (int i = 0; i < updatesPerWorker; i++) {
                        record(reporter, 1);
                    }
                }));
            }
            start.countDown();
            dataSource.releaseExecute();
            flush.get(10, TimeUnit.SECONDS);
            for (Future<?> update : updates) {
                update.get(10, TimeUnit.SECONDS);
            }
            reporter.flush();
        } finally {
            dataSource.releaseExecute();
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }

        long expected = (long) workerCount * updatesPerWorker + 1;
        assertThat(dataSource.progressRows()).isEqualTo(expected);
        assertThat(dataSource.auditConsumed()).isEqualTo(expected);
        assertThat(dataSource.auditApplied()).isEqualTo(expected);
    }

    @Test(timeOut = 10000)
    public void scheduledFlushContinuesAfterRuntimeException() throws Exception {
        RecordingDataSource dataSource = new RecordingDataSource();
        dataSource.failNextExecute(new IllegalStateException("injected runtime failure"));
        ProgressReporter reporter = new ProgressReporter(dataSource.proxy(), "writer-a");
        record(reporter, 1);
        ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
        try {
            timer.scheduleWithFixedDelay(reporter::flush, 0, 5, TimeUnit.MILLISECONDS);
            assertThat(dataSource.awaitCommit(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            timer.shutdownNow();
            timer.awaitTermination(5, TimeUnit.SECONDS);
        }

        assertThat(dataSource.progressRows()).isEqualTo(1);
        assertThat(dataSource.auditConsumed()).isEqualTo(1);
        assertThat(dataSource.auditApplied()).isEqualTo(1);
    }

    @Test(timeOut = 10000)
    public void workersCanUpdateDuringIoAndShutdownFlushWaitsForActiveFlush() throws Exception {
        RecordingDataSource dataSource = new RecordingDataSource();
        dataSource.blockNextExecute();
        ProgressReporter reporter = new ProgressReporter(dataSource.proxy(), "writer-a");
        record(reporter, 1);
        ExecutorService executor = Executors.newFixedThreadPool(3);
        CountDownLatch shutdownStarted = new CountDownLatch(1);
        CountDownLatch shutdownFinished = new CountDownLatch(1);
        try {
            Future<?> timerFlush = executor.submit(reporter::flush);
            assertThat(dataSource.awaitExecuteStarted()).isTrue();

            Future<?> workerUpdate = executor.submit(() -> record(reporter, 1));
            workerUpdate.get(1, TimeUnit.SECONDS);

            executor.submit(() -> {
                shutdownStarted.countDown();
                reporter.flush();
                shutdownFinished.countDown();
            });
            assertThat(shutdownStarted.await(1, TimeUnit.SECONDS)).isTrue();
            assertThat(shutdownFinished.await(100, TimeUnit.MILLISECONDS)).isFalse();

            dataSource.releaseExecute();
            timerFlush.get(5, TimeUnit.SECONDS);
            assertThat(shutdownFinished.await(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            dataSource.releaseExecute();
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }

        assertThat(dataSource.commitCount()).isEqualTo(2);
        assertThat(dataSource.progressRows()).isEqualTo(2);
        assertThat(dataSource.auditConsumed()).isEqualTo(2);
        assertThat(dataSource.auditApplied()).isEqualTo(2);
    }

    @Test
    public void closeFailureAfterCommitDoesNotRestoreCommittedCounters() {
        RecordingDataSource dataSource = new RecordingDataSource();
        dataSource.failCloseAfterCommit();
        ProgressReporter reporter = new ProgressReporter(dataSource.proxy(), "writer-a");
        record(reporter, 1);

        reporter.flush();
        reporter.flush();

        assertThat(dataSource.commitCount()).isEqualTo(1);
        assertThat(dataSource.progressRows()).isEqualTo(1);
        assertThat(dataSource.auditConsumed()).isEqualTo(1);
        assertThat(dataSource.auditApplied()).isEqualTo(1);
    }

    @Test(timeOut = 30000)
    public void finalFlushFailureIsLoggedDuringJvmShutdown() throws Exception {
        Path output = Files.createTempFile("sink-shutdown-", ".log");
        Process process = null;
        try {
            String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
            String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
            ProcessBuilder builder = new ProcessBuilder(java, "-cp", classpath, ShutdownFlushProbe.class.getName())
                    .redirectErrorStream(true).redirectOutput(output.toFile());
            builder.environment().put("LOG_LEVEL", "INFO");
            process = builder.start();

            assertThat(process.waitFor(20, TimeUnit.SECONDS)).isTrue();
            assertThat(process.exitValue()).isZero();
            assertThat(Files.readString(output))
                    .contains("Final progress flush failed; persistence not confirmed for 3 progress rows and 3 audit events",
                            "injected shutdown failure")
                    .doesNotContain("counters were restored for retry");
        } finally {
            if (process != null && process.isAlive()) {
                process.destroyForcibly();
                process.waitFor(5, TimeUnit.SECONDS);
            }
            Files.deleteIfExists(output);
        }
    }

    public static final class ShutdownFlushProbe {

        public static void main(String[] args) throws Exception {
            RecordingDataSource dataSource = new RecordingDataSource();
            dataSource.failNextExecute(new SQLException("injected shutdown failure"));
            dataSource.blockNextExecute();
            ProgressReporter reporter = new ProgressReporter(dataSource.proxy(), "shutdown-probe");
            record(reporter, 3);
            LoggerContext context = (LoggerContext) LogManager.getContext(false);
            Thread releaseWrite = new Thread(() -> {
                try {
                    if (dataSource.awaitExecuteStarted()) {
                        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                        while (!context.isStopped() && System.nanoTime() < deadline) {
                            Thread.sleep(10);
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    dataSource.releaseExecute();
                }
            });
            releaseWrite.setDaemon(true);
            releaseWrite.start();
            SinkApplication.registerShutdownHook(List.of(), List.of(), Executors.newSingleThreadScheduledExecutor(),
                    reporter, new CountDownLatch(1));
            System.exit(0);
        }
    }

    private static void record(ProgressReporter reporter, long rows) {
        reporter.applied(SOURCE, TABLE, TARGET, rows, 1_700_000_000_000_000L, 101L);
        reporter.audit(TABLE, rows, rows, 0, 0);
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Timed out waiting for test coordination");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for test coordination", e);
        }
    }

    private static final class RecordingDataSource {

        private final List<Write> committedWrites = new ArrayList<>();
        private final AtomicReference<Throwable> nextFailure = new AtomicReference<>();
        private final AtomicBoolean blockNext = new AtomicBoolean();
        private final AtomicBoolean closeAfterCommit = new AtomicBoolean();
        private final CountDownLatch executeStarted = new CountDownLatch(1);
        private final CountDownLatch allowExecute = new CountDownLatch(1);
        private final CountDownLatch committed = new CountDownLatch(1);
        private int commits;

        DataSource proxy() {
            return (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(), new Class<?>[] {DataSource.class},
                    (proxy, method, args) -> {
                        if (method.getName().startsWith("getConnection")) {
                            return connection();
                        }
                        return defaultValue(method.getReturnType());
                    });
        }

        void failNextExecute(Throwable failure) {
            nextFailure.set(failure);
        }

        void blockNextExecute() {
            blockNext.set(true);
        }

        void releaseExecute() {
            allowExecute.countDown();
        }

        boolean awaitExecuteStarted() throws InterruptedException {
            return executeStarted.await(5, TimeUnit.SECONDS);
        }

        boolean awaitCommit(long timeout, TimeUnit unit) throws InterruptedException {
            return committed.await(timeout, unit);
        }

        void failCloseAfterCommit() {
            closeAfterCommit.set(true);
        }

        synchronized int commitCount() {
            return commits;
        }

        synchronized long progressRows() {
            return committedWrites.stream().filter(write -> write.sql().contains("ingestion_progress"))
                    .mapToLong(write -> number(write.parameters().get(5))).sum();
        }

        synchronized long auditConsumed() {
            return auditColumn(4);
        }

        synchronized long auditApplied() {
            return auditColumn(5);
        }

        private long auditColumn(int column) {
            return committedWrites.stream().filter(write -> write.sql().contains("ingestion_audit"))
                    .mapToLong(write -> number(write.parameters().get(column))).sum();
        }

        private Connection connection() {
            List<Write> pending = new ArrayList<>();
            AtomicBoolean didCommit = new AtomicBoolean();
            return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[] {Connection.class},
                    (proxy, method, args) -> {
                        switch (method.getName()) {
                            case "prepareStatement":
                                return statement((String) args[0], pending);
                            case "commit":
                                synchronized (this) {
                                    committedWrites.addAll(pending);
                                    commits++;
                                }
                                pending.clear();
                                didCommit.set(true);
                                committed.countDown();
                                return null;
                            case "rollback":
                                pending.clear();
                                return null;
                            case "close":
                                if (didCommit.get() && closeAfterCommit.compareAndSet(true, false)) {
                                    throw new SQLException("injected close failure after commit");
                                }
                                return null;
                            default:
                                return defaultValue(method.getReturnType());
                        }
                    });
        }

        private PreparedStatement statement(String sql, List<Write> pending) {
            List<Map<Integer, Object>> batch = new ArrayList<>();
            Map<Integer, Object> parameters = new HashMap<>();
            return (PreparedStatement) Proxy.newProxyInstance(PreparedStatement.class.getClassLoader(),
                    new Class<?>[] {PreparedStatement.class}, (proxy, method, args) -> {
                        String name = method.getName();
                        if (name.startsWith("set") && args != null && args.length > 1 && args[0] instanceof Integer index) {
                            parameters.put(index, "setNull".equals(name) ? null : args[1]);
                            return null;
                        }
                        if ("addBatch".equals(name)) {
                            batch.add(new HashMap<>(parameters));
                            return null;
                        }
                        if ("executeBatch".equals(name)) {
                            beforeExecute();
                            for (Map<Integer, Object> row : batch) {
                                pending.add(new Write(sql, new HashMap<>(row)));
                            }
                            return new int[batch.size()];
                        }
                        return defaultValue(method.getReturnType());
                    });
        }

        private void beforeExecute() throws Throwable {
            if (blockNext.compareAndSet(true, false)) {
                executeStarted.countDown();
                if (!allowExecute.await(5, TimeUnit.SECONDS)) {
                    throw new SQLException("Timed out waiting to release test database write");
                }
            }
            Throwable failure = nextFailure.getAndSet(null);
            if (failure != null) {
                throw failure;
            }
        }

        private static long number(Object value) {
            return value instanceof Number number ? number.longValue() : 0;
        }

        private static Object defaultValue(Class<?> type) {
            if (!type.isPrimitive() || type == void.class) {
                return null;
            }
            if (type == boolean.class) {
                return false;
            }
            if (type == char.class) {
                return '\0';
            }
            return 0;
        }
    }

    private record Write(String sql, Map<Integer, Object> parameters) {
    }
}
