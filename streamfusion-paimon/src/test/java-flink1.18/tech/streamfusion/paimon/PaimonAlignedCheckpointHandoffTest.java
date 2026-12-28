package tech.streamfusion.paimon;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.types.RowKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.streamfusion.CheckpointHandoffFixture;

class PaimonAlignedCheckpointHandoffTest {
  @TempDir Path directory;

  @Test
  void explainReportsWhyTheReleasedWriterIsKept() throws Exception {
    var environment =
        org.apache.flink.streaming.api.environment.StreamExecutionEnvironment
            .getExecutionEnvironment();
    environment.setStateBackend(
        new org.apache.flink.contrib.streaming.state.EmbeddedRocksDBStateBackend());
    var tables = tech.streamfusion.NativePlannerTestEnvironment.create(environment);
    tables.getConfig().set("streamfusion.flink118.aligned-checkpoint-import", "true");
    tables.getConfig().set("streamfusion.operator.paimonSink.enabled", "false");
    tables.getConfig().set("streamfusion.operator.calc.enabled", "false");
    openCatalog(tables);
    tables.executeSql("CREATE TABLE input_rows(k BIGINT,v BIGINT) WITH ('bucket'='-1')");
    tables.executeSql("CREATE TABLE output_rows(k BIGINT,v BIGINT) WITH ('bucket'='-1')");
    String explain = tables.explainSql("INSERT INTO output_rows SELECT k,v+1 FROM input_rows");
    assertTrue(explain.contains("(NativePaimonSource)"), explain);
    assertTrue(explain.contains("native Paimon sink execution is disabled"), explain);
    assertTrue(explain.contains("native Calc execution is disabled"), explain);
  }

  @Test
  @Timeout(150)
  void splitMonitorSourcePreservesWatermarksAcrossHandoff() throws Exception {
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    batch.executeSql(
        "CREATE TABLE input_rows(k BIGINT,v BIGINT,ts TIMESTAMP(3),"
            + "WATERMARK FOR ts AS TIMESTAMPADD(SECOND,-1,ts))"
            + " WITH ('bucket'='-1','scan.parallelism'='1',"
            + "'consumer-id'='watermarked','consumer.mode'='exactly-once',"
            + "'consumer.expiration-time'='1 h','continuous.discovery-interval'='100 ms')");
    batch.executeSql("CREATE TABLE output_rows(k BIGINT,v BIGINT) WITH ('bucket'='-1')");
    batch
        .executeSql(
            "INSERT INTO input_rows VALUES (1,10,TIMESTAMP '2024-01-01 00:00:01'),"
                + "(2,20,TIMESTAMP '2024-01-01 00:00:02'),"
                + "(10,100,TIMESTAMP '2024-01-01 00:00:11')")
        .await();
    var output = table("output_rows");
    String query =
        "INSERT INTO output_rows SELECT SUM(k),SUM(v) FROM TABLE(TUMBLE(TABLE input_rows,"
            + " DESCRIPTOR(ts), INTERVAL '10' SECOND)) GROUP BY window_start,window_end";
    try (var fixture = new CheckpointHandoffFixture(directory.resolve("checkpoints"), true)) {
      var stock = fixture.submit(query, this::openCatalog, null, false);
      await(stock, output, List.of("3:30"));
      var vertices = fixture.vertices(stock);
      var stockCheckpoint = fixture.checkpoint(stock);
      fixture.cancelAndWait(stock);

      batch
          .executeSql("INSERT INTO input_rows VALUES (20,200,TIMESTAMP '2024-01-01 00:00:21')")
          .await();
      var nativeJob =
          fixture.submit(
              query,
              this::openCatalog,
              stockCheckpoint,
              true,
              "NativePaimonSplitReadOperator",
              "NativePaimonWriteOperator");
      assertEquals(vertices, fixture.vertices(nativeJob));
      await(nativeJob, output, List.of("10:100", "3:30"));
      var nativeCheckpoint = fixture.checkpoint(nativeJob);
      fixture.cancelAndWait(nativeJob);

      batch
          .executeSql("INSERT INTO input_rows VALUES (30,300,TIMESTAMP '2024-01-01 00:00:31')")
          .await();
      var resumed =
          fixture.submit(
              query,
              this::openCatalog,
              nativeCheckpoint,
              true,
              "NativePaimonSplitReadOperator",
              "NativePaimonWriteOperator");
      assertEquals(vertices, fixture.vertices(resumed));
      await(resumed, output, List.of("10:100", "20:200", "3:30"));
      fixture.cancelAndWait(resumed);
    }
  }

  @Test
  @Timeout(150)
  void postponeWriterContinuesReleasedStagingFiles() throws Exception {
    org.junit.jupiter.api.Assumptions.assumeTrue(
        java.util.Arrays.stream(org.apache.paimon.table.BucketMode.values())
            .anyMatch(mode -> mode.name().equals("POSTPONE_MODE")));
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    batch.executeSql("CREATE TABLE input_rows(k BIGINT,v BIGINT) WITH ('bucket'='-1')");
    batch.executeSql(
        "CREATE TABLE output_rows(k BIGINT NOT NULL,v BIGINT,PRIMARY KEY(k) NOT ENFORCED)"
            + " WITH ('bucket'='-2','write-only'='true')");
    batch.executeSql("INSERT INTO input_rows VALUES (1,10),(2,20)").await();
    var output = table("output_rows");
    String query = "INSERT INTO output_rows SELECT k,v+1 FROM input_rows";
    try (var fixture = new CheckpointHandoffFixture(directory.resolve("checkpoints"), true)) {
      var stock = fixture.submit(query, this::openCatalog, null, false);
      awaitStaged(stock, output, 2);
      var vertices = fixture.vertices(stock);
      var stockCheckpoint = fixture.checkpoint(stock);
      fixture.cancelAndWait(stock);

      batch.executeSql("INSERT INTO input_rows VALUES (1,30),(3,40)").await();
      var nativeJob =
          fixture.submit(
              query,
              this::openCatalog,
              stockCheckpoint,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(vertices, fixture.vertices(nativeJob));
      awaitStaged(nativeJob, output, 4);
      var nativeCheckpoint = fixture.checkpoint(nativeJob);
      fixture.cancelAndWait(nativeJob);

      batch.executeSql("INSERT INTO input_rows VALUES (1,50),(2,60)").await();
      var resumed =
          fixture.submit(
              query,
              this::openCatalog,
              nativeCheckpoint,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(vertices, fixture.vertices(resumed));
      awaitStaged(resumed, output, 6);
      fixture.cancelAndWait(resumed);
    }
    batch
        .getConfig()
        .set(org.apache.flink.table.api.config.TableConfigOptions.TABLE_DML_SYNC, true);
    batch
        .executeSql("CALL sys.compact('default.output_rows'" + ", ''".repeat(6) + ", 'full')")
        .await();
    assertEquals(List.of("1:51", "2:61", "3:41"), rows(table("output_rows")));
  }

  @ParameterizedTest
  @CsvSource({
    "false,false,plain", "true,false,plain", "false,true,plain",
    "false,false,consumer", "false,false,nested", "false,false,checkpoint-align",
    "false,false,row-tracking", "false,false,data-evolution"
  })
  @Timeout(150)
  void bucketUnawareAppendRestoresTheNativeWriter(
      boolean coordinatorCommit, boolean compaction, String sourceMode) throws Exception {
    boolean exactConsumer = sourceMode.equals("consumer");
    boolean nested = sourceMode.equals("nested");
    boolean checkpointAlign = sourceMode.equals("checkpoint-align");
    boolean dataEvolution = sourceMode.equals("data-evolution");
    boolean rowTracking = dataEvolution || sourceMode.equals("row-tracking");
    if (rowTracking) {
      org.junit.jupiter.api.Assumptions.assumeTrue(
          java.util.Arrays.stream(org.apache.paimon.CoreOptions.class.getFields())
              .anyMatch(field -> field.getName().equals("ROW_TRACKING_ENABLED")));
    }
    String storageOptions =
        (rowTracking ? ",'row-tracking.enabled'='true'" : "")
            + (dataEvolution ? ",'data-evolution.enabled'='true'" : "");
    if (checkpointAlign) {
      org.junit.jupiter.api.Assumptions.assumeTrue(
          java.util.Arrays.stream(org.apache.paimon.flink.FlinkConnectorOptions.class.getFields())
              .anyMatch(field -> field.getName().equals("SOURCE_CHECKPOINT_ALIGN_ENABLED")));
    }
    if (coordinatorCommit) {
      org.junit.jupiter.api.Assumptions.assumeTrue(
          java.util.Arrays.stream(org.apache.paimon.flink.FlinkConnectorOptions.class.getFields())
              .anyMatch(field -> field.getName().equals("SINK_COORDINATOR_COMMIT_ENABLED")));
    }
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    batch.executeSql(
        "CREATE TABLE input_rows(k BIGINT,"
            + (nested ? "payload ROW<n BIGINT,label STRING>" : "v BIGINT")
            + ") WITH ('bucket'='-1'"
            + (exactConsumer
                ? ",'consumer-id'='handoff','consumer.mode'='exactly-once',"
                    + "'consumer.expiration-time'='1 h'"
                : "")
            + (checkpointAlign
                ? ",'source.checkpoint-align.enabled'='true','scan.parallelism'='1'"
                : "")
            + (exactConsumer || checkpointAlign ? ",'continuous.discovery-interval'='100 ms'" : "")
            + storageOptions
            + ")");
    batch.executeSql(
        "CREATE TABLE output_rows(k BIGINT,v BIGINT) WITH ('bucket'='-1','write-only'='"
            + !compaction
            + "'"
            + (coordinatorCommit ? ",'sink.coordinator-commit.enabled'='true'" : "")
            + storageOptions
            + ")");
    String seed =
        "INSERT INTO input_rows VALUES "
            + (nested
                ? "(1,ROW(10,'a')),(2,CAST(NULL AS ROW<n BIGINT,label STRING>))"
                : "(1,10),(2,20)");
    if (!checkpointAlign) batch.executeSql(seed).await();
    String query =
        "INSERT INTO output_rows SELECT k," + (nested ? "payload.n" : "v") + "+1 FROM input_rows";
    String second = nested ? "2:null" : "2:21";
    String writer =
        coordinatorCommit ? "NativePaimonCoordinatorCommitOperator" : "NativePaimonWriteOperator";
    String reader = exactConsumer ? "NativePaimonSplitReadOperator" : "NativePaimonSource";
    var accelerated =
        compaction
            ? new String[] {reader, writer, "NativePaimonAppendCompactWorker"}
            : new String[] {reader, writer};
    var output = table("output_rows");
    try (var fixture = new CheckpointHandoffFixture(directory.resolve("checkpoints"), true)) {
      var stock = fixture.submit(query, this::openCatalog, null, false);
      if (checkpointAlign) {
        // Make the first snapshot arrive while the aligned enumerator is taking a checkpoint.
        fixture.awaitCheckpointStarted(stock);
        batch.executeSql(seed).await();
      }
      await(stock, output, List.of("1:11", second));
      var vertices = fixture.vertices(stock);
      var stockCheckpoint =
          checkpointAlign ? fixture.latestCompletedCheckpoint(stock) : fixture.checkpoint(stock);
      fixture.cancelAndWait(stock);

      batch
          .executeSql("INSERT INTO input_rows VALUES (3," + (nested ? "ROW(30,'c')" : "30") + ")")
          .await();
      var nativeJob = fixture.submit(query, this::openCatalog, stockCheckpoint, true, accelerated);
      assertEquals(vertices, fixture.vertices(nativeJob));
      await(nativeJob, output, List.of("1:11", second, "3:31"));
      var nativeCheckpoint =
          checkpointAlign
              ? fixture.latestCompletedCheckpoint(nativeJob)
              : fixture.checkpoint(nativeJob);
      fixture.cancelAndWait(nativeJob);

      batch
          .executeSql("INSERT INTO input_rows VALUES (4," + (nested ? "ROW(40,'d')" : "40") + ")")
          .await();
      var resumed = fixture.submit(query, this::openCatalog, nativeCheckpoint, true, accelerated);
      assertEquals(vertices, fixture.vertices(resumed));
      await(resumed, output, List.of("1:11", second, "3:31", "4:41"));
      if (rowTracking) {
        var rowIds = new java.util.TreeSet<Long>();
        for (var entry : output.store().newScan().plan().files()) {
          var file = entry.file();
          long first = (Long) file.getClass().getMethod("firstRowId").invoke(file);
          for (long row = 0; row < file.rowCount(); row++) {
            assertTrue(rowIds.add(first + row), "Paimon committed a duplicate row ID");
          }
        }
        assertEquals(4, rowIds.size());
      }
      if (exactConsumer) {
        var input = table("input_rows");
        var consumers =
            new org.apache.paimon.consumer.ConsumerManager(input.fileIO(), input.location());
        long nextSnapshot = input.snapshotManager().latestSnapshotId() + 1;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (consumers.consumer("handoff").map(c -> c.nextSnapshot()).orElse(0L) < nextSnapshot) {
          assertTrue(
              System.nanoTime() < deadline, "Paimon did not retain the resumed consumer cursor");
          Thread.sleep(100);
        }
      }
      fixture.cancelAndWait(resumed);
    }
  }

  @ParameterizedTest
  @CsvSource({
    "2,true,false,false",
    "-1,false,false,false",
    "2,false,true,false",
    "-1,true,true,false",
    "2,true,true,true"
  })
  @Timeout(150)
  void stockScanAndCommitterContinueAcrossNativeHandoff(
      int buckets, boolean incremental, boolean changelog, boolean watermarkBounded)
      throws Exception {
    String query = "INSERT INTO output_rows SELECT k, SUM(v) FROM input_rows GROUP BY k";
    var loader = EnvironmentSettings.newInstance().inBatchMode().build();
    var batch = TableEnvironment.create(loader);
    openCatalog(batch);
    batch.executeSql(
        changelog
            ? "CREATE TABLE input_rows(id BIGINT NOT NULL,k BIGINT NOT NULL,v BIGINT,"
                + "PRIMARY KEY(id) NOT ENFORCED) WITH ('bucket'='2','changelog-producer'='input'"
                + (watermarkBounded ? ",'scan.bounded.watermark'='100'" : "")
                + ")"
            : "CREATE TABLE input_rows(k BIGINT NOT NULL,v BIGINT) WITH ('bucket'='-1')");
    batch.executeSql(
        "CREATE TABLE output_rows(k BIGINT NOT NULL,total BIGINT,"
            + "PRIMARY KEY(k) NOT ENFORCED) WITH ('bucket'='"
            + buckets
            + "','write-only'='true')");
    var input = table("input_rows");
    var output = table("output_rows");
    if (changelog)
      commit(
          input,
          1,
          GenericRow.of(11L, 1L, 10L),
          GenericRow.of(12L, 1L, 11L),
          GenericRow.of(21L, 2L, 30L));
    else batch.executeSql("INSERT INTO input_rows VALUES (1,10),(1,11),(2,30)").await();
    try (var fixture =
        new CheckpointHandoffFixture(directory.resolve("checkpoints"), incremental)) {
      var stock = fixture.submit(query, this::openCatalog, null, false);
      await(stock, output, List.of("1:21", "2:30"));
      var vertices = fixture.vertices(stock);
      var stockCheckpoint = fixture.checkpoint(stock);
      fixture.cancelAndWait(stock);

      if (changelog)
        commit(
            input,
            2,
            GenericRow.ofKind(RowKind.UPDATE_BEFORE, 11L, 1L, 10L),
            GenericRow.ofKind(RowKind.UPDATE_AFTER, 11L, 1L, 19L),
            GenericRow.ofKind(RowKind.UPDATE_BEFORE, 21L, 2L, 30L),
            GenericRow.ofKind(RowKind.UPDATE_AFTER, 21L, 2L, 34L));
      else batch.executeSql("INSERT INTO input_rows VALUES (1,9),(2,4)").await();
      var nativeJob =
          fixture.submit(
              query,
              this::openCatalog,
              stockCheckpoint,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(vertices, fixture.vertices(nativeJob));
      await(nativeJob, output, List.of("1:30", "2:34"));
      var nativeCheckpoint = fixture.checkpoint(nativeJob);
      fixture.cancelAndWait(nativeJob);

      if (changelog)
        commit(
            input, 3, GenericRow.ofKind(RowKind.DELETE, 12L, 1L, 11L), GenericRow.of(31L, 3L, 7L));
      else batch.executeSql("INSERT INTO input_rows VALUES (1,2),(3,7)").await();
      var resumed =
          fixture.submit(
              query,
              this::openCatalog,
              nativeCheckpoint,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(vertices, fixture.vertices(resumed));
      await(resumed, output, List.of(changelog ? "1:19" : "1:32", "2:34", "3:7"));
      fixture.cancelAndWait(resumed);
    }
  }

  private FileStoreTable table(String name) {
    return FileStoreTableFactory.create(
        LocalFileIO.create(),
        new org.apache.paimon.fs.Path(
            directory.resolve("warehouse/default.db").resolve(name).toUri()));
  }

  private static void commit(FileStoreTable table, long checkpoint, GenericRow... rows)
      throws Exception {
    var builder = table.newStreamWriteBuilder().withCommitUser("fixture-source");
    try (var write = builder.newWrite();
        var commit = builder.newCommit()) {
      for (var row : rows) write.write(row);
      commit.commit(checkpoint, write.prepareCommit(true, checkpoint));
    }
  }

  private void openCatalog(TableEnvironment tables) {
    tables.executeSql(
        "CREATE CATALOG p WITH ('type'='paimon','warehouse'='"
            + directory.resolve("warehouse").toUri()
            + "')");
    tables.useCatalog("p");
  }

  private static void await(JobClient job, FileStoreTable output, List<String> expected)
      throws Exception {
    long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
    List<String> rows;
    do {
      assertTrue(System.nanoTime() < deadline, "Paimon commits did not reach " + expected);
      if (job.getJobStatus().get(5, TimeUnit.SECONDS).isGloballyTerminalState())
        job.getJobExecutionResult().get(5, TimeUnit.SECONDS);
      rows = rows(output);
      if (!rows.equals(expected)) Thread.sleep(100);
    } while (!rows.equals(expected));
  }

  private static List<String> rows(FileStoreTable output) throws Exception {
    var builder = output.newReadBuilder();
    var rows = new ArrayList<String>();
    try (var reader = builder.newRead().createReader(builder.newScan().plan())) {
      reader.forEachRemaining(
          row -> rows.add(row.getLong(0) + ":" + (row.isNullAt(1) ? "null" : row.getLong(1))));
    }
    Collections.sort(rows);
    return rows;
  }

  private static void awaitStaged(JobClient job, FileStoreTable output, long expected)
      throws Exception {
    long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
    do {
      if (job.getJobStatus().get(5, TimeUnit.SECONDS).isGloballyTerminalState())
        job.getJobExecutionResult().get(5, TimeUnit.SECONDS);
      long staged =
          output.store().newScan().plan().files().stream()
              .filter(file -> file.bucket() == -2)
              .mapToLong(file -> file.file().rowCount())
              .sum();
      if (staged == expected) return;
      assertTrue(staged < expected, "Paimon replayed already staged rows");
      Thread.sleep(100);
    } while (System.nanoTime() < deadline);
    throw new AssertionError("Paimon did not stage " + expected + " rows");
  }
}
