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
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.streamfusion.CheckpointHandoffFixture;

class PaimonAlignedCheckpointHandoffTest {
  @TempDir Path directory;

  @ParameterizedTest
  @CsvSource({"false,false", "true,false", "false,true"})
  @Timeout(150)
  void bucketUnawareAppendRestoresTheNativeWriter(boolean coordinatorCommit, boolean compaction)
      throws Exception {
    if (coordinatorCommit) {
      org.junit.jupiter.api.Assumptions.assumeTrue(
          java.util.Arrays.stream(org.apache.paimon.flink.FlinkConnectorOptions.class.getFields())
              .anyMatch(field -> field.getName().equals("SINK_COORDINATOR_COMMIT_ENABLED")));
    }
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    batch.executeSql("CREATE TABLE input_rows(k BIGINT,v BIGINT) WITH ('bucket'='-1')");
    batch.executeSql(
        "CREATE TABLE output_rows(k BIGINT,v BIGINT) WITH ('bucket'='-1','write-only'='"
            + !compaction
            + "'"
            + (coordinatorCommit ? ",'sink.coordinator-commit.enabled'='true'" : "")
            + ")");
    batch.executeSql("INSERT INTO input_rows VALUES (1,10),(2,20)").await();
    String query = "INSERT INTO output_rows SELECT k,v+1 FROM input_rows";
    String writer =
        coordinatorCommit ? "NativePaimonCoordinatorCommitOperator" : "NativePaimonWriteOperator";
    var accelerated =
        compaction
            ? new String[] {"NativePaimonSource", writer, "NativePaimonAppendCompactWorker"}
            : new String[] {"NativePaimonSource", writer};
    var output = table("output_rows");
    try (var fixture = new CheckpointHandoffFixture(directory.resolve("checkpoints"), true)) {
      var stock = fixture.submit(query, this::openCatalog, null, false);
      await(stock, output, List.of("1:11", "2:21"));
      var vertices = fixture.vertices(stock);
      var stockCheckpoint = fixture.checkpoint(stock);
      fixture.cancelAndWait(stock);

      batch.executeSql("INSERT INTO input_rows VALUES (3,30)").await();
      var nativeJob = fixture.submit(query, this::openCatalog, stockCheckpoint, true, accelerated);
      assertEquals(vertices, fixture.vertices(nativeJob));
      await(nativeJob, output, List.of("1:11", "2:21", "3:31"));
      var nativeCheckpoint = fixture.checkpoint(nativeJob);
      fixture.cancelAndWait(nativeJob);

      batch.executeSql("INSERT INTO input_rows VALUES (4,40)").await();
      var resumed = fixture.submit(query, this::openCatalog, nativeCheckpoint, true, accelerated);
      assertEquals(vertices, fixture.vertices(resumed));
      await(resumed, output, List.of("1:11", "2:21", "3:31", "4:41"));
      fixture.cancelAndWait(resumed);
    }
  }

  @ParameterizedTest
  @CsvSource({"2,true,false", "-1,false,false", "2,false,true", "-1,true,true"})
  @Timeout(150)
  void stockScanAndCommitterContinueAcrossNativeHandoff(
      int buckets, boolean incremental, boolean changelog) throws Exception {
    String query = "INSERT INTO output_rows SELECT k, SUM(v) FROM input_rows GROUP BY k";
    var loader = EnvironmentSettings.newInstance().inBatchMode().build();
    var batch = TableEnvironment.create(loader);
    openCatalog(batch);
    batch.executeSql(
        changelog
            ? "CREATE TABLE input_rows(id BIGINT NOT NULL,k BIGINT NOT NULL,v BIGINT,"
                + "PRIMARY KEY(id) NOT ENFORCED) WITH ('bucket'='2','changelog-producer'='input')"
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

  private static void await(
      JobClient job, FileStoreTable output, List<String> expected)
      throws Exception {
    long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
    List<String> rows;
    do {
      assertTrue(System.nanoTime() < deadline, "Paimon commits did not reach " + expected);
      if (job.getJobStatus().get(5, TimeUnit.SECONDS).isGloballyTerminalState())
        job.getJobExecutionResult().get(5, TimeUnit.SECONDS);
      var builder = output.newReadBuilder();
      rows = new ArrayList<>();
      List<String> result = rows;
      try (var reader = builder.newRead().createReader(builder.newScan().plan())) {
        reader.forEachRemaining(row -> result.add(row.getLong(0) + ":" + row.getLong(1)));
      }
      Collections.sort(rows);
      if (!rows.equals(expected)) Thread.sleep(100);
    } while (!rows.equals(expected));
  }
}
