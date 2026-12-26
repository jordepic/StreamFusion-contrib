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
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.streamfusion.CheckpointHandoffFixture;

class PaimonAlignedCheckpointHandoffTest {
  @TempDir Path directory;

  @ParameterizedTest
  @CsvSource({"2,true", "-1,false"})
  @Timeout(150)
  void stockScanAndCommitterContinueAcrossNativeHandoff(int buckets, boolean incremental)
      throws Exception {
    String query = "INSERT INTO output_rows SELECT k, SUM(v) FROM input_rows GROUP BY k";
    var loader = EnvironmentSettings.newInstance().inBatchMode().build();
    var batch = TableEnvironment.create(loader);
    openCatalog(batch);
    batch.executeSql("CREATE TABLE input_rows(k BIGINT NOT NULL,v BIGINT) WITH ('bucket'='-1')");
    batch.executeSql(
        "CREATE TABLE output_rows(k BIGINT NOT NULL,total BIGINT,"
            + "PRIMARY KEY(k) NOT ENFORCED) WITH ('bucket'='"
            + buckets
            + "','write-only'='true')");
    var output =
        FileStoreTableFactory.create(
            LocalFileIO.create(),
            new org.apache.paimon.fs.Path(
                directory.resolve("warehouse/default.db/output_rows").toUri()));
    batch.executeSql("INSERT INTO input_rows VALUES (1,10),(1,11),(2,30)").await();
    try (var fixture =
        new CheckpointHandoffFixture(directory.resolve("checkpoints"), incremental)) {
      var stock = fixture.submit(query, this::openCatalog, null, false);
      await(stock, output, List.of("1:21", "2:30"));
      var vertices = fixture.vertices(stock);
      var stockCheckpoint = fixture.checkpoint(stock);
      stock.cancel().get(30, TimeUnit.SECONDS);

      batch.executeSql("INSERT INTO input_rows VALUES (1,9),(2,4)").await();
      var nativeJob = fixture.submit(query, this::openCatalog, stockCheckpoint, true);
      assertEquals(vertices, fixture.vertices(nativeJob));
      await(nativeJob, output, List.of("1:30", "2:34"));
      var nativeCheckpoint = fixture.checkpoint(nativeJob);
      nativeJob.cancel().get(30, TimeUnit.SECONDS);

      batch.executeSql("INSERT INTO input_rows VALUES (1,2),(3,7)").await();
      var resumed = fixture.submit(query, this::openCatalog, nativeCheckpoint, true);
      assertEquals(vertices, fixture.vertices(resumed));
      await(resumed, output, List.of("1:32", "2:34", "3:7"));
      resumed.cancel().get(30, TimeUnit.SECONDS);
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
