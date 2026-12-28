package org.example.canonical;

import static org.junit.jupiter.api.Assertions.*;

import java.io.DataInputStream;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.contrib.streaming.state.EmbeddedRocksDBStateBackend;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class AlignedCheckpointPlannerTest {
  @TempDir Path directory;

  @Test
  @org.junit.jupiter.api.Timeout(120)
  void capturesFlinksAsyncLookupWithItsOriginalGraph() throws Exception {
    String query =
        "INSERT INTO result_table SELECT p.k,CAST(CHAR_LENGTH(d.v) AS BIGINT) FROM probes p"
            + " JOIN dim FOR SYSTEM_TIME AS OF p.pt AS d ON p.k=d.k";
    var committed = directory.resolve("committed");
    java.util.function.BiConsumer<StreamTableEnvironment, String> register = (table, mode) -> {
      table.executeSql(
          "CREATE TABLE probes(k BIGINT, pt AS PROCTIME()) WITH ('connector'='datagen',"
              + "'rows-per-second'='1','fields.k.kind'='sequence','fields.k.start'='0','fields.k.end'='9')");
      table.executeSql("CREATE TABLE dim(k BIGINT,v STRING) WITH ('connector'='test-lookup-async',"
          + "'test-mode'='" + mode + "')");
      table.executeSql("CREATE TABLE result_table(k BIGINT,n BIGINT) WITH"
          + " ('connector'='canonical-fixture','output'='" + committed
          + "','witness'='" + directory.resolve("lookup") + "')");
    };
    // Keep periodic checkpoints from subsuming the explicitly selected async queue snapshot.
    try (var fixture =
        new tech.streamfusion.CheckpointHandoffFixture(
            directory.resolve("checkpoints"), true, TimeUnit.MINUTES.toMillis(2))) {
      var stock = fixture.submit(query, table -> register.accept(table, "never"), null, false);
      var vertices = fixture.vertices(stock);
      var checkpoint = fixture.checkpoint(stock);
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(6);
      while (!hasPendingLookups(checkpoint)) {
        assertTrue(System.nanoTime() < deadline, "Stock Flink did not checkpoint any pending probes");
        Thread.sleep(100);
        checkpoint = fixture.checkpoint(stock);
      }
      fixture.cancelAndWait(stock);
      var resumed = fixture.submit(query, table -> {
        register.accept(table, "normal");
        String explain = table.explainSql(query);
        assertTrue(explain.contains("NativeAsyncLookupHandoffOperator"), explain);
      }, checkpoint, true);
      assertEquals(vertices, fixture.vertices(resumed));
      resumed.getJobExecutionResult().get(30, TimeUnit.SECONDS);
      var type = org.apache.flink.table.types.logical.RowType.of(
          new org.apache.flink.table.types.logical.BigIntType(),
          new org.apache.flink.table.types.logical.BigIntType());
      var rows = CanonicalFixtureFactory.committedRows(committed, type);
      rows.sort(String::compareTo);
      assertEquals(List.of("+I|0|5", "+I|1|6", "+I|2|8", "+I|3|5", "+I|4|6"), rows);
    }
  }

  private static boolean hasPendingLookups(String pointer) throws Exception {
    try (var input = new DataInputStream(Files.newInputStream(Path.of(URI.create(pointer)).resolve("_metadata")))) {
      var metadata = org.apache.flink.runtime.checkpoint.Checkpoints.loadCheckpointMetadata(
          input, Thread.currentThread().getContextClassLoader(), pointer);
      return metadata.getOperatorStates().stream()
          .flatMap(operator -> operator.getStates().stream())
          .flatMap(subtask -> subtask.getManagedOperatorState().stream())
          .map(handle -> handle.getStateNameToPartitionOffsets().get("_async_wait_operator_state_"))
          .anyMatch(queue -> queue != null && queue.getOffsets().length > 0);
    }
  }

  @Test
  void explainReportsStockFallbackForUnalignedCheckpointing() throws Exception {
    var original = Thread.currentThread().getContextClassLoader();
    var loader = CanonicalJobWorker.nativePlannerLoader(original, directory);
    Thread.currentThread().setContextClassLoader(loader);
    try {
      var environment = StreamExecutionEnvironment.getExecutionEnvironment();
      environment.setParallelism(2);
      environment.enableCheckpointing(1000);
      environment.getCheckpointConfig().enableUnalignedCheckpoints();
      var table =
          StreamTableEnvironment.create(
              environment,
              EnvironmentSettings.newInstance().inStreamingMode().withClassLoader(loader).build());
      table.getConfig().set("state.backend", "rocksdb");
      table.getConfig().set("streamfusion.flink118.aligned-checkpoint-import", "true");
      table.executeSql(
          "CREATE TABLE input_table (k BIGINT, v BIGINT) WITH ('connector'='datagen')");
      table.executeSql(
          "CREATE TABLE output_table (k BIGINT, v BIGINT) WITH ('connector'='blackhole')");
      String explain =
          table.explainSql("INSERT INTO output_table SELECT k, SUM(v) FROM input_table GROUP BY k");
      assertTrue(explain.contains("StreamFusion checkpoint handoff"), explain);
      assertTrue(explain.contains("Flink fallback because"), explain);
      assertTrue(explain.contains("unaligned checkpoints are enabled"), explain);
      assertInstanceOf(EmbeddedRocksDBStateBackend.class, environment.getStateBackend());
      assertEquals("rocksdb", table.getConfig().get(StateBackendOptions.STATE_BACKEND));

      table.getConfig().getConfiguration().removeConfig(StateBackendOptions.STATE_BACKEND);
      var backend = new EmbeddedRocksDBStateBackend(true);
      environment.setStateBackend(backend);
      table.explainSql("INSERT INTO output_table SELECT k, SUM(v) FROM input_table GROUP BY k");
      assertSame(backend, environment.getStateBackend());
    } finally {
      Thread.currentThread().setContextClassLoader(original);
    }
  }
}
