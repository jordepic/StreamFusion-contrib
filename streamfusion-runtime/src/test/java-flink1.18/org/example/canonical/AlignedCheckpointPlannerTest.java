package org.example.canonical;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class AlignedCheckpointPlannerTest {
  @TempDir Path directory;

  @Test
  void explainReportsStockFallbackIfAccelerationChangesTheDeployedGraph() throws Exception {
    var original = Thread.currentThread().getContextClassLoader();
    var loader = CanonicalJobWorker.nativePlannerLoader(original, directory);
    Thread.currentThread().setContextClassLoader(loader);
    try {
      var environment = StreamExecutionEnvironment.getExecutionEnvironment();
      environment.setParallelism(2);
      var table =
          StreamTableEnvironment.create(
              environment,
              EnvironmentSettings.newInstance().inStreamingMode().withClassLoader(loader).build());
      table.getConfig().set("state.backend", "rocksdb");
      table.getConfig().set("streamfusion.flink118.aligned-checkpoint-import", "true");
      table.executeSql("CREATE TABLE input_table (k BIGINT, v BIGINT) WITH ('connector'='datagen')");
      table.executeSql("CREATE TABLE output_table (k BIGINT, v BIGINT) WITH ('connector'='blackhole')");
      String explain = table.explainSql("INSERT INTO output_table SELECT k, SUM(v) FROM input_table GROUP BY k");
      assertTrue(explain.contains("StreamFusion checkpoint handoff"), explain);
      assertTrue(explain.contains("Flink fallback because"), explain);
      assertTrue(explain.contains("job vertex count changed") || explain.contains("job vertex"), explain);
    } finally {
      Thread.currentThread().setContextClassLoader(original);
    }
  }
}
