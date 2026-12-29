package tech.streamfusion;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.runtime.testutils.CommonTestUtils;
import org.apache.flink.runtime.testutils.InMemoryReporter;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.util.TestStreamEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.api.internal.TableEnvironmentImpl;

/** Drives connector handoffs through normal SQL submission and retained Flink checkpoints. */
public final class CheckpointHandoffFixture implements AutoCloseable {
  private final Configuration configuration = new Configuration();
  private final MiniCluster cluster;
  private final long checkpointIntervalMillis;

  public CheckpointHandoffFixture(Path checkpointDirectory, boolean incremental) throws Exception {
    this(checkpointDirectory, incremental, 250);
  }

  public CheckpointHandoffFixture(
      Path checkpointDirectory, boolean incremental, long checkpointIntervalMillis)
      throws Exception {
    this(checkpointDirectory, incremental, checkpointIntervalMillis, 4);
  }

  public CheckpointHandoffFixture(
      Path checkpointDirectory, boolean incremental, long checkpointIntervalMillis, int slots)
      throws Exception {
    this(checkpointDirectory, incremental, checkpointIntervalMillis, slots, null);
  }

  public CheckpointHandoffFixture(
      Path checkpointDirectory,
      boolean incremental,
      long checkpointIntervalMillis,
      int slots,
      InMemoryReporter reporter)
      throws Exception {
    this.checkpointIntervalMillis = checkpointIntervalMillis;
    configuration.set(StateBackendOptions.STATE_BACKEND, "rocksdb");
    configuration.set(CheckpointingOptions.INCREMENTAL_CHECKPOINTS, incremental);
    configuration.set(CheckpointingOptions.MAX_RETAINED_CHECKPOINTS, 4);
    configuration.set(org.apache.flink.configuration.RestOptions.BIND_PORT, "0");
    configuration.set(
        CheckpointingOptions.CHECKPOINTS_DIRECTORY, checkpointDirectory.toUri().toString());
    configuration.setString("restart-strategy.type", "fixed-delay");
    configuration.setString("restart-strategy.fixed-delay.attempts", "2");
    configuration.setString("restart-strategy.fixed-delay.delay", "100 ms");
    cluster =
        new MiniCluster(
            new MiniClusterConfiguration.Builder()
                .setConfiguration(
                    reporter == null ? configuration : reporter.addToConfiguration(configuration))
                .setNumTaskManagers(1)
                .setNumSlotsPerTaskManager(slots)
                .build());
    cluster.start();
  }

  public JobClient submit(
      String query, Consumer<StreamTableEnvironment> catalog, String checkpoint, boolean nativeRun)
      throws Exception {
    return submit(query, catalog, checkpoint, nativeRun, new String[0]);
  }

  public JobClient submit(
      String query,
      Consumer<StreamTableEnvironment> catalog,
      String checkpoint,
      boolean nativeRun,
      String... accelerated)
      throws Exception {
    var config = new Configuration(configuration);
    if (checkpoint != null) {
      config.setString("execution.savepoint.path", checkpoint);
      config.setString("execution.savepoint.restore-mode", "NO_CLAIM");
    }
    var env = new TestStreamEnvironment(cluster, config, 2, List.of(), List.of());
    env.setParallelism(2);
    env.setMaxParallelism(128);
    env.enableCheckpointing(checkpointIntervalMillis);
    env.getCheckpointConfig()
        .enableExternalizedCheckpoints(
            CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
    var tables =
        nativeRun ? NativePlannerTestEnvironment.create(env) : StreamTableEnvironment.create(env);
    tables.getConfig().set("streamfusion.native.enabled", Boolean.toString(nativeRun));
    tables.getConfig().set("table.optimizer.agg-phase-strategy", "ONE_PHASE");
    if (nativeRun)
      tables.getConfig().set("streamfusion.flink118.aligned-checkpoint-import", "true");
    catalog.accept(tables);
    var job = tables.executeSql(query).getJobClient().orElseThrow();
    if (nativeRun) {
      var planner = ((TableEnvironmentImpl) tables).getPlanner();
      var decision = planner.getClass().getDeclaredField("checkpointHandoffDecision");
      decision.setAccessible(true);
      String explanation = String.valueOf(decision.get(planner));
      String installed =
          explanation
              .lines()
              .filter(line -> line.startsWith("Accelerated operators:"))
              .findFirst()
              .orElse("");
      if (installed.isEmpty()
          || java.util.Arrays.stream(accelerated)
              .anyMatch(operator -> !installed.contains("(" + operator + ")"))) {
        throw new AssertionError(explanation + "\n" + deployment(job).getJsonPlan());
      }
    }
    return job;
  }

  public String checkpoint(JobClient job) throws Exception {
    CommonTestUtils.waitForAllTaskRunning(cluster, job.getJobID(), false);
    return cluster.triggerCheckpoint(job.getJobID()).get(60, TimeUnit.SECONDS);
  }

  public String latestCompletedCheckpoint(JobClient job) throws Exception {
    var completed =
        deployment(job).getCheckpointStatsSnapshot().getHistory().getLatestCompletedCheckpoint();
    if (completed == null || completed.getExternalPath() == null)
      throw new AssertionError("Flink did not publish a retained checkpoint for " + job.getJobID());
    return completed.getExternalPath();
  }

  public void cancelAndWait(JobClient job) throws Exception {
    job.cancel().get(30, TimeUnit.SECONDS);
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    while (System.nanoTime() < deadline) {
      var status = job.getJobStatus().get(5, TimeUnit.SECONDS);
      if (status == org.apache.flink.api.common.JobStatus.CANCELED) return;
      if (status.isGloballyTerminalState()) {
        job.getJobExecutionResult().get(5, TimeUnit.SECONDS);
        throw new AssertionError("Expected cancellation, got " + status);
      }
      Thread.sleep(50);
    }
    throw new AssertionError("Job did not finish cancellation before handoff: " + job.getJobID());
  }

  public List<String> vertices(JobClient job) throws Exception {
    return deployment(job).getAllVertices().entrySet().stream()
        .map(
            entry ->
                entry.getKey()
                    + "|"
                    + entry.getValue().getName().replaceAll("\\[\\d+\\]", "")
                    + "|"
                    + entry.getValue().getParallelism()
                    + "|"
                    + entry.getValue().getMaxParallelism())
        .sorted()
        .collect(Collectors.toList());
  }

  private org.apache.flink.runtime.executiongraph.AccessExecutionGraph deployment(JobClient job)
      throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    do {
      var graph = cluster.getExecutionGraph(job.getJobID()).get(5, TimeUnit.SECONDS);
      if (!graph.getAllVertices().isEmpty()) return graph;
      if (graph.getState().isGloballyTerminalState())
        job.getJobExecutionResult().get(5, TimeUnit.SECONDS);
      Thread.sleep(50);
    } while (System.nanoTime() < deadline);
    throw new AssertionError("Flink did not publish a deployed job graph");
  }

  @Override
  public void close() throws Exception {
    cluster.close();
  }
}
