package org.example.canonical;

final class CanonicalWorkerCompat {
  private CanonicalWorkerCompat() {}

  static org.apache.flink.runtime.minicluster.MiniCluster cluster(
      org.apache.flink.runtime.minicluster.MiniClusterConfiguration config,
      java.util.function.Consumer<org.apache.flink.runtime.jobgraph.JobGraph> submitted) {
    return new org.apache.flink.runtime.minicluster.MiniCluster(config) {
      @Override
      public java.util.concurrent.CompletableFuture<org.apache.flink.api.common.JobSubmissionResult>
          submitJob(org.apache.flink.runtime.jobgraph.JobGraph job) {
        submitted.accept(job);
        return super.submitJob(job);
      }
    };
  }

  static java.util.Map<?, ?> submittedContracts(org.apache.flink.runtime.jobgraph.JobGraph job)
      throws Exception {
    // The planner clears its temporary options after handing the original graph to the executor.
    var settings = job.getCheckpointingSettings();
    var serialized = settings == null ? null : settings.getDefaultStateBackend();
    if (serialized == null) throw new AssertionError("Missing the submitted checkpoint backend");
    var backend = serialized.deserializeValue(Thread.currentThread().getContextClassLoader());
    if (!backend.getClass().getName().equals("tech.streamfusion.state.CanonicalStateBackend"))
      throw new AssertionError("Missing the submitted canonical state backend: " + backend);
    var field = backend.getClass().getDeclaredField("contracts");
    field.setAccessible(true);
    return (java.util.Map<?, ?>) field.get(backend);
  }

  static boolean supportsHandoffExecutor() {
    return true;
  }

  static void verifyHeapTimerCheckpoint(String pointer) throws Exception {
    var path = java.nio.file.Path.of(java.net.URI.create(pointer)).resolve("_metadata");
    try (var input = new java.io.DataInputStream(java.nio.file.Files.newInputStream(path))) {
      var metadata = org.apache.flink.runtime.checkpoint.Checkpoints.loadCheckpointMetadata(
          input, Thread.currentThread().getContextClassLoader(), pointer);
      if (metadata.getOperatorStates().stream()
          .flatMap(operator -> operator.getStates().stream())
          .noneMatch(subtask -> !subtask.getRawKeyedState().isEmpty()))
        throw new AssertionError("Flink did not checkpoint heap timers");
    }
  }

  static String operatorName(org.apache.flink.runtime.checkpoint.OperatorState state) {
    return "";
  }

  static String plan(org.apache.flink.runtime.executiongraph.AccessExecutionGraph graph) {
    return graph.getJsonPlan();
  }

  public static String storage(
      org.apache.flink.streaming.api.environment.StreamExecutionEnvironment env) {
    return String.valueOf(env.getCheckpointConfig().getCheckpointStorage());
  }

  static java.util.stream.Stream<String> kafkaNamingStrategies() {
    return java.util.stream.Stream.of("incrementing");
  }

  static String kafkaNamingOption(String naming) {
    if (!naming.equals("incrementing")) throw new IllegalArgumentException(naming);
    return "";
  }

  static String kafkaOwnership(String naming) {
    kafkaNamingOption(naming);
    return "LEGACY_SUBTASK_ID";
  }

  static String[] kafkaWriterState(Object writer, int subtask, int parallelism) throws Exception {
    // The 3.2 writer class is package-private; its only durable field is the prefix.
    var prefix = writer.getClass().getDeclaredMethod("getTransactionalIdPrefix");
    prefix.setAccessible(true);
    return new String[] {
      (String) prefix.invoke(writer), subtask + "/" + parallelism + "/LEGACY_SUBTASK_ID", "0"
    };
  }

  @SuppressWarnings("unchecked")
  static java.util.List<String> kafkaPendingCommittables(
      org.apache.flink.core.io.SimpleVersionedSerializer<?> serializer,
      byte[] bytes,
      int subtask,
      int parallelism)
      throws Exception {
    var collectorSerializer =
        new org.apache.flink.streaming.runtime.operators.sink.committables
            .CommittableCollectorSerializer<>(
            (org.apache.flink.core.io.SimpleVersionedSerializer<Object>) serializer,
            subtask,
            parallelism);
    var collector =
        org.apache.flink.core.io.SimpleVersionedSerialization.readVersionAndDeSerialize(
            collectorSerializer, bytes);
    var transactions = new java.util.ArrayList<String>();
    int expected = 0;
    // Released 1.18 exposes requests only within the runtime package. Inspect the decoded copy.
    for (var manager : collector.getCheckpointCommittablesUpTo(Long.MAX_VALUE)) {
      expected += manager.getSummary().getNumberOfPendingCommittables();
      var pending = manager.getClass().getDeclaredMethod("getPendingRequests", boolean.class);
      pending.setAccessible(true);
      var requests =
          (java.util.Collection<
                  org.apache.flink.api.connector.sink2.Committer.CommitRequest<Object>>)
              pending.invoke(manager, false);
      for (var request : requests) {
        Object committable = request.getCommittable();
        var transaction = committable.getClass().getDeclaredMethod("getTransactionalId");
        transaction.setAccessible(true);
        transactions.add((String) transaction.invoke(committable));
      }
    }
    if (transactions.size() != expected)
      throw new java.io.IOException("Incomplete released Kafka committable inventory");
    return transactions;
  }

  static String kafkaFailureEvidence() {
    return "FENCED_COMMITTABLE_STATE";
  }
}
