package tech.streamfusion.state;

import java.io.DataInputStream;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.runtime.checkpoint.CheckpointProperties;
import org.apache.flink.runtime.checkpoint.Checkpoints;
import org.apache.flink.runtime.checkpoint.metadata.CheckpointMetadata;
import org.apache.flink.runtime.jobgraph.RestoreMode;
import org.apache.flink.runtime.jobgraph.SavepointRestoreSettings;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterJobClient;
import org.apache.flink.runtime.state.IncrementalRemoteKeyedStateHandle;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.table.api.CompiledPlan;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.api.internal.TableEnvironmentImpl;
import org.apache.flink.table.delegation.InternalPlan;
import org.apache.flink.table.operations.ModifyOperation;
import org.apache.flink.table.planner.delegation.DefaultExecutor;
import org.apache.flink.util.InstantiationUtil;

/** Exercises state contracts independently of the production graph-identity requirement. */
public final class StockCheckpointFixture {
  private StockCheckpointFixture() {}

  public static JobClient submit(
      StreamTableEnvironment table,
      StreamExecutionEnvironment environment,
      MiniCluster cluster,
      CompiledPlan plan,
      String sql,
      ClassLoader loader)
      throws Exception {
    var planner = ((TableEnvironmentImpl) table).getPlanner();
    var config = table.getConfig().getConfiguration();
    var transformations =
        plan == null
            ? planner.translate(List.of((ModifyOperation) planner.getParser().parse(sql).get(0)))
            : planner.translatePlan(unwrap(plan));
    var graph =
        (StreamGraph) new DefaultExecutor(environment).createPipeline(transformations, config, null);
    String pointer = graph.getSavepointRestoreSettings().getRestorePath();
    var storage = graph.getCheckpointStorage();
    CheckpointMetadata metadata;
    var location = storage.resolveCheckpoint(pointer);
    try (var input = new DataInputStream(location.getMetadataHandle().openInputStream())) {
      metadata = Checkpoints.loadCheckpointMetadata(input, loader, location.getExternalPointer());
    }
    var properties = metadata.getCheckpointProperties();
    if (properties == null || properties.isSavepoint()) {
      throw new AssertionError("State fixture must restore a retained checkpoint");
    }
    AlignedRocksDBCheckpoint.validate(metadata);
    var rocksDB =
        metadata.getOperatorStates().stream()
            .flatMap(operator -> operator.getStates().stream())
            .flatMap(subtask -> subtask.getManagedKeyedState().stream())
            .filter(IncrementalRemoteKeyedStateHandle.class::isInstance)
            .map(IncrementalRemoteKeyedStateHandle.class::cast)
            .collect(Collectors.toList());
    if (!rocksDB.isEmpty()
        && config.get(CheckpointingOptions.INCREMENTAL_CHECKPOINTS)
            != rocksDB.stream().anyMatch(handle -> !handle.getSharedState().isEmpty())) {
      throw new AssertionError("Stock RocksDB checkpoint does not match the configured file sharing");
    }
    var identities =
        InstantiationUtil.<OperatorIdentityProjection>deserializeObject(
            Base64.getDecoder()
                .decode(config.getString(CanonicalCheckpointStorageFactory.IDENTITIES, "")),
            OperatorIdentityProjection.class.getClassLoader());
    // The coverage suite intentionally tests current native graphs before boundary fusion.
    // Reuse the canonical ID map on a temporary copy. The stock checkpoint bytes stay valid.
    var projected =
        identities
            .importMetadata(
                metadata.withProperties(
                    CheckpointProperties.forSavepoint(false, SavepointFormatType.CANONICAL)))
            .withProperties(properties);
    Path checkpointDirectory = Path.of(URI.create(location.getExternalPointer()));
    Path fixtureMetadata = Files.createTempFile(checkpointDirectory, "stock-handoff-test-", ".meta");
    try (var output = Files.newOutputStream(fixtureMetadata)) {
      Checkpoints.storeCheckpointMetadata(projected, output);
    }
    graph.setSavepointRestoreSettings(
        SavepointRestoreSettings.forPath(
            fixtureMetadata.toUri().toString(), false, RestoreMode.NO_CLAIM));
    var contracts = CanonicalStateBackend.readContracts(config, loader);
    if (!contracts.isEmpty()) {
      var resolved = graph.getStateBackend();
      if (resolved == null) {
        var enabled = new Configuration(config);
        enabled.set(AlignedRocksDBCheckpoint.ENABLED, true);
        graph.setStateBackend(new CanonicalStateBackendFactory().createFromConfig(enabled, loader));
      } else {
        graph.setStateBackend(
            new CanonicalStateBackend(CanonicalStateBackend.unwrap(resolved), contracts, true));
      }
    }
    var submitted =
        cluster.submitJob(graph.getJobGraph(loader, null)).get(30, TimeUnit.SECONDS);
    return new MiniClusterJobClient(
        submitted.getJobID(), cluster, loader, MiniClusterJobClient.JobFinalizationBehavior.NOTHING);
  }

  private static InternalPlan unwrap(CompiledPlan plan) throws Exception {
    var method = plan.getClass().getDeclaredMethod("unwrap");
    method.setAccessible(true);
    return (InternalPlan) method.invoke(plan);
  }
}
