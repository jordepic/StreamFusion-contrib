package tech.streamfusion.planner.stream;

import java.util.Collections;
import java.util.Map;
import java.util.Set;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.streaming.api.transformations.TimestampsAndWatermarksTransformation;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeConfig;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeContext;
import org.apache.flink.table.planner.plan.nodes.exec.stream.StreamExecNode;
import org.apache.flink.table.types.logical.RowType;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.flink.FlinkConnectorOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.Split;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.ArrowBatchTypeInformation;
import tech.streamfusion.operator.ArrowToRowDataOperator;
import tech.streamfusion.operator.NativeSourceWatermarks;
import tech.streamfusion.operator.RowDataToArrowOperator;
import tech.streamfusion.paimon.NativePaimonSource;
import tech.streamfusion.paimon.NativePaimonSplitReadOperator;
import tech.streamfusion.planner.NativePlannerExtension.CheckpointSourceGraph;
import tech.streamfusion.planner.common.NativePlanDetails;

final class NativePaimonSourceExecNode extends ExecNodeBase<ArrowBatch>
    implements StreamExecNode<ArrowBatch>, CheckpointSourceGraph {
  private final FileStoreTable table;
  private final RowType output;
  private final ScanWatermarkSpec watermark;
  private final Predicate partitionPredicate;
  private org.apache.flink.api.connector.source.Source<ArrowBatch, ?, ?> checkpointSource;
  private OneInputTransformation<Split, ArrowBatch> checkpointSplitReader;
  private Transformation<ArrowBatch> checkpointOutput;
  private Map<Integer, Integer> checkpointBindings = Map.of();
  private Set<Integer> checkpointAdapters = Set.of();

  NativePaimonSourceExecNode(
      ReadableConfig config,
      RowType output,
      String description,
      FileStoreTable table,
      ScanWatermarkSpec watermark,
      Predicate partitionPredicate) {
    super(
        ExecNodeContext.newNodeId(),
        new ExecNodeContext("stream-exec-native-paimon-source_1"),
        config,
        Collections.emptyList(),
        output,
        description);
    this.table = table;
    this.output = output;
    this.watermark = watermark;
    this.partitionPredicate = partitionPredicate;
  }

  NativePaimonSourceExecNode withCheckpointSource(
      org.apache.flink.api.connector.source.Source<ArrowBatch, ?, ?> source) {
    checkpointSource = source;
    return this;
  }

  @SuppressWarnings("unchecked")
  NativePaimonSourceExecNode withCheckpointSplitReader(
      OneInputTransformation<?, ?> released, NativePaimonSplitReadOperator reader) {
    checkpointSplitReader =
        new OneInputTransformation<>(
            (Transformation<Split>) released.getInputs().get(0),
            released.getName(),
            reader,
            ArrowBatchTypeInformation.INSTANCE,
            released.getParallelism());
    return this;
  }

  NativePaimonSourceExecNode withCheckpointWatermarks(
      TimestampsAndWatermarksTransformation<RowData> released) {
    var rows =
        new OneInputTransformation<>(
            checkpointSplitReader,
            "ArrowToRowData",
            new ArrowToRowDataOperator(output),
            released.getInputType(),
            checkpointSplitReader.getParallelism());
    var watermarks =
        new TimestampsAndWatermarksTransformation<>(
            released.getName(),
            released.getParallelism(),
            rows,
            released.getWatermarkStrategy(),
            released.isParallelismConfigured());
    checkpointOutput =
        new OneInputTransformation<>(
            watermarks,
            "RowDataToArrow",
            new RowDataToArrowOperator(output, 4096, true, null),
            ArrowBatchTypeInformation.INSTANCE,
            released.getParallelism());
    checkpointBindings =
        Map.of(
            checkpointSplitReader.getId(), released.getInputs().get(0).getId(),
            watermarks.getId(), released.getId());
    checkpointAdapters = Set.of(rows.getId(), checkpointOutput.getId());
    return this;
  }

  @Override
  public void bindCheckpointSource(Map<Integer, Integer> bindings, Set<Integer> adapters) {
    bindings.putAll(checkpointBindings);
    adapters.addAll(checkpointAdapters);
  }

  @Override
  protected Transformation<ArrowBatch> translateToPlanInternal(
      PlannerBase planner, ExecNodeConfig config) {
    if (checkpointOutput != null) return checkpointOutput;
    if (checkpointSplitReader != null) return checkpointSplitReader;
    var env = planner.getExecEnv();
    int[] projection =
        output.getFieldNames().stream()
            .mapToInt(table.rowType().getFieldNames()::indexOf)
            .toArray();
    var source =
        checkpointSource != null
            ? checkpointSource
            : new NativePaimonSource(
                table,
                projection,
                4096,
                watermark == null ? -1 : watermark.rowtimeIndex,
                watermark == null ? null : watermark.expression,
                partitionPredicate);
    WatermarkStrategy<ArrowBatch> strategy =
        watermark == null
            ? WatermarkStrategy.noWatermarks()
            : NativeSourceWatermarks.strategy(watermark.idleTimeoutMillis);
    var stream =
        env.fromSource(
            source,
            strategy,
            NativePlanDetails.name("NativeSource", getDescription()),
            ArrowBatchTypeInformation.INSTANCE);
    stream.getTransformation().setDescription(getDescription());
    Options options = Options.fromMap(table.options());
    String uidSuffix = options.get(FlinkConnectorOptions.SOURCE_OPERATOR_UID_SUFFIX);
    if (!org.apache.flink.util.StringUtils.isNullOrWhitespaceOnly(uidSuffix)) {
      stream.uid(FlinkConnectorOptions.generateCustomUid("Source", table.name(), uidSuffix));
    }
    Integer parallelism = options.get(FlinkConnectorOptions.SCAN_PARALLELISM);
    boolean infer =
        Boolean.parseBoolean(
            env.getConfiguration()
                .getOptional(
                    org.apache.flink.configuration.ConfigOptions.key(
                            "paimon.scan.infer-parallelism")
                        .stringType()
                        .noDefaultValue())
                .orElse(String.valueOf(options.get(FlinkConnectorOptions.INFER_SCAN_PARALLELISM))));
    if (parallelism == null
        && env.getParallelism() == -1
        && infer
        && options.get(CoreOptions.BUCKET) != -1) {
      parallelism = Math.max(1, options.get(CoreOptions.BUCKET));
    }
    if (parallelism != null) {
      stream.setParallelism(parallelism);
    }
    return stream.getTransformation();
  }
}
