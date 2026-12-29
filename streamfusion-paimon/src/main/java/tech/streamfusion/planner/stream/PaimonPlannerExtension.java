package tech.streamfusion.planner.stream;

import java.util.List;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.streaming.api.transformations.SourceTransformation;
import org.apache.flink.streaming.api.transformations.TimestampsAndWatermarksTransformation;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory$;
import org.apache.flink.table.planner.plan.abilities.source.FilterPushDownSpec;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalSink;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalTableSourceScan;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalSink;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalTableSourceScan;
import org.apache.flink.table.planner.plan.schema.TableSourceTable;
import org.apache.flink.table.types.logical.RowType;
import org.apache.paimon.flink.LogicalTypeConversion;
import org.apache.paimon.flink.sink.FlinkTableSink;
import org.apache.paimon.flink.source.DataTableSource;
import org.apache.paimon.flink.source.FlinkTableSource;
import org.apache.paimon.flink.source.SystemTableSource;
import org.apache.paimon.table.FileStoreTable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tech.streamfusion.paimon.NativePaimonSource;
import tech.streamfusion.paimon.NativePaimonSource.ReadMode;
import tech.streamfusion.planner.NativeConfig;
import tech.streamfusion.planner.NativePlannerExtension;
import tech.streamfusion.planner.common.PaimonBatchSource;
import tech.streamfusion.planner.common.PaimonSourceAdmission;
import tech.streamfusion.planner.common.StreamRule;

/** Bounded and streaming Paimon rewrites contributed by the optional Paimon module. */
public class PaimonPlannerExtension implements NativePlannerExtension {
  private static final String RELEASED_PREDICATE_DECODER =
      "Paimon uses the released split decoder for predicate-pruned checkpoint offsets";
  private static final Logger LOG = LoggerFactory.getLogger(PaimonPlannerExtension.class);

  @Override
  public BatchSource planBatchSource(BatchPhysicalTableSourceScan scan, ReadableConfig config) {
    if (!NativeConfig.operatorEnabled("paimonSource")) return null;
    var resolved = scan.getTable().unwrap(TableSourceTable.class);
    if (resolved == null || !(resolved.tableSource() instanceof DataTableSource)) return null;
    var output = FlinkTypeFactory$.MODULE$.toLogicalRowType(scan.getRowType());
    String fallback = PaimonSourceAdmission.fallback(resolved, output, false);
    if (fallback != null) {
      LOG.info("StreamFusion batch Paimon source fallback: {}", fallback);
      return null;
    }
    var source = (DataTableSource) resolved.tableSource();
    return new PaimonBatchSource((FileStoreTable) source.getTable());
  }

  @Override
  public BatchPhysicalSink prepareBatchSink(BatchPhysicalSink sink, ReadableConfig config) {
    return PaimonBatchEncoding.prepare(sink, config);
  }

  @Override
  public BatchSink planBatchSink(BatchPhysicalSink sink, ReadableConfig config) {
    if (!NativeConfig.operatorEnabled("paimonSink")
        || !(sink.tableSink() instanceof FlinkTableSink)) return null;
    var planned = PaimonSinkMatcher.plan(sink);
    if (planned.fallbackReason != null) {
      LOG.info("StreamFusion batch Paimon sink fallback: {}", planned.fallbackReason);
      return null;
    }
    return (planner, input, description) ->
        NativePaimonSinkExecNode.translate(planner, input, planned, description);
  }

  @Override
  public CheckpointWriter prepareCheckpointWriter(
      org.apache.flink.streaming.api.operators.StreamOperatorFactory<?> released,
      java.util.function.Consumer<String> fallback) {
    if (!NativeConfig.operatorEnabled("paimonSink")) {
      if (released.getClass().getName().startsWith("org.apache.paimon.flink.sink."))
        fallback.accept("native Paimon sink execution is disabled");
      return null;
    }
    var writer =
        tech.streamfusion.paimon.PaimonCheckpointWriter.adapt(
            released, PaimonSinkMatcher::checkpointTableFallbackReason, fallback);
    return writer == released
        ? null
        : new CheckpointWriter(
            writer, writer.getStreamOperatorClass(getClass().getClassLoader()).getSimpleName());
  }

  @Override
  @SuppressWarnings("unchecked")
  public NativePaimonSourceExecNode lowerCheckpointSource(
      StreamPhysicalTableSourceScan scan,
      ReadableConfig config,
      Transformation<?> released,
      java.util.function.Consumer<String> fallback) {
    var resolved = scan.getTable().unwrap(TableSourceTable.class);
    if (resolved == null || !(resolved.tableSource() instanceof FlinkTableSource)) return null;
    var connector = (FlinkTableSource) resolved.tableSource();
    var sourceTable = connector.getTable();
    var readMode =
        connector instanceof SystemTableSource ? ReadMode.of(sourceTable) : ReadMode.DATA;
    if (readMode == ReadMode.DATA && !(connector instanceof DataTableSource)) return null;
    var output = FlinkTypeFactory$.MODULE$.toLogicalRowType(scan.getRowType());
    String reason =
        NativeConfig.operatorEnabled("paimonSource")
            ? PaimonSourceAdmission.fallback(resolved, output, true, true)
            : "native Paimon source execution is disabled";
    if (reason != null) {
      fallback.accept(reason);
      return null;
    }
    var table = NativePaimonSource.checkpointFileTable(sourceTable);
    var watermark = ScanWatermarkSpec.of(scan);
    var node =
        new NativePaimonSourceExecNode(
            config, output, "NativePaimonSource", table, watermark, null);
    var splitInput =
        released instanceof TimestampsAndWatermarksTransformation
            ? released.getInputs().get(0)
            : released;
    if (splitInput instanceof OneInputTransformation) {
      var original = (OneInputTransformation<?, ?>) splitInput;
      boolean nativePredicateRead =
          partitionFiltersOnly(
              resolved,
              (RowType) LogicalTypeConversion.toLogicalType(sourceTable.rowType()),
              readMode == ReadMode.DATA ? table.partitionKeys() : List.of());
      var splitReader =
          tech.streamfusion.paimon.NativePaimonSplitReadOperator.fromCheckpoint(
              original, table, output, readMode, nativePredicateRead);
      if (splitReader != null && (splitInput != released || watermark == null)) {
        var decoderReason = splitReader.checkpointDecoderFallback();
        if (decoderReason != null) fallback.accept(decoderReason);
        else if (!nativePredicateRead) fallback.accept(RELEASED_PREDICATE_DECODER);
        node.withCheckpointSplitReader(original, splitReader);
        if (splitInput != released) {
          return node.withCheckpointWatermarks(
              (TimestampsAndWatermarksTransformation<RowData>) released);
        }
        return node;
      }
    }
    if (watermark == ScanWatermarkSpec.UNSUPPORTED) {
      fallback.accept("unsupported source watermark");
      return null;
    }
    if (!(released instanceof SourceTransformation)) {
      fallback.accept("the released Paimon source transformation has no native reader binding");
      return null;
    }
    var source =
        NativePaimonSource.capture(
            table,
            ((SourceTransformation<?, ?, ?>) released).getSource(),
            output,
            4096,
            watermark == null ? -1 : watermark.rowtimeIndex,
            watermark == null ? null : watermark.expression,
            readMode);
    if (source == null) {
      fallback.accept("the released Paimon source factory, projection or limit is unsupported");
      return null;
    }
    if (source instanceof NativePaimonSource) {
      var decoderReason = ((NativePaimonSource) source).checkpointPredicateFallback();
      if (decoderReason != null) fallback.accept(decoderReason);
    }
    return node.withCheckpointSource(source);
  }

  private static boolean partitionFiltersOnly(
      TableSourceTable source, RowType input, List<String> partitions) {
    for (var ability : source.abilitySpecs()) {
      if (ability instanceof FilterPushDownSpec) {
        var names = input.getFieldNames();
        for (var predicate : ((FilterPushDownSpec) ability).getPredicates()) {
          if (RelOptUtil.InputFinder.bits(predicate).asList().stream()
              .anyMatch(index -> index >= names.size() || !partitions.contains(names.get(index)))) {
            return false;
          }
        }
      }
      if (ability.getProducedType().isPresent()) input = ability.getProducedType().get();
    }
    return true;
  }

  @Override
  public void addSubstitutions(List<StreamRule<?>> substitutions) {
    substitutions.add(
        StreamRule.of(
                StreamPhysicalTableSourceScan.class,
                "paimonSource",
                PaimonSourceMatcher::substitute)
            .matching(PaimonSourceMatcher::appliesTo)
            .changelogSafe());
    substitutions.add(
        StreamRule.of(StreamPhysicalSink.class, PaimonSinkMatcher::substitute)
            .matching(PaimonSinkMatcher::appliesTo)
            .changelogSafe());
  }
}
