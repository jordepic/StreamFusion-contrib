package tech.streamfusion.planner.stream;

import java.util.List;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory$;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalSink;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalTableSourceScan;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalSink;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalTableSourceScan;
import org.apache.flink.table.planner.plan.schema.TableSourceTable;
import org.apache.paimon.flink.sink.FlinkTableSink;
import org.apache.paimon.flink.source.DataTableSource;
import org.apache.paimon.table.FileStoreTable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tech.streamfusion.planner.NativeConfig;
import tech.streamfusion.planner.NativePlannerExtension;
import tech.streamfusion.planner.common.PaimonBatchSource;
import tech.streamfusion.planner.common.PaimonSourceAdmission;
import tech.streamfusion.planner.common.StreamRule;

/** Bounded and streaming Paimon rewrites contributed by the optional Paimon module. */
public class PaimonPlannerExtension implements NativePlannerExtension {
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
      org.apache.flink.streaming.api.operators.StreamOperatorFactory<?> released) {
    if (!NativeConfig.operatorEnabled("paimonSink")) return null;
    var writer =
        tech.streamfusion.paimon.PaimonCheckpointWriter.adapt(
            released, table -> PaimonSinkMatcher.checkpointTableFallbackReason(table) == null);
    return writer == released
        ? null
        : new CheckpointWriter(
            writer, writer.getStreamOperatorClass(getClass().getClassLoader()).getSimpleName());
  }

  @Override
  public NativePaimonSourceExecNode lowerCheckpointSource(
      StreamPhysicalTableSourceScan scan,
      ReadableConfig config,
      org.apache.flink.api.connector.source.Source<?, ?, ?> released) {
    if (!NativeConfig.operatorEnabled("paimonSource")
        || !PaimonSourceMatcher.appliesTo(scan)
        || PaimonSourceMatcher.fallback(scan) != null) return null;
    var resolved = scan.getTable().unwrap(TableSourceTable.class);
    var table = (FileStoreTable) ((DataTableSource) resolved.tableSource()).getTable();
    var output = FlinkTypeFactory$.MODULE$.toLogicalRowType(scan.getRowType());
    var watermark = ScanWatermarkSpec.of(scan);
    var source =
        tech.streamfusion.paimon.NativePaimonSource.fromCheckpoint(
            table,
            released,
            output.getFieldNames(),
            4096,
            watermark == null ? -1 : watermark.rowtimeIndex,
            watermark == null ? null : watermark.expression);
    return source == null
        ? null
        : new NativePaimonSourceExecNode(
                config, output, "NativePaimonSource", table, watermark, null)
            .withCheckpointSource(source);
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
