package tech.streamfusion.planner.common;

import java.util.Set;
import org.apache.flink.table.planner.plan.abilities.source.FilterPushDownSpec;
import org.apache.flink.table.planner.plan.abilities.source.LimitPushDownSpec;
import org.apache.flink.table.planner.plan.schema.TableSourceTable;
import org.apache.flink.table.types.logical.RowType;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.flink.FlinkConnectorOptions;
import org.apache.paimon.flink.LogicalTypeConversion;
import org.apache.paimon.flink.source.DataTableSource;
import org.apache.paimon.flink.source.FlinkTableSource;
import org.apache.paimon.flink.source.SystemTableSource;
import org.apache.paimon.table.FileStoreTable;
import tech.streamfusion.operator.RowDataArrowConverter;
import tech.streamfusion.paimon.NativePaimonSource;
import tech.streamfusion.paimon.NativePaimonSource.ReadMode;
import tech.streamfusion.paimon.PaimonCodecs;

/** Shared table, projection and reader-option admission for bounded and continuous Paimon scans. */
public final class PaimonSourceAdmission {
  private PaimonSourceAdmission() {}

  public static String fallback(TableSourceTable resolved, RowType type, boolean streaming) {
    return fallback(resolved, type, streaming, false);
  }

  public static String fallback(
      TableSourceTable resolved, RowType type, boolean streaming, boolean capturedEnumerator) {
    if (resolved == null || !(resolved.tableSource() instanceof FlinkTableSource))
      return "not a Paimon data-table source";
    var source = (FlinkTableSource) resolved.tableSource();
    var sourceTable = source.getTable();
    boolean systemTable =
        capturedEnumerator
            && source instanceof SystemTableSource
            && ReadMode.of(sourceTable) != ReadMode.DATA;
    if (!systemTable && !(source instanceof DataTableSource))
      return "not a Paimon data-table source";
    boolean unbounded = systemTable ? streaming : ((DataTableSource) source).isUnbounded();
    if (resolved.isStreamingMode() != streaming || (!capturedEnumerator && unbounded != streaming))
      return "source execution mode does not match the planner";
    var table =
        systemTable
            ? NativePaimonSource.checkpointFileTable(sourceTable)
            : sourceTable instanceof FileStoreTable ? (FileStoreTable) sourceTable : null;
    if (table == null) return "not a Paimon file-store or captured audit-log or binlog table";
    if (systemTable && !"none".equals(table.options().getOrDefault("log.system", "none")))
      return "Paimon audit and binlog reads over a separate log system require the released reader";
    CoreOptions options = table.coreOptions();
    if (systemTable
        && Boolean.parseBoolean(table.options().get("sequence.snapshot-ordering"))
        && options.mergeEngine() != CoreOptions.MergeEngine.DEDUPLICATE)
      return "Paimon system tables with snapshot sequence ordering require a deduplicate table";
    String typeReason =
        capturedEnumerator
            ? NativePaimonSource.checkpointUnsupportedTypeReason(table)
            : NativePaimonSource.unsupportedTypeReason(table);
    if (typeReason != null) {
      return typeReason;
    }
    if (!PaimonCodecs.available(options.fileFormatString())) {
      return "file.format requires an installed native Parquet or ORC module";
    }
    if (unbounded
        && !(capturedEnumerator
            && (options.isChainTable()
                || options.mergeEngine() == CoreOptions.MergeEngine.DEDUPLICATE))
        && !table.primaryKeys().isEmpty()
        && options.changelogProducer() == CoreOptions.ChangelogProducer.NONE) {
      return "primary-key tailing requires a changelog producer";
    }
    if (unbounded
        && !table.primaryKeys().isEmpty()
        && options.changelogFileFormat() != null
        && !PaimonCodecs.available(options.changelogFileFormat())) {
      return "changelog-file.format requires an installed native Parquet or ORC module";
    }
    if (!capturedEnumerator && options.queryAuthEnabled()) {
      return "query authorization retains the stock source";
    }
    if (streaming && table.options().containsKey("consumer-id")) {
      if (!capturedEnumerator && !"at-least-once".equals(table.options().get("consumer.mode"))) {
        return "exactly-once consumer retention requires the stock source";
      }
      if (!table.options().containsKey("consumer.expiration-time")) {
        return "consumer retention requires consumer.expiration-time";
      }
      for (String key : table.options().keySet()) {
        if (key.startsWith("consumer.")
            && !Set.of("consumer.mode", "consumer.expiration-time").contains(key)) {
          return "consumer option " + key + " is not supported";
        }
      }
    }
    if (!capturedEnumerator && options.isChainTable()) {
      return "chain-table.enabled requires the stock source";
    }
    if (options.postponeMergeOnRead()
        && table.bucketMode() == org.apache.paimon.table.BucketMode.POSTPONE_MODE
        && options.startupMode() != CoreOptions.StartupMode.COMPACTED_FULL) {
      return capturedEnumerator
          ? "Paimon postpone merge-on-read does not checkpoint its bounded merge buffer"
          : "postpone.merge-on-read requires the stock source";
    }
    if (!capturedEnumerator && options.dataFileThinMode()) {
      return "data-file.thin-mode requires the stock source";
    }
    if (!systemTable
        && Boolean.parseBoolean(table.options().get("key-value-sequence-number.enabled"))) {
      return "key-value-sequence-number.enabled requires the stock source";
    }
    if (!capturedEnumerator
        && Boolean.parseBoolean(
            table.options().getOrDefault("source.checkpoint-align.enabled", "false"))) {
      return "source.checkpoint-align.enabled requires the stock source";
    }
    if (!capturedEnumerator && (options.dataEvolutionEnabled() || options.rowTrackingEnabled())) {
      return "data evolution and row tracking are not supported";
    }
    for (String key : table.options().keySet()) {
      if (Set.of(
              "scan.dedicated-split-generation",
              "scan.mode",
              "scan.snapshot-id",
              "scan.timestamp-millis",
              "scan.timestamp",
              "scan.tag-name",
              "scan.watermark",
              "scan.bounded.watermark",
              "scan.parallelism",
              "scan.infer-parallelism",
              "scan.infer-parallelism.max",
              "scan.remove-normalize",
              "scan.watermark.idle-timeout",
              "scan.watermark.emit.strategy")
          .contains(key)) {
        continue;
      }
      if (capturedEnumerator && key.equals("scan.bounded")) continue;
      if (capturedEnumerator
          && (key.equals(CoreOptions.STREAMING_READ_APPEND_OVERWRITE.key())
              || key.equals(CoreOptions.STREAMING_READ_OVERWRITE.key()))) continue;
      if (capturedEnumerator
          && (key.equals(CoreOptions.SCAN_FILE_CREATION_TIME_MILLIS.key())
              || key.equals(CoreOptions.SCAN_MANIFEST_PARALLELISM.key()))) continue;
      if (capturedEnumerator
          && !unbounded
          && (key.equals(FlinkConnectorOptions.SCAN_SPLIT_ENUMERATOR_BATCH_SIZE.key())
              || key.equals(FlinkConnectorOptions.SCAN_SPLIT_ENUMERATOR_ASSIGN_MODE.key()))) {
        continue;
      }
      if (capturedEnumerator
          && options.isChainTable()
          && (key.equals("scan.fallback-snapshot-branch")
              || key.equals("scan.fallback-delta-branch")
              || key.equals(CoreOptions.SCAN_FALLBACK_BRANCH_READ_FAIL_FAST.key()))) continue;
      if (key.equals("orc.timestamp-ltz.legacy.type")
          && java.util.Set.of("true", "false").contains(table.options().get(key))) continue;
      if (key.startsWith("scan.")
          || key.startsWith("streaming-read-")
          || key.startsWith("log.")
          || key.startsWith("parquet.")
          || key.startsWith("orc.")) {
        return "source option " + key + " is not supported";
      }
    }
    if (!capturedEnumerator
        && Boolean.parseBoolean(
            table.options().getOrDefault("scan.dedicated-split-generation", "false"))) {
      return "dedicated split generation is not supported";
    }
    for (var ability : resolved.abilitySpecs()) {
      if (capturedEnumerator
          && ability instanceof LimitPushDownSpec
          && "none".equals(table.options().getOrDefault("log.system", "none"))) continue;
      // The captured bounded enumerator retains Paimon's consumed partition predicates.
      if (streaming
          && !capturedEnumerator
          && ability instanceof FilterPushDownSpec
          && !((FilterPushDownSpec) ability).isAllPredicatesRetained()) {
        return "consumed source filters require the stock source";
      }
      String name = ability.getClass().getSimpleName();
      if (!Set.of("ProjectPushDownSpec", "FilterPushDownSpec", "WatermarkPushDownSpec")
          .contains(name)) {
        return "source ability " + name + " is not supported";
      }
    }
    if ("orc".equals(options.fileFormatString())
        || streaming
            && !table.primaryKeys().isEmpty()
            && "orc".equals(options.changelogFileFormat())) {
      String timestampReason =
          tech.streamfusion.orc.OrcWriterSettings.timestampFallback(
              LogicalTypeConversion.toLogicalType(table.rowType()));
      if (timestampReason != null) return timestampReason;
    }
    if (type.getFieldCount() == 0) {
      return "zero-column projection is not supported";
    }
    if (!RowDataArrowConverter.supports(type)) {
      return "unsupported Arrow source type";
    }
    if (capturedEnumerator) return null;
    for (int i = 0; i < type.getFieldCount(); i++) {
      int column = table.rowType().getFieldNames().indexOf(type.getFieldNames().get(i));
      if (column < 0
          || !type.getTypeAt(i)
              .copy(true)
              .equals(
                  LogicalTypeConversion.toLogicalType(table.rowType().getTypeAt(column))
                      .copy(true))) {
        return "nested projection or metadata columns are not supported";
      }
    }
    return null;
  }
}
