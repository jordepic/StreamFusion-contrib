package tech.streamfusion.paimon;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.KeyValue;
import org.apache.paimon.flink.LogicalTypeConversion;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.mergetree.SortedRun;
import org.apache.paimon.mergetree.compact.IntervalPartition;
import org.apache.paimon.mergetree.compact.PartialUpdateMergeFunction;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.RowType;
import tech.streamfusion.arrow.ArrowConversion;

/** Java checks split admission; released paimon-rust plans runs, decodes and merges into Arrow. */
public final class NativePaimonSnapshotReader implements AutoCloseable {
  private final FileStoreTable table;
  private final DataSplit split;
  private final List<List<SortedRun>> sections;
  private final Schema input;
  private final Map<Long, Schema> historicalInputs;
  private final org.apache.flink.table.types.logical.RowType outputType;
  private PaimonRustReader reader;
  private final String[] names;
  private final int batchRows;
  private final NativePaimonSource.ReadMode readMode;
  private long peakBytes;
  private PaimonFileSelection.Selection selectedRows;

  /** Returns null before emission when the split retains Java snapshot semantics. */
  static NativePaimonSnapshotReader create(
      FileStoreTable table,
      DataSplit split,
      org.apache.flink.table.types.logical.RowType outputType,
      int batchRows)
      throws IOException {
    return create(table, split, outputType, batchRows, NativePaimonSource.ReadMode.DATA);
  }

  static NativePaimonSnapshotReader create(
      FileStoreTable table,
      DataSplit split,
      org.apache.flink.table.types.logical.RowType outputType,
      int batchRows,
      NativePaimonSource.ReadMode readMode)
      throws IOException {
    return create(table, split, outputType, batchRows, readMode, null);
  }

  static NativePaimonSnapshotReader create(
      FileStoreTable table,
      DataSplit split,
      org.apache.flink.table.types.logical.RowType outputType,
      int batchRows,
      NativePaimonSource.ReadMode readMode,
      PaimonFileSelection selection)
      throws IOException {
    return create(table, split, outputType, batchRows, readMode, selection, false);
  }

  static NativePaimonSnapshotReader create(
      FileStoreTable table,
      DataSplit split,
      org.apache.flink.table.types.logical.RowType outputType,
      int batchRows,
      NativePaimonSource.ReadMode readMode,
      PaimonFileSelection selection,
      boolean selectChainWinners)
      throws IOException {
    CoreOptions options = table.coreOptions();
    boolean partial = options.mergeEngine() == CoreOptions.MergeEngine.PARTIAL_UPDATE;
    boolean aggregate = options.mergeEngine() == CoreOptions.MergeEngine.AGGREGATE;
    boolean snapshotOrdering = PaimonVersion.snapshotSequenceOrdering(options);
    boolean selectWinners = selectChainWinners || snapshotOrdering;
    if (snapshotOrdering
        && (options.mergeEngine() != CoreOptions.MergeEngine.DEDUPLICATE
            || split.dataFiles().stream().anyMatch(f -> f.fileSource().isEmpty()))) {
      return null;
    }
    boolean removeOnDelete =
        options.toConfiguration().get(CoreOptions.PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE);
    if (aggregate
        && (NativePaimonCompactRewriter.unsupportedMergeReason(table) != null
            || !options.sequenceField().isEmpty()
            || options.ignoreDelete())) {
      return null;
    }
    List<String> groupSequences = List.of();
    if (partial) {
      groupSequences = PaimonReadPreflight.partialUpdateSequenceFields(table);
      if (groupSequences == null
          || options.toConfiguration().toMap().keySet().stream()
              .anyMatch(
                  k ->
                      k.contains("aggregate-function")
                          || k.endsWith(".sequence-group.sort-order")
                          || k.equals("partial-update.remove-record-on-sequence-group")))
        return null;
      if (split.dataFiles().stream().anyMatch(file -> file.fileFormat().equals("orc"))
          && groupSequences.stream()
              .anyMatch(
                  name ->
                      PaimonKeyValueLayout.timestampPrecision(
                              table.rowType().getTypeAt(table.rowType().getFieldIndex(name)))
                          > 0))
        return null; // Java ORC can alias fractional timestamps near the epoch.
      // Keep configuration validation with the released Java implementation.
      PartialUpdateMergeFunction.factory(
          options.toConfiguration(), table.rowType(), table.primaryKeys());
    }
    var layouts = PaimonVersion.historicalKeyedSchemas(split);
    if (!PaimonVersion.hasKeyValueStore(table)
        || PaimonVersion.hasBeforeFiles(split)
        || split.isStreaming()
        || (readMode == NativePaimonSource.ReadMode.DATA && split.rawConvertible())
        || (table.bucketMode() != BucketMode.HASH_FIXED
            && table.bucketMode() != BucketMode.HASH_DYNAMIC)
        || (options.mergeEngine() != CoreOptions.MergeEngine.DEDUPLICATE
            && options.mergeEngine() != CoreOptions.MergeEngine.FIRST_ROW
            && !partial
            && !aggregate)
        || options.sortEngine() != CoreOptions.SortEngine.LOSER_TREE
        || split.dataFiles().stream()
            .anyMatch(
                f ->
                    (f.schemaId() != table.schema().id() && !layouts.containsKey(f.schemaId()))
                        || !PaimonRustReader.supports(table, split, f)
                        || f.minSequenceNumber() < 0
                        || f.maxSequenceNumber() < f.minSequenceNumber()
                        || (!snapshotOrdering
                            && f.rowCount() - 1 > f.maxSequenceNumber() - f.minSequenceNumber())
                        || (aggregate && f.deleteRowCount().orElse(1L) != 0)
                        || (partial
                            && (options.ignoreDelete()
                                || (removeOnDelete
                                    && PaimonVersion.partialUpdateDeleteRemovalNeedsJava()))
                            && f.deleteRowCount().orElse(1L) != 0)
                        || ((options.mergeEngine() == CoreOptions.MergeEngine.FIRST_ROW
                                || (partial && !removeOnDelete))
                            && !options.ignoreDelete()
                            && f.deleteRowCount().orElse(1L) != 0))) {
      return null;
    }
    var keys = table.schema().trimmedPrimaryKeysFields();
    if (keys.isEmpty()
        || keys.stream().anyMatch(f -> !comparable(f.type()))
        || PaimonArrowFields.unsupportedTypeReason(new RowType(keys)) != null) {
      return null;
    }
    for (String name : options.sequenceField()) {
      var type = table.rowType().getTypeAt(table.rowType().getFieldNames().indexOf(name));
      if (!comparable(type)
          || PaimonArrowFields.unsupportedTypeReason(
                  new RowType(List.of(new org.apache.paimon.types.DataField(0, name, type))))
              != null) return null;
    }
    for (DataFileMeta file : split.dataFiles()) {
      if (orcTimestampOrderingRisk(file, new RowType(keys))) return null;
    }
    List<List<SortedRun>> sections =
        new IntervalPartition(split.dataFiles(), PaimonVersion.keyComparator(table)).partition();
    for (List<SortedRun> section : sections) {
      if (section.size() > Math.min(256, options.sortSpillThreshold())
          || (!selectWinners && PaimonReadPreflight.overlappingSequences(section))) {
        return null;
      }
    }
    NativePaimonSnapshotReader reader =
        new NativePaimonSnapshotReader(
            table, split, sections, outputType, batchRows, readMode, groupSequences);
    if (!reader.withinRowGroupBudget()) {
      return null;
    }
    if (selectWinners && selection == null) {
      selection = PaimonFileSelection.unfiltered(table, RowType.of());
      if (selection == null) return null;
    }
    if (selection != null) {
      reader.selectedRows = selection.mergedRanges(split, sections, selectWinners);
      if (reader.selectedRows == null) return null;
    }
    if (selectWinners) {
      reader.selectedRows =
          PaimonSnapshotSelection.select(
              table,
              split,
              sections,
              reader.selectedRows,
              batchRows,
              selectChainWinners,
              readMode != NativePaimonSource.ReadMode.DATA,
              snapshotOrdering
                  && outputType.getFieldIndex(SpecialFields.SEQUENCE_NUMBER.name()) >= 0,
              options.sortSpillBufferSize());
      if (reader.selectedRows == null) return null;
    }
    return reader;
  }

  private static boolean comparable(org.apache.paimon.types.DataType type) {
    return PaimonKeyValueLayout.comparableNatively(type)
        || type.getTypeRoot() == org.apache.paimon.types.DataTypeRoot.FLOAT
        || type.getTypeRoot() == org.apache.paimon.types.DataTypeRoot.DOUBLE;
  }

  static boolean orcTimestampOrderingRisk(DataFileMeta file, RowType keys) {
    if (!file.fileFormat().equals("orc")) return false;
    for (int i = 0; i < keys.getFieldCount(); i++) {
      var type = keys.getTypeAt(i);
      int precision =
          type instanceof org.apache.paimon.types.TimestampType
              ? ((org.apache.paimon.types.TimestampType) type).getPrecision()
              : type instanceof org.apache.paimon.types.LocalZonedTimestampType
                  ? ((org.apache.paimon.types.LocalZonedTimestampType) type).getPrecision()
                  : 0;
      // Java ORC aliases fractional timestamps in the last negative second to the first
      // positive second. Decoded keys can therefore violate a sorted run's ordering.
      if (precision > 0
          && (i != 0
              || (file.minKey().getTimestamp(i, precision).getMillisecond() < 0
                  && file.maxKey().getTimestamp(i, precision).getMillisecond() >= -1000)))
        return true;
    }
    return false;
  }

  private NativePaimonSnapshotReader(
      FileStoreTable table,
      DataSplit split,
      List<List<SortedRun>> sections,
      org.apache.flink.table.types.logical.RowType outputType,
      int batchRows,
      NativePaimonSource.ReadMode readMode,
      List<String> groupSequences) {
    this.outputType = outputType;
    this.table = table;
    this.split = split;
    this.sections = sections;
    this.batchRows = batchRows;
    this.readMode = readMode;
    RowType values =
        (RowType) LogicalTypeConversion.toDataType(readMode.fileProjection(outputType));
    var valueFields = new ArrayList<>(values.getFields());
    if (readMode != NativePaimonSource.ReadMode.DATA)
      valueFields.removeIf(field -> !table.rowType().getFieldNames().contains(field.name()));
    for (var key : table.schema().trimmedPrimaryKeysFields()) {
      if (valueFields.stream().noneMatch(field -> field.name().equals(key.name())))
        valueFields.add(key);
    }
    var sequences = new ArrayList<>(table.coreOptions().sequenceField());
    sequences.addAll(groupSequences);
    for (String name : sequences) {
      if (valueFields.stream().noneMatch(field -> field.name().equals(name))) {
        valueFields.add(
            table.rowType().getFields().get(table.rowType().getFieldNames().indexOf(name)));
      }
    }
    // The Rust merge projects keys from the value layout, which also exists in thin files.
    RowType readType = new RowType(valueFields);
    input = physicalInput(readType);
    names = input.getFields().stream().map(field -> field.getName()).toArray(String[]::new);
    historicalInputs = new HashMap<>();
    PaimonVersion.historicalKeyedSchemas(split)
        .forEach(
            (id, physical) ->
                historicalInputs.put(
                    id,
                    physicalInput(
                        PaimonReadPreflight.physicalProjection(
                            table.schema(), physical, readType))));
  }

  private static Schema physicalInput(RowType values) {
    RowType internal = KeyValue.schema(RowType.of(), values);
    return tech.streamfusion.arrow.ArrowFileBatch.schema(
        ArrowConversion.toArrowSchema(LogicalTypeConversion.toLogicalType(internal)));
  }

  private boolean withinRowGroupBudget() throws IOException {
    return PaimonReadPreflight.withinBudget(
        table, sections, input, names, split.bucketPath(), batchRows, historicalInputs);
  }

  public VectorSchemaRoot next() throws IOException {
    if (reader == null)
      reader =
          new PaimonRustReader(table, split, outputType, batchRows, false, readMode, selectedRows);
    VectorSchemaRoot result = reader.next();
    peakBytes = Math.max(peakBytes, reader.reservedBytes());
    return result;
  }

  public long peakRetainedBytes() {
    return peakBytes;
  }

  @Override
  public void close() throws IOException {
    if (reader != null) {
      try {
        reader.close();
      } finally {
        reader = null;
      }
    }
  }
}
