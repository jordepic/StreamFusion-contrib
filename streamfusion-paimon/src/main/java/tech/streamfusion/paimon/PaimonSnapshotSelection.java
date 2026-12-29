package tech.streamfusion.paimon;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.KeyValue;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.flink.FlinkRowWrapper;
import org.apache.paimon.flink.LogicalTypeConversion;
import org.apache.paimon.fs.Path;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.mergetree.SortedRun;
import org.apache.paimon.mergetree.compact.DeduplicateMergeFunction;
import org.apache.paimon.mergetree.compact.ReducerMergeFunctionWrapper;
import org.apache.paimon.mergetree.compact.SortMergeReader;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.LongArrayList;
import org.apache.paimon.utils.UserDefinedSeqComparator;
import tech.streamfusion.arrow.ArrowConversion;
import tech.streamfusion.arrow.ArrowFileBatch;
import tech.streamfusion.arrow.ArrowReader;

/** Selects snapshot merge winners using native reads of the keys and sequence columns. */
final class PaimonSnapshotSelection {
  private PaimonSnapshotSelection() {}

  static PaimonFileSelection.Selection select(
      FileStoreTable table,
      DataSplit split,
      List<List<SortedRun>> sections,
      PaimonFileSelection.Selection stock,
      int batchRows,
      boolean chainTombstones,
      boolean keepDeletes,
      boolean projectSequence,
      long selectionBudget)
      throws IOException {
    return select(
        table,
        split,
        sections,
        stock,
        batchRows,
        chainTombstones,
        keepDeletes,
        projectSequence,
        selectionBudget,
        null,
        null);
  }

  static boolean traceChainFileOpens(
      FileStoreTable table,
      DataSplit split,
      List<SortedRun> section,
      PaimonFileSelection.Selection stock,
      int batchRows,
      Consumer<DataFileMeta> fileOpened,
      BooleanSupplier resolved)
      throws IOException {
    select(
        table,
        split,
        List.of(section),
        stock,
        batchRows,
        true,
        false,
        false,
        0,
        fileOpened,
        resolved);
    return resolved.getAsBoolean();
  }

  private static PaimonFileSelection.Selection select(
      FileStoreTable table,
      DataSplit split,
      List<List<SortedRun>> sections,
      PaimonFileSelection.Selection stock,
      int batchRows,
      boolean chainTombstones,
      boolean keepDeletes,
      boolean projectSequence,
      long selectionBudget,
      Consumer<DataFileMeta> fileOpened,
      BooleanSupplier resolved)
      throws IOException {
    var options = table.coreOptions();
    if (options.mergeEngine() != CoreOptions.MergeEngine.DEDUPLICATE) return null;

    var keys = table.schema().trimmedPrimaryKeysFields();
    var sequenceNames = new ArrayList<>(options.sequenceField());
    // The released chain reader substitutes the same logical partition in each file.
    if (chainTombstones) sequenceNames.removeAll(table.partitionKeys());
    var fields = new ArrayList<>(keys);
    for (String name : sequenceNames) {
      if (fields.stream().noneMatch(field -> field.name().equals(name))) {
        fields.add(table.rowType().getFields().get(table.rowType().getFieldIndex(name)));
      }
    }
    fields.addAll(KeyValue.schema(RowType.of(), RowType.of()).getFields());
    var type = new RowType(fields);
    var flinkType =
        (org.apache.flink.table.types.logical.RowType) LogicalTypeConversion.toLogicalType(type);
    if (fileOpened != null) {
      if (split.dataFiles().stream()
          .anyMatch(
              file -> NativePaimonSnapshotReader.orcTimestampOrderingRisk(file, new RowType(keys))))
        return null;
      if (!PaimonReadPreflight.withinBudget(
          table,
          sections,
          ArrowFileBatch.schema(ArrowConversion.toArrowSchema(flinkType)),
          flinkType.getFieldNames().toArray(String[]::new),
          split.bucketPath(),
          batchRows)) {
        return null;
      }
    }
    // The projected key fields lead the row in the table's original key order.
    var keyOrder = PaimonVersion.keyComparator(table);
    var sequenceOrder =
        UserDefinedSeqComparator.create(
            type, sequenceNames, options.sequenceFieldSortOrderIsAscending());
    var copy = new InternalRowSerializer(type);
    var inputFiles = new ArrayList<InputFile>();
    var byName = new HashMap<String, InputFile>();
    var deletes = split.deletionFiles().orElse(null);
    long offset = 0;
    for (int index = 0; index < split.dataFiles().size(); index++) {
      var file = split.dataFiles().get(index);
      var input = new InputFile(file, deletes == null ? null : deletes.get(index), offset);
      inputFiles.add(input);
      byName.put(file.fileName(), input);
      offset += file.rowCount();
    }

    long rangeCount = 0;
    // The audit projection additionally retains one sequence per selected row.
    long rangeBudget = selectionBudget / (projectSequence ? 80 : 64);
    var sequences = projectSequence ? new LongArrayList(256) : null;
    for (var section : sections) {
      var runs = new ArrayList<RecordReader<KeyValue>>();
      for (var run : section) {
        runs.add(
            new Cursor(
                table,
                flinkType,
                run.files().stream().map(file -> byName.get(file.fileName())).iterator(),
                stock,
                batchRows,
                split.bucketPath(),
                chainTombstones,
                fileOpened));
      }
      // Reuse the released comparator, including differences between versions on ties.
      try (var merge =
          SortMergeReader.createSortMergeReader(
              runs,
              keyOrder,
              sequenceOrder,
              new ReducerMergeFunctionWrapper(
                  DeduplicateMergeFunction.factory(options.toConfiguration()).create()),
              options.sortEngine())) {
        InternalRow previous = null;
        for (var batch = merge.readBatch(); batch != null; batch = merge.readBatch()) {
          try {
            for (var value = batch.next(); value != null; value = batch.next()) {
              if (resolved != null) {
                if (resolved.getAsBoolean()) return null;
                continue;
              }
              if (previous != null && keyOrder.compare(previous, value.key()) >= 0) return null;
              previous = copy.toBinaryRow(value.key());
              var winner = (Cursor) value;
              if (keepDeletes || winner.isAdd()) {
                if (winner.file.keep(winner.position) && ++rangeCount > rangeBudget) return null;
                if (sequences != null) {
                  if (sequences.size() >= rangeBudget - rangeCount) return null;
                  sequences.add(value.sequenceNumber());
                }
              }
            }
          } finally {
            batch.releaseBatch();
          }
        }
      }
    }
    var selected = new PaimonFileSelection.Selection();
    if (stock != null) selected.orcBatchRows = stock.orcBatchRows;
    if (sequences != null) selected.snapshotSequences = sequences.toArray();
    for (var file : inputFiles) selected.ranges.addAll(file.ranges);
    return selected;
  }

  private static final class InputFile {
    final DataFileMeta metadata;
    final DeletionFile deletion;
    final long offset;
    final List<long[]> ranges = new ArrayList<>();

    InputFile(DataFileMeta metadata, DeletionFile deletion, long offset) {
      this.metadata = metadata;
      this.deletion = deletion;
      this.offset = offset;
    }

    boolean keep(long position) {
      long[] previous = ranges.isEmpty() ? null : ranges.get(ranges.size() - 1);
      if (previous != null && previous[1] + 1 == position) {
        previous[1] = position;
        return false;
      }
      ranges.add(new long[] {position, position});
      return true;
    }
  }

  private static final class Cursor extends KeyValue implements RecordReader<KeyValue> {
    private final FileStoreTable table;
    private final org.apache.flink.table.types.logical.RowType type;
    private final java.util.Iterator<InputFile> files;
    private final List<long[]> selection;
    private final int batchRows;
    private final String bucketPath;
    private final boolean chainTombstones;
    private final boolean snapshotOrdering;
    private final Consumer<DataFileMeta> fileOpened;
    private NativePaimonFileReader fileReader;
    private VectorSchemaRoot batch;
    private ArrowReader arrow;
    private DeletionVector deletion;
    private int index;
    private int range;
    private InputFile file;
    private InternalRow row;
    private long position;
    private long appendSnapshotId;
    private boolean started;

    Cursor(
        FileStoreTable table,
        org.apache.flink.table.types.logical.RowType type,
        java.util.Iterator<InputFile> files,
        PaimonFileSelection.Selection stock,
        int batchRows,
        String bucketPath,
        boolean chainTombstones,
        Consumer<DataFileMeta> fileOpened) {
      this.table = table;
      this.type = type;
      this.files = files;
      this.selection = stock == null ? null : stock.ranges;
      this.batchRows = batchRows;
      this.bucketPath = bucketPath;
      this.chainTombstones = chainTombstones;
      this.snapshotOrdering = PaimonVersion.snapshotSequenceOrdering(table.coreOptions());
      this.fileOpened = fileOpened;
    }

    @Override
    public RecordIterator<KeyValue> readBatch() {
      if (started) return null;
      started = true;
      return new RecordIterator<>() {
        @Override
        public KeyValue next() throws IOException {
          return advance() ? Cursor.this : null;
        }

        @Override
        public void releaseBatch() {
          // The cursor closes each Arrow batch when it advances.
        }
      };
    }

    private boolean advance() throws IOException {
      while (true) {
        if (batch != null && index < batch.getRowCount()) {
          position++;
          boolean vectorDeleted = deletion != null && deletion.isDeleted(position - file.offset);
          if (selected() && (!vectorDeleted || chainTombstones)) {
            arrow.read(index++);
            int systemSequence = type.getFieldCount() - 2;
            long sequence = appendSnapshotId >= 0 ? appendSnapshotId : row.getLong(systemSequence);
            var kind =
                vectorDeleted
                    ? RowKind.DELETE
                    : RowKind.fromByteValue(row.getByte(systemSequence + 1));
            replace(row, sequence, kind, row);
            return true;
          }
          index++;
          continue;
        }
        if (Thread.currentThread().isInterrupted())
          throw new InterruptedIOException("Paimon snapshot selection cancelled");
        if (batch != null) {
          batch.close();
          batch = null;
        }
        if (fileReader != null) {
          batch = fileReader.next();
          if (batch != null) {
            arrow = ArrowConversion.createArrowReader(batch, type);
            row = new FlinkRowWrapper(arrow.read(0));
            index = 0;
            continue;
          }
          fileReader.close();
          fileReader = null;
        }
        if (!files.hasNext()) return false;
        file = files.next();
        position = file.offset - 1;
        range = firstRange();
        var data = file.metadata;
        if (fileOpened != null) fileOpened.accept(data);
        // Append commits stamp the snapshot ID in the file metadata.
        appendSnapshotId =
            snapshotOrdering && data.fileSource().orElseThrow() == FileSource.APPEND
                ? data.minSequenceNumber()
                : -1;
        deletion =
            file.deletion == null ? null : DeletionVector.read(table.fileIO(), file.deletion);
        fileReader =
            new NativePaimonFileReader(
                PaimonCodecs.reader(
                    data.fileFormat(),
                    PaimonVersion.legacyOrcTimestamp(table.coreOptions().toConfiguration())),
                table.fileIO(),
                new Path(data.externalPath().orElse(bucketPath + "/" + data.fileName())),
                data.fileSize(),
                ArrowConversion.toArrowSchema(type),
                type.getFieldNames().toArray(String[]::new),
                batchRows);
      }
    }

    private int firstRange() {
      if (selection == null) return 0;
      int lower = 0;
      int upper = selection.size();
      while (lower < upper) {
        int mid = lower + (upper - lower) / 2;
        if (selection.get(mid)[1] < file.offset) lower = mid + 1;
        else upper = mid;
      }
      return lower;
    }

    private boolean selected() {
      if (selection == null) return true;
      while (range < selection.size() && selection.get(range)[1] < position) range++;
      return range < selection.size() && selection.get(range)[0] <= position;
    }

    @Override
    public void close() throws IOException {
      try {
        if (batch != null) batch.close();
      } finally {
        if (fileReader != null) fileReader.close();
      }
    }
  }
}
