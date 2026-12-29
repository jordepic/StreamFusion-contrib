package tech.streamfusion.paimon;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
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
import org.apache.paimon.mergetree.SortedRun;
import org.apache.paimon.mergetree.compact.LoserTree;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.UserDefinedSeqComparator;
import tech.streamfusion.arrow.ArrowConversion;
import tech.streamfusion.arrow.ArrowReader;

/**
 * Selects the winners of a chain merge using native reads of just its keys and sequence columns.
 */
final class PaimonChainSelection {
  private PaimonChainSelection() {}

  static PaimonFileSelection.Selection select(
      FileStoreTable table,
      DataSplit split,
      List<List<SortedRun>> sections,
      PaimonFileSelection.Selection stock,
      int batchRows)
      throws IOException {
    var options = table.coreOptions();
    if (options.mergeEngine() != CoreOptions.MergeEngine.DEDUPLICATE) return null;

    var keys = table.schema().trimmedPrimaryKeysFields();
    var sequenceNames = new ArrayList<>(options.sequenceField());
    // The released chain reader substitutes the same logical partition in each file.
    sequenceNames.removeAll(table.partitionKeys());
    var fields = new ArrayList<>(keys);
    for (String name : sequenceNames) {
      if (fields.stream().noneMatch(field -> field.name().equals(name))) {
        fields.add(table.rowType().getFields().get(table.rowType().getFieldIndex(name)));
      }
    }
    if (fields.stream().anyMatch(field -> !PaimonKeyValueLayout.comparableNatively(field.type())))
      return null;
    fields.addAll(KeyValue.schema(RowType.of(), RowType.of()).getFields());
    var type = new RowType(fields);
    var flinkType =
        (org.apache.flink.table.types.logical.RowType) LogicalTypeConversion.toLogicalType(type);
    // The projected key fields lead the row in the table's original key order.
    var keyOrder = PaimonVersion.keyComparator(table);
    var sequenceOrder =
        UserDefinedSeqComparator.create(
            type, sequenceNames, options.sequenceFieldSortOrderIsAscending());
    int systemSequence = fields.size() - 2;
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
    long rangeBudget = options.sortSpillBufferSize() / 64;
    for (var section : sections) {
      var runs = new ArrayList<RecordReader<Cursor>>();
      for (var run : section) {
        runs.add(
            new Cursor(
                table,
                flinkType,
                run.files().stream().map(file -> byName.get(file.fileName())).iterator(),
                stock,
                batchRows));
      }
      // Use the released chain merge's comparator order and run order, including exact ties.
      try (var tree =
          new LoserTree<>(
              runs,
              (left, right) -> keyOrder.compare(right.row, left.row),
              (left, right) -> {
                int order = sequenceOrder == null ? 0 : sequenceOrder.compare(right.row, left.row);
                return order == 0
                    ? Long.compare(
                        right.row.getLong(systemSequence), left.row.getLong(systemSequence))
                    : order;
              })) {
        tree.initializeIfNeeded();
        InternalRow previous = null;
        while (true) {
          tree.adjustForNextLoop();
          var winner = tree.popWinner();
          if (winner == null) break;
          if (previous != null && keyOrder.compare(previous, winner.row) >= 0) return null;
          previous = copy.toBinaryRow(winner.row);
          for (var candidate = tree.popWinner(); candidate != null; candidate = tree.popWinner()) {
            if (!options.ignoreDelete() || !candidate.deleted()) winner = candidate;
          }
          if (!winner.deleted() && winner.file.keep(winner.position) && ++rangeCount > rangeBudget)
            return null;
        }
      }
    }
    var selected = new PaimonFileSelection.Selection();
    if (stock != null) selected.orcBatchRows = stock.orcBatchRows;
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

  private static final class Cursor implements RecordReader<Cursor> {
    private final FileStoreTable table;
    private final org.apache.flink.table.types.logical.RowType type;
    private final java.util.Iterator<InputFile> files;
    private final List<long[]> selection;
    private final int batchRows;
    private NativePaimonFileReader fileReader;
    private VectorSchemaRoot batch;
    private ArrowReader arrow;
    private DeletionVector deletion;
    private int index;
    private int range;
    private InputFile file;
    private InternalRow row;
    private long position;
    private boolean started;

    Cursor(
        FileStoreTable table,
        org.apache.flink.table.types.logical.RowType type,
        java.util.Iterator<InputFile> files,
        PaimonFileSelection.Selection stock,
        int batchRows) {
      this.table = table;
      this.type = type;
      this.files = files;
      this.selection = stock == null ? null : stock.ranges;
      this.batchRows = batchRows;
    }

    @Override
    public RecordIterator<Cursor> readBatch() {
      if (started) return null;
      started = true;
      return new RecordIterator<>() {
        @Override
        public Cursor next() throws IOException {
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
          if (selected()) {
            arrow.read(index++);
            return true;
          }
          index++;
          continue;
        }
        if (Thread.currentThread().isInterrupted())
          throw new InterruptedIOException("Paimon chain selection cancelled");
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
        deletion =
            file.deletion == null ? null : DeletionVector.read(table.fileIO(), file.deletion);
        fileReader =
            new NativePaimonFileReader(
                PaimonCodecs.reader(
                    data.fileFormat(),
                    PaimonVersion.legacyOrcTimestamp(table.coreOptions().toConfiguration())),
                table.fileIO(),
                new Path(data.externalPath().orElseThrow()),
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

    boolean deleted() {
      return (deletion != null && deletion.isDeleted(position - file.offset))
          || RowKind.fromByteValue(row.getByte(type.getFieldCount() - 1)).isRetract();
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
