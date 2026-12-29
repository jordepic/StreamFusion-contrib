package tech.streamfusion.paimon;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Queue;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.splitreader.SplitReader;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsChange;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.utils.LogicalTypeChecks;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.flink.FlinkRowData;
import org.apache.paimon.flink.LogicalTypeConversion;
import org.apache.paimon.flink.source.FileStoreSourceSplit;
import org.apache.paimon.flink.source.metrics.FileStoreSourceReaderMetrics;
import org.apache.paimon.fs.Path;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableRead;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tech.streamfusion.arrow.ArrowConversion;
import tech.streamfusion.operator.NativeAllocator;
import tech.streamfusion.operator.NativeSourceRecord;
import tech.streamfusion.operator.RowDataArrowConverter;
import tech.streamfusion.operator.WatermarkExpression;

/** Native and Java Paimon split reads under one logical-row checkpoint. */
public final class NativePaimonSplitReader
    implements SplitReader<NativeSourceRecord, FileStoreSourceSplit> {
  private static final Logger LOG = LoggerFactory.getLogger(NativePaimonSplitReader.class);

  private final FileStoreTable table;
  private final TableRead stock;
  private FileStoreSourceReaderMetrics metrics;
  private final RowType outputType;
  private final boolean primaryKey;
  private final boolean releasedSplitRead;
  private final boolean appliesReadDefaults;
  private boolean loadedDefaults;
  private VectorSchemaRoot defaults;
  private final int batchRows;
  private final int rowtimeIndex;
  private final WatermarkExpression.Evaluator watermarkExpression;
  private final Queue<FileStoreSourceSplit> splits = new ArrayDeque<>();
  private final RowDataSerializer copy;
  private final FlinkRowData releasedRow;
  private FileStoreSourceSplit current;
  private long position;
  private long skip;
  private long remainingRows = Long.MAX_VALUE;
  private RecordReader<InternalRow> rows;
  private RecordReader.RecordIterator<InternalRow> rowBatch;
  private NativePaimonSnapshotReader snapshot;
  private NativePaimonOverwriteReader overwrite;
  private PaimonRustReader rust;
  private boolean nativeOverwrites;
  private boolean nativeSnapshotsEnabled = true;
  private boolean carryRowKinds = true;
  private NativePaimonSource.ReadMode readMode = NativePaimonSource.ReadMode.DATA;
  private boolean nativePredicateRead = true;
  private boolean metadataOnlyEvolution;
  private PaimonFileSelection fileSelection;
  private java.util.function.UnaryOperator<VectorSchemaRoot> blobViews;
  private org.apache.paimon.data.BinaryRow chainPartition;
  private final org.apache.paimon.types.RowType releasedReadType;
  private int[][] projectionPaths;
  private RowType projectedType;
  private RowType nativeDecodeType;
  private int[][] nativeProjectionPaths;
  private int nativeSnapshots;
  private volatile boolean wakeup;
  private int nativeFiles;
  private org.apache.flink.metrics.Counter nativeRows;
  private org.apache.flink.metrics.Counter fallbackRows;

  public int nativeFilesRead() {
    return nativeFiles + (rust == null ? 0 : rust.filesOpened());
  }

  public int nativeSnapshotsRead() {
    return nativeSnapshots;
  }

  NativePaimonSplitReader withNativeSnapshots(boolean enabled) {
    nativeSnapshotsEnabled = enabled;
    return this;
  }

  NativePaimonSplitReader withRowKinds(boolean enabled) {
    carryRowKinds = enabled;
    return this;
  }

  NativePaimonSplitReader withSystemRead(
      NativePaimonSource.ReadMode mode, boolean keepsStockOffsets) {
    readMode = mode;
    nativePredicateRead &= keepsStockOffsets;
    if (mode != NativePaimonSource.ReadMode.DATA) {
      fileSelection = PaimonFileSelection.captureSystem(table, stock, mode);
    }
    return this;
  }

  NativePaimonSplitReader withLimit(Long limit) {
    if (limit != null) remainingRows = limit;
    return this;
  }

  NativePaimonSplitReader withProjection(int[][] paths, RowType type) {
    projectionPaths = paths;
    projectedType = type;
    if (paths != null) {
      var fullType = (RowType) LogicalTypeConversion.toLogicalType(readMode.rowType(table));
      // File readers project top-level columns. They decode a full struct before the
      // captured Paimon projection selects descendants from it.
      nativeDecodeType =
          new RowType(
              outputType.getFieldNames().stream()
                  .map(name -> fullType.getFields().get(fullType.getFieldIndex(name)))
                  .collect(Collectors.toList()));
      nativeProjectionPaths = new int[paths.length][];
      for (int field = 0; field < paths.length; field++) {
        var path = paths[field];
        var mapped = new int[path.length];
        RowType pruned = outputType;
        RowType full = nativeDecodeType;
        for (int depth = 0; depth < path.length; depth++) {
          mapped[depth] = full.getFieldIndex(pruned.getFieldNames().get(path[depth]));
          if (depth + 1 < path.length) {
            pruned = (RowType) pruned.getTypeAt(path[depth]);
            full = (RowType) full.getTypeAt(mapped[depth]);
          }
        }
        nativeProjectionPaths[field] = mapped;
      }
    }
    return this;
  }

  public NativePaimonSplitReader(
      FileStoreTable table, ReadBuilder read, TableRead stock, int batchRows, int rowtimeIndex) {
    this(table, read, stock, batchRows, rowtimeIndex, WatermarkExpression.rowtime(rowtimeIndex));
  }

  public NativePaimonSplitReader(
      FileStoreTable table,
      ReadBuilder read,
      TableRead stock,
      int batchRows,
      int rowtimeIndex,
      WatermarkExpression watermarkExpression) {
    this(table, read.readType(), stock, batchRows, rowtimeIndex, watermarkExpression);
    nativePredicateRead =
        NativePaimonOverwriteReader.keepsStockOffsets(read, table.partitionKeys());
    if (!nativePredicateRead) {
      fileSelection = PaimonFileSelection.capture(table, read);
      metadataOnlyEvolution = PaimonFileSelection.metadataOnlyEvolution(read, stock);
    }
    nativeOverwrites =
        primaryKey
            && table.coreOptions().streamingReadOverwrite()
            && NativePaimonOverwriteReader.unfiltered(read);
  }

  NativePaimonSplitReader(
      FileStoreTable table,
      org.apache.paimon.types.RowType readType,
      TableRead stock,
      int batchRows,
      int rowtimeIndex,
      WatermarkExpression watermarkExpression) {
    this.table = table;
    this.stock = stock;
    this.releasedReadType = readType;
    this.outputType = LogicalTypeConversion.toLogicalType(readType);
    this.nativeDecodeType = outputType;
    this.primaryKey = !table.primaryKeys().isEmpty();
    // Paimon's Rust reader represents precision 7–9 as epoch nanoseconds in an i64.
    // Paimon's TableRead and the Arrow timestamp components preserve the wider Flink range.
    this.releasedSplitRead = releasedDecoderReason(table, outputType) != null;
    this.appliesReadDefaults = PaimonVersion.appliesReadDefaults(table);
    this.releasedRow = PaimonVersion.releasedRowView(table, readType);
    this.batchRows = batchRows;
    this.rowtimeIndex = rowtimeIndex;
    this.copy = new RowDataSerializer(outputType);
    this.watermarkExpression = watermarkExpression == null ? null : watermarkExpression.open();
  }

  static String releasedDecoderReason(FileStoreTable table, LogicalType readType) {
    var reason = PaimonVersion.releasedSplitReadReason(table);
    if (reason != null) return reason;
    return hasHighPrecisionTimestamp(readType)
        ? "Paimon timestamps with precision greater than six use the released split decoder"
        : null;
  }

  private static boolean hasHighPrecisionTimestamp(LogicalType type) {
    switch (type.getTypeRoot()) {
      case TIMESTAMP_WITHOUT_TIME_ZONE:
      case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
        return LogicalTypeChecks.getPrecision(type) > 6;
      default:
        return type.getChildren().stream()
            .anyMatch(NativePaimonSplitReader::hasHighPrecisionTimestamp);
    }
  }

  NativePaimonSplitReader withMetrics(FileStoreSourceReaderMetrics metrics) {
    this.metrics = metrics;
    return this;
  }

  NativePaimonSplitReader withExecutionCounters(
      org.apache.flink.metrics.Counter nativeCounter,
      org.apache.flink.metrics.Counter fallbackCounter) {
    nativeRows = nativeCounter;
    fallbackRows = fallbackCounter;
    return this;
  }

  @Override
  public RecordsWithSplitIds<NativeSourceRecord> fetch() throws IOException {
    if (wakeup) {
      wakeup = false;
      return new Records(null, null, false);
    }
    if (current == null) {
      current = splits.remove();
      if (metrics != null && current.split() instanceof DataSplit) {
        metrics.recordSnapshotUpdate(
            ((DataSplit) current.split())
                .earliestFileCreationEpochMillis()
                .orElse(FileStoreSourceReaderMetrics.UNDEFINED));
      }
      position = current.recordsToSkip();
      skip = position;
      // The released limiter starts fresh on restore and charges the saved offset when
      // starting a split which already emitted rows.
      if (remainingRows != Long.MAX_VALUE) remainingRows = Math.max(0, remainingRows - skip);
      if (remainingRows == 0 && skip == 0) return finishSplit();
      var split = current.split();
      if (!releasedSplitRead
          && (!appliesReadDefaults || readMode == NativePaimonSource.ReadMode.DATA)) {
        if (PaimonVersion.isChainRead(table)) {
          var chain =
              readMode == NativePaimonSource.ReadMode.DATA
                  ? PaimonVersion.resolveChainSplit(
                      table, split, nativePredicateRead, fileSelection, batchRows)
                  : null;
          if (chain != null) openChain(chain);
        } else {
          openNative(table, split, nativeOverwrites, false);
        }
      }
      blobViews =
          rust == null
              ? null
              : PaimonVersion.blobViewProjection(table, stock, split, releasedReadType);
      if (rows == null && rust == null && snapshot == null && overwrite == null) {
        rows = stock.createReader(split);
      }
    }
    while (true) {
      if (remainingRows == 0 && skip == 0) return finishSplit();
      VectorSchemaRoot root = nextBatch();
      if (root == null) {
        if (skip > 0) {
          throw new IOException(
              "Paimon checkpoint skips beyond the end of split " + current.splitId());
        }
        return finishSplit();
      }
      if (skip >= root.getRowCount()) {
        skip -= root.getRowCount();
        root.close();
        continue;
      }
      int count = (int) Math.min(remainingRows, root.getRowCount() - skip);
      if (count == 0) {
        root.close();
        return finishSplit();
      }
      if (skip > 0 || count < root.getRowCount()) {
        // A restart may land inside a different batch size; offsets count logical rows, not
        // batches.
        VectorSchemaRoot sliced;
        try (var original = root) {
          sliced = original.slice((int) skip, count);
        }
        root = sliced;
        skip = 0;
      }
      if (remainingRows != Long.MAX_VALUE) remainingRows -= count;
      boolean decodedNatively = rust != null || snapshot != null || overwrite != null;
      if (decodedNatively && appliesReadDefaults) root = applyReadDefaults(root);
      var decodedRows = decodedNatively ? nativeRows : fallbackRows;
      if (decodedRows != null) decodedRows.inc(root.getRowCount());
      var kinds = root.getVector(RowDataArrowConverter.ROW_KIND_COLUMN);
      if (!carryRowKinds && kinds != null) {
        root = root.removeVector(root.getFieldVectors().indexOf(kinds));
        kinds.close();
      }
      if (blobViews != null) root = blobViews.apply(root);
      if (chainPartition != null) root = projectChainPartition(root);
      if (projectionPaths != null)
        root = project(root, decodedNatively ? nativeProjectionPaths : projectionPaths);
      position += root.getRowCount();
      return new Records(
          current.splitId(),
          NativeSourceRecord.fromRoot(root, position, rowtimeIndex, watermarkExpression),
          false);
    }
  }

  private VectorSchemaRoot nextBatch() throws IOException {
    if (overwrite != null) return overwrite.next();
    if (snapshot != null) return snapshot.next();
    if (rust != null) return rust.next();
    return javaBatch();
  }

  private VectorSchemaRoot applyReadDefaults(VectorSchemaRoot input) throws IOException {
    var replacements = new ArrayList<FieldVector>();
    try {
      if (!loadedDefaults) {
        defaults = PaimonVersion.readDefaults(table, nativeDecodeType);
        loadedDefaults = true;
      }
      if (defaults == null) return input;
      var vectors = new ArrayList<>(input.getFieldVectors());
      for (int field = 0; field < defaults.getFieldVectors().size(); field++) {
        var value = defaults.getVector(field);
        var source = input.getVector(field);
        if (value.isNull(0) || source.getNullCount() == 0) continue;
        var target = source.getField().createVector(NativeAllocator.SHARED);
        replacements.add(target);
        target.setInitialCapacity(input.getRowCount());
        target.allocateNew();
        for (int row = 0; row < input.getRowCount(); row++) {
          if (source.isNull(row)) target.copyFromSafe(0, row, value);
          else target.copyFromSafe(row, row, source);
        }
        target.setValueCount(input.getRowCount());
        vectors.set(field, target);
      }
      if (replacements.isEmpty()) return input;
      for (int field = 0; field < vectors.size(); field++)
        if (vectors.get(field) != input.getVector(field)) input.getVector(field).close();
      return new VectorSchemaRoot(input.getSchema(), vectors, input.getRowCount());
    } catch (IOException | RuntimeException | Error failure) {
      try {
        org.apache.flink.util.IOUtils.closeAll(
            input, () -> org.apache.flink.util.IOUtils.closeAll(replacements));
      } catch (Exception | Error cleanup) {
        failure.addSuppressed(cleanup);
      }
      throw failure;
    }
  }

  private Records finishSplit() throws IOException {
    String id = current.splitId();
    closeCurrent();
    return new Records(id, null, true);
  }

  private VectorSchemaRoot projectChainPartition(VectorSchemaRoot input) {
    var partition =
        (RowType) LogicalTypeConversion.toLogicalType(table.schema().logicalPartitionType());
    var names = partition.getFieldNames();
    if (names.stream().noneMatch(nativeDecodeType.getFieldNames()::contains)) return input;
    var row = new org.apache.paimon.flink.FlinkRowData(chainPartition);
    var output = new ArrayList<>(input.getFieldVectors());
    var transfers = new ArrayList<FieldVector>();
    try (var constants =
        RowDataArrowConverter.write(
            java.util.Collections.nCopies(input.getRowCount(), row),
            partition,
            NativeAllocator.SHARED,
            false)) {
      for (int index = 0; index < names.size(); index++) {
        int target = nativeDecodeType.getFieldIndex(names.get(index));
        if (target < 0) continue;
        var transfer =
            constants
                .getVector(index)
                .getTransferPair(input.getVector(target).getField(), NativeAllocator.SHARED);
        var vector = (FieldVector) transfer.getTo();
        transfers.add(vector);
        transfer.transfer();
        output.set(target, vector);
      }
      for (int index = 0; index < output.size(); index++) {
        if (output.get(index) != input.getVector(index)) input.getVector(index).close();
      }
      return new VectorSchemaRoot(input.getSchema(), output, input.getRowCount());
    } catch (RuntimeException | Error failure) {
      try {
        org.apache.flink.util.IOUtils.closeAll(
            input, () -> org.apache.flink.util.IOUtils.closeAll(transfers));
      } catch (Exception | Error cleanup) {
        failure.addSuppressed(cleanup);
      }
      throw failure;
    }
  }

  private VectorSchemaRoot project(VectorSchemaRoot input, int[][] paths) {
    var output =
        VectorSchemaRoot.create(
            ArrowConversion.toArrowSchema(projectedType), NativeAllocator.SHARED);
    FieldVector rowKinds = null;
    try (input) {
      for (int field = 0; field < paths.length; field++) {
        var path = paths[field];
        var parents = new FieldVector[path.length - 1];
        var source = input.getVector(path[0]);
        for (int depth = 1; depth < path.length; depth++) {
          parents[depth - 1] = source;
          source = source.getChildrenFromFields().get(path[depth]);
        }
        var target = output.getVector(field);
        target.setInitialCapacity(input.getRowCount());
        target.allocateNew();
        for (int row = 0; row < input.getRowCount(); row++) {
          boolean nullParent = false;
          for (var parent : parents) nullParent |= parent.isNull(row);
          if (nullParent) target.setNull(row);
          else target.copyFromSafe(row, row, source);
        }
      }
      output.setRowCount(input.getRowCount());
      var kinds = input.getVector(RowDataArrowConverter.ROW_KIND_COLUMN);
      if (kinds == null) return output;
      var transfer = kinds.getTransferPair(NativeAllocator.SHARED);
      rowKinds = (FieldVector) transfer.getTo();
      transfer.transfer();
      return output.addVector(output.getFieldVectors().size(), rowKinds);
    } catch (RuntimeException | Error failure) {
      try {
        org.apache.flink.util.IOUtils.closeAll(output, rowKinds);
      } catch (Exception | Error cleanup) {
        failure.addSuppressed(cleanup);
      }
      throw failure;
    }
  }

  private static boolean hasOrcDeletes(DataSplit split) {
    var deletes = split.deletionFiles().orElse(List.of());
    for (int index = 0; index < Math.min(deletes.size(), split.dataFiles().size()); index++) {
      if (deletes.get(index) != null && split.dataFiles().get(index).fileFormat().equals("orc")) {
        return true;
      }
    }
    return false;
  }

  private boolean orcSelectionWithinBudget(
      FileStoreTable fileTable, DataSplit split, PaimonFileSelection.Selection ranges)
      throws IOException {
    if (ranges.orcBatchRows <= batchRows) return true;
    for (var file : split.dataFiles()) {
      if (!file.fileFormat().equals("orc")) continue;
      try (var reader = openFile(fileTable, file, split)) {
        // The estimate covers the whole decoded stripe, including the Arrow buffers.
        if (reader.readerMemory() > fileTable.coreOptions().sortSpillBufferSize() / 2) return false;
      }
    }
    return true;
  }

  static final class ChainInput {
    final FileStoreTable table;
    final DataSplit split;
    final boolean useLogicalPartition;
    final boolean selectWinners;
    final Split supplemental;
    final Split retryMain;
    private final org.apache.flink.util.function.SupplierWithException<ChainInput, IOException>
        bind;

    ChainInput(FileStoreTable table, DataSplit split) {
      this(table, split, false, false, null, null);
    }

    ChainInput(
        FileStoreTable table,
        DataSplit split,
        boolean useLogicalPartition,
        boolean selectWinners,
        Split supplemental,
        Split retryMain) {
      this(table, split, useLogicalPartition, selectWinners, supplemental, retryMain, null);
    }

    ChainInput(
        Split supplemental,
        Split retryMain,
        org.apache.flink.util.function.SupplierWithException<ChainInput, IOException> bind) {
      this(null, null, false, false, supplemental, retryMain, bind);
    }

    private ChainInput(
        FileStoreTable table,
        DataSplit split,
        boolean useLogicalPartition,
        boolean selectWinners,
        Split supplemental,
        Split retryMain,
        org.apache.flink.util.function.SupplierWithException<ChainInput, IOException> bind) {
      this.table = table;
      this.split = split;
      this.useLogicalPartition = useLogicalPartition;
      this.selectWinners = selectWinners;
      this.supplemental = supplemental;
      this.retryMain = retryMain;
      this.bind = bind;
    }
  }

  private void openChain(ChainInput chain) throws IOException {
    if (chain.supplemental != null) {
      // Match the released reader's branch decision at createReader, before reading any rows.
      try {
        rows = stock.createReader(chain.supplemental);
      } catch (IOException | RuntimeException failure) {
        LOG.warn("Opening the supplemental Paimon branch failed. Trying the main branch.", failure);
        rows = stock.createReader(chain.retryMain);
        return;
      }
    }
    try {
      if (chain.bind != null) {
        chain = chain.bind.get();
        if (chain == null) return;
      }
      openNative(chain.table, chain.split, false, chain.selectWinners);
    } catch (IOException | RuntimeException failure) {
      if (rows == null
          || failure instanceof InterruptedIOException
          || Thread.currentThread().isInterrupted()) throw failure;
      LOG.debug("Using the opened Paimon reader after a native split open failed.", failure);
      return;
    }
    if (rust == null && snapshot == null) return;
    if (rows != null) {
      var opened = rows;
      rows = null;
      opened.close();
    }
    if (chain.useLogicalPartition) chainPartition = chain.split.partition();
  }

  private void openNative(
      FileStoreTable fileTable, Split split, boolean allowOverwrite, boolean selectWinners)
      throws IOException {
    var data = split instanceof DataSplit ? (DataSplit) split : null;
    boolean snapshotOrdering = PaimonVersion.snapshotSequenceOrdering(fileTable.coreOptions());
    if (snapshotOrdering
        && readMode != NativePaimonSource.ReadMode.DATA
        && data != null
        && data.dataFiles().stream().anyMatch(file -> file.fileSource().isEmpty())) return;
    if (data != null
        && primaryKey
        && readMode == NativePaimonSource.ReadMode.DATA
        && PaimonVersion.hasKeyValueStore(fileTable)) {
      data = PaimonVersion.bindHistoricalKeyedSchemas(fileTable, data);
    }
    if (selectWinners) {
      var selection =
          nativePredicateRead
              ? PaimonFileSelection.unfiltered(fileTable, org.apache.paimon.types.RowType.of())
              : fileSelection == null ? null : fileSelection.withTable(fileTable);
      if (nativeSnapshotsEnabled && selection != null) {
        snapshot =
            NativePaimonSnapshotReader.create(
                fileTable, data, nativeDecodeType, batchRows, readMode, selection, true);
        if (snapshot != null) nativeSnapshots++;
      }
      return;
    }
    boolean splitWithOrcDeletes = data != null && hasOrcDeletes(data);
    var mergedEvolutionKeepsOffsets =
        !nativePredicateRead
            && metadataOnlyEvolution
            && data != null
            && readMode == NativePaimonSource.ReadMode.DATA
            && PaimonVersion.mergedEvolutionKeepsOffsets(fileTable, data);
    if (!nativePredicateRead
        && !mergedEvolutionKeepsOffsets
        && metadataOnlyEvolution
        && data != null
        && readMode == NativePaimonSource.ReadMode.DATA
        && canDecode(fileTable, data)) {
      var ranges = PaimonFileSelection.evolutionRanges(fileTable, stock, data);
      if (ranges != null && orcSelectionWithinBudget(fileTable, data, ranges)) {
        rust =
            new PaimonRustReader(
                fileTable, data, nativeDecodeType, batchRows, true, readMode, ranges);
        return;
      }
    }
    if ((!nativePredicateRead && !mergedEvolutionKeepsOffsets) || splitWithOrcDeletes) {
      // Apply the released file selection before counting rows against the saved cursor.
      var selection =
          readMode == NativePaimonSource.ReadMode.DATA && nativePredicateRead && splitWithOrcDeletes
              ? PaimonFileSelection.unfiltered(fileTable, releasedReadType)
              : fileSelection == null ? null : fileSelection.withTable(fileTable);
      if (selection != null && data != null) {
        if (canDecode(fileTable, data)) {
          var ranges = selection.ranges(data);
          if (ranges != null && orcSelectionWithinBudget(fileTable, data, ranges)) {
            rust =
                new PaimonRustReader(
                    fileTable, data, nativeDecodeType, batchRows, true, readMode, ranges);
          }
        } else if (nativeSnapshotsEnabled) {
          snapshot =
              NativePaimonSnapshotReader.create(
                  fileTable, data, nativeDecodeType, batchRows, readMode, selection);
        }
      }
    } else if (nativeSnapshotsEnabled
        && readMode == NativePaimonSource.ReadMode.DATA
        && allowOverwrite
        && !snapshotOrdering
        && (overwrite =
                NativePaimonOverwriteReader.create(fileTable, split, nativeDecodeType, batchRows))
            != null) {
      nativeSnapshots++;
    } else if (data != null && canDecode(fileTable, data)) {
      rust = new PaimonRustReader(fileTable, data, nativeDecodeType, batchRows, true, readMode);
    } else if (nativeSnapshotsEnabled && data != null) {
      snapshot =
          NativePaimonSnapshotReader.create(fileTable, data, nativeDecodeType, batchRows, readMode);
    }
    if (snapshot != null) nativeSnapshots++;
  }

  private boolean canDecode(FileStoreTable fileTable, DataSplit data) throws IOException {
    var compatibleSchemas = new HashMap<Long, Boolean>();
    var historical = PaimonVersion.historicalKeyedSchemas(data);
    boolean eligible =
        (!primaryKey
                || data.isStreaming()
                || (readMode == NativePaimonSource.ReadMode.DATA
                    && nativeSnapshotsEnabled
                    && data.rawConvertible()
                    && data.dataFiles().stream().allMatch(f -> f.deleteRowCount().isPresent())))
            && !PaimonVersion.hasBeforeFiles(data)
            && data.dataFiles().stream()
                .allMatch(
                    f ->
                        PaimonRustReader.supports(fileTable, data, f)
                            && (f.schemaId() == fileTable.schema().id()
                                || historical.containsKey(f.schemaId())
                                || (!primaryKey
                                    && compatibleSchemas.computeIfAbsent(
                                        f.schemaId(), id -> isAdditiveSchema(fileTable, id)))));
    if (!eligible) return false;
    for (DataFileMeta file : data.dataFiles()) {
      if (file.fileFormat().equals("orc")) {
        try (NativePaimonFileReader reader = openFile(fileTable, file, data)) {
          if (reader.readerMemory() == Long.MAX_VALUE) return false;
        }
      }
    }
    return true;
  }

  private boolean isAdditiveSchema(FileStoreTable fileTable, long oldSchemaId) {
    var schemas = fileTable.schemaManager();
    // The dynamic Flink table can carry session options absent from the stored schema.
    var current = schemas.schema(fileTable.schema().id());
    var previous = schemas.schema(oldSchemaId);
    var oldFields = previous.fields();
    var newFields = current.fields();
    // The native reader maps by field ID and fills new nullable fields with nulls.
    return oldFields.size() <= newFields.size()
        && PaimonVersion.additiveOptionsMatch(previous, current)
        && previous.partitionKeys().equals(current.partitionKeys())
        && oldFields.equals(newFields.subList(0, oldFields.size()))
        && newFields.subList(oldFields.size(), newFields.size()).stream()
            .allMatch(field -> field.type().isNullable() && !PaimonVersion.hasFieldDefault(field));
  }

  private NativePaimonFileReader openFile(
      FileStoreTable fileTable, DataFileMeta file, DataSplit split) throws IOException {
    var decodeType = readMode.fileProjection(nativeDecodeType);
    var physical = PaimonVersion.historicalKeyedSchemas(split).get(file.schemaId());
    if (physical == null && !primaryKey && file.schemaId() != fileTable.schema().id()) {
      // Admission has already verified this additive schema. Estimate only stored columns.
      physical = fileTable.schemaManager().schema(file.schemaId());
    }
    if (physical != null) {
      var projection =
          (org.apache.paimon.types.RowType) LogicalTypeConversion.toDataType(decodeType);
      decodeType =
          (RowType)
              LogicalTypeConversion.toLogicalType(
                  PaimonReadPreflight.physicalProjection(fileTable.schema(), physical, projection));
    }
    List<Field> fields =
        new ArrayList<>(
            tech.streamfusion.arrow.ArrowFileBatch.schema(ArrowConversion.toArrowSchema(decodeType))
                .getFields());
    List<String> names =
        new ArrayList<>(
            physical == null ? nativeDecodeType.getFieldNames() : decodeType.getFieldNames());
    if (readMode != NativePaimonSource.ReadMode.DATA) {
      int kind = names.indexOf("rowkind");
      if (kind >= 0) {
        names.remove(kind);
        fields.remove(kind);
      }
    }
    if (primaryKey && split.isStreaming()) {
      fields.add(Field.nullable(RowDataArrowConverter.ROW_KIND_COLUMN, new ArrowType.Int(8, true)));
      names.add("_VALUE_KIND");
    }
    var written = PaimonVersion.writtenColumns(file);
    if (written != null && !primaryKey) {
      // The ORC memory estimate must project only columns stored in this part of the row.
      for (int i = names.size() - 1; i >= 0; i--) {
        String name = names.get(i);
        if (written.stream().noneMatch(path -> path.equals(name) || path.startsWith(name + "."))) {
          names.remove(i);
          fields.remove(i);
        }
      }
    }
    return new NativePaimonFileReader(
        PaimonCodecs.reader(
            file.fileFormat(),
            PaimonVersion.legacyOrcTimestamp(fileTable.coreOptions().toConfiguration())),
        fileTable.fileIO(),
        new Path(file.externalPath().orElse(split.bucketPath() + "/" + file.fileName())),
        file.fileSize(),
        new Schema(fields),
        names.toArray(String[]::new),
        batchRows);
  }

  private VectorSchemaRoot javaBatch() throws IOException {
    List<RowData> batch = new ArrayList<>();
    while (batch.size() < batchRows) {
      if (rowBatch == null) {
        rowBatch = rows.readBatch();
        if (rowBatch == null) {
          break;
        }
      }
      InternalRow row = rowBatch.next();
      if (row == null) {
        rowBatch.releaseBatch();
        rowBatch = null;
      } else {
        batch.add(tech.streamfusion.compat.RuntimeCompat.copyRow(copy, releasedRow.replace(row)));
      }
    }
    return batch.isEmpty()
        ? null
        : RowDataArrowConverter.write(batch, outputType, NativeAllocator.SHARED, primaryKey);
  }

  private void closeCurrent() throws IOException {
    try {
      if (rust != null) {
        nativeFiles += rust.filesOpened();
        try {
          rust.close();
        } finally {
          rust = null;
        }
      }
      if (rowBatch != null) {
        rowBatch.releaseBatch();
      }
    } finally {
      rowBatch = null;
      try {
        if (rows != null) {
          rows.close();
        }
      } finally {
        rows = null;
        try (var overwriteReader = overwrite) {
          if (snapshot != null) {
            snapshot.close();
          }
        } finally {
          overwrite = null;
          snapshot = null;
          blobViews = null;
          chainPartition = null;
          current = null;
        }
      }
    }
  }

  @Override
  public void close() throws Exception {
    var assignedDefaults = defaults;
    defaults = null;
    try (assignedDefaults) {
      closeCurrent();
    } finally {
      if (watermarkExpression != null) {
        watermarkExpression.close();
      }
    }
  }

  @Override
  public void wakeUp() {
    wakeup = true;
  }

  @Override
  public void handleSplitsChanges(SplitsChange<FileStoreSourceSplit> changes) {
    if (!(changes instanceof SplitsAddition)) {
      throw new UnsupportedOperationException("Paimon split removal");
    }
    splits.addAll(changes.splits());
  }

  private static final class Records implements RecordsWithSplitIds<NativeSourceRecord> {
    private final String id;
    private NativeSourceRecord record;
    private final boolean finished;
    private boolean visited;

    Records(String id, NativeSourceRecord record, boolean finished) {
      this.id = id;
      this.record = record;
      this.finished = finished;
    }

    @Override
    public String nextSplit() {
      if (visited || finished) {
        return null;
      }
      visited = true;
      return id;
    }

    @Override
    public NativeSourceRecord nextRecordFromSplit() {
      NativeSourceRecord result = record;
      record = null;
      return result;
    }

    @Override
    public Set<String> finishedSplits() {
      return finished ? Set.of(id) : Collections.emptySet();
    }

    @Override
    public void recycle() {
      if (record != null && record.batch() != null) {
        record.batch().root().close();
        record = null;
      }
    }
  }
}
