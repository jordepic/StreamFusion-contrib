package tech.streamfusion.paimon;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.KeyValueFileStore;
import org.apache.paimon.fileindex.bitmap.ApplyBitmapIndexRecordReader;
import org.apache.paimon.fileindex.bitmap.BitmapIndexResult;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFilePathFactory;
import org.apache.paimon.io.DataFileRecordReader;
import org.apache.paimon.io.KeyValueFileReaderFactory;
import org.apache.paimon.mergetree.SortedRun;
import org.apache.paimon.operation.MergeFileSplitRead;
import org.apache.paimon.predicate.PartitionPredicateVisitor;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.EmptyFileRecordReader;
import org.apache.paimon.reader.FileRecordReader;
import org.apache.paimon.shade.org.apache.orc.StripeInformation;
import org.apache.paimon.shade.org.apache.orc.impl.RecordReaderImpl;
import org.apache.paimon.shade.org.apache.orc.impl.reader.tree.TypeReader.ReadPhase;
import org.apache.paimon.shade.org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.paimon.shade.org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.paimon.shade.org.apache.parquet.internal.filter2.columnindex.RowRanges;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.AbstractDataTableRead;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.ReadBuilderImpl;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.table.system.AuditLogTable;
import org.apache.paimon.table.system.BinlogTable;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.FormatReaderMapping;
import org.apache.paimon.utils.RoaringBitmap32;

/** Uses the released file reader's metadata selection before native payload decoding. */
final class PaimonFileSelection {
  private final FileStoreTable table;
  private final RowType projection;
  private final List<Predicate> filters;

  private PaimonFileSelection(FileStoreTable table, RowType projection, List<Predicate> filters) {
    this.table = table;
    this.projection = projection;
    this.filters = filters;
  }

  static final class Selection {
    final List<long[]> ranges = new ArrayList<>();
    int orcBatchRows;
    long[] snapshotSequences;
  }

  static final class MetadataRead implements AutoCloseable {
    final FileRecordReader<?> rows;
    final RoaringBitmap32 index;

    MetadataRead(FileRecordReader<?> rows, RoaringBitmap32 index) {
      this.rows = rows;
      this.index = index;
    }

    @Override
    public void close() throws IOException {
      if (rows != null) rows.close();
    }
  }

  PaimonFileSelection withTable(FileStoreTable fileTable) {
    if (fileTable == table) return this;
    return supports(fileTable, projection)
        ? new PaimonFileSelection(fileTable, projection, filters)
        : null;
  }

  boolean hasOnlyKeyFilters() {
    var visitor = new PartitionPredicateVisitor(table.primaryKeys());
    return filters.stream().allMatch(filter -> filter.visit(visitor));
  }

  static PaimonFileSelection unfiltered(FileStoreTable table, RowType projection) {
    return supports(table, projection)
        ? new PaimonFileSelection(table, projection, List.of())
        : null;
  }

  static PaimonFileSelection capture(FileStoreTable table, ReadBuilder read) {
    if (read.getClass() != ReadBuilderImpl.class || PaimonVersion.requiresReleasedSplitRead(table))
      return null;
    table = PaimonVersion.fileSelectionTable(table);
    if (!supports(table, read.readType())) return null;

    try {
      // Keep the captured predicate and projection, including Flink's source abilities.
      var field = ReadBuilderImpl.class.getDeclaredField("filter");
      if (!field.trySetAccessible()) return null;
      var filter = (Predicate) field.get(read);
      if (filter == null || hasReaderSelection(read)) return null;
      if (table.partitionKeys().containsAll(read.readType().getFieldNames())) return null;
      filter = PaimonVersion.readPredicate(table, filter);
      return new PaimonFileSelection(
          table, read.readType(), filter == null ? List.of() : PredicateBuilder.splitAnd(filter));
    } catch (ReflectiveOperationException incompatible) {
      return null;
    }
  }

  static PaimonFileSelection captureSystem(
      FileStoreTable table, TableRead read, NativePaimonSource.ReadMode mode) {
    if (mode == NativePaimonSource.ReadMode.DATA) return null;
    var readClass = read.getClass();
    var auditRead = AuditLogTable.class.getName() + "$AuditLogRead";
    var binlogRead = BinlogTable.class.getName() + "$BinlogRead";
    if (!(mode == NativePaimonSource.ReadMode.BINLOG ? binlogRead : auditRead)
        .equals(readClass.getName())) return null;

    try {
      // AuditLogRead already converted the predicate and discarded system-column filters.
      var type = mode == NativePaimonSource.ReadMode.BINLOG ? readClass.getSuperclass() : readClass;
      var dataRead = field(type, read, "dataRead");
      if (!(dataRead instanceof AbstractDataTableRead)
          || (boolean) field(AbstractDataTableRead.class, dataRead, "executeFilter")) return null;
      var projection = (RowType) field(AbstractDataTableRead.class, dataRead, "readType");
      if (projection == null) projection = table.rowType();
      if (!supports(table, projection)) return null;
      var predicate = (Predicate) field(AbstractDataTableRead.class, dataRead, "predicate");
      return new PaimonFileSelection(
          table, projection, predicate == null ? List.of() : PredicateBuilder.splitAnd(predicate));
    } catch (ReflectiveOperationException incompatible) {
      return null;
    }
  }

  private static boolean supports(FileStoreTable table, RowType projection) {
    return (table.primaryKeys().isEmpty() || supportsKeyedSelection(table))
        && supportedFormat(table.coreOptions().fileFormatString())
        && !PaimonVersion.requiresReleasedSplitRead(table)
        && projection.getFields().stream().allMatch(f -> isFlat(f.type()))
        && !enabled(table, "row-tracking.enabled")
        && !enabled(table, "data-evolution.enabled")
        && !enabled(table, "scan.ignore-corrupt-files")
        && !enabled(table, "scan.ignore-lost-files");
  }

  private static boolean supportsKeyedSelection(FileStoreTable table) {
    var options = table.coreOptions();
    return PaimonVersion.hasKeyValueStore(table)
        && !PaimonVersion.hasPrimaryKeyIndexes(options)
        && table.rowType().getFields().stream().noneMatch(PaimonVersion::hasFieldDefault);
  }

  private static boolean supportedFormat(String format) {
    return ("parquet".equals(format) || "orc".equals(format)) && PaimonCodecs.available(format);
  }

  private static boolean isFlat(org.apache.paimon.types.DataType type) {
    switch (type.getTypeRoot()) {
      case ARRAY:
      case MAP:
      case MULTISET:
      case ROW:
        return false;
      default:
        return true;
    }
  }

  private static boolean enabled(FileStoreTable table, String key) {
    return Boolean.parseBoolean(table.options().get(key));
  }

  static boolean metadataOnlyEvolution(ReadBuilder read, TableRead stock) {
    if (read.getClass() != ReadBuilderImpl.class
        || read.readType().getFieldCount() == 0
        || !PaimonVersion.isDataEvolutionRead(stock)) return false;
    try {
      return !hasReaderSelection(read)
          && !(boolean) field(AbstractDataTableRead.class, stock, "executeFilter");
    } catch (ReflectiveOperationException incompatible) {
      return false;
    }
  }

  static Selection evolutionRanges(FileStoreTable table, TableRead stock, DataSplit split)
      throws IOException {
    if (split.deletionFiles().stream().flatMap(List::stream).anyMatch(java.util.Objects::nonNull)
        || split.dataFiles().stream()
            .anyMatch(
                file ->
                    (!supportedFormat(file.fileFormat()) && !file.fileFormat().equals("blob"))
                        || !onlyIndexSidecars(file))) return null;
    var groups = PaimonVersion.evolutionGroups(split);
    if (groups.isEmpty()) return null;

    var selection = new Selection();
    for (var group : groups) {
      var anchor = group.get(0);
      if (!supportedFormat(anchor.fileFormat())) return null;
      long first = PaimonVersion.firstRowId(anchor);
      long end = first + anchor.rowCount();
      if (end == first) continue;
      for (var file : group) {
        long start = PaimonVersion.firstRowId(file);
        if (start < first || start + file.rowCount() > end) return null;
      }
      boolean onlyFile = group.size() == 1;
      boolean hasIndex =
          table.coreOptions().fileIndexReadEnabled()
              && group.stream()
                  .anyMatch(file -> file.embeddedIndex() != null || !file.extraFiles().isEmpty());
      if (onlyFile || hasIndex) {
        var groupSplit =
            groups.size() == 1
                ? split
                : DataSplit.builder()
                    .withSnapshot(split.snapshotId())
                    .withPartition(split.partition())
                    .withBucket(split.bucket())
                    .withBucketPath(split.bucketPath())
                    .withDataFiles(group)
                    .isStreaming(split.isStreaming())
                    .rawConvertible(split.rawConvertible())
                    .build();
        if (onlyFile) {
          if (!appendEvolutionRanges(stock, groupSplit, anchor, selection)) return null;
          continue;
        }
        try (var reader = PaimonVersion.evolutionMetadataReader(stock, groupSplit)) {
          if (reader instanceof EmptyFileRecordReader) continue;
          // BLOB pieces can only be skipped as a group. Ordinary column files with the same
          // row-ID span use the common group bitmap on each released file reader.
          if (group.stream().noneMatch(file -> file.fileFormat().equals("blob"))) {
            var index = PaimonVersion.evolutionGroupIndex(reader);
            if (index != null) {
              int previous = selection.ranges.size();
              appendIndexRanges(
                  index, first, List.of(new long[] {first, end - 1}), selection.ranges);
              if (group.stream().anyMatch(file -> file.fileFormat().equals("orc"))) {
                for (int i = previous; i < selection.ranges.size(); i++) {
                  var range = selection.ranges.get(i);
                  if (!requireOrcBatch(selection, range[1] - range[0] + 1)) return null;
                }
              }
              continue;
            }
          }
        } catch (ReflectiveOperationException incompatible) {
          return null;
        }
      }
      selection.ranges.add(new long[] {first, end - 1});
    }
    return selection;
  }

  private static boolean appendEvolutionRanges(
      TableRead stock, DataSplit split, DataFileMeta file, Selection selection) throws IOException {
    // The released Data Evolution reader builds the exact per-file predicate and index selection.
    // Inspect its file reader without consuming payload rows, then pass absolute row IDs to Rust.
    try (var reader = PaimonVersion.evolutionMetadataReader(stock, split)) {
      if (reader instanceof EmptyFileRecordReader) return true;
      Object fileReader = reader;
      RoaringBitmap32 bitmap = null;
      if (reader instanceof ApplyBitmapIndexRecordReader) {
        bitmap = indexBitmap((ApplyBitmapIndexRecordReader) reader);
        fileReader = field(ApplyBitmapIndexRecordReader.class, reader, "reader");
      }
      if (!(fileReader instanceof DataFileRecordReader)) return false;
      var formatReader =
          (FileRecordReader<?>) field(DataFileRecordReader.class, fileReader, "reader");
      return appendRanges(
          file, formatReader, bitmap, PaimonVersion.firstRowId(file), false, selection);
    } catch (ReflectiveOperationException incompatible) {
      return false;
    }
  }

  static RoaringBitmap32 indexBitmap(ApplyBitmapIndexRecordReader reader)
      throws ReflectiveOperationException {
    return ((BitmapIndexResult)
            field(ApplyBitmapIndexRecordReader.class, reader, "fileIndexResult"))
        .get();
  }

  private static boolean hasReaderSelection(ReadBuilder read) throws IllegalAccessException {
    for (var field : ReadBuilderImpl.class.getDeclaredFields()) {
      switch (field.getName()) {
        case "limit":
        case "longLimit":
        case "topN":
        case "rowRangeIndex":
          if (!field.trySetAccessible() || field.get(read) != null) return true;
          break;
        default:
          break;
      }
    }
    return false;
  }

  Selection ranges(DataSplit split) throws IOException {
    if (!eligibleFiles(split)) return null;

    FormatReaderMapping.Builder mapping = null;
    if (!table.primaryKeys().isEmpty()) {
      if (split.isStreaming()) {
        try {
          mapping = keyedMapping(split, keyedRead(), true);
        } catch (ReflectiveOperationException incompatible) {
          return null;
        }
      } else if (!rawKeyedSnapshot(split)) {
        return null;
      }
    }
    var physicalMapping = mapping;
    return collectRanges(split, file -> physicalMapping, false);
  }

  Selection mergedRanges(DataSplit split, List<List<SortedRun>> sections, boolean selectsRows)
      throws IOException {
    if (!eligibleFiles(split)) return null;
    try {
      var read = keyedRead();
      var mappingBySection = new HashMap<Boolean, FormatReaderMapping.Builder>();
      var mappingByFile = new HashMap<String, FormatReaderMapping.Builder>();
      for (var section : sections) {
        // With overlapping runs, filtering a value before merging can hide a newer version.
        boolean overlapping = section.size() > 1;
        var mapping = mappingBySection.get(overlapping);
        if (mapping == null) {
          mapping = keyedMapping(split, read, overlapping);
          mappingBySection.put(overlapping, mapping);
        }
        for (var run : section) {
          for (var file : run.files()) {
            mappingByFile.put(file.fileName(), mapping);
          }
        }
      }
      if (mappingByFile.size() != split.dataFiles().size()) return null;
      return collectRanges(split, file -> mappingByFile.get(file.fileName()), selectsRows);
    } catch (ReflectiveOperationException incompatible) {
      return null;
    }
  }

  private static boolean eligibleFiles(DataSplit split) {
    return split.dataFiles().stream()
        .allMatch(file -> supportedFormat(file.fileFormat()) && onlyIndexSidecars(file));
  }

  private static boolean onlyIndexSidecars(DataFileMeta file) {
    return file.extraFiles().stream()
        .allMatch(name -> name.endsWith(DataFilePathFactory.INDEX_PATH_SUFFIX));
  }

  private Selection collectRanges(
      DataSplit split,
      Function<DataFileMeta, FormatReaderMapping.Builder> mapping,
      boolean selectsRows)
      throws IOException {
    var selection = new Selection();
    var deletes = split.deletionFiles().orElse(List.of());
    long fileOffset = 0;
    for (int index = 0; index < split.dataFiles().size(); index++) {
      var file = split.dataFiles().get(index);
      boolean hasDeletes = selectsRows || index < deletes.size() && deletes.get(index) != null;
      if (!appendRanges(split, file, mapping.apply(file), fileOffset, hasDeletes, selection)) {
        return null;
      }
      fileOffset += file.rowCount();
    }
    return selection;
  }

  private boolean rawKeyedSnapshot(DataSplit split) {
    var options = table.coreOptions();
    if (!split.rawConvertible()) return false;
    boolean rawEngine =
        options.mergeEngine() == CoreOptions.MergeEngine.DEDUPLICATE
            || options.mergeEngine() == CoreOptions.MergeEngine.FIRST_ROW;
    if (options.deletionVectorsEnabled()) {
      // The native reader can bypass a merge on materialized files for any merge engine.
      // For level zero the released planner can mark a single delete-free file as raw.
      return split.dataFiles().stream()
          .allMatch(
              file -> file.deleteRowCount().orElse(-1L) == 0L && (file.level() != 0 || rawEngine));
    }
    return rawEngine
        && split.dataFiles().stream().allMatch(file -> file.deleteRowCount().isPresent());
  }

  private MergeFileSplitRead keyedRead() {
    var metadataTable = table.copy(Map.of(CoreOptions.READ_BATCH_SIZE.key(), "1"));
    var read = ((KeyValueFileStore) metadataTable.store()).newRead().withReadType(projection);
    return filters.isEmpty() ? read : read.withFilter(PredicateBuilder.and(filters));
  }

  private static FormatReaderMapping.Builder keyedMapping(
      DataSplit split, MergeFileSplitRead read, boolean keysOnly)
      throws ReflectiveOperationException {
    // Reuse the released reader's key, system-column and predicate mapping.
    var builder =
        (KeyValueFileReaderFactory.Builder)
            field(MergeFileSplitRead.class, read, "readerFactoryBuilder");
    @SuppressWarnings("unchecked")
    var predicates =
        (List<Predicate>)
            field(MergeFileSplitRead.class, read, keysOnly ? "filtersForKeys" : "filtersForAll");
    var factory =
        builder.build(
            split.partition(), split.bucket(), ignored -> Optional.empty(), true, predicates);
    return (FormatReaderMapping.Builder)
        field(KeyValueFileReaderFactory.class, factory, "formatReaderMappingBuilder");
  }

  private boolean appendRanges(
      DataSplit split,
      DataFileMeta file,
      FormatReaderMapping.Builder mapping,
      long fileOffset,
      boolean hasDeletes,
      Selection selection)
      throws IOException {
    try (var fileRead =
        PaimonVersion.metadataReader(table, split, file, projection, filters, mapping)) {
      return appendRanges(file, fileRead.rows, fileRead.index, fileOffset, hasDeletes, selection);
    } catch (ReflectiveOperationException incompatible) {
      return false;
    }
  }

  private static boolean appendRanges(
      DataFileMeta file,
      FileRecordReader<?> rows,
      RoaringBitmap32 index,
      long fileOffset,
      boolean hasDeletes,
      Selection selection)
      throws IOException, ReflectiveOperationException {
    if (rows == null) return true;
    var selected = index == null ? selection : new Selection();
    boolean valid =
        file.fileFormat().equals("orc")
            ? appendOrcRanges(
                rows, file.rowCount(), fileOffset, hasDeletes || index != null, selected)
            : appendParquetRanges(rows, file.rowCount(), fileOffset, selected.ranges);
    if (valid && index != null) {
      selection.orcBatchRows = Math.max(selection.orcBatchRows, selected.orcBatchRows);
      appendIndexRanges(index, fileOffset, selected.ranges, selection.ranges);
    }
    return valid;
  }

  private static void appendIndexRanges(
      RoaringBitmap32 index, long offset, List<long[]> groups, List<long[]> selected) {
    // The released raw reader intersects physical index hits with its format selection.
    var positions = index.iterator();
    long next = nextIndexPosition(positions, offset);
    for (var group : groups) {
      while (next < group[0]) next = nextIndexPosition(positions, offset);
      while (next <= group[1]) {
        long first = next;
        long last;
        do {
          last = next;
          next = nextIndexPosition(positions, offset);
        } while (next == last + 1 && next <= group[1]);
        selected.add(new long[] {first, last});
      }
    }
  }

  private static long nextIndexPosition(Iterator<Integer> positions, long offset) {
    return positions.hasNext() ? offset + Integer.toUnsignedLong(positions.next()) : Long.MAX_VALUE;
  }

  private static boolean appendParquetRanges(
      FileRecordReader<?> rows, long rowCount, long fileOffset, List<long[]> selection)
      throws ReflectiveOperationException, IOException {
    var delegate = field(rows.getClass(), rows, "reader");
    if (!(delegate instanceof ParquetFileReader)) return false;
    var reader = (ParquetFileReader) delegate;
    boolean pagePruning = reader.getFilteredRecordCount() < reader.getRecordCount();
    var retained = new IdentityHashMap<BlockMetaData, Integer>();
    for (int i = 0; i < reader.getRowGroups().size(); i++) {
      retained.put(reader.getRowGroups().get(i), i);
    }

    // The private accessor returns the exact page selection used by the released vectorized
    // reader.
    var rowRanges = ParquetFileReader.class.getDeclaredMethod("getRowRanges", int.class);
    if (pagePruning && !rowRanges.trySetAccessible()) return false;
    long offset = fileOffset;
    for (var block : reader.getFooter().getBlocks()) {
      var index = retained.remove(block);
      if (index != null && block.getRowCount() > 0) {
        if (pagePruning) {
          var ranges = (RowRanges) rowRanges.invoke(reader, index);
          for (var range : ranges.getRanges()) {
            selection.add(new long[] {offset + range.from, offset + range.to});
          }
        } else {
          selection.add(new long[] {offset, offset + block.getRowCount() - 1});
        }
      }
      offset += block.getRowCount();
    }
    return retained.isEmpty() && offset - fileOffset == rowCount;
  }

  private static boolean appendOrcRanges(
      FileRecordReader<?> rows,
      long rowCount,
      long fileOffset,
      boolean hasDeletes,
      Selection selection)
      throws ReflectiveOperationException, IOException {
    Object delegate = field(rows.getClass(), rows, "orcReader");
    if (!(delegate instanceof RecordReaderImpl)) {
      delegate = field(delegate.getClass(), delegate, "recordReader");
    }
    if (!(delegate instanceof RecordReaderImpl)) return false;
    var reader = (RecordReaderImpl) delegate;
    var type = RecordReaderImpl.class;
    // Only row-group pruning can be represented by metadata ranges.
    if (field(type, reader, "startReadPhase") != ReadPhase.ALL
        || (long) field(type, reader, "firstRow") != 0L) return false;
    var sarg = (RecordReaderImpl.SargApplier) field(type, reader, "sargApp");
    long stride = (long) field(type, reader, "rowIndexStride");
    if (sarg != null && stride <= 0) return false;
    var columns = (boolean[]) field(type, reader, "fileIncluded");
    var filterColumns = (boolean[]) field(type, reader, "rowIndexColsToRead");
    boolean skipBloomFilters = (boolean) field(type, reader, "skipBloomFilters");
    var stripes = (List<?>) field(type, reader, "stripes");
    long offset = 0;
    for (int index = 0; index < stripes.size(); index++) {
      var stripe = (StripeInformation) stripes.get(index);
      var groups =
          sarg == null
              ? null
              : PaimonVersion.orcRowGroups(
                  reader,
                  sarg,
                  stripe,
                  reader.readRowIndex(index, columns, filterColumns),
                  skipBloomFilters,
                  offset);
      long count = stripe.getNumberOfRows();
      if (groups == null) {
        if (count > 0)
          selection.ranges.add(new long[] {fileOffset + offset, fileOffset + offset + count - 1});
        if (hasDeletes && !requireOrcBatch(selection, count)) return false;
      } else if (groups.length > 0) {
        if (groups.length != (count + stride - 1) / stride) return false;
        long run = 0;
        for (int group = 0; group < groups.length; group++) {
          if (groups[group]) {
            long first = group * stride;
            long last = Math.min(first + stride, count);
            selection.ranges.add(
                new long[] {fileOffset + offset + first, fileOffset + offset + last - 1});
            run += last - first;
          } else {
            if (!requireOrcBatch(selection, run)) return false;
            run = 0;
          }
        }
        if (hasDeletes && !requireOrcBatch(selection, count)) return false;
      }
      offset += count;
    }
    return offset == rowCount;
  }

  private static boolean requireOrcBatch(Selection selection, long rows) {
    // Released orc-rust advances to the next selector only after consuming the whole run.
    // With a deletion vector there can be a hole anywhere in the stripe.
    if (rows > Integer.MAX_VALUE) return false;
    selection.orcBatchRows = Math.max(selection.orcBatchRows, (int) rows);
    return true;
  }

  static Object field(Class<?> type, Object target, String name)
      throws ReflectiveOperationException {
    var field = type.getDeclaredField(name);
    if (!field.trySetAccessible()) throw new IllegalAccessException(name);
    return field.get(target);
  }
}
