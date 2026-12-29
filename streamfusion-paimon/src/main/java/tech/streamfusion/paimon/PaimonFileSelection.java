package tech.streamfusion.paimon;

import java.io.IOException;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.FileRecordReader;
import org.apache.paimon.shade.org.apache.orc.StripeInformation;
import org.apache.paimon.shade.org.apache.orc.impl.RecordReaderImpl;
import org.apache.paimon.shade.org.apache.orc.impl.reader.tree.TypeReader.ReadPhase;
import org.apache.paimon.shade.org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.paimon.shade.org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.paimon.shade.org.apache.parquet.internal.filter2.columnindex.RowRanges;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.ReadBuilderImpl;
import org.apache.paimon.types.RowType;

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

  static PaimonFileSelection capture(FileStoreTable table, ReadBuilder read) {
    if (read.getClass() != ReadBuilderImpl.class
        || !table.primaryKeys().isEmpty()
        || !supportedFormat(table.coreOptions().fileFormatString())
        || PaimonVersion.requiresReleasedSplitRead(table)
        || read.readType().getFields().stream().anyMatch(f -> !isFlat(f.type()))
        || enabled(table, "row-tracking.enabled")
        || enabled(table, "data-evolution.enabled")
        || enabled(table, "scan.ignore-corrupt-files")
        || enabled(table, "scan.ignore-lost-files")) return null;

    try {
      // Keep the captured predicate and projection, including Flink's source abilities.
      var field = ReadBuilderImpl.class.getDeclaredField("filter");
      if (!field.trySetAccessible()) return null;
      var filter = (Predicate) field.get(read);
      if (filter == null || hasReaderSelection(read)) return null;
      if (table.partitionKeys().containsAll(read.readType().getFieldNames())) return null;
      return new PaimonFileSelection(table, read.readType(), PredicateBuilder.splitAnd(filter));
    } catch (ReflectiveOperationException incompatible) {
      return null;
    }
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

  List<long[]> ranges(DataSplit split) throws IOException {
    if (split.deletionFiles().isPresent()
        || split.dataFiles().stream()
            .anyMatch(
                file ->
                    !supportedFormat(file.fileFormat())
                        || file.embeddedIndex() != null
                        || !file.extraFiles().isEmpty())) return null;

    var selection = new ArrayList<long[]>();
    long fileOffset = 0;
    for (var file : split.dataFiles()) {
      if (!appendRanges(split, file, fileOffset, selection)) return null;
      fileOffset += file.rowCount();
    }
    return selection;
  }

  private boolean appendRanges(
      DataSplit split, DataFileMeta file, long fileOffset, List<long[]> selection)
      throws IOException {
    try (var rows = PaimonVersion.metadataReader(table, split, file, projection, filters)) {
      return file.fileFormat().equals("orc")
          ? appendOrcRanges(rows, file.rowCount(), fileOffset, selection)
          : appendParquetRanges(rows, file.rowCount(), fileOffset, selection);
    } catch (ReflectiveOperationException incompatible) {
      return false;
    }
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
      FileRecordReader<?> rows, long rowCount, long fileOffset, List<long[]> selection)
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
    if (sarg == null) {
      if (rowCount > 0) selection.add(new long[] {fileOffset, fileOffset + rowCount - 1});
      return true;
    }
    long stride = (long) field(type, reader, "rowIndexStride");
    if (stride <= 0) return false;
    var columns = (boolean[]) field(type, reader, "fileIncluded");
    var filterColumns = (boolean[]) field(type, reader, "rowIndexColsToRead");
    boolean skipBloomFilters = (boolean) field(type, reader, "skipBloomFilters");
    var stripes = (List<?>) field(type, reader, "stripes");
    long offset = 0;
    for (int index = 0; index < stripes.size(); index++) {
      var stripe = (StripeInformation) stripes.get(index);
      var groups =
          PaimonVersion.orcRowGroups(
              reader,
              sarg,
              stripe,
              reader.readRowIndex(index, columns, filterColumns),
              skipBloomFilters,
              offset);
      long count = stripe.getNumberOfRows();
      if (groups == null) {
        if (count > 0)
          selection.add(new long[] {fileOffset + offset, fileOffset + offset + count - 1});
      } else if (groups.length > 0) {
        if (groups.length != (count + stride - 1) / stride) return false;
        for (int group = 0; group < groups.length; group++) {
          if (groups[group]) {
            long first = group * stride;
            selection.add(
                new long[] {
                  fileOffset + offset + first,
                  fileOffset + offset + Math.min(first + stride, count) - 1
                });
          }
        }
      }
      offset += count;
    }
    return offset == rowCount;
  }

  private static Object field(Class<?> type, Object target, String name)
      throws ReflectiveOperationException {
    var field = type.getDeclaredField(name);
    if (!field.trySetAccessible()) throw new IllegalAccessException(name);
    return field.get(target);
  }
}
