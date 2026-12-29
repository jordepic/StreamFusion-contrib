package tech.streamfusion.paimon;

import java.io.IOException;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.shade.org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.paimon.shade.org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.paimon.shade.org.apache.parquet.internal.filter2.columnindex.RowRanges;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.ReadBuilderImpl;
import org.apache.paimon.types.RowType;

/** Uses the released Parquet reader's metadata selection before native payload decoding. */
final class PaimonParquetSelection {
  private final FileStoreTable table;
  private final RowType projection;
  private final List<Predicate> filters;

  private PaimonParquetSelection(
      FileStoreTable table, RowType projection, List<Predicate> filters) {
    this.table = table;
    this.projection = projection;
    this.filters = filters;
  }

  static PaimonParquetSelection capture(FileStoreTable table, ReadBuilder read) {
    if (read.getClass() != ReadBuilderImpl.class
        || !table.primaryKeys().isEmpty()
        || !"parquet".equals(table.coreOptions().fileFormatString())
        || !PaimonCodecs.available("parquet")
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
      return new PaimonParquetSelection(table, read.readType(), PredicateBuilder.splitAnd(filter));
    } catch (ReflectiveOperationException incompatible) {
      return null;
    }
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
                    !"parquet".equals(file.fileFormat())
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
    try (var rows = PaimonVersion.parquetMetadataReader(table, split, file, projection, filters)) {
      var field = rows.getClass().getDeclaredField("reader");
      if (!field.trySetAccessible() || !(field.get(rows) instanceof ParquetFileReader))
        return false;
      var reader = (ParquetFileReader) field.get(rows);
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
      return retained.isEmpty() && offset - fileOffset == file.rowCount();
    } catch (ReflectiveOperationException incompatible) {
      return false;
    }
  }
}
