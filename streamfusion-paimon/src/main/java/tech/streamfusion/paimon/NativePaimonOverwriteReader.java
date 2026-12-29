package tech.streamfusion.paimon;

import java.io.Closeable;
import java.io.IOException;
import java.util.List;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.predicate.PartitionPredicateVisitor;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.ReadBuilderImpl;
import org.apache.paimon.table.source.Split;
import tech.streamfusion.operator.RowDataArrowConverter;

/** Decodes both images of a primary-key overwrite in the released before-then-after order. */
final class NativePaimonOverwriteReader implements Closeable {
  private NativePaimonSnapshotReader before;
  private final NativePaimonSnapshotReader after;

  private NativePaimonOverwriteReader(
      NativePaimonSnapshotReader before, NativePaimonSnapshotReader after) {
    this.before = before;
    this.after = after;
  }

  static boolean unfiltered(ReadBuilder read) {
    return keepsStockOffsets(read, List.of());
  }

  static boolean keepsStockOffsets(ReadBuilder read, List<String> partitions) {
    if (read.getClass() != ReadBuilderImpl.class) return false;
    try {
      var filter = ReadBuilderImpl.class.getDeclaredField("filter");
      if (!filter.trySetAccessible()) return false;
      var predicate = (Predicate) filter.get(read);
      return predicate == null || predicate.visit(new PartitionPredicateVisitor(partitions));
    } catch (ReflectiveOperationException incompatible) {
      return false;
    }
  }

  static NativePaimonOverwriteReader create(
      FileStoreTable table, Split split, RowType output, int batchRows) throws IOException {
    var images = PaimonVersion.overwriteImages(table, split);
    if (images.isEmpty()) return null;
    var before = images.get(0);
    var after = images.get(1);
    var beforeReader =
        before.dataFiles().isEmpty()
            ? null
            : NativePaimonSnapshotReader.create(table, before, output, batchRows);
    var afterReader =
        after.dataFiles().isEmpty()
            ? null
            : NativePaimonSnapshotReader.create(table, after, output, batchRows);
    if ((!before.dataFiles().isEmpty() && beforeReader == null)
        || (!after.dataFiles().isEmpty() && afterReader == null)) return null;
    return new NativePaimonOverwriteReader(beforeReader, afterReader);
  }

  static DataSplit image(
      long snapshot, BinaryRow partition, int bucket, String bucketPath, List<DataFileMeta> files) {
    // Each side uses the same primary-key merge and tombstone filtering as a bounded snapshot.
    return DataSplit.builder()
        .withSnapshot(snapshot)
        .withPartition(partition)
        .withBucket(bucket)
        .withBucketPath(bucketPath)
        .withDataFiles(files)
        .isStreaming(false)
        .rawConvertible(false)
        .build();
  }

  VectorSchemaRoot next() throws IOException {
    if (before != null) {
      var batch = before.next();
      if (batch != null) {
        var kinds = (TinyIntVector) batch.getVector(RowDataArrowConverter.ROW_KIND_COLUMN);
        for (int row = 0; row < batch.getRowCount(); row++)
          kinds.set(row, RowKind.DELETE.toByteValue());
        return batch;
      }
      before.close();
      before = null;
    }
    return after == null ? null : after.next();
  }

  @Override
  public void close() throws IOException {
    try (var beforeReader = before;
        var afterReader = after) {
      before = null;
    }
  }
}
