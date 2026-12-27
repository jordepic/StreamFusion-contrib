package tech.streamfusion.paimon;

import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.paimon.flink.source.ContinuousFileStoreSource;
import org.apache.paimon.flink.source.FileStoreSourceSplit;
import org.apache.paimon.flink.source.FlinkSource;
import org.apache.paimon.flink.source.StaticFileStoreSource;
import org.apache.paimon.flink.source.PendingSplitsCheckpoint;
import org.apache.paimon.flink.utils.TableScanUtils;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.ReadBuilder;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.TaskOffHeapMemory;
import tech.streamfusion.operator.WatermarkExpression;

/** Paimon's bounded or continuous enumeration and state with an Arrow-emitting task-side reader. */
public final class NativePaimonSource
    implements Source<ArrowBatch, FileStoreSourceSplit, PendingSplitsCheckpoint> {
  private static final long serialVersionUID = 1L;
  private final FileStoreTable table;
  private final ReadBuilder read;
  private final Source<?, FileStoreSourceSplit, PendingSplitsCheckpoint> delegate;
  private final boolean boundedBatch;
  private final int batchRows;
  private final int rowtimeIndex;
  private final WatermarkExpression watermarkExpression;

  public NativePaimonSource(
      FileStoreTable table, int[] projection, int batchRows, int rowtimeIndex) {
    this(table, projection, batchRows, rowtimeIndex, WatermarkExpression.rowtime(rowtimeIndex));
  }

  public NativePaimonSource(
      FileStoreTable table,
      int[] projection,
      int batchRows,
      int rowtimeIndex,
      WatermarkExpression watermarkExpression) {
    this(table, projection, batchRows, rowtimeIndex, watermarkExpression, null);
  }

  public NativePaimonSource(
      FileStoreTable table,
      int[] projection,
      int batchRows,
      int rowtimeIndex,
      WatermarkExpression watermarkExpression,
      Predicate partitionPredicate) {
    this(table, projection, batchRows, rowtimeIndex, watermarkExpression, partitionPredicate, null);
  }

  public static NativePaimonSource bounded(
      FileStoreTable table,
      int[] projection,
      int batchRows,
      Source<?, FileStoreSourceSplit, PendingSplitsCheckpoint> delegate) {
    if (delegate.getBoundedness() != Boundedness.BOUNDED)
      throw new IllegalArgumentException("A bounded Paimon source delegate is required");
    return new NativePaimonSource(table, projection, batchRows, -1, null, null, delegate);
  }

  public static NativePaimonSource fromCheckpoint(
      FileStoreTable table,
      Source<?, ?, ?> released,
      java.util.List<String> columns,
      int batchRows,
      int rowtimeIndex,
      WatermarkExpression watermarkExpression) {
    try {
      if (released
          .getClass()
          .getName()
          .equals("org.apache.paimon.flink.source.PaimonDataStreamSource")) {
        var sourceField = released.getClass().getDeclaredField("source");
        sourceField.setAccessible(true);
        released = (Source<?, ?, ?>) sourceField.get(released);
      }
      if (released.getClass() != ContinuousFileStoreSource.class
          && released.getClass() != StaticFileStoreSource.class) return null;
      var readField = FlinkSource.class.getDeclaredField("readBuilder");
      var projectionField = FlinkSource.class.getDeclaredField("rowData");
      var limitField = FlinkSource.class.getDeclaredField("limit");
      readField.setAccessible(true);
      projectionField.setAccessible(true);
      limitField.setAccessible(true);
      if (projectionField.get(released) != null || limitField.get(released) != null) return null;
      var read = (ReadBuilder) readField.get(released);
      if (!read.readType().getFieldNames().equals(columns)) return null;
      return new NativePaimonSource(
          table, read, batchRows, rowtimeIndex, watermarkExpression, (FlinkSource) released);
    } catch (ReflectiveOperationException incompatible) {
      throw new IllegalStateException(
          "Cannot read the released Paimon source projection", incompatible);
    }
  }

  private NativePaimonSource(
      FileStoreTable table,
      int[] projection,
      int batchRows,
      int rowtimeIndex,
      WatermarkExpression watermarkExpression,
      Predicate partitionPredicate,
      Source<?, FileStoreSourceSplit, PendingSplitsCheckpoint> delegate) {
    this(
        table,
        projectedRead(table, projection, partitionPredicate, delegate == null),
        batchRows,
        rowtimeIndex,
        watermarkExpression,
        delegate);
  }

  private static ReadBuilder projectedRead(
      FileStoreTable table, int[] projection, Predicate partitionPredicate, boolean streaming) {
    if (streaming) TableScanUtils.streamingReadingValidate(table);
    var read = table.newReadBuilder().withProjection(projection).dropStats();
    if (partitionPredicate != null) read.withFilter(partitionPredicate);
    return read;
  }

  private NativePaimonSource(
      FileStoreTable table,
      ReadBuilder read,
      int batchRows,
      int rowtimeIndex,
      WatermarkExpression watermarkExpression,
      Source<?, FileStoreSourceSplit, PendingSplitsCheckpoint> delegate) {
    if (batchRows <= 0) {
      throw new IllegalArgumentException("Paimon source batch size must be positive");
    }
    this.table = table;
    this.read = read;
    this.boundedBatch = delegate != null && delegate.getBoundedness() == Boundedness.BOUNDED;
    this.delegate =
        delegate == null ? new ContinuousFileStoreSource(read, table.options(), null) : delegate;
    this.batchRows = batchRows;
    this.rowtimeIndex = rowtimeIndex;
    this.watermarkExpression = watermarkExpression;
  }

  public Source<ArrowBatch, FileStoreSourceSplit, PendingSplitsCheckpoint> withLineage() {
    return PaimonVersion.withSourceLineage(this, table);
  }

  public static String unsupportedTypeReason(FileStoreTable table) {
    return PaimonArrowFields.unsupportedTypeReason(table.rowType());
  }

  @Override
  public Boundedness getBoundedness() {
    return delegate.getBoundedness();
  }

  @Override
  public SourceReader<ArrowBatch, FileStoreSourceSplit> createReader(SourceReaderContext context) {
    TaskOffHeapMemory.initialize(context.getConfiguration());
    TaskOffHeapMemory.registerMetrics(context.metricGroup());
    return new NativePaimonSourceReader(
        table, read, context, batchRows, rowtimeIndex, watermarkExpression, !boundedBatch);
  }

  @Override
  public SplitEnumerator<FileStoreSourceSplit, PendingSplitsCheckpoint> createEnumerator(
      SplitEnumeratorContext<FileStoreSourceSplit> context) throws Exception {
    return delegate.createEnumerator(context);
  }

  @Override
  public SplitEnumerator<FileStoreSourceSplit, PendingSplitsCheckpoint> restoreEnumerator(
      SplitEnumeratorContext<FileStoreSourceSplit> context, PendingSplitsCheckpoint checkpoint)
      throws Exception {
    return delegate.restoreEnumerator(context, checkpoint);
  }

  @Override
  public SimpleVersionedSerializer<FileStoreSourceSplit> getSplitSerializer() {
    return delegate.getSplitSerializer();
  }

  @Override
  public SimpleVersionedSerializer<PendingSplitsCheckpoint> getEnumeratorCheckpointSerializer() {
    return delegate.getEnumeratorCheckpointSerializer();
  }
}
