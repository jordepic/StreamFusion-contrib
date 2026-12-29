package tech.streamfusion.paimon;

import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.table.types.logical.RowType;
import org.apache.paimon.flink.LogicalTypeConversion;
import org.apache.paimon.flink.NestedProjectedRowData;
import org.apache.paimon.flink.source.ContinuousFileStoreSource;
import org.apache.paimon.flink.source.FileStoreSourceSplit;
import org.apache.paimon.flink.source.FlinkSource;
import org.apache.paimon.flink.source.PendingSplitsCheckpoint;
import org.apache.paimon.flink.source.StaticFileStoreSource;
import org.apache.paimon.flink.source.align.AlignedContinuousFileStoreSource;
import org.apache.paimon.flink.utils.TableScanUtils;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.system.AuditLogTable;
import org.apache.paimon.table.system.BinlogTable;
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
  private int[][] projectionPaths;
  private RowType projectedType;
  private Long limit;
  private ReadMode readMode = ReadMode.DATA;

  public enum ReadMode {
    DATA,
    AUDIT_LOG,
    BINLOG;

    public static ReadMode of(Table table) {
      if (table.getClass() == BinlogTable.class) return BINLOG;
      if (table.getClass() == AuditLogTable.class) return AUDIT_LOG;
      return DATA;
    }

    org.apache.paimon.types.RowType rowType(FileStoreTable table) {
      if (this == BINLOG) return new BinlogTable(table).rowType();
      if (this == AUDIT_LOG) return new AuditLogTable(table).rowType();
      return table.rowType();
    }

    RowType fileProjection(RowType output) {
      if (this != BINLOG) return output;
      var fields =
          output.getFields().stream()
              .map(
                  f ->
                      f.getType() instanceof org.apache.flink.table.types.logical.ArrayType
                          ? new RowType.RowField(
                              f.getName(),
                              ((org.apache.flink.table.types.logical.ArrayType) f.getType())
                                  .getElementType())
                          : f)
              .collect(java.util.stream.Collectors.toList());
      return new RowType(output.isNullable(), fields);
    }
  }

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

  public static Source<ArrowBatch, ?, ?> capture(
      FileStoreTable table,
      Source<?, ?, ?> released,
      RowType output,
      int batchRows,
      int rowtimeIndex,
      WatermarkExpression watermarkExpression,
      ReadMode readMode) {
    if (!"none".equals(table.options().getOrDefault("log.system", "none"))) {
      return PaimonVersion.checkpointLogSource(
          table, released, output, rowtimeIndex, watermarkExpression);
    }
    var source =
        fromCheckpoint(table, released, output, batchRows, rowtimeIndex, watermarkExpression);
    if (source != null) source.readMode = readMode;
    return source;
  }

  public static FileStoreTable checkpointFileTable(Table table) {
    if (table instanceof FileStoreTable) return (FileStoreTable) table;
    if (ReadMode.of(table) == ReadMode.DATA) return null;
    try {
      var field = AuditLogTable.class.getDeclaredField("wrapped");
      if (field.trySetAccessible()) {
        Object wrapped = field.get(table);
        if (wrapped instanceof FileStoreTable) return (FileStoreTable) wrapped;
      }
    } catch (ReflectiveOperationException incompatible) {
      return null;
    }
    return null;
  }

  public String checkpointPredicateFallback() {
    var releasedReason =
        NativePaimonSplitReader.releasedDecoderReason(
            table, LogicalTypeConversion.toLogicalType(read.readType()));
    if (releasedReason != null) return releasedReason;
    var partitions =
        readMode == ReadMode.DATA ? table.partitionKeys() : java.util.List.<String>of();
    var chainReason =
        PaimonVersion.isChainRead(table)
            ? "Paimon uses the released split decoder for unsupported chain merges, branch schemas,"
                + " or split layouts"
            : null;
    if (readMode != ReadMode.DATA && PaimonVersion.appliesReadDefaults(table))
      return "Paimon system tables with read-time defaults use the released split decoder";
    if (NativePaimonOverwriteReader.keepsStockOffsets(read, partitions)) return chainReason;
    var selection =
        readMode == ReadMode.DATA
            ? PaimonFileSelection.capture(table, read)
            : PaimonFileSelection.captureSystem(table, read.newRead(), readMode);
    if (selection == null) {
      if (readMode == ReadMode.DATA
          && Boolean.parseBoolean(table.options().get("data-evolution.enabled"))
          && PaimonFileSelection.metadataOnlyEvolution(read, read.newRead())) {
        return "Paimon uses the released split decoder for unsupported Data Evolution checkpoint"
            + " split selections";
      }
      return "Paimon uses the released split decoder for predicate-pruned checkpoint offsets";
    }
    if (chainReason != null) return chainReason;
    return table.primaryKeys().isEmpty()
        ? null
        : "Paimon uses the released split decoder for unsupported filtered primary-key split"
            + " layouts";
  }

  public static NativePaimonSource fromCheckpoint(
      FileStoreTable table,
      Source<?, ?, ?> released,
      RowType output,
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
          && released.getClass() != StaticFileStoreSource.class
          && released.getClass() != AlignedContinuousFileStoreSource.class) return null;
      var readField = FlinkSource.class.getDeclaredField("readBuilder");
      var projectionField = FlinkSource.class.getDeclaredField("rowData");
      var limitField = FlinkSource.class.getDeclaredField("limit");
      readField.setAccessible(true);
      projectionField.setAccessible(true);
      limitField.setAccessible(true);
      var read = (ReadBuilder) readField.get(released);
      var readType = (RowType) LogicalTypeConversion.toLogicalType(read.readType());
      var projection = (NestedProjectedRowData) projectionField.get(released);
      var source =
          new NativePaimonSource(
              table, read, batchRows, rowtimeIndex, watermarkExpression, (FlinkSource) released);
      source.limit = (Long) limitField.get(released);
      if (projection == null) {
        return readType.getFieldNames().equals(output.getFieldNames())
                && matchesProjection(readType, output, null)
            ? source
            : null;
      }
      int[][] paths = projection.getProjectedFields();
      if (!matchesProjection(readType, output, paths)) return null;
      source.projectionPaths = paths;
      source.projectedType = output;
      return source;
    } catch (ReflectiveOperationException incompatible) {
      throw new IllegalStateException(
          "Cannot read the released Paimon source projection", incompatible);
    }
  }

  static boolean matchesProjection(RowType input, RowType output, int[][] paths) {
    if ((paths == null ? input.getFieldCount() : paths.length) != output.getFieldCount())
      return false;
    for (int i = 0; i < output.getFieldCount(); i++) {
      org.apache.flink.table.types.logical.LogicalType type = input;
      for (int field : paths == null ? new int[] {i} : paths[i]) {
        if (!(type instanceof RowType) || field < 0 || field >= ((RowType) type).getFieldCount())
          return false;
        type = ((RowType) type).getTypeAt(field);
      }
      if (!type.copy(true).equals(output.getTypeAt(i).copy(true))) return false;
    }
    return true;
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
    this.boundedBatch =
        delegate != null
            && delegate.getBoundedness() == Boundedness.BOUNDED
            && !(delegate instanceof ContinuousFileStoreSource);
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

  public static String checkpointUnsupportedTypeReason(FileStoreTable table) {
    return PaimonArrowFields.unsupportedTypeReason(PaimonVersion.checkpointFileType(table), 9);
  }

  @Override
  public Boundedness getBoundedness() {
    return delegate.getBoundedness();
  }

  @Override
  public SourceReader<ArrowBatch, FileStoreSourceSplit> createReader(SourceReaderContext context) {
    TaskOffHeapMemory.initialize(context.getConfiguration());
    TaskOffHeapMemory.registerMetrics(context.metricGroup());
    if (delegate instanceof AlignedContinuousFileStoreSource) {
      return new NativePaimonAlignedSourceReader(
          table,
          read,
          context,
          batchRows,
          rowtimeIndex,
          watermarkExpression,
          !boundedBatch,
          readMode,
          projectionPaths,
          projectedType,
          limit);
    }
    return new NativePaimonSourceReader(
        table,
        read,
        context,
        batchRows,
        rowtimeIndex,
        watermarkExpression,
        !boundedBatch,
        readMode,
        projectionPaths,
        projectedType,
        limit);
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
