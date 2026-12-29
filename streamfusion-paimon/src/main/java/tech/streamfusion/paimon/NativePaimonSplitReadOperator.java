package tech.streamfusion.paimon;

import java.util.List;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.SimpleOperatorFactory;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.types.logical.RowType;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.flink.LogicalTypeConversion;
import org.apache.paimon.flink.NestedProjectedRowData;
import org.apache.paimon.flink.source.FileStoreSourceSplit;
import org.apache.paimon.flink.source.metrics.FileStoreSourceReaderMetrics;
import org.apache.paimon.flink.source.operator.ReadOperator;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.utils.SerializableSupplier;
import tech.streamfusion.compat.FlinkStreamOperator;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.NativeAllocator;
import tech.streamfusion.operator.NativeResources;

/** Decodes the splits from a captured Paimon monitor at its existing reader vertex. */
public final class NativePaimonSplitReadOperator extends FlinkStreamOperator<ArrowBatch>
    implements OneInputStreamOperator<Split, ArrowBatch> {
  private static final long serialVersionUID = 1L;
  private final FileStoreTable table;
  private final SerializableSupplier<TableRead> read;
  private final org.apache.paimon.types.RowType physicalType;
  private final RowType outputType;
  private final int[][] paths;
  private final Long limit;
  private final NativePaimonSource.ReadMode readMode;
  private final boolean nativePredicateRead;
  private transient IOManager io;
  private transient NativePaimonSplitReader reader;

  private NativePaimonSplitReadOperator(
      FileStoreTable table,
      SerializableSupplier<TableRead> read,
      org.apache.paimon.types.RowType physicalType,
      RowType outputType,
      int[][] paths,
      Long limit,
      NativePaimonSource.ReadMode readMode,
      boolean nativePredicateRead) {
    this.table = table;
    this.read = read;
    this.physicalType = physicalType;
    this.outputType = outputType;
    this.paths = paths;
    this.limit = limit;
    this.readMode = readMode;
    this.nativePredicateRead = nativePredicateRead;
  }

  @SuppressWarnings("unchecked")
  public static NativePaimonSplitReadOperator fromCheckpoint(
      OneInputTransformation<?, ?> released,
      FileStoreTable table,
      RowType output,
      NativePaimonSource.ReadMode readMode,
      boolean nativePredicateRead) {
    if (!(released.getOperatorFactory() instanceof SimpleOperatorFactory)) return null;
    var stock = ((SimpleOperatorFactory<?>) released.getOperatorFactory()).getOperator();
    if (stock.getClass() != ReadOperator.class) return null;
    try {
      SerializableSupplier<TableRead> supplier;
      org.apache.paimon.types.RowType readType;
      Long limit = null;
      var legacy =
          java.util.Arrays.stream(ReadOperator.class.getDeclaredFields())
              .anyMatch(field -> field.getName().equals("readBuilder"));
      if (legacy) {
        var builder = (ReadBuilder) field(stock, "readBuilder");
        supplier = builder::newRead;
        readType = builder.readType();
      } else {
        limit = (Long) field(stock, "limit");
        supplier = (SerializableSupplier<TableRead>) field(stock, "readSupplier");
        readType = (org.apache.paimon.types.RowType) field(stock, "readType");
      }
      if (readType == null) return null;
      var projection = (NestedProjectedRowData) field(stock, "nestedProjectedRowData");
      var paths = projection == null ? null : projection.getProjectedFields();
      var physical = (RowType) LogicalTypeConversion.toLogicalType(readType);
      if (!NativePaimonSource.matchesProjection(physical, output, paths)) return null;
      return new NativePaimonSplitReadOperator(
          table, supplier, readType, output, paths, limit, readMode, nativePredicateRead);
    } catch (ReflectiveOperationException incompatible) {
      throw new IllegalArgumentException(
          "Cannot bind the released Paimon split reader", incompatible);
    }
  }

  private static Object field(Object receiver, String name) throws ReflectiveOperationException {
    var field = ReadOperator.class.getDeclaredField(name);
    field.setAccessible(true);
    return field.get(receiver);
  }

  public String checkpointDecoderFallback() {
    return NativePaimonSplitReader.releasedDecoderReason(
        table, LogicalTypeConversion.toLogicalType(physicalType));
  }

  @Override
  public void open() throws Exception {
    super.open();
    NativeAllocator.initializeFor(this);
    io =
        IOManager.create(
            getContainingTask().getEnvironment().getIOManager().getSpillingDirectoriesPaths());
    reader =
        new NativePaimonSplitReader(
                table, physicalType, read.get().withIOManager(io), 4096, -1, null)
            .withSystemRead(readMode, nativePredicateRead)
            .withProjection(paths, outputType)
            .withLimit(limit)
            .withMetrics(new FileStoreSourceReaderMetrics(getMetricGroup()))
            .withExecutionCounters(
                getMetricGroup().counter("nativePaimonSourceRows"),
                getMetricGroup().counter("paimonSourceFallbackRows"));
  }

  @Override
  public void processElement(StreamRecord<Split> element) throws Exception {
    reader.handleSplitsChanges(
        new SplitsAddition<>(
            List.of(new FileStoreSourceSplit("monitor-split", element.getValue()))));
    while (true) {
      var records = reader.fetch();
      try {
        if (!records.finishedSplits().isEmpty()) return;
        if (records.nextSplit() == null) continue;
        var record = records.nextRecordFromSplit();
        try {
          output.collect(new StreamRecord<>(record.batch()));
        } catch (Exception | Error failure) {
          record.discardUnclaimed();
          throw failure;
        }
      } finally {
        records.recycle();
      }
    }
  }

  @Override
  public void close() throws Exception {
    NativeResources.closeAll(reader, io, super::close);
  }
}
