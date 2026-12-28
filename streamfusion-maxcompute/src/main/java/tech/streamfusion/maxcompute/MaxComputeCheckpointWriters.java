package tech.streamfusion.maxcompute;

import flink.connector.odps.com.aliyun.odps.table.TableIdentifier;
import java.io.IOException;
import java.util.List;
import java.util.Set;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.odps.sink.common.OdpsWriteOperatorFactory;
import org.apache.flink.odps.sink.common.OdpsWriteOperatorFactory.OdpsWriteOperatorFactoryBuilder;
import org.apache.flink.odps.sink.common.WriteOperationType;
import org.apache.flink.odps.sink.datastream.MaxComputeSink;
import org.apache.flink.odps.sink.datastream.RowDataArrowWriterFactory;
import org.apache.flink.odps.table.OdpsOptions;
import org.apache.flink.odps.util.OdpsConf;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;
import org.apache.flink.streaming.runtime.operators.sink.SinkWriterOperatorFactory;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.NativeAllocator;
import tech.streamfusion.operator.RowDataArrowConverter;
import tech.streamfusion.planner.NativePlannerExtension.CheckpointWriter;

/** Installs native writers without changing the released coordinator or partition routes. */
public final class MaxComputeCheckpointWriters {
  private MaxComputeCheckpointWriters() {}

  public static CheckpointWriter adapt(
      StreamOperatorFactory<?> released,
      boolean enabled,
      java.util.function.Predicate<RowType> admitted,
      java.util.function.Consumer<String> fallback) {
    if (released.getClass() == OdpsWriteOperatorFactory.class) {
      if (!enabled) {
        fallback.accept("native MaxCompute sink execution is disabled");
        return null;
      }
      var builder = (OdpsWriteOperatorFactoryBuilder) field(released, "builder");
      if (!admitted.test(builder.getRowType())
          || !RowDataArrowConverter.supports(builder.getRowType())) {
        fallback.accept("unsupported MaxCompute Tunnel writer schema");
        return null;
      }
      if (builder.getWriteOperationType() == WriteOperationType.UPSERT) {
        return new CheckpointWriter(
            supportsTunnelPartitions(builder)
                ? MaxComputeTunnelArrowWriter.checkpointFactory(builder)
                : MaxComputeTunnelArrowWriter.checkpointRecordFactory(builder),
            "NativeMaxComputeTunnelUpsert",
            true);
      }
      if (builder.getWriteOperationType() != WriteOperationType.INSERT) {
        fallback.accept(
            "unsupported MaxCompute Tunnel operation " + builder.getWriteOperationType());
        return null;
      }
      boolean recordWriter =
          builder.getConf().get(OdpsOptions.INSERT_STREAMING_TUNNEL_ENABLE)
              || !supportsTunnelPartitions(builder)
              || !builder
                  .getConf()
                  .getOptional(OdpsOptions.INSERT_ARROW_WRITER_ENABLE)
                  .orElseGet(
                      () ->
                          builder
                              .getConf()
                              .get(OdpsOptions.INSERT_WRITER_BUFFER_SIZE)
                              .equals(OdpsOptions.INSERT_WRITER_BUFFER_SIZE.defaultValue()));
      return new CheckpointWriter(
          recordWriter
              ? MaxComputeTunnelArrowWriter.checkpointRecordFactory(builder)
              : MaxComputeTunnelArrowWriter.checkpointFactory(builder),
          recordWriter ? "NativeMaxComputeTunnelRecordWriter" : "NativeMaxComputeTunnelWriter",
          true);
    }
    if (!(released instanceof SinkWriterOperatorFactory)) return null;
    var sink = ((SinkWriterOperatorFactory<?, ?>) released).getSink();
    if (sink.getClass() != MaxComputeSink.class) return null;
    if (!enabled) {
      fallback.accept("native MaxCompute sink execution is disabled");
      return null;
    }
    if (!(field(sink, "arrowWriterFactory") instanceof RowDataArrowWriterFactory)) {
      fallback.accept("unsupported MaxCompute Storage writer");
      return null;
    }
    var type = (RowType) field(sink, "rowType");
    if (type == null || !admitted.test(type) || !RowDataArrowConverter.supports(type)) {
      fallback.accept("unsupported MaxCompute Storage writer schema");
      return null;
    }
    var writer =
        new MaxComputeArrowSink(
            (OdpsConf) field(sink, "odpsConf"),
            (Configuration) field(sink, "config"),
            (TableIdentifier) field(sink, "identifier"),
            (String) field(sink, "staticPartition"),
            type,
            Set.of());
    return new CheckpointWriter(
        new SinkWriterOperatorFactory<>(new StorageInput(writer, type)),
        "MaxComputeArrowSink",
        true);
  }

  private static boolean supportsTunnelPartitions(OdpsWriteOperatorFactoryBuilder builder) {
    if (!builder.isDynamicPartition()) return true;
    String partition = builder.getPartition();
    var fixed = partition == null || partition.isEmpty()
        ? Set.<String>of()
        : new flink.connector.odps.com.aliyun.odps.PartitionSpec(partition).keys();
    var dynamic = builder.getDataSchema().getPartitionKeys().stream()
        .filter(name -> !fixed.contains(name)).collect(java.util.stream.Collectors.toList());
    return MaxComputeTunnelPartitions.supports(builder.getRowType(), dynamic);
  }

  private static Object field(Object owner, String name) {
    try {
      var field = owner.getClass().getDeclaredField(name);
      field.setAccessible(true);
      return field.get(owner);
    } catch (ReflectiveOperationException incompatible) {
      throw new IllegalArgumentException(
          "Cannot bind released MaxCompute writer field " + name, incompatible);
    }
  }

  /** The released Storage writer has only a barrier flush, so its wrapper needs no state codec. */
  private static final class StorageInput implements Sink<Object> {
    private final MaxComputeArrowSink sink;
    private final RowType type;

    StorageInput(MaxComputeArrowSink sink, RowType type) {
      this.sink = sink;
      this.type = type;
    }

    @Override
    public SinkWriter<Object> createWriter(InitContext context) throws IOException {
      var writer = sink.createWriter(context);
      return new SinkWriter<>() {
        @Override
        public void write(Object value, Context context) throws IOException, InterruptedException {
          var batch =
              value instanceof ArrowBatch
                  ? (ArrowBatch) value
                  : new ArrowBatch(
                      RowDataArrowConverter.write(
                          List.of((RowData) value), type, NativeAllocator.SHARED, true));
          writer.write(batch, context);
        }

        @Override
        public void flush(boolean endOfInput) throws IOException, InterruptedException {
          writer.flush(endOfInput);
        }

        @Override
        public void close() throws Exception {
          writer.close();
        }
      };
    }
  }
}
