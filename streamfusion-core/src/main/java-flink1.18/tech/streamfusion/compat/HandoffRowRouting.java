package tech.streamfusion.compat;

import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.runtime.io.network.api.writer.SubtaskStateMapper;
import org.apache.flink.runtime.plugable.SerializationDelegate;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.partitioner.ConfigurableStreamPartitioner;
import org.apache.flink.streaming.runtime.partitioner.StreamPartitioner;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;
import tech.streamfusion.arrow.ArrowConversion;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.ColumnarRecordMetrics;
import tech.streamfusion.operator.RowDataArrowConverter;

/** Applies a sink's released row routing to Arrow slices on the existing network edge. */
final class HandoffRowRouting extends FlinkStreamOperator<ArrowBatch>
    implements OneInputStreamOperator<ArrowBatch, ArrowBatch> {
  private final RowType type;
  private final StreamPartitioner<RowData> stock;
  private transient SerializationDelegate<StreamRecord<RowData>> route;

  @SuppressWarnings("unchecked")
  HandoffRowRouting(RowType type, StreamPartitioner<?> stock) {
    this.type = type;
    this.stock = (StreamPartitioner<RowData>) stock;
  }

  @Override
  public void open() throws Exception {
    super.open();
    var network = ColumnarShuffleOutput.output(this, false);
    var writer = ColumnarShuffleOutput.writer(this, network);
    if (stock instanceof ConfigurableStreamPartitioner)
      ((ConfigurableStreamPartitioner) stock).configure(writer.getNumTargetKeyGroups());
    stock.setup(writer.getNumberOfSubpartitions());
    route = new SerializationDelegate<>(null);
  }

  @Override
  public void processElement(StreamRecord<ArrowBatch> element) {
    try (var root = element.getValue().root()) {
      var rows = ArrowConversion.createArrowReader(root, type);
      var kinds = (TinyIntVector) root.getVector(RowDataArrowConverter.ROW_KIND_COLUMN);
      int start = 0;
      int channel = -1;
      for (int index = 0; index < root.getRowCount(); index++) {
        RowData row = rows.read(index);
        if (kinds != null) row.setRowKind(RowKind.fromByteValue(kinds.get(index)));
        route.setInstance(
            element.hasTimestamp()
                ? new StreamRecord<>(row, element.getTimestamp())
                : new StreamRecord<>(row));
        int next = stock.selectChannel(route);
        if (index > start && next != channel) {
          emit(root, start, index, channel);
          start = index;
        }
        channel = next;
      }
      if (root.getRowCount() > 0) emit(root, start, root.getRowCount(), channel);
    }
  }

  private void emit(VectorSchemaRoot root, int start, int end, int channel) {
    ColumnarRecordMetrics.emitOwned(
        output, getMetricGroup(), root.slice(start, end - start), channel);
  }

  static final class Channels extends StreamPartitioner<ArrowBatch> {
    private final StreamPartitioner<?> stock;

    Channels(StreamPartitioner<?> stock) {
      this.stock = stock;
    }

    @Override
    public int selectChannel(SerializationDelegate<StreamRecord<ArrowBatch>> record) {
      return record.getInstance().getValue().keyGroup();
    }

    @Override
    public StreamPartitioner<ArrowBatch> copy() {
      var copy = new Channels(stock);
      copy.setup(numberOfChannels);
      return copy;
    }

    @Override
    public boolean isPointwise() {
      return stock.isPointwise();
    }

    @Override
    public SubtaskStateMapper getUpstreamSubtaskStateMapper() {
      return stock.getUpstreamSubtaskStateMapper();
    }

    @Override
    public SubtaskStateMapper getDownstreamSubtaskStateMapper() {
      return stock.getDownstreamSubtaskStateMapper();
    }

    @Override
    public String toString() {
      return stock.toString();
    }

    @Override
    public boolean equals(Object other) {
      return super.equals(other) && stock.equals(((Channels) other).stock);
    }

    @Override
    public int hashCode() {
      return java.util.Objects.hash(super.hashCode(), stock);
    }
  }
}
