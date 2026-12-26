package tech.streamfusion.compat;

import java.util.List;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.streaming.api.graph.StreamConfig;
import org.apache.flink.streaming.api.operators.Output;
import org.apache.flink.streaming.api.operators.StreamSource;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.tasks.OperatorChain;
import org.apache.flink.streaming.runtime.tasks.StreamTask;
import org.apache.flink.table.data.RowData;

/** Leaves legacy source functions and their checkpoint lock inside the original source task. */
final class HandoffLegacySource extends StreamSource<RowData, SourceFunction<RowData>> {
  private final List<FlinkStreamOperator<?>> stages;

  @SuppressWarnings("unchecked")
  HandoffLegacySource(StreamSource<?, ?> stock, List<FlinkStreamOperator<?>> stages) {
    super((SourceFunction<RowData>) stock.getUserFunction(), stock.emitsProgressiveWatermarks());
    this.stages = List.copyOf(stages);
    setChainingStrategy(stock.getChainingStrategy());
  }

  @Override
  @SuppressWarnings("unchecked")
  public void setup(
      StreamTask<?, ?> task, StreamConfig config, Output<StreamRecord<RowData>> output) {
    super.setup(
        task, config, HandoffOutput.bind(stages, task, config, getProcessingTimeService(), output));
  }

  @Override
  public void run(
      Object lock, Output<StreamRecord<RowData>> output, OperatorChain<?, ?> operatorChain)
      throws Exception {
    super.run(lock, output, operatorChain);
    synchronized (lock) {
      if (!isCanceledOrStopped()) HandoffOutput.finish(stages);
    }
  }

  @Override
  public void open() throws Exception {
    HandoffOutput.open(stages);
    super.open();
  }

  @Override
  public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
    HandoffOutput.checkpoint(stages, checkpointId);
    super.prepareSnapshotPreBarrier(checkpointId);
  }

  @Override
  public void close() throws Exception {
    try {
      super.close();
    } finally {
      HandoffOutput.close(stages);
    }
  }
}
