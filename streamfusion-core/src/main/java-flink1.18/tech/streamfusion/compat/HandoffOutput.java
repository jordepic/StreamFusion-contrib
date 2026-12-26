package tech.streamfusion.compat;

import java.util.List;
import org.apache.flink.streaming.api.graph.StreamConfig;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.Output;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.LatencyMarker;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.tasks.ProcessingTimeService;
import org.apache.flink.streaming.runtime.tasks.StreamTask;
import org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.OutputTag;

/** Runs existing synchronous representation adapters inside a stock operator's task. */
@SuppressWarnings({"rawtypes", "unchecked"})
final class HandoffOutput implements Output<StreamRecord> {
  private final FlinkStreamOperator operator;
  private final OneInputStreamOperator input;
  private final Output<StreamRecord> downstream;

  static Output bind(
      List<FlinkStreamOperator<?>> stages,
      StreamTask<?, ?> task,
      StreamConfig config,
      ProcessingTimeService time,
      Output downstream) {
    Output output = downstream;
    for (int index = stages.size() - 1; index >= 0; index--) {
      var stage = stages.get(index);
      stage.setProcessingTimeService(time);
      stage.setup(task, config, output);
      output = new HandoffOutput(stage, output);
    }
    return output;
  }

  private HandoffOutput(FlinkStreamOperator operator, Output<StreamRecord> downstream) {
    this.operator = operator;
    this.input = (OneInputStreamOperator) operator;
    this.downstream = downstream;
  }

  @Override
  public void collect(StreamRecord record) {
    invoke(() -> input.processElement(record));
  }

  @Override
  public <X> void collect(OutputTag<X> tag, StreamRecord<X> record) {
    downstream.collect(tag, record);
  }

  @Override
  public void emitWatermark(Watermark watermark) {
    invoke(() -> input.processWatermark(watermark));
  }

  @Override
  public void emitWatermarkStatus(WatermarkStatus status) {
    invoke(
        () -> {
          if (operator instanceof BoundedOneInput) ((BoundedOneInput) operator).endInput();
          input.processWatermarkStatus(status);
        });
  }

  @Override
  public void emitLatencyMarker(LatencyMarker marker) {
    invoke(() -> input.processLatencyMarker(marker));
  }

  @Override
  public void close() {}

  static void open(List<FlinkStreamOperator<?>> stages) throws Exception {
    for (int i = stages.size() - 1; i >= 0; i--) stages.get(i).open();
  }

  static void checkpoint(List<FlinkStreamOperator<?>> stages, long id) throws Exception {
    for (var stage : stages) stage.prepareSnapshotPreBarrier(id);
  }

  static void finish(List<FlinkStreamOperator<?>> stages) throws Exception {
    for (var stage : stages) {
      if (stage instanceof BoundedOneInput) ((BoundedOneInput) stage).endInput();
      stage.finish();
    }
  }

  static void close(List<FlinkStreamOperator<?>> stages) throws Exception {
    var closeables = new java.util.ArrayList<AutoCloseable>();
    for (var stage : stages) closeables.add(stage::close);
    org.apache.flink.util.IOUtils.closeAll(closeables);
  }

  static void invoke(org.apache.flink.util.function.ThrowingRunnable<Exception> action) {
    try {
      action.run();
    } catch (Exception failure) {
      ExceptionUtils.rethrow(failure);
    }
  }
}
