package tech.streamfusion.compat;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.streaming.api.graph.StreamConfig;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.Output;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.LatencyMarker;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.tasks.StreamTask;
import org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus;
import org.apache.flink.util.IOUtils;
import org.apache.flink.util.OutputTag;
import tech.streamfusion.operator.ArrowBatch;

/** Adapts each existing output independently without adding a Flink stream node. */
@SuppressWarnings({"rawtypes", "unchecked"})
final class HandoffFanOut extends FlinkStreamOperator<Object>
    implements OneInputStreamOperator<Object, Object>, BoundedOneInput {
  private final List<Branch> branches;
  private transient List<Output<StreamRecord<Object>>> outputs;

  HandoffFanOut(List<Branch> branches) {
    this.branches = List.copyOf(branches);
  }

  @Override
  public void setup(
      StreamTask<?, ?> task, StreamConfig config, Output<StreamRecord<Object>> output) {
    super.setup(task, config, output);
    outputs = new ArrayList<>();
    for (var branch : branches) {
      for (var stage : branch.stages) stage.setHandoffOutputTag(branch.tag);
      outputs.add(
          HandoffOutput.bind(
              branch.stages,
              task,
              config,
              getProcessingTimeService(),
              new TaggedOutput(output, branch.tag)));
    }
  }

  @Override
  public void open() throws Exception {
    super.open();
    for (var branch : branches) HandoffOutput.open(branch.stages);
  }

  @Override
  public void processElement(StreamRecord<Object> element) {
    if (element.getValue() instanceof ArrowBatch)
      ((ArrowBatch) element.getValue()).shareAcross(outputs.size());
    for (var output : outputs) output.collect(element);
  }

  @Override
  public void processWatermark(Watermark watermark) throws Exception {
    for (var output : outputs) output.emitWatermark(watermark);
    super.processWatermark(watermark);
  }

  @Override
  public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
    for (var branch : branches) HandoffOutput.checkpoint(branch.stages, checkpointId);
    super.prepareSnapshotPreBarrier(checkpointId);
  }

  @Override
  public void endInput() throws Exception {
    for (var branch : branches) HandoffOutput.finish(branch.stages);
  }

  @Override
  public void close() throws Exception {
    var closeables = new ArrayList<AutoCloseable>();
    closeables.add(super::close);
    for (var branch : branches) closeables.add(() -> HandoffOutput.close(branch.stages));
    IOUtils.closeAll(closeables);
  }

  static final class Branch implements Serializable {
    final OutputTag<Object> tag;
    final List<FlinkStreamOperator<?>> stages;

    Branch(OutputTag<Object> tag, List<FlinkStreamOperator<?>> stages) {
      this.tag = tag;
      this.stages = List.copyOf(stages);
    }
  }

  private static final class TaggedOutput implements Output<StreamRecord<Object>> {
    private final Output<StreamRecord<Object>> output;
    private final OutputTag<Object> tag;

    TaggedOutput(Output<StreamRecord<Object>> output, OutputTag<Object> tag) {
      this.output = output;
      this.tag = tag;
    }

    @Override
    public void collect(StreamRecord<Object> record) {
      output.collect(tag, record);
    }

    @Override
    public <X> void collect(OutputTag<X> tag, StreamRecord<X> record) {
      output.collect(tag, record);
    }

    @Override
    public void emitWatermark(Watermark watermark) {}

    @Override
    public void emitWatermarkStatus(WatermarkStatus status) {}

    @Override
    public void emitLatencyMarker(LatencyMarker marker) {}

    @Override
    public void close() {}
  }
}
