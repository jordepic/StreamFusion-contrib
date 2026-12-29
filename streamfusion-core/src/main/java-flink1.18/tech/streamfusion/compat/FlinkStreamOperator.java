package tech.streamfusion.compat;

import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.ChainingStrategy;

/** Keep columnar operators in the upstream task chain when Flink's topology permits it. */
public abstract class FlinkStreamOperator<OUT> extends AbstractStreamOperator<OUT> {
  private static final long serialVersionUID = 1L;
  private final tech.streamfusion.configuration.NativeRuntimeOptions runtimeOptions =
      tech.streamfusion.configuration.NativeRuntimeOptions.capture();
  private java.util.List<FlinkStreamOperator<?>> handoffOutput;
  private boolean checkpointHandoff;
  private boolean sharedHandoffShuffle;
  private org.apache.flink.util.OutputTag<?> handoffOutputTag;

  protected final tech.streamfusion.configuration.NativeRuntimeOptions runtimeOptions() {
    // Operators serialized before per-job runtime options retain their legacy JVM defaults.
    return runtimeOptions == null
        ? tech.streamfusion.configuration.NativeRuntimeOptions.capture()
        : runtimeOptions;
  }

  protected FlinkStreamOperator() {
    setChainingStrategy(ChainingStrategy.ALWAYS);
  }

  final void fuseHandoffOutput(java.util.List<FlinkStreamOperator<?>> stages) {
    checkpointHandoff = true;
    handoffOutput = java.util.List.copyOf(stages);
  }

  final void setHandoffOutputTag(org.apache.flink.util.OutputTag<?> tag) {
    handoffOutputTag = tag;
  }

  final org.apache.flink.util.OutputTag<?> handoffOutputTag() {
    return handoffOutputTag;
  }

  final void allowSharedHandoffShuffle() {
    sharedHandoffShuffle = true;
  }

  final boolean sharedHandoffShuffle() {
    return sharedHandoffShuffle;
  }

  @Override
  @SuppressWarnings("unchecked")
  public void setup(
      org.apache.flink.streaming.runtime.tasks.StreamTask<?, ?> task,
      org.apache.flink.streaming.api.graph.StreamConfig config,
      org.apache.flink.streaming.api.operators.Output<
              org.apache.flink.streaming.runtime.streamrecord.StreamRecord<OUT>>
          output) {
    super.setup(
        task,
        config,
        handoffOutput == null
            ? output
            : HandoffOutput.bind(handoffOutput, task, config, getProcessingTimeService(), output));
    tech.streamfusion.shuffle.NativeShuffleDecompression.install(task, getMetricGroup());
    if (checkpointHandoff)
      getMetricGroup()
          .addGroup("streamfusion_operator", getClass().getSimpleName())
          .counter(
              "handoffInputRows", getMetricGroup().getIOMetricGroup().getNumRecordsInCounter());
  }

  @Override
  public void open() throws Exception {
    super.open();
    if (handoffOutput != null) HandoffOutput.open(handoffOutput);
  }

  @Override
  public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
    super.prepareSnapshotPreBarrier(checkpointId);
    if (handoffOutput != null) HandoffOutput.checkpoint(handoffOutput, checkpointId);
  }

  @Override
  public void finish() throws Exception {
    super.finish();
    if (handoffOutput != null) HandoffOutput.finish(handoffOutput);
  }

  @Override
  public void close() throws Exception {
    try {
      if (handoffOutput != null) HandoffOutput.close(handoffOutput);
    } finally {
      super.close();
    }
  }
}
