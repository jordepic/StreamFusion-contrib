package tech.streamfusion.compat;

import static org.apache.flink.util.Preconditions.checkState;

import java.util.List;
import org.apache.flink.runtime.io.network.api.writer.ResultPartitionWriter;
import org.apache.flink.streaming.api.graph.NonChainedOutput;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import tech.streamfusion.planner.ColumnarKeyGroupPartitioner;

/** Resolves the deployed keyed output, including when its splitter is chained into a producer. */
public final class ColumnarShuffleOutput {
  private ColumnarShuffleOutput() {}

  public static int parallelism(
      AbstractStreamOperator<?> operator,
      int maxParallelism,
      boolean recoverable,
      boolean singleton) {
    return parallelism(operator, maxParallelism, recoverable, singleton, false);
  }

  public static int parallelism(
      AbstractStreamOperator<?> operator,
      int maxParallelism,
      boolean recoverable,
      boolean singleton,
      boolean batch) {
    return layout(operator, maxParallelism, recoverable, singleton, batch)[0];
  }

  public static int[] layout(
      AbstractStreamOperator<?> operator,
      int maxParallelism,
      boolean recoverable,
      boolean singleton,
      boolean batch) {
    boolean shared =
        operator instanceof FlinkStreamOperator
            && ((FlinkStreamOperator<?>) operator).sharedHandoffShuffle();
    var outputs = outputs(operator, batch, shared);
    var first = layout(operator, outputs.get(0), maxParallelism, recoverable, singleton, batch);
    for (int i = 1; i < outputs.size(); i++) {
      var next = layout(operator, outputs.get(i), maxParallelism, recoverable, singleton, batch);
      checkState(
          java.util.Arrays.equals(first, next), "Shared shuffle outputs disagree on routing");
    }
    return first;
  }

  private static int[] layout(
      AbstractStreamOperator<?> operator,
      NonChainedOutput output,
      int maxParallelism,
      boolean recoverable,
      boolean singleton,
      boolean batch) {
    checkState(
        output.getPartitioner() instanceof ColumnarKeyGroupPartitioner
            && (batch
                ? output.getPartitionType().isBlockingOrBlockingPersistentResultPartition()
                : output.getPartitionType().mustBePipelinedConsumed()),
        "Native shuffle splitter requires a columnar key-group partitioner in its configured mode:"
            + " batch=%s partitioner=%s partitionType=%s",
        batch,
        output.getPartitioner(),
        output.getPartitionType());
    ColumnarKeyGroupPartitioner partitioner = (ColumnarKeyGroupPartitioner) output.getPartitioner();
    checkState(
        partitioner.requiresSingleton() == singleton,
        "Native shuffle splitter and partitioner disagree on SINGLETON distribution");
    checkState(
        partitioner.maxParallelism() == maxParallelism && partitioner.recoverable() == recoverable,
        "Native shuffle splitter and partitioner disagree on key groups or recovery protocol");

    ResultPartitionWriter writer = writer(operator, output);
    int targetKeyGroups = writer.getNumTargetKeyGroups();
    int channels = writer.getNumberOfSubpartitions();
    if (singleton) {
      checkState(
          channels == 1,
          "Native SINGLETON shuffle requires exactly one downstream channel, deployed %s",
          channels);
    }
    // Batch scheduling does not retain the streaming key-group state namespace. Bind routing to
    // the deployed writer; its target parallelism may still be unresolved in NonChainedOutput.
    checkState(
        batch || targetKeyGroups == maxParallelism,
        "Native shuffle max parallelism changed after planning: expected %s key groups, deployed"
            + " %s. Keep max parallelism stable for native keyed state; ordinary parallelism may"
            + " change.",
        maxParallelism,
        targetKeyGroups);
    checkState(
        channels > 0 && (batch || channels <= maxParallelism),
        "Native shuffle has invalid runtime channel count %s for %s key groups",
        channels,
        maxParallelism);
    checkState(
        batch || output.getConsumerParallelism() == channels,
        "Native shuffle requires finalized consumer parallelism: consumer parallelism %s, channels"
            + " %s",
        output.getConsumerParallelism(),
        channels);
    int routingGroups = batch ? targetKeyGroups : maxParallelism;
    checkState(routingGroups >= channels, "Native shuffle has fewer routing groups than channels");
    return new int[] {channels, routingGroups};
  }

  static NonChainedOutput output(AbstractStreamOperator<?> operator, boolean batch) {
    return outputs(operator, batch, false).get(0);
  }

  private static List<NonChainedOutput> outputs(
      AbstractStreamOperator<?> operator, boolean batch, boolean shared) {
    ClassLoader loader = operator.getUserCodeClassloader();
    List<NonChainedOutput> outputs =
        operator.getOperatorConfig().getOperatorNonChainedOutputs(loader);
    var tag =
        operator instanceof FlinkStreamOperator
            ? ((FlinkStreamOperator<?>) operator).handoffOutputTag()
            : null;
    if (tag != null)
      outputs =
          outputs.stream()
              .filter(output -> tag.equals(output.getOutputTag()))
              .collect(java.util.stream.Collectors.toList());
    var chained = operator.getOperatorConfig().getChainedOutputs(loader);
    checkState(
        (shared ? !outputs.isEmpty() : outputs.size() == 1) && (tag != null || chained.isEmpty()),
        "Native shuffle splitter requires exactly one non-chained keyed output: batch=%s outputs=%s"
            + " chained=%s",
        batch,
        outputs,
        chained);
    return outputs;
  }

  static ResultPartitionWriter writer(AbstractStreamOperator<?> operator, NonChainedOutput output) {
    ClassLoader loader = operator.getUserCodeClassloader();
    List<NonChainedOutput> taskOutputs =
        operator.getContainingTask().getConfiguration().getVertexNonChainedOutputs(loader);
    // Task writer order follows the vertex outputs, not this chained operator's output list.
    int writerIndex = taskOutputs.indexOf(output);
    checkState(writerIndex >= 0, "Native shuffle output is missing from the task output list");
    checkState(
        writerIndex < operator.getContainingTask().getEnvironment().getAllWriters().length,
        "Native shuffle output writer %s is missing from the task environment",
        writerIndex);
    return operator.getContainingTask().getEnvironment().getWriter(writerIndex);
  }
}
