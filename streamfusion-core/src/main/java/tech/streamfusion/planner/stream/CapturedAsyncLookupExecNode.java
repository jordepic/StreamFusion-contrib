package tech.streamfusion.planner.stream;

import java.util.List;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeConfig;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeContext;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.planner.plan.nodes.exec.SingleTransformationTranslator;
import org.apache.flink.table.planner.plan.nodes.exec.stream.StreamExecNode;
import org.apache.flink.table.planner.plan.nodes.exec.utils.ExecNodeUtil;
import org.apache.flink.table.types.logical.RowType;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.ArrowBatchTypeInformation;
import tech.streamfusion.operator.NativeAsyncLookupJoinOperator;

/** Keeps the released lookup handler and restores its in-flight probes before reading Arrow. */
final class CapturedAsyncLookupExecNode extends ExecNodeBase<ArrowBatch>
    implements StreamExecNode<ArrowBatch>, SingleTransformationTranslator<ArrowBatch> {
  private final NativeAsyncLookupJoinOperator operator;

  CapturedAsyncLookupExecNode(
      ReadableConfig config, RowType outputType, NativeAsyncLookupJoinOperator operator) {
    super(
        ExecNodeContext.newNodeId(),
        new ExecNodeContext("stream-exec-native-captured-async-lookup_1"),
        config,
        List.of(InputProperty.DEFAULT),
        outputType,
        "NativeAsyncLookupJoin");
    this.operator = operator;
  }

  @Override
  @SuppressWarnings("unchecked")
  protected Transformation<ArrowBatch> translateToPlanInternal(
      PlannerBase planner, ExecNodeConfig config) {
    var input = (Transformation<ArrowBatch>) getInputEdges().get(0).translateToPlan(planner);
    return ExecNodeUtil.createOneInputTransformation(
        input,
        createTransformationMeta("native-captured-async-lookup", config),
        operator,
        ArrowBatchTypeInformation.INSTANCE,
        input.getParallelism(),
        false);
  }
}
