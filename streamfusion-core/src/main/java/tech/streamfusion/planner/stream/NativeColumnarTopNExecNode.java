package tech.streamfusion.planner.stream;

import java.util.Collections;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeConfig;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeContext;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.planner.plan.nodes.exec.stream.StreamExecNode;
import org.apache.flink.table.planner.plan.nodes.exec.utils.ExecNodeUtil;
import org.apache.flink.table.types.logical.RowType;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.ArrowBatchTypeInformation;
import tech.streamfusion.operator.NativeColumnarStockRetractingTopNOperator;
import tech.streamfusion.operator.NativeColumnarTopNOperator;
import tech.streamfusion.planner.FlinkKeyGroupUtils;

/** Plans columnar ranking, including the separate non-time ROW_NUMBER emission mode. */
public class NativeColumnarTopNExecNode extends ExecNodeBase<ArrowBatch>
    implements StreamExecNode<ArrowBatch> {

  private static final String TRANSFORMATION = "native-columnar-top-n";

  private final int[] partitionColumns;
  private final int[] sortIndices;
  private final int[] sortAscending;
  private final int[] sortNullsFirst;
  private final long offset;
  private final long limit;
  private final int rankEndColumn;
  private final boolean firstBound;
  private final boolean nonTimeRowNumber;
  private final boolean outputRankNumber;
  private final boolean retracting;
  // Update-fast mode: the unique-key columns identifying the row a record replaces (null
  // otherwise).
  private final int[] rowKeyColumns;
  private final boolean generateUpdateBefore;
  private final int[] rowKeyTimestampPrecisions;
  private final int[] keyTimestampPrecisions;
  private Integer stateMaxParallelism;

  public boolean hasRetractingState() {
    return retracting;
  }

  public boolean hasUniqueRowKeyState() {
    return rowKeyColumns != null;
  }

  public int[] stateKeyColumns() {
    return partitionColumns.clone();
  }

  private boolean stockRetractingState;
  private boolean floatingAppend;
  private boolean tiedRowKeyOrder;

  private int[] bytePayload = new int[0];

  NativeColumnarTopNExecNode withBytePayload(int[] columns) {
    bytePayload = columns.clone();
    return this;
  }

  NativeColumnarTopNExecNode withFloatingAppend(boolean enabled) {
    floatingAppend = enabled;
    return this;
  }

  NativeColumnarTopNExecNode withTiedRowKeyOrder(boolean enabled) {
    tiedRowKeyOrder = enabled;
    return this;
  }

  NativeColumnarTopNExecNode withStockRetractingState(boolean enabled) {
    stockRetractingState = enabled;
    return this;
  }

  public NativeColumnarTopNExecNode withStateMaxParallelism(int maximum) {
    if (maximum < 1)
      throw new IllegalArgumentException("State maximum parallelism must be positive");
    stateMaxParallelism = maximum;
    return this;
  }

  public NativeColumnarTopNExecNode(
      ReadableConfig tableConfig,
      InputProperty inputProperty,
      RowType outputType,
      String description,
      int[] partitionColumns,
      int[] sortIndices,
      int[] sortAscending,
      int[] sortNullsFirst,
      long offset,
      long limit,
      int rankEndColumn,
      boolean outputRankNumber,
      boolean retracting,
      int[] rowKeyColumns,
      boolean generateUpdateBefore,
      int[] rowKeyTimestampPrecisions,
      int[] keyTimestampPrecisions,
      boolean firstBound) {
    this(
        tableConfig,
        inputProperty,
        outputType,
        description,
        partitionColumns,
        sortIndices,
        sortAscending,
        sortNullsFirst,
        offset,
        limit,
        rankEndColumn,
        outputRankNumber,
        retracting,
        rowKeyColumns,
        generateUpdateBefore,
        rowKeyTimestampPrecisions,
        keyTimestampPrecisions,
        firstBound,
        false);
  }

  public NativeColumnarTopNExecNode(
      ReadableConfig tableConfig,
      InputProperty inputProperty,
      RowType outputType,
      String description,
      int[] partitionColumns,
      int[] sortIndices,
      int[] sortAscending,
      int[] sortNullsFirst,
      long offset,
      long limit,
      int rankEndColumn,
      boolean outputRankNumber,
      boolean retracting,
      int[] rowKeyColumns,
      boolean generateUpdateBefore,
      int[] rowKeyTimestampPrecisions,
      int[] keyTimestampPrecisions,
      boolean firstBound,
      boolean nonTimeRowNumber) {
    super(
        ExecNodeContext.newNodeId(),
        new ExecNodeContext("stream-exec-native-columnar-top-n_1"),
        tableConfig,
        Collections.singletonList(inputProperty),
        outputType,
        description);
    this.partitionColumns = partitionColumns;
    this.sortIndices = sortIndices;
    this.sortAscending = sortAscending;
    this.sortNullsFirst = sortNullsFirst;
    this.offset = offset;
    this.limit = limit;
    this.rankEndColumn = rankEndColumn;
    this.firstBound = firstBound;
    this.nonTimeRowNumber = nonTimeRowNumber;
    this.outputRankNumber = outputRankNumber;
    this.retracting = retracting;
    this.rowKeyColumns = rowKeyColumns;
    this.generateUpdateBefore = generateUpdateBefore;
    this.rowKeyTimestampPrecisions = rowKeyTimestampPrecisions;
    this.keyTimestampPrecisions = keyTimestampPrecisions;
  }

  @Override
  @SuppressWarnings("unchecked")
  protected Transformation<ArrowBatch> translateToPlanInternal(
      PlannerBase planner, ExecNodeConfig config) {
    Transformation<ArrowBatch> input =
        (Transformation<ArrowBatch>) getInputEdges().get(0).translateToPlan(planner);
    RowType inputRowType = (RowType) getInputEdges().get(0).getOutputType();
    // The job-wide idle-state retention also applies to ranks.
    long stateTtlMillis = config.getStateRetentionTime();
    boolean floatingSort = TopNMatcher.floatingSort(inputRowType, sortIndices);
    boolean useStockRetractingState = stockRetractingState || (retracting && floatingSort);
    boolean fastTop1 =
        !nonTimeRowNumber && !retracting && rankEndColumn < 0 && offset == 0 && limit == 1;
    boolean floatingUpdate = floatingSort && rowKeyColumns != null && !fastTop1;
    boolean useFirstBound =
        firstBound || ((useStockRetractingState || floatingAppend || floatingUpdate) && rankEndColumn >= 0);
    boolean floatingStockCache =
        stateTtlMillis > 0
            && (fastTop1 || rowKeyColumns != null)
            && floatingSort;
    boolean usePartitionKeyAsRowKey = floatingStockCache && rowKeyColumns == null;
    int[] operatorRowKeys = usePartitionKeyAsRowKey ? partitionColumns : rowKeyColumns;
    int[] operatorRowKeyPrecisions =
        usePartitionKeyAsRowKey ? keyTimestampPrecisions : rowKeyTimestampPrecisions;
    // Under mini-batch, both rankers emit the net logical-bundle rank diff instead of exposing
    // per-record intermediate rank windows. The final materialized Top-N is identical; with
    // mini-batch off, the per-input-row changelog remains byte-identical to the host path.
    // Hidden-rank OFFSET mutates retained row kinds on each emission, affecting later equality.
    // Stock bindings preserve the released per-record changelog, including under table
    // mini-batching.
    boolean netDiff =
        stateMaxParallelism == null
            && !nonTimeRowNumber
            && !firstBound
            && !useStockRetractingState
            && !floatingStockCache
            && !floatingUpdate
            && !floatingAppend
            && config.get(ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_ENABLED)
            && !(retracting && offset > 0 && !outputRankNumber && rowKeyColumns == null);
    long miniBatchSize = config.get(ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_SIZE);
    int maxParallelism =
        stateMaxParallelism != null
            ? stateMaxParallelism
            : FlinkKeyGroupUtils.maxParallelism(planner.getExecEnv(), input.getParallelism());
    NativeColumnarTopNOperator operator =
        useStockRetractingState
            ? new NativeColumnarStockRetractingTopNOperator(
                partitionColumns,
                keyTimestampPrecisions,
                inputRowType,
                sortIndices,
                sortAscending,
                sortNullsFirst,
                offset,
                limit,
                outputRankNumber,
                retracting,
                operatorRowKeys,
                operatorRowKeyPrecisions,
                generateUpdateBefore,
                netDiff,
                miniBatchSize,
                stateTtlMillis,
                maxParallelism,
                rankEndColumn,
                useFirstBound,
                nonTimeRowNumber)
            : new NativeColumnarTopNOperator(
                    partitionColumns,
                    keyTimestampPrecisions,
                    inputRowType,
                    sortIndices,
                    sortAscending,
                    sortNullsFirst,
                    offset,
                    limit,
                    outputRankNumber,
                    retracting,
                    operatorRowKeys,
                    operatorRowKeyPrecisions,
                    generateUpdateBefore,
                    netDiff,
                    miniBatchSize,
                    stateTtlMillis,
                    maxParallelism,
                    rankEndColumn,
                    useFirstBound,
                    nonTimeRowNumber)
                .withBytePayload(bytePayload);
    operator.setRankCacheSize(config.get(ExecutionConfigOptions.TABLE_EXEC_RANK_TOPN_CACHE_SIZE));
    operator.setTiedRowKeyOrder(tiedRowKeyOrder || floatingUpdate);
    operator.setStockRankTtlCache(floatingStockCache);
    operator.setFloatingWide(floatingAppend || floatingUpdate);
    OneInputTransformation<ArrowBatch, ArrowBatch> transformation =
        ExecNodeUtil.createOneInputTransformation(
            input,
            createTransformationMeta(TRANSFORMATION, config),
            operator,
            ArrowBatchTypeInformation.INSTANCE,
            input.getParallelism(),
            false);
    FlinkKeyGroupUtils.applyColumnarKeying(transformation, maxParallelism);
    return transformation;
  }
}
