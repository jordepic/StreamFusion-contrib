package tech.streamfusion.planner.stream;

import java.io.IOException;
import java.util.List;
import org.apache.calcite.rel.RelNode;
import org.apache.flink.table.api.ExplainDetail;
import org.apache.flink.table.api.ExplainFormat;
import org.apache.flink.table.api.TableException;
import org.apache.flink.table.delegation.InternalPlan;
import org.apache.flink.table.delegation.PlannerFactory;
import org.apache.flink.table.operations.ModifyOperation;
import org.apache.flink.table.operations.Operation;
import org.apache.flink.table.planner.delegation.StreamPlanner;
import org.apache.flink.table.planner.plan.ExecNodeGraphInternalPlan;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeGraph;
import org.apache.flink.table.planner.plan.optimize.Optimizer;
import org.apache.flink.table.planner.plan.optimize.StreamCommonSubGraphBasedOptimizer;
import org.apache.flink.table.planner.plan.reuse.ScanReuser;
import org.apache.flink.table.planner.utils.JavaScalaConversionUtil;
import org.apache.flink.table.planner.utils.ShortcutUtils;
import scala.collection.Seq;
import tech.streamfusion.compat.CheckpointMetadataCompat;
import tech.streamfusion.compat.FlinkPlanCompat;
import tech.streamfusion.compat.FlinkStateBackendCompat;
import tech.streamfusion.planner.NativeConfig;
import tech.streamfusion.planner.NativePlanner;
import tech.streamfusion.state.CanonicalStateBackend;

/** Retains Flink's streaming optimizer, with native substitution over all expanded sink roots. */
public final class NativeStreamPlanner extends StreamPlanner {
  private static final org.slf4j.Logger LOG =
      org.slf4j.LoggerFactory.getLogger(NativeStreamPlanner.class);
  private final StreamPlanScan scan;
  private boolean compilingPortablePlan;
  private SqlPlanOrigins sqlOrigins;
  private String checkpointHandoffDecision;

  public NativeStreamPlanner(PlannerFactory.Context context) {
    super(
        context.getExecutor(),
        context.getTableConfig(),
        context.getModuleManager(),
        context.getFunctionCatalog(),
        context.getCatalogManager(),
        context.getClassLoader());
    scan = NativePlanner.install(context.getTableConfig());
    scan.executionEnvironment(getExecEnv());
    scan.deferToCompletePlan();
  }

  @Override
  public InternalPlan compilePlan(List<ModifyOperation> operations) {
    compilingPortablePlan = true;
    try {
      InternalPlan plan = super.compilePlan(operations);
      var graph = ((ExecNodeGraphInternalPlan) plan).getExecNodeGraph();
      if (!(graph instanceof SqlPlanOrigins.RuntimeGraph)) return plan;
      var captured = (SqlPlanOrigins.RuntimeGraph) graph;
      var stock = captured.stock;
      var loader = getFlinkContext().getClassLoader();
      boolean nativeOnly =
          !StockCompiledPlanLowering.canSerializeStockTemplate(stock)
              || StockCompiledPlanLowering.hasUnqualifiedConnectorState(captured, loader)
              || !StockCompiledPlanLowering.canBindOrdinary(captured, loader)
                  && !StockCompiledPlanLowering.requiresStockTemplate(captured);
      ExecNodeGraph execution = nativeOnly ? graph : stock;
      var context = createSerdeContext();
      var portable =
          FlinkPlanCompat.plan(
              () -> {
                try {
                  return FlinkPlanCompat.createJsonObjectWriter(context)
                      .withDefaultPrettyPrinter()
                      .writeValueAsString(stock);
                } catch (IOException failure) {
                  throw new TableException("Cannot serialize the portable stock plan", failure);
                }
              },
              () -> {
                try {
                  return FlinkPlanCompat.createSmileObjectWriter(context).writeValueAsBytes(stock);
                } catch (IOException failure) {
                  throw new TableException("Cannot serialize the portable stock plan", failure);
                }
              },
              stock);
      return FlinkPlanCompat.plan(
          portable::asJsonString,
          () -> FlinkPlanCompat.planBytes(portable),
          execution,
          portable.getSinkIdentifiers());
    } finally {
      compilingPortablePlan = false;
    }
  }

  @Override
  public List<org.apache.flink.api.dag.Transformation<?>> translateToPlan(ExecNodeGraph graph) {
    try (NativeConfig.Scope ignored =
        NativeConfig.usePlannerConfig(getTableConfig().getConfiguration())) {
      return super.translateToPlan(runtimeGraph(graph));
    }
  }

  @Override
  public ExecNodeGraph translateToExecNodeGraph(Seq<RelNode> roots, boolean compiled) {
    if (sqlOrigins == null) return super.translateToExecNodeGraph(roots, compiled);
    var captured = sqlOrigins.captureRuntime(JavaScalaConversionUtil.toJava(roots));
    return sqlOrigins.runtimeGraph(
        super.translateToExecNodeGraph(JavaScalaConversionUtil.toScala(captured), compiled));
  }

  private ExecNodeGraph stockSqlGraph(List<RelNode> roots) {
    return super.translateToExecNodeGraph(
        JavaScalaConversionUtil.toScala(roots), compilingPortablePlan);
  }

  @Override
  public String explain(
      List<Operation> operations, ExplainFormat format, Seq<ExplainDetail> details) {
    checkpointHandoffDecision = null;
    return withCheckpointHandoffDecision(super.explain(operations, format, details));
  }

  @Override
  public String explainPlan(
      InternalPlan plan, Seq<org.apache.flink.table.api.ExplainDetail> details) {
    try (NativeConfig.Scope ignored =
        NativeConfig.usePlannerConfig(getTableConfig().getConfiguration())) {
      checkpointHandoffDecision = null;
      var portable = (ExecNodeGraphInternalPlan) plan;
      var runtime =
          FlinkPlanCompat.plan(
              plan::asJsonString,
              () -> FlinkPlanCompat.planBytes(plan),
              runtimeGraph(portable.getExecNodeGraph()));
      return withCheckpointHandoffDecision(super.explainPlan(runtime, details));
    }
  }

  private ExecNodeGraph runtimeGraph(ExecNodeGraph graph) {
    if (graph instanceof StockCompiledPlanLowering.RuntimeGraph) return graph;
    if (graph instanceof SqlPlanOrigins.RuntimeGraph)
      return ordinaryRuntimeGraph((SqlPlanOrigins.RuntimeGraph) graph);
    resetInterop();
    if (!NativeConfig.nativeEnabled() || StockCompiledPlanLowering.containsNativeNodes(graph)) {
      return graph;
    }
    boolean checkpointHandoff = checkpointHandoffEnabled();
    if (!StockCompiledPlanLowering.canSerializeStockTemplate(graph)) {
      return checkpointHandoff ? fallback(graph, "the stock SQL plan cannot be captured") : graph;
    }
    var stockTransformations = super.translateToPlan(graph);
    var executor = new org.apache.flink.table.planner.delegation.DefaultExecutor(getExecEnv());
    var stockStreamGraph =
        (org.apache.flink.streaming.api.graph.StreamGraph)
            executor.createPipeline(
                stockTransformations, getTableConfig().getConfiguration(), null);
    var stockJobGraph =
        FlinkPlanCompat.jobGraph(stockStreamGraph, getFlinkContext().getClassLoader());
    var lowering = new StockCompiledPlanLowering(this, stockStreamGraph, stockJobGraph);
    var runtimeGraph = lowering.lower(graph);
    if (!StockCompiledPlanLowering.containsNativeNodes(runtimeGraph)) {
      return checkpointHandoff
          ? fallback(graph, "the stock state or operator shape is unbound")
          : graph;
    }
    var runtimeTransformations = super.translateToPlan(runtimeGraph);
    lowering.configureOperators();
    var runtimeStreamGraph =
        (org.apache.flink.streaming.api.graph.StreamGraph)
            executor.createPipeline(
                runtimeTransformations, getTableConfig().getConfiguration(), null);
    if (checkpointHandoff && !verifyCheckpointHandoff(stockJobGraph, runtimeStreamGraph)) {
      return graph;
    }
    lowering.configureStateBackend(runtimeStreamGraph);
    tech.streamfusion.state.CanonicalCheckpointStorageFactory.install(
        getExecEnv(),
        getTableConfig().getConfiguration(),
        lowering.identityProjection(stockStreamGraph, runtimeStreamGraph, runtimeGraph));
    return runtimeGraph;
  }

  private ExecNodeGraph ordinaryRuntimeGraph(SqlPlanOrigins.RuntimeGraph graph) {
    resetInterop();
    if (!NativeConfig.nativeEnabled()) return graph;
    boolean checkpointHandoff = checkpointHandoffEnabled();
    if (!StockCompiledPlanLowering.canSerializeStockTemplate(graph.stock)) {
      return checkpointHandoff
          ? fallback(graph.stock, "the stock SQL plan cannot be captured")
          : graph;
    }
    if (StockCompiledPlanLowering.hasUnqualifiedConnectorState(
        graph, getFlinkContext().getClassLoader())) {
      return checkpointHandoff
          ? fallback(graph.stock, "the accelerated source or sink has no stock state adapter")
          : graph;
    }
    if (StockCompiledPlanLowering.hasOrdinarySinkMaterializer(graph)) return runtimeGraph(graph.stock);
    if (!StockCompiledPlanLowering.containsNativeNodes(graph)) return runtimeGraph(graph.stock);
    if (!StockCompiledPlanLowering.canBindOrdinary(graph, getFlinkContext().getClassLoader())) {
      // State contracts with internal helper roles bind from the original stock template.
      if (StockCompiledPlanLowering.requiresStockTemplate(graph)) return runtimeGraph(graph.stock);
      return checkpointHandoff ? fallback(graph.stock, "the stock operator state is unbound") : graph;
    }
    var executor = new org.apache.flink.table.planner.delegation.DefaultExecutor(getExecEnv());
    var stockTransformations = super.translateToPlan(graph.stock);
    var stockStreamGraph =
        (org.apache.flink.streaming.api.graph.StreamGraph)
            executor.createPipeline(
                stockTransformations, getTableConfig().getConfiguration(), null);
    var stockJobGraph =
        FlinkPlanCompat.jobGraph(stockStreamGraph, getFlinkContext().getClassLoader());
    var lowering = new StockCompiledPlanLowering(this, stockStreamGraph, stockJobGraph);
    ExecNodeGraph bound = lowering.bindOrdinary(graph);
    if (bound == null) {
      if (StockCompiledPlanLowering.requiresStockTemplate(graph)) return runtimeGraph(graph.stock);
      return checkpointHandoff ? fallback(graph.stock, "the stock operator state is unbound") : graph;
    }
    var transformations = super.translateToPlan(bound);
    lowering.configureOperators();
    var runtimeStreamGraph =
        (org.apache.flink.streaming.api.graph.StreamGraph)
            executor.createPipeline(transformations, getTableConfig().getConfiguration(), null);
    if (checkpointHandoff && !verifyCheckpointHandoff(stockJobGraph, runtimeStreamGraph)) {
      return graph.stock;
    }
    lowering.configureStateBackend(runtimeStreamGraph);
    tech.streamfusion.state.CanonicalCheckpointStorageFactory.install(
        getExecEnv(),
        getTableConfig().getConfiguration(),
        lowering.identityProjection(stockStreamGraph, runtimeStreamGraph, bound));
    return bound;
  }

  private boolean checkpointHandoffEnabled() {
    return CanonicalStateBackend.alignedRocksDBImport(
        FlinkStateBackendCompat.configuration(getTableConfig()));
  }

  private boolean verifyCheckpointHandoff(
      org.apache.flink.runtime.jobgraph.JobGraph stock,
      org.apache.flink.streaming.api.graph.StreamGraph runtime) {
    if (runtime.getCheckpointConfig().isUnalignedCheckpointsEnabled()) {
      rejectCheckpointHandoff("unaligned checkpoints are enabled");
      return false;
    }
    var loader = getFlinkContext().getClassLoader();
    String difference =
        CheckpointMetadataCompat.alignedCheckpointGraphDifference(
            stock, FlinkPlanCompat.jobGraph(runtime, loader));
    if (difference != null) {
      rejectCheckpointHandoff(difference);
      return false;
    }
    var nativeOperators = new java.util.ArrayList<String>();
    for (var node : runtime.getStreamNodes()) {
      if (node.getOperatorFactory() == null) continue;
      var type = node.getOperatorFactory().getStreamOperatorClass(loader);
      if (type.getName().startsWith("tech.streamfusion.")) {
        nativeOperators.add(node.getOperatorName() + " (" + type.getSimpleName() + ")");
      }
    }
    checkpointHandoffDecision = "Accelerated operators: " + String.join(", ", nativeOperators);
    return true;
  }

  private ExecNodeGraph fallback(ExecNodeGraph stock, String reason) {
    rejectCheckpointHandoff(reason);
    return stock;
  }

  private void rejectCheckpointHandoff(String reason) {
    checkpointHandoffDecision = "Flink fallback because " + reason;
    LOG.info("StreamFusion aligned checkpoint handoff: {}", checkpointHandoffDecision);
  }

  private String withCheckpointHandoffDecision(String explain) {
    return checkpointHandoffDecision == null
        ? explain
        : explain + "\n== StreamFusion checkpoint handoff ==\n" + checkpointHandoffDecision + "\n";
  }

  private void resetInterop() {
    tech.streamfusion.state.CanonicalStateBackend.reset(
        getExecEnv(), getTableConfig().getConfiguration());
    tech.streamfusion.state.CanonicalCheckpointStorageFactory.reset(
        getExecEnv(), getTableConfig().getConfiguration());
  }

  @Override
  public Optimizer getOptimizer() {
    return new StreamCommonSubGraphBasedOptimizer(this) {
      @Override
      public Seq<RelNode> postOptimize(Seq<RelNode> expanded) {
        resetInterop();
        sqlOrigins = null;
        List<RelNode> roots = JavaScalaConversionUtil.toJava(super.postOptimize(expanded));
        if (roots.isEmpty()) {
          return expanded;
        }
        try (NativeConfig.Scope ignored =
            NativeConfig.usePlannerConfig(getTableConfig().getConfiguration())) {
          if (NativeConfig.nativeEnabled()) {
            var shuttle = new org.apache.flink.table.planner.plan.utils.SameRelObjectShuttle();
            var copied =
                roots.stream()
                    .map(root -> root.accept(shuttle))
                    .collect(java.util.stream.Collectors.toList());
            roots =
                JavaScalaConversionUtil.toJava(
                    org.apache.flink.table.planner.plan.reuse.SubplanReuser.reuseDuplicatedSubplan(
                        JavaScalaConversionUtil.toScala(copied),
                        getTableConfig().getConfiguration(),
                        ShortcutUtils.unwrapContext(roots.get(0)),
                        ShortcutUtils.unwrapTypeFactory(roots.get(0))));
            sqlOrigins = new SqlPlanOrigins();
            sqlOrigins.stockGraph(
                stockSqlGraph(sqlOrigins.captureStock(roots, getFlinkContext(), getTypeFactory())));
            roots = sqlOrigins.mark(roots);
          }
          if (NativeConfig.nativeEnabled() && StreamPlanScan.sourceSharingEnabled(roots.get(0))) {
            // Union source projections while Flink's scan/ability contracts are still visible.
            // Its final subplan reuse pass then remerges only our explicitly retained Arrow edges.
            roots =
                new ScanReuser(
                        ShortcutUtils.unwrapContext(roots.get(0)),
                        ShortcutUtils.unwrapTypeFactory(roots.get(0)))
                    .reuseDuplicatedScan(roots);
          }
          return JavaScalaConversionUtil.toScala(scan.optimizeRoots(roots));
        }
      }
    };
  }
}
