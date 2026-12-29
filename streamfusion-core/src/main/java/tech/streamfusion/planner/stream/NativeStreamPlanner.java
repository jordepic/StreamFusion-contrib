package tech.streamfusion.planner.stream;

import java.io.IOException;
import java.util.List;
import org.apache.flink.api.dag.Transformation;
import org.apache.calcite.rel.RelNode;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.ExplainDetail;
import org.apache.flink.table.api.ExplainFormat;
import org.apache.flink.table.api.TableException;
import org.apache.flink.table.delegation.InternalPlan;
import org.apache.flink.table.delegation.Executor;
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
  private final Executor pipelineExecutor;
  private boolean compilingPortablePlan;
  private SqlPlanOrigins sqlOrigins;
  private String checkpointHandoffDecision;
  private List<Transformation<?>> preparedHandoff;

  public NativeStreamPlanner(PlannerFactory.Context context) {
    super(
        context.getExecutor(),
        context.getTableConfig(),
        context.getModuleManager(),
        context.getFunctionCatalog(),
        context.getCatalogManager(),
        context.getClassLoader());
    scan = NativePlanner.install(context.getTableConfig());
    pipelineExecutor = context.getExecutor();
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
      preparedHandoff = null;
      try {
        var runtime = runtimeGraph(graph);
        return preparedHandoff == null ? super.translateToPlan(runtime) : preparedHandoff;
      } finally {
        preparedHandoff = null;
      }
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
      if (checkpointHandoffEnabled())
        return withCheckpointHandoffDecision(super.explainPlan(plan, details));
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
    if (checkpointHandoff && !CheckpointMetadataCompat.supportsHandoffGraph(pipelineExecutor))
      return fallback(graph, "the Flink 1.18 StreamFusion executor is unavailable");
    if (checkpointHandoff
        ? !StockCompiledPlanLowering.canCaptureHandoff(graph)
        : !StockCompiledPlanLowering.canSerializeStockTemplate(graph)) {
      return checkpointHandoff ? fallback(graph, "the stock SQL plan cannot be captured") : graph;
    }
    var stockTransformations = super.translateToPlan(graph);
    var executor = new org.apache.flink.table.planner.delegation.DefaultExecutor(getExecEnv());
    var stockStreamGraph =
        (org.apache.flink.streaming.api.graph.StreamGraph)
            executor.createPipeline(
                stockTransformations, getTableConfig().getConfiguration(), null);
    if (checkpointHandoff
        && !CheckpointMetadataCompat.supportsHandoffBackend(
            FlinkStateBackendCompat.explicitStateBackend(getExecEnv())))
      return fallback(graph, "aligned checkpoint handoff requires the Flink 1.18 RocksDB backend");
    if (checkpointHandoff && stockStreamGraph.getCheckpointConfig().isUnalignedCheckpointsEnabled())
      return fallback(graph, "unaligned checkpoints are enabled");
    var stockJobGraph =
        FlinkPlanCompat.jobGraph(stockStreamGraph, getFlinkContext().getClassLoader());
    if (!checkpointHandoff)
      return lowerStockGraph(
          graph, stockStreamGraph, stockJobGraph, executor, stockTransformations);
    var restoreStockBackend = FlinkStateBackendCompat.preserveStockCheckpointBackend(getExecEnv());
    var config = getTableConfig().getConfiguration();
    var before = new Configuration(config);
    try {
      return lowerStockGraph(
          graph, stockStreamGraph, stockJobGraph, executor, stockTransformations);
    } finally {
      restoreStockBackend.run();
      for (String key : new java.util.HashSet<>(config.keySet()))
        if (!before.keySet().contains(key)) config.removeKey(key);
      config.addAll(before);
    }
  }

  private ExecNodeGraph lowerStockGraph(
      ExecNodeGraph graph,
      org.apache.flink.streaming.api.graph.StreamGraph stockStreamGraph,
      org.apache.flink.runtime.jobgraph.JobGraph stockJobGraph,
      org.apache.flink.table.planner.delegation.DefaultExecutor executor,
      List<Transformation<?>> stockTransformations) {
    boolean checkpointHandoff = checkpointHandoffEnabled();
    var lowering = new StockCompiledPlanLowering(this, stockStreamGraph, stockJobGraph);
    var runtimeGraph = lowering.lower(graph);
    if (runtimeGraph == graph) {
      return checkpointHandoff ? fallback(graph, lowering.checkpointFallbackReason()) : graph;
    }
    boolean nativeNodes = StockCompiledPlanLowering.containsNativeNodes(runtimeGraph);
    if (!checkpointHandoff && !nativeNodes) return graph;
    var runtimeTransformations = super.translateToPlan(runtimeGraph);
    lowering.configureOperators();
    var runtimeStreamGraph =
        (org.apache.flink.streaming.api.graph.StreamGraph)
            executor.createPipeline(
                runtimeTransformations, getTableConfig().getConfiguration(), null);
    if (checkpointHandoff) {
      java.util.Map<Integer, Integer> bindings;
      java.util.List<String> nativeConnectors;
      try {
        bindings = lowering.handoffBindings(stockStreamGraph, runtimeStreamGraph, runtimeGraph);
        nativeConnectors =
            CheckpointMetadataCompat.fuseHandoffGraph(
                stockStreamGraph,
                runtimeStreamGraph,
                bindings,
                getFlinkContext().getClassLoader(),
                lowering::recordFallback);
      } catch (IllegalArgumentException unsupported) {
        return fallback(graph, unsupported.getMessage());
      }
      if (!nativeNodes && nativeConnectors.isEmpty())
        return fallback(graph, lowering.checkpointFallbackReason());
      if (!verifyCheckpointHandoff(
          stockStreamGraph, stockJobGraph, runtimeStreamGraph, bindings, nativeConnectors))
        return graph;
      String retained = lowering.checkpointOperatorFallbacks();
      if (!retained.isEmpty())
        checkpointHandoffDecision += "\nFlink operator fallbacks\n" + retained;
      lowering.configureStateBackend(stockStreamGraph, bindings);
      var identities = new java.util.HashMap<String, String>();
      new org.apache.flink.streaming.api.graph.StreamGraphHasherV2()
          .traverseStreamGraphAndGenerateHashes(stockStreamGraph)
          .values()
          .forEach(
              hash -> {
                String id = org.apache.flink.util.StringUtils.byteToHexString(hash);
                identities.put(id, id);
              });
      tech.streamfusion.state.CanonicalCheckpointStorageFactory.install(
          getExecEnv(), getTableConfig().getConfiguration(), identities);
      preparedHandoff =
          CheckpointMetadataCompat.preparedHandoff(
              stockTransformations, stockStreamGraph, getExecEnv());
      return runtimeGraph;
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
    if (checkpointHandoffEnabled()) {
      // Use the stock source and sink translations for the handoff candidate.
      return runtimeGraph(graph.stock);
    }
    if (!StockCompiledPlanLowering.canSerializeStockTemplate(graph.stock)) return graph;
    if (StockCompiledPlanLowering.hasUnqualifiedConnectorState(
        graph, getFlinkContext().getClassLoader())) {
      return graph;
    }
    if (StockCompiledPlanLowering.hasOrdinarySinkMaterializer(graph)) return runtimeGraph(graph.stock);
    if (!StockCompiledPlanLowering.containsNativeNodes(graph)) return runtimeGraph(graph.stock);
    if (!StockCompiledPlanLowering.canBindOrdinary(graph, getFlinkContext().getClassLoader())) {
      // State contracts with internal helper roles bind from the original stock template.
      if (StockCompiledPlanLowering.requiresStockTemplate(graph)) return runtimeGraph(graph.stock);
      return graph;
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
      return graph;
    }
    var transformations = super.translateToPlan(bound);
    lowering.configureOperators();
    var runtimeStreamGraph =
        (org.apache.flink.streaming.api.graph.StreamGraph)
            executor.createPipeline(transformations, getTableConfig().getConfiguration(), null);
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
      org.apache.flink.streaming.api.graph.StreamGraph stockStream,
      org.apache.flink.runtime.jobgraph.JobGraph stock,
      org.apache.flink.streaming.api.graph.StreamGraph runtime,
      java.util.Map<Integer, Integer> bindings,
      java.util.List<String> nativeConnectors) {
    var loader = getFlinkContext().getClassLoader();
    String difference =
        CheckpointMetadataCompat.alignedCheckpointGraphDifference(
            stock, FlinkPlanCompat.jobGraph(stockStream, loader));
    if (difference != null) {
      rejectCheckpointHandoff(difference);
      return false;
    }
    var nativeOperators = new java.util.ArrayList<>(nativeConnectors);
    for (int id : bindings.keySet()) {
      var node = runtime.getStreamNode(id);
      var type = node.getOperatorFactory().getStreamOperatorClass(loader);
      if (type.getName().startsWith("tech.streamfusion.operator.")) {
        nativeOperators.add(node.getOperatorName() + " (" + type.getSimpleName() + ")");
      }
    }
    java.util.Collections.sort(nativeOperators);
    if (nativeOperators.isEmpty()) {
      rejectCheckpointHandoff("no operator has a compatible native implementation");
      return false;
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
          if (checkpointHandoffEnabled()) {
            // The handoff candidate is lowered from the same stock plan used as its control.
            return JavaScalaConversionUtil.toScala(roots);
          }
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
