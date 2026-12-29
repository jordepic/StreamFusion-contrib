package tech.streamfusion.compat;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.runtime.io.network.api.writer.SubtaskStateMapper;
import org.apache.flink.streaming.api.graph.StreamEdge;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.api.graph.StreamNode;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.SimpleOperatorFactory;
import org.apache.flink.streaming.api.operators.SourceOperatorFactory;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;
import org.apache.flink.streaming.api.operators.StreamSource;
import org.apache.flink.streaming.api.operators.TwoInputStreamOperator;
import org.apache.flink.streaming.api.operators.YieldingOperatorFactory;
import org.apache.flink.streaming.runtime.partitioner.ForwardPartitioner;
import org.apache.flink.streaming.runtime.partitioner.GlobalPartitioner;
import org.apache.flink.streaming.runtime.partitioner.KeyGroupStreamPartitioner;
import org.apache.flink.streaming.runtime.partitioner.StreamPartitioner;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.OutputTag;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.ArrowBatchSerializer;
import tech.streamfusion.operator.ArrowToRowDataOperator;
import tech.streamfusion.operator.NativeColumnarShareOperator;
import tech.streamfusion.operator.RowDataToArrowOperator;
import tech.streamfusion.operator.SplitByKeyGroupOperator;
import tech.streamfusion.planner.ColumnarKeyGroupPartitioner;

/** Installs native implementations and inline adapters on the original physical stream nodes. */
final class HandoffGraph {
  private HandoffGraph() {}

  static List<String> fuse(
      StreamGraph stock,
      StreamGraph runtime,
      Map<Integer, Integer> bindings,
      ClassLoader loader,
      java.util.function.Consumer<String> fallback) {
    var operatorResources = AlignedCheckpointJobGraph.operatorResources(stock);
    var extensions = tech.streamfusion.planner.NativePlannerExtensions.load(loader).extensions();
    var changes = new HashMap<Integer, NodeChange>();
    bindings.forEach(
        (nativeId, stockId) ->
            changes.put(
                stockId,
                new NodeChange(stock.getStreamNode(stockId), runtime.getStreamNode(nativeId))));
    for (var change : changes.values()) {
      var declines = new ArrayList<String>();
      for (var extension : extensions) {
        change.writer =
            extension.prepareCheckpointWriter(change.stock.getOperatorFactory(), declines::add);
        if (change.writer != null) break;
      }
      if (change.writer == null)
        declines.forEach(reason -> fallback.accept(change.stock.getOperatorName() + ": " + reason));
    }
    for (var target : changes.values()) {
      for (var edge : target.nativeNode.getInEdges()) {
        fuseInput(
            runtime,
            bindings,
            changes,
            target,
            edge,
            runtime.getStreamNode(edge.getSourceId()),
            new ArrayDeque<>());
      }
    }

    // Validate every wrapper before changing the deployed graph.
    for (var change : changes.values()) change.prepare(loader);
    for (var change : changes.values()) change.install();
    String resourceChange = operatorResources.apply(stock);
    require(resourceChange == null, resourceChange);
    return changes.values().stream()
        .filter(change -> change.connector != null)
        .map(change -> change.stock.getOperatorName() + " (" + change.connector + ")")
        .collect(java.util.stream.Collectors.toList());
  }

  private static void fuseInput(
      StreamGraph runtime,
      Map<Integer, Integer> bindings,
      Map<Integer, NodeChange> changes,
      NodeChange target,
      StreamEdge edge,
      StreamNode source,
      ArrayDeque<StreamNode> helpers) {
    while (!bindings.containsKey(source.getId())) {
      var inputs = source.getInEdges();
      require(!inputs.isEmpty(), "cannot fuse helper " + source.getOperatorName());
      helpers.addFirst(source);
      if (inputs.size() > 1) {
        // Flink represents UNION ALL as physical incoming edges to the next operator.
        // Inline the shared stateless adapter sequence separately on each of those edges.
        for (var input : inputs) {
          fuseInput(
              runtime,
              bindings,
              changes,
              target,
              edge,
              runtime.getStreamNode(input.getSourceId()),
              new ArrayDeque<>(helpers));
        }
        return;
      }
      source = runtime.getStreamNode(inputs.get(0).getSourceId());
    }
    var producer = changes.get(bindings.get(source.getId()));
    var original = findEdge(target.stock, producer, edge.getTypeNumber());
    if (helpers.isEmpty()) {
      var stages = new ArrayList<FlinkStreamOperator<?>>();
      var wire = source.getTypeSerializerOut();
      preserveRowRouting(producer, target, original, stages, wire);
      producer.output(original, stages, wire);
      return;
    }
    require(
        original.getOutputTag() == null && edge.getOutputTag() == null,
        "a stock side output needs a dedicated representation adapter");

    TypeSerializer<?> wire = helpers.getLast().getTypeSerializerOut();
    var last = operator(helpers.getLast());
    int input = inputIndex(original);
    if (last instanceof ArrowToRowDataOperator
        && target.stock.getInEdges().stream().filter(e -> inputIndex(e) == input).count() == 1) {
      var adapter = helpers.removeLast();
      if (target.writer == null
          || !target.writer.acceptsArrow
          || !(original.getPartitioner() instanceof ForwardPartitioner
              || original.getPartitioner() instanceof GlobalPartitioner)) {
        target.adapters[input] = (ArrowToRowDataOperator) last;
      }
      wire = adapter.getTypeSerializersIn()[0];
      target.inputs[input] = wire;
    }
    var stages = new ArrayList<FlinkStreamOperator<?>>();
    for (var helper : helpers) {
      var stage = operator(helper);
      require(
          stage instanceof RowDataToArrowOperator
              || stage instanceof ArrowToRowDataOperator
              || stage instanceof SplitByKeyGroupOperator
              || stage instanceof NativeColumnarShareOperator,
          "cannot fuse helper " + helper.getOperatorName());
      stages.add(stage);
    }
    if (edge.getPartitioner() instanceof ColumnarKeyGroupPartitioner) {
      var columnar = (ColumnarKeyGroupPartitioner) edge.getPartitioner();
      var previous = original.getPartitioner();
      require(
          columnar.requiresSingleton()
              ? previous instanceof GlobalPartitioner
              : previous instanceof KeyGroupStreamPartitioner,
          "the columnar exchange does not match stock routing at "
              + target.stock.getOperatorName());
      producer.routes.put(original, new AlignedKeyPartitioner(columnar, previous));
    } else {
      preserveRowRouting(producer, target, original, stages, wire);
    }
    producer.output(original, stages, wire);
  }

  private static void preserveRowRouting(
      NodeChange producer,
      NodeChange target,
      StreamEdge edge,
      List<FlinkStreamOperator<?>> stages,
      TypeSerializer<?> wire) {
    var stock = edge.getPartitioner();
    if (!(wire instanceof ArrowBatchSerializer)
        || stock instanceof ForwardPartitioner
        || stock instanceof GlobalPartitioner
        || stock.isBroadcast()) return;
    stages.add(new HandoffRowRouting(stockInputType(target.stock, edge), stock));
    producer.routes.put(edge, new HandoffRowRouting.Channels(stock));
  }

  private static RowType stockInputType(StreamNode target, StreamEdge edge) {
    var serializer = target.getTypeSerializersIn()[inputIndex(edge)];
    require(
        serializer instanceof RowDataSerializer,
        "unknown row routing schema at " + target.getOperatorName());
    try {
      var types = RowDataSerializer.class.getDeclaredField("types");
      types.setAccessible(true);
      return RowType.of((LogicalType[]) types.get(serializer));
    } catch (ReflectiveOperationException failure) {
      throw new IllegalStateException("Cannot read Flink 1.18 row routing schema", failure);
    }
  }

  private static int inputIndex(StreamEdge edge) {
    return edge.getTypeNumber() == 0 ? 0 : edge.getTypeNumber() - 1;
  }

  private static StreamEdge findEdge(StreamNode target, NodeChange producer, int input) {
    // A reused UNION input has a separate stock edge for every occurrence.
    for (var edge : target.getInEdges()) {
      if (edge.getSourceId() == producer.stock.getId()
          && edge.getTypeNumber() == input
          && !producer.outputs.containsKey(edge)) {
        return edge;
      }
    }
    throw new IllegalArgumentException(
        "stock input route not found at " + target.getOperatorName());
  }

  private static FlinkStreamOperator<?> operator(StreamNode helper) {
    var factory = helper.getOperatorFactory();
    require(factory instanceof SimpleOperatorFactory, "cannot fuse factory " + factory);
    var operator = ((SimpleOperatorFactory<?>) factory).getOperator();
    require(
        operator instanceof FlinkStreamOperator, "cannot fuse helper " + helper.getOperatorName());
    return (FlinkStreamOperator<?>) operator;
  }

  private static void require(boolean condition, String reason) {
    if (!condition) throw new IllegalArgumentException(reason);
  }

  private static final class NodeChange {
    final StreamNode stock;
    final StreamNode nativeNode;
    final TypeSerializer<?>[] inputs;
    final ArrowToRowDataOperator[] adapters;
    final Map<StreamEdge, StreamPartitioner<?>> routes = new HashMap<>();
    final Map<StreamEdge, EdgeOutput> outputs = new java.util.LinkedHashMap<>();
    final Map<StreamEdge, OutputTag<Object>> tags = new java.util.LinkedHashMap<>();
    TypeSerializer<?> wire;
    StreamOperatorFactory<?> factory;
    tech.streamfusion.planner.NativePlannerExtension.CheckpointWriter writer;
    boolean nativeOperator;
    String connector;

    NodeChange(StreamNode stock, StreamNode nativeNode) {
      this.stock = stock;
      this.nativeNode = nativeNode;
      this.inputs = nativeNode.getTypeSerializersIn().clone();
      this.adapters = new ArrowToRowDataOperator[inputs.length];
    }

    void output(
        StreamEdge edge, List<FlinkStreamOperator<?>> stages, TypeSerializer<?> serializer) {
      outputs.put(edge, new EdgeOutput(stages, serializer));
    }

    List<FlinkStreamOperator<?>> outputStages() {
      if (outputs.isEmpty()) return List.of();
      var first = outputs.values().iterator().next();
      wire = first.serializer;
      if (outputs.values().stream().allMatch(first::sameAdapter)) {
        var stages = new ArrayList<>(first.stages);
        stages.removeIf(NativeColumnarShareOperator.class::isInstance);
        if (wire instanceof ArrowBatchSerializer && outputs.size() > 1) {
          stages.stream()
              .filter(SplitByKeyGroupOperator.class::isInstance)
              .forEach(FlinkStreamOperator::allowSharedHandoffShuffle);
          stages.add(new NativeColumnarShareOperator(outputs.size()));
        }
        return stages;
      }

      var branches = new ArrayList<HandoffFanOut.Branch>();
      var stagesByEdge = new ArrayList<List<FlinkStreamOperator<?>>>();
      for (var output : outputs.values()) {
        var stages = new ArrayList<>(output.stages);
        stages.removeIf(NativeColumnarShareOperator.class::isInstance);
        stagesByEdge.add(stages);
      }
      var prefix = new ArrayList<FlinkStreamOperator<?>>();
      while (!stagesByEdge.get(0).isEmpty()) {
        var stage = stagesByEdge.get(0).get(0);
        if (!stagesByEdge.stream().allMatch(stages -> !stages.isEmpty() && stages.get(0) == stage))
          break;
        prefix.add(stage);
        for (var stages : stagesByEdge) stages.remove(0);
      }
      var instances =
          java.util.Collections.newSetFromMap(
              new java.util.IdentityHashMap<FlinkStreamOperator<?>, Boolean>());
      int index = 0;
      for (var entry : outputs.entrySet()) {
        var edge = entry.getKey();
        require(
            edge.getOutputTag() == null,
            "cannot replace an existing side output at " + stock.getOperatorName());
        var stages = stagesByEdge.get(index);
        for (var stage : stages)
          require(instances.add(stage), "cannot share an inline adapter across different outputs");
        var tag =
            new OutputTag<>(
                "sf-handoff-" + stock.getId() + "-" + index,
                new WireType(entry.getValue().serializer));
        tags.put(edge, tag);
        branches.add(new HandoffFanOut.Branch(tag, stages));
        index++;
      }
      prefix.add(new HandoffFanOut(branches));
      return prefix;
    }

    void prepare(ClassLoader loader) {
      var stockFactory = stock.getOperatorFactory();
      var candidate = nativeNode.getOperatorFactory();
      var stages = outputStages();
      var type = candidate.getStreamOperatorClass(loader);
      nativeOperator =
          type.getName().startsWith("tech.streamfusion.")
              && type != stockFactory.getStreamOperatorClass(loader);
      boolean convertsInput =
          java.util.Arrays.stream(adapters).anyMatch(java.util.Objects::nonNull);
      factory = stockFactory;
      if (nativeOperator) {
        if (!type.getName().startsWith("tech.streamfusion.operator."))
          connector = type.getSimpleName();
        require(!convertsInput, "native operator has a row input at " + stock.getOperatorName());
        var operation = operator(nativeNode);
        operation.fuseHandoffOutput(stages);
        factory =
            stockFactory instanceof YieldingOperatorFactory
                ? new YieldingNativeFactory<>(operation)
                : candidate;
        factory.setChainingStrategy(stockFactory.getChainingStrategy());
        return;
      }
      if (stockFactory.getClass() == SourceOperatorFactory.class
          && candidate.getClass() == SourceOperatorFactory.class
          && nativeNode.getTypeSerializerOut() instanceof ArrowBatchSerializer) {
        connector = HandoffSourceFactory.readerName((SourceOperatorFactory<?>) candidate);
        factory =
            HandoffSourceFactory.nativeReader(
                (SourceOperatorFactory<?>) stockFactory,
                (SourceOperatorFactory<?>) candidate,
                stages);
        return;
      }
      if (stockFactory.getClass() == SourceOperatorFactory.class) {
        factory = HandoffSourceFactory.of((SourceOperatorFactory<?>) stockFactory, stages, loader);
        return;
      }
      if (writer != null) {
        writer.factory.setChainingStrategy(stockFactory.getChainingStrategy());
        factory = writer.factory;
        connector = writer.name;
      }
      if (!convertsInput && stages.isEmpty()) return;
      if (stockFactory instanceof SimpleOperatorFactory
          && stockFactory.isLegacySource()
          && ((SimpleOperatorFactory<?>) stockFactory).getOperator().getClass()
              == StreamSource.class) {
        var source = (StreamSource<?, ?>) ((SimpleOperatorFactory<?>) stockFactory).getOperator();
        factory = SimpleOperatorFactory.of(new HandoffLegacySource(source, stages));
      } else {
        var stockType = factory.getStreamOperatorClass(loader);
        require(
            OneInputStreamOperator.class.isAssignableFrom(stockType)
                || TwoInputStreamOperator.class.isAssignableFrom(stockType),
            "cannot fuse a stock boundary at " + stock.getOperatorName());
        factory =
            HandoffOperatorFactory.of(factory, adapters, stock.getTypeSerializersIn(), stages);
      }
    }

    void install() {
      if (factory != stock.getOperatorFactory()) setFactory(stock, factory);
      if (inputs.length > 0) stock.setSerializersIn(inputs);
      if (wire != null) stock.setSerializerOut(wire);
      if (nativeOperator) {
        stock.setStateKeySerializer(nativeNode.getStateKeySerializer());
        var partitioners = nativeNode.getStatePartitioners();
        if (partitioners.length > 0) stock.setStatePartitioners(partitioners);
      }
      routes.forEach(StreamEdge::setPartitioner);
      tags.forEach((edge, tag) -> setField(StreamEdge.class, edge, "outputTag", tag));
    }
  }

  /** Flink uses this marker to preserve a chain boundary after a legacy source. */
  private static final class YieldingNativeFactory<T> extends SimpleOperatorFactory<T>
      implements YieldingOperatorFactory<T> {
    YieldingNativeFactory(FlinkStreamOperator<T> operator) {
      super(operator);
    }
  }

  private static final class EdgeOutput {
    final List<FlinkStreamOperator<?>> stages;
    final TypeSerializer<?> serializer;

    EdgeOutput(List<FlinkStreamOperator<?>> stages, TypeSerializer<?> serializer) {
      this.stages = stages;
      this.serializer = serializer;
    }

    boolean sameAdapter(EdgeOutput other) {
      return stages.equals(other.stages) && java.util.Objects.equals(serializer, other.serializer);
    }
  }

  private static final class WireType extends FixedSerializerTypeInformation<Object> {
    private final TypeSerializer<?> serializer;

    WireType(TypeSerializer<?> serializer) {
      this.serializer = java.util.Objects.requireNonNull(serializer);
    }

    @Override
    public boolean isBasicType() {
      return false;
    }

    @Override
    public boolean isTupleType() {
      return false;
    }

    @Override
    public int getArity() {
      return 1;
    }

    @Override
    public int getTotalFields() {
      return 1;
    }

    @Override
    public boolean isKeyType() {
      return false;
    }

    @Override
    public String toString() {
      return serializer.getClass().getSimpleName();
    }

    @Override
    @SuppressWarnings("unchecked")
    public Class<Object> getTypeClass() {
      Class<?> type = serializer instanceof ArrowBatchSerializer ? ArrowBatch.class : RowData.class;
      return (Class<Object>) type;
    }

    @Override
    @SuppressWarnings("unchecked")
    protected TypeSerializer<Object> createSerializer() {
      return (TypeSerializer<Object>) serializer.duplicate();
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof WireType && serializer.equals(((WireType) other).serializer);
    }

    @Override
    public int hashCode() {
      return serializer.hashCode();
    }

    @Override
    public boolean canEqual(Object other) {
      return other instanceof WireType;
    }
  }

  private static void setFactory(StreamNode node, StreamOperatorFactory<?> factory) {
    setField(StreamNode.class, node, "operatorFactory", factory);
  }

  private static void setField(Class<?> type, Object owner, String name, Object value) {
    try {
      var field = type.getDeclaredField(name);
      field.setAccessible(true);
      field.set(owner, value);
    } catch (ReflectiveOperationException failure) {
      throw new IllegalStateException("Cannot set the Flink 1.18 handoff " + name, failure);
    }
  }

  /** Keeps the stock routing contract and display name while selecting an Arrow batch's channel. */
  private static final class AlignedKeyPartitioner extends ColumnarKeyGroupPartitioner {
    private final StreamPartitioner<?> stock;

    AlignedKeyPartitioner(ColumnarKeyGroupPartitioner columnar, StreamPartitioner<?> original) {
      this(columnar.maxParallelism(), columnar.requiresSingleton(), original);
    }

    private AlignedKeyPartitioner(int groups, boolean singleton, StreamPartitioner<?> stock) {
      super(groups, false, singleton);
      this.stock = stock;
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
    public StreamPartitioner<ArrowBatch> copy() {
      var copy = new AlignedKeyPartitioner(maxParallelism(), requiresSingleton(), stock);
      copy.setup(numberOfChannels);
      return copy;
    }

    @Override
    public String toString() {
      return stock.toString();
    }

    @Override
    public boolean equals(Object other) {
      return super.equals(other) && stock.equals(((AlignedKeyPartitioner) other).stock);
    }

    @Override
    public int hashCode() {
      return java.util.Objects.hash(super.hashCode(), stock);
    }
  }
}
