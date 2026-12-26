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
import org.apache.flink.streaming.runtime.partitioner.ForwardPartitioner;
import org.apache.flink.streaming.runtime.partitioner.GlobalPartitioner;
import org.apache.flink.streaming.runtime.partitioner.KeyGroupStreamPartitioner;
import org.apache.flink.streaming.runtime.partitioner.StreamPartitioner;
import org.apache.flink.table.data.RowData;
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

  static void fuse(
      StreamGraph stock, StreamGraph runtime, Map<Integer, Integer> bindings, ClassLoader loader) {
    var operatorResources = AlignedCheckpointJobGraph.operatorResources(stock);
    var changes = new HashMap<Integer, NodeChange>();
    bindings.forEach(
        (nativeId, stockId) ->
            changes.put(
                stockId,
                new NodeChange(stock.getStreamNode(stockId), runtime.getStreamNode(nativeId))));
    for (var target : changes.values()) {
      for (var edge : target.nativeNode.getInEdges()) {
        var helpers = new ArrayDeque<StreamNode>();
        var source = runtime.getStreamNode(edge.getSourceId());
        while (!bindings.containsKey(source.getId())) {
          require(
              source.getInEdges().size() == 1, "cannot fuse helper " + source.getOperatorName());
          helpers.addFirst(source);
          source = runtime.getStreamNode(source.getInEdges().get(0).getSourceId());
        }
        var producer = changes.get(bindings.get(source.getId()));
        var original = findEdge(target.stock, producer.stock.getId(), edge.getTypeNumber());
        if (helpers.isEmpty()) {
          producer.output(original, List.of(), source.getTypeSerializerOut());
          continue;
        }
        require(
            original.getOutputTag() == null && edge.getOutputTag() == null,
            "a stock side output needs a dedicated representation adapter");

        TypeSerializer<?> wire = helpers.getLast().getTypeSerializerOut();
        var last = operator(helpers.getLast());
        ArrowToRowDataOperator exit = null;
        if (last instanceof ArrowToRowDataOperator) {
          exit = (ArrowToRowDataOperator) last;
          var adapter = helpers.removeLast();
          require(
              target.stock.getInEdges().size() == 1,
              "cannot fuse a row sink with several inputs at " + target.stock.getOperatorName());
          target.input.add(exit);
          wire = adapter.getTypeSerializersIn()[0];
          target.inputs[inputIndex(original)] = wire;
        }
        var stages = new ArrayList<FlinkStreamOperator<?>>();
        for (var helper : helpers) {
          var stage = operator(helper);
          require(
              stage instanceof RowDataToArrowOperator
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
        } else if (exit != null) {
          var previous = original.getPartitioner();
          if (!(previous instanceof ForwardPartitioner)
              && !(previous instanceof GlobalPartitioner)
              && !previous.isBroadcast()) {
            stages.add(new HandoffRowRouting(exit.rowType(), previous));
            producer.routes.put(original, new HandoffRowRouting.Channels(previous));
          }
        }
        producer.output(original, stages, wire);
      }
    }

    // Validate every wrapper before changing the deployed graph.
    for (var change : changes.values()) change.prepare(loader);
    for (var change : changes.values()) change.install();
    String resourceChange = operatorResources.apply(stock);
    require(resourceChange == null, resourceChange);
  }

  private static int inputIndex(StreamEdge edge) {
    return edge.getTypeNumber() == 0 ? 0 : edge.getTypeNumber() - 1;
  }

  private static StreamEdge findEdge(StreamNode target, int producer, int input) {
    StreamEdge match = null;
    for (var edge : target.getInEdges()) {
      if (edge.getSourceId() == producer && edge.getTypeNumber() == input) {
        require(match == null, "ambiguous stock output at " + target.getOperatorName());
        match = edge;
      }
    }
    require(match != null, "stock input route not found at " + target.getOperatorName());
    return match;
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
    final List<FlinkStreamOperator<?>> input = new ArrayList<>();
    final Map<StreamEdge, StreamPartitioner<?>> routes = new HashMap<>();
    final Map<StreamEdge, EdgeOutput> outputs = new java.util.LinkedHashMap<>();
    final Map<StreamEdge, OutputTag<Object>> tags = new java.util.LinkedHashMap<>();
    TypeSerializer<?> wire;
    StreamOperatorFactory<?> factory;
    boolean nativeOperator;

    NodeChange(StreamNode stock, StreamNode nativeNode) {
      this.stock = stock;
      this.nativeNode = nativeNode;
      this.inputs = nativeNode.getTypeSerializersIn().clone();
    }

    void output(
        StreamEdge edge, List<FlinkStreamOperator<?>> stages, TypeSerializer<?> serializer) {
      outputs.put(edge, new EdgeOutput(stages, serializer));
    }

    List<FlinkStreamOperator<?>> outputStages() {
      if (outputs.isEmpty()) return List.of();
      var first = outputs.values().iterator().next();
      wire = first.serializer;
      if (outputs.values().stream().allMatch(first::sameAdapter)) return first.stages;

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
      factory = stockFactory;
      if (nativeOperator) {
        require(input.isEmpty(), "native operator has a row input at " + stock.getOperatorName());
        operator(nativeNode).fuseHandoffOutput(stages);
        candidate.setChainingStrategy(stockFactory.getChainingStrategy());
        factory = candidate;
        return;
      }
      if (input.isEmpty() && stages.isEmpty()) return;
      if (stockFactory.getClass() == SourceOperatorFactory.class) {
        factory = new HandoffSourceFactory((SourceOperatorFactory<?>) stockFactory, stages);
      } else if (stockFactory instanceof SimpleOperatorFactory
          && stockFactory.isLegacySource()
          && ((SimpleOperatorFactory<?>) stockFactory).getOperator().getClass()
              == StreamSource.class) {
        var source = (StreamSource<?, ?>) ((SimpleOperatorFactory<?>) stockFactory).getOperator();
        factory = SimpleOperatorFactory.of(new HandoffLegacySource(source, stages));
      } else {
        require(
            stock.getStateKeySerializer() == null
                && OneInputStreamOperator.class.isAssignableFrom(
                    stockFactory.getStreamOperatorClass(loader)),
            "cannot fuse a stock boundary at " + stock.getOperatorName());
        factory = HandoffOneInputFactory.of(stockFactory, input, stages);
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
