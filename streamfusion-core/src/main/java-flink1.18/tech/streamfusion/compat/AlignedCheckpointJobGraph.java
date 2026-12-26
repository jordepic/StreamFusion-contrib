package tech.streamfusion.compat;

import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;
import org.apache.flink.runtime.jobgraph.JobEdge;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.api.graph.StreamGraphHasherV2;
import org.apache.flink.util.StringUtils;

/** Compares the deployed Flink 1.18 topology, independent of operator implementation and wire type. */
public final class AlignedCheckpointJobGraph {
  private AlignedCheckpointJobGraph() {}

  /** Returns the first change a deployment check would need to accept, or null for the same graph. */
  public static String difference(JobGraph stock, JobGraph accelerated) {
    if (stock.getNumberOfVertices() != accelerated.getNumberOfVertices()) {
      return "job vertex count changed from "
          + stock.getNumberOfVertices()
          + " to "
          + accelerated.getNumberOfVertices();
    }
    for (JobVertex original : stock.getVertices()) {
      JobVertex replacement = accelerated.findVertexByID(original.getID());
      String label = original.getName() + " (" + original.getID() + ")";
      if (replacement == null) return "missing Flink job vertex " + label;
      if (!original.getName().equals(replacement.getName())) return "renamed job vertex " + label;
      if (!operatorIds(original).equals(operatorIds(replacement))) {
        return "operator identities or chaining changed in " + label;
      }
      if (original.getParallelism() != replacement.getParallelism()
          || original.getMaxParallelism() != replacement.getMaxParallelism()) {
        return "parallelism or key-group limit changed in " + label;
      }
      if (!sameResources(original, replacement)) return "resource assignment changed in " + label;
      if (!sameInputs(original.getInputs(), replacement.getInputs())) {
        return "input routes changed in " + label;
      }
    }
    return null;
  }

  static String operatorResourceDifference(StreamGraph stock, StreamGraph accelerated) {
    return operatorResources(stock).apply(accelerated);
  }

  static java.util.function.Function<StreamGraph, String> operatorResources(StreamGraph stock) {
    var resources = resourceAssignments(stock);
    return accelerated -> {
      var replacements = resourceAssignments(accelerated);
      for (var entry : resources.entrySet()) {
        var replacement = replacements.get(entry.getKey());
        if (replacement == null)
          return "operator identity or chaining changed for " + entry.getKey();
        if (!entry.getValue().equals(replacement))
          return "operator resource assignment changed for " + entry.getKey();
      }
      return null;
    };
  }

  private static java.util.Map<String, List<org.apache.flink.api.common.operators.ResourceSpec>>
      resourceAssignments(StreamGraph graph) {
    var hasher = new StreamGraphHasherV2();
    var assignments =
        new java.util.LinkedHashMap<
            String, List<org.apache.flink.api.common.operators.ResourceSpec>>();
    hasher
        .traverseStreamGraphAndGenerateHashes(graph)
        .forEach(
            (id, hash) -> {
              var node = graph.getStreamNode(id);
              assignments.put(
                  node.getOperatorName() + " (" + StringUtils.byteToHexString(hash) + ")",
                  List.of(node.getMinResources(), node.getPreferredResources()));
            });
    return assignments;
  }

  private static List<List<String>> operatorIds(JobVertex vertex) {
    return vertex.getOperatorIDs().stream()
        .map(
            ids ->
                List.of(
                    ids.getGeneratedOperatorID().toHexString(),
                    ids.getUserDefinedOperatorID().map(id -> id.toHexString()).orElse("")))
        .collect(Collectors.toList());
  }

  private static boolean sameResources(JobVertex stock, JobVertex accelerated) {
    if (!stock.getMinResources().equals(accelerated.getMinResources())
        || !stock.getPreferredResources().equals(accelerated.getPreferredResources())) return false;
    var stockLocations = stock.getCoLocationGroup();
    var acceleratedLocations = accelerated.getCoLocationGroup();
    if ((stockLocations == null) != (acceleratedLocations == null)
        || stockLocations != null
            && !stockLocations.getVertexIds().equals(acceleratedLocations.getVertexIds())) return false;
    var stockSlots = stock.getSlotSharingGroup();
    var acceleratedSlots = accelerated.getSlotSharingGroup();
    if (stockSlots == null || acceleratedSlots == null) return stockSlots == acceleratedSlots;
    return stockSlots.getJobVertexIds().equals(acceleratedSlots.getJobVertexIds())
        && stockSlots.getResourceProfile().equals(acceleratedSlots.getResourceProfile());
  }

  private static boolean sameInputs(List<JobEdge> stock, List<JobEdge> accelerated) {
    if (stock.size() != accelerated.size()) return false;
    for (int index = 0; index < stock.size(); index++) {
      JobEdge before = stock.get(index);
      JobEdge after = accelerated.get(index);
      var source = before.getSource();
      var replacement = after.getSource();
      var producer = source.getProducer();
      var nextProducer = replacement.getProducer();
      if (!producer.getID().equals(nextProducer.getID())
          || producer.getProducedDataSets().indexOf(source)
              != nextProducer.getProducedDataSets().indexOf(replacement)
          || source.getResultType() != replacement.getResultType()
          || before.getDistributionPattern() != after.getDistributionPattern()
          || before.isForward() != after.isForward()
          || before.isBroadcast() != after.isBroadcast()
          || !Objects.equals(before.getShipStrategyName(), after.getShipStrategyName())) return false;
    }
    return true;
  }
}
