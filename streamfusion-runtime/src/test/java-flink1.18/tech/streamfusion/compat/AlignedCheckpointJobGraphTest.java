package tech.streamfusion.compat;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import org.apache.flink.api.common.JobID;
import org.apache.flink.runtime.OperatorIDPair;
import org.apache.flink.runtime.io.network.partition.ResultPartitionType;
import org.apache.flink.runtime.jobgraph.DistributionPattern;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.junit.jupiter.api.Test;

class AlignedCheckpointJobGraphTest {
  private static final JobVertexID SOURCE_ID = new JobVertexID(11, 12);
  private static final JobVertexID SINK_ID = new JobVertexID(13, 14);
  private static final OperatorID SOURCE = new OperatorID(15, 16);
  private static final OperatorID SINK = new OperatorID(17, 18);

  @Test
  void sameDeployedGraphCanHaveFreshJobAndExchangeIds() {
    assertNull(
        AlignedCheckpointJobGraph.difference(graph(SINK, 4, "FORWARD"), graph(SINK, 4, "FORWARD")));
  }

  @Test
  void rejectsChangesToStateOwnershipParallelismAndRouting() {
    JobGraph stock = graph(SINK, 4, "FORWARD");
    assertTrue(
        AlignedCheckpointJobGraph.difference(stock, graph(new OperatorID(), 4, "FORWARD"))
            .contains("operator identities"));
    assertTrue(
        AlignedCheckpointJobGraph.difference(stock, graph(SINK, 8, "REBALANCE"))
            .contains("parallelism"));
    assertTrue(
        AlignedCheckpointJobGraph.difference(stock, graph(SINK, 4, "REBALANCE"))
            .contains("input routes"));
  }

  @Test
  void rejectsAnAddedTransposeVertex() {
    JobGraph stock = graph(SINK, 4, "FORWARD");
    JobGraph accelerated = graph(SINK, 4, "FORWARD");
    accelerated.addVertex(new JobVertex("RowToColumn"));
    assertTrue(AlignedCheckpointJobGraph.difference(stock, accelerated).contains("vertex count"));
  }

  private static JobGraph graph(OperatorID sinkId, int sinkParallelism, String strategy) {
    var source = new JobVertex("Source", SOURCE_ID, List.of(OperatorIDPair.of(SOURCE, null)));
    source.setParallelism(4);
    var sink = new JobVertex("Sink", SINK_ID, List.of(OperatorIDPair.of(sinkId, null)));
    sink.setParallelism(sinkParallelism);
    sink.connectNewDataSetAsInput(
            source,
            strategy.equals("FORWARD")
                ? DistributionPattern.POINTWISE
                : DistributionPattern.ALL_TO_ALL,
            ResultPartitionType.PIPELINED)
        .setShipStrategyName(strategy);
    return new JobGraph(new JobID(), "restore", source, sink);
  }
}
