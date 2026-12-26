package tech.streamfusion.state;

import java.io.DataInputStream;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.flink.runtime.checkpoint.Checkpoints;
import org.apache.flink.runtime.checkpoint.OperatorState;
import org.apache.flink.runtime.jobgraph.OperatorID;

public final class AlignedCheckpointEvidence {
  private AlignedCheckpointEvidence() {}

  public static Set<OperatorID> stockManagedOperators(Path checkpoint) throws Exception {
    String pointer = Files.readString(checkpoint).trim();
    var path = Path.of(URI.create(pointer)).resolve("_metadata");
    try (var input = new DataInputStream(Files.newInputStream(path))) {
      var metadata =
          Checkpoints.loadCheckpointMetadata(
              input, AlignedCheckpointEvidence.class.getClassLoader(), pointer);
      return metadata.getOperatorStates().stream()
          .filter(
              operator ->
                  operator.getStates().stream()
                      .flatMap(subtask -> subtask.getManagedKeyedState().stream())
                      .anyMatch(AlignedRocksDBCheckpoint::stockKeyedState))
          .map(OperatorState::getOperatorID)
          .collect(Collectors.toSet());
    }
  }
}
