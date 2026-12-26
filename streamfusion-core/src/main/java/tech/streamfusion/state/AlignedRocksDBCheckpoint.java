package tech.streamfusion.state;

import java.io.IOException;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.runtime.checkpoint.metadata.CheckpointMetadata;
import org.apache.flink.runtime.state.IncrementalRemoteKeyedStateHandle;
import org.apache.flink.runtime.state.KeyedStateHandle;
import tech.streamfusion.compat.StateCompat;

/** The stock RocksDB checkpoint payload can be opened by the existing stock-state reader. */
final class AlignedRocksDBCheckpoint {
  static final ConfigOption<Boolean> ENABLED =
      ConfigOptions.key("streamfusion.flink118.aligned-checkpoint-import")
          .booleanType()
          .defaultValue(false);

  private AlignedRocksDBCheckpoint() {}

  static boolean stockKeyedState(KeyedStateHandle handle) {
    if (handle instanceof IncrementalRemoteKeyedStateHandle) {
      var incremental = (IncrementalRemoteKeyedStateHandle) handle;
      return !RocksDBNativeSnapshotStrategy.isNativeMeta(StateCompat.metaHandle(incremental));
    }
    return false;
  }

  static void validate(CheckpointMetadata metadata) throws IOException {
    for (var operator : metadata.getOperatorStates()) {
      for (var subtask : operator.getStates()) {
        if (!subtask.getInputChannelState().isEmpty()
            || !subtask.getResultSubpartitionState().isEmpty()) {
          throw new IOException(
              "Flink 1.18 RocksDB checkpoint import requires an aligned checkpoint. "
                  + "Checkpoint "
                  + metadata.getCheckpointId()
                  + " contains in-flight channel data for operator "
                  + operator.getOperatorID());
        }
      }
    }
  }
}
