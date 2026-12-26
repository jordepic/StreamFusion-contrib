package tech.streamfusion.compat;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import org.apache.flink.core.memory.DataInputViewStreamWrapper;
import org.apache.flink.runtime.state.CheckpointableKeyedStateBackend;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.runtime.state.KeyGroupStatePartitionStreamProvider;
import org.apache.flink.runtime.state.KeyGroupedInternalPriorityQueue;
import org.apache.flink.streaming.api.operators.InternalTimersSnapshotReaderWriters;
import org.apache.flink.streaming.api.operators.TimerHeapInternalTimer;
import org.apache.flink.streaming.api.operators.TimerSerializer;
import org.apache.flink.table.data.RowData;

/** Loads Flink's heap timer snapshots into the stock projection used by the state contracts. */
final class StockCheckpointTimers {
  // PostVersionedIOReadableWritable writes this marker before the timer writer version.
  static final int VERSIONED_HEADER = 0xf1cd859f;

  private StockCheckpointTimers() {}

  static void restore(
      CheckpointableKeyedStateBackend<RowData> backend,
      Iterable<KeyGroupStatePartitionStreamProvider> partitions,
      int maxParallelism,
      ClassLoader loader)
      throws Exception {
    Map<String, TimerQueue> queues = new HashMap<>();
    for (var partition : partitions) {
      var stream = new DataInputViewStreamWrapper(partition.getStream());
      if (stream.readInt() != VERSIONED_HEADER)
        throw new IOException("Invalid Flink 1.18 raw timer snapshot header");
      int version = stream.readInt();
      var reader =
          InternalTimersSnapshotReaderWriters.<RowData, Object>getReaderForVersion(version, loader);
      int services = stream.readInt();
      if (services < 0) throw new IOException("Invalid Flink raw timer service count");
      for (int index = 0; index < services; index++) {
        String name = stream.readUTF();
        var snapshot = reader.readTimersSnapshot(stream);
        var serializer =
            new TimerSerializer<>(
                snapshot.getKeySerializerSnapshot().restoreSerializer(),
                snapshot.getNamespaceSerializerSnapshot().restoreSerializer());
        restoreQueue(
            backend,
            queues,
            "_timer_state/event_" + name,
            serializer,
            snapshot.getEventTimeTimers(),
            partition.getKeyGroupId(),
            maxParallelism);
        restoreQueue(
            backend,
            queues,
            "_timer_state/processing_" + name,
            serializer,
            snapshot.getProcessingTimeTimers(),
            partition.getKeyGroupId(),
            maxParallelism);
      }
    }
  }

  private static void restoreQueue(
      CheckpointableKeyedStateBackend<RowData> backend,
      Map<String, TimerQueue> queues,
      String name,
      TimerSerializer<RowData, Object> serializer,
      Set<TimerHeapInternalTimer<RowData, Object>> timers,
      int keyGroup,
      int maxParallelism)
      throws IOException {
    var queue =
        queues.computeIfAbsent(
            name, key -> new TimerQueue(serializer, backend.create(key, serializer, true)));
    if (!queue.serializer.equals(serializer))
      throw new IOException("Stock Flink timer serializer changed between key groups for " + name);
    for (var timer : timers) {
      int actual = KeyGroupRangeAssignment.assignToKeyGroup(timer.getKey(), maxParallelism);
      if (actual != keyGroup)
        throw new IOException(
            "Stock Flink timer "
                + name
                + " belongs to key group "
                + actual
                + " but was checkpointed in "
                + keyGroup);
      queue.entries.add(timer);
    }
  }

  private static final class TimerQueue {
    final TimerSerializer<RowData, Object> serializer;
    final KeyGroupedInternalPriorityQueue<TimerHeapInternalTimer<RowData, Object>> entries;

    TimerQueue(
        TimerSerializer<RowData, Object> serializer,
        KeyGroupedInternalPriorityQueue<TimerHeapInternalTimer<RowData, Object>> entries) {
      this.serializer = serializer;
      this.entries = entries;
    }
  }
}
