package tech.streamfusion.state;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.arrow.memory.RootAllocator;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.common.typeutils.base.IntSerializer;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.contrib.streaming.state.EmbeddedRocksDBStateBackend;
import org.apache.flink.contrib.streaming.state.RocksDBOptions;
import org.apache.flink.runtime.checkpoint.CheckpointProperties;
import org.apache.flink.runtime.checkpoint.CheckpointRetentionPolicy;
import org.apache.flink.runtime.checkpoint.Checkpoints;
import org.apache.flink.runtime.checkpoint.OperatorState;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.checkpoint.StateObjectCollection;
import org.apache.flink.runtime.checkpoint.channel.InputChannelInfo;
import org.apache.flink.runtime.checkpoint.metadata.CheckpointMetadata;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.state.IncrementalRemoteKeyedStateHandle;
import org.apache.flink.runtime.state.InputChannelStateHandle;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.runtime.state.VoidNamespaceSerializer;
import org.apache.flink.runtime.state.memory.ByteStreamStateHandle;
import org.apache.flink.runtime.state.storage.FileSystemCheckpointStorage;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.planner.plan.utils.KeySelectorUtil;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.Native;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.ArrowBatchSerializer;
import tech.streamfusion.operator.NativeColumnarFirstNOperator;
import tech.streamfusion.operator.RowDataArrowConverter;
import tech.streamfusion.operator.TaskOffHeapMemory;

class AlignedRocksDBCheckpointTest {
  private static final RowType KEY_TYPE = RowType.of(new BigIntType());
  private static final ValueStateDescriptor<Integer> COUNTER =
      new ValueStateDescriptor<>("counterState", IntSerializer.INSTANCE);

  @TempDir Path directory;

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void continuesFromStockRocksDBThenRestartsFromStreamFusionRocksDB(boolean incremental)
      throws Exception {
    var config = new Configuration();
    config.set(TaskManagerOptions.TASK_OFF_HEAP_MEMORY, MemorySize.parse("1g"));
    TaskOffHeapMemory.initialize(config);
    var stockBackend = new EmbeddedRocksDBStateBackend(incremental);
    stockBackend.setDbStoragePath(directory.toString());
    OperatorSubtaskState checkpoint;
    try (var stock = stockCounter(stockBackend)) {
      stock.setup(new RowDataSerializer(KEY_TYPE));
      stock.open();
      stock.processElement(new StreamRecord<>(GenericRowData.of(19L)));
      stock.processElement(new StreamRecord<>(GenericRowData.of(19L)));
      stock.processElement(new StreamRecord<>(GenericRowData.of(73L)));
      checkpoint = stock.snapshot(5, 0);
    }
    OperatorSubtaskState nativeCheckpoint;
    try {
      var handles = checkpoint.getManagedKeyedState();
      assertEquals(1, handles.size());
      var rocksDB =
          assertInstanceOf(IncrementalRemoteKeyedStateHandle.class, handles.iterator().next());
      assertEquals(!incremental, rocksDB.getSharedState().isEmpty());
      assertTrue(AlignedRocksDBCheckpoint.stockKeyedState(rocksDB));
      try (var target = nativeCounter(incremental)) {
        target.initializeState(checkpoint);
        target.open();
        assertEquals(List.of(19L, 73L), push(target, 19L, 19L, 73L));
        nativeCheckpoint = target.snapshot(6, 0);
      }
    } finally {
      checkpoint.discardState();
    }
    try {
      var handles = nativeCheckpoint.getManagedKeyedState();
      assertEquals(1, handles.size());
      assertFalse(AlignedRocksDBCheckpoint.stockKeyedState(handles.iterator().next()));
      try (var restored = nativeCounter(incremental)) {
        restored.initializeState(nativeCheckpoint);
        restored.open();
        assertEquals(List.of(73L, 11L), push(restored, 19L, 73L, 73L, 11L));
      }
    } finally {
      nativeCheckpoint.discardState();
    }
  }

  @Test
  void importsHeapTimerPartitionsThroughTheReleasedFlinkReader() throws Exception {
    var backend = new EmbeddedRocksDBStateBackend(true);
    backend.setDbStoragePath(directory.toString());
    try (var stock = stockCounter(backend)) {
      stock.setup(new RowDataSerializer(KEY_TYPE));
      stock.open();
      var operator = (AbstractStreamOperator<?>) stock.getOperator();
      var keyed =
          (org.apache.flink.runtime.state.CheckpointableKeyedStateBackend<RowData>)
              operator.<RowData>getKeyedStateBackend();
      var input =
          new ArrayList<org.apache.flink.runtime.state.KeyGroupStatePartitionStreamProvider>();
      var selector =
          KeySelectorUtil.getRowDataSelector(
              getClass().getClassLoader(), new int[] {0}, InternalTypeInfo.of(KEY_TYPE));
      for (long id : new long[] {19, 73}) {
        var key = selector.getKey(GenericRowData.of(id));
        int group =
            org.apache.flink.runtime.state.KeyGroupRangeAssignment.assignToKeyGroup(key, 128);
        input.add(
            new org.apache.flink.runtime.state.KeyGroupStatePartitionStreamProvider(
                new java.io.ByteArrayInputStream(timerPartition(key)), group));
      }
      tech.streamfusion.compat.FlinkStateBackendCompat.restoreStockCheckpointTimers(
          keyed, input, 128, getClass().getClassLoader());
      try (var timers =
          StockTimerSnapshot.<RowData, Long>iterator(keyed, "_timer_state/event_window")) {
        var restored = new java.util.HashMap<Long, Long>();
        while (timers.hasNext()) {
          var timer = timers.next();
          restored.put(timer.getKey().getLong(0), timer.getTimestamp());
        }
        assertEquals(Map.of(19L, 500L, 73L, 500L), restored);
      }
      try (var timers =
          StockTimerSnapshot.<RowData, Long>iterator(keyed, "_timer_state/processing_window")) {
        assertTrue(timers.hasNext());
        assertEquals(750L, timers.next().getTimestamp());
        assertTrue(timers.hasNext());
        assertEquals(750L, timers.next().getTimestamp());
        assertFalse(timers.hasNext());
      }
      var key = selector.getKey(GenericRowData.of(19L));
      int group =
          org.apache.flink.runtime.state.KeyGroupRangeAssignment.assignToKeyGroup(key, 128);
      var mismatched =
          new org.apache.flink.runtime.state.KeyGroupStatePartitionStreamProvider(
              new java.io.ByteArrayInputStream(timerPartition(key)), group ^ 1);
      var failure =
          assertThrows(
              IOException.class,
              () -> tech.streamfusion.compat.FlinkStateBackendCompat.restoreStockCheckpointTimers(
                  keyed, List.of(mismatched), 128, getClass().getClassLoader()));
      assertTrue(failure.getMessage().contains("belongs to key group"), failure.getMessage());
    }
  }

  private static byte[] timerPartition(RowData key) throws IOException {
    var keySerializer = new RowDataSerializer(KEY_TYPE);
    var namespace = org.apache.flink.api.common.typeutils.base.LongSerializer.INSTANCE;
    var snapshot =
        new org.apache.flink.streaming.api.operators.InternalTimersSnapshot<>(
            keySerializer,
            namespace,
            java.util.Set.of(
                new org.apache.flink.streaming.api.operators.TimerHeapInternalTimer<>(
                    500, key, 501L)),
            java.util.Set.of(
                new org.apache.flink.streaming.api.operators.TimerHeapInternalTimer<>(
                    750, key, 751L)));
    var data = new org.apache.flink.core.memory.DataOutputSerializer(128);
    int version =
        org.apache.flink.streaming.api.operators.InternalTimerServiceSerializationProxy.VERSION;
    new org.apache.flink.core.io.PostVersionedIOReadableWritable() {
      @Override
      public int getVersion() {
        return version;
      }

      @Override
      protected void read(org.apache.flink.core.memory.DataInputView input, boolean wasVersioned) {
        throw new UnsupportedOperationException();
      }
    }.write(data);
    data.writeInt(1);
    data.writeUTF("window");
    org.apache.flink.streaming.api.operators.InternalTimersSnapshotReaderWriters
        .getWriterForVersion(version, snapshot, keySerializer, namespace)
        .writeTimersSnapshot(data);
    return data.getCopyOfBuffer();
  }

  @Test
  void readsOriginalCheckpointMetadataAndRejectsInputChannelState() throws Exception {
    var operator = new OperatorState(new OperatorID(), 1, 1);
    var checkpoint =
        new CheckpointMetadata(
            7,
            List.of(operator),
            List.of(),
            CheckpointProperties.forCheckpoint(CheckpointRetentionPolicy.NEVER_RETAIN_AFTER_TERMINATION));
    var provider = new FileSystemCheckpointStorage(directory.toUri().toString());
    var projected =
        new CanonicalCheckpointStorage(
            provider,
            new OperatorIdentityProjection(
                Map.of(new OperatorID().toHexString(), operator.getOperatorID().toHexString())),
            true);
    var storage = provider.createCheckpointStorage(new JobID());
    storage.initializeBaseLocationsForCheckpoint();
    var alignedLocation = storage.initializeLocationForCheckpoint(7);
    String pointer;
    try (var stream = alignedLocation.createMetadataOutputStream()) {
      Checkpoints.storeCheckpointMetadata(checkpoint, stream);
      pointer = stream.closeAndFinalizeCheckpoint().getExternalPointer();
    }
    try (var raw = provider.resolveCheckpoint(pointer).getMetadataHandle().openInputStream();
        var read = projected.resolveCheckpoint(pointer).getMetadataHandle().openInputStream()) {
      assertArrayEquals(raw.readAllBytes(), read.readAllBytes());
    }
    operator.putState(
        0,
        OperatorSubtaskState.builder()
            .setInputChannelState(
                new StateObjectCollection<>(
                    List.of(
                        new InputChannelStateHandle(
                            new InputChannelInfo(0, 0),
                            new ByteStreamStateHandle("buffer", new byte[] {1}),
                            List.of(0L)))))
            .build());
    var unalignedLocation = storage.initializeLocationForCheckpoint(8);
    String unaligned;
    try (var stream = unalignedLocation.createMetadataOutputStream()) {
      Checkpoints.storeCheckpointMetadata(checkpoint, stream);
      unaligned = stream.closeAndFinalizeCheckpoint().getExternalPointer();
    }
    var failure =
        assertThrows(
            IOException.class,
            () -> {
              try (var read =
                  projected.resolveCheckpoint(unaligned).getMetadataHandle().openInputStream()) {
                read.read();
              }
            });
    assertTrue(failure.getMessage().contains(operator.getOperatorID().toHexString()));
  }

  private static KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData> stockCounter(
      EmbeddedRocksDBStateBackend backend) throws Exception {
    var type = InternalTypeInfo.of(KEY_TYPE);
    var selector =
        KeySelectorUtil.getRowDataSelector(
            AlignedRocksDBCheckpointTest.class.getClassLoader(), new int[] {0}, type);
    var harness =
        new KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData>(
            new Counter(), selector, selector.getProducedType(), 128, 1, 0);
    harness.setStateBackend(backend);
    return harness;
  }

  private KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch> nativeCounter(
      boolean incremental) throws Exception {
    var config = new Configuration();
    config.set(CheckpointingOptions.INCREMENTAL_CHECKPOINTS, incremental);
    config.set(RocksDBOptions.LOCAL_DIRECTORIES, directory.toString());
    var delegate = new RocksDBNativeStateBackend(config, getClass().getClassLoader());
    var operator =
        new NativeColumnarFirstNOperator(
            new int[] {0}, new int[] {Native.STOCK_KEY_PROJECTION, -1}, 3, false, 0, 128);
    var contract = new StockFirstNStateContract(new RowDataSerializer(KEY_TYPE), KEY_TYPE, false);
    operator.setStockStateContract(contract);
    var harness =
        new KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch>(
            operator, ignored -> 0, Types.INT, 128, 1, 0);
    var id = harness.getStreamConfig().getOperatorID().toHexString();
    harness.setStateBackend(
        new CanonicalStateBackend(
            delegate,
            Map.of(
                id,
                new CanonicalStateBackend.BoundContract(
                    operator.getClass().getSimpleName(), contract)),
            true));
    harness.setup(new ArrowBatchSerializer());
    return harness;
  }

  private static List<Long> push(
      KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch> harness,
      long... keys)
      throws Exception {
    try (var allocator = new RootAllocator()) {
      var rows = new ArrayList<RowData>();
      for (long key : keys) rows.add(GenericRowData.of(key));
      harness.processElement(
          new StreamRecord<>(new ArrowBatch(RowDataArrowConverter.write(rows, KEY_TYPE, allocator))));
      var result = new ArrayList<Long>();
      for (var batch : harness.extractOutputValues()) {
        try (var root = batch.root()) {
          for (var row : RowDataArrowConverter.read(root, KEY_TYPE)) result.add(row.getLong(0));
        }
      }
      harness.getOutput().clear();
      return result;
    }
  }

  private static final class Counter extends AbstractStreamOperator<RowData>
      implements OneInputStreamOperator<RowData, RowData> {
    @Override
    public void processElement(StreamRecord<RowData> element) throws Exception {
      var state = getPartitionedState(VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, COUNTER);
      Integer count = state.value();
      state.update(count == null ? 1 : count + 1);
    }
  }
}
