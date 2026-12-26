package tech.streamfusion.operator;

import java.util.ArrayList;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import org.apache.flink.streaming.runtime.streamrecord.StreamElement;
import org.apache.flink.streaming.runtime.streamrecord.StreamElementSerializer;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;

/** Replays the released Flink 1.18 async lookup queue before processing new Arrow batches. */
public final class NativeAsyncLookupHandoffOperator extends NativeAsyncLookupJoinOperator {
  private final TypeSerializer<RowData> serializer;
  private final int capacity;
  private transient ListState<StreamElement> restoredQueue;

  public NativeAsyncLookupHandoffOperator(
      RichAsyncFunction<RowData, RowData> runner,
      RowType probeType,
      RowType resultType,
      int capacity,
      long timeoutMillis,
      TypeSerializer<RowData> serializer) {
    super(runner, probeType, resultType, capacity, timeoutMillis);
    this.capacity = capacity;
    this.serializer = serializer;
  }

  @Override
  public void initializeState(StateInitializationContext context) throws Exception {
    super.initializeState(context);
    if (context.isRestored())
      restoredQueue =
          context
              .getOperatorStateStore()
              .getListState(
                  new ListStateDescriptor<>(
                      "_async_wait_operator_state_", new StreamElementSerializer<>(serializer)));
  }

  @Override
  protected void afterLookupOpen() throws Exception {
    if (restoredQueue == null) return;
    var probes = new ArrayList<RowData>();
    for (var element : restoredQueue.get()) {
      if (element.isRecord()) {
        probes.add(serializer.copy(element.<RowData>asRecord().getValue()));
        if (probes.size() == capacity) {
          lookup(probes);
          probes.clear();
        }
      } else {
        if (!probes.isEmpty()) {
          lookup(probes);
          probes.clear();
        }
        if (element.isWatermark()) processWatermark(element.asWatermark());
        else if (element.isLatencyMarker()) processLatencyMarker(element.asLatencyMarker());
        else
          throw new IllegalStateException("Unexpected Flink async lookup queue entry " + element);
      }
    }
    if (!probes.isEmpty()) lookup(probes);
    restoredQueue.clear();
    restoredQueue = null;
  }
}
