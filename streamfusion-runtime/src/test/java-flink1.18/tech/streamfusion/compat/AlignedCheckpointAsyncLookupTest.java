package tech.streamfusion.compat;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.util.ArrayList;
import java.util.List;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.datastream.AsyncDataStream;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import org.apache.flink.streaming.api.operators.async.AsyncWaitOperatorFactory;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.Test;
import tech.streamfusion.arrow.ArrowConversion;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.ArrowBatchSerializer;
import tech.streamfusion.operator.NativeAsyncLookupHandoffOperator;

class AlignedCheckpointAsyncLookupTest {
  private static final RowType TYPE = RowType.of(new BigIntType());

  @Test
  void replaysStockAsyncQueueOnceInWatermarkOrder() throws Exception {
    var serializer = new RowDataSerializer(TYPE);
    var factory =
        new AsyncWaitOperatorFactory<RowData, RowData>(
            new Lookup(false), 30_000, 4, AsyncDataStream.OutputMode.ORDERED);
    OperatorSubtaskState stockCheckpoint;
    try (var stock = new OneInputStreamOperatorTestHarness<>(factory, serializer)) {
      stock.open();
      stock.processElement(new StreamRecord<>(GenericRowData.of(11L)));
      stock.processWatermark(new Watermark(500));
      stock.processElement(new StreamRecord<>(GenericRowData.of(23L)));
      stockCheckpoint = stock.snapshot(1, 0);
    }
    try {
      assertFalse(stockCheckpoint.getManagedOperatorState().isEmpty());
      OperatorSubtaskState nativeCheckpoint;
      try (var target = nativeLookup(serializer)) {
        target.initializeState(stockCheckpoint);
        target.open();
        assertEquals(List.of(111L, new Watermark(500), 123L), results(target));
        nativeCheckpoint = target.snapshot(2, 0);
      }
      try {
        try (var resumed = nativeLookup(serializer)) {
          resumed.initializeState(nativeCheckpoint);
          resumed.open();
          assertEquals(List.of(), results(resumed));
        }
      } finally {
        nativeCheckpoint.discardState();
      }
    } finally {
      stockCheckpoint.discardState();
    }
  }

  private static OneInputStreamOperatorTestHarness<ArrowBatch, ArrowBatch> nativeLookup(
      RowDataSerializer serializer) throws Exception {
    var batches = new ArrowBatchSerializer();
    var harness =
        new OneInputStreamOperatorTestHarness<>(
            new NativeAsyncLookupHandoffOperator(
                new Lookup(true), TYPE, TYPE, 4, 30_000, serializer),
            batches);
    harness.setup(batches);
    return harness;
  }

  private static List<Object> results(
      OneInputStreamOperatorTestHarness<ArrowBatch, ArrowBatch> harness) {
    var output = new ArrayList<Object>();
    for (Object event : harness.getOutput()) {
      if (event instanceof StreamRecord) {
        try (var batch = ((ArrowBatch) ((StreamRecord<?>) event).getValue()).root()) {
          var reader = ArrowConversion.createArrowReader(batch, TYPE);
          for (int i = 0; i < batch.getRowCount(); i++) output.add(reader.read(i).getLong(0));
        }
      } else {
        output.add(event);
      }
    }
    return output;
  }

  private static final class Lookup extends RichAsyncFunction<RowData, RowData> {
    private final boolean ready;

    Lookup(boolean ready) {
      this.ready = ready;
    }

    @Override
    public void asyncInvoke(RowData probe, ResultFuture<RowData> result) {
      if (ready) result.complete(List.of(GenericRowData.of(probe.getLong(0) + 100)));
    }
  }
}
