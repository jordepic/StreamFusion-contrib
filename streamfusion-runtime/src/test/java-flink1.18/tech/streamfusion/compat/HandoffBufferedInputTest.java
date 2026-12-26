package tech.streamfusion.compat;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;

import java.util.ArrayList;
import java.util.List;
import org.apache.arrow.memory.RootAllocator;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.SimpleOperatorFactory;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.ArrowToRowDataOperator;
import tech.streamfusion.operator.RowDataArrowConverter;

class HandoffBufferedInputTest {
  @ParameterizedTest
  @CsvSource({"false,false", "true,false", "false,true", "true,true"})
  void stockSinkCanRetainRowsAfterSeveralBatchesClose(boolean strings, boolean reuse)
      throws Exception {
    var type =
        strings ? RowType.of(new BigIntType(), new VarCharType()) : RowType.of(new BigIntType());
    var sink = new BufferingSink();
    var factory =
        HandoffOperatorFactory.of(
            SimpleOperatorFactory.of(sink),
            new ArrowToRowDataOperator[] {new ArrowToRowDataOperator(type)},
            new TypeSerializer<?>[] {new RowDataSerializer(type)},
            List.of());
    try (var allocator = new RootAllocator();
        var harness = new OneInputStreamOperatorTestHarness<>(factory, 1, 1, 0)) {
      if (reuse) harness.getExecutionConfig().enableObjectReuse();
      harness.open();
      var kinds = RowKind.values();
      for (int offset = 0; offset < kinds.length; offset += 2) {
        var rows = new ArrayList<RowData>();
        for (int index = offset; index < offset + 2; index++) {
          var row =
              strings
                  ? GenericRowData.of(
                      (long) index, index == 1 ? null : StringData.fromString("值" + index))
                  : GenericRowData.of((long) index);
          row.setRowKind(kinds[index]);
          rows.add(row);
        }
        var batch = RowDataArrowConverter.write(rows, type, allocator, true);
        harness.processElement(new StreamRecord<>(new ArrowBatch(batch)));
      }
      assertEquals(0, allocator.getAllocatedMemory());
      assertEquals(kinds.length, sink.rows.size());
      assertNotSame(sink.rows.get(0), sink.rows.get(1));
      assertNotSame(sink.rows.get(2), sink.rows.get(3));
      for (int index = 0; index < kinds.length; index++) {
        var row = sink.rows.get(index);
        assertEquals(index, row.getLong(0));
        assertEquals(kinds[index], row.getRowKind());
        if (strings)
          assertEquals(
              index == 1 ? null : "值" + index,
              row.isNullAt(1) ? null : row.getString(1).toString());
      }
    }
  }

  private static final class BufferingSink extends AbstractStreamOperator<Void>
      implements OneInputStreamOperator<RowData, Void> {
    private final List<RowData> rows = new ArrayList<>();

    @Override
    public void processElement(StreamRecord<RowData> record) {
      rows.add(record.getValue());
    }
  }
}
