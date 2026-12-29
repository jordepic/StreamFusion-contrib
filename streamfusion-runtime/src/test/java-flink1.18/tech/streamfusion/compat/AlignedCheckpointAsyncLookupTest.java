package tech.streamfusion.compat;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.datastream.AsyncDataStream;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import org.apache.flink.streaming.api.operators.async.AsyncWaitOperatorFactory;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.RowType;
import org.example.canonical.CanonicalFixtureFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.streamfusion.CheckpointHandoffFixture;
import tech.streamfusion.arrow.ArrowConversion;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.ArrowBatchSerializer;
import tech.streamfusion.operator.NativeAsyncLookupHandoffOperator;

class AlignedCheckpointAsyncLookupTest {
  private static final RowType TYPE = RowType.of(new BigIntType());

  @TempDir Path directory;

  @ParameterizedTest
  @CsvSource({"INNER,ORDERED", "LEFT,ALLOW_UNORDERED"})
  @Timeout(90)
  void stockSqlRestoresPendingLookupsWithTheReleasedRetryPolicy(String join, String outputMode)
      throws Exception {
    boolean left = join.equals("LEFT");
    Files.write(
        directory.resolve("input.csv"),
        List.of("INSERT,1", "INSERT,2", left ? "INSERT,9" : "INSERT,3", "INSERT,4", "INSERT,0"));
    var output = Files.createDirectory(directory.resolve("committed"));
    String query =
        "INSERT INTO output_rows SELECT /*+ LOOKUP('table'='D', 'retry-predicate'='lookup_miss',"
            + " 'retry-strategy'='fixed_delay', 'fixed-delay'='1 ms', 'max-attempts'='2') */"
            + " B.k, CAST(CHAR_LENGTH(D.val) AS BIGINT) FROM input_rows AS B"
            + " "
            + join
            + " JOIN dim FOR SYSTEM_TIME AS OF B.pt AS D ON B.k = D.k";
    try (var fixture = new CheckpointHandoffFixture(directory.resolve("checkpoints"), true)) {
      var stock =
          fixture.submit(
              query, table -> registerTables(table, 2, "never", outputMode), null, false);
      awaitSource(2);
      var graph = fixture.vertices(stock);
      var checkpoint = fixture.checkpoint(stock);
      assertEquals(List.of(), committed(output));
      fixture.cancelAndWait(stock);

      var handoff =
          fixture.submit(
              query,
              table -> registerTables(table, 3, "miss-once", outputMode),
              checkpoint,
              true,
              "NativeAsyncLookupHandoffOperator");
      assertEquals(graph, fixture.vertices(handoff));
      awaitSource(3);
      var next = fixture.checkpoint(handoff);
      awaitCommitted(output, List.of("+I|1|6", "+I|2|8", left ? "+I|9|null" : "+I|3|5"));
      fixture.cancelAndWait(handoff);

      var resumed =
          fixture.submit(
              query,
              table -> registerTables(table, 4, "miss-once", outputMode),
              next,
              true,
              "NativeAsyncLookupHandoffOperator");
      assertEquals(graph, fixture.vertices(resumed));
      awaitSource(4);
      fixture.checkpoint(resumed);
      awaitCommitted(
          output,
          left
              ? List.of("+I|1|6", "+I|2|8", "+I|4|6", "+I|9|null")
              : List.of("+I|1|6", "+I|2|8", "+I|3|5", "+I|4|6"));
      fixture.cancelAndWait(resumed);
    }
  }

  private void registerTables(TableEnvironment table, int limit, String mode, String outputMode) {
    table.getConfig().set("table.exec.async-lookup.output-mode", outputMode);
    table.executeSql(
        "CREATE TABLE input_rows(k BIGINT,pt AS PROCTIME()) WITH ('connector'='canonical-fixture',"
            + "'input'='"
            + sqlPath("input.csv")
            + "','insert-only'='true','limit'='"
            + limit
            + "','ready'='"
            + sqlPath("ready-" + limit)
            + "')");
    table.executeSql(
        "CREATE TABLE dim(k BIGINT,val STRING) WITH ('connector'='test-lookup-async',"
            + "'test-mode'='"
            + mode
            + "')");
    table.executeSql(
        "CREATE TABLE output_rows(k BIGINT,v BIGINT) WITH ('connector'='canonical-fixture',"
            + "'output'='"
            + sqlPath("committed")
            + "','witness'='"
            + sqlPath("witness")
            + "')");
  }

  private String sqlPath(String file) {
    return directory.resolve(file).toString().replace("'", "''");
  }

  private void awaitSource(int limit) throws Exception {
    var marker = directory.resolve("ready-" + limit);
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
    while (!Files.exists(marker) && System.nanoTime() < deadline) Thread.sleep(20);
    assertTrue(Files.exists(marker), "Source reached row " + limit);
  }

  private static List<String> committed(Path output) throws Exception {
    return CanonicalFixtureFactory.committedRows(
            output, RowType.of(new BigIntType(), new BigIntType()))
        .stream()
        .sorted()
        .collect(Collectors.toList());
  }

  private static void awaitCommitted(Path output, List<String> expected) throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    List<String> rows;
    do {
      rows = committed(output);
      if (rows.equals(expected)) return;
      Thread.sleep(20);
    } while (System.nanoTime() < deadline);
    assertEquals(expected, rows);
  }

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
