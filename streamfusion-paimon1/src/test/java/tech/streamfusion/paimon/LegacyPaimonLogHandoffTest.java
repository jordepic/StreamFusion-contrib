package tech.streamfusion.paimon;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.flink.sink.Committable;
import org.apache.paimon.flink.sink.CommittableTypeInfo;
import org.apache.paimon.flink.sink.LogOffsetCommittable;
import org.apache.paimon.flink.sink.LogSinkFunction;
import org.apache.paimon.flink.sink.RowDataStoreWriteOperator;
import org.apache.paimon.flink.sink.StoreSinkWriteImpl;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.SinkRecord;
import org.apache.paimon.types.DataTypes;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class LegacyPaimonLogHandoffTest {
  @TempDir Path directory;

  @ParameterizedTest
  @ValueSource(strings = {"parquet", "orc"})
  void stockLogStateContinuesWithNativeFileEncoding(String format) throws Exception {
    var path = new org.apache.paimon.fs.Path(directory.toUri());
    var io = LocalFileIO.create();
    new SchemaManager(io, path)
        .createTable(
            Schema.newBuilder()
                .column("k", DataTypes.INT().notNull())
                .column("v", DataTypes.INT())
                .primaryKey("k")
                .option("bucket", "1")
                .option("file.format", format)
                .option("write-only", "true")
                .build());
    var table = FileStoreTableFactory.create(io, path);
    var stockLog = new CheckpointedLog();
    var nativeLog = new CheckpointedLog();
    var restoredLog = new CheckpointedLog();
    var stockFactory = stockFactory(table, stockLog);
    try (var stock = harness(stockFactory);
        var accelerated = harness(nativeFactory(table, nativeLog));
        var restored = harness(nativeFactory(table, restoredLog));
        var commit = table.newCommit("log-fixture")) {
      stock.open();
      stock.processElement(GenericRow.of(1, 10), 1);
      var stockState = checkpoint(stock, commit, 1, 1);

      accelerated.initializeState(stockState);
      accelerated.open();
      accelerated.processElement(GenericRow.of(2, 20), 2);
      var nativeState = checkpoint(accelerated, commit, 2, 2);

      restored.initializeState(nativeState);
      restored.open();
      restored.processElement(GenericRow.of(3, 30), 3);
      var finalState = checkpoint(restored, commit, 3, 3);
      finalState.discardState();
      nativeState.discardState();
      stockState.discardState();
    }
    assertEquals(java.util.Map.of(0, 3L), table.snapshotManager().latestSnapshot().logOffsets());
    var read = table.newReadBuilder();
    var values = new java.util.TreeMap<Integer, Integer>();
    try (var reader = read.newRead().createReader(read.newScan().plan())) {
      reader.forEachRemaining(row -> values.put(row.getInt(0), row.getInt(1)));
    }
    assertEquals(java.util.Map.of(1, 10, 2, 20, 3, 30), values);
    int nativeFiles = 0;
    try (var files = Files.walk(directory)) {
      for (var file :
          files
              .filter(pathName -> pathName.toString().endsWith("." + format))
              .collect(java.util.stream.Collectors.toList())) {
        var pathName = new org.apache.hadoop.fs.Path(file.toUri());
        var conf = new org.apache.hadoop.conf.Configuration();
        if (format.equals("orc")) {
          try (var orc =
              org.apache.paimon.shade.org.apache.orc.OrcFile.createReader(
                  pathName, org.apache.paimon.shade.org.apache.orc.OrcFile.readerOptions(conf))) {
            if (orc.hasMetadataValue(tech.streamfusion.orc.OrcVectorWriter.ARROW_WRITER_METADATA))
              nativeFiles++;
          }
        } else {
          try (var parquet = ParquetFileReader.open(HadoopInputFile.fromPath(pathName, conf))) {
            if (parquet.getFooter().getFileMetaData().getCreatedBy().contains("parquet-rs"))
              nativeFiles++;
          }
        }
      }
    }
    assertEquals(2, nativeFiles);
  }

  private static org.apache.flink.runtime.checkpoint.OperatorSubtaskState checkpoint(
      OneInputStreamOperatorTestHarness<InternalRow, Committable> harness,
      org.apache.paimon.table.sink.TableCommitImpl commit,
      long checkpoint,
      long offset)
      throws Exception {
    harness.prepareSnapshotPreBarrier(checkpoint);
    var snapshot = harness.snapshot(checkpoint, 0);
    var output = harness.extractOutputValues();
    assertEquals(
        List.of(new LogOffsetCommittable(0, offset)),
        output.stream()
            .filter(record -> record.kind() == Committable.Kind.LOG_OFFSET)
            .map(Committable::wrappedCommittable)
            .collect(java.util.stream.Collectors.toList()));
    var manifest = new ManifestCommittable(checkpoint);
    for (var record : output) {
      if (record.kind() == Committable.Kind.FILE) {
        manifest.addFileCommittable((CommitMessage) record.wrappedCommittable());
      } else {
        var log = (LogOffsetCommittable) record.wrappedCommittable();
        manifest.addLogOffset(log.bucket(), log.offset(), false);
      }
    }
    commit.commit(manifest);
    return snapshot;
  }

  private static OneInputStreamOperatorTestHarness<InternalRow, Committable> harness(
      StreamOperatorFactory<Committable> factory) throws Exception {
    var harness = new OneInputStreamOperatorTestHarness<InternalRow, Committable>(factory, 1, 1, 0);
    harness.setup(
        new CommittableTypeInfo()
            .createSerializer(new org.apache.flink.api.common.ExecutionConfig()));
    return harness;
  }

  private static RowDataStoreWriteOperator.Factory stockFactory(
      FileStoreTable table, LogSinkFunction log) {
    return new RowDataStoreWriteOperator.Factory(
        table,
        log,
        (actual, user, state, io, memory, metrics) ->
            new StoreSinkWriteImpl(actual, user, state, io, false, false, true, memory, metrics),
        "log-fixture");
  }

  @SuppressWarnings("unchecked")
  private static StreamOperatorFactory<Committable> nativeFactory(
      FileStoreTable table, LogSinkFunction log) {
    var factory =
        PaimonCheckpointWriter.adapt(
            stockFactory(table, log),
            ignored -> null,
            reason -> {
              throw new AssertionError(reason);
            });
    assertTrue(factory instanceof NativePaimonLogWriteOperator.Factory);
    return (StreamOperatorFactory<Committable>) factory;
  }

  private static final class CheckpointedLog implements LogSinkFunction, CheckpointedFunction {
    private transient WriteCallback callback;
    private transient ListState<Long> offsets;
    private long offset;

    @Override
    public void setWriteCallback(WriteCallback callback) {
      this.callback = callback;
    }

    @Override
    public void invoke(SinkRecord row, Context context) {
      callback.onCompletion(row.bucket(), offset++);
    }

    @Override
    public void flush() {}

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
      offsets.update(List.of(offset));
    }

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
      offsets =
          context
              .getOperatorStateStore()
              .getListState(new ListStateDescriptor<>("log-offset", Long.class));
      for (long restored : offsets.get()) offset = restored;
    }
  }
}
