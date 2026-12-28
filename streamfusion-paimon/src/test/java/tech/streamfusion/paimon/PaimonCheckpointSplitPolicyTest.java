package tech.streamfusion.paimon;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition;
import org.apache.paimon.catalog.TableQueryAuthResult;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.flink.LogicalTypeConversion;
import org.apache.paimon.flink.source.FileStoreSourceSplit;
import org.apache.paimon.flink.source.FileStoreSourceSplitSerializer;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.predicate.ConcatTransform;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.QueryAuthSplit;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tech.streamfusion.operator.RowDataArrowConverter;

class PaimonCheckpointSplitPolicyTest {
  @TempDir Path directory;

  @Test
  void rowFilterAndMaskApplyBeforeTheRestoredOffset() throws Exception {
    var table = table(Map.of("query-auth.enabled", "true"));
    seed(table);
    var filter = new PredicateBuilder(table.rowType()).greaterThan(0, 1);
    var mask = new ConcatTransform(List.of(BinaryString.fromString("masked")));
    var rules =
        new TableQueryAuthResult(
            List.of(JsonSerdeUtil.toJson(filter)), Map.of("v", JsonSerdeUtil.toJson(mask)));
    var read = table.newReadBuilder();
    var split = read.newScan().plan().splits().get(0);
    var checkpoint =
        serialized(new FileStoreSourceSplit("authorized", new QueryAuthSplit(split, rules), 1));
    var rows = new ArrayList<String>();
    int nativeFiles = read(table, checkpoint, rows);
    assertEquals(List.of("3:masked"), rows);
    assertEquals(0, nativeFiles, "Read-time authorization must run before Arrow conversion");
  }

  @Test
  void partialColumnFilesRetainTheirRowIdsAfterRestore() throws Exception {
    var table = table(Map.of("row-tracking.enabled", "true", "data-evolution.enabled", "true"));
    seed(table);
    var builder = table.newBatchWriteBuilder();
    try (var writer = builder.newWrite().withWriteType(table.rowType().project(List.of("v")));
        var commit = builder.newCommit()) {
      for (String value : List.of("new-1", "new-2", "new-3"))
        writer.write(GenericRow.of(BinaryString.fromString(value)));
      var messages = writer.prepareCommit();
      var files = ((CommitMessageImpl) messages.get(0)).newFilesIncrement().newFiles();
      assertEquals(1, files.size());
      files.set(0, files.get(0).assignFirstRowId(0));
      commit.commit(messages);
    }
    var splits = table.newReadBuilder().newScan().plan().splits();
    assertEquals(1, splits.size());
    var checkpoint = serialized(new FileStoreSourceSplit("evolved", splits.get(0), 1));
    var rows = new ArrayList<String>();
    int nativeFiles = read(table, checkpoint, rows);
    assertEquals(List.of("2:new-2", "3:new-3"), rows);
    assertTrue(nativeFiles >= 2, "Both Paimon column groups must be decoded");
  }

  private FileStoreTable table(Map<String, String> options) throws Exception {
    var path = new org.apache.paimon.fs.Path(directory.toUri());
    var io = LocalFileIO.create();
    var schema =
        Schema.newBuilder()
            .column("k", DataTypes.INT())
            .column("v", DataTypes.STRING())
            .option("bucket", "-1");
    options.forEach(schema::option);
    PaimonTestCompat.schemaManager(io, path).createTable(schema.build());
    return FileStoreTableFactory.create(io, path);
  }

  private static void seed(FileStoreTable table) throws Exception {
    var builder = table.newBatchWriteBuilder();
    try (var writer = builder.newWrite();
        var commit = builder.newCommit()) {
      for (int key = 1; key <= 3; key++)
        writer.write(GenericRow.of(key, BinaryString.fromString("old-" + key)));
      commit.commit(writer.prepareCommit());
    }
  }

  private static FileStoreSourceSplit serialized(FileStoreSourceSplit split) throws Exception {
    var serializer = new FileStoreSourceSplitSerializer();
    return serializer.deserialize(serializer.getVersion(), serializer.serialize(split));
  }

  private static int read(FileStoreTable table, FileStoreSourceSplit split, List<String> rows)
      throws Exception {
    var read = table.newReadBuilder();
    var type = LogicalTypeConversion.toLogicalType(read.readType());
    try (var reader = new NativePaimonSplitReader(table, read, read.newRead(), 2, -1)) {
      reader.handleSplitsChanges(new SplitsAddition<>(List.of(split)));
      while (true) {
        var records = reader.fetch();
        try {
          if (!records.finishedSplits().isEmpty()) return reader.nativeFilesRead();
          if (records.nextSplit() == null) continue;
          try (var root = records.nextRecordFromSplit().batch().root()) {
            for (var row : RowDataArrowConverter.read(root, type))
              rows.add(row.getInt(0) + ":" + row.getString(1));
          }
        } finally {
          records.recycle();
        }
      }
    }
  }
}
