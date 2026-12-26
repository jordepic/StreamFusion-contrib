package tech.streamfusion;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.MultisetType;
import org.apache.flink.table.types.logical.RowType;
import org.example.canonical.CanonicalFixtureFactory;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class AlignedCheckpointCollectionAggregateTest {
  @TempDir Path directory;

  @ParameterizedTest
  @CsvSource({"false,false,true", "true,true,false"})
  @Timeout(value = 3, unit = TimeUnit.MINUTES)
  void stockCollectionDataViewsContinueInBatches(
      boolean distinct, boolean ordinary, boolean incremental) throws Exception {
    var fixture = new CanonicalGroupArithmeticJobTest();
    fixture.directory = directory;
    var baseline = fixture.prepare("baseline", "continue", ordinary);
    var switched = fixture.prepare("switched", "continue", ordinary);
    for (Path root : new Path[] {baseline, switched}) {
      Files.createFile(root.resolve("managed-jvm-aggregate"));
      Files.writeString(root.resolve("output-columns.sql"), "k BIGINT,n MULTISET<BIGINT>,s BIGINT");
      Files.writeString(
          root.resolve("query.sql"),
          "INSERT INTO output_table SELECT k,COLLECT("
              + (distinct ? "DISTINCT " : "")
              + "v),COUNT(*) FROM input_table GROUP BY k");
      Files.writeString(root.resolve("native-operator"), "NativeColumnarJvmGroup");
      Files.writeString(root.resolve("native-input-families"), "NativeColumnarJvmGroup");
    }
    CanonicalJobRunner.configureStockCheckpoint(switched, incremental);
    new CanonicalJobRunner(directory)
        .verifyJoinSwitch(
            baseline,
            switched,
            false,
            "rocksdb",
            "continue",
            "NativeColumnarJvmGroup",
            AlignedCheckpointCollectionAggregateTest::committedRows);
  }

  private static List<String> committedRows(Path root) throws Exception {
    var serializer =
        new RowDataSerializer(
            RowType.of(new BigIntType(), new MultisetType(new BigIntType()), new BigIntType()));
    var rows = new ArrayList<String>();
    for (byte[] record : CanonicalFixtureFactory.committedRecords(root.resolve("committed"))) {
      var row = serializer.deserialize(new DataInputDeserializer(record));
      var entries = new ArrayList<String>();
      if (!row.isNullAt(1)) {
        var multiset = row.getMap(1);
        var keys = multiset.keyArray();
        var values = multiset.valueArray();
        for (int i = 0; i < multiset.size(); i++)
          entries.add((keys.isNullAt(i) ? "null" : keys.getLong(i)) + ":" + values.getInt(i));
        entries.sort(String::compareTo);
      }
      rows.add(
          row.getRowKind().shortString()
              + "|"
              + (row.isNullAt(0) ? "null" : row.getLong(0))
              + "|"
              + (row.isNullAt(1) ? "null" : entries)
              + "|"
              + row.getLong(2));
    }
    return rows;
  }
}
