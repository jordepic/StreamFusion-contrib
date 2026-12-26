package tech.streamfusion;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class AlignedCheckpointJvmOverTest {
  @TempDir Path directory;

  @ParameterizedTest
  @CsvSource({
    "processing-rows,ROWS BETWEEN 2,false,true",
    "processing-rows,ROWS BETWEEN UNBOUNDED,true,false",
    "processing-rows,RANGE BETWEEN UNBOUNDED,false,true",
    "event-rows,ROWS BETWEEN 2,true,true",
    "event-rows,ROWS BETWEEN UNBOUNDED,false,false",
    "event-range,RANGE BETWEEN INTERVAL '0.032' SECOND,false,true",
    "event-range,RANGE BETWEEN UNBOUNDED,true,false"
  })
  @Timeout(value = 3, unit = TimeUnit.MINUTES)
  void stockFramesContinueOnTheirOriginalRocksDBState(
      String kind, String frame, boolean ordinary, boolean incremental) throws Exception {
    var input = new CanonicalBoundedOverJobTest();
    input.directory = directory;
    var baseline = input.prepare("baseline", kind, "continue", ordinary);
    var switched = input.prepare("switched", kind, "continue", ordinary);
    for (Path root : new Path[] {baseline, switched}) {
      Files.createFile(root.resolve("history-aggregate"));
      Files.writeString(
          root.resolve("query.sql"),
          "INSERT INTO output_table SELECT k,fixture_history(v) OVER w,COUNT(*) OVER w"
              + " FROM input_table WINDOW w AS (PARTITION BY k ORDER BY "
              + (kind.startsWith("processing") ? "pt " : "rt ")
              + frame
              + " PRECEDING AND CURRENT ROW)");
      Files.writeString(root.resolve("native-operator"), "NativeJvmOver");
      Files.writeString(root.resolve("native-input-families"), "NativeColumnarJvmOver");
    }
    CanonicalJobRunner.configureStockCheckpoint(switched, incremental);
    new CanonicalJobRunner(directory)
        .verifyJoinSwitch(baseline, switched, false, "rocksdb", "continue", "JvmOver");
  }
}
