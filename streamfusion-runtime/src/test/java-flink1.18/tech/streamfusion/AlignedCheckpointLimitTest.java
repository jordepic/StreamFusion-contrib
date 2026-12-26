package tech.streamfusion;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class AlignedCheckpointLimitTest {
  @TempDir Path directory;

  @ParameterizedTest
  @CsvSource({
    "'LIMIT 6',false,true",
    "'LIMIT 1',true,false",
    "'LIMIT 3 OFFSET 2',false,false",
    "'ORDER BY v ASC NULLS FIRST LIMIT 3',false,true",
    "'ORDER BY v DESC NULLS LAST LIMIT 3 OFFSET 1',true,false",
    "'ORDER BY pt LIMIT 4 OFFSET 2',false,true"
  })
  @Timeout(value = 3, unit = TimeUnit.MINUTES)
  void stockLimitContinuesOnNativeRank(String limit, boolean ordinary, boolean incremental)
      throws Exception {
    var fixture = new CanonicalAppendTopNJobTest();
    fixture.directory = directory;
    var baseline = fixture.prepare("baseline", "keyless", "continue");
    var switched = fixture.prepare("switched", "keyless", "continue");
    boolean firstN = limit.startsWith("ORDER BY pt");
    for (Path root : new Path[] {baseline, switched}) {
      Files.writeString(
          root.resolve("query.sql"),
          "INSERT INTO output_table SELECT k,v,CAST(0 AS BIGINT) FROM (SELECT k,v FROM input_table "
              + limit
              + ")");
      Files.writeString(
          root.resolve("native-operator"),
          firstN ? "NativeColumnarFirstN" : "NativeColumnarTopN");
      if (firstN) Files.writeString(root.resolve("native-input-families"), "FirstN");
      Files.writeString(
          root.resolve("required-plan-node"),
          limit.startsWith("ORDER") ? "stream-exec-sort-limit" : "stream-exec-limit");
      if (ordinary) Files.createFile(root.resolve("ordinary-sql"));
    }
    CanonicalJobRunner.configureStockCheckpoint(switched, incremental);
    new CanonicalJobRunner(directory)
        .verifyJoinSwitch(baseline, switched, false, "rocksdb", "continue", "TopN");
  }
}
