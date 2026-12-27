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

  @org.junit.jupiter.api.Test
  @Timeout(value = 3, unit = TimeUnit.MINUTES)
  void stockBoundedStringDistinctCountContinuesNatively() throws Exception {
    var input = new CanonicalBoundedOverJobTest();
    input.directory = directory;
    var baseline = input.prepare("baseline", "processing-rows", "continue", true);
    var switched = input.prepare("switched", "processing-rows", "continue", true);
    for (Path root : new Path[] {baseline, switched})
      Files.writeString(
          root.resolve("query.sql"),
          "INSERT INTO output_table SELECT k,COUNT(DISTINCT CAST(v AS STRING)) OVER w,"
              + "COUNT(*) OVER w FROM input_table WINDOW w AS (PARTITION BY k ORDER BY pt"
              + " ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)");
    CanonicalJobRunner.configureStockCheckpoint(switched, true);
    new CanonicalJobRunner(directory)
        .verifyJoinSwitch(baseline, switched, false, "rocksdb", "continue", "OverAgg");
  }

  @ParameterizedTest
  @CsvSource({
    "event-rows,false,false,false",
    "event-rows,true,false,false",
    "processing-rows,true,false,false",
    "processing-rows,true,true,false",
    "processing-rows,true,false,true"
  })
  @Timeout(value = 3, unit = TimeUnit.MINUTES)
  void stockDistinctMembershipContinuesNatively(
      String kind, boolean ttl, boolean decimal, boolean extrema) throws Exception {
    var input = new CanonicalBoundedOverJobTest();
    input.directory = directory;
    var baseline = input.prepare("baseline", kind, "continue", true);
    var switched = input.prepare("switched", kind, "continue", true);
    for (Path root : new Path[] {baseline, switched}) {
      if (ttl) Files.writeString(root.resolve("state-ttl"), "1 h");
      if (decimal)
        Files.writeString(root.resolve("output-columns.sql"), "k BIGINT,a DECIMAL(38,3),b BIGINT");
      var rows = root.resolve("input.csv");
      Files.writeString(
          rows,
          Files.readString(rows).replace("1,4,1002", "1,7,1002").replace("1,9,1012", "1,7,1012"));
      Files.writeString(
          root.resolve("query.sql"),
          "INSERT INTO output_table SELECT k,"
              + (extrema ? "MIN" : "SUM")
              + "(DISTINCT "
              + (decimal ? "CAST(v AS DECIMAL(18,3))" : "v")
              + ") OVER w,"
              + (extrema ? "MAX" : "COUNT")
              + "(DISTINCT v) OVER w"
              + " FROM input_table WINDOW w AS (PARTITION BY k ORDER BY "
              + (kind.startsWith("processing") ? "pt" : "rt")
              + " ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)");
    }
    CanonicalJobRunner.configureStockCheckpoint(switched, true);
    var type =
        decimal
            ? org.apache.flink.table.types.logical.RowType.of(
                new org.apache.flink.table.types.logical.BigIntType(),
                new org.apache.flink.table.types.logical.DecimalType(38, 3),
                new org.apache.flink.table.types.logical.BigIntType())
            : input.outputType();
    new CanonicalJobRunner(directory)
        .verifyJoinSwitch(
            baseline,
            switched,
            false,
            "rocksdb",
            "continue",
            "OverAgg",
            root ->
                org.example.canonical.CanonicalFixtureFactory.committedRows(
                    root.resolve("committed"), type));
  }

  @org.junit.jupiter.api.Test
  @Timeout(value = 3, unit = TimeUnit.MINUTES)
  void stockStringLagWithADefaultContinuesNatively() throws Exception {
    var input = new CanonicalBoundedOverJobTest();
    input.directory = directory;
    var baseline = input.prepare("baseline", "processing-rows", "continue", true);
    var switched = input.prepare("switched", "processing-rows", "continue", true);
    for (Path root : new Path[] {baseline, switched}) {
      Files.writeString(root.resolve("output-columns.sql"), "k BIGINT,a STRING,b STRING");
      Files.writeString(
          root.resolve("query.sql"),
          "INSERT INTO output_table SELECT k,"
              + "LAG(CAST(COALESCE(v,-999) AS STRING),2,'fallback') OVER w,"
              + "LAG(CAST(v AS STRING),CAST(MOD(ABS(COALESCE(v,0)),3) AS INT)) OVER w"
              + " FROM input_table WINDOW w AS (PARTITION BY k ORDER BY pt)");
    }
    CanonicalJobRunner.configureStockCheckpoint(switched, true);
    Files.writeString(switched.resolve("native-storage"), "rocksdb-snapshot");
    var types =
        org.apache.flink.table.types.logical.RowType.of(
            new org.apache.flink.table.types.logical.BigIntType(),
            new org.apache.flink.table.types.logical.VarCharType(Integer.MAX_VALUE),
            new org.apache.flink.table.types.logical.VarCharType(Integer.MAX_VALUE));
    new CanonicalJobRunner(directory)
        .verifyJoinSwitch(
            baseline,
            switched,
            false,
            "rocksdb",
            "continue",
            "OverAgg",
            root ->
                org.example.canonical.CanonicalFixtureFactory.committedRows(
                    root.resolve("committed"), types));
  }

  @ParameterizedTest
  @CsvSource({
    "processing-rows,MIN,MAX,ROWS BETWEEN 2,true,false,false",
    "event-rows,MIN,MAX,ROWS BETWEEN 2,false,false,false",
    "event-range,MIN,MAX,RANGE BETWEEN INTERVAL '0.032' SECOND,true,false,false",
    "processing-rows,FIRST_VALUE,LAST_VALUE,ROWS BETWEEN 2,false,false,false",
    "processing-rows,MIN,MAX,ROWS BETWEEN 2,true,true,false",
    "processing-rows,SUM,COUNT,ROWS BETWEEN 2,false,false,true",
    "event-range,MIN,MAX,RANGE BETWEEN INTERVAL '0.032' SECOND,true,false,true"
  })
  @Timeout(value = 3, unit = TimeUnit.MINUTES)
  void stockBoundedSelectionsContinueNatively(
      String kind,
      String first,
      String second,
      String frame,
      boolean incremental,
      boolean strings,
      boolean distinct)
      throws Exception {
    var input = new CanonicalBoundedOverJobTest();
    input.directory = directory;
    var baseline = input.prepare("baseline", kind, "continue", true);
    var switched = input.prepare("switched", kind, "continue", true);
    String value = (distinct ? "DISTINCT " : "") + (strings ? "CAST(v AS STRING)" : "v");
    for (Path root : new Path[] {baseline, switched}) {
      if (strings)
        Files.writeString(root.resolve("output-columns.sql"), "k BIGINT,a STRING,b STRING");
      Files.writeString(
          root.resolve("query.sql"),
          "INSERT INTO output_table SELECT k,"
              + first
              + "("
              + value
              + ") OVER w,"
              + second
              + "("
              + value
              + ") OVER w"
              + " FROM input_table WINDOW w AS (PARTITION BY k ORDER BY "
              + (kind.startsWith("processing") ? "pt " : "rt ")
              + frame
              + " PRECEDING AND CURRENT ROW)");
    }
    CanonicalJobRunner.configureStockCheckpoint(switched, incremental);
    var type =
        strings
            ? org.apache.flink.table.types.logical.RowType.of(
                new org.apache.flink.table.types.logical.BigIntType(),
                new org.apache.flink.table.types.logical.VarCharType(Integer.MAX_VALUE),
                new org.apache.flink.table.types.logical.VarCharType(Integer.MAX_VALUE))
            : input.outputType();
    new CanonicalJobRunner(directory)
        .verifyJoinSwitch(
            baseline,
            switched,
            false,
            "rocksdb",
            "continue",
            "OverAgg",
            root ->
                org.example.canonical.CanonicalFixtureFactory.committedRows(
                    root.resolve("committed"), type));
  }

  @ParameterizedTest
  @CsvSource({
    "processing-rows,'ROW_NUMBER() OVER w,CAST(0 AS BIGINT)',true",
    "event-rows,'ROW_NUMBER() OVER w,CAST(0 AS BIGINT)',false"
  })
  @Timeout(value = 3, unit = TimeUnit.MINUTES)
  void stockOverRankingContinuesNatively(String kind, String ranking, boolean incremental)
      throws Exception {
    var input = new CanonicalBoundedOverJobTest();
    input.directory = directory;
    var baseline = input.prepare("baseline", kind, "continue", true);
    var switched = input.prepare("switched", kind, "continue", true);
    for (Path root : new Path[] {baseline, switched})
      Files.writeString(
          root.resolve("query.sql"),
          "INSERT INTO output_table SELECT k,"
              + ranking
              + " FROM input_table WINDOW w AS (PARTITION BY k ORDER BY "
              + (kind.startsWith("processing") ? "pt" : "rt")
              + ")");
    CanonicalJobRunner.configureStockCheckpoint(switched, incremental);
    new CanonicalJobRunner(directory)
        .verifyJoinSwitch(baseline, switched, false, "rocksdb", "continue", "OverAgg");
  }

  @ParameterizedTest
  @CsvSource({"processing-rows,false,true", "event-rows,true,false"})
  @Timeout(value = 3, unit = TimeUnit.MINUTES)
  void stockFirstAndLastContinueNatively(String kind, boolean ordinary, boolean incremental)
      throws Exception {
    var input = new CanonicalBoundedOverJobTest();
    input.directory = directory;
    var baseline = input.prepare("baseline", kind, "continue", ordinary);
    var switched = input.prepare("switched", kind, "continue", ordinary);
    for (Path root : new Path[] {baseline, switched})
      Files.writeString(
          root.resolve("query.sql"),
          "INSERT INTO output_table SELECT k,FIRST_VALUE(v) OVER w,LAST_VALUE(v) OVER w"
              + " FROM input_table WINDOW w AS (PARTITION BY k ORDER BY "
              + (kind.startsWith("processing") ? "pt" : "rt")
              + ")");
    CanonicalJobRunner.configureStockCheckpoint(switched, incremental);
    new CanonicalJobRunner(directory)
        .verifyJoinSwitch(baseline, switched, false, "rocksdb", "continue", "OverAgg");
  }

  @ParameterizedTest
  @CsvSource({
    "processing-rows,1,false,true",
    "processing-rows,'CAST(MOD(ABS(COALESCE(v, 0)), 3) AS INT)',true,false",
    "event-rows,2,true,true"
  })
  @Timeout(value = 3, unit = TimeUnit.MINUTES)
  void stockLagHistoryContinuesNatively(
      String kind, String offset, boolean ordinary, boolean incremental) throws Exception {
    var input = new CanonicalBoundedOverJobTest();
    input.directory = directory;
    var baseline = input.prepare("baseline", kind, "continue", ordinary);
    var switched = input.prepare("switched", kind, "continue", ordinary);
    for (Path root : new Path[] {baseline, switched}) {
      Files.writeString(
          root.resolve("query.sql"),
          "INSERT INTO output_table SELECT k,LAG(v,"
              + offset
              + ") OVER w,COUNT(*) OVER w"
              + " FROM input_table WINDOW w AS (PARTITION BY k ORDER BY "
              + (kind.startsWith("processing") ? "pt" : "rt")
              + ")");
    }
    CanonicalJobRunner.configureStockCheckpoint(switched, incremental);
    if (offset.startsWith("CAST"))
      Files.writeString(switched.resolve("native-storage"), "rocksdb-snapshot");
    new CanonicalJobRunner(directory)
        .verifyJoinSwitch(baseline, switched, false, "rocksdb", "continue", "OverAgg");
  }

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
