package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.RowType;
import org.example.canonical.CanonicalFixtureFactory;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.state.AlignedCheckpointEvidence;

class AlignedCheckpointRetainedStateTest {
  @TempDir Path directory;

  @ParameterizedTest
  @CsvSource({"append,FLOAT,false", "update,DOUBLE,true", "retract,FLOAT,true"})
  @Timeout(value = 4, unit = TimeUnit.MINUTES)
  void wideRanksWithIntegerCastsImportAlignedCheckpoint(
      String strategy, String type, boolean incremental) throws Exception {
    var append = new CanonicalAppendTopNJobTest();
    var update = new CanonicalUpdateTopNJobTest();
    var retract = new CanonicalRetractingTopNJobTest();
    append.directory = update.directory = retract.directory = directory;
    for (String stage : new String[] {"baseline", "switched"}) {
      var root =
          strategy.equals("append")
              ? append.prepare(stage, "rank", "continue")
              : strategy.equals("update")
                  ? update.prepare(stage, "two-sort", "continue")
                  : retract.prepare(stage, "two-sort", "continue");
      Files.writeString(root.resolve("state-ttl"), "1 h");
      Files.writeString(root.resolve("native-operator"), "NativeColumnarTopN");
      String source =
          strategy.equals("append")
              ? "input_table"
              : "(SELECT k,v,COUNT(*) AS c FROM input_table GROUP BY k,v)";
      String countOrder =
          strategy.equals("append") ? "" : strategy.equals("update") ? "c DESC," : "c ASC,";
      Files.writeString(
          root.resolve("query.sql"),
          "INSERT INTO output_table SELECT k,v,rn FROM (SELECT *,ROW_NUMBER() OVER"
              + " (PARTITION BY k ORDER BY "
              + countOrder
              + "CAST(v AS "
              + type
              + ") ASC NULLS FIRST) AS rn FROM "
              + source
              + ") WHERE rn<=3");
    }
    var switched = directory.resolve("switched");
    CanonicalJobRunner.configureStockCheckpoint(switched, incremental);
    new CanonicalJobRunner(directory)
        .verifyJoinSwitch(
            directory.resolve("baseline"), switched, false, "rocksdb", "continue", "TopN");
  }

  @ParameterizedTest
  @CsvSource({"append,FLOAT,false", "update,DOUBLE,true", "retract,FLOAT,true"})
  @Timeout(value = 4, unit = TimeUnit.MINUTES)
  void wideRanksWithNanContinueWithReleasedStateAndComparator(
      String strategy, String type, boolean incremental) throws Exception {
    var append = new CanonicalAppendTopNJobTest();
    var update = new CanonicalUpdateTopNJobTest();
    var retract = new CanonicalRetractingTopNJobTest();
    append.directory = update.directory = retract.directory = directory;
    boolean inserting = strategy.equals("append");
    boolean updating = strategy.equals("update");
    for (String stage : new String[] {"baseline", "switched"}) {
      var root =
          inserting
              ? append.prepare(stage, "rank", "continue")
              : updating
                  ? update.prepare(stage, "two-sort", "continue")
                  : retract.prepare(stage, "two-sort", "continue");
      Files.createFile(root.resolve("stock-managed-state"));
      Files.writeString(root.resolve("state-ttl"), "1 h");
      Files.writeString(root.resolve("native-absent-operators"), "NativeColumnarTopN");
      Files.writeString(root.resolve("native-operator"), "NativeCalc");
      Files.writeString(root.resolve("native-input-families"), "NativeCalcOperator");
      Files.writeString(root.resolve("expected-fallback"), "floating-point sort comparator");
      Files.writeString(
          root.resolve("required-rank-strategy"),
          inserting ? "AppendFast" : updating ? "UpdateFast" : "Retract");
      Files.writeString(root.resolve("input-columns.sql"), "k BIGINT,v BIGINT,score " + type);
      if (inserting) {
        Files.write(
            root.resolve("input.csv"),
            java.util.List.of(
                "INSERT,1,10,-0.0",
                "INSERT,1,11,0.0",
                "INSERT,2,20,NaN",
                "INSERT,2,21,1",
                "INSERT,1,12,-Infinity",
                "INSERT,1,13,NaN",
                "INSERT,2,22,2",
                "INSERT,1,14,0.0",
                "INSERT,1,15,null",
                "INSERT,2,23,-1",
                "INSERT,2,24,NaN",
                "INSERT,1,16,-0.0"));
      } else {
        var input = root.resolve("input.csv");
        var rows = new java.util.ArrayList<String>();
        for (String row : Files.readAllLines(input)) {
          String value = row.substring(row.lastIndexOf(',') + 1);
          String score =
              value.equals("10")
                  ? "NaN"
                  : value.equals("20") ? "-0.0" : value.equals("30") ? "0.0" : value;
          rows.add(row + "," + score);
        }
        Files.write(input, rows);
      }
      String source =
          inserting
              ? "input_table"
              : "(SELECT k,v,score,COUNT(*) AS c FROM input_table GROUP BY k,v,score)";
      var order =
          inserting
              ? "score ASC NULLS LAST"
              : "c " + (updating ? "DESC" : "ASC") + ",score ASC NULLS LAST,v ASC NULLS LAST";
      Files.writeString(
          root.resolve("query.sql"),
          "INSERT INTO output_table SELECT k,v+1,CAST(0 AS BIGINT) FROM (SELECT k,v,"
              + "ROW_NUMBER() OVER (PARTITION BY k ORDER BY "
              + order
              + ") AS rn FROM "
              + source
              + ") WHERE rn<=3");
    }
    var baseline = directory.resolve("baseline");
    var switched = directory.resolve("switched");
    Files.createFile(baseline.resolve("prefix-native-checkpoint"));
    Files.createFile(baseline.resolve("middle-native-checkpoint"));
    Files.writeString(
        baseline.resolve("stock-checkpoint-incremental"), Boolean.toString(incremental));
    CanonicalJobRunner.configureStockCheckpoint(switched, incremental);
    var runner = new CanonicalJobRunner(directory);
    var fixture = runner.fixtureJar();
    for (var root : java.util.List.of(baseline, switched)) {
      boolean nativeRun = root.equals(switched);
      runner.run(fixture, false, root, 4, "none", "prefix", 3, "rocksdb");
      runner.run(fixture, nativeRun, root, 8, "prefix", "middle", 3, "rocksdb");
      runner.run(fixture, nativeRun, root, Integer.MAX_VALUE, "middle", "suffix", 3, "rocksdb");
    }
    runner.verifyHandoffFiles(switched, false);
    var typeOut = RowType.of(new BigIntType(), new BigIntType(), new BigIntType());
    var expected = CanonicalFixtureFactory.committedRows(baseline.resolve("committed"), typeOut);
    assertFalse(expected.isEmpty());
    assertEquals(
        expected.stream().sorted().collect(java.util.stream.Collectors.toList()),
        CanonicalFixtureFactory.committedRows(switched.resolve("committed"), typeOut).stream()
            .sorted()
            .collect(java.util.stream.Collectors.toList()));
    var owners =
        AlignedCheckpointEvidence.stockManagedOperators(switched.resolve("prefix-savepoint"));
    owners.retainAll(
        AlignedCheckpointEvidence.stockManagedOperators(switched.resolve("middle-savepoint")));
    assertEquals(1, owners.size(), "The floating rank kept its RocksDB state owner");
  }

  @ParameterizedTest
  @CsvSource({
    "FLOAT,ASC,false,false,false,false", "DOUBLE,DESC,true,false,false,false",
    "FLOAT,DESC,true,true,true,false", "DOUBLE,ASC,false,true,true,false",
    "DOUBLE,DESC,true,true,true,true"
  })
  @Timeout(value = 3, unit = TimeUnit.MINUTES)
  void floatingTop1ContinuesFromAnAlignedCheckpoint(
      String type,
      String direction,
      boolean incremental,
      boolean compound,
      boolean ttl,
      boolean global)
      throws Exception {
    var append = new CanonicalAppendTopNJobTest();
    append.directory = directory;
    for (String stage : new String[] {"baseline", "switched"}) {
      var root = append.prepare(stage, "top1", "continue");
      if (ttl) Files.writeString(root.resolve("state-ttl"), "1 h");
      Files.writeString(
          root.resolve("input-columns.sql"), "k BIGINT, score " + type + ", v BIGINT");
      Files.write(
          root.resolve("input.csv"),
          java.util.List.of(
              "INSERT,1,NaN,10",
              "INSERT,1,2,11",
              "INSERT,2,5,20",
              "INSERT,3,null,30",
              "INSERT,1,-1,12",
              "INSERT,2,NaN,21",
              "INSERT,2,-2,22",
              "INSERT,3,5,31",
              "INSERT,3,NaN,32",
              "INSERT,1,-Infinity,13",
              "INSERT,2,Infinity,23"));
      Files.writeString(root.resolve("native-operator"), "NativeColumnarTopN");
      String order = "score " + direction + " NULLS LAST" + (compound ? ",v DESC" : "");
      if (global) Files.writeString(root.resolve("required-plan-node"), "stream-exec-sort-limit");
      Files.writeString(
          root.resolve("query.sql"),
          global
              ? "INSERT INTO output_table SELECT k,v,CAST(1 AS BIGINT) FROM input_table ORDER BY "
                  + order
                  + " LIMIT 1"
              : "INSERT INTO output_table SELECT k,v,rn FROM (SELECT k,v,ROW_NUMBER() OVER"
                  + " (PARTITION BY k ORDER BY "
                  + order
                  + ") AS rn FROM input_table) WHERE rn<=1");
    }
    var switched = directory.resolve("switched");
    CanonicalJobRunner.configureStockCheckpoint(switched, incremental);
    new CanonicalJobRunner(directory)
        .verifyJoinSwitch(
            directory.resolve("baseline"), switched, false, "rocksdb", "continue", "TopN");
  }

  @ParameterizedTest
  @CsvSource({
    "fixed,false",
    "fixed,true",
    "variable,false",
    "variable,true",
    "top1,false",
    "top1,true"
  })
  @Timeout(value = 3, unit = TimeUnit.MINUTES)
  void updateRankImportsItsTtlState(String variant, boolean incremental) throws Exception {
    var update = new CanonicalUpdateTopNJobTest();
    update.directory = directory;
    for (String stage : new String[] {"baseline", "switched"}) {
      var root =
          update.prepare(stage, "top1".equals(variant) ? "two-sort-top1" : "two-sort", "continue");
      Files.writeString(root.resolve("state-ttl"), "1 h");
      Files.writeString(root.resolve("native-operator"), "NativeColumnarTopN");
      Files.writeString(
          root.resolve("query.sql"),
          "INSERT INTO output_table SELECT k,v,rn FROM (SELECT *,ROW_NUMBER() OVER"
              + " (PARTITION BY k ORDER BY c DESC,v ASC NULLS FIRST) AS rn FROM"
              + " (SELECT k,v,COUNT(*) AS c,COALESCE(MOD(ABS(k),3)+1,2) AS b"
              + " FROM input_table GROUP BY k,v)) WHERE rn<="
              + ("variable".equals(variant) ? "b" : "top1".equals(variant) ? "1" : "3"));
    }
    var switched = directory.resolve("switched");
    CanonicalJobRunner.configureStockCheckpoint(switched, incremental);
    new CanonicalJobRunner(directory)
        .verifyJoinSwitch(
            directory.resolve("baseline"), switched, false, "rocksdb", "continue", "TopN");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @Timeout(value = 3, unit = TimeUnit.MINUTES)
  void keyedStockOperatorsKeepStateWithArrowInputs(boolean join) throws Exception {
    var aggregate = new CanonicalGroupArithmeticJobTest();
    aggregate.directory = directory;
    var regularJoin = new CanonicalRegularJoinJobTest();
    regularJoin.directory = directory;
    for (String stage : new String[] {"baseline", "switched"}) {
      var root =
          join
              ? regularJoin.prepare(stage, "INNER", "none")
              : aggregate.prepare(stage, "continue", false);
      Files.writeString(
          root.resolve("retain-stock-operator"), join ? "updatingJoin" : "groupAggregate");
      Files.writeString(root.resolve("native-operator"), "NativeCalc");
      Files.writeString(root.resolve("native-input-families"), "NativeCalcOperator");
      Files.writeString(
          root.resolve("query.sql"),
          join
              ? "INSERT INTO output_table SELECT l.k,l.x,r.y"
                  + " FROM (SELECT k,v+1 AS x FROM input_table) l"
                  + " JOIN (SELECT k,v+2 AS y FROM right_input_table) r ON l.k=r.k"
              : "INSERT INTO output_table SELECT k,SUM(v+1),AVG(v) FROM input_table GROUP BY k");
    }
    var baseline = directory.resolve("baseline");
    var switched = directory.resolve("switched");
    CanonicalJobRunner.configureStockCheckpoint(switched, join);
    var runner = new CanonicalJobRunner(directory);
    if (!join) {
      runner.verifyJoinSwitch(baseline, switched, false, "rocksdb", "continue", "GroupAgg");
      return;
    }
    var fixture = runner.fixtureJar();
    runner.run(fixture, false, baseline, Integer.MAX_VALUE, "none", "baseline", 3, "rocksdb");
    runner.run(fixture, false, switched, 4, "none", "prefix", 3, "rocksdb");
    runner.run(fixture, true, switched, 8, "prefix", "middle", 3, "rocksdb");
    runner.run(fixture, true, switched, Integer.MAX_VALUE, "middle", "suffix", 3, "rocksdb");
    runner.verifyHandoffFiles(switched, false);
    var type = RowType.of(new BigIntType(), new BigIntType(), new BigIntType());
    var expected =
        CanonicalRegularJoinJobTest.materialized(
            CanonicalFixtureFactory.committedRows(baseline.resolve("committed"), type));
    assertFalse(expected.isEmpty());
    assertEquals(
        expected,
        CanonicalRegularJoinJobTest.materialized(
            CanonicalFixtureFactory.committedRows(switched.resolve("committed"), type)));
  }
}
