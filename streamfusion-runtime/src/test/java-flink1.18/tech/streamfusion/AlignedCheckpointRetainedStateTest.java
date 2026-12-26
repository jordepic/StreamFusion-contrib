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
  @ValueSource(booleans = {false, true})
  @Timeout(value = 3, unit = TimeUnit.MINUTES)
  void rankKeepsItsReleasedStateWhenNativeImportIsUnavailable(boolean updating) throws Exception {
    var append = new CanonicalAppendTopNJobTest();
    append.directory = directory;
    var update = new CanonicalUpdateTopNJobTest();
    update.directory = directory;
    for (String stage : new String[] {"baseline", "switched"}) {
      var root =
          updating
              ? update.prepare(stage, "two-sort-top1", "continue")
              : append.prepare(stage, "rank", "continue");
      Files.createFile(root.resolve("stock-managed-state"));
      Files.writeString(root.resolve("native-absent-operators"), "NativeColumnarTopN");
      if (updating) {
        Files.writeString(root.resolve("state-ttl"), "1 h");
        Files.writeString(root.resolve("native-operator"), "NativeColumnarGroupAgg");
        Files.writeString(root.resolve("native-input-families"), "GroupAgg");
        Files.writeString(root.resolve("expected-fallback"), "update-fast state and its TTL");
      } else {
        Files.writeString(root.resolve("native-operator"), "NativeCalc");
        Files.writeString(root.resolve("native-input-families"), "NativeCalcOperator");
        Files.writeString(root.resolve("expected-fallback"), "floating-point sort comparator");
        Files.writeString(
            root.resolve("query.sql"),
            "INSERT INTO output_table SELECT k,v+1,rn FROM (SELECT k,v,ROW_NUMBER() OVER"
                + " (PARTITION BY k ORDER BY CAST(v AS DOUBLE) NULLS FIRST) AS rn"
                + " FROM input_table) WHERE rn<=3");
      }
    }
    var switched = directory.resolve("switched");
    CanonicalJobRunner.configureStockCheckpoint(switched, true);
    new CanonicalJobRunner(directory)
        .verifyJoinSwitch(directory.resolve("baseline"), switched, false, "rocksdb", "continue", "TopN");
    var originalOwners =
        AlignedCheckpointEvidence.stockManagedOperators(switched.resolve("prefix-savepoint"));
    originalOwners.retainAll(
        AlignedCheckpointEvidence.stockManagedOperators(switched.resolve("middle-savepoint")));
    assertEquals(1, originalOwners.size(), "The stock rank must still own its managed state");
  }

  @ParameterizedTest
  @CsvSource({"false,false", "false,true", "true,false", "true,true"})
  @Timeout(value = 3, unit = TimeUnit.MINUTES)
  void updateRankImportsItsTtlState(boolean variable, boolean incremental) throws Exception {
    var update = new CanonicalUpdateTopNJobTest();
    update.directory = directory;
    for (String stage : new String[] {"baseline", "switched"}) {
      var root = update.prepare(stage, "two-sort", "continue");
      Files.writeString(root.resolve("state-ttl"), "1 h");
      Files.writeString(root.resolve("native-operator"), "NativeColumnarTopN");
      Files.writeString(
          root.resolve("query.sql"),
          "INSERT INTO output_table SELECT k,v,rn FROM (SELECT *,ROW_NUMBER() OVER"
              + " (PARTITION BY k ORDER BY c DESC,v ASC NULLS FIRST) AS rn FROM"
              + " (SELECT k,v,COUNT(*) AS c,COALESCE(MOD(ABS(k),3)+1,2) AS b"
              + " FROM input_table GROUP BY k,v)) WHERE rn<=" + (variable ? "b" : "3"));
    }
    var switched = directory.resolve("switched");
    CanonicalJobRunner.configureStockCheckpoint(switched, incremental);
    new CanonicalJobRunner(directory)
        .verifyJoinSwitch(directory.resolve("baseline"), switched, false, "rocksdb", "continue", "TopN");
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
