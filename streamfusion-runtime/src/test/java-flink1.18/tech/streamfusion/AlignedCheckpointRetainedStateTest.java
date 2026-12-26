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
import org.junit.jupiter.params.provider.ValueSource;

class AlignedCheckpointRetainedStateTest {
  @TempDir Path directory;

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
