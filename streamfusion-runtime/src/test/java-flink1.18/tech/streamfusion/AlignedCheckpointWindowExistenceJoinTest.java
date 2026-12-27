package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.streamfusion.state.AlignedCheckpointEvidence;

class AlignedCheckpointWindowExistenceJoinTest {
  @TempDir Path directory;

  @ParameterizedTest
  @CsvSource({
    "SEMI,TUMBLE,false,false",
    "SEMI,HOP,true,true",
    "SEMI,CUMULATE,false,true",
    "ANTI,HOP,false,false",
    "ANTI,CUMULATE,true,false",
    "ANTI,TUMBLE,false,true"
  })
  @Timeout(value = 4, unit = TimeUnit.MINUTES)
  void pendingExistenceJoinImportsReleasedAlignedCheckpoint(
      String kind, String shape, boolean keyless, boolean incremental) throws Exception {
    var fixture = new CanonicalOrdinaryWindowJoinJobTest();
    fixture.directory = directory;
    var baseline = fixture.prepare("baseline", kind, shape, keyless);
    var switched = fixture.prepare("switched", kind, shape, keyless);
    CanonicalJobRunner.configureStockCheckpoint(switched, incremental);
    if (keyless) Files.createFile(switched.resolve("prefix-stock-heap-timers"));
    new CanonicalJobRunner(directory)
        .verifyJoinSwitch(baseline, switched, false, "rocksdb", "continuation", "WindowJoin");
    var prefix = switched.resolve("prefix-savepoint");
    var middle = switched.resolve("middle-savepoint");
    assertFalse(
        AlignedCheckpointEvidence.stockManagedOperators(prefix).isEmpty(),
        "The Flink checkpoint must contain pending join state");
    assertEquals(
        AlignedCheckpointEvidence.operators(prefix),
        AlignedCheckpointEvidence.operators(middle),
        "Checkpoint operator IDs changed when the native join took over");
  }
}
