package tech.streamfusion.paimon;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.TimeZone;
import java.util.concurrent.TimeUnit;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.SimpleCounter;
import org.apache.flink.runtime.testutils.InMemoryReporter;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.util.function.FunctionWithException;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.flink.source.FileStoreSourceSplit;
import org.apache.paimon.flink.source.FileStoreSourceSplitSerializer;
import org.apache.paimon.flink.source.align.AlignedContinuousFileSplitEnumerator;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.table.system.AuditLogTable;
import org.apache.paimon.table.system.BinlogTable;
import org.apache.paimon.types.RowKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.streamfusion.CheckpointHandoffFixture;
import tech.streamfusion.paimon.NativePaimonSource.ReadMode;

class PaimonAlignedCheckpointHandoffTest {
  @TempDir Path directory;

  @ParameterizedTest
  @CsvSource({
    "parquet,false,true,true,false,false",
    "parquet,false,true,true,false,true",
    "orc,true,false,true,false,false",
    "orc,true,false,true,false,true",
    "parquet,false,true,false,false,false",
    "parquet,false,true,false,false,true",
    "parquet,false,true,true,true,false",
    "parquet,false,true,true,true,true",
    "orc,false,false,true,true,false",
    "orc,false,false,true,true,true",
    "orc,true,false,true,true,false",
    "orc,true,false,true,true,true",
    "parquet,false,true,false,true,false",
    "parquet,false,true,false,true,true",
    "orc,false,true,false,false,true"
  })
  @Timeout(150)
  void systemTableRowsContinueAcrossCheckpointHandoff(
      String format,
      boolean includeSequence,
      boolean incremental,
      boolean keyed,
      boolean binlog,
      boolean filtered)
      throws Exception {
    org.junit.jupiter.api.Assumptions.assumeTrue(
        !includeSequence || paimonOptionExists("TABLE_READ_SEQUENCE_NUMBER_ENABLED"));
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    batch.executeSql(
        "CREATE TABLE input_rows(id BIGINT NOT NULL,v BIGINT"
            + (keyed ? ",PRIMARY KEY(id) NOT ENFORCED" : "")
            + ") WITH ('bucket'='1','write-only'='true',"
            + (keyed ? "'changelog-producer'='input'," : "'bucket-key'='id',")
            + "'continuous.discovery-interval'='100 ms','file.format'='"
            + format
            + "'"
            + (includeSequence ? ",'table-read.sequence-number.enabled'='true'" : "")
            + ")");
    String payloadType = binlog ? "ARRAY<BIGINT>" : "BIGINT";
    batch.executeSql(
        "CREATE TABLE output_rows(kind STRING,seq BIGINT,id "
            + payloadType
            + ",v "
            + payloadType
            + ") WITH ('bucket'='1','bucket-key'='seq','write-only'='true')");
    var input = table("input_rows");
    var output = table("output_rows");
    commit(input, 1, GenericRow.of(1L, 10L));
    String query =
        "INSERT INTO output_rows SELECT rowkind,"
            + (includeSequence ? "_SEQUENCE_NUMBER" : "CAST(0 AS BIGINT)")
            + ",id,v FROM `input_rows$"
            + (binlog ? "binlog" : "audit_log")
            + "`"
            + (filtered
                ? binlog ? " WHERE rowkind <> '-D'" : " WHERE id >= 1 AND rowkind <> '-U'"
                : "");
    var read =
        (FunctionWithException<FileStoreTable, List<String>, Exception>)
            table -> systemRows(table, binlog);
    var metrics = InMemoryReporter.createWithRetainedMetrics();
    try (var fixture =
        new CheckpointHandoffFixture(
            directory.resolve("checkpoints"), incremental, 250, 4, metrics)) {
      var stock = fixture.submit(query, this::openCatalog, null, false);
      await(stock, output, List.of("+I:0:1:10"), read);
      var graph = fixture.vertices(stock);
      var checkpoint = fixture.checkpoint(stock);
      fixture.cancelAndWait(stock);

      if (keyed) {
        commit(
            input,
            2,
            GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1L, 10L),
            GenericRow.ofKind(RowKind.UPDATE_AFTER, 1L, 12L),
            GenericRow.of(2L, 20L));
      } else {
        commit(input, 2, GenericRow.of(2L, 20L), GenericRow.of(3L, 30L), GenericRow.of(4L, 40L));
      }
      var handoff =
          fixture.submit(
              query,
              tables -> {
                openCatalog(tables);
                if (filtered) {
                  var explain = tables.explainSql(query);
                  assertTrue(
                      explain
                          .lines()
                          .anyMatch(
                              line ->
                                  line.contains("TableSourceScan") && line.contains("filter=[")),
                      explain);
                  assertFalse(explain.contains("predicate-pruned checkpoint offsets"), explain);
                }
                if (!binlog && !includeSequence && keyed) {
                  tables.getConfig().set("streamfusion.operator.paimonSource.enabled", "false");
                  String explain = tables.explainSql(query);
                  assertTrue(
                      explain.contains("native Paimon source execution is disabled"), explain);
                  assertTrue(explain.contains("NativePaimonWriteOperator"), explain);
                  assertFalse(
                      explain.contains("its byte-backed string input needs Flink rows"), explain);
                  tables.getConfig().set("streamfusion.operator.paimonSource.enabled", "true");
                }
              },
              checkpoint,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(graph, fixture.vertices(handoff));
      var after =
          new ArrayList<>(
              keyed
                  ? (binlog
                      ? List.of(
                          "+I:0:1:10",
                          includeSequence ? "+U:1:1,1:10,12" : "+U:0:1,1:10,12",
                          includeSequence ? "+I:3:2:20" : "+I:0:2:20")
                      : List.of(
                          "+I:0:1:10",
                          includeSequence ? "-U:1:1:10" : "-U:0:1:10",
                          includeSequence ? "+U:2:1:12" : "+U:0:1:12",
                          includeSequence ? "+I:3:2:20" : "+I:0:2:20"))
                  : List.of("+I:0:1:10", "+I:0:2:20", "+I:0:3:30", "+I:0:4:40"));
      if (filtered && !binlog) after.removeIf(row -> row.startsWith("-U:"));
      Collections.sort(after);
      await(handoff, output, after, read);
      assertTrue(sourceMetric(metrics, handoff, "nativePaimonSourceRows") > 0);
      assertEquals(0, sourceMetric(metrics, handoff, "paimonSourceFallbackRows"));
      var next = fixture.checkpoint(handoff);
      assertEquals(after, read.apply(output));
      fixture.cancelAndWait(handoff);

      if (keyed) {
        commit(input, 3, GenericRow.ofKind(RowKind.DELETE, 2L, 20L), GenericRow.of(3L, 30L));
        if (!filtered || !binlog) after.add(includeSequence ? "-D:4:2:20" : "-D:0:2:20");
        after.add(includeSequence ? "+I:5:3:30" : "+I:0:3:30");
      } else {
        commit(input, 3, GenericRow.of(5L, 50L), GenericRow.of(6L, 60L));
        after.addAll(List.of("+I:0:5:50", "+I:0:6:60"));
      }
      var resumed =
          fixture.submit(
              query,
              this::openCatalog,
              next,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(graph, fixture.vertices(resumed));
      Collections.sort(after);
      await(resumed, output, after, read);
      assertTrue(sourceMetric(metrics, resumed, "nativePaimonSourceRows") > 0);
      assertEquals(0, sourceMetric(metrics, resumed, "paimonSourceFallbackRows"));
      fixture.checkpoint(resumed);
      assertEquals(after, read.apply(output));
      fixture.cancelAndWait(resumed);
    } finally {
      metrics.close();
    }
    assertNativeSystemTableOffset(input, includeSequence, binlog, filtered);
  }

  @ParameterizedTest
  @CsvSource({
    "parquet,false,true,false",
    "orc,false,true,true",
    "parquet,true,false,true",
    "orc,true,false,false"
  })
  @Timeout(150)
  void snapshotOrderedSystemTableContinuesAcrossCheckpoints(
      String format, boolean binlog, boolean includeSequence, boolean filtered) throws Exception {
    org.junit.jupiter.api.Assumptions.assumeTrue(paimonOptionExists("SEQUENCE_SNAPSHOT_ORDERING"));
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    batch.executeSql(
        "CREATE TABLE input_rows(id BIGINT NOT NULL,v BIGINT,PRIMARY KEY(id) NOT ENFORCED)"
            + " WITH ('bucket'='1','write-only'='true','sequence.snapshot-ordering'='true',"
            + "'continuous.discovery-interval'='100 ms','file.format'='"
            + format
            + "'"
            + (includeSequence ? ",'table-read.sequence-number.enabled'='true'" : "")
            + ")");
    String payload = binlog ? "ARRAY<BIGINT>" : "BIGINT";
    batch.executeSql(
        "CREATE TABLE output_rows(kind STRING,seq BIGINT,id "
            + payload
            + ",v "
            + payload
            + ") WITH ('bucket'='1','bucket-key'='seq','write-only'='true')");
    var input = table("input_rows");
    var output = table("output_rows");
    String query =
        "INSERT INTO output_rows SELECT rowkind,"
            + (includeSequence ? "_SEQUENCE_NUMBER" : "CAST(0 AS BIGINT)")
            + ",id,v FROM `input_rows$"
            + (binlog ? "binlog" : "audit_log")
            + "`"
            + (filtered ? binlog ? " WHERE rowkind <> '-D'" : " WHERE id >= 2" : "");
    var metrics = InMemoryReporter.createWithRetainedMetrics();
    var expected = new ArrayList<String>();
    try (var fixture =
        new CheckpointHandoffFixture(
            directory.resolve("checkpoints"), format.equals("parquet"), 250, 4, metrics)) {
      addSnapshotSystemRows(input, expected, 1, includeSequence, filtered && !binlog);
      var stock = fixture.submit(query, this::openCatalog, null, false);
      await(stock, output, expected, table -> systemRows(table, binlog));
      var vertices = fixture.vertices(stock);
      var checkpoint = fixture.checkpoint(stock);
      fixture.cancelAndWait(stock);

      addSnapshotSystemRows(input, expected, 2, includeSequence, false);
      addSnapshotSystemRows(input, expected, 3, includeSequence, false);
      var nativeJob =
          fixture.submit(
              query,
              this::openCatalog,
              checkpoint,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(vertices, fixture.vertices(nativeJob));
      await(nativeJob, output, expected, table -> systemRows(table, binlog));
      assertTrue(sourceMetric(metrics, nativeJob, "nativePaimonSourceRows") > 0);
      assertEquals(0, sourceMetric(metrics, nativeJob, "paimonSourceFallbackRows"));
      var next = fixture.checkpoint(nativeJob);
      fixture.cancelAndWait(nativeJob);

      addSnapshotSystemRows(input, expected, 4, includeSequence, false);
      var resumed =
          fixture.submit(
              query,
              this::openCatalog,
              next,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(vertices, fixture.vertices(resumed));
      await(resumed, output, expected, table -> systemRows(table, binlog));
      assertTrue(sourceMetric(metrics, resumed, "nativePaimonSourceRows") > 0);
      assertEquals(0, sourceMetric(metrics, resumed, "paimonSourceFallbackRows"));
      fixture.checkpoint(resumed);
      fixture.cancelAndWait(resumed);
    } finally {
      metrics.close();
    }
    assertNativeSystemTableOffset(input, includeSequence, binlog, false);
  }

  private static void addSnapshotSystemRows(
      FileStoreTable table, List<String> expected, long snapshot, boolean sequence, boolean prune)
      throws Exception {
    long first = 2 * snapshot - 1;
    long second = first + 1;
    commit(table, snapshot, GenericRow.of(first, first * 10), GenericRow.of(second, second * 10));
    String prefix = "+I:" + (sequence ? snapshot : 0) + ":";
    if (!prune) expected.add(prefix + first + ":" + first * 10);
    expected.add(prefix + second + ":" + second * 10);
    Collections.sort(expected);
  }

  private static List<String> systemRows(FileStoreTable table, boolean binlog) throws Exception {
    var builder = table.newReadBuilder();
    var rows = new ArrayList<String>();
    try (var reader = builder.newRead().createReader(builder.newScan().plan())) {
      reader.forEachRemaining(
          row ->
              rows.add(
                  row.getString(0)
                      + ":"
                      + row.getLong(1)
                      + ":"
                      + (binlog ? listValues(row.getArray(2)) : row.getLong(2))
                      + ":"
                      + (binlog ? listValues(row.getArray(3)) : row.getLong(3))));
    }
    Collections.sort(rows);
    return rows;
  }

  private static String listValues(InternalArray values) {
    return java.util.stream.IntStream.range(0, values.size())
        .mapToObj(index -> values.isNullAt(index) ? "null" : Long.toString(values.getLong(index)))
        .collect(java.util.stream.Collectors.joining(","));
  }

  private static long sourceMetric(InMemoryReporter metrics, JobClient job, String name) {
    return metrics.getMetricsByGroup().entrySet().stream()
        .filter(
            entry ->
                job.getJobID().toString().equals(entry.getKey().getAllVariables().get("<job_id>")))
        .map(entry -> entry.getValue().get(name))
        .filter(Counter.class::isInstance)
        .distinct()
        .mapToLong(metric -> ((Counter) metric).getCount())
        .sum();
  }

  @ParameterizedTest
  @CsvSource({
    "parquet,min,true,7,false",
    "orc,last_non_null_value,false,9,false",
    "parquet,deletion-vector,true,9,false",
    "orc,deletion-vector,false,9,false",
    "parquet,deletion-vector,true,9,true",
    "orc,deletion-vector,false,9,true",
    "parquet,deletion-vector-mixed,true,9,true",
    "orc,deletion-vector-mixed,false,9,true"
  })
  @Timeout(150)
  void primaryKeySnapshotResumesFromAnEmptyStockCheckpoint(
      String format, String function, boolean incremental, long merged, boolean filtered)
      throws Exception {
    boolean deletionVectors = function.startsWith("deletion-vector");
    boolean mergedDv = function.equals("deletion-vector-mixed");
    String bitmapOption =
        format.equals("orc") && paimonOptionExists("DELETION_VECTOR_BITMAP64")
            ? "'deletion-vectors.bitmap64'='true',"
            : "";
    String options =
        deletionVectors
            ? "'deletion-vectors.enabled'='true','num-levels'='5','compaction.size-ratio'='0',"
                + bitmapOption
            : "'write-only'='true','merge-engine'='aggregation','fields.v.aggregate-function'='"
                + function
                + "',";
    int first = filtered ? 1500 : 1;
    int last = filtered ? 4096 : 64;
    int inserted = last + 1;
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    batch.executeSql(
        "CREATE TABLE input_rows(id BIGINT NOT NULL,v BIGINT,PRIMARY KEY(id) NOT ENFORCED)"
            + " WITH ('bucket'='1','changelog-producer'='input',"
            + options
            + "'continuous.discovery-interval'='100 ms','file.format'='"
            + format
            + "')");
    batch.executeSql(
        "CREATE TABLE output_rows(id BIGINT NOT NULL,v BIGINT,PRIMARY KEY(id) NOT ENFORCED)"
            + " WITH ('bucket'='1','write-only'='true')");
    var input = table("input_rows");
    var output = table("output_rows");
    var query =
        "INSERT INTO output_rows SELECT id,v FROM input_rows"
            + (filtered ? " WHERE id >= " + first : "");
    var metrics = InMemoryReporter.createWithRetainedMetrics();
    try (var fixture =
        new CheckpointHandoffFixture(
            directory.resolve("checkpoints"), incremental, 250, 4, metrics)) {
      var stock = fixture.submit(query, this::openCatalog, null, false);
      var graph = fixture.vertices(stock);
      var checkpoint = fixture.checkpoint(stock);
      fixture.cancelAndWait(stock);

      var snapshotRows = new ArrayList<String>();
      if (deletionVectors) {
        // The small update run must be compacted independently of the larger base file.
        if (filtered) {
          var writer =
              input.copy(
                  format.equals("parquet")
                      ? java.util.Map.of("parquet.block.size", "4096", "parquet.page.size", "1024")
                      : java.util.Map.of(
                          "orc.row.index.stride", "1000", "orc.stripe.size", "65536"));
          var data = new GenericRow[last];
          for (int key = 1; key <= last; key++) {
            data[key - 1] = GenericRow.of((long) key, (long) key * 10);
          }
          commit(writer, 1, data);
        } else {
          var values = new StringBuilder("(1,7)");
          for (int key = 2; key <= last; key++) {
            values.append(",(").append(key).append(',').append(key * 10).append(')');
          }
          batch.executeSql("INSERT INTO input_rows VALUES " + values).await();
        }
        for (int key = first; key <= last; key++) {
          snapshotRows.add(key + ":" + (key == first ? merged : key * 10));
        }
        batch.executeSql("INSERT INTO input_rows VALUES (" + first + ",9)").await();
        if (mergedDv) {
          // Retain a level-zero update alongside the compacted files and their deletion vector.
          var writeOnly = input.copy(java.util.Map.of("write-only", "true"));
          int key = first + 1;
          commit(writeOnly, 2, GenericRow.of((long) key, (long) key * 10));
        }
      } else {
        snapshotRows.addAll(List.of("1:" + merged, "2:20"));
        commit(input, 1, GenericRow.of(1L, 7L), GenericRow.of(2L, 20L));
        commit(input, 2, GenericRow.of(1L, 9L));
      }
      var splits = input.newReadBuilder().newStreamScan().plan().splits();
      if (deletionVectors) {
        assertTrue(
            splits.stream()
                .map(DataSplit.class::cast)
                .flatMap(split -> split.deletionFiles().stream())
                .flatMap(List::stream)
                .anyMatch(
                    file -> file != null && file.cardinality() != null && file.cardinality() > 0),
            "Stock Paimon must publish a deletion vector in the restored snapshot");
      } else {
        assertTrue(splits.stream().anyMatch(split -> !((DataSplit) split).rawConvertible()));
      }
      Collections.sort(snapshotRows);
      var completeRows = rows(input);
      if (filtered) {
        completeRows.removeIf(row -> Long.parseLong(row.substring(0, row.indexOf(':'))) < first);
        assertDeletionVectorCursor(input, first, !mergedDv);
      }
      assertEquals(snapshotRows, completeRows);
      var nativeJob =
          fixture.submit(
              query,
              this::openCatalog,
              checkpoint,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(graph, fixture.vertices(nativeJob));
      await(nativeJob, output, snapshotRows);
      assertTrue(sourceMetric(metrics, nativeJob, "nativePaimonSourceRows") > 0);
      assertEquals(0, sourceMetric(metrics, nativeJob, "paimonSourceFallbackRows"));
      var next = fixture.checkpoint(nativeJob);
      fixture.cancelAndWait(nativeJob);

      if (deletionVectors) {
        batch
            .executeSql("INSERT INTO input_rows VALUES (" + first + ",3),(" + inserted + ",30)")
            .await();
      } else {
        commit(input, 3, GenericRow.of(1L, 3L), GenericRow.of(65L, 30L));
      }
      var resumed =
          fixture.submit(
              query,
              this::openCatalog,
              next,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(graph, fixture.vertices(resumed));
      snapshotRows.remove(first + ":" + merged);
      snapshotRows.addAll(List.of(first + ":3", inserted + ":30"));
      Collections.sort(snapshotRows);
      await(resumed, output, snapshotRows);
      assertTrue(sourceMetric(metrics, resumed, "nativePaimonSourceRows") > 0);
      assertEquals(0, sourceMetric(metrics, resumed, "paimonSourceFallbackRows"));
      fixture.checkpoint(resumed);
      fixture.cancelAndWait(resumed);
    } finally {
      metrics.close();
    }
  }

  @ParameterizedTest
  @CsvSource({"parquet,false", "parquet,true", "orc,false", "orc,true"})
  @Timeout(150)
  void appendSnapshotResumesAcrossAnAddedNullableColumn(String format, boolean filtered)
      throws Exception {
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    batch.executeSql(
        "CREATE TABLE input_rows(id BIGINT NOT NULL,v BIGINT)"
            + " WITH ('bucket'='-1','write-only'='true','continuous.discovery-interval'='100 ms',"
            + "'file.format'='"
            + format
            + "')");
    var oldInput = table("input_rows");
    batch.executeSql("ALTER TABLE input_rows ADD (extra BIGINT)");
    var input = table("input_rows");
    assertTrue(input.schema().id() > oldInput.schema().id());
    batch.executeSql(
        "CREATE TABLE output_rows(id BIGINT,v BIGINT) WITH ('bucket'='-1','write-only'='true')");
    var output = table("output_rows");
    var query =
        "INSERT INTO output_rows SELECT id,COALESCE(extra,CAST(-1 AS BIGINT)) FROM input_rows"
            + (filtered ? " WHERE extra IS NULL OR extra >= 200" : "");
    var metrics = InMemoryReporter.createWithRetainedMetrics();
    try (var fixture =
        new CheckpointHandoffFixture(directory.resolve("checkpoints"), true, 250, 4, metrics)) {
      var stock = fixture.submit(query, this::openCatalog, null, false);
      var graph = fixture.vertices(stock);
      var checkpoint = fixture.checkpoint(stock);
      fixture.cancelAndWait(stock);

      commit(oldInput, 1, GenericRow.of(1L, 10L));
      commit(input, 2, GenericRow.of(2L, 20L, 200L));
      var schemaIds =
          input.newReadBuilder().newStreamScan().plan().splits().stream()
              .map(DataSplit.class::cast)
              .flatMap(split -> split.dataFiles().stream())
              .map(file -> file.schemaId())
              .collect(java.util.stream.Collectors.toSet());
      assertEquals(java.util.Set.of(oldInput.schema().id(), input.schema().id()), schemaIds);
      var nativeJob =
          fixture.submit(
              query,
              this::openCatalog,
              checkpoint,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(graph, fixture.vertices(nativeJob));
      await(nativeJob, output, List.of("1:-1", "2:200"));
      assertTrue(sourceMetric(metrics, nativeJob, "nativePaimonSourceRows") > 0);
      assertEquals(0, sourceMetric(metrics, nativeJob, "paimonSourceFallbackRows"));
      var next = fixture.checkpoint(nativeJob);
      fixture.cancelAndWait(nativeJob);

      commit(input, 3, GenericRow.of(3L, 30L, 300L));
      var resumed =
          fixture.submit(
              query,
              this::openCatalog,
              next,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(graph, fixture.vertices(resumed));
      await(resumed, output, List.of("1:-1", "2:200", "3:300"));
      assertEquals(0, sourceMetric(metrics, resumed, "paimonSourceFallbackRows"));
      fixture.checkpoint(resumed);
      fixture.cancelAndWait(resumed);
    } finally {
      metrics.close();
    }
  }

  private static void assertNativeSystemTableOffset(
      FileStoreTable input, boolean includeSequence, boolean binlog, boolean filtered)
      throws Exception {
    var audit = binlog ? new BinlogTable(input) : new AuditLogTable(input);
    var names = audit.rowType().getFieldNames();
    var key = input.rowType().getFieldNames().get(0);
    var read =
        audit
            .newReadBuilder()
            .withProjection(
                includeSequence
                    ? new int[] {
                      names.indexOf(key),
                      names.indexOf("_SEQUENCE_NUMBER"),
                      names.indexOf("rowkind")
                    }
                    : binlog
                        ? new int[] {
                          names.indexOf(key), names.indexOf("rowkind"), names.indexOf("v")
                        }
                        : new int[] {names.indexOf(key), names.indexOf("rowkind")});
    if (filtered) {
      var predicates = new PredicateBuilder(audit.rowType());
      var changeKind = predicates.notEqual(names.indexOf("rowkind"), BinaryString.fromString("-D"));
      read.withFilter(
          binlog
              ? changeKind
              : PredicateBuilder.and(
                  changeKind, predicates.greaterOrEqual(names.indexOf(key), 1L)));
    }
    int kind = includeSequence ? 2 : 1;
    var serializer = new FileStoreSourceSplitSerializer();
    long checked = 0;
    long checkedStreaming = 0;
    var splits = new ArrayList<>(read.newScan().plan().splits());
    if (includeSequence && !binlog && PaimonVersion.snapshotSequenceOrdering(input.coreOptions())) {
      // Exercise local row-range rebasing when a streaming split has several files.
      var combined =
          splits.stream()
              .map(DataSplit.class::cast)
              .filter(split -> split.dataFiles().size() > 1)
              .findFirst()
              .orElseThrow();
      splits.add(
          DataSplit.builder()
              .withSnapshot(combined.snapshotId())
              .withPartition(combined.partition())
              .withBucket(combined.bucket())
              .withBucketPath(combined.bucketPath())
              .withDataFiles(combined.dataFiles())
              .isStreaming(true)
              .rawConvertible(true)
              .build());
    }
    // Paimon 1.0's binlog copy serializer needs the full payload, and 2.0's omits the sequence
    // column. Use stock-readable streaming splits in addition to sequence-enabled snapshots.
    if (!binlog || !includeSequence) {
      var tail = read.newStreamScan();
      tail.restore(input.snapshotManager().latestSnapshotId() - 1);
      splits.addAll(tail.plan().splits());
    }
    for (var split : splits) {
      var expected = new ArrayList<String>();
      try (var stock = read.newRead().createReader(split)) {
        stock.forEachRemaining(
            row ->
                expected.add(
                    (binlog ? listValues(row.getArray(0)) : row.getLong(0))
                        + ":"
                        + (includeSequence ? row.getLong(1) + ":" : "")
                        + row.getString(kind)));
      }
      if (expected.size() < 2) continue;
      var saved = new FileStoreSourceSplit("audit", split, 1);
      var restored = serializer.deserialize(serializer.getVersion(), serializer.serialize(saved));
      var nativeRows = new SimpleCounter();
      var fallbackRows = new SimpleCounter();
      var actual = new ArrayList<String>();
      try (var reader =
          new NativePaimonSplitReader(input, read, read.newRead(), 1, -1)
              .withSystemRead(binlog ? ReadMode.BINLOG : ReadMode.AUDIT_LOG, !filtered)
              .withExecutionCounters(nativeRows, fallbackRows)) {
        reader.handleSplitsChanges(new SplitsAddition<>(List.of(restored)));
        while (true) {
          var records = reader.fetch();
          try {
            if (!records.finishedSplits().isEmpty()) break;
            assertEquals("audit", records.nextSplit());
            var record = records.nextRecordFromSplit();
            try (var root = record.batch().root()) {
              for (int index = 0; index < root.getRowCount(); index++) {
                var id = root.getVector(0).getObject(index);
                actual.add(
                    (binlog
                            ? ((List<?>) id)
                                .stream()
                                    .map(String::valueOf)
                                    .collect(java.util.stream.Collectors.joining(","))
                            : id)
                        + ":"
                        + (includeSequence ? root.getVector(1).getObject(index) + ":" : "")
                        + root.getVector(kind).getObject(index));
              }
            }
            assertEquals(1 + actual.size(), record.nextOffset());
          } finally {
            records.recycle();
          }
        }
      }
      assertEquals(expected.subList(1, expected.size()), actual);
      assertEquals(actual.size(), nativeRows.getCount());
      assertEquals(0, fallbackRows.getCount());
      checked += actual.size();
      if (split instanceof DataSplit && ((DataSplit) split).isStreaming()) {
        checkedStreaming += actual.size();
      }
    }
    assertTrue(checked > 0, "system reader must resume inside a native split");
    if (filtered && binlog && !includeSequence) {
      assertTrue(checkedStreaming > 0, "the cursor must also cross a packed streaming update");
    }
  }

  @ParameterizedTest
  @CsvSource({
    "parquet,true,false", "parquet,false,false", "orc,true,false", "orc,false,false",
    "parquet,true,true", "orc,false,true"
  })
  void sourceResumesInsideAnIndexedFile(String format, boolean embedded, boolean evolution)
      throws Exception {
    if (evolution) org.junit.jupiter.api.Assumptions.assumeTrue(paimonOptionExists("BLOB_FIELD"));
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    batch.executeSql(
        "CREATE TABLE input_rows(id BIGINT NOT NULL,payload STRING)"
            + " WITH ('write-only'='true',"
            + (evolution
                ? "'bucket'='-1','row-tracking.enabled'='true','data-evolution.enabled'='true',"
                : "'bucket'='1','bucket-key'='id',")
            + "'file-index.bitmap.columns'='payload','file.format'='"
            + format
            + "','file-index.in-manifest-threshold'='"
            + (embedded ? "1 MB" : "1 B")
            + "')");
    var table = table("input_rows");
    var data = new GenericRow[64];
    for (int i = 0; i < data.length; i++) {
      data[i] = GenericRow.of((long) i, BinaryString.fromString(i % 3 == 0 ? "keep" : "skip"));
    }
    commit(table, 1, data);
    if (evolution) {
      commit(
          table,
          2,
          GenericRow.of(64L, BinaryString.fromString("a")),
          GenericRow.of(65L, BinaryString.fromString("z")));
      for (int i = 0; i < data.length; i++) {
        data[i] =
            GenericRow.of(66L + i, BinaryString.fromString(i % 3 == 0 ? "keep" : "skip"));
      }
      commit(table, 3, data);
    }
    var predicate = new PredicateBuilder(table.rowType()).equal(1, BinaryString.fromString("keep"));
    var read = table.newReadBuilder().withProjection(new int[] {0, 1}).withFilter(predicate);
    // Include a middle group whose statistics contain "keep" but whose bitmap rules it out.
    var splits = (evolution ? table.newReadBuilder() : read).newScan().plan().splits();
    assertEquals(1, splits.size());
    var split = (DataSplit) splits.get(0);
    assertEquals(evolution ? 3 : 1, split.dataFiles().size());
    var file = split.dataFiles().get(0);
    assertEquals(embedded, file.embeddedIndex() != null);
    assertEquals(!embedded, !file.extraFiles().isEmpty());
    var stock = new ArrayList<String>();
    try (var rows = read.newRead().createReader(split)) {
      rows.forEachRemaining(row -> stock.add(row.getLong(0) + ":" + row.getString(1)));
    }
    var expected =
        java.util.stream.LongStream.range(0, evolution ? 2 * data.length + 2 : data.length)
            .filter(id -> id != 64 && id != 65 && id % 3 == 0)
            .mapToObj(id -> id + ":keep")
            .collect(java.util.stream.Collectors.toList());
    assertEquals(expected, stock);
    assertNativeSplitSuffix(table, read, split, 7, stock);
    if (evolution) assertNativeSplitSuffix(table, read, split, 23, stock);
  }

  @ParameterizedTest
  @CsvSource({
    "parquet,false,false,false,false",
    "parquet,true,false,false,false",
    "orc,false,false,false,false",
    "orc,true,false,false,false",
    "parquet,false,true,false,false",
    "parquet,true,true,false,false",
    "orc,false,true,false,false",
    "orc,true,true,false,false",
    "parquet,true,true,true,false",
    "orc,true,true,true,false",
    "parquet,true,true,true,true",
    "orc,true,true,true,true"
  })
  @Timeout(100)
  void sourceRestoresTheCheckpointOffsetAfterFilePrunesRowGroups(
      String format, boolean multipleFiles, boolean primaryKey, boolean overlapping, boolean thin)
      throws Exception {
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    batch.executeSql(
        "CREATE TABLE input_rows(id BIGINT NOT NULL,payload STRING"
            + (primaryKey ? ",PRIMARY KEY(id) NOT ENFORCED" : "")
            + ") WITH ('bucket'='1','bucket-key'='id','write-only'='true','file.format'='"
            + format
            + "'"
            + (primaryKey ? ",'changelog-producer'='input'" : "")
            + (thin ? ",'data-file.thin-mode'='true'" : "")
            + ")");
    var table = table("input_rows");
    var data = new GenericRow[4096];
    for (int index = 0; index < data.length; index++) {
      data[index] =
          GenericRow.of(
              (long) index, BinaryString.fromString("payload-" + index + "-".repeat(200)));
    }
    // Only the fixture writer needs small row groups. The captured scan uses the catalog options.
    var writerTable =
        table.copy(
            format.equals("parquet")
                ? java.util.Map.of("parquet.block.size", "4096", "parquet.page.size", "1024")
                : java.util.Map.of("orc.row.index.stride", "1000", "orc.stripe.size", "65536"));
    if (overlapping) {
      commit(writerTable, 1, data);
      var updates = new GenericRow[data.length - 3072];
      for (int i = 0; i < updates.length; i++) {
        updates[i] = GenericRow.of(3072L + i, BinaryString.fromString("z-updated"));
      }
      commit(writerTable, 2, updates);
    } else if (multipleFiles) {
      commit(writerTable, 1, java.util.Arrays.copyOfRange(data, 0, 3072));
      commit(writerTable, 2, java.util.Arrays.copyOfRange(data, 3072, data.length));
    } else {
      commit(writerTable, 1, data);
    }
    var predicates = new PredicateBuilder(table.rowType());
    var keyFilter = predicates.greaterOrEqual(0, 2048L);
    var filter =
        overlapping
            ? PredicateBuilder.and(
                keyFilter, predicates.greaterOrEqual(1, BinaryString.fromString("z")))
            : keyFilter;
    var read = table.newReadBuilder().withProjection(new int[] {0, 1}).withFilter(filter);
    var splits = read.newScan().plan().splits();
    assertEquals(1, splits.size());
    var dataSplit = (DataSplit) splits.get(0);
    assertEquals(multipleFiles ? 2 : 1, dataSplit.dataFiles().size());
    if (primaryKey) {
      assertEquals(!multipleFiles, dataSplit.rawConvertible());
      assertTrue(
          dataSplit.dataFiles().stream().allMatch(file -> file.deleteRowCount().isPresent()));
    }
    if (overlapping && !thin && paimonOptionExists("SEQUENCE_SNAPSHOT_ORDERING")) {
      batch.executeSql(
          "CREATE TABLE sequence_rows(id BIGINT NOT NULL,payload STRING,"
              + "PRIMARY KEY(id) NOT ENFORCED) WITH ('bucket'='1','write-only'='true',"
              + "'sequence.snapshot-ordering'='true','file.format'='"
              + format
              + "')");
      var sequenceOrdered = table("sequence_rows");
      commit(sequenceOrdered, 1, GenericRow.of(1L, BinaryString.fromString("pruned")));
      commit(
          sequenceOrdered,
          2,
          GenericRow.of(3072L, BinaryString.fromString("old")),
          GenericRow.of(3073L, BinaryString.fromString("kept")));
      commit(sequenceOrdered, 3, GenericRow.of(3072L, BinaryString.fromString("new")));
      var sequenceRead = sequenceOrdered.newReadBuilder().withFilter(keyFilter);
      var seqSplits = sequenceRead.newScan().plan().splits();
      assertEquals(1, seqSplits.size());
      var seqSplit = (DataSplit) seqSplits.get(0);
      assertFalse(seqSplit.rawConvertible());
      assertEquals(2, seqSplit.dataFiles().size());
      var sequenceRows = new ArrayList<String>();
      try (var rows = sequenceRead.newRead().createReader(seqSplit)) {
        rows.forEachRemaining(row -> sequenceRows.add(row.getLong(0) + ":" + row.getString(1)));
      }
      assertEquals(List.of("3072:new", "3073:kept"), sequenceRows);
      assertNativeSplitSuffix(sequenceOrdered, sequenceRead, seqSplit, 0, sequenceRows);
      assertNativeSplitSuffix(sequenceOrdered, sequenceRead, seqSplit, 1, sequenceRows);
    }
    var stock = new ArrayList<String>();
    try (var rows = read.newRead().createReader(splits.get(0))) {
      rows.forEachRemaining(row -> stock.add(row.getLong(0) + ":" + row.getString(1)));
    }
    assertTrue(stock.size() < data.length, "the released decoder must prune rows");
    if (overlapping) {
      assertTrue(
          stock.stream().anyMatch(row -> row.startsWith("2600:payload-")),
          "the value filter must stay above overlapping runs");
      assertTrue(stock.contains("3072:z-updated"), "the later version must win the merge");
    }
    assertNativeSplitSuffix(table, read, dataSplit, 7, stock);

    var audit = new AuditLogTable(table);
    var auditTypes = audit.rowType();
    var auditFilter =
        new PredicateBuilder(auditTypes).greaterOrEqual(auditTypes.getFieldIndex("id"), 2048L);
    var auditRead =
        audit
            .newReadBuilder()
            .withProjection(
                new int[] {auditTypes.getFieldIndex("id"), auditTypes.getFieldIndex("payload")})
            .withFilter(auditFilter);
    var auditSplits = auditRead.newScan().plan().splits();
    assertEquals(1, auditSplits.size());
    var auditRows = new ArrayList<String>();
    try (var rows = auditRead.newRead().createReader(auditSplits.get(0))) {
      rows.forEachRemaining(row -> auditRows.add(row.getLong(0) + ":" + row.getString(1)));
    }
    assertTrue(auditRows.size() < data.length);
    assertNativeSplitSuffix(
        table, auditRead, (DataSplit) auditSplits.get(0), 7, auditRows, ReadMode.AUDIT_LOG);

    batch.executeSql(
        primaryKey
            ? "CREATE TABLE output_rows(id BIGINT NOT NULL,v BIGINT,PRIMARY KEY(id) NOT ENFORCED)"
                + " WITH ('bucket'='1','write-only'='true')"
            : "CREATE TABLE output_rows(id BIGINT,v BIGINT) WITH"
                + " ('bucket'='-1','write-only'='true')");
    var query =
        "INSERT INTO output_rows SELECT id,id FROM input_rows WHERE id >= 2048"
            + (overlapping ? " AND payload >= 'z'" : "");
    var output = table("output_rows");
    var expected =
        java.util.stream.LongStream.range(overlapping ? 3072 : 2048, data.length)
            .mapToObj(id -> id + ":" + id)
            .collect(java.util.stream.Collectors.toCollection(ArrayList::new));
    Collections.sort(expected);
    var metrics = InMemoryReporter.createWithRetainedMetrics();
    try (var fixture =
        new CheckpointHandoffFixture(directory.resolve("checkpoints"), true, 250, 4, metrics)) {
      var released = fixture.submit(query, this::openCatalog, null, false);
      var graph = fixture.vertices(released);
      await(released, output, expected);
      var checkpoint = fixture.checkpoint(released);
      fixture.cancelAndWait(released);

      commit(
          writerTable,
          multipleFiles ? 3 : 2,
          GenericRow.of(42L, BinaryString.fromString("filtered")),
          GenericRow.of(5000L, BinaryString.fromString("z-kept")));
      expected.add("5000:5000");
      Collections.sort(expected);
      var job =
          fixture.submit(
              query,
              tables -> {
                openCatalog(tables);
                var explain = tables.explainSql(query);
                assertFalse(
                    explain.contains(
                        "Paimon uses the released split decoder for predicate-pruned checkpoint"
                            + " offsets"),
                    explain);
                if (primaryKey) {
                  assertTrue(
                      explain.contains(
                          "for unsupported filtered primary-key split layouts"),
                      explain);
                }
              },
              checkpoint,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(graph, fixture.vertices(job));
      await(job, output, expected);
      assertTrue(sourceMetric(metrics, job, "nativePaimonSourceRows") > 0);
      assertEquals(0, sourceMetric(metrics, job, "paimonSourceFallbackRows"));
      fixture.checkpoint(job);
      fixture.cancelAndWait(job);
    } finally {
      metrics.close();
    }
  }

  private static void assertDeletionVectorCursor(
      FileStoreTable table, int first, boolean rawConvertible) throws Exception {
    var predicate = new PredicateBuilder(table.rowType()).greaterOrEqual(0, (long) first);
    var read = table.newReadBuilder().withFilter(predicate);
    var split =
        read.newStreamScan().plan().splits().stream()
            .map(DataSplit.class::cast)
            .filter(
                data ->
                    data.deletionFiles().stream()
                        .flatMap(List::stream)
                        .anyMatch(
                            file ->
                                file != null
                                    && file.cardinality() != null
                                    && file.cardinality() > 0))
            .findFirst()
            .orElseThrow();
    if (!rawConvertible && split.rawConvertible()) {
      assertFalse(
          paimonOptionExists("DELETION_VECTOR_BITMAP64"),
          "the modern enumerator must produce a merge split for the mixed-level files");
      // Paimon 1.0 still plans a raw snapshot for this fixture. Drive its released merge
      // reader over the same persisted files and deletion vectors to exercise both cursors.
      split =
          DataSplit.builder()
              .withSnapshot(split.snapshotId())
              .withPartition(split.partition())
              .withBucket(split.bucket())
              .withBucketPath(split.bucketPath())
              .withDataFiles(split.dataFiles())
              .withDataDeletionFiles(split.deletionFiles().orElseThrow())
              .rawConvertible(false)
              .build();
    }
    assertEquals(rawConvertible, split.rawConvertible());
    var stock = new ArrayList<String>();
    var unpruned = new ArrayList<String>();
    var unprunedRead = table.newReadBuilder();
    try (var raw = unprunedRead.newRead().createReader(split);
        var filtered = read.newRead().createReader(split)) {
      raw.forEachRemaining(row -> unpruned.add(row.getLong(0) + ":" + row.getLong(1)));
      filtered.forEachRemaining(row -> stock.add(row.getLong(0) + ":" + row.getLong(1)));
    }
    assertTrue(stock.size() < unpruned.size(), "stock Paimon must prune rows in the DV split");
    if (table.coreOptions().fileFormatString().equals("orc")) {
      assertNativeSplitSuffix(table, unprunedRead, split, unpruned.size() / 2, unpruned);
    }
    assertNativeSplitSuffix(table, read, split, 0, stock);
    assertNativeSplitSuffix(table, read, split, stock.size() / 2, stock);

    var audit = new AuditLogTable(table);
    var type = audit.rowType();
    var auditRead =
        audit
            .newReadBuilder()
            .withProjection(new int[] {type.getFieldIndex("id"), type.getFieldIndex("v")})
            .withFilter(
                new PredicateBuilder(type).greaterOrEqual(type.getFieldIndex("id"), (long) first));
    var auditRows = new ArrayList<String>();
    try (var reader = auditRead.newRead().createReader(split)) {
      reader.forEachRemaining(row -> auditRows.add(row.getLong(0) + ":" + row.getLong(1)));
    }
    assertNativeSplitSuffix(
        table, auditRead, split, auditRows.size() / 2, auditRows, ReadMode.AUDIT_LOG);
  }

  private static void assertNativeSplitSuffix(
      FileStoreTable table, ReadBuilder read, Split dataSplit, int offset, List<String> stock)
      throws Exception {
    assertNativeSplitSuffix(table, read, dataSplit, offset, stock, ReadMode.DATA);
  }

  private static void assertNativeSplitSuffix(
      FileStoreTable table,
      ReadBuilder read,
      Split dataSplit,
      int offset,
      List<String> stock,
      ReadMode mode)
      throws Exception {
    assertSplitSuffix(table, read, read.newRead(), dataSplit, offset, stock, mode, true);
  }

  private static void assertSplitSuffix(
      FileStoreTable table,
      ReadBuilder read,
      TableRead released,
      Split dataSplit,
      int offset,
      List<String> stock,
      ReadMode mode,
      boolean nativeExpected)
      throws Exception {
    assertSplitSuffix(table, read, released, dataSplit, offset, stock, mode, nativeExpected, null);
  }

  private static void assertSplitSuffix(
      FileStoreTable table,
      ReadBuilder read,
      TableRead released,
      Split dataSplit,
      int offset,
      List<String> stock,
      ReadMode mode,
      boolean nativeExpected,
      List<RowKind> stockKinds)
      throws Exception {
    assertTrue(offset >= 0 && offset < stock.size());
    boolean orcDeletes =
        table.coreOptions().fileFormatString().equals("orc")
            && dataSplit instanceof DataSplit
            && ((DataSplit) dataSplit)
                .deletionFiles().stream()
                    .flatMap(List::stream)
                    .anyMatch(
                        file ->
                            file != null && file.cardinality() != null && file.cardinality() > 0);
    var serializer = new FileStoreSourceSplitSerializer();
    var split = new FileStoreSourceSplit("pruned", dataSplit, offset);
    var restored = serializer.deserialize(serializer.getVersion(), serializer.serialize(split));
    var actual = new ArrayList<String>();
    var nativeRows = new SimpleCounter();
    var releasedRows = new SimpleCounter();
    try (var reader =
        new NativePaimonSplitReader(table, read, released, 256, -1)
            .withSystemRead(mode, mode == ReadMode.DATA)) {
      reader.withExecutionCounters(nativeRows, releasedRows);
      reader.handleSplitsChanges(new SplitsAddition<>(List.of(restored)));
      while (true) {
        var records = reader.fetch();
        try {
          if (!records.finishedSplits().isEmpty()) break;
          assertEquals("pruned", records.nextSplit());
          var record = records.nextRecordFromSplit();
          try (var root = record.batch().root()) {
            if (orcDeletes) {
              assertTrue(root.getRowCount() <= 256, "the source keeps its original batch size");
            }
            for (int index = 0; index < root.getRowCount(); index++) {
              if (stockKinds != null) {
                var kind =
                    root.getVector(
                        tech.streamfusion.operator.RowDataArrowConverter.ROW_KIND_COLUMN);
                assertEquals(
                    stockKinds.get(offset + actual.size()).toByteValue(), kind.getObject(index));
              }
              actual.add(
                  root.getVector(0).getObject(index)
                      + ":"
                      + splitValue(root.getVector(1).getObject(index)));
            }
          }
          assertEquals(offset + actual.size(), record.nextOffset());
        } finally {
          records.recycle();
        }
      }
    }
    assertEquals(stock.size() - offset, actual.size(), "restored split row count");
    assertEquals(stock.subList(offset, stock.size()), actual);
    assertEquals(nativeExpected ? actual.size() : 0, nativeRows.getCount());
    assertEquals(nativeExpected ? 0 : actual.size(), releasedRows.getCount());
  }

  private static String splitValue(Object value) {
    if (value instanceof byte[])
      return java.util.Base64.getEncoder().encodeToString((byte[]) value);
    if (value instanceof List<?>) {
      return ((List<?>) value)
          .stream()
              .map(PaimonAlignedCheckpointHandoffTest::splitValue)
              .collect(java.util.stream.Collectors.joining(", ", "[", "]"));
    }
    if (value instanceof java.util.Map<?, ?>) {
      return ((java.util.Map<?, ?>) value)
          .entrySet().stream()
              .map(entry -> entry.getKey() + "=" + splitValue(entry.getValue()))
              .sorted()
              .collect(java.util.stream.Collectors.joining(", ", "{", "}"));
    }
    return String.valueOf(value);
  }

  @ParameterizedTest
  @CsvSource({"input,parquet", "input,orc", "none,parquet", "none,orc"})
  @Timeout(150)
  void chainTableContinuesFromSnapshotToDeltaAcrossHandoffs(String changelog, String format)
      throws Exception {
    var batch = createChainTable(changelog, format, "BIGINT");
    batch.executeSql(
        "CREATE TABLE output_rows(k BIGINT NOT NULL,total BIGINT,"
            + "PRIMARY KEY(k) NOT ENFORCED) WITH ('bucket'='1','write-only'='true')");
    batch
        .executeSql(
            "INSERT INTO `input_rows$branch_snapshot` VALUES"
                + " (1,1,10,'20261001'),(2,1,7,'20261001')")
        .await();
    batch.executeSql("INSERT INTO `input_rows$branch_delta` VALUES (3,2,20,'20261002')").await();

    batch.executeSql("INSERT INTO input_rows VALUES (4,1,40,'20260930')").await();

    var chain = table("input_rows");
    for (boolean merge : List.of(false, true)) {
      var scan =
          chain.copy(
              java.util.Map.of("chain-table.streaming.merge-snapshot", Boolean.toString(merge)));
      var read = scan.newReadBuilder().withProjection(new int[] {0, 3});
      var splits = read.newStreamScan().plan().splits();
      assertEquals(merge ? 1 : 2, splits.size());
      var startingRows = new ArrayList<String>();
      for (var split : splits) {
        var stockRows = new ArrayList<String>();
        try (var reader = read.newRead().createReader(split)) {
          reader.forEachRemaining(row -> stockRows.add(row.getLong(0) + ":" + row.getString(1)));
        }
        assertFalse(stockRows.isEmpty());
        assertNativeSplitSuffix(scan, read, split, stockRows.size() - 1, stockRows);
        if (merge) assertNativeDisjointChainDeletion(scan, split);
        startingRows.addAll(stockRows);
      }
      Collections.sort(startingRows);
      assertEquals(
          merge
              ? List.of("1:20261002", "2:20261002", "3:20261002")
              : List.of("1:20261001", "2:20261001", "3:20261002"),
          startingRows);
    }

    for (boolean failFast : List.of(true, false)) {
      var boundedTable =
          chain.copy(
              java.util.Map.of("scan.fallback-branch.read-fail-fast", Boolean.toString(failFast)));
      var bounded = boundedTable.newReadBuilder().withProjection(new int[] {0, 3});
      var boundedSplits = bounded.newScan().plan().splits();
      assertTrue(boundedSplits.size() >= 2);
      var boundedRows = new ArrayList<String>();
      for (var split : boundedSplits) {
        var stockRows = new ArrayList<String>();
        try (var reader = bounded.newRead().createReader(split)) {
          reader.forEachRemaining(row -> stockRows.add(row.getLong(0) + ":" + row.getString(1)));
        }
        assertFalse(stockRows.isEmpty());
        assertNativeSplitSuffix(boundedTable, bounded, split, stockRows.size() - 1, stockRows);
        boundedRows.addAll(stockRows);
      }
      assertTrue(boundedRows.contains("4:20260930"));
      assertTrue(boundedRows.contains("3:20261002"));
    }

    var output = table("output_rows");
    String query = "INSERT INTO output_rows SELECT k,SUM(v) FROM input_rows WHERE k = 1 GROUP BY k";
    var metrics = InMemoryReporter.createWithRetainedMetrics();
    try (var fixture =
        new CheckpointHandoffFixture(directory.resolve("checkpoints"), true, 250, 4, metrics)) {
      var stock = fixture.submit(query, this::openCatalog, null, false);
      await(stock, output, List.of("1:10"));
      var graph = fixture.vertices(stock);
      var stockCheckpoint = fixture.checkpoint(stock);
      fixture.cancelAndWait(stock);

      batch.executeSql("INSERT INTO `input_rows$branch_delta` VALUES (1,3,30,'20261003')").await();
      var handoff =
          fixture.submit(
              query,
              tables -> {
                openCatalog(tables);
                var explain = tables.explainSql(query);
                assertTrue(explain.contains("NativePaimonSource"), explain);
                assertTrue(
                    explain.contains(
                        "Paimon uses the released split decoder for unsupported chain"),
                    explain);
              },
              stockCheckpoint,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(graph, fixture.vertices(handoff));
      await(handoff, output, List.of("1:40"));
      assertTrue(sourceMetric(metrics, handoff, "nativePaimonSourceRows") > 0);
      assertEquals(0, sourceMetric(metrics, handoff, "paimonSourceFallbackRows"));
      var checkpoint = fixture.checkpoint(handoff);
      fixture.cancelAndWait(handoff);

      batch.executeSql("INSERT INTO `input_rows$branch_delta` VALUES (1,4,40,'20261004')").await();
      var resumed =
          fixture.submit(
              query,
              this::openCatalog,
              checkpoint,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(graph, fixture.vertices(resumed));
      await(resumed, output, List.of("1:80"));
      assertTrue(sourceMetric(metrics, resumed, "nativePaimonSourceRows") > 0);
      assertEquals(0, sourceMetric(metrics, resumed, "paimonSourceFallbackRows"));
      fixture.cancelAndWait(resumed);
    } finally {
      metrics.close();
    }
  }

  @Test
  void boundedChainRetriesMainOnlyAfterTheReleasedSupplementalOpenFails() throws Exception {
    var batch = createChainTable("none", "parquet", "BIGINT");
    batch
        .executeSql(
            "INSERT INTO `input_rows$branch_snapshot` VALUES"
                + " (1,1,10,'20261001'),(2,1,20,'20261001'),(3,1,30,'20261001')")
        .await();
    batch
        .executeSql(
            "INSERT INTO `input_rows$branch_delta` VALUES (2,2,200,'20261002'),(4,2,40,'20261002')")
        .await();

    var table =
        table("input_rows").copy(java.util.Map.of("scan.fallback-branch.read-fail-fast", "false"));
    var read = table.newReadBuilder().withProjection(new int[] {0, 2});
    var fallbackSplit =
        Class.forName("org.apache.paimon.table.FallbackReadFileStoreTable$FallbackSplit");
    var isFallback = fallbackSplit.getMethod("isFallback");
    Split split = null;
    for (var candidate : read.newScan().plan().splits()) {
      var input = PaimonVersion.resolveChainSplit(table, candidate, true, null, 1);
      if (input != null && input.supplemental != null && input.split.dataFiles().size() == 2) {
        split = candidate;
        break;
      }
    }
    assertNotNull(split);
    assertTrue((Boolean) isFallback.invoke(split));
    var stock = read.newRead();
    var stockRows = new ArrayList<String>();
    try (var reader = stock.createReader(split)) {
      reader.forEachRemaining(row -> stockRows.add(row.getLong(0) + ":" + row.getLong(1)));
    }
    assertEquals(List.of("1:10", "2:200", "3:30", "4:40"), stockRows);
    var attempts = new ArrayList<Split>();
    var failedOpen =
        (TableRead)
            Proxy.newProxyInstance(
                TableRead.class.getClassLoader(),
                new Class<?>[] {TableRead.class},
                (proxy, method, args) -> {
                  assertEquals("createReader", method.getName());
                  var opening = (Split) args[0];
                  attempts.add(opening);
                  if (attempts.size() == 1) {
                    assertFalse(fallbackSplit.isInstance(opening));
                    throw new IOException("Injected supplemental branch open failure");
                  }
                  assertFalse((Boolean) isFallback.invoke(opening));
                  return stock.createReader(opening);
                });
    assertSplitSuffix(table, read, failedOpen, split, 1, stockRows, ReadMode.DATA, false);
    assertEquals(2, attempts.size());
  }

  @ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings = {"parquet", "orc"})
  void resumesChainFilesFromDifferentSchemaIdsWithTheSameRowLayout(String format) throws Exception {
    var batch = createChainTable("none", format, "BIGINT");
    batch
        .executeSql(
            "INSERT INTO `input_rows$branch_snapshot` VALUES"
                + " (1,1,10,'20261001'),(2,1,20,'20261001'),(3,1,30,'20261001')")
        .await();
    batch.executeSql(
        "ALTER TABLE `input_rows$branch_snapshot` SET ('snapshot.num-retained.min'='3')");
    batch.executeSql("INSERT INTO `input_rows$branch_snapshot` VALUES (5,1,50,'20261001')").await();
    batch.executeSql("ALTER TABLE `input_rows$branch_delta` SET ('snapshot.num-retained.min'='4')");
    batch.executeSql(
        "ALTER TABLE `input_rows$branch_delta` SET ('snapshot.num-retained.max'='50')");
    batch
        .executeSql(
            "INSERT INTO `input_rows$branch_delta` VALUES (2,2,200,'20261002'),(4,2,40,'20261002')")
        .await();

    var table =
        table("input_rows").copy(java.util.Map.of("chain-table.streaming.merge-snapshot", "true"));
    var read = table.newReadBuilder().withProjection(new int[] {0, 2});
    var splits = read.newStreamScan().plan().splits();
    assertEquals(1, splits.size());
    var split = splits.get(0);
    @SuppressWarnings("unchecked")
    var dataFiles =
        (List<org.apache.paimon.io.DataFileMeta>)
            split.getClass().getMethod("dataFiles").invoke(split);
    assertEquals(
        3,
        dataFiles.stream()
            .mapToLong(org.apache.paimon.io.DataFileMeta::schemaId)
            .distinct()
            .count());
    var stockRows = new ArrayList<String>();
    try (var reader = read.newRead().createReader(split)) {
      reader.forEachRemaining(row -> stockRows.add(row.getLong(0) + ":" + row.getLong(1)));
    }
    assertEquals(List.of("1:10", "2:200", "3:30", "4:40", "5:50"), stockRows);
    assertNativeSplitSuffix(table, read, split, 1, stockRows);
  }

  @ParameterizedTest
  @CsvSource({
    "parquet,true,false,false",
    "parquet,false,false,false",
    "orc,true,false,false",
    "orc,false,false,false",
    "parquet,true,true,false",
    "orc,true,true,false",
    "orc,true,true,true"
  })
  void restoresMergedChainAfterValueColumnEvolution(
      String format, boolean evolveSnapshot, boolean collidingIds, boolean asyncOrc)
      throws Exception {
    var batch = createChainTable("none", format, "BIGINT");
    batch.executeSql(
        "ALTER TABLE `input_rows$branch_snapshot` SET ('snapshot.num-retained.min'='3')");
    batch.executeSql("ALTER TABLE `input_rows$branch_delta` RENAME v TO score");
    if (!collidingIds)
      batch.executeSql(
          "ALTER TABLE `input_rows$branch_delta` SET ('snapshot.num-retained.min'='5')");
    batch
        .executeSql(
            "INSERT INTO `input_rows$branch_snapshot` VALUES"
                + " (1,1,10,'20261001'),(2,1,20,'20261001'),(3,1,30,'20261001')")
        .await();
    batch.executeSql("INSERT INTO `input_rows$branch_delta` VALUES (4,2,40,'20261002')").await();
    batch.executeSql("ALTER TABLE input_rows RENAME v TO score");
    batch.executeSql("ALTER TABLE input_rows ADD (extra BIGINT)");
    batch.executeSql("ALTER TABLE `input_rows$branch_delta` ADD (extra BIGINT)");
    if (evolveSnapshot) {
      batch.executeSql("ALTER TABLE `input_rows$branch_snapshot` RENAME v TO score");
      batch.executeSql("ALTER TABLE `input_rows$branch_snapshot` ADD (extra BIGINT)");
    }
    batch
        .executeSql(
            "INSERT INTO `input_rows$branch_delta` VALUES"
                + " (2,3,200,'20261002',21),(5,3,50,'20261002',51)")
        .await();

    var options = new java.util.HashMap<String, String>();
    options.put("chain-table.streaming.merge-snapshot", "true");
    if (asyncOrc) options.put("file-reader-async-threshold", "0 b");
    var table = table("input_rows").copy(options);
    for (var column : List.of("score", "extra")) {
      for (boolean filtered : List.of(false, true)) {
        var read =
            table
                .newReadBuilder()
                .withProjection(new int[] {0, table.rowType().getFieldIndex(column)});
        if (filtered) read.withFilter(new PredicateBuilder(table.rowType()).greaterOrEqual(0, 2L));
        var splits = read.newStreamScan().plan().splits();
        assertEquals(1, splits.size());
        var split = splits.get(0);
        @SuppressWarnings("unchecked")
        var files =
            (List<org.apache.paimon.io.DataFileMeta>)
                split.getClass().getMethod("dataFiles").invoke(split);
        assertEquals(3, files.size());
        assertEquals(
            collidingIds ? 2 : 3,
            files.stream()
                .mapToLong(org.apache.paimon.io.DataFileMeta::schemaId)
                .distinct()
                .count());
        var stockRows = new ArrayList<String>();
        try (var reader = read.newRead().createReader(split)) {
          reader.forEachRemaining(
              row ->
                  stockRows.add(
                      row.getLong(0) + ":" + (row.isNullAt(1) ? "null" : row.getLong(1))));
        }
        if (!filtered)
          assertEquals(
              column.equals("score")
                  ? List.of(
                      "1:10",
                      "2:200",
                      "3:30",
                      collidingIds && !asyncOrc ? "4:null" : "4:40",
                      "5:50")
                  : List.of("1:null", "2:21", "3:null", "4:null", "5:51"),
              stockRows);
        assertNativeSplitSuffix(table, read, split, 1, stockRows);
      }
    }
  }

  @ParameterizedTest
  @CsvSource({"parquet,true", "parquet,false", "orc,true", "orc,false"})
  void resumesChainAfterTheFirstLazyFileDeterminesTheSchema(String format, boolean snapshotFirst)
      throws Exception {
    var batch = createChainTable("none", format, "BIGINT");
    for (String branch : List.of("snapshot", "delta")) {
      batch.executeSql("ALTER TABLE `input_rows$branch_" + branch + "` SET ('write-only'='true')");
    }
    String a = snapshotFirst ? "snapshot" : "delta";
    String b = snapshotFirst ? "delta" : "snapshot";
    String partitionA = snapshotFirst ? "20261001" : "20261002";
    String partitionB = snapshotFirst ? "20261002" : "20261001";
    insertChainRange(batch, a, partitionA, 1, 4);
    insertChainRange(batch, b, partitionB, 2, 6);
    batch.executeSql(
        "ALTER TABLE `input_rows$branch_snapshot` SET ('snapshot.num-retained.min'='3')");
    batch.executeSql("ALTER TABLE `input_rows$branch_delta` RENAME v TO score");
    batch.executeSql("ALTER TABLE input_rows RENAME v TO score");
    insertChainRange(batch, a, partitionA, 5, 10);
    insertChainRange(batch, b, partitionB, 8, 12);

    var table =
        table("input_rows").copy(java.util.Map.of("chain-table.streaming.merge-snapshot", "true"));
    var splits = table.newReadBuilder().newStreamScan().plan().splits();
    assertEquals(1, splits.size());
    var split = splits.get(0);
    @SuppressWarnings("unchecked")
    var files =
        (List<org.apache.paimon.io.DataFileMeta>)
            split.getClass().getMethod("dataFiles").invoke(split);
    var fileTable = PaimonVersion.fileSelectionTable(table);
    var sections =
        new org.apache.paimon.mergetree.compact.IntervalPartition(
                files, PaimonVersion.keyComparator(fileTable))
            .partition();
    assertEquals(1, sections.size());
    var runs = sections.get(0);
    assertEquals(2, runs.size());
    assertTrue(runs.stream().allMatch(run -> run.files().size() == 2));
    var seedCandidates =
        runs.stream().map(run -> run.files().get(1)).collect(java.util.stream.Collectors.toList());
    assertEquals(seedCandidates.get(0).schemaId(), seedCandidates.get(1).schemaId());
    assertTrue(
        runs.stream()
            .allMatch(run -> run.files().get(0).schemaId() != run.files().get(1).schemaId()));
    for (boolean filtered : List.of(false, true)) {
      var read = table.newReadBuilder().withProjection(new int[] {0, 2});
      if (filtered) read.withFilter(new PredicateBuilder(table.rowType()).greaterOrEqual(0, 7L));
      var stockRows = new ArrayList<String>();
      try (var reader = read.newRead().createReader(split)) {
        reader.forEachRemaining(
            row ->
                stockRows.add(row.getLong(0) + ":" + (row.isNullAt(1) ? "null" : row.getLong(1))));
      }
      assertTrue(stockRows.contains(filtered ? "12:120" : "12:null"), stockRows.toString());
      if (!filtered) {
        assertTrue(stockRows.contains("5:50"), stockRows.toString());
      }
      assertNativeSplitSuffix(table, read, split, 1, stockRows);
    }
    if (snapshotFirst) {
      var retryTable = table.copy(java.util.Map.of("scan.fallback-branch.read-fail-fast", "false"));
      var boundedRead = retryTable.newReadBuilder().withProjection(new int[] {0, 2});
      boolean checked = false;
      for (var candidate : boundedRead.newScan().plan().splits()) {
        var input = PaimonVersion.resolveChainSplit(retryTable, candidate, true, null, 256);
        if (input != null && input.supplemental != null && input.split == null) {
          var stockRows = new ArrayList<String>();
          try (var reader = boundedRead.newRead().createReader(candidate)) {
            reader.forEachRemaining(
                row ->
                    stockRows.add(
                        row.getLong(0) + ":" + (row.isNullAt(1) ? "null" : row.getLong(1))));
          }
          assertNativeSplitSuffix(retryTable, boundedRead, candidate, 1, stockRows);
          checked = true;
        }
      }
      assertTrue(checked, "the released branch open must precede cache resolution");
    }
  }

  private static void insertChainRange(
      TableEnvironment batch, String branch, String partition, long first, long last)
      throws Exception {
    batch
        .executeSql(
            "INSERT INTO `input_rows$branch_"
                + branch
                + "` VALUES ("
                + first
                + ",1,"
                + first * 10
                + ",'"
                + partition
                + "'),("
                + last
                + ",1,"
                + last * 10
                + ",'"
                + partition
                + "')")
        .await();
  }

  @Test
  void chainCacheKeepsPhysicalOrcStatisticsWhenTheDecoderMatchesTheCurrentSchema()
      throws Exception {
    var batch = createChainTable("none", "orc", "BIGINT");
    for (var name :
        List.of("input_rows", "input_rows$branch_delta", "input_rows$branch_snapshot")) {
      batch.executeSql("ALTER TABLE `" + name + "` ADD (obsolete BIGINT, event_time TIMESTAMP(3))");
    }
    batch.executeSql("ALTER TABLE input_rows DROP obsolete");
    batch.executeSql("ALTER TABLE `input_rows$branch_delta` DROP obsolete");
    batch.executeSql(
        "ALTER TABLE `input_rows$branch_snapshot` SET ('snapshot.num-retained.min'='3')");
    batch
        .executeSql(
            "INSERT INTO `input_rows$branch_delta` VALUES"
                + " (1,2,10,'20261002',TIMESTAMP '2026-10-02 00:00:00'),"
                + " (2,2,20,'20261002',TIMESTAMP '2026-10-02 00:00:00')")
        .await();
    batch
        .executeSql(
            "INSERT INTO `input_rows$branch_snapshot` VALUES"
                + " (3,1,30,'20261001',99,TIMESTAMP '2026-10-01 00:00:00'),"
                + " (4,1,40,'20261001',99,TIMESTAMP '2026-10-01 00:00:00')")
        .await();

    var table =
        table("input_rows").copy(java.util.Map.of("chain-table.streaming.merge-snapshot", "true"));
    var read = table.newReadBuilder().withProjection(new int[] {0, 2});
    var splits = read.newStreamScan().plan().splits();
    assertEquals(1, splits.size());
    var split = splits.get(0);
    var resolved = PaimonVersion.resolveChainSplit(table, split, true, null, 1);
    assertNotNull(resolved);
    assertTrue(PaimonVersion.historicalKeyedSchemas(resolved.split).isEmpty());
    assertTrue(
        resolved.split.dataFiles().stream()
            .map(file -> PaimonVersion.schemaForFileStatistics(resolved.split, file))
            .anyMatch(schema -> schema != null && schema.fieldNames().contains("obsolete")));
    var stockRows = new ArrayList<String>();
    try (var reader = read.newRead().createReader(split)) {
      reader.forEachRemaining(row -> stockRows.add(row.getLong(0) + ":" + row.getLong(1)));
    }
    assertEquals(List.of("1:10", "2:20", "3:30", "4:40"), stockRows);
    assertNativeSplitSuffix(table, read, split, 1, stockRows);
  }

  @ParameterizedTest
  @CsvSource({"parquet,false", "orc,false", "parquet,true", "orc,true"})
  void resumesHistoricalKeyedSnapshotAndDeltaAfterValueColumnEvolution(String format, boolean thin)
      throws Exception {
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    batch.executeSql(
        "CREATE TABLE input_rows(k BIGINT NOT NULL,v BIGINT,PRIMARY KEY(k) NOT ENFORCED)"
            + " WITH ('bucket'='1','changelog-producer'='input','file.format'='"
            + format
            + "','data-file.thin-mode'='"
            + thin
            + "')");
    batch.executeSql("INSERT INTO input_rows VALUES (0,0)").await();
    var input = table("input_rows");
    commit(
        input,
        2,
        GenericRow.ofKind(RowKind.UPDATE_BEFORE, 0L, 0L),
        GenericRow.ofKind(RowKind.UPDATE_AFTER, 0L, 7L),
        GenericRow.of(1L, 10L),
        GenericRow.of(2L, 20L),
        GenericRow.of(3L, 30L));
    var tail = input.newReadBuilder().newStreamScan();
    tail.restore(input.snapshotManager().latestSnapshotId());
    var pending = tail.plan().splits();
    assertEquals(1, pending.size());
    assertTrue(((DataSplit) pending.get(0)).isStreaming());

    batch.executeSql("ALTER TABLE input_rows RENAME v TO score");
    batch.executeSql("ALTER TABLE input_rows ADD (extra BIGINT)");
    batch.executeSql("INSERT INTO input_rows VALUES (2,200,21),(4,40,41)").await();
    var evolved = table("input_rows");
    for (var column : List.of("score", "extra")) {
      var read =
          evolved
              .newReadBuilder()
              .withProjection(new int[] {0, evolved.rowType().getFieldIndex(column)});
      var snapshotSplits = read.newScan().plan().splits();
      assertEquals(1, snapshotSplits.size());
      for (var split : List.of(pending.get(0), snapshotSplits.get(0))) {
        var stockRows = new ArrayList<String>();
        var stockKinds = new ArrayList<RowKind>();
        try (var reader = read.newRead().createReader(split)) {
          reader.forEachRemaining(
              row -> {
                stockKinds.add(row.getRowKind());
                stockRows.add(row.getLong(0) + ":" + (row.isNullAt(1) ? "null" : row.getLong(1)));
              });
        }
        boolean streaming = ((DataSplit) split).isStreaming();
        assertEquals(
            streaming
                ? column.equals("score")
                    ? List.of("0:0", "0:7", "1:10", "2:20", "3:30")
                    : List.of("0:null", "0:null", "1:null", "2:null", "3:null")
                : column.equals("score")
                    ? List.of("0:7", "1:10", "2:200", "3:30", "4:40")
                    : List.of("0:null", "1:null", "2:21", "3:null", "4:41"),
            stockRows);
        if (streaming) {
          assertEquals(
              List.of(
                  RowKind.UPDATE_BEFORE,
                  RowKind.UPDATE_AFTER,
                  RowKind.INSERT,
                  RowKind.INSERT,
                  RowKind.INSERT),
              stockKinds);
        }
        assertSplitSuffix(
            evolved,
            read,
            read.newRead(),
            split,
            1,
            stockRows,
            ReadMode.DATA,
            true,
            streaming ? stockKinds : null);
      }
    }
  }

  @ParameterizedTest
  @CsvSource({
    "parquet,TINYINT,SMALLINT,false",
    "orc,TINYINT,SMALLINT,false",
    "parquet,TINYINT,INT,false",
    "orc,TINYINT,INT,false",
    "parquet,TINYINT,BIGINT,false",
    "orc,TINYINT,BIGINT,false",
    "parquet,SMALLINT,INT,false",
    "orc,SMALLINT,INT,false",
    "parquet,SMALLINT,BIGINT,false",
    "orc,SMALLINT,BIGINT,false",
    "parquet,INT,BIGINT,false",
    "orc,INT,BIGINT,false",
    "parquet,INT,BIGINT,true",
    "orc,INT,BIGINT,true"
  })
  void restoresHistoricalKeyedFilesAfterIntegerWidening(
      String format, String originalType, String widenedType, boolean thin) throws Exception {
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    long storedMinimum =
        java.util.Map.of(
                "TINYINT", (long) Byte.MIN_VALUE,
                "SMALLINT", (long) Short.MIN_VALUE,
                "INT", (long) Integer.MIN_VALUE)
            .get(originalType);
    long widenedValue = -storedMinimum;
    batch.executeSql(
        "CREATE TABLE input_rows(k BIGINT NOT NULL,v "
            + originalType
            + ",PRIMARY KEY(k) NOT ENFORCED)"
            + " WITH ('bucket'='1','changelog-producer'='input','file.format'='"
            + format
            + "','data-file.thin-mode'='"
            + thin
            + "')");
    batch.executeSql("INSERT INTO input_rows VALUES (0,CAST(0 AS " + originalType + "))").await();
    batch
        .executeSql(
            String.format(
                "INSERT INTO input_rows VALUES (1,CAST(10 AS %1$s)),"
                    + "(2,CAST(%2$s AS %1$s)),(3,CAST(NULL AS %1$s))",
                originalType, storedMinimum))
        .await();
    var input = table("input_rows");
    var tail = input.newReadBuilder().newStreamScan();
    tail.restore(input.snapshotManager().latestSnapshotId());
    var pending = tail.plan().splits();
    assertEquals(1, pending.size());
    assertTrue(((DataSplit) pending.get(0)).isStreaming());

    batch.executeSql("ALTER TABLE input_rows MODIFY v " + widenedType);
    batch
        .executeSql(
            String.format(
                "INSERT INTO input_rows VALUES (1,CAST(%2$s AS %1$s)),(4,CAST(256 AS %1$s))",
                widenedType, widenedValue))
        .await();
    var evolved = table("input_rows");
    var payload =
        org.apache.paimon.data.InternalRow.createFieldGetter(evolved.rowType().getTypeAt(1), 1);
    var read = evolved.newReadBuilder();
    var snapshot = read.newScan().plan().splits();
    assertEquals(1, snapshot.size());
    for (var split : List.of(pending.get(0), snapshot.get(0))) {
      var stockRows = new ArrayList<String>();
      try (var reader = read.newRead().createReader(split)) {
        reader.forEachRemaining(
            row -> stockRows.add(row.getLong(0) + ":" + payload.getFieldOrNull(row)));
      }
      assertEquals(
          ((DataSplit) split).isStreaming()
              ? List.of("1:10", "2:" + storedMinimum, "3:null")
              : List.of("0:0", "1:" + widenedValue, "2:" + storedMinimum, "3:null", "4:256"),
          stockRows);
      assertNativeSplitSuffix(evolved, read, split, 1, stockRows);
    }
  }

  @ParameterizedTest
  @CsvSource({"parquet,false", "orc,false", "parquet,true", "orc,true"})
  @Timeout(150)
  void keyedSourceWithHistoricalFilesResumesFromStockCheckpoint(String format, boolean thin)
      throws Exception {
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    batch.executeSql(
        "CREATE TABLE input_rows(k BIGINT NOT NULL,v INT,PRIMARY KEY(k) NOT ENFORCED)"
            + " WITH ('bucket'='1','write-only'='true','changelog-producer'='input',"
            + "'continuous.discovery-interval'='100 ms','file.format'='"
            + format
            + "','data-file.thin-mode'='"
            + thin
            + "')");
    var oldInput = table("input_rows");
    batch.executeSql("ALTER TABLE input_rows MODIFY v BIGINT");
    batch.executeSql("ALTER TABLE input_rows RENAME v TO score");
    var input = table("input_rows");
    batch.executeSql(
        "CREATE TABLE output_rows(k BIGINT NOT NULL,v BIGINT,PRIMARY KEY(k) NOT ENFORCED)"
            + " WITH ('bucket'='1','write-only'='true','file.format'='parquet')");
    var output = table("output_rows");
    var metrics = InMemoryReporter.createWithRetainedMetrics();
    var query = "INSERT INTO output_rows SELECT k, score FROM input_rows";
    try (var fixture =
        new CheckpointHandoffFixture(directory.resolve("checkpoints"), true, 250, 4, metrics)) {
      var stock = fixture.submit(query, this::openCatalog, null, false);
      var graph = fixture.vertices(stock);
      var checkpoint = fixture.checkpoint(stock);
      fixture.cancelAndWait(stock);

      commit(oldInput, 1, GenericRow.of(1L, Integer.MIN_VALUE), GenericRow.of(2L, null));
      commit(input, 2, GenericRow.of(3L, 2_147_483_648L));
      var expected = List.of("1:-2147483648", "2:null", "3:2147483648");
      var nativeJob =
          fixture.submit(
              query,
              this::openCatalog,
              checkpoint,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(graph, fixture.vertices(nativeJob));
      await(nativeJob, output, expected);
      assertTrue(sourceMetric(metrics, nativeJob, "nativePaimonSourceRows") > 0);
      assertEquals(0, sourceMetric(metrics, nativeJob, "paimonSourceFallbackRows"));
      assertTrue(nativeParquetFiles(output) > 0);
      var next = fixture.checkpoint(nativeJob);
      fixture.cancelAndWait(nativeJob);

      commit(input, 3, GenericRow.of(4L, 40L));
      var resumed =
          fixture.submit(
              query,
              this::openCatalog,
              next,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(graph, fixture.vertices(resumed));
      await(resumed, output, List.of("1:-2147483648", "2:null", "3:2147483648", "4:40"));
      assertTrue(sourceMetric(metrics, resumed, "nativePaimonSourceRows") > 0);
      assertEquals(0, sourceMetric(metrics, resumed, "paimonSourceFallbackRows"));
      fixture.checkpoint(resumed);
      fixture.cancelAndWait(resumed);
    } finally {
      metrics.close();
    }
  }

  @ParameterizedTest
  @CsvSource({"parquet", "orc"})
  void restoresMergedChainWithWidenedSnapshotPayload(String format) throws Exception {
    var batch = createChainTable("none", format, "BIGINT");
    batch.executeSql("ALTER TABLE `input_rows$branch_snapshot` MODIFY v INT");
    batch
        .executeSql(
            "INSERT INTO `input_rows$branch_snapshot` VALUES"
                + " (1,1,10,'20261001'),(2,1,20,'20261001'),(3,1,-2147483648,'20261001')")
        .await();
    batch
        .executeSql(
            "INSERT INTO `input_rows$branch_delta` VALUES"
                + " (2,3,2147483648,'20261002'),(4,2,40,'20261002')")
        .await();

    var table =
        table("input_rows").copy(java.util.Map.of("chain-table.streaming.merge-snapshot", "true"));
    for (boolean filtered : List.of(false, true)) {
      var read = table.newReadBuilder().withProjection(new int[] {0, 2});
      if (filtered) read.withFilter(new PredicateBuilder(table.rowType()).greaterOrEqual(0, 2L));
      var splits = read.newStreamScan().plan().splits();
      assertEquals(1, splits.size());
      var split = splits.get(0);
      var stockRows = new ArrayList<String>();
      try (var reader = read.newRead().createReader(split)) {
        reader.forEachRemaining(row -> stockRows.add(row.getLong(0) + ":" + row.getLong(1)));
      }
      if (!filtered)
        assertEquals(List.of("1:10", "2:2147483648", "3:-2147483648", "4:40"), stockRows);
      assertNativeSplitSuffix(table, read, split, 1, stockRows);
    }
  }

  private TableEnvironment createChainTable(String changelog, String format, String sequenceType)
      throws Exception {
    org.junit.jupiter.api.Assumptions.assumeTrue(
        java.util.Arrays.stream(org.apache.paimon.CoreOptions.class.getFields())
            .anyMatch(field -> field.getName().equals("CHAIN_TABLE_ENABLED")));
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    batch.executeSql(
        "CREATE TABLE input_rows(k BIGINT NOT NULL,seq "
            + sequenceType
            + ",v BIGINT,ds STRING NOT NULL,PRIMARY KEY(ds,k) NOT ENFORCED) PARTITIONED BY(ds) WITH"
            + " ('chain-table.enabled'='true','sequence.field'='seq','bucket-key'='k','bucket'='1',"
            + "'partition.timestamp-pattern'='$ds','partition.timestamp-formatter'='yyyyMMdd',"
            + "'scan.fallback-branch.read-fail-fast'='true','file.format'='"
            + format
            + "','continuous.discovery-interval'='100 ms','changelog-producer'='"
            + changelog
            + "')");
    batch.executeSql("CALL sys.create_branch('default.input_rows','snapshot')").await();
    batch.executeSql("CALL sys.create_branch('default.input_rows','delta')").await();
    for (String name :
        List.of("input_rows", "input_rows$branch_snapshot", "input_rows$branch_delta")) {
      batch.executeSql(
          "ALTER TABLE `"
              + name
              + "` SET ('scan.fallback-snapshot-branch'='snapshot',"
              + "'scan.fallback-delta-branch'='delta')");
    }
    return batch;
  }

  @ParameterizedTest
  @CsvSource({"parquet,false", "orc,false", "parquet,true", "orc,true"})
  void restoresDeduplicateSnapshotOrderedByCommit(String format, boolean compact) throws Exception {
    org.junit.jupiter.api.Assumptions.assumeTrue(paimonOptionExists("SEQUENCE_SNAPSHOT_ORDERING"));
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    batch.executeSql(
        "CREATE TABLE input_rows(k BIGINT NOT NULL,v BIGINT,PRIMARY KEY(k) NOT ENFORCED)"
            + " WITH ('bucket'='1','write-only'='true','sequence.snapshot-ordering'='true',"
            + "'file.format'='"
            + format
            + "')");
    var table = table("input_rows");
    var later = table.newStreamWriteBuilder().withCommitUser("later");
    try (var io = org.apache.paimon.disk.IOManager.create(System.getProperty("java.io.tmpdir"));
        var writer = later.newWrite();
        var commit = later.newCommit()) {
      writer.withIOManager(io);
      writer.write(GenericRow.of(2L, 200L));
      writer.write(GenericRow.ofKind(RowKind.DELETE, 3L, 30L));
      writer.write(GenericRow.of(5L, 50L));
      // Prepare this writer first, so its embedded sequence starts before the first commit.
      var pending = writer.prepareCommit(true, 1);
      commit(
          table,
          1,
          GenericRow.of(0L, 0L),
          GenericRow.of(1L, 10L),
          GenericRow.of(2L, 21L),
          GenericRow.of(2L, 22L),
          GenericRow.of(2L, 23L),
          GenericRow.of(3L, 30L),
          GenericRow.of(4L, 40L));
      if (compact) {
        commit(table, 2, GenericRow.of(6L, 60L), GenericRow.of(7L, 70L));
        // Run dedicated compaction with a local schema. The released Flink 1.18 procedure
        // validates its write-only override as though it were an inline writer option.
        var options = new java.util.HashMap<>(table.options());
        options.put("write-only", "false");
        var compactor =
            table
                .copy(table.schema().copy(options))
                .newStreamWriteBuilder()
                .withCommitUser("compactor");
        try (var compaction = compactor.newWrite();
            var compactCommit = compactor.newCommit()) {
          compaction.withIOManager(io);
          compaction.compact(org.apache.paimon.data.BinaryRow.EMPTY_ROW, 0, true);
          compactCommit.commit(1, compaction.prepareCommit(true, 1));
        }
      }
      commit.commit(1, pending);
    }

    for (boolean filtered : List.of(false, true)) {
      var read = table.newReadBuilder();
      if (filtered) read.withFilter(new PredicateBuilder(table.rowType()).greaterOrEqual(0, 2L));
      var splits = read.newScan().plan().splits();
      assertEquals(1, splits.size());
      var split = (DataSplit) splits.get(0);
      assertFalse(split.rawConvertible());
      assertEquals(
          compact,
          split.dataFiles().stream()
              .anyMatch(
                  file ->
                      file.fileSource().orElseThrow()
                          == org.apache.paimon.manifest.FileSource.COMPACT));
      var stockRows = new ArrayList<String>();
      try (var reader = read.newRead().createReader(split)) {
        reader.forEachRemaining(row -> stockRows.add(row.getLong(0) + ":" + row.getLong(1)));
      }
      if (!filtered) {
        assertEquals(
            compact
                ? List.of("0:0", "1:10", "2:200", "4:40", "5:50", "6:60", "7:70")
                : List.of("0:0", "1:10", "2:200", "4:40", "5:50"),
            stockRows);
        assertSnapshotOrderedDeletionCursor(table, read, split, stockRows);
      }
      assertNativeSplitSuffix(table, read, split, 0, stockRows);
      assertNativeSplitSuffix(table, read, split, stockRows.size() / 2, stockRows);
    }
    var withSequence = table.copy(java.util.Map.of("table-read.sequence-number.enabled", "true"));
    for (boolean binlog : List.of(false, true)) {
      assertNativeSystemTableOffset(withSequence, true, binlog, false);
      assertNativeSystemTableOffset(withSequence, true, binlog, true);
    }
  }

  private void assertSnapshotOrderedDeletionCursor(
      FileStoreTable table, ReadBuilder read, DataSplit split, List<String> expected)
      throws Exception {
    var files = split.dataFiles();
    var deletions =
        new ArrayList<org.apache.paimon.table.source.DeletionFile>(
            java.util.Collections.nCopies(files.size(), null));
    var appended =
        files.stream()
            .filter(
                file ->
                    file.fileSource().orElseThrow() == org.apache.paimon.manifest.FileSource.APPEND)
            .max(
                java.util.Comparator.comparingLong(
                    org.apache.paimon.io.DataFileMeta::minSequenceNumber))
            .orElseThrow();
    // The latest file starts with key 2. Removing that position must reveal the older key.
    deletions.set(files.indexOf(appended), deletionFile("snapshot-latest", 0));
    var masked =
        DataSplit.builder()
            .withSnapshot(split.snapshotId())
            .withPartition(split.partition())
            .withBucket(split.bucket())
            .withBucketPath(split.bucketPath())
            .withDataFiles(files)
            .withDataDeletionFiles(deletions)
            .rawConvertible(false)
            .build();
    var rows = new ArrayList<String>();
    try (var reader = read.newRead().createReader(masked)) {
      reader.forEachRemaining(row -> rows.add(row.getLong(0) + ":" + row.getLong(1)));
    }
    var expectedMasked = new ArrayList<>(expected);
    expectedMasked.set(expectedMasked.indexOf("2:200"), "2:23");
    assertEquals(expectedMasked, rows);
    assertNativeSplitSuffix(table, read, masked, 1, rows);
  }

  @ParameterizedTest
  @CsvSource({"parquet,false", "orc,false", "parquet,true", "orc,true"})
  void restoresOverlappingChainTombstonesByStockSequenceOrder(String format, boolean tied)
      throws Exception {
    var batch = createChainTable("none", format, "BIGINT");
    batch
        .executeSql(
            "INSERT INTO `input_rows$branch_snapshot` VALUES"
                + " (1,1,10,'20261001'),(2,9,200,'20261001'),"
                + "(3,1,30,'20261001'),(4,1,40,'20261001')")
        .await();
    batch
        .executeSql(
            "INSERT INTO `input_rows$branch_delta` VALUES"
                + " (1,"
                + (tied ? 1 : 6)
                + ",60,'20261002'),(2,2,20,'20261002'),"
                + "(4,6,46,'20261002'),(5,2,50,'20261002')")
        .await();
    var table =
        table("input_rows").copy(java.util.Map.of("chain-table.streaming.merge-snapshot", "true"));
    for (boolean filtered : List.of(false, true)) {
      var read = table.newReadBuilder().withProjection(new int[] {0, 2});
      if (filtered) read.withFilter(new PredicateBuilder(table.rowType()).greaterOrEqual(0, 2L));
      var plan = read.newStreamScan().plan();
      assertEquals(1, plan.splits().size());
      var split = chainWithDeletion(plan.splits().get(0), "delta", 0, 1);
      var stockRows = new ArrayList<String>();
      try (var reader = read.newRead().createReader(split)) {
        reader.forEachRemaining(row -> stockRows.add(row.getLong(0) + ":" + row.getLong(1)));
      }
      var expected = List.of("2:200", "3:30", "4:46", "5:50");
      if (tied && !filtered) {
        assertEquals(List.of("1:10", "2:200", "3:30", "4:46", "5:50"), stockRows);
      } else if (tied) {
        assertEquals(
            expected,
            stockRows.stream()
                .filter(row -> !row.startsWith("1:"))
                .collect(java.util.stream.Collectors.toList()));
      } else {
        assertEquals(expected, stockRows);
      }
      assertNativeSplitSuffix(table, read, split, 0, stockRows);
      assertNativeSplitSuffix(table, read, split, 2, stockRows);

      var unmasked = plan.splits().get(0);
      var stockUnmasked = new ArrayList<String>();
      try (var reader = read.newRead().createReader(unmasked)) {
        reader.forEachRemaining(row -> stockUnmasked.add(row.getLong(0) + ":" + row.getLong(1)));
      }
      assertNativeSplitSuffix(table, read, unmasked, 1, stockUnmasked);
    }
  }

  @ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings = {"parquet", "orc"})
  void restoresChainWinnersWithFloatingSequences(String format) throws Exception {
    var batch = createChainTable("none", format, "DOUBLE");
    batch
        .executeSql(
            "INSERT INTO `input_rows$branch_snapshot` VALUES"
                + " (1,1.0,10,'20261001'),(2,CAST('NaN' AS DOUBLE),200,'20261001'),"
                + "(3,3.0,30,'20261001')")
        .await();
    batch
        .executeSql(
            "INSERT INTO `input_rows$branch_delta` VALUES"
                + " (1,2.0,20,'20261002'),(2,2.0,2000,'20261002'),(3,3.0,300,'20261002')")
        .await();
    var table =
        table("input_rows").copy(java.util.Map.of("chain-table.streaming.merge-snapshot", "true"));
    var read = table.newReadBuilder().withProjection(new int[] {0, 2});
    var plan = read.newStreamScan().plan();
    assertEquals(1, plan.splits().size());
    var split = plan.splits().get(0);
    var stockRows = new ArrayList<String>();
    try (var reader = read.newRead().createReader(split)) {
      reader.forEachRemaining(row -> stockRows.add(row.getLong(0) + ":" + row.getLong(1)));
    }
    assertEquals(3, stockRows.size());
    assertEquals(List.of("1:20", "2:200"), stockRows.subList(0, 2));
    assertNativeSplitSuffix(table, read, split, 0, stockRows);
    assertNativeSplitSuffix(table, read, split, 2, stockRows);
  }

  private void assertNativeDisjointChainDeletion(FileStoreTable table, Split split)
      throws Exception {
    var chain = chainWithDeletion(split, "snapshot", 0);
    var read = table.newReadBuilder().withProjection(new int[] {0, 3});
    var stockRows = new ArrayList<String>();
    try (var reader = read.newRead().createReader(chain)) {
      reader.forEachRemaining(row -> stockRows.add(row.getLong(0) + ":" + row.getString(1)));
    }
    assertEquals(List.of("2:20261002", "3:20261002"), stockRows);
    assertNativeSplitSuffix(table, read, chain, 0, stockRows);
    assertNativeSplitSuffix(table, read, chain, 1, stockRows);
  }

  private Split chainWithDeletion(Split split, String branch, long... positions) throws Exception {
    var type = split.getClass();
    @SuppressWarnings("unchecked")
    var files =
        new ArrayList<>(
            (List<org.apache.paimon.io.DataFileMeta>) type.getMethod("dataFiles").invoke(split));
    @SuppressWarnings("unchecked")
    var branches =
        (java.util.Map<String, String>) type.getMethod("fileBranchMapping").invoke(split);
    assertEquals(2, files.size());
    int target = branches.get(files.get(0).fileName()).equals(branch) ? 0 : 1;
    // The fixture file contains two distinct keys. Promote it to the layout of a sorted run.
    if (files.get(target).level() == 0) files.set(target, files.get(target).upgrade(1));
    var deletions =
        new ArrayList<org.apache.paimon.table.source.DeletionFile>(
            java.util.Collections.nCopies(files.size(), null));
    deletions.set(target, deletionFile(branch, positions));
    return (Split)
        type.getConstructor(
                org.apache.paimon.data.BinaryRow.class,
                List.class,
                java.util.Map.class,
                java.util.Map.class,
                List.class)
            .newInstance(
                type.getMethod("logicalPartition").invoke(split),
                files,
                branches,
                type.getMethod("fileBucketPathMapping").invoke(split),
                deletions);
  }

  private org.apache.paimon.table.source.DeletionFile deletionFile(String name, long... positions)
      throws Exception {
    var vector = new org.apache.paimon.deletionvectors.BitmapDeletionVector();
    for (long position : positions) vector.delete(position);
    var path = directory.resolve(name + "-deletion-vector");
    int length;
    try (var output = new java.io.DataOutputStream(java.nio.file.Files.newOutputStream(path))) {
      length =
          (int)
              vector
                  .getClass()
                  .getMethod("serializeTo", java.io.DataOutputStream.class)
                  .invoke(vector, output);
    }
    return new org.apache.paimon.table.source.DeletionFile(
        path.toUri().toString(), 0, length, (long) positions.length);
  }

  @Test
  @Timeout(150)
  void insertOnlyPrivilegeSurvivesCheckpointHandoffWithNativeEncoding() throws Exception {
    var admin = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(admin);
    admin.executeSql("CREATE TABLE input_rows(k BIGINT,v BIGINT) WITH ('bucket'='-1')");
    admin.executeSql(
        "CREATE TABLE output_rows(k BIGINT NOT NULL,v BIGINT,PRIMARY KEY(k) NOT ENFORCED)"
            + " WITH ('bucket'='1','file.format'='parquet','write-only'='true')");
    admin.executeSql("INSERT INTO input_rows VALUES (1,10)").await();
    admin.executeSql("CALL sys.init_file_based_privilege('root-password')");
    openProtectedCatalog(admin, "root", "root-password");
    admin.executeSql("CALL sys.create_privileged_user('writer', 'writer-password')");
    admin.executeSql(
        "CALL sys.grant_privilege_to_user('writer', 'SELECT', 'default', 'input_rows')");
    admin.executeSql(
        "CALL sys.grant_privilege_to_user('writer', 'INSERT', 'default', 'output_rows')");
    java.util.function.Consumer<TableEnvironment> writer =
        tables -> openProtectedCatalog(tables, "writer", "writer-password");
    var output = table("output_rows");
    String query = "INSERT INTO output_rows SELECT k,v+1 FROM input_rows";
    try (var fixture = new CheckpointHandoffFixture(directory.resolve("checkpoints"), true)) {
      var stock = fixture.submit(query, writer::accept, null, false);
      await(stock, output, List.of("1:11"));
      var graph = fixture.vertices(stock);
      var checkpoint = fixture.checkpoint(stock);
      fixture.cancelAndWait(stock);

      admin.executeSql("INSERT INTO input_rows VALUES (2,20)").await();
      var handoff =
          fixture.submit(
              query,
              writer::accept,
              checkpoint,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(graph, fixture.vertices(handoff));
      await(handoff, output, List.of("1:11", "2:21"));
      var resumedCheckpoint = fixture.checkpoint(handoff);
      fixture.cancelAndWait(handoff);

      admin.executeSql("INSERT INTO input_rows VALUES (3,30)").await();
      var resumed =
          fixture.submit(
              query,
              writer::accept,
              resumedCheckpoint,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(graph, fixture.vertices(resumed));
      await(resumed, output, List.of("1:11", "2:21", "3:31"));
      fixture.cancelAndWait(resumed);
    }

    var restricted =
        TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    writer.accept(restricted);
    org.junit.jupiter.api.Assertions.assertThrows(
        Exception.class,
        () -> {
          try (var rows = restricted.executeSql("SELECT * FROM output_rows").collect()) {
            rows.hasNext();
          }
        });
    assertEquals(2L, nativeParquetFiles(output));
  }

  @ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(
      strings = {
        "append-index",
        "key-index",
        "thin",
        "buffered",
        "level-orc",
        "changelog-orc",
        "pk-indexes",
        "pk-indexes-keyed-source"
      })
  @Timeout(150)
  void releasedWriterLayoutsSurviveCheckpointHandoff(String mode) throws Exception {
    boolean thin = mode.equals("thin");
    boolean leveled = mode.equals("level-orc");
    boolean changelogOrc = mode.equals("changelog-orc");
    boolean primaryIndexes = mode.startsWith("pk-indexes");
    boolean keyedInput = mode.endsWith("-keyed-source");
    org.junit.jupiter.api.Assumptions.assumeTrue(
        (!changelogOrc || paimonOptionExists("CHANGELOG_FILE_FORMAT"))
            && (!primaryIndexes || paimonOptionExists("PK_BTREE_INDEX_COLUMNS")));
    boolean indexed = mode.endsWith("-index");
    boolean keyed = !mode.equals("append-index") && !mode.equals("buffered");
    String settings;
    switch (mode) {
      case "thin":
        settings = "'data-file.thin-mode'='true'";
        break;
      case "level-orc":
        settings = "'file.format.per.level'='0:orc'";
        break;
      case "changelog-orc":
        settings = "'changelog-producer'='input','changelog-file.format'='orc'";
        break;
      case "pk-indexes":
      case "pk-indexes-keyed-source":
        settings =
            "'deletion-vectors.enabled'='true','pk-btree.index.columns'='v',"
                + "'pk-bitmap.index.columns'='k','pk-full-text.index.columns'='note',"
                + "'pk-vector.index.columns'='embedding',"
                + "'fields.embedding.pk-vector.index.type'='ivf-flat',"
                + "'fields.embedding.pk-vector.distance.metric'='l2',"
                + "'fields.embedding.pk-vector.index.options'='{\"nlist\":\"1\"}'";
        break;
      case "buffered":
        settings = "'write-buffer-for-append'='true'";
        break;
      default:
        settings = "'file-index.bloom-filter.columns'='v'";
    }
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    String indexColumns = primaryIndexes ? ",note STRING,embedding ARRAY<FLOAT>" : "";
    String vectorOptions =
        primaryIndexes ? ",'vector-field'='embedding','field.embedding.vector-dim'='2'" : "";
    batch.executeSql(
        thin
            ? "CREATE TABLE input_rows(k BIGINT NOT NULL,v BIGINT,PRIMARY KEY(k) NOT ENFORCED)"
                + " WITH ('bucket'='1','data-file.thin-mode'='true','changelog-producer'='input')"
            : "CREATE TABLE input_rows(k BIGINT" + (keyedInput ? " NOT NULL" : "") + ",v BIGINT"
                + indexColumns
                + (keyedInput ? ",PRIMARY KEY(k) NOT ENFORCED" : "")
                + ") WITH ("
                + (keyedInput
                    ? "'bucket'='1','write-only'='true','changelog-producer'='input'"
                    : "'bucket'='-1'")
                + vectorOptions
                + ")");
    batch.executeSql(
        "CREATE TABLE output_rows(k BIGINT NOT NULL,v BIGINT"
            + indexColumns
            + (keyed ? ",PRIMARY KEY(k) NOT ENFORCED" : "")
            + ") WITH ('bucket'='"
            + (keyed ? "1" : "-1")
            + "','file.format'='parquet',"
            + "'write-only'='"
            + !primaryIndexes
            + "',"
            + settings
            + vectorOptions
            + ")");
    writeLayoutRow(batch, 1, primaryIndexes);

    var output = table("output_rows");
    String query =
        "INSERT INTO output_rows SELECT k,v+1"
            + (primaryIndexes ? ",note,embedding" : "")
            + " FROM input_rows";
    var metrics = InMemoryReporter.createWithRetainedMetrics();
    try (var fixture =
            new CheckpointHandoffFixture(directory.resolve("checkpoints"), true, 250, 4, metrics)) {
      var stock = fixture.submit(query, this::openCatalog, null, false);
      await(stock, output, List.of("1:11"));
      var graph = fixture.vertices(stock);
      var checkpoint = fixture.checkpoint(stock);
      fixture.cancelAndWait(stock);

      writeLayoutRow(batch, 2, primaryIndexes);
      if (primaryIndexes) {
        assertEquals(
            List.of("1:10:item 1:1.0", "2:20:item 2:2.0"), indexedRows(table("input_rows")));
      }
      var handoff =
          fixture.submit(
              query,
              this::openCatalog,
              checkpoint,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(graph, fixture.vertices(handoff));
      await(handoff, output, List.of("1:11", "2:21"));
      if (primaryIndexes) {
        assertTrue(sourceMetric(metrics, handoff, "nativePaimonSourceRows") > 0);
        assertEquals(0, sourceMetric(metrics, handoff, "paimonSourceFallbackRows"));
        assertEquals(List.of("1:11:item 1:1.0", "2:21:item 2:2.0"), indexedRows(output));
      }
      var resumedCheckpoint = fixture.checkpoint(handoff);
      fixture.cancelAndWait(handoff);

      writeLayoutRow(batch, 3, primaryIndexes);
      var resumed =
          fixture.submit(
              query,
              this::openCatalog,
              resumedCheckpoint,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(graph, fixture.vertices(resumed));
      await(resumed, output, List.of("1:11", "2:21", "3:31"));
      if (primaryIndexes) {
        assertTrue(sourceMetric(metrics, resumed, "nativePaimonSourceRows") > 0);
        assertEquals(0, sourceMetric(metrics, resumed, "paimonSourceFallbackRows"));
      }
      fixture.cancelAndWait(resumed);
    } finally {
      metrics.close();
    }
    long nativeFiles = leveled ? nativeOrcFiles(output) : nativeParquetFiles(output);
    if (primaryIndexes) assertTrue(nativeFiles > 0);
    else assertEquals(2L, nativeFiles);
    if (changelogOrc) assertEquals(2L, nativeOrcFiles(output));
    if (primaryIndexes) {
      batch.executeSql("CALL sys.compact('default.output_rows')").await();
      var indexTypes =
          output.store().newIndexFileHandler().scanEntries().stream()
              .map(entry -> entry.indexFile().indexType())
              .collect(java.util.stream.Collectors.toSet());
      assertTrue(
          indexTypes.containsAll(List.of("btree", "bitmap", "full-text", "ivf-flat")),
          indexTypes.toString());
      assertEquals(
          List.of("1:11:item 1:1.0", "2:21:item 2:2.0", "3:31:item 3:3.0"), indexedRows(output));
    }
    if (!indexed) return;
    var files =
        output.newReadBuilder().newScan().plan().splits().stream()
            .map(org.apache.paimon.table.source.DataSplit.class::cast)
            .flatMap(split -> split.dataFiles().stream())
            .collect(java.util.stream.Collectors.toList());
    assertEquals(3, files.size());
    assertTrue(
        files.stream()
            .allMatch(
                file ->
                    (file.embeddedIndex() != null && file.embeddedIndex().length > 0)
                        || file.extraFiles().contains(file.fileName() + ".index")),
        files.toString());
  }

  private static boolean paimonOptionExists(String name) {
    return java.util.Arrays.stream(org.apache.paimon.CoreOptions.class.getFields())
        .anyMatch(field -> field.getName().equals(name));
  }

  @ParameterizedTest
  @CsvSource({"parquet,false", "parquet,true", "orc,false", "orc,true"})
  @ResourceLock(Resources.TIME_ZONE)
  @Timeout(150)
  void wideTimestampsSurviveAlignedCheckpointHandoff(String format, boolean keyed)
      throws Exception {
    var previous = TimeZone.getDefault();
    TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
    try {
      restoreWideTimestamps(format, keyed);
    } finally {
      TimeZone.setDefault(previous);
    }
  }

  private void restoreWideTimestamps(String format, boolean keyed) throws Exception {
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    String primaryKey = keyed ? ",PRIMARY KEY(k) NOT ENFORCED" : "";
    String bucket = keyed ? "1" : "-1";
    String options = "'bucket'='" + bucket + "','file.format'='" + format + "'";
    batch.executeSql(
        "CREATE TABLE input_rows(k BIGINT NOT NULL,ts TIMESTAMP(9)"
            + primaryKey
            + ") WITH ("
            + options
            + (keyed ? ",'changelog-producer'='input'" : "")
            + ")");
    batch.executeSql(
        "CREATE TABLE output_rows(k BIGINT NOT NULL,ts TIMESTAMP(9)"
            + primaryKey
            + ") WITH ("
            + options
            + ",'write-only'='true')");
    var input = table("input_rows");
    var output = table("output_rows");
    var first = LocalDateTime.parse("2000-01-02T03:04:05.123456789");
    var second = LocalDateTime.parse("2263-01-02T03:04:05.987654321");
    var third = LocalDateTime.parse("9999-12-31T23:59:59.123456001");
    String query = "INSERT INTO output_rows SELECT k,ts FROM input_rows";
    commit(input, 1, GenericRow.of(1L, Timestamp.fromLocalDateTime(first)));
    try (var fixture = new CheckpointHandoffFixture(directory.resolve("checkpoints"), true)) {
      var stock = fixture.submit(query, this::openCatalog, null, false);
      await(
          stock, output, List.of("1:" + first), PaimonAlignedCheckpointHandoffTest::timestampRows);
      var graph = fixture.vertices(stock);
      var checkpoint = fixture.checkpoint(stock);
      fixture.cancelAndWait(stock);

      commit(input, 2, GenericRow.of(2L, Timestamp.fromLocalDateTime(second)));
      var handoff =
          fixture.submit(
              query,
              tables -> {
                openCatalog(tables);
                var explain = tables.explainSql(query);
                assertTrue(
                    explain.contains("timestamps with precision greater than six use the released"),
                    explain);
              },
              checkpoint,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(graph, fixture.vertices(handoff));
      await(
          handoff,
          output,
          List.of("1:" + first, "2:" + second),
          PaimonAlignedCheckpointHandoffTest::timestampRows);
      var next = fixture.checkpoint(handoff);
      fixture.cancelAndWait(handoff);

      commit(input, 3, GenericRow.of(3L, Timestamp.fromLocalDateTime(third)));
      var resumed =
          fixture.submit(
              query,
              this::openCatalog,
              next,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(graph, fixture.vertices(resumed));
      await(
          resumed,
          output,
          List.of("1:" + first, "2:" + second, "3:" + third),
          PaimonAlignedCheckpointHandoffTest::timestampRows);
      fixture.cancelAndWait(resumed);
    }
    assertEquals(
        2L, format.equals("parquet") ? nativeParquetFiles(output) : nativeOrcFiles(output));
  }

  private static List<String> timestampRows(FileStoreTable table) throws Exception {
    var builder = table.newReadBuilder();
    var result = new ArrayList<String>();
    try (var reader = builder.newRead().createReader(builder.newScan().plan())) {
      reader.forEachRemaining(
          row -> result.add(row.getLong(0) + ":" + row.getTimestamp(1, 9).toLocalDateTime()));
    }
    Collections.sort(result);
    return result;
  }

  private static void writeLayoutRow(TableEnvironment tables, int id, boolean indexed)
      throws Exception {
    tables
        .executeSql(
            "INSERT INTO input_rows VALUES ("
                + id
                + ","
                + id * 10
                + (indexed
                    ? ",'item " + id + "',ARRAY[CAST(" + id + " AS FLOAT),CAST(0 AS FLOAT)]"
                    : "")
                + ")")
        .await();
  }

  private static List<String> indexedRows(FileStoreTable table) throws Exception {
    var read = table.newReadBuilder();
    var values = new ArrayList<String>();
    try (var reader = read.newRead().createReader(read.newScan().plan())) {
      reader.forEachRemaining(
          row ->
              values.add(
                  row.getLong(0)
                      + ":"
                      + row.getLong(1)
                      + ":"
                      + row.getString(2)
                      + ":"
                      + row.getArray(3).getFloat(0)));
    }
    Collections.sort(values);
    return values;
  }

  @Test
  @Timeout(150)
  void sequenceGroupsAndReaderDefaultsSurviveAlignedCheckpointHandoff() throws Exception {
    org.junit.jupiter.api.Assumptions.assumeTrue(!paimonOptionExists("BLOB_FIELD"));
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    batch.executeSql(
        "CREATE TABLE input_rows(k BIGINT NOT NULL,v BIGINT,seq BIGINT,PRIMARY KEY(k) NOT ENFORCED)"
            + " WITH ('bucket'='1','file.format'='orc','merge-engine'='partial-update',"
            + "'fields.seq.sequence-group'='v','fields.v.default-value'='100','changelog-producer'='lookup')");
    batch.executeSql(
        "CREATE TABLE output_rows(k BIGINT NOT NULL,v BIGINT,PRIMARY KEY(k) NOT ENFORCED)"
            + " WITH ('bucket'='1','file.format'='parquet','write-only'='true')");
    batch.executeSql("INSERT INTO input_rows VALUES (1,10,10),(2,CAST(NULL AS BIGINT),10)").await();
    var output = table("output_rows");
    String query = "INSERT INTO output_rows SELECT k,v+1 FROM input_rows";
    var metrics = InMemoryReporter.createWithRetainedMetrics();
    try (var fixture =
        new CheckpointHandoffFixture(directory.resolve("checkpoints"), true, 250, 4, metrics)) {
      var stock = fixture.submit(query, this::openCatalog, null, false);
      await(stock, output, List.of("1:11", "2:101"));
      var graph = fixture.vertices(stock);
      var checkpoint = fixture.checkpoint(stock);
      fixture.cancelAndWait(stock);

      batch
          .executeSql("INSERT INTO input_rows VALUES (1,5,5),(2,20,20),(3,CAST(NULL AS BIGINT),30)")
          .await();
      var handoff =
          fixture.submit(
              query,
              this::openCatalog,
              checkpoint,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(graph, fixture.vertices(handoff));
      await(handoff, output, List.of("1:11", "2:21", "3:101"));
      assertTrue(sourceMetric(metrics, handoff, "nativePaimonSourceRows") > 0);
      assertEquals(0, sourceMetric(metrics, handoff, "paimonSourceFallbackRows"));
      var next = fixture.checkpoint(handoff);
      fixture.cancelAndWait(handoff);

      batch.executeSql("INSERT INTO input_rows VALUES (1,50,50),(2,6,6)").await();
      var resumed =
          fixture.submit(
              query,
              this::openCatalog,
              next,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(graph, fixture.vertices(resumed));
      await(resumed, output, List.of("1:51", "2:21", "3:101"));
      assertTrue(sourceMetric(metrics, resumed, "nativePaimonSourceRows") > 0);
      assertEquals(0, sourceMetric(metrics, resumed, "paimonSourceFallbackRows"));
      fixture.cancelAndWait(resumed);
    } finally {
      metrics.close();
    }
  }

  @ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings = {"parquet", "orc"})
  void sequenceGroupSnapshotRestoresWithHiddenSequenceColumns(String format) throws Exception {
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    batch.executeSql(
        "CREATE TABLE input_rows(k BIGINT NOT NULL, l BIGINT, first_seq BIGINT, r BIGINT,"
            + " second_seq BIGINT, PRIMARY KEY(k) NOT ENFORCED)"
            + " WITH ('bucket'='1','write-only'='true','merge-engine'='partial-update',"
            + "'fields.first_seq.sequence-group'='l','fields.second_seq.sequence-group'='r',"
            + "'file.format'='"
            + format
            + "')");
    var input = table("input_rows");
    commit(
        input, 1, GenericRow.of(1L, 10L, 10L, 100L, 10L), GenericRow.of(2L, 20L, 10L, 200L, 10L));
    commit(input, 2, GenericRow.of(1L, 5L, 5L, 200L, 20L), GenericRow.of(2L, 22L, 12L, null, null));
    commit(input, 3, GenericRow.of(1L, null, 30L, 300L, 12L));
    var left = input.newReadBuilder().withProjection(new int[] {0, 1});
    var right = input.newReadBuilder().withProjection(new int[] {0, 3});
    var splits = left.newScan().plan().splits();
    assertEquals(1, splits.size());
    var split = (DataSplit) splits.get(0);
    assertFalse(split.rawConvertible());
    assertEquals(3, split.dataFiles().size());
    for (var read : List.of(left, right)) {
      var expected = List.of("1:null", "2:22");
      if (read == right) expected = List.of("1:200", "2:200");
      var stock = new ArrayList<String>();
      try (var rows = read.newRead().createReader(split)) {
        rows.forEachRemaining(
            row -> stock.add(row.getLong(0) + ":" + (row.isNullAt(1) ? "null" : row.getLong(1))));
      }
      assertEquals(expected, stock);
      assertNativeSplitSuffix(input, read, split, 0, stock);
      assertNativeSplitSuffix(input, read, split, 1, stock);
    }
  }

  @ParameterizedTest
  @CsvSource({
    "parquet,false,true", "parquet,true,true", "orc,false,true", "orc,true,true",
    "parquet,false,false", "parquet,true,false", "orc,false,false", "orc,true,false"
  })
  @Timeout(150)
  void legacyReadDefaultsStayNativeAcrossSchemaEvolution(
      String format, boolean filtered, boolean keyed) throws Exception {
    org.junit.jupiter.api.Assumptions.assumeTrue(!paimonOptionExists("BLOB_FIELD"));
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    batch.executeSql(
        "CREATE TABLE input_rows(k BIGINT NOT NULL,label STRING"
            + (keyed ? ",PRIMARY KEY(k) NOT ENFORCED" : "")
            + ") WITH ('bucket'='1','write-only'='true',"
            + (keyed ? "'changelog-producer'='input'," : "'bucket-key'='k',")
            + "'continuous.discovery-interval'='100 ms','file.format'='"
            + format
            + "')");
    var historical = table("input_rows");
    batch.executeSql("ALTER TABLE input_rows ADD (score BIGINT)");
    batch.executeSql(
        "ALTER TABLE input_rows SET"
            + " ('fields.label.default-value'='missing','fields.score.default-value'='91')");
    var input = table("input_rows");
    batch.executeSql(
        "CREATE TABLE output_rows(k BIGINT NOT NULL,label STRING,score BIGINT,PRIMARY KEY(k) NOT"
            + " ENFORCED) WITH ('bucket'='1','write-only'='true')");
    var output = table("output_rows");
    var query =
        "INSERT INTO output_rows SELECT k,label,score FROM input_rows"
            + (filtered ? " WHERE score >= 90" : "");
    var metrics = InMemoryReporter.createWithRetainedMetrics();
    try (var fixture =
        new CheckpointHandoffFixture(
            directory.resolve("checkpoints"), format.equals("orc"), 250, 4, metrics)) {
      var stock = fixture.submit(query, this::openCatalog, null, false);
      var vertices = fixture.vertices(stock);
      var checkpoint = fixture.checkpoint(stock);
      fixture.cancelAndWait(stock);

      commit(
          historical,
          1,
          GenericRow.of(1L, null),
          GenericRow.of(2L, BinaryString.fromString("old")));
      commit(
          input,
          2,
          GenericRow.of(3L, null, 5L),
          GenericRow.of(4L, BinaryString.fromString("current"), null));
      var expected = new ArrayList<>(List.of("1:missing:91", "2:old:91"));
      if (!filtered) expected.add("3:missing:5");
      expected.add("4:current:91");
      var nativeJob =
          fixture.submit(
              query,
              this::openCatalog,
              checkpoint,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(vertices, fixture.vertices(nativeJob));
      await(nativeJob, output, expected, PaimonAlignedCheckpointHandoffTest::defaultRows);
      assertTrue(sourceMetric(metrics, nativeJob, "nativePaimonSourceRows") > 0);
      assertEquals(0, sourceMetric(metrics, nativeJob, "paimonSourceFallbackRows"));
      var next = fixture.checkpoint(nativeJob);
      fixture.cancelAndWait(nativeJob);

      commit(
          input,
          3,
          GenericRow.of(5L, BinaryString.fromString("later"), null),
          GenericRow.of(6L, null, 100L));
      expected.add("5:later:91");
      expected.add("6:missing:100");
      var resumed =
          fixture.submit(
              query,
              this::openCatalog,
              next,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(vertices, fixture.vertices(resumed));
      await(resumed, output, expected, PaimonAlignedCheckpointHandoffTest::defaultRows);
      assertTrue(sourceMetric(metrics, resumed, "nativePaimonSourceRows") > 0);
      assertEquals(0, sourceMetric(metrics, resumed, "paimonSourceFallbackRows"));
      fixture.checkpoint(resumed);
      fixture.cancelAndWait(resumed);
    } finally {
      metrics.close();
    }
  }

  private static List<String> defaultRows(FileStoreTable table) throws Exception {
    var read = table.newReadBuilder();
    var rows = new ArrayList<String>();
    try (var reader = read.newRead().createReader(read.newScan().plan())) {
      reader.forEachRemaining(
          row ->
              rows.add(
                  row.getLong(0)
                      + ":"
                      + (row.isNullAt(1) ? "null" : row.getString(1))
                      + ":"
                      + (row.isNullAt(2) ? "null" : row.getLong(2))));
    }
    Collections.sort(rows);
    return rows;
  }

  static List<String> lookupDeleteFormats() {
    return paimonOptionExists("BLOB_FIELD") ? List.of("orc", "parquet") : List.of("orc");
  }

  @ParameterizedTest
  @org.junit.jupiter.params.provider.MethodSource("lookupDeleteFormats")
  @Timeout(150)
  void lookupDeletesContinueAcrossAlignedCheckpoints(String format) throws Exception {
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    for (String name : List.of("input_rows", "output_rows")) {
      batch.executeSql(
          "CREATE TABLE "
              + name
              + "(k BIGINT NOT NULL,v BIGINT,PRIMARY KEY(k) NOT ENFORCED)"
              + " WITH ('bucket'='1','file.format'='"
              + format
              + "','merge-engine'='partial-update',"
              + "'partial-update.remove-record-on-delete'='true','changelog-producer'='lookup')");
    }
    batch.executeSql("INSERT INTO input_rows VALUES (1,10),(2,20)").await();
    var output = table("output_rows");
    String query = "INSERT INTO output_rows SELECT k,v+1 FROM input_rows";
    var metrics = InMemoryReporter.createWithRetainedMetrics();
    try (var fixture =
        new CheckpointHandoffFixture(directory.resolve("checkpoints"), true, 250, 4, metrics)) {
      var stock = fixture.submit(query, this::openCatalog, null, false);
      await(stock, output, List.of("1:11", "2:21"));
      var graph = fixture.vertices(stock);
      var checkpoint = fixture.checkpoint(stock);
      fixture.cancelAndWait(stock);

      batch.executeSql("DELETE FROM input_rows WHERE k=1").await();
      batch.executeSql("INSERT INTO input_rows VALUES (3,30)").await();
      var handoff =
          fixture.submit(
              query,
              this::openCatalog,
              checkpoint,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(graph, fixture.vertices(handoff));
      await(handoff, output, List.of("2:21", "3:31"));
      assertTrue(sourceMetric(metrics, handoff, "nativePaimonSourceRows") > 0);
      assertEquals(0, sourceMetric(metrics, handoff, "paimonSourceFallbackRows"));
      var next = fixture.checkpoint(handoff);
      fixture.cancelAndWait(handoff);

      batch.executeSql("DELETE FROM input_rows WHERE k=2").await();
      batch.executeSql("INSERT INTO input_rows VALUES (1,40)").await();
      var resumed =
          fixture.submit(
              query,
              this::openCatalog,
              next,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(graph, fixture.vertices(resumed));
      await(resumed, output, List.of("1:41", "3:31"));
      assertTrue(sourceMetric(metrics, resumed, "nativePaimonSourceRows") > 0);
      assertEquals(0, sourceMetric(metrics, resumed, "paimonSourceFallbackRows"));
      fixture.cancelAndWait(resumed);
    } finally {
      metrics.close();
    }
    assertTrue(
        (format.equals("parquet") ? nativeParquetFiles(output) : nativeOrcFiles(output)) >= 2);
  }

  @Test
  @Timeout(150)
  void movingKeysKeepsTheReleasedGlobalBucketIndexAcrossCheckpoints() throws Exception {
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    batch.executeSql("CREATE TABLE input_rows(k BIGINT,v BIGINT,ds STRING) WITH ('bucket'='-1')");
    batch.executeSql(
        "CREATE TABLE output_rows(k BIGINT NOT NULL,v BIGINT,ds STRING,"
            + "PRIMARY KEY(k) NOT ENFORCED) PARTITIONED BY(ds)"
            + " WITH ('bucket'='-1','file.format'='parquet','write-only'='true')");
    batch.executeSql("INSERT INTO input_rows VALUES (1,10,'east'),(2,20,'west')").await();
    var output = table("output_rows");
    String query = "INSERT INTO output_rows SELECT k,v+1,ds FROM input_rows";
    try (var fixture = new CheckpointHandoffFixture(directory.resolve("checkpoints"), true)) {
      var stock = fixture.submit(query, this::openCatalog, null, false);
      await(stock, output, List.of("1:11", "2:21"));
      var graph = fixture.vertices(stock);
      var checkpoint = fixture.checkpoint(stock);
      fixture.cancelAndWait(stock);

      batch.executeSql("INSERT INTO input_rows VALUES (1,30,'west')").await();
      var handoff =
          fixture.submit(query, this::openCatalog, checkpoint, true, "NativePaimonWriteOperator");
      assertEquals(graph, fixture.vertices(handoff));
      await(handoff, output, List.of("1:31", "2:21"));
      var next = fixture.checkpoint(handoff);
      fixture.cancelAndWait(handoff);

      batch.executeSql("INSERT INTO input_rows VALUES (1,40,'east'),(2,50,'north')").await();
      var resumed =
          fixture.submit(query, this::openCatalog, next, true, "NativePaimonWriteOperator");
      assertEquals(graph, fixture.vertices(resumed));
      await(resumed, output, List.of("1:41", "2:51"));
      fixture.cancelAndWait(resumed);
    }
    assertTrue(nativeParquetFiles(output) >= 2);
  }

  @ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(
      strings = {
        "raw",
        "raw-orc",
        "raw-indexed-parquet",
        "raw-indexed-orc",
        "staged-descriptor",
        "staged-descriptor-orc",
        "inline-parquet",
        "inline-orc",
        "inline-filtered-parquet",
        "inline-filtered-orc",
        "inline-view-parquet",
        "inline-view-orc",
        "inline-view-resolved-parquet",
        "inline-view-resolved-orc"
      })
  @Timeout(150)
  void blobPayloadAndNativeDataFilesSurviveAlignedCheckpointHandoff(String mode) throws Exception {
    org.junit.jupiter.api.Assumptions.assumeTrue(
        java.util.Arrays.stream(org.apache.paimon.CoreOptions.class.getFields())
            .anyMatch(field -> field.getName().equals("BLOB_FIELD")));
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    boolean descriptors = !mode.startsWith("raw");
    boolean inline = mode.startsWith("inline");
    boolean mergedIndex = mode.startsWith("raw-indexed");
    boolean indexed = mode.startsWith("inline-filtered") || mergedIndex;
    boolean view = mode.startsWith("inline-view");
    boolean resolveView = mode.startsWith("inline-view-resolved");
    boolean orc = mode.endsWith("orc");
    if (resolveView) {
      batch.executeSql(
          "CREATE TABLE upstream(k BIGINT,picture BYTES) WITH ('bucket'='-1',"
              + "'row-tracking.enabled'='true','data-evolution.enabled'='true',"
              + "'write-only'='true','blob-field'='picture')");
      var upstreamRows =
          java.util.stream.IntStream.rangeClosed(0, 30)
              .mapToObj(
                  value ->
                      "("
                          + value
                          + (value == 25
                              ? ",CAST(NULL AS BYTES))"
                              : ",X'" + String.format("%02X00FF", value) + "')"))
              .collect(java.util.stream.Collectors.joining(","));
      batch.executeSql("INSERT INTO upstream VALUES " + upstreamRows).await();
    }
    for (String name : List.of("input_rows", "output_rows")) {
      boolean viewTable = view && (!resolveView || name.equals("input_rows"));
      boolean descriptorTable = inline && !view;
      batch.executeSql(
          "CREATE TABLE "
              + name
              + "(k BIGINT,picture BYTES)"
              + " WITH ('bucket'='-1','file.format'='"
              + (orc ? "orc" : "parquet")
              + "','row-tracking.enabled'='true','data-evolution.enabled'='true',"
              + (viewTable
                  ? "'blob-view-field'"
                  : descriptorTable ? "'blob-descriptor-field'" : "'blob-field'")
              + "='picture','write-only'='true','blob-as-descriptor'='"
              + (descriptors && (!resolveView || orc))
              + "'"
              + (indexed ? ",'file-index.bitmap.columns'='k'" : "")
              + (viewTable ? ",'blob-view.resolve.enabled'='" + resolveView + "'" : "")
              + ")");
    }
    String first = blobInput(1, 10, descriptors, view);
    String extra = inline && !indexed ? "" : "(-1," + first + "),";
    if (mergedIndex) {
      // This group spans the queried key range but its bitmap rejects the entire group.
      batch
          .executeSql("INSERT INTO input_rows VALUES (-20," + first + "),(20," + first + ")")
          .await();
    }
    batch
        .executeSql(
            "INSERT INTO input_rows VALUES "
                + extra
                + "(0,CAST(NULL AS BYTES)),(1,"
                + first
                + "),(4,"
                + first
                + ")")
        .await();
    var input = table("input_rows");
    var read = input.newReadBuilder();
    var predicate = new PredicateBuilder(input.rowType());
    if (indexed) read.withFilter(predicate.in(0, List.of(0L, 1L, 2L, 3L, 4L)));
    else if (!inline) read.withFilter(predicate.greaterOrEqual(0, 0L));
    var splits = (mergedIndex ? input.newReadBuilder() : read).newScan().plan().splits();
    assertEquals(1, splits.size());
    var split = splits.get(0);
    var stockRows = new ArrayList<String>();
    var stockRow = PaimonVersion.releasedRowView(input, read.readType());
    try (var reader = read.newRead().createReader(split)) {
      reader.forEachRemaining(
          row ->
              stockRows.add(
                  row.getLong(0)
                      + ":"
                      + splitValue(row.isNullAt(1) ? null : stockRow.replace(row).getBinary(1))));
    }
    assertEquals(inline ? 3 : 4, stockRows.size());
    assertNativeSplitSuffix(input, read, split, 0, stockRows);
    assertNativeSplitSuffix(input, read, split, 1, stockRows);

    var output = table("output_rows").copy(java.util.Map.of("blob-as-descriptor", "false"));
    String query =
        "INSERT INTO output_rows SELECT k,picture FROM input_rows"
            + (indexed ? " WHERE k IN (0,1,2,3,4)" : inline ? "" : " WHERE k >= 0");
    var expected =
        new ArrayList<>(
            List.of(
                "0:null",
                blobOutput(1, 10, view && !resolveView),
                blobOutput(4, 10, view && !resolveView)));
    var metrics = InMemoryReporter.createWithRetainedMetrics();
    try (var fixture =
        new CheckpointHandoffFixture(directory.resolve("checkpoints"), true, 250, 4, metrics)) {
      var stock = fixture.submit(query, this::openCatalog, null, false);
      awaitBlobRows(stock, output, expected);
      var graph = fixture.vertices(stock);
      var checkpoint = fixture.checkpoint(stock);
      fixture.cancelAndWait(stock);

      String second = blobInput(2, 20, descriptors, view);
      batch
          .executeSql(
              "INSERT INTO input_rows VALUES "
                  + (inline && !indexed ? "" : "(-2," + second + "),")
                  + "(2,"
                  + second
                  + ")"
                  + (resolveView ? ",(6," + blobInput(6, 25, descriptors, view) + ")" : ""))
          .await();
      expected.add(2, blobOutput(2, 20, view && !resolveView));
      if (resolveView) expected.add("6:null");
      var handoff =
          fixture.submit(
              query,
              this::openCatalog,
              checkpoint,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(graph, fixture.vertices(handoff));
      awaitBlobRows(handoff, output, expected);
      assertTrue(sourceMetric(metrics, handoff, "nativePaimonSourceRows") > 0);
      assertEquals(0, sourceMetric(metrics, handoff, "paimonSourceFallbackRows"));
      var nativeCheckpoint = fixture.checkpoint(handoff);
      fixture.cancelAndWait(handoff);

      batch
          .executeSql(
              "INSERT INTO input_rows VALUES (3," + blobInput(3, 30, descriptors, view) + ")")
          .await();
      expected.add(3, blobOutput(3, 30, view && !resolveView));
      var resumed =
          fixture.submit(
              query,
              this::openCatalog,
              nativeCheckpoint,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(graph, fixture.vertices(resumed));
      awaitBlobRows(resumed, output, expected);
      assertTrue(sourceMetric(metrics, resumed, "nativePaimonSourceRows") > 0);
      assertEquals(0, sourceMetric(metrics, resumed, "paimonSourceFallbackRows"));
      fixture.cancelAndWait(resumed);
    } finally {
      metrics.close();
    }
    assertEquals(2L, orc ? nativeOrcFiles(output) : nativeParquetFiles(output));
    try (var files = java.nio.file.Files.walk(Path.of(output.location().toUri()))) {
      assertEquals(
          inline && !resolveView ? 0L : 3L,
          files.filter(file -> file.toString().endsWith(".blob")).count());
    }
  }

  @ParameterizedTest
  @CsvSource({"array,parquet,false", "array,orc,true", "map,parquet,true", "map,orc,false"})
  void nestedBlobPayloadsResumeAtTheStockSplitCursor(
      String shape, String format, boolean descriptors) throws Exception {
    org.junit.jupiter.api.Assumptions.assumeTrue(paimonOptionExists("BLOB_FIELD"));
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    boolean array = shape.equals("array");
    String type = array ? "ARRAY<BYTES>" : "MAP<STRING,BYTES>";
    batch.executeSql(
        "CREATE TABLE input_rows(k BIGINT,picture "
            + type
            + ") WITH ('bucket'='-1','file.format'='"
            + format
            + "','row-tracking.enabled'='true','data-evolution.enabled'='true',"
            + "'blob-field'='picture','write-only'='true','blob-as-descriptor'='"
            + descriptors
            + "')");
    var table = table("input_rows");
    // Flink 1.18 cannot generate the array literal of binary values. Write the same rows
    // using the released Paimon writer.
    var blob =
        Class.forName("org.apache.paimon.data.Blob")
            .getMethod("fromData", byte[].class)
            .invoke(null, blobPayload(10));
    Object collection;
    if (array) {
      collection = new org.apache.paimon.data.GenericArray(new Object[] {blob, null});
    } else {
      var entries = new java.util.LinkedHashMap<BinaryString, Object>();
      entries.put(BinaryString.fromString("a"), blob);
      entries.put(BinaryString.fromString("b"), null);
      collection = new org.apache.paimon.data.GenericMap(entries);
    }
    commit(
        table,
        1,
        GenericRow.of(0L, null),
        GenericRow.of(1L, collection),
        GenericRow.of(2L, collection));

    var read =
        table
            .newReadBuilder()
            .withFilter(new PredicateBuilder(table.rowType()).greaterOrEqual(0, 1L));
    var splits = read.newScan().plan().splits();
    assertEquals(1, splits.size());
    var split = splits.get(0);
    var stockRows = new ArrayList<String>();
    var view = PaimonVersion.releasedRowView(table, read.readType());
    try (var reader = read.newRead().createReader(split)) {
      reader.forEachRemaining(
          row ->
              stockRows.add(
                  row.getLong(0)
                      + ":"
                      + splitValue(
                          row.isNullAt(1) ? null : nestedBlobValue(view.replace(row), array))));
    }
    assertEquals(3, stockRows.size());
    assertNativeSplitSuffix(table, read, split, 0, stockRows);
    assertNativeSplitSuffix(table, read, split, 1, stockRows);
  }

  private static List<?> nestedBlobValue(org.apache.flink.table.data.RowData row, boolean array) {
    if (array) {
      var values = row.getArray(1);
      var result = new ArrayList<byte[]>();
      for (int i = 0; i < values.size(); i++)
        result.add(values.isNullAt(i) ? null : values.getBinary(i));
      return result;
    }
    var map = row.getMap(1);
    var keys = map.keyArray();
    var values = map.valueArray();
    var entries = new ArrayList<java.util.Map<String, Object>>();
    for (int i = 0; i < map.size(); i++) {
      var entry = new java.util.LinkedHashMap<String, Object>();
      entry.put("key", keys.getString(i).toString());
      // Arrow's Java map object view omits null children of the entry struct.
      if (!values.isNullAt(i)) entry.put("value", values.getBinary(i));
      entries.add(entry);
    }
    return entries;
  }

  private String blobInput(int id, int value, boolean descriptors, boolean view) throws Exception {
    if (view) {
      return "X'"
          + org.apache.flink.util.StringUtils.byteToHexString(blobViewReference(value))
          + "'";
    }
    if (!descriptors) return "X'" + String.format("%02X00FF", value) + "'";
    var payload = java.nio.file.Files.write(directory.resolve("picture-" + id), blobPayload(value));
    return "sys.path_to_descriptor('" + payload.toUri() + "')";
  }

  private static byte[] blobPayload(int value) {
    return new byte[] {(byte) value, 0, (byte) 255};
  }

  private static String blobOutput(int id, int value, boolean view)
      throws ReflectiveOperationException {
    return id + ":" + splitValue(view ? blobViewReference(value) : blobPayload(value));
  }

  private static byte[] blobViewReference(int rowId) throws ReflectiveOperationException {
    var type = Class.forName("org.apache.paimon.data.BlobViewStruct");
    var identifier = org.apache.paimon.catalog.Identifier.create("default", "upstream");
    var view = type.getConstructor(identifier.getClass(), int.class, long.class)
        .newInstance(identifier, 1, (long) rowId);
    return (byte[]) type.getMethod("serialize").invoke(view);
  }

  private static void awaitBlobRows(JobClient job, FileStoreTable output, List<String> expected)
      throws Exception {
    var read = output.newReadBuilder();
    var view = PaimonVersion.releasedRowView(output, read.readType());
    var actual = new ArrayList<String>();
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    do {
      if (job.getJobStatus().get(5, TimeUnit.SECONDS).isGloballyTerminalState())
        job.getJobExecutionResult().get(5, TimeUnit.SECONDS);
      actual.clear();
      try (var rows = read.newRead().createReader(read.newScan().plan())) {
        rows.forEachRemaining(
            row ->
                actual.add(
                    row.getLong(0)
                        + ":"
                        + splitValue(row.isNullAt(1) ? null : view.replace(row).getBinary(1))));
      }
      actual.sort(String::compareTo);
      if (expected.equals(actual)) return;
      Thread.sleep(100);
    } while (System.nanoTime() < deadline);
    assertEquals(expected, actual);
  }

  @ParameterizedTest
  @CsvSource({"false,false", "true,false", "false,true"})
  @Timeout(150)
  void boundedSourceKeepsItsConsumedPartitionFilterAcrossHandoff(
      boolean repeatTail, boolean monitorLimit)
      throws Exception {
    org.junit.jupiter.api.Assumptions.assumeTrue(
        java.util.Arrays.stream(org.apache.paimon.flink.FlinkConnectorOptions.class.getFields())
            .anyMatch(field -> field.getName().equals("SCAN_BOUNDED")));
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    batch.executeSql(
        "CREATE TABLE history(k BIGINT,v BIGINT,ds STRING) PARTITIONED BY(ds)"
            + " WITH ('bucket'='-1','scan.bounded'='true'"
            + (monitorLimit
                ? ",'scan.dedicated-split-generation'='true','scan.parallelism'='1'"
                : ",'scan.split-enumerator.batch-size'='1','scan.split-enumerator.mode'='"
                    + (repeatTail ? "preemptive" : "fair") + "'")
            + ")");
    batch.executeSql("CREATE TABLE tail(k BIGINT,v BIGINT) WITH ('bucket'='-1')");
    batch.executeSql(
        "CREATE TABLE output_rows(k BIGINT NOT NULL,total BIGINT,PRIMARY KEY(k) NOT ENFORCED)"
            + " WITH ('bucket'='1','write-only'='true')");
    batch
        .executeSql(
            "INSERT INTO history VALUES (1,10,'west'),(1,1000,'east')"
                + (monitorLimit ? ",(1,10,'west')" : ""))
        .await();
    batch.executeSql("INSERT INTO tail VALUES (1,20)").await();
    String query =
        "INSERT INTO output_rows SELECT k,SUM(v) FROM ("
            + (monitorLimit
                ? "SELECT k,v FROM (SELECT k,v FROM history WHERE ds='west' LIMIT 1)"
                : "SELECT k,v FROM history WHERE ds='west'")
            + " UNION ALL SELECT k,v FROM tail"
            + (repeatTail ? " UNION ALL SELECT k,v FROM tail" : "")
            + ") GROUP BY k";
    int tailCopies = repeatTail ? 2 : 1;

    var output = table("output_rows");
    try (var fixture = new CheckpointHandoffFixture(directory.resolve("checkpoints"), true)) {
      var stock = fixture.submit(query, this::openCatalog, null, false);
      await(stock, output, List.of("1:" + (10 + tailCopies * 20)));
      var graph = fixture.vertices(stock);
      var checkpoint = fixture.latestCompletedCheckpoint(stock);
      fixture.cancelAndWait(stock);

      batch.executeSql("INSERT INTO tail VALUES (1,30)").await();
      var handoff =
          fixture.submit(
              query,
              tables -> {
                openCatalog(tables);
                var plan = tables.explainSql(query);
                var accelerated =
                    plan.lines()
                        .filter(line -> line.startsWith("Accelerated operators:"))
                        .findFirst()
                        .orElseThrow(() -> new AssertionError(plan));
                if (monitorLimit) {
                  assertTrue(plan.contains("limit=[1]"), plan);
                  assertTrue(accelerated.contains("(NativePaimonSplitReadOperator)"), plan);
                }
                assertEquals(
                    2,
                    java.util.regex.Pattern.compile("NativePaimon(?:Source|SplitReadOperator)")
                        .matcher(accelerated)
                        .results()
                        .count(),
                    plan);
              },
              checkpoint,
              true,
              "NativePaimonWriteOperator");
      assertEquals(graph, fixture.vertices(handoff));
      await(handoff, output, List.of("1:" + (10 + tailCopies * 50)));
      var next = fixture.latestCompletedCheckpoint(handoff);
      fixture.cancelAndWait(handoff);

      batch.executeSql("INSERT INTO tail VALUES (1,40)").await();
      var resumed =
          fixture.submit(query, this::openCatalog, next, true, "NativePaimonWriteOperator");
      assertEquals(graph, fixture.vertices(resumed));
      await(resumed, output, List.of("1:" + (10 + tailCopies * 90)));
      fixture.cancelAndWait(resumed);
    }
  }

  @Test
  @Timeout(150)
  void fileCreationTimeStartupScanSurvivesCheckpointHandoff() throws Exception {
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    batch.executeSql(
        "CREATE TABLE input_rows(k BIGINT,v BIGINT) WITH ('bucket'='-1','write-only'='true')");
    batch.executeSql(
        "CREATE TABLE output_rows(k BIGINT NOT NULL,total BIGINT,PRIMARY KEY(k) NOT ENFORCED)"
            + " WITH ('bucket'='1','write-only'='true')");
    var input = table("input_rows");
    var output = table("output_rows");
    commit(input, 1, GenericRow.of(1L, 1_000L));
    long cutoff =
        input.newReadBuilder().newScan().plan().splits().stream()
                .map(DataSplit.class::cast)
                .flatMap(split -> split.dataFiles().stream())
                .mapToLong(file -> file.creationTimeEpochMillis())
                .max()
                .orElseThrow()
            + 1;
    while (System.currentTimeMillis() < cutoff) Thread.sleep(1);
    commit(input, 2, GenericRow.of(1L, 10L));
    batch.executeSql(
        "ALTER TABLE input_rows SET ('scan.file-creation-time-millis'='" + cutoff + "')");

    String query = "INSERT INTO output_rows SELECT k,SUM(v) FROM input_rows GROUP BY k";
    try (var fixture = new CheckpointHandoffFixture(directory.resolve("checkpoints"), true)) {
      var stock = fixture.submit(query, this::openCatalog, null, false);
      await(stock, output, List.of("1:10"));
      var graph = fixture.vertices(stock);
      var checkpoint = fixture.checkpoint(stock);
      fixture.cancelAndWait(stock);

      commit(input, 3, GenericRow.of(1L, 20L));
      var handoff =
          fixture.submit(
              query,
              this::openCatalog,
              checkpoint,
              true,
              "NativePaimonSource",
              "NativeColumnarGroupAggregateOperator",
              "NativePaimonWriteOperator");
      assertEquals(graph, fixture.vertices(handoff));
      await(handoff, output, List.of("1:30"));
      var next = fixture.checkpoint(handoff);
      fixture.cancelAndWait(handoff);

      commit(input, 4, GenericRow.of(1L, 30L));
      var resumed =
          fixture.submit(
              query,
              this::openCatalog,
              next,
              true,
              "NativePaimonSource",
              "NativeColumnarGroupAggregateOperator",
              "NativePaimonWriteOperator");
      assertEquals(graph, fixture.vertices(resumed));
      await(resumed, output, List.of("1:60"));
      fixture.cancelAndWait(resumed);
    }
  }

  @Test
  @Timeout(150)
  void pushedSourceLimitSurvivesCheckpointHandoff() throws Exception {
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    batch.executeSql(
        "CREATE TABLE input_rows(k BIGINT,v BIGINT)"
            + " WITH ('bucket'='-1','write-only'='true','scan.parallelism'='1')");
    batch.executeSql(
        "CREATE TABLE output_rows(k BIGINT,v BIGINT) WITH ('bucket'='-1','write-only'='true')");
    var input = table("input_rows");
    var output = table("output_rows");
    String query = "INSERT INTO output_rows SELECT k,v FROM input_rows LIMIT 5";
    try (var fixture = new CheckpointHandoffFixture(directory.resolve("checkpoints"), true)) {
      commit(input, 1, GenericRow.of(1L, 10L), GenericRow.of(2L, 20L));
      var stock = fixture.submit(query, this::openCatalog, null, false);
      await(stock, output, List.of("1:10", "2:20"));
      var graph = fixture.vertices(stock);
      var checkpoint = fixture.checkpoint(stock);
      fixture.cancelAndWait(stock);

      commit(input, 2, GenericRow.of(3L, 30L), GenericRow.of(4L, 40L));
      var accelerated =
          new String[] {
            "NativePaimonSource", "NativeColumnarTopNOperator", "NativePaimonWriteOperator"
          };
      var handoff = fixture.submit(query, this::openCatalog, checkpoint, true, accelerated);
      assertEquals(graph, fixture.vertices(handoff));
      await(handoff, output, List.of("1:10", "2:20", "3:30", "4:40"));
      var next = fixture.checkpoint(handoff);
      fixture.cancelAndWait(handoff);

      var tail = new GenericRow[8];
      java.util.Arrays.setAll(tail, i -> GenericRow.of(5L, 50L));
      commit(input, 3, tail);
      var resumed = fixture.submit(query, this::openCatalog, next, true, accelerated);
      assertEquals(graph, fixture.vertices(resumed));
      var expected = List.of("1:10", "2:20", "3:30", "4:40", "5:50");
      await(resumed, output, expected);
      fixture.checkpoint(resumed);
      assertEquals(expected, rows(output));
      fixture.cancelAndWait(resumed);
    }
  }

  @Test
  void pushedLimitCountsTheStockCheckpointOffset() throws Exception {
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    batch.executeSql(
        "CREATE TABLE input_rows(k BIGINT,v BIGINT) WITH ('bucket'='-1','write-only'='true')");
    var input = table("input_rows");
    commit(
        input,
        1,
        GenericRow.of(1L, 10L),
        GenericRow.of(2L, 20L),
        GenericRow.of(3L, 30L),
        GenericRow.of(4L, 40L));
    var read = input.newReadBuilder();
    var split = read.newScan().plan().splits().get(0);
    var serializer = new FileStoreSourceSplitSerializer();
    var checkpoint =
        serializer.deserialize(
            serializer.getVersion(),
            serializer.serialize(new FileStoreSourceSplit("resumed", split, 2)));
    try (var reader = new NativePaimonSplitReader(input, read, read.newRead(), 16, -1).withLimit(3L)) {
      reader.handleSplitsChanges(
          new SplitsAddition<>(List.of(checkpoint, new FileStoreSourceSplit("pending", split))));
      var records = reader.fetch();
      try {
        assertEquals("resumed", records.nextSplit());
        var record = records.nextRecordFromSplit();
        assertEquals(3, record.nextOffset());
        try (var root = record.batch().root()) {
          assertEquals(1, root.getRowCount());
          assertEquals(3L, root.getVector("k").getObject(0));
        }
      } finally {
        records.recycle();
      }
      assertEquals(java.util.Set.of("resumed"), reader.fetch().finishedSplits());
      assertEquals(java.util.Set.of("pending"), reader.fetch().finishedSplits());
      assertTrue(reader.nativeFilesRead() > 0);
    }
  }

  private static long nativeParquetFiles(FileStoreTable table) throws Exception {
    long count = 0;
    try (var files = java.nio.file.Files.walk(Path.of(table.location().toUri()))) {
      var conf = new org.apache.hadoop.conf.Configuration();
      for (var path :
          files
              .filter(file -> file.toString().endsWith(".parquet"))
              .collect(java.util.stream.Collectors.toList())) {
        var input =
            org.apache.parquet.hadoop.util.HadoopInputFile.fromPath(
                new org.apache.hadoop.fs.Path(path.toUri()), conf);
        try (var reader = org.apache.parquet.hadoop.ParquetFileReader.open(input)) {
          if (reader.getFooter().getFileMetaData().getCreatedBy().contains("parquet-rs")) count++;
        }
      }
    }
    return count;
  }

  private static long nativeOrcFiles(FileStoreTable table) throws Exception {
    long count = 0;
    try (var files = java.nio.file.Files.walk(Path.of(table.location().toUri()))) {
      var conf = new org.apache.hadoop.conf.Configuration();
      for (var path :
          files
              .filter(file -> file.toString().endsWith(".orc"))
              .collect(java.util.stream.Collectors.toList())) {
        try (var reader =
            org.apache.paimon.shade.org.apache.orc.OrcFile.createReader(
                new org.apache.hadoop.fs.Path(path.toUri()),
                org.apache.paimon.shade.org.apache.orc.OrcFile.readerOptions(conf))) {
          if (reader.hasMetadataValue(tech.streamfusion.orc.OrcVectorWriter.ARROW_WRITER_METADATA))
            count++;
        }
      }
    }
    return count;
  }

  private void openProtectedCatalog(TableEnvironment tables, String user, String password) {
    tables.executeSql(
        "CREATE CATALOG privileged WITH ('type'='paimon','warehouse'='"
            + directory.resolve("warehouse").toUri()
            + "','user'='"
            + user
            + "','password'='"
            + password
            + "')");
    tables.useCatalog("privileged");
  }

  @Test
  void explainReportsWhyTheReleasedWriterIsKept() throws Exception {
    var environment =
        org.apache.flink.streaming.api.environment.StreamExecutionEnvironment
            .getExecutionEnvironment();
    environment.setStateBackend(
        new org.apache.flink.contrib.streaming.state.EmbeddedRocksDBStateBackend());
    var tables = tech.streamfusion.NativePlannerTestEnvironment.create(environment);
    tables.getConfig().set("streamfusion.flink118.aligned-checkpoint-import", "true");
    tables.getConfig().set("streamfusion.operator.paimonSink.enabled", "false");
    tables.getConfig().set("streamfusion.operator.calc.enabled", "false");
    openCatalog(tables);
    tables.executeSql("CREATE TABLE input_rows(k BIGINT,v BIGINT) WITH ('bucket'='-1')");
    tables.executeSql("CREATE TABLE output_rows(k BIGINT,v BIGINT) WITH ('bucket'='-1')");
    String explain = tables.explainSql("INSERT INTO output_rows SELECT k,v+1 FROM input_rows");
    assertTrue(explain.contains("(NativePaimonSource)"), explain);
    assertTrue(explain.contains("native Paimon sink execution is disabled"), explain);
    assertTrue(explain.contains("native Calc execution is disabled"), explain);
  }

  @Test
  void explainReportsNativeSnapshotOrderedDataAndSystemReaders() throws Exception {
    org.junit.jupiter.api.Assumptions.assumeTrue(paimonOptionExists("SEQUENCE_SNAPSHOT_ORDERING"));
    var environment =
        org.apache.flink.streaming.api.environment.StreamExecutionEnvironment.getExecutionEnvironment();
    environment.setStateBackend(
        new org.apache.flink.contrib.streaming.state.EmbeddedRocksDBStateBackend());
    var tables = tech.streamfusion.NativePlannerTestEnvironment.create(environment);
    tables.getConfig().set("streamfusion.flink118.aligned-checkpoint-import", "true");
    openCatalog(tables);
    tables.executeSql(
        "CREATE TABLE input_rows(k BIGINT NOT NULL,v BIGINT,PRIMARY KEY(k) NOT ENFORCED)"
            + " WITH ('bucket'='1','write-only'='true','sequence.snapshot-ordering'='true')");
    tables.executeSql("CREATE TABLE output_rows(k BIGINT,v BIGINT) WITH ('bucket'='-1')");
    var data = tables.explainSql("INSERT INTO output_rows SELECT k,v FROM input_rows");
    assertTrue(data.contains("(NativePaimonSource)"), data);
    var audit = tables.explainSql("INSERT INTO output_rows SELECT k,v FROM `input_rows$audit_log`");
    assertTrue(audit.contains("(NativePaimonSource)"), audit);
  }

  @Test
  @Timeout(150)
  void splitMonitorSourcePreservesWatermarksAcrossHandoff() throws Exception {
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    batch.executeSql(
        "CREATE TABLE input_rows(k BIGINT,v BIGINT,ts TIMESTAMP(3),"
            + "WATERMARK FOR ts AS TIMESTAMPADD(SECOND,-1,ts))"
            + " WITH ('bucket'='-1','scan.parallelism'='1',"
            + "'consumer-id'='watermarked','consumer.mode'='exactly-once',"
            + "'consumer.expiration-time'='1 h','continuous.discovery-interval'='100 ms')");
    batch.executeSql("CREATE TABLE output_rows(k BIGINT,v BIGINT) WITH ('bucket'='-1')");
    batch
        .executeSql(
            "INSERT INTO input_rows VALUES (1,10,TIMESTAMP '2024-01-01 00:00:01'),"
                + "(2,20,TIMESTAMP '2024-01-01 00:00:02'),"
                + "(10,100,TIMESTAMP '2024-01-01 00:00:11')")
        .await();
    var output = table("output_rows");
    String query =
        "INSERT INTO output_rows SELECT SUM(k),SUM(v) FROM TABLE(TUMBLE(TABLE input_rows,"
            + " DESCRIPTOR(ts), INTERVAL '10' SECOND)) GROUP BY window_start,window_end";
    try (var fixture = new CheckpointHandoffFixture(directory.resolve("checkpoints"), true)) {
      var stock = fixture.submit(query, this::openCatalog, null, false);
      await(stock, output, List.of("3:30"));
      var vertices = fixture.vertices(stock);
      var stockCheckpoint = fixture.checkpoint(stock);
      fixture.cancelAndWait(stock);

      batch
          .executeSql("INSERT INTO input_rows VALUES (20,200,TIMESTAMP '2024-01-01 00:00:21')")
          .await();
      var nativeJob =
          fixture.submit(
              query,
              this::openCatalog,
              stockCheckpoint,
              true,
              "NativePaimonSplitReadOperator",
              "NativePaimonWriteOperator");
      assertEquals(vertices, fixture.vertices(nativeJob));
      await(nativeJob, output, List.of("10:100", "3:30"));
      var nativeCheckpoint = fixture.checkpoint(nativeJob);
      fixture.cancelAndWait(nativeJob);

      batch
          .executeSql("INSERT INTO input_rows VALUES (30,300,TIMESTAMP '2024-01-01 00:00:31')")
          .await();
      var resumed =
          fixture.submit(
              query,
              this::openCatalog,
              nativeCheckpoint,
              true,
              "NativePaimonSplitReadOperator",
              "NativePaimonWriteOperator");
      assertEquals(vertices, fixture.vertices(resumed));
      await(resumed, output, List.of("10:100", "20:200", "3:30"));
      fixture.cancelAndWait(resumed);
    }
  }

  @ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
  @Timeout(150)
  void postponeWriterContinuesReleasedStagingFiles(boolean partitioned) throws Exception {
    org.junit.jupiter.api.Assumptions.assumeTrue(
        java.util.Arrays.stream(org.apache.paimon.table.BucketMode.values())
            .anyMatch(mode -> mode.name().equals("POSTPONE_MODE")));
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    batch.executeSql("CREATE TABLE input_rows(k BIGINT,v BIGINT) WITH ('bucket'='-1')");
    String outputDefinition =
        "(k BIGINT NOT NULL,v BIGINT,"
            + (partitioned ? "ds STRING," : "")
            + "PRIMARY KEY(k) NOT ENFORCED)"
            + (partitioned ? " PARTITIONED BY(ds)" : "")
            + " WITH"
            + " ('bucket'='-2','write-only'='true','postpone.batch-write-fixed-bucket'='false')";
    batch.executeSql("CREATE TABLE output_rows" + outputDefinition);
    batch.executeSql("INSERT INTO input_rows VALUES (1,10),(2,20)").await();
    var output = table("output_rows");
    String query =
        "INSERT INTO output_rows SELECT k,v+1"
            + (partitioned ? ",CASE WHEN k=1 THEN 'east' ELSE 'west' END" : "")
            + " FROM input_rows";
    try (var fixture = new CheckpointHandoffFixture(directory.resolve("checkpoints"), true)) {
      var stock = fixture.submit(query, this::openCatalog, null, false);
      awaitStaged(stock, output, 2);
      var vertices = fixture.vertices(stock);
      var stockCheckpoint = fixture.checkpoint(stock);
      fixture.cancelAndWait(stock);

      batch.executeSql("INSERT INTO input_rows VALUES (1,30),(3,40)").await();
      var nativeJob =
          fixture.submit(
              query,
              this::openCatalog,
              stockCheckpoint,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(vertices, fixture.vertices(nativeJob));
      awaitStaged(nativeJob, output, 4);
      var nativeCheckpoint = fixture.checkpoint(nativeJob);
      fixture.cancelAndWait(nativeJob);

      batch.executeSql("INSERT INTO input_rows VALUES (1,50),(2,60)").await();
      var resumed =
          fixture.submit(
              query,
              this::openCatalog,
              nativeCheckpoint,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(vertices, fixture.vertices(resumed));
      awaitStaged(resumed, output, 6);
      fixture.cancelAndWait(resumed);
    }
    batch
        .getConfig()
        .set(org.apache.flink.table.api.config.TableConfigOptions.TABLE_DML_SYNC, true);
    String compact = ", ''".repeat(6) + ", 'full')";
    batch.executeSql("CALL sys.compact('default.output_rows'" + compact).await();
    if (partitioned) {
      batch.executeSql("CREATE TABLE stock_output" + outputDefinition);
      batch.executeSql("INSERT INTO stock_output VALUES (1,11,'east'),(2,21,'west')").await();
      batch.executeSql("INSERT INTO stock_output VALUES (1,31,'east'),(3,41,'west')").await();
      batch.executeSql("INSERT INTO stock_output VALUES (1,51,'east'),(2,61,'west')").await();
      batch.executeSql("CALL sys.compact('default.stock_output'" + compact).await();
      assertEquals(rows(table("stock_output")), rows(table("output_rows")));
    } else {
      assertEquals(List.of("1:51", "2:61", "3:41"), rows(table("output_rows")));
    }
  }

  @ParameterizedTest
  @CsvSource({
    "false,false,plain", "true,false,plain", "false,true,plain",
    "false,false,consumer", "false,false,nested", "false,false,checkpoint-align",
    "false,false,row-tracking", "false,false,data-evolution"
  })
  @Timeout(150)
  void bucketUnawareAppendRestoresTheNativeWriter(
      boolean coordinatorCommit, boolean compaction, String sourceMode) throws Exception {
    boolean exactConsumer = sourceMode.equals("consumer");
    boolean nested = sourceMode.equals("nested");
    boolean checkpointAlign = sourceMode.equals("checkpoint-align");
    boolean dataEvolution = sourceMode.equals("data-evolution");
    boolean rowTracking = dataEvolution || sourceMode.equals("row-tracking");
    if (rowTracking) {
      org.junit.jupiter.api.Assumptions.assumeTrue(
          java.util.Arrays.stream(org.apache.paimon.CoreOptions.class.getFields())
              .anyMatch(field -> field.getName().equals("ROW_TRACKING_ENABLED")));
    }
    String storageOptions =
        (rowTracking ? ",'row-tracking.enabled'='true'" : "")
            + (dataEvolution ? ",'data-evolution.enabled'='true'" : "");
    if (checkpointAlign) {
      org.junit.jupiter.api.Assumptions.assumeTrue(
          java.util.Arrays.stream(org.apache.paimon.flink.FlinkConnectorOptions.class.getFields())
              .anyMatch(field -> field.getName().equals("SOURCE_CHECKPOINT_ALIGN_ENABLED")));
    }
    if (coordinatorCommit) {
      org.junit.jupiter.api.Assumptions.assumeTrue(
          java.util.Arrays.stream(org.apache.paimon.flink.FlinkConnectorOptions.class.getFields())
              .anyMatch(field -> field.getName().equals("SINK_COORDINATOR_COMMIT_ENABLED")));
    }
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    batch.executeSql(
        "CREATE TABLE input_rows(k BIGINT,"
            + (nested ? "payload ROW<n BIGINT,label STRING>" : "v BIGINT")
            + ") WITH ('bucket'='-1'"
            + (exactConsumer
                ? ",'consumer-id'='handoff','consumer.mode'='exactly-once',"
                    + "'consumer.expiration-time'='1 h'"
                : "")
            + (checkpointAlign
                ? ",'source.checkpoint-align.enabled'='true','scan.parallelism'='1'"
                : "")
            + (exactConsumer || checkpointAlign ? ",'continuous.discovery-interval'='100 ms'" : "")
            + storageOptions
            + ")");
    batch.executeSql(
        "CREATE TABLE output_rows(k BIGINT,v BIGINT) WITH ('bucket'='-1','write-only'='"
            + !compaction
            + "'"
            + (coordinatorCommit ? ",'sink.coordinator-commit.enabled'='true'" : "")
            + storageOptions
            + ")");
    String seed =
        "INSERT INTO input_rows VALUES "
            + (nested
                ? "(1,ROW(10,'a')),(2,CAST(NULL AS ROW<n BIGINT,label STRING>))"
                : "(1,10),(2,20)");
    if (!checkpointAlign) batch.executeSql(seed).await();
    String query =
        "INSERT INTO output_rows SELECT k," + (nested ? "payload.n" : "v") + "+1 FROM input_rows";
    String second = nested ? "2:null" : "2:21";
    String writer =
        coordinatorCommit ? "NativePaimonCoordinatorCommitOperator" : "NativePaimonWriteOperator";
    String reader = exactConsumer ? "NativePaimonSplitReadOperator" : "NativePaimonSource";
    var accelerated =
        compaction
            ? new String[] {reader, writer, "NativePaimonAppendCompactWorker"}
            : new String[] {reader, writer};
    var output = table("output_rows");
    try (var fixture = new CheckpointHandoffFixture(directory.resolve("checkpoints"), true)) {
      var stock = fixture.submit(query, this::openCatalog, null, false);
      if (checkpointAlign) {
        awaitAlignedEnumeratorSnapshot();
        commit(table("input_rows"), 1, GenericRow.of(1L, 10L), GenericRow.of(2L, 20L));
      }
      await(stock, output, List.of("1:11", second));
      var vertices = fixture.vertices(stock);
      var stockCheckpoint =
          checkpointAlign ? fixture.latestCompletedCheckpoint(stock) : fixture.checkpoint(stock);
      fixture.cancelAndWait(stock);

      batch
          .executeSql("INSERT INTO input_rows VALUES (3," + (nested ? "ROW(30,'c')" : "30") + ")")
          .await();
      var nativeJob = fixture.submit(query, this::openCatalog, stockCheckpoint, true, accelerated);
      assertEquals(vertices, fixture.vertices(nativeJob));
      await(nativeJob, output, List.of("1:11", second, "3:31"));
      var nativeCheckpoint =
          checkpointAlign
              ? fixture.latestCompletedCheckpoint(nativeJob)
              : fixture.checkpoint(nativeJob);
      fixture.cancelAndWait(nativeJob);

      batch
          .executeSql("INSERT INTO input_rows VALUES (4," + (nested ? "ROW(40,'d')" : "40") + ")")
          .await();
      var resumed = fixture.submit(query, this::openCatalog, nativeCheckpoint, true, accelerated);
      assertEquals(vertices, fixture.vertices(resumed));
      await(resumed, output, List.of("1:11", second, "3:31", "4:41"));
      if (rowTracking) {
        var rowIds = new java.util.TreeSet<Long>();
        for (var entry : output.store().newScan().plan().files()) {
          var file = entry.file();
          long first = (Long) file.getClass().getMethod("firstRowId").invoke(file);
          for (long row = 0; row < file.rowCount(); row++) {
            assertTrue(rowIds.add(first + row), "Paimon committed a duplicate row ID");
          }
        }
        assertEquals(4, rowIds.size());
      }
      if (exactConsumer) {
        var input = table("input_rows");
        var consumers =
            new org.apache.paimon.consumer.ConsumerManager(input.fileIO(), input.location());
        long nextSnapshot = input.snapshotManager().latestSnapshotId() + 1;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (consumers.consumer("handoff").map(c -> c.nextSnapshot()).orElse(0L) < nextSnapshot) {
          assertTrue(
              System.nanoTime() < deadline, "Paimon did not retain the resumed consumer cursor");
          Thread.sleep(100);
        }
      }
      fixture.cancelAndWait(resumed);
    }
  }

  private static void awaitAlignedEnumeratorSnapshot() throws Exception {
    var threads = ManagementFactory.getThreadMXBean();
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
    do {
      // The released coordinator must be waiting for the first manifest before it is published.
      // A checkpoint counted by Flink can still be queued before reaching the coordinator.
      boolean waiting =
          java.util.Arrays.stream(threads.dumpAllThreads(false, false))
              .filter(thread -> thread.getThreadState() == Thread.State.TIMED_WAITING)
              .flatMap(thread -> java.util.Arrays.stream(thread.getStackTrace()))
              .anyMatch(
                  frame ->
                      frame.getClassName().equals(AlignedContinuousFileSplitEnumerator.class.getName())
                          && frame.getMethodName().equals("snapshotState"));
      if (waiting) return;
      Thread.sleep(20);
    } while (System.nanoTime() < deadline);
    throw new AssertionError("Paimon source coordinator did not start waiting for the manifest");
  }

  @ParameterizedTest
  @CsvSource({
    "2,true,false,false",
    "-1,false,false,false",
    "2,false,true,false",
    "-1,true,true,false",
    "2,true,true,true"
  })
  @Timeout(150)
  void stockScanAndCommitterContinueAcrossNativeHandoff(
      int buckets, boolean incremental, boolean changelog, boolean watermarkBounded)
      throws Exception {
    String query = "INSERT INTO output_rows SELECT k, SUM(v) FROM input_rows GROUP BY k";
    var loader = EnvironmentSettings.newInstance().inBatchMode().build();
    var batch = TableEnvironment.create(loader);
    openCatalog(batch);
    batch.executeSql(
        changelog
            ? "CREATE TABLE input_rows(id BIGINT NOT NULL,k BIGINT NOT NULL,v BIGINT,"
                + "PRIMARY KEY(id) NOT ENFORCED) WITH ('bucket'='2','changelog-producer'='input'"
                + (watermarkBounded ? ",'scan.bounded.watermark'='100'" : "")
                + ")"
            : "CREATE TABLE input_rows(k BIGINT NOT NULL,v BIGINT) WITH ('bucket'='-1')");
    batch.executeSql(
        "CREATE TABLE output_rows(k BIGINT NOT NULL,total BIGINT,"
            + "PRIMARY KEY(k) NOT ENFORCED) WITH ('bucket'='"
            + buckets
            + "','write-only'='true')");
    var input = table("input_rows");
    var output = table("output_rows");
    if (changelog)
      commit(
          input,
          1,
          GenericRow.of(11L, 1L, 10L),
          GenericRow.of(12L, 1L, 11L),
          GenericRow.of(21L, 2L, 30L));
    else batch.executeSql("INSERT INTO input_rows VALUES (1,10),(1,11),(2,30)").await();
    try (var fixture =
        new CheckpointHandoffFixture(directory.resolve("checkpoints"), incremental)) {
      var stock = fixture.submit(query, this::openCatalog, null, false);
      await(stock, output, List.of("1:21", "2:30"));
      var vertices = fixture.vertices(stock);
      var stockCheckpoint = fixture.checkpoint(stock);
      fixture.cancelAndWait(stock);

      if (changelog)
        commit(
            input,
            2,
            GenericRow.ofKind(RowKind.UPDATE_BEFORE, 11L, 1L, 10L),
            GenericRow.ofKind(RowKind.UPDATE_AFTER, 11L, 1L, 19L),
            GenericRow.ofKind(RowKind.UPDATE_BEFORE, 21L, 2L, 30L),
            GenericRow.ofKind(RowKind.UPDATE_AFTER, 21L, 2L, 34L));
      else batch.executeSql("INSERT INTO input_rows VALUES (1,9),(2,4)").await();
      var nativeJob =
          fixture.submit(
              query,
              this::openCatalog,
              stockCheckpoint,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(vertices, fixture.vertices(nativeJob));
      await(nativeJob, output, List.of("1:30", "2:34"));
      var nativeCheckpoint = fixture.checkpoint(nativeJob);
      fixture.cancelAndWait(nativeJob);

      if (changelog)
        commit(
            input, 3, GenericRow.ofKind(RowKind.DELETE, 12L, 1L, 11L), GenericRow.of(31L, 3L, 7L));
      else batch.executeSql("INSERT INTO input_rows VALUES (1,2),(3,7)").await();
      var resumed =
          fixture.submit(
              query,
              this::openCatalog,
              nativeCheckpoint,
              true,
              "NativePaimonSource",
              "NativePaimonWriteOperator");
      assertEquals(vertices, fixture.vertices(resumed));
      await(resumed, output, List.of(changelog ? "1:19" : "1:32", "2:34", "3:7"));
      fixture.cancelAndWait(resumed);
    }
  }

  @ParameterizedTest
  @CsvSource({"parquet,true", "orc,false"})
  @Timeout(150)
  void primaryKeyDeltaRestoresNormalizerAndAggregateAcrossHandoff(
      String format, boolean incremental) throws Exception {
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    batch.executeSql(
        "CREATE TABLE input_rows(id BIGINT NOT NULL,k BIGINT NOT NULL,v BIGINT,"
            + "PRIMARY KEY(id) NOT ENFORCED) WITH ('bucket'='1','write-only'='true',"
            + "'changelog-producer'='none','continuous.discovery-interval'='100 ms',"
            + "'scan.manifest.parallelism'='2',"
            + "'file.format'='" + format + "')");
    batch.executeSql(
        "CREATE TABLE output_rows(k BIGINT NOT NULL,total BIGINT,PRIMARY KEY(k) NOT ENFORCED)"
            + " WITH ('bucket'='1','write-only'='true')");
    var input = table("input_rows");
    var output = table("output_rows");
    commit(
        input,
        1,
        GenericRow.of(11L, 1L, 10L),
        GenericRow.of(12L, 1L, 11L),
        GenericRow.of(21L, 2L, 30L));
    String query = "INSERT INTO output_rows SELECT k,SUM(v) FROM input_rows GROUP BY k";
    var accelerated =
        new String[] {
          "NativePaimonSource",
          "NativeColumnarChangelogNormalizeOperator",
          "NativeColumnarGroupAggregateOperator",
          "NativePaimonWriteOperator"
        };
    try (var fixture =
        new CheckpointHandoffFixture(directory.resolve("checkpoints"), incremental)) {
      var stock = fixture.submit(query, this::openCatalog, null, false);
      await(stock, output, List.of("1:21", "2:30"));
      var graph = fixture.vertices(stock);
      var checkpoint = fixture.checkpoint(stock);
      fixture.cancelAndWait(stock);

      commit(
          input,
          2,
          GenericRow.ofKind(RowKind.UPDATE_AFTER, 11L, 2L, 19L),
          GenericRow.ofKind(RowKind.UPDATE_AFTER, 21L, 2L, 34L));
      var handoff = fixture.submit(query, this::openCatalog, checkpoint, true, accelerated);
      assertEquals(graph, fixture.vertices(handoff));
      await(handoff, output, List.of("1:11", "2:53"));
      var next = fixture.checkpoint(handoff);
      fixture.cancelAndWait(handoff);

      commit(input, 3, GenericRow.ofKind(RowKind.DELETE, 12L, 1L, 11L), GenericRow.of(31L, 3L, 7L));
      var resumed = fixture.submit(query, this::openCatalog, next, true, accelerated);
      assertEquals(graph, fixture.vertices(resumed));
      await(resumed, output, List.of("2:53", "3:7"));
      fixture.cancelAndWait(resumed);
    }
  }

  @ParameterizedTest
  @CsvSource({"true,parquet", "true,orc", "false,parquet"})
  @Timeout(150)
  void overwriteScanRestoresSourceAndAggregateAcrossHandoff(boolean primaryKey, String format)
      throws Exception {
    if (!primaryKey) {
      org.junit.jupiter.api.Assumptions.assumeTrue(
          java.util.Arrays.stream(org.apache.paimon.CoreOptions.class.getFields())
              .anyMatch(field -> field.getName().equals("STREAMING_READ_APPEND_OVERWRITE")));
    }
    var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    openCatalog(batch);
    batch.executeSql(
        "CREATE TABLE input_rows(k BIGINT NOT NULL,v BIGINT,p STRING NOT NULL"
            + (primaryKey ? ",PRIMARY KEY(k,p) NOT ENFORCED" : "")
            + ") PARTITIONED BY(p) WITH ('bucket'='"
            + (primaryKey ? 1 : -1)
            + "','file.format'='"
            + format
            + "','write-only'='true','continuous.discovery-interval'='100 ms',"
            + (primaryKey ? "'streaming-read-overwrite'" : "'streaming-read-append-overwrite'")
            + "='true')");
    batch.executeSql(
        "CREATE TABLE output_rows(k BIGINT NOT NULL,total BIGINT,PRIMARY KEY(k) NOT ENFORCED)"
            + " WITH ('bucket'='1','write-only'='true')");
    batch.executeSql("INSERT INTO input_rows VALUES (1,10,'a'),(1,100,'b')").await();
    var output = table("output_rows");
    String query = "INSERT INTO output_rows SELECT k,SUM(v) FROM input_rows GROUP BY k";
    var accelerated =
        new ArrayList<>(
            List.of(
                "NativePaimonSource",
                "NativeColumnarGroupAggregateOperator",
                "NativePaimonWriteOperator"));
    if (primaryKey) accelerated.add("NativeColumnarChangelogNormalizeOperator");
    try (var fixture =
        new CheckpointHandoffFixture(directory.resolve("checkpoints"), !format.equals("orc"))) {
      var stock = fixture.submit(query, this::openCatalog, null, false);
      await(stock, output, List.of("1:110"));
      var graph = fixture.vertices(stock);
      var checkpoint = fixture.checkpoint(stock);
      fixture.cancelAndWait(stock);

      batch.executeSql("INSERT OVERWRITE input_rows PARTITION(p='a') VALUES (1,20),(2,5)").await();
      if (primaryKey) assertNativeOverwriteOffset(table("input_rows"));
      var handoff =
          fixture.submit(
              query,
              tables -> {
                openCatalog(tables);
                if (primaryKey && format.equals("parquet")) {
                  tables.getConfig().set("streamfusion.operator.paimonSource.enabled", "false");
                  String explain = tables.explainSql(query);
                  assertTrue(explain.contains("Flink fallback because"), explain);
                  assertTrue(
                      explain.contains("native Paimon source execution is disabled"), explain);
                  tables.getConfig().set("streamfusion.operator.paimonSource.enabled", "true");
                }
              },
              checkpoint,
              true,
              accelerated.toArray(String[]::new));
      assertEquals(graph, fixture.vertices(handoff));
      await(handoff, output, List.of(primaryKey ? "1:120" : "1:130", "2:5"));
      var next = fixture.checkpoint(handoff);
      fixture.cancelAndWait(handoff);

      batch.executeSql("INSERT OVERWRITE input_rows PARTITION(p='a') VALUES (3,30)").await();
      var resumed =
          fixture.submit(query, this::openCatalog, next, true, accelerated.toArray(String[]::new));
      assertEquals(graph, fixture.vertices(resumed));
      await(
          resumed, output, primaryKey ? List.of("1:100", "3:30") : List.of("1:130", "2:5", "3:30"));
      fixture.cancelAndWait(resumed);
    }
  }

  private static void assertNativeOverwriteOffset(FileStoreTable input) throws Exception {
    var read = input.newReadBuilder();
    var scan = read.newStreamScan();
    scan.restore(input.snapshotManager().latestSnapshotId());
    var splits = scan.plan().splits();
    assertEquals(1, splits.size());
    var resumed = new FileStoreSourceSplit("overwrite", splits.get(0), 1);
    try (var reader = new NativePaimonSplitReader(input, read, read.newRead(), 16, -1)) {
      reader.handleSplitsChanges(new SplitsAddition<>(List.of(resumed)));
      var records = reader.fetch();
      try {
        assertEquals("overwrite", records.nextSplit());
        var record = records.nextRecordFromSplit();
        assertEquals(3, record.nextOffset());
        try (var root = record.batch().root()) {
          assertEquals(2, root.getRowCount());
          assertEquals(20L, root.getVector("v").getObject(0));
          assertEquals(5L, root.getVector("v").getObject(1));
        }
      } finally {
        records.recycle();
      }
      assertEquals(1, reader.nativeSnapshotsRead());
      assertEquals(java.util.Set.of("overwrite"), reader.fetch().finishedSplits());
    }
  }

  private FileStoreTable table(String name) {
    return FileStoreTableFactory.create(
        LocalFileIO.create(),
        new org.apache.paimon.fs.Path(
            directory.resolve("warehouse/default.db").resolve(name).toUri()));
  }

  private static void commit(FileStoreTable table, long checkpoint, GenericRow... rows)
      throws Exception {
    var builder = table.newStreamWriteBuilder().withCommitUser("fixture-source");
    try (var io = org.apache.paimon.disk.IOManager.create(System.getProperty("java.io.tmpdir"));
        var write = builder.newWrite();
        var commit = builder.newCommit()) {
      write.withIOManager(io);
      for (var row : rows) write.write(row);
      commit.commit(checkpoint, write.prepareCommit(true, checkpoint));
    }
  }

  private void openCatalog(TableEnvironment tables) {
    tables.executeSql(
        "CREATE CATALOG p WITH ('type'='paimon','warehouse'='"
            + directory.resolve("warehouse").toUri()
            + "')");
    tables.useCatalog("p");
  }

  private static void await(JobClient job, FileStoreTable output, List<String> expected)
      throws Exception {
    await(job, output, expected, PaimonAlignedCheckpointHandoffTest::rows);
  }

  private static void await(
      JobClient job,
      FileStoreTable output,
      List<String> expected,
      FunctionWithException<FileStoreTable, List<String>, Exception> read)
      throws Exception {
    long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
    List<String> rows;
    do {
      if (job.getJobStatus().get(5, TimeUnit.SECONDS).isGloballyTerminalState())
        job.getJobExecutionResult().get(5, TimeUnit.SECONDS);
      rows = read.apply(output);
      if (rows.equals(expected)) return;
      Thread.sleep(100);
    } while (System.nanoTime() < deadline);
    assertEquals(expected, rows, "Paimon committed rows");
  }

  private static List<String> rows(FileStoreTable output) throws Exception {
    var builder = output.newReadBuilder();
    var rows = new ArrayList<String>();
    try (var reader = builder.newRead().createReader(builder.newScan().plan())) {
      reader.forEachRemaining(
          row -> rows.add(row.getLong(0) + ":" + (row.isNullAt(1) ? "null" : row.getLong(1))));
    }
    Collections.sort(rows);
    return rows;
  }

  private static void awaitStaged(JobClient job, FileStoreTable output, long expected)
      throws Exception {
    long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
    do {
      if (job.getJobStatus().get(5, TimeUnit.SECONDS).isGloballyTerminalState())
        job.getJobExecutionResult().get(5, TimeUnit.SECONDS);
      long staged =
          output.store().newScan().plan().files().stream()
              .filter(file -> file.bucket() == -2)
              .mapToLong(file -> file.file().rowCount())
              .sum();
      if (staged == expected) return;
      assertTrue(staged < expected, "Paimon replayed already staged rows");
      Thread.sleep(100);
    } while (System.nanoTime() < deadline);
    throw new AssertionError("Paimon did not stage " + expected + " rows");
  }
}
