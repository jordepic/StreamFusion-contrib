package tech.streamfusion.paimon;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import tech.streamfusion.CheckpointHandoffFixture;

@org.junit.jupiter.api.Tag("paimon-kafka-log")
class LegacyPaimonKafkaCheckpointHandoffTest {
  @TempDir Path directory;

  @ParameterizedTest
  @CsvSource({"latest,input", "latest-full,input", "latest,none", "latest-full,none"})
  @Timeout(200)
  void restoresKafkaLogSourceAndWriterOnTheReleasedGraph(String startup, String changelogProducer)
      throws Exception {
    try (var kafka =
            new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"))
                .withEnv("KAFKA_TRANSACTION_MAX_TIMEOUT_MS", "3600000");
        var fixture =
            new CheckpointHandoffFixture(directory.resolve("checkpoints"), true, 250, 6)) {
      kafka.start();
      try (var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
        admin
            .createTopics(
                List.of(
                    new NewTopic("input_rows", 1, (short) 1),
                    new NewTopic("output_rows", 1, (short) 1),
                    new NewTopic("stock_output_rows", 1, (short) 1)))
            .all()
            .get(20, TimeUnit.SECONDS);
      }
      var batch = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
      openCatalog(batch);
      batch.executeSql(
          "CREATE TABLE feed(k BIGINT NOT NULL,v BIGINT) WITH"
              + " ('bucket'='-1','continuous.discovery-interval'='100 ms')");
      createLogTable(batch, kafka, "input_rows", startup, changelogProducer);
      createLogTable(batch, kafka, "output_rows", "latest-full", changelogProducer);
      createLogTable(batch, kafka, "stock_output_rows", "latest-full", changelogProducer);
      var input = table("input_rows");
      var output = table("output_rows");
      var stockOutput = table("stock_output_rows");
      var producer =
          fixture.submit(
              "INSERT INTO input_rows SELECT k,v FROM feed", this::openCatalog, null, false);
      String query = "INSERT INTO output_rows SELECT k,v+1 FROM input_rows";
      if (startup.equals("latest-full")) {
        batch.executeSql("INSERT INTO feed VALUES (1,10)").await();
        await(producer, input, Map.of(1L, 10L));
      }
      var stock = fixture.submit(query, this::openCatalog, null, false);
      var control =
          fixture.submit(
              "INSERT INTO stock_output_rows SELECT k,v+1 FROM input_rows",
              this::openCatalog,
              null,
              false);
      if (startup.equals("latest")) {
        // Initialize the released Kafka split before publishing the first transaction.
        fixture.checkpoint(stock);
        fixture.checkpoint(control);
        batch.executeSql("INSERT INTO feed VALUES (1,10)").await();
      }
      await(stock, output, Map.of(1L, 11L));
      await(control, stockOutput, Map.of(1L, 11L));
      var vertices = fixture.vertices(stock);
      var stockCheckpoint = fixture.checkpoint(stock);
      fixture.cancelAndWait(stock);

      batch.executeSql("INSERT INTO feed VALUES (2,20)").await();
      var nativeJob =
          fixture.submit(
              query,
              this::openCatalog,
              stockCheckpoint,
              true,
              "NativePaimonLogSource",
              "NativePaimonLogWriteOperator");
      assertEquals(vertices, fixture.vertices(nativeJob));
      await(nativeJob, output, Map.of(1L, 11L, 2L, 21L));
      await(control, stockOutput, Map.of(1L, 11L, 2L, 21L));
      var nativeCheckpoint = fixture.checkpoint(nativeJob);
      fixture.cancelAndWait(nativeJob);

      batch.executeSql("INSERT INTO feed VALUES (1,30)").await();
      var resumed =
          fixture.submit(
              query,
              this::openCatalog,
              nativeCheckpoint,
              true,
              "NativePaimonLogSource",
              "NativePaimonLogWriteOperator");
      assertEquals(vertices, fixture.vertices(resumed));
      await(resumed, output, Map.of(1L, 31L, 2L, 21L));
      await(control, stockOutput, Map.of(1L, 31L, 2L, 21L));
      fixture.checkpoint(resumed);
      fixture.checkpoint(control);
      fixture.cancelAndWait(resumed);
      fixture.cancelAndWait(control);
      var stockRecords = committedLog(kafka, "stock_output_rows");
      // An input changelog producer emits a tombstone before the replacement.
      int expectedRecords = changelogProducer.equals("input") ? 4 : 3;
      assertEquals(expectedRecords, stockRecords.size(), stockRecords.toString());
      assertEquals(stockRecords, committedLog(kafka, "output_rows"));
      fixture.cancelAndWait(producer);
    }
  }

  private static List<String> committedLog(KafkaContainer kafka, String topic) {
    var partition = new TopicPartition(topic, 0);
    var partitions = List.of(partition);
    var properties =
        Map.<String, Object>of(
            "bootstrap.servers", kafka.getBootstrapServers(),
            "enable.auto.commit", "false",
            "isolation.level", "read_committed");
    try (var consumer =
        new KafkaConsumer<>(properties, new StringDeserializer(), new StringDeserializer())) {
      consumer.assign(partitions);
      consumer.seekToBeginning(partitions);
      long end = consumer.endOffsets(partitions).get(partition);
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
      var records = new ArrayList<String>();
      while (consumer.position(partition) < end) {
        for (var record : consumer.poll(Duration.ofMillis(100))) {
          if (record.offset() < end) records.add(record.key() + "|" + record.value());
        }
        assertTrue(System.nanoTime() < deadline, "Could not read committed log for " + topic);
      }
      return records;
    }
  }

  private static void createLogTable(
      TableEnvironment batch,
      KafkaContainer kafka,
      String table,
      String startup,
      String changelogProducer) {
    batch.executeSql(
        "CREATE TABLE "
            + table
            + "(k BIGINT NOT NULL,v BIGINT,PRIMARY KEY(k) NOT ENFORCED) WITH"
            + " ('bucket'='1','log.system'='kafka','log.consistency'='transactional',"
            + "'log.changelog-mode'='upsert','log.format'='debezium-json','changelog-producer'='"
            + changelogProducer
            + "','write-only'='true','scan.mode'='"
            + startup
            + "','kafka.bootstrap.servers'='"
            + kafka.getBootstrapServers()
            + "','kafka.topic'='"
            + table
            + "')");
  }

  private FileStoreTable table(String name) {
    return FileStoreTableFactory.create(
        LocalFileIO.create(),
        new org.apache.paimon.fs.Path(
            directory.resolve("warehouse/default.db").resolve(name).toUri()));
  }

  private void openCatalog(TableEnvironment tables) {
    tables.executeSql(
        "CREATE CATALOG p WITH ('type'='paimon','warehouse'='"
            + directory.resolve("warehouse").toUri()
            + "')");
    tables.useCatalog("p");
  }

  private static void await(JobClient job, FileStoreTable table, Map<Long, Long> expected)
      throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    do {
      if (job.getJobStatus().get(5, TimeUnit.SECONDS).isGloballyTerminalState())
        job.getJobExecutionResult().get(5, TimeUnit.SECONDS);
      var read = table.newReadBuilder();
      var rows = new TreeMap<Long, Long>();
      try (var reader = read.newRead().createReader(read.newScan().plan())) {
        reader.forEachRemaining(row -> rows.put(row.getLong(0), row.getLong(1)));
      }
      if (rows.equals(expected)) return;
      assertTrue(rows.size() <= expected.size(), rows.toString());
      Thread.sleep(100);
    } while (System.nanoTime() < deadline);
    throw new AssertionError(table.name() + " did not commit " + expected);
  }
}
