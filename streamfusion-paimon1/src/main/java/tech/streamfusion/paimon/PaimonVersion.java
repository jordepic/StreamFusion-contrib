package tech.streamfusion.paimon;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.runtime.io.disk.iomanager.IOManager;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.KeyValueFileStore;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.fileindex.FileIndexResult;
import org.apache.paimon.fileindex.bitmap.BitmapIndexResult;
import org.apache.paimon.flink.sink.StoreCompactOperator;
import org.apache.paimon.flink.sink.StoreSinkWrite;
import org.apache.paimon.flink.sink.StoreSinkWriteState;
import org.apache.paimon.format.FileFormat;
import org.apache.paimon.format.FileFormatDiscover;
import org.apache.paimon.format.FormatReaderContext;
import org.apache.paimon.format.FormatWriter;
import org.apache.paimon.format.SimpleColStats;
import org.apache.paimon.fs.Path;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFilePathFactory;
import org.apache.paimon.io.FileIndexEvaluator;
import org.apache.paimon.io.RollingFileWriter;
import org.apache.paimon.io.RowDataRollingFileWriter;
import org.apache.paimon.io.SingleFileWriter;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.memory.MemoryPoolFactory;
import org.apache.paimon.mergetree.compact.aggregate.FieldAggregator;
import org.apache.paimon.mergetree.compact.aggregate.factory.FieldAggregatorFactory;
import org.apache.paimon.metrics.MetricRegistry;
import org.apache.paimon.operation.AppendOnlyFileStoreWrite;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.shade.org.apache.orc.StripeInformation;
import org.apache.paimon.shade.org.apache.orc.impl.OrcIndex;
import org.apache.paimon.shade.org.apache.orc.impl.RecordReaderImpl;
import org.apache.paimon.statistics.NoneSimpleColStatsCollector;
import org.apache.paimon.statistics.SimpleColStatsCollector;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeCasts;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.FormatReaderMapping;
import org.apache.paimon.utils.LongCounter;
import org.apache.paimon.utils.RoaringBitmap32;
import org.apache.paimon.utils.StatsCollectorFactories;

/** Released API differences used by the shared columnar reader and writer. */
final class PaimonVersion {
  static PaimonFileSelection.MetadataRead metadataReader(
      FileStoreTable table,
      DataSplit split,
      DataFileMeta file,
      RowType projection,
      List<Predicate> filters,
      FormatReaderMapping.Builder builder)
      throws java.io.IOException {
    var path = new Path(file.externalPath().orElse(split.bucketPath() + "/" + file.fileName()));
    var schema = table.schema();
    var fileSchema =
        file.schemaId() == schema.id() ? schema : table.schemaManager().schema(file.schemaId());
    boolean rawRead = builder == null;
    if (rawRead) {
      var options = table.coreOptions().toConfiguration();
      options.set(CoreOptions.READ_BATCH_SIZE, 1);
      builder =
          new FormatReaderMapping.Builder(
              FileFormatDiscover.of(new CoreOptions(options)),
              projection.getFields(),
              TableSchema::fields,
              filters);
    }
    var mapping = builder.build(file.fileFormat(), schema, fileSchema);
    FileIndexResult index = FileIndexResult.REMAIN;
    if (rawRead && table.coreOptions().fileIndexReadEnabled()) {
      index =
          FileIndexEvaluator.evaluate(
              table.fileIO(),
              mapping.getDataSchema(),
              mapping.getDataFilters(),
              table
                  .store()
                  .pathFactory()
                  .createDataFilePathFactory(split.partition(), split.bucket()),
              file);
    }
    if (!index.remain()) return new PaimonFileSelection.MetadataRead(null, null);
    var bitmap = index instanceof BitmapIndexResult ? ((BitmapIndexResult) index).get() : null;
    var rows =
        mapping
            .getReaderFactory()
            .createReader(new FormatReaderContext(table.fileIO(), path, file.fileSize(), index));
    return new PaimonFileSelection.MetadataRead(rows, bitmap);
  }

  static StoreSinkWrite checkpointKeyValueWrite(
      FileStoreTable table,
      StoreSinkWrite delegate,
      org.apache.paimon.flink.sink.StoreSinkWriteState state,
      String commitUser) {
    return new NativeKeyValueSinkWrite(table, delegate);
  }

  static boolean isPostpone(FileStoreTable table) {
    return false;
  }

  @SuppressWarnings("unchecked")
  static org.apache.flink.api.connector.source.Source<tech.streamfusion.operator.ArrowBatch, ?, ?>
      checkpointLogSource(
          FileStoreTable table,
          org.apache.flink.api.connector.source.Source<?, ?, ?> released,
          org.apache.flink.table.types.logical.RowType output,
          int rowtimeIndex,
          tech.streamfusion.operator.WatermarkExpression watermarkExpression) {
    if (!"kafka".equals(table.options().get("log.system"))) return null;
    var type = released.getClass().getName();
    if (!type.equals("org.apache.flink.connector.kafka.source.KafkaSource")
        && !type.equals("org.apache.flink.connector.base.source.hybrid.HybridSource")) return null;
    return new NativePaimonLogSource<>(
        (org.apache.flink.api.connector.source.Source<org.apache.flink.table.data.RowData, ?, ?>)
            released,
        output,
        rowtimeIndex,
        watermarkExpression);
  }

  static boolean hasLogSink(
      org.apache.flink.streaming.api.operators.StreamOperatorFactory<?> factory) {
    return factory instanceof org.apache.paimon.flink.sink.RowDataStoreWriteOperator.Factory
        && PaimonCheckpointWriter.field(factory, "logSinkFunction") != null;
  }

  static StreamOperatorFactory<?> checkpointLogWriter(
      FileStoreTable table, StreamOperatorFactory<?> released) {
    return new NativePaimonLogWriteOperator.Factory(
        table,
        (org.apache.paimon.flink.sink.LogSinkFunction)
            PaimonCheckpointWriter.field(released, "logSinkFunction"),
        (StoreSinkWrite.Provider) PaimonCheckpointWriter.field(released, "storeSinkWriteProvider"),
        (String) PaimonCheckpointWriter.field(released, "initialCommitUser"));
  }

  static org.apache.flink.streaming.api.operators.StreamOperatorFactory<?>
      checkpointCoordinatorWriter(
          FileStoreTable table,
          StoreSinkWrite.Provider provider,
          String commitUser,
          org.apache.flink.streaming.api.operators.StreamOperatorFactory<?> released) {
    return released;
  }

  static boolean compactionSumWraps() {
    return true;
  }

  static boolean partialUpdateDeleteRemovalNeedsJava() {
    return false;
  }

  static boolean[] orcRowGroups(
      RecordReaderImpl reader,
      RecordReaderImpl.SargApplier sarg,
      StripeInformation stripe,
      OrcIndex index,
      boolean skipBloomFilters,
      long offset)
      throws java.io.IOException {
    return sarg.pickRowGroups(
        stripe,
        index.getRowGroupIndex(),
        skipBloomFilters ? null : index.getBloomFilterKinds(),
        reader.readStripeFooter(stripe).getColumnsList(),
        skipBloomFilters ? null : index.getBloomFilterIndex(),
        false,
        offset,
        FileIndexResult.REMAIN);
  }

  private PaimonVersion() {}

  static org.apache.flink.api.connector.source.Source<
          tech.streamfusion.operator.ArrowBatch,
          org.apache.paimon.flink.source.FileStoreSourceSplit,
          org.apache.paimon.flink.source.PendingSplitsCheckpoint>
      withSourceLineage(NativePaimonSource source, FileStoreTable table) {
    return source;
  }

  static boolean appendWorkerStreaming(StreamOperatorFactory<?> factory, boolean streaming)
      throws ReflectiveOperationException {
    return streaming;
  }

  static boolean supportsAppendWrite(Object write) {
    return write.getClass()
            == org.apache.paimon.operation.AppendOnlyUnawareBucketFileStoreWrite.class
        || write.getClass()
            == org.apache.paimon.operation.AppendOnlyFixedBucketFileStoreWrite.class;
  }

  static java.lang.reflect.Method appendWriterFactory() {
    if (!PaimonAppendSequence.supported()) return null;
    return NativePaimonAppendRewriter.writerFactory(
        AppendOnlyFileStoreWrite.class, LongCounter.class);
  }

  static Object appendSequenceCounter(LongCounter counter) {
    return counter;
  }

  static void writeAppendBundle(
      RowDataRollingFileWriter output, LongCounter counter, ArrowBatchBundle bundle)
      throws Exception {
    if (!PaimonAppendSequence.supported())
      throw new IllegalStateException("Paimon append sequence contract unavailable");
    PaimonAppendSequence.write(counter, bundle.rowCount(), () -> output.writeBundle(bundle));
  }

  static boolean isCompactionFactory(StreamOperatorFactory<?> factory) {
    return factory.getClass() == StoreCompactOperator.Factory.class;
  }

  static StreamOperatorFactory<?> compactionFactory(
      StreamOperatorFactory<?> original,
      FileStoreTable table,
      StoreSinkWrite.Provider provider,
      String user,
      boolean full) {
    return new StoreCompactOperator.Factory(table, provider, user, full);
  }

  static StoreSinkWrite.Provider compactionProvider(
      StoreSinkWrite.Provider stock,
      boolean streaming,
      boolean ignorePreviousFiles,
      boolean waitCompaction) {
    return (PaimonCompactionProvider)
        (resolved, user, state, io, memory, metrics) ->
            (resolved.primaryKeys().isEmpty()
                    ? NativePaimonStoreSinkWrite.compactionProviderAvailable()
                    : compactionProviderAvailable())
                ? compactionWrite(
                    resolved,
                    user,
                    state,
                    io,
                    ignorePreviousFiles,
                    waitCompaction,
                    streaming,
                    memory == null ? null : new MemoryPoolFactory(memory),
                    metrics,
                    PaimonCompactionProvider.counters(metrics))
                : stock.provide(resolved, user, state, io, memory, metrics);
  }

  static boolean compactionProviderAvailable() {
    return NativePaimonStoreSinkWrite.compactionProviderAvailable();
  }

  static StoreSinkWrite compactionWrite(
      FileStoreTable table,
      String user,
      StoreSinkWriteState state,
      IOManager io,
      boolean ignorePreviousFiles,
      boolean waitCompaction,
      boolean streaming,
      MemoryPoolFactory memory,
      MetricGroup metrics,
      NativePaimonCompactRewriter.Counters counters) {
    return NativePaimonStoreSinkWrite.compactionWrite(
        table,
        user,
        state,
        io,
        ignorePreviousFiles,
        waitCompaction,
        streaming,
        memory,
        metrics,
        counters);
  }

  static boolean supportsPartitionPruningHandoff() {
    return false;
  }

  static boolean legacyOrcTimestamp(Options options) {
    return false;
  }

  static TableRead withMetrics(TableRead read, MetricRegistry metrics) {
    return read;
  }

  static boolean hasKeyValueStore(FileStoreTable table) {
    return table.store() instanceof KeyValueFileStore;
  }

  static Comparator<InternalRow> keyComparator(FileStoreTable table) {
    return ((KeyValueFileStore) table.store()).newKeyComparator();
  }

  static boolean hasBeforeFiles(DataSplit split) {
    return !split.beforeFiles().isEmpty() || split.beforeDeletionFiles().isPresent();
  }

  static List<DataSplit> overwriteImages(FileStoreTable table, Split split) {
    if (!(split instanceof DataSplit)) return List.of();
    var change = (DataSplit) split;
    if (!change.isStreaming()
        || change.beforeFiles().isEmpty()
        || change.beforeDeletionFiles().isPresent()
        || change.deletionFiles().isPresent()) return List.of();
    return List.of(
        NativePaimonOverwriteReader.image(
            change.snapshotId() - 1,
            change.partition(),
            change.bucket(),
            change.bucketPath(),
            change.beforeFiles()),
        NativePaimonOverwriteReader.image(
            change.snapshotId(),
            change.partition(),
            change.bucket(),
            change.bucketPath(),
            change.dataFiles()));
  }

  static Object writerMetadata(FormatWriter writer) {
    return null;
  }

  static boolean snapshotSequenceOrdering(CoreOptions options) {
    return false;
  }

  static boolean isChainRead(FileStoreTable table) {
    return false;
  }

  static FileStoreTable fileSelectionTable(FileStoreTable table) {
    return table;
  }

  static NativePaimonSplitReader.ChainInput resolveChainSplit(
      FileStoreTable table,
      Split split,
      boolean unfiltered,
      PaimonFileSelection selection,
      int batchRows) {
    return null;
  }

  static DataSplit bindHistoricalKeyedSchemas(FileStoreTable table, DataSplit split) {
    var historical = PaimonReadPreflight.historicalKeyedSchemas(table, split);
    if (historical.isEmpty()) return split;
    return new HistoricalDataSplit(split, historical);
  }

  static Map<Long, TableSchema> historicalKeyedSchemas(DataSplit split) {
    return split instanceof HistoricalDataSplit ? ((HistoricalDataSplit) split).schemas : Map.of();
  }

  static TableSchema schemaForFileStatistics(DataSplit split, DataFileMeta file) {
    return historicalKeyedSchemas(split).get(file.schemaId());
  }

  static boolean supportsImplicitCast(DataType stored, DataType expected) {
    return DataTypeCasts.supportsImplicitCast(stored, expected);
  }

  /** Reader-local view of the released split, whose copy initializer is private in 1.0. */
  private static final class HistoricalDataSplit extends DataSplit {
    private static final long serialVersionUID = 1L;
    private final DataSplit split;
    private final Map<Long, TableSchema> schemas;

    HistoricalDataSplit(DataSplit split, Map<Long, TableSchema> schemas) {
      this.split = split;
      this.schemas = schemas;
    }

    @Override
    public long snapshotId() {
      return split.snapshotId();
    }

    @Override
    public BinaryRow partition() {
      return split.partition();
    }

    @Override
    public int bucket() {
      return split.bucket();
    }

    @Override
    public String bucketPath() {
      return split.bucketPath();
    }

    @Override
    public List<DataFileMeta> dataFiles() {
      return split.dataFiles();
    }

    @Override
    public List<DataFileMeta> beforeFiles() {
      return split.beforeFiles();
    }

    @Override
    public Optional<List<DeletionFile>> deletionFiles() {
      return split.deletionFiles();
    }

    @Override
    public Optional<List<DeletionFile>> beforeDeletionFiles() {
      return split.beforeDeletionFiles();
    }

    @Override
    public boolean isStreaming() {
      return split.isStreaming();
    }

    @Override
    public boolean rawConvertible() {
      return split.rawConvertible();
    }
  }

  static boolean appliesReadDefaults(FileStoreTable table) {
    return !table.coreOptions().getFieldDefaultValues().isEmpty();
  }

  static boolean additiveOptionsMatch(TableSchema previous, TableSchema current) {
    return optionsWithoutReadDefaults(previous).equals(optionsWithoutReadDefaults(current));
  }

  private static Map<String, String> optionsWithoutReadDefaults(TableSchema schema) {
    var options = new java.util.HashMap<>(schema.options());
    options.keySet().removeIf(key -> key.startsWith("fields.") && key.endsWith(".default-value"));
    return options;
  }

  static Predicate readPredicate(FileStoreTable table, Predicate filter) {
    return org.apache.paimon.operation.DefaultValueAssigner.create(table.schema())
        .handlePredicate(filter);
  }

  static VectorSchemaRoot readDefaults(
      FileStoreTable table, org.apache.flink.table.types.logical.RowType type) throws IOException {
    var projection = (RowType) org.apache.paimon.flink.LogicalTypeConversion.toDataType(type);
    var assigner =
        org.apache.paimon.operation.DefaultValueAssigner.create(table.schema())
            .handleReadRowType(projection);
    if (!assigner.needToAssign()) return null;
    var empty = new org.apache.paimon.data.GenericRow(type.getFieldCount());
    var input =
        new org.apache.paimon.utils.IteratorRecordReader<InternalRow>(
            List.<InternalRow>of(empty).iterator());
    try (var reader = assigner.assignFieldsDefaultValue(input)) {
      var batch = reader.readBatch();
      try {
        var nullable =
            org.apache.flink.table.types.logical.RowType.of(
                type.getFields().stream()
                    .map(field -> field.getType().copy(true))
                    .toArray(org.apache.flink.table.types.logical.LogicalType[]::new),
                type.getFieldNames().toArray(String[]::new));
        return tech.streamfusion.operator.RowDataArrowConverter.write(
            List.of(new org.apache.paimon.flink.FlinkRowData(batch.next())),
            nullable,
            tech.streamfusion.operator.NativeAllocator.SHARED,
            false);
      } finally {
        batch.releaseBatch();
      }
    }
  }

  static boolean requiresReleasedSplitRead(FileStoreTable table) {
    return releasedSplitReadReason(table) != null;
  }

  static String releasedSplitReadReason(FileStoreTable table) {
    var options = table.coreOptions();
    if (PaimonCheckpointWriter.lookupDeletes(options)
        && (!options.fileFormatString().equals("orc")
            || options.fileFormatPerLevel().values().stream()
                .anyMatch(format -> !format.equals("orc"))))
      return "Paimon 1.0 lookup deletes outside ORC use the released split decoder";
    if (options.mergeEngine() == CoreOptions.MergeEngine.PARTIAL_UPDATE
        && PaimonReadPreflight.partialUpdateSequenceFields(table) == null)
      return "Paimon 1.0 partial-update sequence columns or groups require the released decoder";
    return PaimonCheckpointWriter.isPrivilegeProtected(table)
        ? "Paimon file-store privileges are enforced by the released split decoder"
        : null;
  }

  static boolean hasFieldDefault(DataField field) {
    // This release stores defaults in table options and applies them after reading.
    return false;
  }

  static String fieldDefault(DataField field) {
    return null;
  }

  static boolean hasBlobColumns(FileStoreTable table) {
    return false;
  }

  static boolean readsBlobFilesNatively(FileStoreTable table) {
    return false;
  }

  static UnaryOperator<VectorSchemaRoot> blobViewProjection(
      FileStoreTable table, TableRead read, Split split, RowType projection) throws IOException {
    return null;
  }

  static RecordReader<InternalRow> evolutionMetadataReader(TableRead read, DataSplit split)
      throws IOException {
    return read.createReader(split);
  }

  static RoaringBitmap32 evolutionGroupIndex(RecordReader<?> reader)
      throws ReflectiveOperationException {
    throw new ReflectiveOperationException("Data Evolution is unavailable in Paimon 1.0");
  }

  static boolean isDataEvolutionRead(TableRead read) {
    return false;
  }

  static Long firstRowId(DataFileMeta file) {
    return null;
  }

  static List<List<DataFileMeta>> evolutionGroups(DataSplit split) {
    return List.of();
  }

  static boolean mergedEvolutionKeepsOffsets(FileStoreTable table, DataSplit split) {
    return false;
  }

  static List<String> writtenColumns(DataFileMeta file) {
    return null;
  }

  static boolean hasVectorColumns(FileStoreTable table) {
    return false;
  }

  static org.apache.paimon.types.RowType checkpointFileType(FileStoreTable table) {
    return table.rowType();
  }

  static boolean hasPrimaryKeyIndexes(CoreOptions options) {
    return false;
  }

  static org.apache.paimon.types.RowType checkpointEncodingType(
      org.apache.paimon.types.RowType file) {
    return file;
  }

  static org.apache.paimon.flink.FlinkRowData fileRowView(org.apache.paimon.types.RowType file) {
    return new org.apache.paimon.flink.FlinkRowData(null);
  }

  static org.apache.paimon.flink.FlinkRowData releasedRowView(
      FileStoreTable table, org.apache.paimon.types.RowType readType) {
    return new org.apache.paimon.flink.FlinkRowData(null);
  }

  static void addReadFileMetadata(DataFileMeta file, java.util.Map<String, Object> descriptor) {}

  static boolean specialFileMetadata(DataFileMeta file) {
    return false;
  }

  static String compactionFeatures(CoreOptions options) {
    return null;
  }

  static long targetFileRows(CoreOptions options) {
    return Long.MAX_VALUE;
  }

  static String changelogCompression(CoreOptions options) {
    return null;
  }

  static String changelogFormat(CoreOptions options) {
    return null;
  }

  static String externalPath(DataFilePathFactory paths, Path path) {
    return null;
  }

  static RollingFileWriter<InternalRow, DataFileMeta> rollingWriter(
      Supplier<? extends SingleFileWriter<InternalRow, DataFileMeta>> factory,
      long size,
      long rows,
      Runnable closed) {
    return new RollingFileWriter<>(factory, size);
  }

  static DataFileMeta fileMeta(
      String name,
      long size,
      long rows,
      BinaryRow minKey,
      BinaryRow maxKey,
      SimpleStats keyStats,
      SimpleStats valueStats,
      long minSequence,
      long maxSequence,
      long schemaId,
      int level,
      Timestamp time,
      long deletes,
      FileSource source,
      List<String> statsColumns,
      String externalPath) {
    return new DataFileMeta(
        name,
        size,
        rows,
        minKey,
        maxKey,
        keyStats,
        valueStats,
        minSequence,
        maxSequence,
        schemaId,
        level,
        Collections.emptyList(),
        time,
        deletes,
        null,
        source,
        statsColumns,
        externalPath);
  }

  static PaimonFileStats fileStats(
      CoreOptions options, RowType type, int level, boolean changelog, List<String> keyNames) {
    var collectors =
        StatsCollectorFactories.createStatsFactories(options, type.getFieldNames(), keyNames);
    boolean disabled = true;
    for (var collector : SimpleColStatsCollector.create(collectors))
      disabled &= collector instanceof NoneSimpleColStatsCollector;
    String format = options.fileFormatPerLevel().getOrDefault(level, options.fileFormatString());
    if (changelog && changelogFormat(options) != null) format = changelogFormat(options);
    var extractor =
        disabled
            ? null
            : FileFormat.fromIdentifier(format, options.toConfiguration())
                .createStatsExtractor(type, collectors)
                .orElse(null);
    return (io, path, size, metadata) -> {
      if (extractor != null) return extractor.extract(io, path);
      var empty = new SimpleColStats[type.getFieldCount()];
      Arrays.fill(empty, SimpleColStats.NONE);
      return empty;
    };
  }

  static FieldAggregator fieldAggregator(
      DataType type, String field, String function, CoreOptions options) {
    return FieldAggregatorFactory.create(
        type, function, options.fieldAggIgnoreRetract(field), false, options, field);
  }
}
