package tech.streamfusion.paimon;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.runtime.io.disk.iomanager.IOManager;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;
import org.apache.flink.table.data.ArrayData;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.append.ForceSingleBatchReader;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.Blob;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.fileindex.FileIndexResult;
import org.apache.paimon.fileindex.bitmap.ApplyBitmapIndexRecordReader;
import org.apache.paimon.fileindex.bitmap.BitmapIndexResult;
import org.apache.paimon.flink.FlinkRowData;
import org.apache.paimon.flink.sink.StoreCompactOperator;
import org.apache.paimon.flink.sink.StoreSinkWrite;
import org.apache.paimon.flink.sink.StoreSinkWriteState;
import org.apache.paimon.format.FileFormat;
import org.apache.paimon.format.FileFormatDiscover;
import org.apache.paimon.format.FormatReaderFactory;
import org.apache.paimon.format.FormatWriter;
import org.apache.paimon.format.OrcOptions;
import org.apache.paimon.fs.Path;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFileMetaSerializer;
import org.apache.paimon.io.DataFilePathFactory;
import org.apache.paimon.io.DataFileRecordReader;
import org.apache.paimon.io.FileIndexEvaluator;
import org.apache.paimon.io.RollingFileWriter;
import org.apache.paimon.io.RollingFileWriterImpl;
import org.apache.paimon.io.RowDataRollingFileWriter;
import org.apache.paimon.io.SimpleStatsProducer;
import org.apache.paimon.io.SingleFileWriter;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.memory.MemoryPoolFactory;
import org.apache.paimon.mergetree.SortedRun;
import org.apache.paimon.mergetree.compact.IntervalPartition;
import org.apache.paimon.mergetree.compact.aggregate.FieldAggregator;
import org.apache.paimon.mergetree.compact.aggregate.factory.FieldAggregatorFactory;
import org.apache.paimon.metrics.MetricRegistry;
import org.apache.paimon.operation.BaseAppendFileStoreWrite;
import org.apache.paimon.operation.DataEvolutionSplitRead;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.reader.DataEvolutionFileReader;
import org.apache.paimon.reader.EmptyFileRecordReader;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.shade.org.apache.orc.StripeInformation;
import org.apache.paimon.shade.org.apache.orc.impl.OrcIndex;
import org.apache.paimon.shade.org.apache.orc.impl.RecordReaderImpl;
import org.apache.paimon.statistics.NoneSimpleColStatsCollector;
import org.apache.paimon.statistics.SimpleColStatsCollector;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.ChainGroupReadTable;
import org.apache.paimon.table.ChainTableFileStoreTable;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.FallbackReadFileStoreTable.FallbackSplit;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.PrimaryKeyFileStoreTable;
import org.apache.paimon.table.source.ChainSplit;
import org.apache.paimon.table.source.DataEvolutionTableRead;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.IncrementalSplit;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.BlobType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeCasts;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.VarBinaryType;
import org.apache.paimon.types.VectorType;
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
    var fileSchema = historicalKeyedSchemas(split).get(file.schemaId());
    if (fileSchema == null)
      fileSchema =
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
              filters,
              null,
              null);
    }
    var mapping = builder.build(file.fileFormat(), schema, fileSchema);
    FileIndexResult index = FileIndexResult.REMAIN;
    if (rawRead && table.coreOptions().fileIndexReadEnabled()) {
      index =
          FileIndexEvaluator.evaluate(
              table.fileIO(),
              mapping.getDataSchema(),
              mapping.getDataFilters(),
              null,
              null,
              table
                  .store()
                  .pathFactory()
                  .createDataFilePathFactory(split.partition(), split.bucket()),
              file,
              null);
    }
    if (!index.remain()) return new PaimonFileSelection.MetadataRead(null, null);
    var bitmap = index instanceof BitmapIndexResult ? ((BitmapIndexResult) index).get() : null;
    var rows =
        mapping
            .getReaderFactory()
            .createReader(
                new FormatReaderFactory.Context() {
                  @Override
                  public org.apache.paimon.fs.FileIO fileIO() {
                    return table.fileIO();
                  }

                  @Override
                  public Path filePath() {
                    return path;
                  }

                  @Override
                  public long fileSize() {
                    return file.fileSize();
                  }

                  @Override
                  public RoaringBitmap32 selection() {
                    return bitmap;
                  }
                });
    return new PaimonFileSelection.MetadataRead(rows, bitmap);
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
        null);
  }

  private PaimonVersion() {}

  static StoreSinkWrite checkpointKeyValueWrite(
      FileStoreTable table,
      StoreSinkWrite delegate,
      org.apache.paimon.flink.sink.StoreSinkWriteState state,
      String commitUser) {
    if (isPostpone(table)) {
      return new NativeKeyValueSinkWrite(
          table,
          delegate,
          String.format(
              "%s-u-%s-s-%d-w-",
              table.coreOptions().dataFilePrefix(), commitUser, state.getSubtaskId()));
    }
    return new NativeKeyValueSinkWrite(table, delegate, state);
  }

  static boolean isPostpone(FileStoreTable table) {
    return table.bucketMode() == org.apache.paimon.table.BucketMode.POSTPONE_MODE;
  }

  static org.apache.flink.api.connector.source.Source<tech.streamfusion.operator.ArrowBatch, ?, ?>
      checkpointLogSource(
          FileStoreTable table,
          org.apache.flink.api.connector.source.Source<?, ?, ?> released,
          org.apache.flink.table.types.logical.RowType output,
          int rowtimeIndex,
          tech.streamfusion.operator.WatermarkExpression watermarkExpression) {
    return null;
  }

  static boolean hasLogSink(
      org.apache.flink.streaming.api.operators.StreamOperatorFactory<?> factory) {
    return false;
  }

  static org.apache.flink.streaming.api.operators.StreamOperatorFactory<?> checkpointLogWriter(
      FileStoreTable table,
      org.apache.flink.streaming.api.operators.StreamOperatorFactory<?> released) {
    return released;
  }

  static org.apache.flink.streaming.api.operators.StreamOperatorFactory<?>
      checkpointCoordinatorWriter(
          FileStoreTable table,
          StoreSinkWrite.Provider provider,
          String commitUser,
          org.apache.flink.streaming.api.operators.StreamOperatorFactory<?> released) {
    return NativePaimonCoordinatorCommitOperator.Factory.forCheckpoint(
        table,
        provider,
        commitUser,
        (org.apache.flink.streaming.api.operators.CoordinatedOperatorFactory<?>) released);
  }

  static org.apache.flink.api.connector.source.Source<
          tech.streamfusion.operator.ArrowBatch,
          org.apache.paimon.flink.source.FileStoreSourceSplit,
          org.apache.paimon.flink.source.PendingSplitsCheckpoint>
      withSourceLineage(NativePaimonSource source, FileStoreTable table) {
    return PaimonApiCompat.withSourceLineage(source, table);
  }

  static boolean compactionSumWraps() {
    return PaimonApiCompat.compactionSumWraps();
  }

  static boolean appendWorkerStreaming(StreamOperatorFactory<?> factory, boolean streaming)
      throws ReflectiveOperationException {
    return NativePaimonMaintenance.field(factory.getClass(), "isStreaming").getBoolean(factory);
  }

  static boolean supportsAppendWrite(Object write) {
    return write.getClass() == org.apache.paimon.operation.AppendFileStoreWrite.class
        || write.getClass() == org.apache.paimon.operation.BucketedAppendFileStoreWrite.class;
  }

  static java.lang.reflect.Method appendWriterFactory() {
    return NativePaimonAppendRewriter.writerFactory(
        BaseAppendFileStoreWrite.class, java.util.function.Supplier.class);
  }

  static Object appendSequenceCounter(LongCounter counter) {
    return (java.util.function.Supplier<LongCounter>) () -> new LongCounter(counter.getValue());
  }

  static void writeAppendBundle(
      RowDataRollingFileWriter output, LongCounter counter, ArrowBatchBundle bundle)
      throws Exception {
    output.writeBundle(bundle);
  }

  static boolean isCompactionFactory(StreamOperatorFactory<?> factory) {
    return factory.getClass() == StoreCompactOperator.Factory.class
        || factory.getClass() == StoreCompactOperator.CoordinatedFactory.class;
  }

  static StreamOperatorFactory<?> compactionFactory(
      StreamOperatorFactory<?> original,
      FileStoreTable table,
      StoreSinkWrite.Provider provider,
      String user,
      boolean full) {
    return original.getClass() == StoreCompactOperator.CoordinatedFactory.class
        ? new StoreCompactOperator.CoordinatedFactory(table, provider, user, full)
        : new StoreCompactOperator.Factory(table, provider, user, full);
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
                    memory,
                    metrics,
                    PaimonCompactionProvider.counters(metrics))
                : stock.provide(resolved, user, state, io, memory, metrics);
  }

  static boolean compactionProviderAvailable() {
    return PaimonApiCompat.compactionProviderAvailable();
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
    return PaimonApiCompat.compactionWrite(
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
    return true;
  }

  static boolean legacyOrcTimestamp(Options options) {
    return options.get(OrcOptions.ORC_TIMESTAMP_LTZ_LEGACY_TYPE);
  }

  static TableRead withMetrics(TableRead read, MetricRegistry metrics) {
    return read.withMetricRegistry(metrics);
  }

  static boolean hasKeyValueStore(FileStoreTable table) {
    return table instanceof PrimaryKeyFileStoreTable;
  }

  static Comparator<InternalRow> keyComparator(FileStoreTable table) {
    return ((PrimaryKeyFileStoreTable) table).store().newKeyComparator();
  }

  static boolean hasBeforeFiles(DataSplit split) {
    return false;
  }

  static List<DataSplit> overwriteImages(FileStoreTable table, Split split) {
    if (!(split instanceof IncrementalSplit)) return List.of();
    var change = (IncrementalSplit) split;
    if (!change.isStreaming()
        || change.beforeDeletionFiles() != null
        || change.afterDeletionFiles() != null) return List.of();
    String path =
        table.store().pathFactory().bucketPath(change.partition(), change.bucket()).toString();
    return List.of(
        NativePaimonOverwriteReader.image(
            change.snapshotId() - 1,
            change.partition(),
            change.bucket(),
            path,
            change.beforeFiles()),
        NativePaimonOverwriteReader.image(
            change.snapshotId(), change.partition(), change.bucket(), path, change.afterFiles()));
  }

  static boolean partialUpdateDeleteRemovalNeedsJava() {
    return PaimonApiCompat.retainsPartialDelete();
  }

  static Object writerMetadata(FormatWriter writer) {
    return writer.writerMetadata();
  }

  static boolean snapshotSequenceOrdering(CoreOptions options) {
    return options.snapshotSequenceOrdering();
  }

  static boolean isChainRead(FileStoreTable table) {
    return table instanceof ChainTableFileStoreTable;
  }

  static FileStoreTable fileSelectionTable(FileStoreTable table) {
    if (!isChainRead(table)) return table;
    var branches = (ChainGroupReadTable) ((ChainTableFileStoreTable) table).other();
    return branches.other();
  }

  static NativePaimonSplitReader.ChainInput resolveChainSplit(
      FileStoreTable table,
      Split split,
      boolean unfiltered,
      PaimonFileSelection selection,
      int batchRows)
      throws IOException {
    var chainTable = (ChainTableFileStoreTable) table;
    var branches = (ChainGroupReadTable) chainTable.other();
    var delta = branches.other();
    Split supplemental = null;
    Split retryMain = null;
    if (split instanceof FallbackSplit) {
      var fallback = (FallbackSplit) split;
      split = fallback.wrapped();
      if (!fallback.isFallback()) {
        var main = chainTable.wrapped();
        return split instanceof DataSplit
                && !requiresReleasedSplitRead(main)
                && !snapshotSequenceOrdering(main.coreOptions())
            ? new NativePaimonSplitReader.ChainInput(main, (DataSplit) split)
            : null;
      }
      if (!chainTable
          .wrapped()
          .coreOptions()
          .toConfiguration()
          .get(CoreOptions.SCAN_FALLBACK_BRANCH_READ_FAIL_FAST)) {
        // FallbackDataSplit.wrapped() returns itself. The supplemental open must bypass
        // the outer retry handler while carrying the released DataSplit metadata.
        supplemental =
            split instanceof FallbackSplit && split instanceof DataSplit
                ? new SupplementalDataSplit((DataSplit) split)
                : split;
        retryMain = FallbackReadFileStoreTable.toFallbackSplit(split, false);
      }
    }
    if (!sameChainSchema(table, delta)
        || requiresReleasedSplitRead(delta)
        || snapshotSequenceOrdering(delta.coreOptions())) return null;

    // Paimon hands the incremental delta-branch reader its original DataSplit.
    if (split instanceof DataSplit)
      return new NativePaimonSplitReader.ChainInput(
          delta, (DataSplit) split, false, false, supplemental, retryMain);
    if (!(split instanceof ChainSplit)) return null;

    var chain = (ChainSplit) split;
    var snapshot = branches.wrapped();
    var deletionFiles = chain.deletionFiles().orElse(null);
    if (requiresReleasedSplitRead(snapshot)
        || !hasKeyValueStore(delta)
        || (!sameChainSchema(snapshot, delta)
            && !PaimonReadPreflight.compatibleKeyedSchema(snapshot.schema(), delta))
        || (deletionFiles != null && deletionFiles.size() != chain.dataFiles().size())) return null;
    var files = new ArrayList<DataFileMeta>();
    var snapshotSchemas = new HashMap<Long, TableSchema>();
    var deltaSchemas = new HashMap<Long, TableSchema>();
    var storedSchemas = new HashMap<String, TableSchema>();
    var layoutsById = new HashMap<String, TableSchema>();
    boolean colliding = false;
    for (var file : chain.dataFiles()) {
      var branch = chain.fileBranchMapping().get(file.fileName());
      var origin =
          delta.coreOptions().branch().equalsIgnoreCase(branch)
              ? delta
              : snapshot.coreOptions().branch().equalsIgnoreCase(branch) ? snapshot : null;
      if (origin == null) return null;
      var physicalSchema = origin.schema();
      if (physicalSchema.id() != file.schemaId()) {
        var schemas = origin == snapshot ? snapshotSchemas : deltaSchemas;
        try {
          physicalSchema = schemas.computeIfAbsent(file.schemaId(), origin.schemaManager()::schema);
        } catch (RuntimeException unavailable) {
          return null;
        }
      }
      var previous = layoutsById.putIfAbsent(chainFormatKey(file), physicalSchema);
      colliding |= previous != null && !sameChainSchema(previous, physicalSchema);
      storedSchemas.put(file.fileName(), physicalSchema);
      if (!sameChainSchema(physicalSchema, delta.schema())
          && !PaimonReadPreflight.compatibleKeyedSchema(physicalSchema, delta)) return null;
      if (!PaimonReadPreflight.matchesOrcTimestamps(delta, file, physicalSchema)) return null;

      var bucket = chain.fileBucketPathMapping().get(file.fileName());
      if (bucket == null && file.externalPath().isEmpty()) return null;
      files.add(
          file.externalPath().isPresent()
              ? file
              : file.newExternalPath(new Path(bucket, file.fileName()).toString()));
    }
    if (colliding && supplemental != null) {
      // Open the released supplemental reader before probing files for a cache seed.
      return new NativePaimonSplitReader.ChainInput(
          supplemental,
          retryMain,
          () ->
              bindChainInput(
                  delta,
                  chain,
                  files,
                  storedSchemas,
                  true,
                  unfiltered,
                  selection,
                  batchRows,
                  null,
                  null));
    }
    return bindChainInput(
        delta,
        chain,
        files,
        storedSchemas,
        colliding,
        unfiltered,
        selection,
        batchRows,
        supplemental,
        retryMain);
  }

  private static NativePaimonSplitReader.ChainInput bindChainInput(
      FileStoreTable delta,
      ChainSplit chain,
      List<DataFileMeta> files,
      Map<String, TableSchema> storedSchemas,
      boolean colliding,
      boolean unfiltered,
      PaimonFileSelection selection,
      int batchRows,
      Split supplemental,
      Split retryMain)
      throws IOException {
    var deletionFiles = chain.deletionFiles().orElse(null);
    var decoderSchemas = colliding ? new HashMap<>(storedSchemas) : storedSchemas;
    if (colliding
        && !bindChainFormatCache(
            delta,
            chain.logicalPartition(),
            files,
            deletionFiles,
            decoderSchemas,
            unfiltered,
            selection,
            batchRows)) return null;

    boolean selectWinners = !chainDeletionRangesAreDisjoint(delta, files, deletionFiles);
    if (!selectWinners
        && delta.coreOptions().mergeEngine() == CoreOptions.MergeEngine.DEDUPLICATE) {
      var sections = new IntervalPartition(files, keyComparator(delta)).partition();
      selectWinners = sections.stream().anyMatch(PaimonReadPreflight::overlappingSequences);
    }
    var image =
        chainSplitImage(
            delta,
            chain.logicalPartition(),
            files,
            deletionFiles,
            decoderSchemas,
            colliding ? storedSchemas : Map.of());
    return new NativePaimonSplitReader.ChainInput(
        delta, image, true, selectWinners, supplemental, retryMain);
  }

  private static DataSplit chainSplitImage(
      FileStoreTable table,
      BinaryRow partition,
      List<DataFileMeta> files,
      List<DeletionFile> deletionFiles,
      Map<String, TableSchema> decoderSchemas,
      Map<String, TableSchema> storedSchemas) {
    var fileSerializer = new DataFileMetaSerializer();
    var layouts = new HashMap<Long, TableSchema>();
    var aliases = new HashMap<TableSchema, Long>();
    var images = new ArrayList<DataFileMeta>(files.size());
    for (var image : files) {
      var physicalSchema = decoderSchemas.get(image.fileName());
      // Reuse the delta ID only when the physical layout is identical. Otherwise
      // reserve an ID in the decoder image and keep the resolved branch schema.
      long schemaId = table.schema().id();
      if (!sameChainSchema(physicalSchema, table.schema())) {
        schemaId =
            aliases.computeIfAbsent(
                physicalSchema,
                physical -> registerChainSchema(layouts, table.schema().id(), physical));
      }
      if (image.schemaId() != schemaId) {
        var meta = (GenericRow) fileSerializer.toRow(image);
        meta.setField(DataFileMeta.SCHEMA.getFieldIndex(DataFileMeta.SCHEMA_ID), schemaId);
        image = fileSerializer.fromRow(meta);
      }
      images.add(image);
    }
    // This image is local to decoding. Serialized split offsets still refer to the ChainSplit.
    var splitImage =
        DataSplit.builder()
            .withSnapshot(1)
            .withPartition(partition)
            .withBucket(0)
            .withBucketPath(table.location().toString())
            .withDataFiles(images)
            .isStreaming(false)
            .rawConvertible(false);
    if (deletionFiles != null) splitImage.withDataDeletionFiles(deletionFiles);
    var image = splitImage.build();
    return layouts.isEmpty() && storedSchemas.isEmpty()
        ? image
        : new SchemaDataSplit(image, layouts, storedSchemas);
  }

  private static String chainFormatKey(DataFileMeta file) {
    return file.fileFormat() + ":" + file.schemaId();
  }

  private static boolean bindChainFormatCache(
      FileStoreTable table,
      BinaryRow partition,
      List<DataFileMeta> files,
      List<DeletionFile> deletionFiles,
      Map<String, TableSchema> schemas,
      boolean unfiltered,
      PaimonFileSelection selection,
      int batchRows)
      throws IOException {
    var options = table.coreOptions();
    if (options.sortEngine() != CoreOptions.SortEngine.LOSER_TREE) return false;
    var overlappedCache = new HashMap<String, TableSchema>();
    var disjointCache = new HashMap<String, TableSchema>();
    boolean keyFiltersOnly = unfiltered || selection != null && selection.hasOnlyKeyFilters();
    long asyncThreshold = options.fileReaderAsyncThreshold().getBytes();
    for (var section : new IntervalPartition(files, keyComparator(table)).partition()) {
      if (section.size() > options.sortSpillThreshold()) return false;
      boolean overlapping = section.size() > 1;
      var cache = overlapping ? overlappedCache : disjointCache;
      // The released merge opens single-file runs eagerly in run order.
      for (var run : section) {
        if (run.files().size() != 1) continue;
        var file = run.files().get(0);
        if (cachesChainFormat(file, asyncThreshold))
          cache.putIfAbsent(chainFormatKey(file), schemas.get(file.fileName()));
      }
      var seeds = new HashMap<String, TableSchema>();
      var ambiguous = new HashSet<String>();
      for (var run : section) {
        var seen = new HashSet<String>();
        for (var file : run.files()) {
          if (!cachesChainFormat(file, asyncThreshold)) continue;
          var key = chainFormatKey(file);
          if (cache.containsKey(key) || !seen.add(key)) continue;
          var stored = schemas.get(file.fileName());
          var previous = seeds.putIfAbsent(key, stored);
          if (previous != null && !sameChainSchema(previous, stored)) ambiguous.add(key);
        }
      }
      for (String key : ambiguous) seeds.remove(key);
      cache.putAll(seeds);
      if (!ambiguous.isEmpty()
          && !traceChainFormatCache(
              table,
              partition,
              files,
              deletionFiles,
              section,
              schemas,
              cache,
              ambiguous,
              unfiltered,
              selection,
              batchRows,
              asyncThreshold)) return false;
      for (var run : section) {
        for (var file : run.files()) {
          if (!cachesChainFormat(file, asyncThreshold)) continue;
          var stored = schemas.get(file.fileName());
          var cached = cache.get(chainFormatKey(file));
          if (sameChainSchema(cached, stored)) continue;
          // Overlapping sections use key predicates in the released file reader.
          // A disjoint section can also push payload predicates into the mapping.
          var decoder = chainCachedProjection(cached, stored);
          if (decoder == null
              || (!overlapping && !keyFiltersOnly)
              || writtenColumns(file) != null
              || (file.fileFormat().equals("orc")
                  && Boolean.parseBoolean(table.options().get("orc.force.positional.evolution")))
              || !PaimonReadPreflight.compatibleKeyedSchema(decoder, table)) return false;
          schemas.put(file.fileName(), decoder);
        }
      }
    }
    return true;
  }

  private static boolean traceChainFormatCache(
      FileStoreTable table,
      BinaryRow partition,
      List<DataFileMeta> files,
      List<DeletionFile> deletionFiles,
      List<SortedRun> section,
      Map<String, TableSchema> physicalSchemas,
      Map<String, TableSchema> cache,
      Set<String> ambiguous,
      boolean unfiltered,
      PaimonFileSelection selection,
      int batchRows,
      long asyncThreshold)
      throws IOException {
    var sectionFiles =
        section.stream()
            .flatMap(run -> run.files().stream())
            .collect(java.util.stream.Collectors.toList());
    var sectionDeletes =
        deletionFiles == null
            ? null
            : sectionFiles.stream()
                .map(file -> deletionFiles.get(files.indexOf(file)))
                .collect(java.util.stream.Collectors.toList());
    var formatKeys = new HashMap<String, String>();
    for (var file : sectionFiles)
      if (cachesChainFormat(file, asyncThreshold))
        formatKeys.put(file.fileName(), chainFormatKey(file));
    try {
      // All opened mappings project the same keys and sequence columns in an overlapping section.
      var image =
          chainSplitImage(
              table, partition, sectionFiles, sectionDeletes, physicalSchemas, Map.of());
      PaimonFileSelection.Selection ranges = null;
      if (!unfiltered) {
        var filters = selection == null ? null : selection.withTable(table);
        if (filters == null) return false;
        ranges = filters.mergedRanges(image, List.of(section), true);
        if (ranges == null) return false;
      }
      return PaimonSnapshotSelection.traceChainFileOpens(
          table,
          image,
          section,
          ranges,
          batchRows,
          file -> {
            var key = formatKeys.get(file.fileName());
            if (ambiguous.remove(key)) cache.put(key, physicalSchemas.get(file.fileName()));
          },
          ambiguous::isEmpty);
    } catch (IOException | RuntimeException failure) {
      // The captured reader owns branch retry and file errors.
      if (failure instanceof java.io.InterruptedIOException
          || Thread.currentThread().isInterrupted()) throw failure;
      return false;
    }
  }

  private static boolean cachesChainFormat(DataFileMeta file, long asyncThreshold) {
    // The released asynchronous ORC reader constructs a fresh mapping.
    return !file.fileName().endsWith(".orc") || file.fileSize() < asyncThreshold;
  }

  private static TableSchema chainCachedProjection(TableSchema cached, TableSchema stored) {
    var fields = new ArrayList<DataField>();
    var byName = stored.nameToFieldMap();
    var foldedNames = new HashSet<String>();
    for (var name : byName.keySet()) {
      if (!foldedNames.add(name.toLowerCase(Locale.ROOT))) return null;
    }
    for (var field : cached.fields()) {
      var actual = byName.get(field.name());
      if (actual == null) {
        if (foldedNames.contains(field.name().toLowerCase(Locale.ROOT))) return null;
        // The stock projection reads a missing physical name as null.
        continue;
      }
      if (actual.id() != field.id() || !actual.type().equals(field.type())) return null;
      fields.add(actual);
    }
    return new TableSchema(
        stored.version(),
        stored.id(),
        fields,
        stored.highestFieldId(),
        stored.partitionKeys(),
        stored.primaryKeys(),
        stored.options(),
        stored.comment(),
        stored.timeMillis());
  }

  static DataSplit bindHistoricalKeyedSchemas(FileStoreTable table, DataSplit split) {
    if (!historicalKeyedSchemas(split).isEmpty()) return split;
    var historical = PaimonReadPreflight.historicalKeyedSchemas(table, split);
    return historical.isEmpty() ? split : new SchemaDataSplit(split, historical, Map.of());
  }

  static Map<Long, TableSchema> historicalKeyedSchemas(DataSplit split) {
    return split instanceof SchemaDataSplit ? ((SchemaDataSplit) split).schemas : Map.of();
  }

  static TableSchema schemaForFileStatistics(DataSplit split, DataFileMeta file) {
    if (split instanceof SchemaDataSplit) {
      var physical = ((SchemaDataSplit) split).physical.get(file.fileName());
      if (physical != null) return physical;
    }
    return historicalKeyedSchemas(split).get(file.schemaId());
  }

  /** The file schema IDs in this split are local to the decoder. */
  private static final class SchemaDataSplit extends DataSplit {
    private static final long serialVersionUID = 1L;
    private final Map<Long, TableSchema> schemas;
    private final Map<String, TableSchema> physical;

    SchemaDataSplit(
        DataSplit split, Map<Long, TableSchema> schemas, Map<String, TableSchema> physical) {
      assign(split);
      this.schemas = Map.copyOf(schemas);
      this.physical = Map.copyOf(physical);
    }
  }

  private static long registerChainSchema(
      Map<Long, TableSchema> layouts, long deltaId, TableSchema schema) {
    long alias = Long.MAX_VALUE - layouts.size();
    if (alias <= deltaId) alias--;
    layouts.put(
        alias,
        new TableSchema(
            schema.version(),
            alias,
            schema.fields(),
            schema.highestFieldId(),
            schema.partitionKeys(),
            schema.primaryKeys(),
            schema.options(),
            schema.comment(),
            schema.timeMillis()));
    return alias;
  }

  static boolean supportsImplicitCast(DataType stored, DataType expected) {
    return DataTypeCasts.supportsCast(stored, expected, false);
  }

  private static final class SupplementalDataSplit extends DataSplit {
    private static final long serialVersionUID = 1L;

    SupplementalDataSplit(DataSplit split) {
      assign(split);
    }
  }

  private static boolean chainDeletionRangesAreDisjoint(
      FileStoreTable table, List<DataFileMeta> files, List<DeletionFile> deletions) {
    if (deletions == null || deletions.stream().allMatch(java.util.Objects::isNull)) return true;
    var keys = keyComparator(table);
    // The released chain merge exposes deleted positions as tombstones. Native filtering
    // can drop one only when it cannot suppress another occurrence of the same primary key.
    for (int index = 0; index < files.size(); index++) {
      if (deletions.get(index) == null) continue;
      var file = files.get(index);
      if (file.level() == 0 || file.minKey() == null || file.maxKey() == null) return false;
      for (int other = 0; other < files.size(); other++) {
        if (other == index) continue;
        var candidate = files.get(other);
        if (candidate.minKey() == null || candidate.maxKey() == null) return false;
        if (keys.compare(file.minKey(), candidate.maxKey()) <= 0
            && keys.compare(candidate.minKey(), file.maxKey()) <= 0) return false;
      }
    }
    return true;
  }

  private static boolean sameChainSchema(FileStoreTable first, FileStoreTable second) {
    return sameChainSchema(first.schema(), second.schema());
  }

  private static boolean sameChainSchema(TableSchema first, TableSchema second) {
    return first.logicalRowType().equals(second.logicalRowType())
        && first.partitionKeys().equals(second.partitionKeys())
        && first.primaryKeys().equals(second.primaryKeys());
  }

  static boolean requiresReleasedSplitRead(FileStoreTable table) {
    return releasedSplitReadReason(table) != null;
  }

  static String releasedSplitReadReason(FileStoreTable table) {
    if (table.coreOptions().queryAuthEnabled())
      return "Paimon query authorization uses the released split decoder for filters and masks";
    if (hasBlobColumns(table) && !readsBlobFilesNatively(table))
      return "Paimon uses the released BLOB decoder outside append Data Evolution tables";
    return PaimonCheckpointWriter.isPrivilegeProtected(table)
        ? "Paimon file-store privileges are enforced by the released split decoder"
        : null;
  }

  static boolean appliesReadDefaults(FileStoreTable table) {
    return false;
  }

  static boolean additiveOptionsMatch(TableSchema previous, TableSchema current) {
    return previous.options().equals(current.options());
  }

  static Predicate readPredicate(FileStoreTable table, Predicate filter) {
    return filter;
  }

  static VectorSchemaRoot readDefaults(
      FileStoreTable table, org.apache.flink.table.types.logical.RowType type) throws IOException {
    return null;
  }

  static boolean hasFieldDefault(DataField field) {
    return fieldDefault(field) != null;
  }

  static String fieldDefault(DataField field) {
    return field.defaultValue();
  }

  static boolean hasBlobColumns(FileStoreTable table) {
    return table.rowType().getFieldTypes().stream()
        .anyMatch(org.apache.paimon.types.BlobType::isBlobFileField);
  }

  static boolean readsBlobFilesNatively(FileStoreTable table) {
    var options = table.coreOptions();
    return table.primaryKeys().isEmpty()
        && options.dataEvolutionEnabled()
        && hasBlobColumns(table);
  }

  static UnaryOperator<VectorSchemaRoot> blobViewProjection(
      FileStoreTable table, TableRead read, Split split, RowType projection) throws IOException {
    return PaimonBlobViews.capture(table, read, split, projection);
  }

  static RecordReader<InternalRow> evolutionMetadataReader(TableRead read, DataSplit split)
      throws IOException {
    return ((DataEvolutionTableRead) read).reader(split);
  }

  static RoaringBitmap32 evolutionGroupIndex(RecordReader<?> reader)
      throws ReflectiveOperationException {
    Object fileReader = reader;
    if (reader instanceof DataEvolutionFileReader) {
      var readers =
          (RecordReader<?>[])
              PaimonFileSelection.field(DataEvolutionFileReader.class, reader, "readers");
      fileReader =
          java.util.Arrays.stream(readers)
              .filter(java.util.Objects::nonNull)
              .findFirst()
              .orElse(null);
      if (fileReader instanceof ForceSingleBatchReader) {
        fileReader =
            PaimonFileSelection.field(ForceSingleBatchReader.class, fileReader, "multiBatchReader");
      }
    }
    if (fileReader instanceof ApplyBitmapIndexRecordReader) {
      return PaimonFileSelection.indexBitmap((ApplyBitmapIndexRecordReader) fileReader);
    }
    if (fileReader instanceof EmptyFileRecordReader) return new RoaringBitmap32();
    if (!(fileReader instanceof DataFileRecordReader)) {
      throw new ReflectiveOperationException("Unknown Paimon Data Evolution file reader");
    }
    return PaimonFileSelection.field(DataFileRecordReader.class, fileReader, "reader") == null
        ? new RoaringBitmap32()
        : null;
  }

  static boolean isDataEvolutionRead(TableRead read) {
    return read.getClass() == DataEvolutionTableRead.class;
  }

  static Long firstRowId(DataFileMeta file) {
    return file.firstRowId();
  }

  static List<List<DataFileMeta>> evolutionGroups(DataSplit split) {
    var files = split.dataFiles();
    return files.stream().anyMatch(file -> file.firstRowId() == null)
        ? List.of()
        : DataEvolutionSplitRead.mergeRangesAndSort(files);
  }

  static boolean mergedEvolutionKeepsOffsets(FileStoreTable table, DataSplit split) {
    if (table.coreOptions().fileIndexReadEnabled()
        && split.dataFiles().stream()
            .anyMatch(file -> file.embeddedIndex() != null || !file.extraFiles().isEmpty()))
      return false;
    // The released reader pushes file predicates only for a single-file row group.
    // For merged groups it can skip an entire group through a file index.
    var groups = evolutionGroups(split);
    return !groups.isEmpty() && groups.stream().allMatch(group -> group.size() > 1);
  }

  static List<String> writtenColumns(DataFileMeta file) {
    return file.writeCols();
  }

  static boolean hasVectorColumns(FileStoreTable table) {
    return table.rowType().getFieldTypes().stream().anyMatch(VectorType.class::isInstance);
  }

  static boolean hasPrimaryKeyIndexes(CoreOptions options) {
    return options.primaryKeyVectorIndexEnabled()
        || options.primaryKeyFullTextIndexEnabled()
        || !options.primaryKeyBTreeIndexColumns().isEmpty()
        || !options.primaryKeyBitmapIndexColumns().isEmpty();
  }

  static org.apache.paimon.types.RowType checkpointFileType(FileStoreTable table) {
    return checkpointEncodingType(
        new RowType(
            BlobType.fieldsNotInBlobFile(
                table.rowType(), table.coreOptions().blobInlineField())));
  }

  static RowType checkpointEncodingType(RowType file) {
    return new RowType(
        file.getFields().stream()
            .map(
                field -> {
                  if (field.type() instanceof BlobType) {
                    return field.newType(
                        new VarBinaryType(field.type().isNullable(), VarBinaryType.MAX_LENGTH));
                  }
                  if (field.type() instanceof VectorType) {
                    var vector = (VectorType) field.type();
                    return field.newType(
                        new ArrayType(vector.isNullable(), vector.getElementType()));
                  }
                  return field;
                })
            .collect(java.util.stream.Collectors.toList()));
  }

  static FlinkRowData fileRowView(RowType file) {
    return rowView(file, java.util.Set.of(), false, true);
  }

  static org.apache.paimon.flink.FlinkRowData releasedRowView(
      FileStoreTable table, org.apache.paimon.types.RowType readType) {
    var fields = new java.util.HashSet<Integer>();
    for (int index = 0; index < readType.getFieldCount(); index++) {
      if (org.apache.paimon.types.BlobType.isBlobFileField(readType.getTypeAt(index))) {
        fields.add(index);
      }
    }
    return rowView(readType, fields, table.coreOptions().blobAsDescriptor(), false);
  }

  private static FlinkRowData rowView(
      RowType type, java.util.Set<Integer> blobs, boolean asDescriptor, boolean fileEncoding) {
    if (blobs.isEmpty()
        && type.getFieldTypes().stream()
            .noneMatch(field -> field instanceof BlobType || field instanceof VectorType)) {
      return new FlinkRowData(null);
    }
    return new org.apache.paimon.flink.FlinkRowDataWithBlob(null, blobs, asDescriptor) {
      @Override
      public byte[] getBinary(int position) {
        if (fileEncoding && type.getTypeAt(position) instanceof BlobType) {
          return Blob.serializeBlob(row.getBlob(position));
        }
        return super.getBinary(position);
      }

      @Override
      public ArrayData getArray(int position) {
        if (type.getTypeAt(position) instanceof VectorType) {
          // Paimon packs vectors differently from arrays in binary rows.
          return new FlinkArrayData(row.getVector(position)) {};
        }
        return super.getArray(position);
      }
    };
  }

  static void addReadFileMetadata(DataFileMeta file, java.util.Map<String, Object> descriptor) {
    descriptor.put("firstRowId", file.firstRowId());
    descriptor.put("writeCols", file.writeCols());
  }

  static boolean specialFileMetadata(DataFileMeta file) {
    return file.firstRowId() != null || file.writeCols() != null;
  }

  static String compactionFeatures(CoreOptions options) {
    if (options.rowTrackingEnabled()) return "row-tracking";
    if (options.dataEvolutionEnabled()) return "data-evolution";
    if (!CoreOptions.blobField(options.toConfiguration().toMap()).isEmpty()) return "blob-fields";
    if (options.primaryKeyVectorIndexEnabled()
        || options.primaryKeyFullTextIndexEnabled()
        || !options.primaryKeyBTreeIndexColumns().isEmpty()
        || !options.primaryKeyBitmapIndexColumns().isEmpty()
        || PaimonApiCompat.extraIndexes(options)) return "file-index";
    return null;
  }

  static long targetFileRows(CoreOptions options) {
    return options.targetFileRowNum();
  }

  static String changelogCompression(CoreOptions options) {
    return options.changelogFileCompression();
  }

  static String changelogFormat(CoreOptions options) {
    return options.changelogFileFormat();
  }

  static String externalPath(DataFilePathFactory paths, Path path) {
    return paths.isExternalPath() ? path.toString() : null;
  }

  static RollingFileWriter<InternalRow, DataFileMeta> rollingWriter(
      Supplier<? extends SingleFileWriter<InternalRow, DataFileMeta>> factory,
      long size,
      long rows,
      Runnable closed) {
    return new RollingFileWriterImpl<InternalRow, DataFileMeta>(factory, size, rows) {
      @Override
      protected void closeCurrentWriter() throws java.io.IOException {
        super.closeCurrentWriter();
        closed.run();
      }
    };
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
    return PaimonApiCompat.fileMeta(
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
        time,
        deletes,
        source,
        statsColumns,
        externalPath);
  }

  static PaimonFileStats fileStats(
      CoreOptions options, RowType type, int level, boolean changelog, List<String> keyNames) {
    String mode =
        changelog && options.changelogFileStatsMode() != null
            ? options.changelogFileStatsMode()
            : options.statsModePerLevel().getOrDefault(level, options.statsMode());
    var collectors =
        StatsCollectorFactories.createStatsFactories(mode, options, type.getFieldNames(), keyNames);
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
    var producer = SimpleStatsProducer.fromExtractor(extractor);
    return producer::extract;
  }

  static FieldAggregator fieldAggregator(
      DataType type, String field, String function, CoreOptions options) {
    return FieldAggregatorFactory.create(type, field, function, options);
  }
}
