package tech.streamfusion.paimon;

import org.apache.flink.streaming.api.operators.CoordinatedOperatorFactory;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;
import org.apache.paimon.flink.sink.DynamicBucketRowWriteOperator;
import org.apache.paimon.flink.sink.RowDataStoreWriteOperator;
import org.apache.paimon.flink.sink.StoreSinkWrite;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;

/**
 * Keeps the captured partition assignment, write state and committables at the original vertices.
 */
public final class PaimonCheckpointWriter {
  private PaimonCheckpointWriter() {}

  public static StreamOperatorFactory<?> adapt(
      StreamOperatorFactory<?> released,
      java.util.function.Function<FileStoreTable, String> tableFallback,
      java.util.function.Consumer<String> fallback) {
    var maintenance = NativePaimonMaintenance.replacement(released, true);
    if (maintenance != released) return maintenance;
    var type = released.getClass();
    String owner = type.getEnclosingClass() == null ? "" : type.getEnclosingClass().getName();
    String factory = type.getSimpleName();
    boolean stateless =
        type.getName().equals("org.apache.paimon.flink.sink.FlinkWriteSink$1")
            || type.getName().equals("org.apache.paimon.flink.sink.RowUnawareBucketSink$1");
    boolean coordinatorCommit =
        type.getName()
            .equals("org.apache.paimon.flink.sink.RowAppendTableSink$CoordinatorCommittingFactory");
    boolean ordinary =
        (owner.equals(RowDataStoreWriteOperator.class.getName())
                || owner.equals(DynamicBucketRowWriteOperator.class.getName()))
            && (factory.equals("Factory") || factory.equals("CoordinatedFactory"));
    if (!ordinary && !stateless && !coordinatorCommit) return released;
    var table = (FileStoreTable) field(released, "table");
    if (stateless
        && table.bucketMode() != BucketMode.BUCKET_UNAWARE
        && !PaimonVersion.isPostpone(table)) {
      fallback.accept("the released stateless Paimon writer has an unsupported bucket mode");
      return released;
    }
    String reason = tableFallback.apply(table);
    if (reason == null) reason = NativePaimonSource.checkpointUnsupportedTypeReason(table);
    var options = table.coreOptions();
    boolean releasedRowWriter =
        (!table.primaryKeys().isEmpty() && isPrivilegeProtected(table))
            || (options.bucket() == -1 && table.schema().crossPartitionUpdate())
            || !new org.apache.paimon.fileindex.FileIndexOptions(options).isEmpty()
            || PaimonVersion.hasPrimaryKeyIndexes(options)
            || PaimonVersion.hasBlobColumns(table)
            || PaimonVersion.hasVectorColumns(table)
            || lookupDeletes(options)
            || options.dataFileThinMode()
            || options.toConfiguration().get(org.apache.paimon.CoreOptions.WRITE_BUFFER_FOR_APPEND)
            || !options.fileFormatPerLevel().isEmpty();
    boolean log = PaimonVersion.hasLogSink(released);
    String changelogFormat = PaimonVersion.changelogFormat(options);
    if (reason == null && (log || releasedRowWriter || changelogFormat != null)) {
      reason = encodingFallback(table, options.fileFormatString(), options.fileCompression());
      for (var entry : options.fileFormatPerLevel().entrySet()) {
        if (reason != null) break;
        String compression =
            options
                .fileCompressionPerLevel()
                .getOrDefault(entry.getKey(), options.fileCompression());
        reason = encodingFallback(table, entry.getValue(), compression);
      }
      if (reason == null && changelogFormat != null) {
        String compression = PaimonVersion.changelogCompression(options);
        if (compression == null) {
          compression =
              options.fileCompressionPerLevel().getOrDefault(0, options.fileCompression());
        }
        reason = encodingFallback(table, changelogFormat, compression);
      }
      if (reason == null && log) return PaimonVersion.checkpointLogWriter(table, released);
    }
    if (reason != null) {
      fallback.accept(reason);
      return released;
    }
    var original = (StoreSinkWrite.Provider) field(released, "storeSinkWriteProvider");
    var commitUser = (String) field(released, "initialCommitUser");
    if (releasedRowWriter) {
      // Paimon still checks permissions, builds per-file indexes and owns the checkpoint protocol.
      var encoding =
          table.copy(java.util.Map.of(NativePaimonFileFormat.CHECKPOINT_ROW_ENCODING, "true"));
      if (coordinatorCommit) {
        return PaimonVersion.checkpointCoordinatorWriter(encoding, original, commitUser, released);
      }
      return NativePaimonWriteOperator.checkpointFactory(
          encoding,
          original,
          commitUser,
          stateless,
          released instanceof CoordinatedOperatorFactory);
    }
    StoreSinkWrite.Provider writer =
        table.primaryKeys().isEmpty()
            ? NativeAppendSinkWrite.provider(original)
            : (actual, user, state, io, memory, metrics) ->
                PaimonVersion.checkpointKeyValueWrite(
                    actual,
                    original.provide(actual, user, state, io, memory, metrics),
                    state,
                    user);
    if (coordinatorCommit)
      return PaimonVersion.checkpointCoordinatorWriter(table, writer, commitUser, released);
    return NativePaimonWriteOperator.checkpointFactory(
        table, writer, commitUser, stateless, released instanceof CoordinatedOperatorFactory);
  }

  private static String encodingFallback(
      FileStoreTable table, String identifier, String compression) {
    if (!PaimonCodecs.available(identifier)) {
      return "the released writer uses an unsupported native file format " + identifier;
    }
    var format =
        org.apache.paimon.format.FileFormat.fromIdentifier(
            identifier, table.coreOptions().toConfiguration());
    if (!(format instanceof NativePaimonFileFormat)) {
      return "the released writer did not resolve the native " + identifier + " file encoder";
    }
    return ((NativePaimonFileFormat) format)
        .nativeWriterFallbackReason(PaimonVersion.checkpointFileType(table), compression);
  }

  static boolean isPrivilegeProtected(FileStoreTable table) {
    return table
        .store()
        .getClass()
        .getName()
        .equals("org.apache.paimon.privilege.PrivilegedFileStore");
  }

  static boolean lookupDeletes(org.apache.paimon.CoreOptions options) {
    return options.mergeEngine() == org.apache.paimon.CoreOptions.MergeEngine.PARTIAL_UPDATE
        && options.changelogProducer() == org.apache.paimon.CoreOptions.ChangelogProducer.LOOKUP
        && options
            .toConfiguration()
            .get(org.apache.paimon.CoreOptions.PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE);
  }

  static Object field(StreamOperatorFactory<?> factory, String name) {
    try {
      return NativePaimonMaintenance.field(factory.getClass(), name).get(factory);
    } catch (ReflectiveOperationException incompatible) {
      throw new IllegalArgumentException(
          "Cannot bind released Paimon writer field " + name, incompatible);
    }
  }
}
