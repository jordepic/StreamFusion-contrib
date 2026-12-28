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
    if (reason == null) reason = NativePaimonSource.unsupportedTypeReason(table);
    if (reason == null && PaimonVersion.hasLogSink(released)) {
      var options = table.coreOptions();
      var format =
          org.apache.paimon.format.FileFormat.fromIdentifier(
              options.fileFormatString(), options.toConfiguration());
      if (!(format instanceof NativePaimonFileFormat)) {
        reason = "the released log writer did not resolve the native file encoder";
      } else {
        reason = ((NativePaimonFileFormat) format).nativeWriterFallbackReason(table.rowType());
      }
      if (reason == null) return PaimonVersion.checkpointLogWriter(table, released);
    }
    if (reason != null) {
      fallback.accept(reason);
      return released;
    }
    var original = (StoreSinkWrite.Provider) field(released, "storeSinkWriteProvider");
    var commitUser = (String) field(released, "initialCommitUser");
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

  static Object field(StreamOperatorFactory<?> factory, String name) {
    try {
      return NativePaimonMaintenance.field(factory.getClass(), name).get(factory);
    } catch (ReflectiveOperationException incompatible) {
      throw new IllegalArgumentException(
          "Cannot bind released Paimon writer field " + name, incompatible);
    }
  }
}
