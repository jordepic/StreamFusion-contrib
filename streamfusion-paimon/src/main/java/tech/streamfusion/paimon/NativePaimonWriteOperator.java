package tech.streamfusion.paimon;

import java.io.IOException;
import java.util.List;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.streaming.api.operators.StreamOperator;
import org.apache.flink.streaming.api.operators.StreamOperatorParameters;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.types.logical.RowType;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.flink.LogicalTypeConversion;
import org.apache.paimon.flink.sink.Committable;
import org.apache.paimon.flink.sink.NoopStoreSinkWriteState;
import org.apache.paimon.flink.sink.StoreSinkWrite;
import org.apache.paimon.flink.sink.StoreSinkWriteImpl;
import org.apache.paimon.flink.sink.StoreSinkWriteState;
import org.apache.paimon.flink.sink.TableWriteOperator;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import tech.streamfusion.operator.BucketedArrowBatch;

/**
 * Paimon's table write operator fed with routed Arrow batches instead of rows. Each batch already
 * belongs to one (partition, bucket). For an append table it enters Paimon's bundle write entry,
 * which hands it to the append writer for that bucket, and the file writer encodes the whole batch
 * natively; for a primary-key table it enters the native key-value sink write. State,
 * checkpointing, commit preparation, compaction, and the per-checkpoint refresh of writer options
 * (Paimon's {@code sink.writer-refresh-detectors}) stay Paimon's.
 */
public final class NativePaimonWriteOperator<IN> extends TableWriteOperator<IN> {

  private final int partitionArity;
  private final boolean stateless;
  private final boolean postpone;
  private final RowType rowType;
  private final boolean checkpointRowEncoding;

  private transient org.apache.paimon.table.sink.RowKeyExtractor checkpointKeys;

  private NativePaimonWriteOperator(
      StreamOperatorParameters<Committable> parameters,
      FileStoreTable table,
      StoreSinkWrite.Provider storeSinkWriteProvider,
      String initialCommitUser,
      boolean stateless) {
    super(parameters, table, storeSinkWriteProvider, initialCommitUser);
    this.partitionArity = table.partitionKeys().size();
    this.stateless = stateless;
    this.postpone = table.bucketMode() == BucketMode.POSTPONE_MODE;
    this.rowType = LogicalTypeConversion.toLogicalType(table.rowType());
    this.checkpointRowEncoding =
        Boolean.parseBoolean(table.options().get(NativePaimonFileFormat.CHECKPOINT_ROW_ENCODING));
  }

  @Override
  public void initializeState(StateInitializationContext context) throws Exception {
    tech.streamfusion.operator.NativeAllocator.initializeFor(this);
    super.initializeState(context);
    if (options.get(org.apache.paimon.flink.FlinkConnectorOptions.SINK_USE_MANAGED_MEMORY)) {
      var manager = getContainingTask().getEnvironment().getMemoryManager();
      long budget = memoryPoolFactory.totalBufferSize();
      if (write instanceof NativeKeyValueSinkWrite) {
        ((NativeKeyValueSinkWrite) write).managedMemory(manager, budget);
      } else if (write instanceof NativeAppendSinkWrite) {
        ((NativeAppendSinkWrite) write).managedMemory(manager, budget);
      }
    }
  }

  @Override
  protected StoreSinkWriteState createState(
      int subtaskId,
      StateInitializationContext context,
      StoreSinkWriteState.StateValueFilter stateFilter)
      throws Exception {
    return stateless
        ? new NoopStoreSinkWriteState(subtaskId)
        : super.createState(subtaskId, context, stateFilter);
  }

  @Override
  protected String getCommitUser(StateInitializationContext context) throws Exception {
    if (stateless) {
      return commitUser == null ? initialCommitUser : commitUser;
    }
    return super.getCommitUser(context);
  }

  @Override
  public void processElement(StreamRecord<IN> element) throws Exception {
    Object input = element.getValue();
    if (input instanceof BucketedArrowBatch) {
      var batch = (BucketedArrowBatch) input;
      writeBatch(
          PaimonPartitions.fromBytes(batch.partition(), partitionArity),
          batch.bucket(),
          batch.root());
      return;
    }
    org.apache.paimon.data.InternalRow row;
    Integer assigned = null;
    if (input instanceof org.apache.flink.api.java.tuple.Tuple2) {
      var routed = (org.apache.flink.api.java.tuple.Tuple2<?, ?>) input;
      row = (org.apache.paimon.data.InternalRow) routed.f0;
      assigned = (Integer) routed.f1;
    } else {
      row = (org.apache.paimon.data.InternalRow) input;
    }
    if (checkpointRowEncoding) {
      if (assigned == null) write.write(row);
      else write.write(row, assigned);
      return;
    }
    if (checkpointKeys == null) checkpointKeys = table.createRowKeyExtractor();
    checkpointKeys.setRecord(row);
    try {
      var partition = checkpointKeys.partition().copy();
      int bucket = assigned == null ? checkpointKeys.bucket() : assigned;
      var root =
          tech.streamfusion.operator.RowDataArrowConverter.write(
              List.of(new org.apache.paimon.flink.FlinkRowData(row)),
              rowType,
              tech.streamfusion.operator.NativeAllocator.SHARED,
              true);
      writeBatch(partition, bucket, root);
    } finally {
      checkpointKeys.setRecord(null);
    }
  }

  private void writeBatch(BinaryRow partition, int bucket, VectorSchemaRoot root) throws Exception {
    if (write instanceof NativeKeyValueSinkWrite) {
      ((NativeKeyValueSinkWrite) write)
          .writeBundle(partition, postpone ? BucketMode.POSTPONE_BUCKET : bucket, root);
      return;
    }
    writeAppendBundle(write, partition, bucket, root, rowType);
  }

  static void writeAppendBundle(
      StoreSinkWrite write, BinaryRow partition, BucketedArrowBatch batch, RowType rowType)
      throws Exception {
    writeAppendBundle(write, partition, batch.bucket(), batch.root(), rowType);
  }

  static void writeAppendBundle(
      StoreSinkWrite write,
      BinaryRow partition,
      int bucket,
      VectorSchemaRoot batch,
      RowType rowType)
      throws Exception {
    VectorSchemaRoot payload = appendPayload(batch);
    if (write instanceof NativeAppendSinkWrite) {
      ((NativeAppendSinkWrite) write).writeBundle(partition, bucket, payload);
      return;
    }
    try (VectorSchemaRoot root = payload) {
      ((StoreSinkWriteImpl) write)
          .getWrite()
          .writeBundle(partition, bucket, new ArrowBatchBundle(root, rowType));
    }
  }

  @Override
  protected List<Committable> prepareCommit(boolean waitCompaction, long checkpointId)
      throws IOException {
    List<Committable> committables = super.prepareCommit(waitCompaction, checkpointId);
    tryRefreshWrite();
    return committables;
  }

  private static VectorSchemaRoot appendPayload(VectorSchemaRoot root) {
    var kinds =
        (org.apache.arrow.vector.TinyIntVector)
            root.getVector(tech.streamfusion.operator.RowDataArrowConverter.ROW_KIND_COLUMN);
    if (kinds == null) return root;
    try {
      for (int row = 0; row < root.getRowCount(); row++) {
        if (kinds.get(row) != org.apache.flink.types.RowKind.INSERT.toByteValue()) {
          throw new IllegalStateException(
              "Append only writer can not accept row with RowKind "
                  + org.apache.flink.types.RowKind.fromByteValue(kinds.get(row)));
        }
      }
      var payload = root.removeVector(root.getFieldVectors().indexOf(kinds));
      kinds.close();
      return payload;
    } catch (RuntimeException | Error failure) {
      try {
        root.close();
      } catch (RuntimeException | Error closing) {
        failure.addSuppressed(closing);
      }
      throw failure;
    }
  }

  /**
   * Operator factory installed by the native Paimon sinks in place of Paimon's row-fed one. A
   * bucket-unaware writer never conflicts with another, so like Paimon's own it keeps no state.
   */
  static org.apache.flink.streaming.api.operators.StreamOperatorFactory<?> checkpointFactory(
      FileStoreTable table,
      StoreSinkWrite.Provider provider,
      String commitUser,
      boolean stateless,
      boolean coordinated) {
    if (coordinated) {
      return new TableWriteOperator.CoordinatedFactory<Object>(table, provider, commitUser) {
        @Override
        @SuppressWarnings("unchecked")
        public <T extends TableWriteOperator<Object>> T createStreamOperatorImpl(
            StreamOperatorParameters<Committable> parameters) {
          return (T)
              new NativePaimonWriteOperator<Object>(
                  parameters, table, provider, commitUser, stateless);
        }

        @Override
        public Class<? extends StreamOperator> getStreamOperatorClass(ClassLoader loader) {
          return NativePaimonWriteOperator.class;
        }
      };
    }
    return new TableWriteOperator.Factory<Object>(table, provider, commitUser) {
      @Override
      @SuppressWarnings("unchecked")
      public <T extends StreamOperator<Committable>> T createStreamOperator(
          StreamOperatorParameters<Committable> parameters) {
        return (T)
            new NativePaimonWriteOperator<Object>(
                parameters, table, provider, commitUser, stateless);
      }

      @Override
      public Class<? extends StreamOperator> getStreamOperatorClass(ClassLoader loader) {
        return NativePaimonWriteOperator.class;
      }
    };
  }

  public static final class Factory extends TableWriteOperator.Factory<BucketedArrowBatch> {
    private final boolean stateless;

    public Factory(
        FileStoreTable table,
        StoreSinkWrite.Provider storeSinkWriteProvider,
        String initialCommitUser,
        boolean stateless) {
      super(table, storeSinkWriteProvider, initialCommitUser);
      this.stateless = stateless;
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T extends StreamOperator<Committable>> T createStreamOperator(
        StreamOperatorParameters<Committable> parameters) {
      return (T)
          new NativePaimonWriteOperator<BucketedArrowBatch>(
              parameters, table, storeSinkWriteProvider, initialCommitUser, stateless);
    }

    @Override
    public Class<? extends StreamOperator> getStreamOperatorClass(ClassLoader classLoader) {
      return NativePaimonWriteOperator.class;
    }
  }

  public static final class CoordinatedFactory
      extends TableWriteOperator.CoordinatedFactory<BucketedArrowBatch> {

    public CoordinatedFactory(
        FileStoreTable table,
        StoreSinkWrite.Provider storeSinkWriteProvider,
        String initialCommitUser) {
      super(table, storeSinkWriteProvider, initialCommitUser);
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T extends TableWriteOperator<BucketedArrowBatch>> T createStreamOperatorImpl(
        StreamOperatorParameters<Committable> parameters) {
      return (T)
          new NativePaimonWriteOperator<BucketedArrowBatch>(
              parameters, table, storeSinkWriteProvider, initialCommitUser, false);
    }

    @Override
    public Class<? extends StreamOperator> getStreamOperatorClass(ClassLoader classLoader) {
      return NativePaimonWriteOperator.class;
    }
  }
}
