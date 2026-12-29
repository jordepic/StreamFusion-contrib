package tech.streamfusion.paimon;

import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.operators.coordination.OperatorCoordinator;
import org.apache.flink.runtime.operators.coordination.OperatorEventGateway;
import org.apache.flink.streaming.api.operators.CoordinatedOperatorFactory;
import org.apache.flink.streaming.api.operators.StreamOperator;
import org.apache.flink.streaming.api.operators.StreamOperatorParameters;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.types.logical.RowType;
import org.apache.paimon.flink.FlinkConnectorOptions;
import org.apache.paimon.flink.LogicalTypeConversion;
import org.apache.paimon.flink.sink.Committable;
import org.apache.paimon.flink.sink.Committer;
import org.apache.paimon.flink.sink.CoordinatorCommittingRowDataStoreWriteOperator;
import org.apache.paimon.flink.sink.StoreSinkWrite;
import org.apache.paimon.flink.sink.TableWriteOperator;
import org.apache.paimon.flink.sink.coordinator.CommittingWriteOperatorCoordinator;
import org.apache.paimon.flink.sink.coordinator.SavepointTagger;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.table.FileStoreTable;
import tech.streamfusion.operator.BucketedArrowBatch;

/** Arrow ingestion with Paimon's checkpoint, watermark, and coordinator-commit lifecycle. */
public final class NativePaimonCoordinatorCommitOperator
    extends CoordinatorCommittingRowDataStoreWriteOperator {

  private final int partitionArity;
  private final RowType rowType;
  private final boolean checkpointRowEncoding;
  private final org.apache.paimon.table.sink.RowKeyExtractor checkpointKeys;

  NativePaimonCoordinatorCommitOperator(
      StreamOperatorParameters<Committable> parameters,
      FileStoreTable table,
      StoreSinkWrite.Provider provider,
      String commitUser,
      OperatorEventGateway gateway) {
    super(parameters, table, provider, commitUser, gateway, autoTagForSavepoint(table));
    partitionArity = table.partitionKeys().size();
    rowType = LogicalTypeConversion.toLogicalType(table.rowType());
    checkpointRowEncoding =
        Boolean.parseBoolean(table.options().get(NativePaimonFileFormat.CHECKPOINT_ROW_ENCODING));
    checkpointKeys = table.createRowKeyExtractor();
  }

  private static boolean autoTagForSavepoint(FileStoreTable table) {
    return table
        .coreOptions()
        .toConfiguration()
        .get(FlinkConnectorOptions.SINK_AUTO_TAG_FOR_SAVEPOINT);
  }

  @Override
  public void initializeState(org.apache.flink.runtime.state.StateInitializationContext context)
      throws Exception {
    tech.streamfusion.operator.NativeAllocator.initializeFor(this);
    super.initializeState(context);
    if (write instanceof NativeAppendSinkWrite
        && options.get(org.apache.paimon.flink.FlinkConnectorOptions.SINK_USE_MANAGED_MEMORY)) {
      ((NativeAppendSinkWrite) write)
          .managedMemory(
              getContainingTask().getEnvironment().getMemoryManager(),
              memoryPoolFactory.totalBufferSize());
    }
  }

  // Released Paimon fixes its lifecycle class's input to InternalRow. Erasing only this method
  // lets the Arrow-typed factory replace ingestion while inheriting the entire commit protocol.
  @Override
  @SuppressWarnings("rawtypes")
  public void processElement(StreamRecord element) throws Exception {
    Object input = element.getValue();
    if (input instanceof BucketedArrowBatch) {
      var batch = (BucketedArrowBatch) input;
      NativePaimonWriteOperator.writeAppendBundle(
          write, PaimonPartitions.fromBytes(batch.partition(), partitionArity), batch, rowType);
      return;
    }
    var row = (org.apache.paimon.data.InternalRow) input;
    if (checkpointRowEncoding) {
      write.write(row);
      return;
    }
    checkpointKeys.setRecord(row);
    try {
      var root =
          tech.streamfusion.operator.RowDataArrowConverter.write(
              java.util.List.of(new org.apache.paimon.flink.FlinkRowData(row)),
              rowType,
              tech.streamfusion.operator.NativeAllocator.SHARED,
              true);
      NativePaimonWriteOperator.writeAppendBundle(
          write, checkpointKeys.partition(), checkpointKeys.bucket(), root, rowType);
    } finally {
      checkpointKeys.setRecord(null);
    }
  }

  public static final class Factory extends TableWriteOperator.Factory<BucketedArrowBatch>
      implements CoordinatedOperatorFactory<Committable> {

    private final Committer.Factory<Committable, ManifestCommittable> committerFactory;
    private final CoordinatedOperatorFactory<?> released;

    public Factory(
        FileStoreTable table,
        StoreSinkWrite.Provider provider,
        String commitUser,
        Committer.Factory<Committable, ManifestCommittable> committerFactory) {
      this(table, provider, commitUser, committerFactory, null);
    }

    private Factory(
        FileStoreTable table,
        StoreSinkWrite.Provider provider,
        String commitUser,
        Committer.Factory<Committable, ManifestCommittable> committerFactory,
        CoordinatedOperatorFactory<?> released) {
      super(table, provider, commitUser);
      this.committerFactory = committerFactory;
      this.released = released;
    }

    static Factory forCheckpoint(
        FileStoreTable table,
        StoreSinkWrite.Provider provider,
        String commitUser,
        CoordinatedOperatorFactory<?> released) {
      return new Factory(table, provider, commitUser, null, released);
    }

    @Override
    public OperatorCoordinator.Provider getCoordinatorProvider(
        String operatorName, OperatorID operatorID) {
      if (released != null) return released.getCoordinatorProvider(operatorName, operatorID);
      FileStoreTable tagTable = table;
      SavepointTagger.Factory tagger =
          autoTagForSavepoint(tagTable)
              ? user ->
                  new SavepointTagger(
                      tagTable.snapshotManager(),
                      tagTable.tagManager(),
                      tagTable.store().newTagDeletion(),
                      tagTable.store().createTagCallbacks(tagTable),
                      tagTable.coreOptions().tagDefaultTimeRetained(),
                      user)
              : null;
      return new CommittingWriteOperatorCoordinator.Provider(
          operatorID, committerFactory, true, initialCommitUser, tagger);
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T extends StreamOperator<Committable>> T createStreamOperator(
        StreamOperatorParameters<Committable> parameters) {
      OperatorID id = parameters.getStreamConfig().getOperatorID();
      return (T)
          new NativePaimonCoordinatorCommitOperator(
              parameters,
              table,
              storeSinkWriteProvider,
              initialCommitUser,
              parameters.getOperatorEventDispatcher().getOperatorEventGateway(id));
    }

    @Override
    public Class<? extends StreamOperator> getStreamOperatorClass(ClassLoader classLoader) {
      return NativePaimonCoordinatorCommitOperator.class;
    }
  }
}
