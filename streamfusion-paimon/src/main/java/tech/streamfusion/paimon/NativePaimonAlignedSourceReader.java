package tech.streamfusion.paimon;

import java.util.Map;
import java.util.Optional;
import org.apache.flink.api.connector.source.ExternallyInducedSourceReader;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.table.types.logical.RowType;
import org.apache.paimon.flink.source.FileStoreSourceSplit;
import org.apache.paimon.flink.source.align.CheckpointEvent;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.ReadBuilder;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.WatermarkExpression;

/** Uses the released aligned enumerator's checkpoint events to advance to the next splits. */
final class NativePaimonAlignedSourceReader extends NativePaimonSourceReader
    implements ExternallyInducedSourceReader<ArrowBatch, FileStoreSourceSplit> {
  private Long nextCheckpoint;

  NativePaimonAlignedSourceReader(
      FileStoreTable table,
      ReadBuilder read,
      SourceReaderContext context,
      int batchRows,
      int rowtimeIndex,
      WatermarkExpression watermarkExpression,
      boolean carryRowKinds,
      NativePaimonSource.ReadMode readMode,
      int[][] projectionPaths,
      RowType projectedType,
      Long limit) {
    super(
        table,
        read,
        context,
        batchRows,
        rowtimeIndex,
        watermarkExpression,
        carryRowKinds,
        readMode,
        projectionPaths,
        projectedType,
        limit);
  }

  @Override
  public void handleSourceEvents(SourceEvent event) {
    if (!(event instanceof CheckpointEvent)) {
      super.handleSourceEvents(event);
      return;
    }
    nextCheckpoint = ((CheckpointEvent) event).getCheckpointId();
    // The source can already be idle when the coordinator sends the checkpoint event.
    notifyReaderAvailable();
  }

  @Override
  protected void onSplitFinished(Map<String, PaimonSourceSplitState> finished) {
    // Split requests are gated by the aligned checkpoint event.
  }

  @Override
  public Optional<Long> shouldTriggerCheckpoint() {
    if (getNumberOfCurrentlyAssignedSplits() != 0 || nextCheckpoint == null)
      return Optional.empty();
    long checkpoint = nextCheckpoint;
    nextCheckpoint = null;
    context.sendSplitRequest();
    return Optional.of(checkpoint);
  }
}
