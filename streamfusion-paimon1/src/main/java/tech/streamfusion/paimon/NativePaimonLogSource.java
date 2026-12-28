package tech.streamfusion.paimon;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.NativeAllocator;
import tech.streamfusion.operator.NativeResources;
import tech.streamfusion.operator.NativeSourceRecord;
import tech.streamfusion.operator.RowDataArrowConverter;
import tech.streamfusion.operator.TaskOffHeapMemory;
import tech.streamfusion.operator.WatermarkExpression;

/** Exposes Arrow at the log boundary while retaining Kafka offsets and hybrid source state. */
final class NativePaimonLogSource<S extends SourceSplit, C> implements Source<ArrowBatch, S, C> {
  private static final long serialVersionUID = 1L;

  private final Source<RowData, S, C> released;
  private final RowType rowType;
  private final int rowtime;
  private final WatermarkExpression watermark;

  NativePaimonLogSource(
      Source<RowData, S, C> released, RowType rowType, int rowtime, WatermarkExpression watermark) {
    this.released = released;
    this.rowType = rowType;
    this.rowtime = rowtime;
    this.watermark = watermark;
  }

  @Override
  public Boundedness getBoundedness() {
    return released.getBoundedness();
  }

  @Override
  public SplitEnumerator<S, C> createEnumerator(SplitEnumeratorContext<S> context)
      throws Exception {
    return released.createEnumerator(context);
  }

  @Override
  public SplitEnumerator<S, C> restoreEnumerator(SplitEnumeratorContext<S> context, C checkpoint)
      throws Exception {
    return released.restoreEnumerator(context, checkpoint);
  }

  @Override
  public SimpleVersionedSerializer<S> getSplitSerializer() {
    return released.getSplitSerializer();
  }

  @Override
  public SimpleVersionedSerializer<C> getEnumeratorCheckpointSerializer() {
    return released.getEnumeratorCheckpointSerializer();
  }

  @Override
  public SourceReader<ArrowBatch, S> createReader(SourceReaderContext context) throws Exception {
    TaskOffHeapMemory.initialize(context.getConfiguration());
    TaskOffHeapMemory.registerMetrics(context.metricGroup());
    return new Reader(released.createReader(context));
  }

  private final class Reader implements SourceReader<ArrowBatch, S> {
    private final SourceReader<RowData, S> delegate;
    private final WatermarkExpression.Evaluator evaluator =
        watermark == null ? null : watermark.open();
    private ReaderOutput<RowData> converted;

    Reader(SourceReader<RowData, S> delegate) {
      this.delegate = delegate;
    }

    @Override
    public InputStatus pollNext(ReaderOutput<ArrowBatch> output) throws Exception {
      if (converted == null) converted = new Output(output);
      return delegate.pollNext(converted);
    }

    @Override
    public void start() {
      delegate.start();
    }

    @Override
    public List<S> snapshotState(long checkpointId) {
      return delegate.snapshotState(checkpointId);
    }

    @Override
    public CompletableFuture<Void> isAvailable() {
      return delegate.isAvailable();
    }

    @Override
    public void addSplits(List<S> splits) {
      delegate.addSplits(splits);
    }

    @Override
    public void notifyNoMoreSplits() {
      delegate.notifyNoMoreSplits();
    }

    @Override
    public void handleSourceEvents(SourceEvent event) {
      delegate.handleSourceEvents(event);
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {
      delegate.notifyCheckpointComplete(checkpointId);
    }

    @Override
    public void notifyCheckpointAborted(long checkpointId) throws Exception {
      delegate.notifyCheckpointAborted(checkpointId);
    }

    @Override
    public void pauseOrResumeSplits(Collection<String> pause, Collection<String> resume) {
      delegate.pauseOrResumeSplits(pause, resume);
    }

    @Override
    public void close() throws Exception {
      NativeResources.closeAll(delegate, evaluator);
    }

    private class RowOutput implements SourceOutput<RowData> {
      private final SourceOutput<ArrowBatch> output;

      RowOutput(SourceOutput<ArrowBatch> output) {
        this.output = output;
      }

      @Override
      public void collect(RowData row) {
        collect(row, Long.MIN_VALUE);
      }

      @Override
      public void collect(RowData row, long timestamp) {
        var root = RowDataArrowConverter.write(List.of(row), rowType, NativeAllocator.SHARED, true);
        var record = NativeSourceRecord.fromRoot(root, 0, rowtime, evaluator);
        try {
          if (evaluator == null && timestamp != Long.MIN_VALUE) {
            output.collect(record.batch(), timestamp);
          } else {
            record.emit(output, ignored -> {});
          }
        } catch (RuntimeException | Error failure) {
          record.discardUnclaimed();
          throw failure;
        }
      }

      @Override
      public void emitWatermark(Watermark watermark) {
        output.emitWatermark(watermark);
      }

      @Override
      public void markIdle() {
        output.markIdle();
      }

      @Override
      public void markActive() {
        output.markActive();
      }
    }

    private final class Output extends RowOutput implements ReaderOutput<RowData> {
      private final ReaderOutput<ArrowBatch> output;

      Output(ReaderOutput<ArrowBatch> output) {
        super(output);
        this.output = output;
      }

      @Override
      public SourceOutput<RowData> createOutputForSplit(String split) {
        return new RowOutput(output.createOutputForSplit(split));
      }

      @Override
      public void releaseOutputForSplit(String split) {
        output.releaseOutputForSplit(split);
      }
    }
  }
}
