package tech.streamfusion.compat;

import java.util.List;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.operators.coordination.OperatorCoordinator;
import org.apache.flink.streaming.api.operators.Output;
import org.apache.flink.streaming.api.operators.SourceOperator;
import org.apache.flink.streaming.api.operators.SourceOperatorFactory;
import org.apache.flink.streaming.api.operators.StreamOperator;
import org.apache.flink.streaming.api.operators.StreamOperatorParameters;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.io.DataInputStatus;
import org.apache.flink.streaming.runtime.streamrecord.LatencyMarker;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus;
import org.apache.flink.table.data.RowData;
import tech.streamfusion.planner.NativePlannerExtensions;

/** Keeps Flink's reader, coordinator, split serializers and source task at the perimeter. */
final class HandoffSourceFactory extends SourceOperatorFactory<RowData> {
  private final SourceOperatorFactory<?> stock;
  private final List<FlinkStreamOperator<?>> stages;
  private final Source<RowData, ?, ?> source;
  private final WatermarkStrategy<RowData> watermarks;
  private final boolean progressive;
  private final boolean adaptedCoordinator;

  static SourceOperatorFactory<?> of(
      SourceOperatorFactory<?> stock,
      List<FlinkStreamOperator<?>> stages,
      ClassLoader loader) {
    Source<RowData, ?, ?> source = field(stock, "source");
    var coordinatorSource = prepareSource(source, loader);
    return stages.isEmpty() && source == coordinatorSource
        ? stock
        : new HandoffSourceFactory(
            stock,
            stages,
            source,
            coordinatorSource,
            field(stock, "watermarkStrategy"),
            field(stock, "emitProgressiveWatermarks"));
  }

  private HandoffSourceFactory(
      SourceOperatorFactory<?> stock,
      List<FlinkStreamOperator<?>> stages,
      Source<RowData, ?, ?> source,
      Source<RowData, ?, ?> coordinatorSource,
      WatermarkStrategy<RowData> watermarks,
      boolean progressive) {
    super(coordinatorSource, watermarks, progressive, field(stock, "numCoordinatorWorkerThread"));
    this.stock = stock;
    this.stages = List.copyOf(stages);
    this.source = source;
    this.watermarks = watermarks;
    this.progressive = progressive;
    this.adaptedCoordinator = source != coordinatorSource;
    if (adaptedCoordinator) setCoordinatorListeningID(field(stock, "coordinatorListeningID"));
    setChainingStrategy(stock.getChainingStrategy());
  }

  private static Source<RowData, ?, ?> prepareSource(
      Source<RowData, ?, ?> source, ClassLoader loader) {
    var prepared = source;
    for (var extension : NativePlannerExtensions.load(loader).extensions())
      prepared = extension.prepareCheckpointHandoffSource(prepared);
    return prepared;
  }

  @Override
  public OperatorCoordinator.Provider getCoordinatorProvider(String name, OperatorID id) {
    return adaptedCoordinator
        ? super.getCoordinatorProvider(name, id)
        : stock.getCoordinatorProvider(name, id);
  }

  @Override
  @SuppressWarnings("unchecked")
  public <T extends StreamOperator<RowData>> T createStreamOperator(
      StreamOperatorParameters<RowData> parameters) {
    return (T) create(parameters, source);
  }

  private <S extends SourceSplit> SourceOperator<RowData, S> create(
      StreamOperatorParameters<RowData> p, Source<RowData, S, ?> delegate) {
    var task = p.getContainingTask();
    var id = p.getStreamConfig().getOperatorID();
    var dispatcher = p.getOperatorEventDispatcher();
    var gateway = dispatcher.getOperatorEventGateway(id);
    var taskManager = task.getEnvironment().getTaskManagerInfo();

    @SuppressWarnings("unchecked")
    Output<StreamRecord<RowData>> converted =
        HandoffOutput.bind(
            stages, task, p.getStreamConfig(), p.getProcessingTimeService(), p.getOutput());
    var operator =
        new SourceOperator<RowData, S>(
            delegate::createReader,
            gateway,
            delegate.getSplitSerializer(),
            watermarks,
            p.getProcessingTimeService(),
            taskManager.getConfiguration(),
            taskManager.getTaskManagerExternalAddress(),
            progressive,
            task.getCanEmitBatchOfRecords()) {
          private final DataOutput<RowData> ingress =
              new DataOutput<>() {
                @Override
                public void emitRecord(StreamRecord<RowData> record) {
                  getSourceMetricGroup().recordEmitted(record.getTimestamp());
                  converted.collect(record);
                }

                @Override
                public void emitWatermark(Watermark watermark) {
                  getSourceMetricGroup().watermarkEmitted(watermark.getTimestamp());
                  converted.emitWatermark(watermark);
                }

                @Override
                public void emitWatermarkStatus(WatermarkStatus status) {
                  converted.emitWatermarkStatus(status);
                }

                @Override
                public void emitLatencyMarker(LatencyMarker marker) {
                  converted.emitLatencyMarker(marker);
                }
              };

          @Override
          public DataInputStatus emitNext(DataOutput<RowData> output) throws Exception {
            var status = super.emitNext(ingress);
            if (status == DataInputStatus.END_OF_DATA || status == DataInputStatus.STOPPED)
              HandoffOutput.finish(stages);
            return status;
          }

          @Override
          public void open() throws Exception {
            HandoffOutput.open(stages);
            super.open();
          }

          @Override
          public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
            HandoffOutput.checkpoint(stages, checkpointId);
            super.prepareSnapshotPreBarrier(checkpointId);
          }

          @Override
          public void close() throws Exception {
            try {
              super.close();
            } finally {
              HandoffOutput.close(stages);
            }
          }
        };
    operator.setup(task, p.getStreamConfig(), p.getOutput());
    dispatcher.registerEventHandler(id, operator);
    return operator;
  }

  @SuppressWarnings("unchecked")
  private static <T> T field(SourceOperatorFactory<?> stock, String name) {
    try {
      var field = SourceOperatorFactory.class.getDeclaredField(name);
      field.setAccessible(true);
      return (T) field.get(stock);
    } catch (ReflectiveOperationException failure) {
      throw new IllegalStateException(
          "Cannot read Flink 1.18 source factory field " + name, failure);
    }
  }
}
