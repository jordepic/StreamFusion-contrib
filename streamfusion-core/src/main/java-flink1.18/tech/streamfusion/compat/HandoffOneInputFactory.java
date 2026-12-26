package tech.streamfusion.compat;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.operators.MailboxExecutor;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.operators.coordination.OperatorCoordinator;
import org.apache.flink.streaming.api.operators.AbstractStreamOperatorFactory;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.CoordinatedOperatorFactory;
import org.apache.flink.streaming.api.operators.InputSelectable;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.Output;
import org.apache.flink.streaming.api.operators.StreamOperator;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;
import org.apache.flink.streaming.api.operators.StreamOperatorParameters;
import org.apache.flink.streaming.api.operators.YieldingOperatorFactory;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.LatencyMarker;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.tasks.ProcessingTimeServiceAware;
import org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus;
import org.apache.flink.util.IOUtils;
import org.apache.flink.util.OutputTag;

/** Adds representation adapters to an unkeyed stock one-input operator without owning its state. */
@SuppressWarnings({"rawtypes", "unchecked"})
class HandoffOneInputFactory extends AbstractStreamOperatorFactory<Object>
    implements YieldingOperatorFactory<Object> {
  private final StreamOperatorFactory stock;
  private final List<FlinkStreamOperator<?>> inputStages;
  private final List<FlinkStreamOperator<?>> outputStages;

  static StreamOperatorFactory<?> of(
      StreamOperatorFactory<?> stock,
      List<FlinkStreamOperator<?>> input,
      List<FlinkStreamOperator<?>> output) {
    return stock instanceof CoordinatedOperatorFactory
        ? new Coordinated((CoordinatedOperatorFactory) stock, input, output)
        : new HandoffOneInputFactory(stock, input, output);
  }

  private HandoffOneInputFactory(
      StreamOperatorFactory<?> stock,
      List<FlinkStreamOperator<?>> input,
      List<FlinkStreamOperator<?>> output) {
    this.stock = stock;
    this.inputStages = List.copyOf(input);
    this.outputStages = List.copyOf(output);
    setChainingStrategy(stock.getChainingStrategy());
  }

  @Override
  public void setMailboxExecutor(MailboxExecutor mailbox) {
    if (stock instanceof YieldingOperatorFactory)
      ((YieldingOperatorFactory<?>) stock).setMailboxExecutor(mailbox);
  }

  @Override
  public <T extends StreamOperator<Object>> T createStreamOperator(
      StreamOperatorParameters<Object> p) {
    var task = p.getContainingTask();
    var config = p.getStreamConfig();
    var time = p.getProcessingTimeService();
    if (stock instanceof ProcessingTimeServiceAware)
      ((ProcessingTimeServiceAware) stock).setProcessingTimeService(time);

    var output = HandoffOutput.bind(outputStages, task, config, time, p.getOutput());
    var delegate =
        (OneInputStreamOperator)
            stock.createStreamOperator(
                new StreamOperatorParameters<>(
                    task, config, output, () -> time, p.getOperatorEventDispatcher()));
    var input = HandoffOutput.bind(inputStages, task, config, time, new InputOutput(delegate));
    var interfaces = new ArrayList<Class<?>>();
    interfaces.add(OneInputStreamOperator.class);
    interfaces.add(BoundedOneInput.class);
    if (delegate instanceof InputSelectable) interfaces.add(InputSelectable.class);
    return (T)
        Proxy.newProxyInstance(
            OneInputStreamOperator.class.getClassLoader(),
            interfaces.toArray(new Class<?>[0]),
            (proxy, method, args) -> {
              switch (method.getName()) {
                case "open":
                  HandoffOutput.open(outputStages);
                  delegate.open();
                  HandoffOutput.open(inputStages);
                  return null;
                case "prepareSnapshotPreBarrier":
                  long checkpointId = (Long) args[0];
                  HandoffOutput.checkpoint(inputStages, checkpointId);
                  delegate.prepareSnapshotPreBarrier(checkpointId);
                  HandoffOutput.checkpoint(outputStages, checkpointId);
                  return null;
                case "finish":
                  HandoffOutput.finish(inputStages);
                  delegate.finish();
                  HandoffOutput.finish(outputStages);
                  return null;
                case "endInput":
                  HandoffOutput.finish(inputStages);
                  if (delegate instanceof BoundedOneInput) ((BoundedOneInput) delegate).endInput();
                  return null;
                case "close":
                  IOUtils.closeAll(
                      () -> HandoffOutput.close(inputStages),
                      delegate::close,
                      () -> HandoffOutput.close(outputStages));
                  return null;
                case "setKeyContextElement1":
                  if (!inputStages.isEmpty()) return null;
                  break;
                case "processElement":
                  if (!inputStages.isEmpty()) {
                    input.collect((StreamRecord) args[0]);
                    return null;
                  }
                  break;
                default:
                  break;
              }
              try {
                return method.invoke(delegate, args);
              } catch (InvocationTargetException failure) {
                throw failure.getCause();
              }
            });
  }

  @Override
  public Class<? extends StreamOperator> getStreamOperatorClass(ClassLoader loader) {
    return stock.getStreamOperatorClass(loader);
  }

  private static final class Coordinated extends HandoffOneInputFactory
      implements CoordinatedOperatorFactory<Object> {
    private final CoordinatedOperatorFactory delegate;

    Coordinated(
        CoordinatedOperatorFactory stock,
        List<FlinkStreamOperator<?>> input,
        List<FlinkStreamOperator<?>> output) {
      super(stock, input, output);
      delegate = stock;
    }

    @Override
    public OperatorCoordinator.Provider getCoordinatorProvider(String name, OperatorID id) {
      return delegate.getCoordinatorProvider(name, id);
    }
  }

  private static final class InputOutput implements Output<StreamRecord> {
    private final OneInputStreamOperator input;

    InputOutput(OneInputStreamOperator input) {
      this.input = input;
    }

    @Override
    public void collect(StreamRecord record) {
      HandoffOutput.invoke(
          () -> {
            input.setKeyContextElement1(record);
            input.processElement(record);
          });
    }

    @Override
    public <X> void collect(OutputTag<X> tag, StreamRecord<X> record) {
      throw new IllegalStateException("A fused input transpose emitted a side output");
    }

    @Override
    public void emitWatermark(Watermark watermark) {
      HandoffOutput.invoke(() -> input.processWatermark(watermark));
    }

    @Override
    public void emitWatermarkStatus(WatermarkStatus status) {
      HandoffOutput.invoke(() -> input.processWatermarkStatus(status));
    }

    @Override
    public void emitLatencyMarker(LatencyMarker marker) {
      HandoffOutput.invoke(() -> input.processLatencyMarker(marker));
    }

    @Override
    public void close() {}
  }
}
