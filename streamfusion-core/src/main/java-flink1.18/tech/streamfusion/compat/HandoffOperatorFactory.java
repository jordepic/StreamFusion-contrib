package tech.streamfusion.compat;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.flink.api.common.operators.MailboxExecutor;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.operators.coordination.OperatorCoordinator;
import org.apache.flink.streaming.api.operators.AbstractStreamOperatorFactory;
import org.apache.flink.streaming.api.operators.BoundedMultiInput;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.CoordinatedOperatorFactory;
import org.apache.flink.streaming.api.operators.InputSelectable;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.Output;
import org.apache.flink.streaming.api.operators.StreamOperator;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;
import org.apache.flink.streaming.api.operators.StreamOperatorParameters;
import org.apache.flink.streaming.api.operators.TwoInputStreamOperator;
import org.apache.flink.streaming.api.operators.YieldingOperatorFactory;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.LatencyMarker;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.tasks.ProcessingTimeServiceAware;
import org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus;
import org.apache.flink.util.IOUtils;
import org.apache.flink.util.OutputTag;
import org.apache.flink.util.function.ThrowingConsumer;
import tech.streamfusion.operator.ArrowToRowDataOperator;

/** Adds representation adapters to a stock operator without owning its state. */
@SuppressWarnings({"rawtypes", "unchecked"})
class HandoffOperatorFactory extends AbstractStreamOperatorFactory<Object> {
  private final StreamOperatorFactory stock;
  private final List<List<FlinkStreamOperator<?>>> inputStages;
  private final TypeSerializer<?>[] rowSerializers;
  private final List<FlinkStreamOperator<?>> outputStages;

  static StreamOperatorFactory<?> of(
      StreamOperatorFactory<?> stock,
      ArrowToRowDataOperator[] input,
      TypeSerializer<?>[] rowSerializers,
      List<FlinkStreamOperator<?>> output) {
    var stages =
        Arrays.stream(input)
            .map(
                adapter ->
                    adapter == null
                        ? List.<FlinkStreamOperator<?>>of()
                        : List.<FlinkStreamOperator<?>>of(adapter))
            .collect(Collectors.toList());
    boolean yielding = stock instanceof YieldingOperatorFactory;
    if (stock instanceof CoordinatedOperatorFactory) {
      var coordinated = (CoordinatedOperatorFactory) stock;
      return yielding
          ? new CoordinatedYielding(coordinated, stages, rowSerializers, output)
          : new Coordinated(coordinated, stages, rowSerializers, output);
    }
    return yielding
        ? new Yielding(stock, stages, rowSerializers, output)
        : new HandoffOperatorFactory(stock, stages, rowSerializers, output);
  }

  private HandoffOperatorFactory(
      StreamOperatorFactory<?> stock,
      List<List<FlinkStreamOperator<?>>> input,
      TypeSerializer<?>[] rowSerializers,
      List<FlinkStreamOperator<?>> output) {
    this.stock = stock;
    this.inputStages = List.copyOf(input);
    this.rowSerializers = rowSerializers.clone();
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
        stock.createStreamOperator(
            new StreamOperatorParameters<>(
                task, config, output, () -> time, p.getOperatorEventDispatcher()));
    var inputs = new ArrayList<Output<StreamRecord>>();
    for (int index = 0; index < inputStages.size(); index++) {
      var stages = inputStages.get(index);
      // With reuse disabled Flink's original chained edge would copy the transpose output.
      var serializer =
          stages.isEmpty() || task.getEnvironment().getExecutionConfig().isObjectReuseEnabled()
              ? null
              : rowSerializers[index].duplicate();
      inputs.add(
          stages.isEmpty()
              ? null
              : HandoffOutput.bind(
                  stages,
                  task,
                  config,
                  time,
                  new InputOutput(rowInput(delegate, index), serializer)));
    }
    var allInputStages = inputStages.stream().flatMap(List::stream).collect(Collectors.toList());
    var interfaces = new ArrayList<Class<?>>();
    boolean oneInput = delegate instanceof OneInputStreamOperator;
    interfaces.add(oneInput ? OneInputStreamOperator.class : TwoInputStreamOperator.class);
    interfaces.add(oneInput ? BoundedOneInput.class : BoundedMultiInput.class);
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
                  HandoffOutput.open(allInputStages);
                  return null;
                case "prepareSnapshotPreBarrier":
                  long checkpointId = (Long) args[0];
                  HandoffOutput.checkpoint(allInputStages, checkpointId);
                  delegate.prepareSnapshotPreBarrier(checkpointId);
                  HandoffOutput.checkpoint(outputStages, checkpointId);
                  return null;
                case "finish":
                  HandoffOutput.finish(allInputStages);
                  delegate.finish();
                  HandoffOutput.finish(outputStages);
                  return null;
                case "endInput":
                  int port = oneInput ? 0 : (Integer) args[0] - 1;
                  HandoffOutput.finish(inputStages.get(port));
                  if (delegate instanceof BoundedOneInput) ((BoundedOneInput) delegate).endInput();
                  else if (delegate instanceof BoundedMultiInput)
                    ((BoundedMultiInput) delegate).endInput(port + 1);
                  return null;
                case "close":
                  IOUtils.closeAll(
                      () -> HandoffOutput.close(allInputStages),
                      delegate::close,
                      () -> HandoffOutput.close(outputStages));
                  return null;
                case "setKeyContextElement":
                case "setKeyContextElement1":
                  if (inputs.get(0) != null) return null;
                  break;
                case "setKeyContextElement2":
                  if (!oneInput && inputs.get(1) != null) return null;
                  break;
                case "processElement":
                case "processElement1":
                case "processElement2":
                  var adapter = inputs.get(method.getName().equals("processElement2") ? 1 : 0);
                  if (adapter != null) {
                    adapter.collect((StreamRecord) args[0]);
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

  private static ThrowingConsumer<StreamRecord, Exception> rowInput(
      StreamOperator operator, int port) {
    if (operator instanceof OneInputStreamOperator) {
      var input = (OneInputStreamOperator) operator;
      return record -> {
        input.setKeyContextElement1(record);
        input.processElement(record);
      };
    }
    var input = (TwoInputStreamOperator) operator;
    if (port == 0) {
      return record -> {
        input.setKeyContextElement1(record);
        input.processElement1(record);
      };
    }
    return record -> {
      input.setKeyContextElement2(record);
      input.processElement2(record);
    };
  }

  private static class Coordinated extends HandoffOperatorFactory
      implements CoordinatedOperatorFactory<Object> {
    private final CoordinatedOperatorFactory delegate;

    Coordinated(
        CoordinatedOperatorFactory stock,
        List<List<FlinkStreamOperator<?>>> input,
        TypeSerializer<?>[] rowSerializers,
        List<FlinkStreamOperator<?>> output) {
      super(stock, input, rowSerializers, output);
      delegate = stock;
    }

    @Override
    public OperatorCoordinator.Provider getCoordinatorProvider(String name, OperatorID id) {
      return delegate.getCoordinatorProvider(name, id);
    }
  }

  private static final class Yielding extends HandoffOperatorFactory
      implements YieldingOperatorFactory<Object> {
    Yielding(
        StreamOperatorFactory<?> stock,
        List<List<FlinkStreamOperator<?>>> input,
        TypeSerializer<?>[] rowSerializers,
        List<FlinkStreamOperator<?>> output) {
      super(stock, input, rowSerializers, output);
    }
  }

  private static final class CoordinatedYielding extends Coordinated
      implements YieldingOperatorFactory<Object> {
    CoordinatedYielding(
        CoordinatedOperatorFactory stock,
        List<List<FlinkStreamOperator<?>>> input,
        TypeSerializer<?>[] rowSerializers,
        List<FlinkStreamOperator<?>> output) {
      super(stock, input, rowSerializers, output);
    }
  }

  private static final class InputOutput implements Output<StreamRecord> {
    private final ThrowingConsumer<StreamRecord, Exception> input;
    private final TypeSerializer serializer;

    InputOutput(ThrowingConsumer<StreamRecord, Exception> input, TypeSerializer<?> serializer) {
      this.input = input;
      this.serializer = serializer;
    }

    @Override
    public void collect(StreamRecord record) {
      HandoffOutput.invoke(
          () ->
              input.accept(
                  serializer == null ? record : record.copy(serializer.copy(record.getValue()))));
    }

    @Override
    public <X> void collect(OutputTag<X> tag, StreamRecord<X> record) {
      throw new IllegalStateException("A fused input transpose emitted a side output");
    }

    @Override
    public void emitWatermark(Watermark watermark) {}

    @Override
    public void emitWatermarkStatus(WatermarkStatus status) {}

    @Override
    public void emitLatencyMarker(LatencyMarker marker) {}

    @Override
    public void close() {}
  }
}
