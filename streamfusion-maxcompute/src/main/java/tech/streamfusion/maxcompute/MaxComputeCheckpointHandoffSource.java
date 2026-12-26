package tech.streamfusion.maxcompute;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.concurrent.Callable;
import java.util.concurrent.Semaphore;
import java.util.function.BiConsumer;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.odps.source.ContinuousOdpsSource;
import org.apache.flink.odps.source.enumerator.ContinuousOdpsSplitEnumState;
import org.apache.flink.odps.source.split.OdpsSourceSplit;
import org.apache.flink.table.data.RowData;

/** Serializes the released periodic and reader-triggered discovery until their results are applied. */
public final class MaxComputeCheckpointHandoffSource
    implements Source<RowData, OdpsSourceSplit, ContinuousOdpsSplitEnumState> {
  private static final long serialVersionUID = 1L;
  private final ContinuousOdpsSource stock;

  public MaxComputeCheckpointHandoffSource(ContinuousOdpsSource stock) {
    this.stock = stock;
  }

  @Override
  public Boundedness getBoundedness() {
    return stock.getBoundedness();
  }

  @Override
  public SourceReader<RowData, OdpsSourceSplit> createReader(
      SourceReaderContext context) {
    return stock.createReader(context);
  }

  @Override
  public SplitEnumerator<OdpsSourceSplit, ContinuousOdpsSplitEnumState>
      createEnumerator(SplitEnumeratorContext<OdpsSourceSplit> context) {
    return stock.createEnumerator(serializeDiscovery(context));
  }

  @Override
  public SplitEnumerator<OdpsSourceSplit, ContinuousOdpsSplitEnumState>
      restoreEnumerator(
          SplitEnumeratorContext<OdpsSourceSplit> context, ContinuousOdpsSplitEnumState checkpoint) {
    return stock.restoreEnumerator(serializeDiscovery(context), checkpoint);
  }

  @Override
  public SimpleVersionedSerializer<OdpsSourceSplit> getSplitSerializer() {
    return stock.getSplitSerializer();
  }

  @Override
  public SimpleVersionedSerializer<ContinuousOdpsSplitEnumState>
      getEnumeratorCheckpointSerializer() {
    return stock.getEnumeratorCheckpointSerializer();
  }

  @SuppressWarnings("unchecked")
  static SplitEnumeratorContext<OdpsSourceSplit> serializeDiscovery(
      SplitEnumeratorContext<OdpsSourceSplit> context) {
    var pending = new Semaphore(1, true);
    return (SplitEnumeratorContext<OdpsSourceSplit>)
        Proxy.newProxyInstance(
            SplitEnumeratorContext.class.getClassLoader(),
            new Class<?>[] {SplitEnumeratorContext.class},
            (proxy, method, args) -> {
              if (method.getName().equals("callAsync")) {
                var discovery = (Callable<Object>) args[0];
                var handler = (BiConsumer<Object, Throwable>) args[1];
                args[0] =
                    (Callable<Result>)
                        () -> {
                          pending.acquire();
                          try {
                            return new Result(discovery.call(), null);
                          } catch (Throwable failure) {
                            return new Result(null, failure);
                          }
                        };
                args[1] =
                    (BiConsumer<Result, Throwable>)
                        (result, failure) -> {
                          if (result == null) {
                            handler.accept(null, failure);
                            return;
                          }
                          try {
                            handler.accept(result.value, result.failure);
                          } finally {
                            // The released handler advances nextSnapshotId on the coordinator.
                            pending.release();
                          }
                        };
              }
              try {
                return method.invoke(context, args);
              } catch (InvocationTargetException failure) {
                throw failure.getCause();
              }
            });
  }

  private static final class Result {
    final Object value;
    final Throwable failure;

    Result(Object value, Throwable failure) {
      this.value = value;
      this.failure = failure;
    }
  }
}
