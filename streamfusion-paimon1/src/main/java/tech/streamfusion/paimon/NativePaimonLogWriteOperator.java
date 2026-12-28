package tech.streamfusion.paimon;

import java.util.Map;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.streaming.api.operators.StreamOperator;
import org.apache.flink.streaming.api.operators.StreamOperatorParameters;
import org.apache.paimon.flink.sink.Committable;
import org.apache.paimon.flink.sink.LogSinkFunction;
import org.apache.paimon.flink.sink.RowDataStoreWriteOperator;
import org.apache.paimon.flink.sink.StoreSinkWrite;
import org.apache.paimon.table.FileStoreTable;
import tech.streamfusion.operator.NativeAllocator;

/** The released log writer, with native encoding for the data files it commits. */
final class NativePaimonLogWriteOperator extends RowDataStoreWriteOperator {
  private NativePaimonLogWriteOperator(
      StreamOperatorParameters<Committable> parameters,
      FileStoreTable table,
      LogSinkFunction log,
      StoreSinkWrite.Provider writer,
      String commitUser) {
    super(parameters, table, log, writer, commitUser);
  }

  @Override
  public void initializeState(StateInitializationContext context) throws Exception {
    NativeAllocator.initializeFor(this);
    super.initializeState(context);
  }

  static final class Factory extends RowDataStoreWriteOperator.Factory {
    private final LogSinkFunction log;

    Factory(
        FileStoreTable table, LogSinkFunction log, StoreSinkWrite.Provider writer, String user) {
      super(
          table,
          log,
          (actual, commitUser, state, io, memory, metrics) ->
              writer.provide(
                  actual.copy(Map.of(NativePaimonFileFormat.CHECKPOINT_ROW_ENCODING, "true")),
                  commitUser,
                  state,
                  io,
                  memory,
                  metrics),
          user);
      this.log = log;
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T extends StreamOperator<Committable>> T createStreamOperator(
        StreamOperatorParameters<Committable> parameters) {
      return (T)
          new NativePaimonLogWriteOperator(
              parameters, table, log, storeSinkWriteProvider, initialCommitUser);
    }

    @Override
    @SuppressWarnings("rawtypes")
    public Class<? extends StreamOperator> getStreamOperatorClass(ClassLoader loader) {
      return NativePaimonLogWriteOperator.class;
    }
  }
}
