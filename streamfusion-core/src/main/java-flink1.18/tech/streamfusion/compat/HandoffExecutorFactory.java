package tech.streamfusion.compat;

import java.util.AbstractList;
import java.util.List;
import java.util.Set;
import org.apache.flink.api.dag.Pipeline;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.core.execution.JobStatusHook;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.table.delegation.Executor;
import org.apache.flink.table.delegation.ExecutorFactory;
import org.apache.flink.table.delegation.StreamExecutorFactory;
import org.apache.flink.table.planner.delegation.DefaultExecutor;
import org.apache.flink.util.StringUtils;

/** Submits the same stock graph that passed handoff validation in the SQL planner. */
public final class HandoffExecutorFactory implements StreamExecutorFactory {
  @Override
  public Executor create(Configuration configuration) {
    return create(StreamExecutionEnvironment.getExecutionEnvironment(configuration));
  }

  @Override
  public Executor create(StreamExecutionEnvironment environment) {
    return new HandoffExecutor(environment);
  }

  @Override
  public String factoryIdentifier() {
    return ExecutorFactory.DEFAULT_IDENTIFIER;
  }

  @Override
  public Set<ConfigOption<?>> requiredOptions() {
    return Set.of();
  }

  @Override
  public Set<ConfigOption<?>> optionalOptions() {
    return Set.of();
  }

  static boolean supports(Executor executor) {
    return executor instanceof HandoffExecutor;
  }

  static List<Transformation<?>> prepared(List<Transformation<?>> original, StreamGraph graph) {
    return new PreparedPlan(original, graph);
  }

  private static final class PreparedPlan extends AbstractList<Transformation<?>> {
    private final List<Transformation<?>> original;
    private final StreamGraph graph;

    PreparedPlan(List<Transformation<?>> original, StreamGraph graph) {
      this.original = original;
      this.graph = graph;
    }

    @Override
    public Transformation<?> get(int index) {
      return original.get(index);
    }

    @Override
    public int size() {
      return original.size();
    }
  }

  private static final class HandoffExecutor extends DefaultExecutor {
    HandoffExecutor(StreamExecutionEnvironment environment) {
      super(environment);
    }

    @Override
    public Pipeline createPipeline(
        List<Transformation<?>> transformations,
        ReadableConfig tableConfig,
        String defaultJobName,
        List<JobStatusHook> hooks) {
      if (!(transformations instanceof PreparedPlan))
        return super.createPipeline(transformations, tableConfig, defaultJobName, hooks);
      var graph = ((PreparedPlan) transformations).graph;
      graph.setJobName(
          getConfiguration()
              .getOptional(PipelineOptions.NAME)
              .orElse(
                  StringUtils.isNullOrWhitespaceOnly(defaultJobName)
                      ? "Flink Exec Table Job"
                      : defaultJobName));
      hooks.forEach(graph::registerJobStatusHook);
      return graph;
    }
  }
}
