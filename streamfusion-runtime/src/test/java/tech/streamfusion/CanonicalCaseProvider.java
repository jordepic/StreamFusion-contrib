package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.ArgumentsProvider;

public final class CanonicalCaseProvider implements ArgumentsProvider {
  static final String STOCK_CHECKPOINT = "streamfusion.test.stockRocksDBCheckpoint";
  static final String FULL_CHECKPOINT = "streamfusion.test.stockRocksDBFullCheckpoint";

  @Override
  public Stream<? extends Arguments> provideArguments(ExtensionContext context) throws Exception {
    var method = context.getRequiredTestMethod();
    if (Boolean.getBoolean(STOCK_CHECKPOINT)) {
      var cases = all(context.getRequiredTestClass(), method);
      var indices = stockIndices(cases, method);
      if (indices.isEmpty()) {
        throw new IllegalArgumentException("No stock RocksDB continuation case for " + method);
      }
      return indices.stream().map(cases::get);
    }
    return selected(
        context.getRequiredTestClass(), method, System.getProperty("sf.canonical.coverage", "full"))
        .stream();
  }

  static List<Integer> stockIndices(List<Arguments> cases, Method method) {
    var selection = method.getAnnotation(CanonicalCases.class);
    int[] recovery = selection.recoveryAxes();
    int[] continuation = selection.stockContinuationAxes();
    if (recovery.length == 0 && continuation.length == 0) return List.of();
    if ((recovery.length != 0 && recovery.length != 3)
        || (continuation.length != 0 && (continuation.length != 2 || recovery.length != 0)))
      throw new IllegalArgumentException("Invalid stock continuation axes for " + method);
    int engine = recovery.length == 3 ? recovery[1] : continuation[0];
    int backend = recovery.length == 3 ? recovery[2] : continuation[1];
    return IntStream.range(0, cases.size())
        .filter(
            index -> {
              var arguments = cases.get(index).get();
              return "rocksdb".equals(arguments[backend])
                  && Boolean.FALSE.equals(arguments[engine])
                  && (recovery.length == 0
                      || CanonicalJobRunner.canRestoreStockCheckpoint(arguments[recovery[0]]));
            })
        .boxed()
        .collect(Collectors.toList());
  }

  static final class CheckpointEvidence implements BeforeEachCallback, AfterEachCallback {
    private static final ThreadLocal<Boolean> VERIFIED = new ThreadLocal<>();

    @Override
    public void beforeEach(ExtensionContext context) {
      if (Boolean.getBoolean(STOCK_CHECKPOINT)) VERIFIED.set(false);
    }

    static void verified() {
      if (VERIFIED.get() != null) VERIFIED.set(true);
    }

    @Override
    public void afterEach(ExtensionContext context) {
      var verified = VERIFIED.get();
      VERIFIED.remove();
      if (verified != null && context.getExecutionException().isEmpty()) {
        assertTrue(verified, "The selected invocation did not verify a stock RocksDB checkpoint");
        System.out.println("Verified stock RocksDB checkpoint with graph parity");
      }
    }
  }

  static List<Arguments> selected(Class<?> type, Method test, String coverage) throws Exception {
    if (!coverage.equals("full") && !coverage.equals("representative"))
      throw new IllegalArgumentException("Unknown canonical coverage: " + coverage);
    var cases = all(type, test);
    if (coverage.equals("full")) return cases;
    return representatives(cases, test.getAnnotation(CanonicalCases.class).recoveryAxes());
  }

  static List<Arguments> representatives(List<Arguments> cases, int[] recoveryAxes) {
    var ordered = new ArrayList<>(cases);
    ordered.sort(
        (left, right) -> {
          for (int index = 0; index < left.get().length; index++) {
            int compared = token(left.get()[index]).compareTo(token(right.get()[index]));
            if (compared != 0) return compared;
          }
          return 0;
        });
    return CanonicalTestMatrix.representatives(ordered, recoveryAxes);
  }

  private static String token(Object value) {
    if (value == null) return "";
    if (value instanceof Enum<?>)
      return value.getClass().getName() + ":" + ((Enum<?>) value).name();
    if (value instanceof String || value instanceof Number || value instanceof Boolean)
      return value.getClass().getName() + ":" + value;
    throw new IllegalArgumentException(
        "Canonical matrix arguments need stable scalar identities: " + value.getClass());
  }

  static List<Arguments> all(Class<?> type, Method test) throws Exception {
    var source = test.getAnnotation(CanonicalCases.class);
    if (source == null) throw new IllegalArgumentException("Missing canonical provider: " + test);
    var result = new ArrayList<Arguments>();
    for (String name : source.value()) {
      var provider = provider(type, name);
      if (!Modifier.isStatic(provider.getModifiers()) || provider.getParameterCount() != 0)
        throw new IllegalArgumentException("Canonical providers must be static and parameterless");
      provider.setAccessible(true);
      try (var stream = (Stream<?>) provider.invoke(null)) {
        for (Object entry : stream.collect(Collectors.toList())) {
          if (entry instanceof Arguments) result.add((Arguments) entry);
          else if (test.getParameterCount() == 1) result.add(Arguments.of(entry));
          else if (entry instanceof Object[]) result.add(Arguments.of((Object[]) entry));
          else throw new IllegalArgumentException("Unsupported canonical arguments: " + provider);
        }
      }
    }
    if (result.isEmpty()) throw new IllegalArgumentException("Empty canonical provider: " + test);
    for (var entry : result)
      if (entry.get().length != test.getParameterCount())
        throw new IllegalArgumentException("Canonical argument width differs from test: " + test);
    return result;
  }

  private static Method provider(Class<?> type, String name) throws NoSuchMethodException {
    for (Class<?> current = type; current != null; current = current.getSuperclass()) {
      try {
        return current.getDeclaredMethod(name);
      } catch (NoSuchMethodException ignored) {
        // An inherited test can use a provider overridden by the concrete fixture.
      }
    }
    throw new NoSuchMethodException(type.getName() + "#" + name);
  }
}
