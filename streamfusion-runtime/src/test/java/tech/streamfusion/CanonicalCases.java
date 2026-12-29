package tech.streamfusion;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.provider.ArgumentsSource;

/** Selects valid canonical configurations after the complete provider has been assembled. */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@ArgumentsSource(CanonicalCaseProvider.class)
@ExtendWith(CanonicalCaseProvider.CheckpointEvidence.class)
@interface CanonicalCases {
  String[] value();

  /** Mode, engine direction and backend/naming axes whose three-way interactions are required. */
  int[] recoveryAxes() default {};

  /**
   * Engine and backend axes for fixtures that supply the continuation mode outside their arguments.
   */
  int[] stockContinuationAxes() default {};
}
