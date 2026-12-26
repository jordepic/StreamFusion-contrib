package tech.streamfusion.operator;

import tech.streamfusion.Native;

/** Counts the hidden prefix of a released First-N rank without emitting those rows. */
public final class NativeColumnarFirstNOffsetOperator extends NativeColumnarFirstNOperator {
  private final int offset;

  public NativeColumnarFirstNOffsetOperator(
      int[] partitions,
      int[] precisions,
      int limit,
      boolean outputRank,
      long ttlMillis,
      int maxParallelism,
      int offset) {
    super(partitions, precisions, limit, outputRank, ttlMillis, maxParallelism);
    this.offset = offset;
  }

  @Override
  public void open() throws Exception {
    super.open();
    Native.setFirstNOffset(handle, offset);
  }
}
