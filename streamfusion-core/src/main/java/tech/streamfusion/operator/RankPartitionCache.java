package tech.streamfusion.operator;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.function.BiConsumer;
import org.apache.flink.core.memory.MemorySegmentFactory;
import org.apache.flink.table.data.binary.BinaryRowData;
import tech.streamfusion.compat.FlinkRankCache;

/** Runs the released rank cache policy while the working and durable rows stay in Rust. */
public final class RankPartitionCache {
  public interface Partitions {
    Long get(BinaryRowData key);

    void put(BinaryRowData key, long token);

    Collection<Long> liveTokens();
  }

  private final Partitions partitions;
  private final int keyArity;
  private final RankRowKeyOrder rowKeyOrder;
  private final List<Long> removed = new ArrayList<>();
  private long nextToken = 1;

  RankPartitionCache(
      int keyArity, long cacheSize, long defaultRankEnd, long ttlMillis, RankRowKeyOrder rowKeyOrder) {
    this.keyArity = keyArity;
    this.rowKeyOrder = rowKeyOrder;
    int maxPartitions = Math.max(1, (int) (cacheSize / defaultRankEnd));
    BiConsumer<Long, Boolean> onRemoval =
        (token, sizeEviction) -> removed.add(sizeEviction ? token : -token);
    partitions = FlinkRankCache.create(maxPartitions, ttlMillis, onRemoval);
  }

  RankRowKeyOrder rowKeyOrder() {
    return rowKeyOrder;
  }

  // Each record contributes the active token, eviction count and signed evicted tokens.
  // Positive tokens flush dirty rows. Expired tokens are discarded.
  long[] plan(byte[] keyBytes, int[] ends) {
    var segment = MemorySegmentFactory.wrap(keyBytes);
    var probe = new BinaryRowData(keyArity);
    long[] actions = new long[Math.multiplyExact(ends.length, 3)];
    int count = 0;
    int start = 0;
    for (int end : ends) {
      probe.pointTo(segment, start, end - start);
      Long token = partitions.get(probe);
      if (token == null) {
        token = nextToken;
        nextToken = Math.incrementExact(nextToken);
        partitions.put(probe.copy(), token);
      }
      if (count + 2 + removed.size() > actions.length) {
        actions = Arrays.copyOf(actions, Math.max(actions.length * 2, count + 2 + removed.size()));
      }
      actions[count++] = token;
      actions[count++] = removed.size();
      for (long eviction : removed) actions[count++] = eviction;
      removed.clear();
      start = end;
    }
    return Arrays.copyOf(actions, count);
  }

  long[] sortKeyOrder(byte[] keyBytes, int[] ends, int arity) {
    var segment = MemorySegmentFactory.wrap(keyBytes);
    var groups = new java.util.HashMap<BinaryRowData, Long>();
    int start = 0;
    for (int index = 0; index < ends.length; index++) {
      var key = new BinaryRowData(arity);
      key.pointTo(segment, start, ends[index] - start);
      groups.computeIfAbsent(key, ignored -> (long) groups.size());
      start = ends[index];
    }
    return groups.values().stream().mapToLong(Long::longValue).toArray();
  }

  long[] liveTokens() {
    var tokens = java.util.stream.LongStream.builder();
    partitions.liveTokens().forEach(tokens::add);
    removed.clear();
    return tokens.build().toArray();
  }

  // FastTop1Function populates its cache only when a row wins, and each new winner
  // resets Guava's expiration time for that partition.
  long[] winner(byte[] key, boolean replace) {
    var probe = new BinaryRowData(keyArity);
    probe.pointTo(MemorySegmentFactory.wrap(key), 0, key.length);
    Long token;
    if (replace) {
      token = nextToken;
      nextToken = Math.incrementExact(nextToken);
      partitions.put(probe, token);
    } else {
      token = partitions.get(probe);
    }
    long[] actions = new long[2 + removed.size()];
    actions[0] = token == null ? 0 : token;
    actions[1] = removed.size();
    for (int index = 0; index < removed.size(); index++) actions[index + 2] = removed.get(index);
    removed.clear();
    return actions;
  }
}
