# Asynchronous heap checkpoints

Native Top-N, GROUP BY and updating joins support asynchronous encoding on the heap backend.

Flink's heap backend captures a copy-on-write state-table view at an aligned checkpoint barrier and
serializes that view on its asynchronous checkpoint thread. Native Top-N previously encoded every
key-group IPC payload inside `snapshotState`, so the task could not resume until the complete state
had crossed Rust → Java and been installed in canonical keyed state.

The memory path now captures an immutable native snapshot token at the barrier. Payload rows retain
their existing `Arc<OwnedRow>` buffers. Rank captures copy keys, buffer vectors, and independently
mutable row-kind metadata. GROUP BY and updating joins share key values with the checkpoint.
A subsequent write copies the affected accumulator or join bucket when a checkpoint still holds it.
The GROUP BY encoder omits the cached output tuple from checkpoint bytes.
Each captured partition is installed as a lazy Flink heap-state value. Flink's asynchronous
serializer calls Rust to encode the existing key-group payload. A capture holds its own off-heap
reservation until serialization completes or Flink aborts or subsumes the checkpoint. The task
cancellation registry also releases pending captures. If the reservation is denied, that barrier
uses synchronous encoding.

The state contract remains backend-independent and rescalable: there is one checksummed value per
owned key group, canonical savepoints use the same serializer, and restore accepts both the new v2
lazy descriptor and the previous v1 chunked-byte descriptor. An operator clears the previous
descriptor's values when it switches formats between barriers.

## Measurement

On the release+mimalloc 2M-event q19 exactly-once Kafka loop (parallelism 4, one-second aligned
checkpoints), a matched 35-second CPU profile moved all 401 native partition-encoding samples under
Flink's `AsyncOperations` thread. Task-thread checkpoint work fell from 506/18,177 samples (2.8%) to
213/17,288 (1.2%), a **56% reduction in checkpoint CPU blocking the task**. Both 75-second loops
completed 9 jobs; median execution time moved from 7.7 s to 7.5 s, so no headline throughput gain is
claimed. The technique is retained for the measured barrier-critical-path reduction, not presented
as a larger end-to-end Q19 speedup.

On Apple M4, release+mimalloc Criterion measured the native barrier work with 128
key groups and eight STRING values per key. The GROUP BY workload used BIGINT keys,
DECIMAL amounts and COUNT(DISTINCT). The JOIN stored eight left rows and one right row
per key. Each comparison used 20 samples after a one-second warmup. Times in milliseconds
are Criterion estimates with 95% confidence intervals.

| Operator | Keys | Synchronous encoding | Immutable capture | Deferred encoding |
| --- | ---: | ---: | ---: | ---: |
| GROUP BY | 1,024 | 1.725 [1.714–1.738] | 0.029 [0.028–0.030] | 2.826 [2.379–3.320] |
| GROUP BY | 16,384 | 48.076 [42.850–54.208] | 0.823 [0.816–0.834] | 23.035 [22.673–23.384] |
| Updating JOIN | 1,024 | 0.231 [0.228–0.233] | 0.060 [0.058–0.061] | 0.217 [0.192–0.247] |
| Updating JOIN | 16,384 | 12.140 [11.675–12.632] | 1.906 [1.838–1.967] | 9.303 [9.181–9.440] |

Capture was 3.9–59.1 times faster than synchronous encoding at the barrier. Deferred
encoding for the smaller GROUP BY cost more than the synchronous control. These timings
cover native state operations. Reproduce them with `cargo bench --locked --manifest-path
native/Cargo.toml -p streamfusion --bench keys_and_checkpoints --features mimalloc --
engine/heap_capture --warm-up-time 1 --measurement-time 2 --sample-size 20`.

The diagnostic property `streamfusion.state.asyncMemorySnapshots.enabled=false` selects the legacy
synchronous path for matched profiling; production defaults to the asynchronous path.
