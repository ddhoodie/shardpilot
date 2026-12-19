# Sample recovery experiment

Four single-crash runs on 19 December 2026, using the static policy, one
backup, 80 offered writes/s to one shard, 40 ms artificial backup delay, and
two seconds of writes before killing `node2`. Each run used a fresh three-node
Compose stack. All audited reads completed; there were no unverified writes.

| Mode | Heartbeat timeout | Detection | First read | Replacement backup | Acknowledged before crash | Lost |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Sync | 1 s | 628 ms | 659 ms | 718 ms | 69 | 0 |
| Async | 1 s | 672 ms | 729 ms | 729 ms | 249 | 175 (70.3%) |
| Sync | 2 s | 1,680 ms | 1,696 ms | 1,750 ms | 69 | 0 |
| Async | 2 s | 1,803 ms | 1,833 ms | 1,889 ms | 249 | 175 (70.3%) |

![Recovery timing and acknowledged write loss](recovery-comparison.png)

The synchronous primary waits for the backup, so it acknowledged fewer writes
at the same offered rate. The asynchronous primary acknowledged writes still
queued in its RAM; the crash discarded those writes. The detector's polling
phase changes the exact timing of each run. These four trials demonstrate the
mechanism; repeat runs before treating differences of tens of milliseconds or
the exact loss fraction as stable estimates.

The runner uses Docker's container finish timestamp as the crash point. It
counts only acknowledgements before that instant and verifies each against
the promoted primary after recovery. Reads that fail for another reason are
reported as `unverified`, separately from absent or mismatched values.
