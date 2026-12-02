# Full-data benchmark for all four questions

Three runs per version. Same input and executor resources. Times include the output write.
Baseline and optimized outputs agree (exact counts, floats within 1e-10).

| Query | Baseline median s | Candidate median s | Time reduction | Spill GB before / after | Shuffle writes GB before / after |
|---|---:|---:|---:|---:|---:|
| Q1 | 63.57 | 36.38 | 42.8% | 0.000 / 0.000 | 2.258 / 0.004 |
| Q2 | 58.03 | 33.07 | 43.0% | 0.000 / 0.000 | 2.258 / 0.004 |
| Q3 | 286.09 | 142.03 | 50.4% | 13.166 / 1.733 | 9.633 / 1.871 |
| Q4 | 114.11 | 69.46 | 39.1% | 0.593 / 0.000 | 4.672 / 0.011 |

## Each run

| Query | Version | Repeat | Seconds | Spill GB |
|---|---|---:|---:|---:|
| q3 | baseline | 1 | 299.99 | 13.166 |
| q3 | optimized | 1 | 142.03 | 1.733 |
| q1 | baseline | 1 | 47.76 | 0.000 |
| q1 | optimized | 1 | 31.49 | 0.000 |
| q2 | baseline | 1 | 44.38 | 0.000 |
| q2 | optimized | 1 | 30.43 | 0.000 |
| q4 | baseline | 1 | 111.59 | 0.593 |
| q4 | optimized | 1 | 60.25 | 0.000 |
| q3 | optimized | 2 | 125.24 | 1.733 |
| q3 | baseline | 2 | 268.19 | 13.166 |
| q1 | optimized | 2 | 36.38 | 0.000 |
| q1 | baseline | 2 | 69.34 | 0.000 |
| q2 | optimized | 2 | 33.07 | 0.000 |
| q2 | baseline | 2 | 64.94 | 0.000 |
| q4 | optimized | 2 | 76.44 | 0.000 |
| q4 | baseline | 2 | 114.11 | 0.593 |
| q3 | baseline | 3 | 286.09 | 13.166 |
| q3 | optimized | 3 | 165.53 | 1.733 |
| q1 | baseline | 3 | 63.57 | 0.000 |
| q1 | optimized | 3 | 40.57 | 0.000 |
| q2 | baseline | 3 | 58.03 | 0.000 |
| q2 | optimized | 3 | 39.72 | 0.000 |
| q4 | baseline | 3 | 124.62 | 0.593 |
| q4 | optimized | 3 | 69.46 | 0.000 |

## Interpretation

Q1, Q2 and Q4 test explicit broadcast of their per-match replay-time table.
Q3 tests 256 input partitions by match. A negative time reduction means the candidate was slower.
Read each final plan diff before attributing a change to the initial join strategy.
OS and MinIO caches were not flushed. Each run starts a fresh Spark application.

![Time and spill comparison](before-after.png)
