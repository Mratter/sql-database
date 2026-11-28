# Workloads

## Group commit under failover

Each terminal owns a district. Wall throughput includes the leader election between waves. Active throughput removes only that pause. Client latency includes serialization retries. CPU busy covers the whole host during the timed workload. The two earlier builds have one run per row. Each group-commit row is the median run of the repeats counted in the last column, which also gives the lowest and highest wall throughput among them.

| Build | Nodes | Terminals | Wall tx/s | Active tx/s | p50 ms | p95 ms | p99 ms | CPU busy | Median sync ms | Multi-entry / journal syncs | Wall tx/s range (runs) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Previous report | 3 | 4 | 7.61 | — | 227.2 | 605.6 | 864.3 | 27.7% | 55.4 | 40 / 355 | — |
| Previous report | 5 | 4 | 4.88 | — | 586.9 | 1196.7 | 1965.0 | 13.5% | 133.0 | 47 / 608 | — |
| Before | 3 | 1 | 6.39 | 10.98 | 94.5 | 139.3 | 145.9 | 33.0% | 46.3 | 1 / 291 | — |
| Before | 3 | 4 | 9.02 | 13.76 | 248.8 | 456.3 | 916.9 | 39.4% | 65.0 | 27 / 286 | — |
| Before | 3 | 6 | 9.19 | 14.06 | 330.3 | 897.0 | 1535.8 | 32.9% | 66.6 | 36 / 280 | — |
| Before | 5 | 1 | 6.44 | 8.18 | 125.3 | 188.9 | 222.4 | 20.6% | 66.5 | 1 / 489 | — |
| Before | 5 | 4 | 6.95 | 9.19 | 377.4 | 945.5 | 1157.7 | 18.7% | 99.5 | 41 / 446 | — |
| Before | 5 | 6 | 6.02 | 7.41 | 557.5 | 1971.6 | 3372.1 | 31.5% | 111.2 | 61 / 469 | — |
| Group commit | 3 | 1 | 12.13 | 18.40 | 55.6 | 77.9 | 101.0 | 20.8% | 49.8 | 1 / 294 | 10.29–12.45 (5) |
| Group commit | 3 | 4 | 12.74 | 58.48 | 64.8 | 93.2 | 143.6 | 21.8% | 50.3 | 75 / 95 | 12.28–17.36 (5) |
| Group commit | 3 | 6 | 11.04 | 36.07 | 101.2 | 376.5 | 553.7 | 11.0% | 75.3 | 69 / 109 | 6.60–16.68 (5) |
| Group commit | 5 | 1 | 9.45 | 18.46 | 55.6 | 77.8 | 98.3 | 23.4% | 50.1 | 1 / 488 | 8.14–11.25 (5) |
| Group commit | 5 | 4 | 18.96 | 63.86 | 55.8 | 89.2 | 121.4 | 22.3% | 50.2 | 126 / 158 | 13.65–21.71 (5) |
| Group commit | 5 | 6 | 15.74 | 39.56 | 89.7 | 289.8 | 528.5 | 24.7% | 55.3 | 120 / 194 | 9.51–16.58 (5) |

The leader briefly collects concurrent requests into one log suffix. It sends that suffix to followers while flushing its own journal. The event loop finishes the local sync and readback before processing follower acknowledgements. The sync counts include all replicas, election records and setup. The previous report also sampled its single-terminal order workload. [Previous report](results/performance-baseline.json) · [Before](results/throughput-before.json) · [Group commit](results/throughput.json) · [Runner](scripts/throughput.py)

## Analytical profiles

The earlier scale-factor run identified the three slowest queries. Q3 is included for its SQLite comparison. The paired profile sums each query's join-block timers by phase. Total time also includes binding, sorting and fetching. Values are milliseconds.

| Query | Previous report | Profile before → current | Candidate scan before → current | Build before → current | Probe and consume before → current | Current SQLite |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q3 | 642.1 | 362.2 → 184.2 | 289.4 → 122.3 | 44.9 → 44.2 | 21.3 → 10.2 | 40.4 |
| Q5 | 1436.9 | 888.2 → 231.2 | 52.1 → 32.1 | 65.6 → 67.8 | 762.1 → 123.9 | 177.5 |
| Q9 | 1052.0 | 766.2 → 293.7 | 14.1 → 12.5 | 66.5 → 67.9 | 671.3 → 198.6 | 443.5 |
| Q19 | 1439.5 | 1010.5 → 153.7 | 5.7 → 2.7 | 72.0 → 50.7 | 930.9 → 98.5 | 2.3 |

The executor copies only the columns used by each filter, join or output expression. For disjunctions it can restrict a source when every branch implies an indexed equality on that source. The original predicate still checks the joined rows. [Before profile](results/analytical-before.json) · [Current profiles and oracle rows](results/workloads.json)

## TPC-H

22 of 22 queries matched DuckDB 1.4.3 at scale factor 0.1. The runner loads the same generated rows into both engines and sends each upstream SQL string unchanged. Dates use ISO text and decimal columns use binary floating point. The comparison checks row order, NULLs and every value. Numeric tolerances are in the runner. Each time includes fetching the result. Engine time includes local JSON transport. SQLite uses equivalent date and substring syntax. The raw report lists the indexes built on the engine and SQLite. DuckDB uses its generated schema.

| Query | Expected rows | Result | Engine ms | SQLite ms | DuckDB ms | SQLite agrees |
| --- | ---: | --- | ---: | ---: | ---: | --- |
| Q1 | 4 | pass | 296.350 | 348.869 | 10.898 | True |
| Q2 | 44 | pass | 27.009 | 14.423 | 6.524 | True |
| Q3 | 10 | pass | 184.166 | 40.355 | 8.500 | True |
| Q4 | 5 | pass | 159.180 | 14.386 | 8.500 | True |
| Q5 | 5 | pass | 231.159 | 177.524 | 9.380 | True |
| Q6 | 1 | pass | 129.739 | 43.081 | 2.138 | True |
| Q7 | 4 | pass | 212.902 | 33.006 | 8.772 | True |
| Q8 | 2 | pass | 129.040 | 783.285 | 6.965 | True |
| Q9 | 175 | pass | 293.725 | 443.535 | 16.213 | True |
| Q10 | 20 | pass | 168.391 | 79.945 | 25.155 | True |
| Q11 | 2541 | pass | 15.246 | 5.628 | 7.327 | True |
| Q12 | 2 | pass | 217.903 | 49.603 | 8.385 | True |
| Q13 | 37 | pass | 198.019 | 84.123 | 15.131 | True |
| Q14 | 1 | pass | 137.745 | 346.750 | 3.443 | True |
| Q15 | 1 | pass | 112.544 | 318.306 | 2.919 | True |
| Q16 | 2762 | pass | 27.288 | 16.745 | 7.800 | True |
| Q17 | 1 | pass | 82.503 | 3.740 | 6.131 | True |
| Q18 | 5 | pass | 332.672 | 65.106 | 11.061 | True |
| Q19 | 1 | pass | 153.657 | 2.265 | 12.132 | True |
| Q20 | 9 | pass | 186.078 | 9.992 | 6.807 | True |
| Q21 | 47 | pass | 447.824 | 37.913 | 20.324 | True |
| Q22 | 7 | pass | 42.555 | 4.085 | 5.260 | True |

## Planner comparisons

Each column times the same upstream query at scale 0.001. The smaller data set lets the nested-loop control finish. Each control disables one option. The runner checks every variant against DuckDB and records its EXPLAIN output. Each cell is one measurement in milliseconds.

| Query | All enabled | Hash join off | Join reordering off | Index scan off |
| --- | ---: | ---: | ---: | ---: |
| Q1 | 3.071 | 2.879 | 2.783 | 2.751 |
| Q2 | 0.569 | 0.321 | 0.338 | 0.323 |
| Q3 | 1.536 | 16.048 | 1.278 | 1.375 |
| Q4 | 1.378 | 1.262 | 1.248 | 10.445 |
| Q5 | 0.764 | 0.346 | 0.769 | 0.658 |
| Q6 | 1.283 | 1.196 | 1.127 | 1.168 |
| Q7 | 1.742 | 1.297 | 1.976 | 1.504 |
| Q8 | 0.918 | 1.634 | 0.760 | 0.755 |
| Q9 | 1.184 | 33.297 | 1.377 | 1.032 |
| Q10 | 1.851 | 6.746 | 1.671 | 1.484 |
| Q11 | 0.269 | 0.257 | 0.311 | 0.221 |
| Q12 | 2.254 | 4.317 | 1.930 | 1.924 |
| Q13 | 1.720 | 17.099 | 1.626 | 1.551 |
| Q14 | 1.544 | 2.210 | 1.182 | 1.144 |
| Q15 | 1.038 | 0.871 | 0.877 | 0.905 |
| Q16 | 0.413 | 1.192 | 0.273 | 0.273 |
| Q17 | 0.634 | 0.225 | 1.874 | 0.472 |
| Q18 | 2.785 | 2.072 | 2.450 | 2.408 |
| Q19 | 1.188 | 46.748 | 1.285 | 4.222 |
| Q20 | 1.742 | 1.577 | 1.532 | 2.706 |
| Q21 | 2.839 | 2.398 | 4.557 | 2.697 |
| Q22 | 0.455 | 0.347 | 0.363 | 0.910 |

## Order entry under faults

Each transaction inserts an order, decrements stock and advances the district order number. Replicas validate all three totals after the network heals. The run uses simulated nodes in one process. Wall throughput includes startup, fault injection, recovery and final checks. Latency counts simulator ticks between a client call and its reply.

| Nodes | Transactions | Transactions/wall second | p50 ticks | p95 ticks | p99 ticks |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | 200 | 1638.1 | 10 | 72 | 212 |
| 5 | 200 | 1096.6 | 10 | 49 | 66 |

## Separate Windows processes

A psycopg client submits new orders over the PostgreSQL protocol. Each commit writes two order lines, their stock balances and the district counter. Latency includes reconnecting after a leader dies mid-transaction. After timing, the runner removes quorum, cold-restarts the cluster and verifies the totals.

| Nodes | Transactions | Transactions/second | p50 ms | p95 ms | Maximum ms |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | 30 | 5.70 | 44.74 | 200.09 | 3003.77 |
| 5 | 30 | 2.92 | 44.62 | 211.08 | 8701.18 |

## Concurrent order-entry mix

Four terminals submit new orders, payments, delivery, order-status and stock-level transactions. Each new order has five lines. Writes are pipelined inside an explicit serializable transaction. The leader is killed between two waves. Timing includes election and retries. The runner checks order and line counts, stock units, district totals and customer balances. This local mix omits TPC-C terminal delays, remote warehouses and the audited benchmark procedures.

| Nodes | Logged-read control tx/s | Quorum-read tx/s | p50 ms | p95 ms | p99 ms | Retries | Host CPU busy | Median journal sync ms | Multi-entry journal writes |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | 6.04 | 11.10 | 165.6 | 342.5 | 545.1 | 0 | 11.4% | 94.392 | 75 |
| 5 | 3.38 | 15.40 | 101.5 | 183.5 | 196.3 | 0 | 10.5% | 40.316 | 126 |

The control commits a durable barrier at BEGIN. The default confirms leadership with fresh quorum replies after committing an entry in the current term. Both paths sync writes at COMMIT. The raw samples include fsync time from all replicas over both workloads. The election pause is included in wall throughput.

[Live samples](results/live-cluster.json) · [Cluster runner](scripts/live_cluster.py)

[Raw measurements](results/workloads.json) · [Runner](scripts/workloads.py)
