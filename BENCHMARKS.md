# Workloads

## Group commit under failover

Each terminal owns a district. Wall throughput includes the leader election between waves. Active throughput removes only that pause. Client latency includes serialization retries. CPU busy covers the whole host during the timed workload. Each row is one run.

| Build | Nodes | Terminals | Wall tx/s | Active tx/s | p50 ms | p95 ms | p99 ms | CPU busy | Median sync ms | Multi-entry / journal syncs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Previous report | 3 | 4 | 7.61 | — | 227.2 | 605.6 | 864.3 | 27.7% | 55.4 | 40 / 355 |
| Previous report | 5 | 4 | 4.88 | — | 586.9 | 1196.7 | 1965.0 | 13.5% | 133.0 | 47 / 608 |
| Before | 3 | 1 | 6.39 | 10.98 | 94.5 | 139.3 | 145.9 | 33.0% | 46.3 | 1 / 291 |
| Before | 3 | 4 | 9.02 | 13.76 | 248.8 | 456.3 | 916.9 | 39.4% | 65.0 | 27 / 286 |
| Before | 3 | 6 | 9.19 | 14.06 | 330.3 | 897.0 | 1535.8 | 32.9% | 66.6 | 36 / 280 |
| Before | 5 | 1 | 6.44 | 8.18 | 125.3 | 188.9 | 222.4 | 20.6% | 66.5 | 1 / 489 |
| Before | 5 | 4 | 6.95 | 9.19 | 377.4 | 945.5 | 1157.7 | 18.7% | 99.5 | 41 / 446 |
| Before | 5 | 6 | 6.02 | 7.41 | 557.5 | 1971.6 | 3372.1 | 31.5% | 111.2 | 61 / 469 |
| Group commit | 3 | 1 | 5.03 | 6.52 | 86.2 | 273.2 | 435.2 | 16.8% | 80.6 | 1 / 291 |
| Group commit | 3 | 4 | 12.49 | 21.22 | 113.9 | 356.0 | 543.9 | 27.6% | 138.0 | 75 / 98 |
| Group commit | 3 | 6 | 20.29 | 54.26 | 60.6 | 278.8 | 422.9 | 17.8% | 55.0 | 70 / 101 |
| Group commit | 5 | 1 | 10.35 | 15.31 | 57.9 | 121.0 | 129.6 | 13.2% | 40.5 | 1 / 488 |
| Group commit | 5 | 4 | 19.34 | 55.11 | 56.0 | 123.8 | 127.0 | 13.1% | 49.2 | 120 / 152 |
| Group commit | 5 | 6 | 7.94 | 24.43 | 140.0 | 605.3 | 920.8 | 16.3% | 94.4 | 120 / 187 |

The leader briefly collects concurrent requests into one log suffix. It sends that suffix to followers while flushing its own journal. The event loop finishes the local sync and readback before processing follower acknowledgements. The sync counts include all replicas, election records and setup. The previous report also sampled its single-terminal order workload. [Previous report](results/performance-baseline.json) · [Before](results/throughput-before.json) · [Group commit](results/throughput.json) · [Runner](scripts/throughput.py)

## Analytical profiles

The earlier scale-factor run identified the three slowest queries. Q3 is included for its SQLite comparison. The paired profile sums each query's join-block timers by phase. Total time also includes binding, sorting and fetching. Values are milliseconds.

| Query | Previous report | Profile before → current | Candidate scan before → current | Build before → current | Probe and consume before → current | Current SQLite |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q3 | 642.1 | 362.2 → 212.0 | 289.4 → 145.1 | 44.9 → 49.7 | 21.3 → 11.1 | 58.0 |
| Q5 | 1436.9 | 888.2 → 226.5 | 52.1 → 31.6 | 65.6 → 62.8 | 762.1 → 124.8 | 217.3 |
| Q9 | 1052.0 | 766.2 → 352.3 | 14.1 → 12.4 | 66.5 → 75.6 | 671.3 → 248.1 | 500.0 |
| Q19 | 1439.5 | 1010.5 → 152.0 | 5.7 → 2.8 | 72.0 → 51.8 | 930.9 → 95.6 | 2.2 |

The executor copies only the columns used by each filter, join or output expression. For disjunctions it can restrict a source when every branch implies an indexed equality on that source. The original predicate still checks the joined rows. [Before profile](results/analytical-before.json) · [Current profiles and oracle rows](results/workloads.json)

## TPC-H

22 of 22 queries matched DuckDB 1.4.3 at scale factor 0.1. The runner loads the same generated rows into both engines and sends each upstream SQL string unchanged. Dates use ISO text and decimal columns use binary floating point. The comparison checks row order, NULLs and every value. Numeric tolerances are in the runner. Each time includes fetching the result. Engine time includes local JSON transport. SQLite uses equivalent date and substring syntax. The raw report lists the indexes built on the engine and SQLite. DuckDB uses its generated schema.

| Query | Expected rows | Result | Engine ms | SQLite ms | DuckDB ms | SQLite agrees |
| --- | ---: | --- | ---: | ---: | ---: | --- |
| Q1 | 4 | pass | 316.929 | 377.029 | 471.887 | True |
| Q2 | 44 | pass | 38.626 | 16.940 | 4000.548 | True |
| Q3 | 10 | pass | 211.985 | 58.006 | 50.764 | True |
| Q4 | 5 | pass | 155.772 | 14.546 | 1128.888 | True |
| Q5 | 5 | pass | 226.542 | 217.255 | 8.683 | True |
| Q6 | 1 | pass | 130.084 | 41.874 | 156.264 | True |
| Q7 | 4 | pass | 209.749 | 34.834 | 131.086 | True |
| Q8 | 2 | pass | 137.063 | 1108.057 | 272.757 | True |
| Q9 | 175 | pass | 352.319 | 499.985 | 841.081 | True |
| Q10 | 20 | pass | 189.496 | 86.164 | 215.065 | True |
| Q11 | 2541 | pass | 16.504 | 6.494 | 2060.928 | True |
| Q12 | 2 | pass | 219.905 | 48.965 | 30.076 | True |
| Q13 | 37 | pass | 201.547 | 85.774 | 34.714 | True |
| Q14 | 1 | pass | 135.748 | 375.348 | 3.289 | True |
| Q15 | 1 | pass | 110.269 | 315.941 | 931.255 | True |
| Q16 | 2762 | pass | 26.915 | 16.908 | 34.642 | True |
| Q17 | 1 | pass | 81.711 | 3.715 | 2002.241 | True |
| Q18 | 5 | pass | 325.265 | 62.278 | 48.906 | True |
| Q19 | 1 | pass | 151.998 | 2.212 | 1185.532 | True |
| Q20 | 9 | pass | 176.889 | 9.108 | 26.160 | True |
| Q21 | 47 | pass | 437.863 | 37.005 | 48.166 | True |
| Q22 | 7 | pass | 42.986 | 4.085 | 1408.299 | True |

## Planner comparisons

Each column times the same upstream query at scale 0.001. The smaller data set lets the nested-loop control finish. Each control disables one option. The runner checks every variant against DuckDB and records its EXPLAIN output. Each cell is one measurement in milliseconds.

| Query | All enabled | Hash join off | Join reordering off | Index scan off |
| --- | ---: | ---: | ---: | ---: |
| Q1 | 3.207 | 2.970 | 2.827 | 2.792 |
| Q2 | 0.556 | 0.315 | 0.335 | 0.411 |
| Q3 | 1.879 | 16.160 | 1.618 | 1.278 |
| Q4 | 1.408 | 1.237 | 1.209 | 10.404 |
| Q5 | 0.928 | 0.351 | 0.769 | 0.645 |
| Q6 | 1.305 | 1.200 | 1.120 | 1.107 |
| Q7 | 1.669 | 1.377 | 2.057 | 1.514 |
| Q8 | 0.894 | 1.600 | 0.749 | 0.738 |
| Q9 | 1.171 | 32.809 | 1.317 | 1.006 |
| Q10 | 1.793 | 5.660 | 1.359 | 1.340 |
| Q11 | 0.223 | 0.092 | 0.217 | 0.144 |
| Q12 | 2.072 | 3.958 | 1.780 | 1.801 |
| Q13 | 1.734 | 17.091 | 1.710 | 1.609 |
| Q14 | 1.442 | 2.162 | 1.175 | 1.138 |
| Q15 | 0.975 | 0.878 | 0.872 | 0.876 |
| Q16 | 0.362 | 1.181 | 0.298 | 0.307 |
| Q17 | 0.599 | 0.216 | 1.823 | 0.509 |
| Q18 | 2.635 | 2.112 | 2.452 | 2.454 |
| Q19 | 0.964 | 45.391 | 1.316 | 4.263 |
| Q20 | 1.764 | 1.585 | 1.533 | 2.662 |
| Q21 | 2.979 | 2.429 | 4.455 | 2.662 |
| Q22 | 0.452 | 0.347 | 0.350 | 0.888 |

## Order entry under faults

Each transaction inserts an order, decrements stock and advances the district order number. Replicas validate all three totals after the network heals. The run uses simulated nodes in one process. Wall throughput includes startup, fault injection, recovery and final checks. Latency counts simulator ticks between a client call and its reply.

| Nodes | Transactions | Transactions/wall second | p50 ticks | p95 ticks | p99 ticks |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | 200 | 866.8 | 10 | 72 | 212 |
| 5 | 200 | 1111.7 | 10 | 49 | 66 |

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
