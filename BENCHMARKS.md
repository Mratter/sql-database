# Workloads

## TPC-H

22 of 22 queries matched DuckDB 1.4.3 at scale factor 0.1. The runner loads the same generated rows into both engines and sends each upstream SQL string unchanged. Dates use ISO text and decimal columns use binary floating point. The comparison checks row order, NULLs and every value. Numeric tolerances are in the runner. Each time includes fetching the result. Engine time includes local JSON transport. SQLite uses equivalent date and substring syntax. The raw report lists the indexes built on the engine and SQLite. DuckDB uses its generated schema.

| Query | Expected rows | Result | Engine ms | SQLite ms | DuckDB ms | SQLite agrees |
| --- | ---: | --- | ---: | ---: | ---: | --- |
| Q1 | 4 | pass | 502.291 | 686.359 | 37.756 | True |
| Q2 | 44 | pass | 34.812 | 20.373 | 73.341 | True |
| Q3 | 10 | pass | 603.307 | 54.229 | 47.732 | True |
| Q4 | 5 | pass | 254.117 | 14.756 | 34.210 | True |
| Q5 | 5 | pass | 1205.140 | 232.496 | 9.235 | True |
| Q6 | 1 | pass | 214.058 | 46.680 | 2.677 | True |
| Q7 | 4 | pass | 627.233 | 34.914 | 30.999 | True |
| Q8 | 2 | pass | 239.359 | 999.150 | 8.781 | True |
| Q9 | 175 | pass | 1015.699 | 509.503 | 30.901 | True |
| Q10 | 20 | pass | 583.749 | 122.600 | 41.122 | True |
| Q11 | 2541 | pass | 27.030 | 5.648 | 9.445 | True |
| Q12 | 2 | pass | 521.519 | 58.205 | 9.579 | True |
| Q13 | 37 | pass | 393.753 | 107.065 | 15.223 | True |
| Q14 | 1 | pass | 469.221 | 424.975 | 3.675 | True |
| Q15 | 1 | pass | 166.216 | 359.437 | 3.716 | True |
| Q16 | 2762 | pass | 39.998 | 16.556 | 8.063 | True |
| Q17 | 1 | pass | 103.151 | 5.684 | 26.896 | True |
| Q18 | 5 | pass | 560.390 | 82.590 | 12.438 | True |
| Q19 | 1 | pass | 1432.255 | 2.120 | 13.344 | True |
| Q20 | 9 | pass | 301.859 | 9.492 | 8.264 | True |
| Q21 | 47 | pass | 939.980 | 43.715 | 21.307 | True |
| Q22 | 7 | pass | 76.334 | 4.062 | 6.730 | True |

## Planner comparisons

Each column times the same upstream query at scale 0.001. The smaller data set lets the nested-loop control finish. Each control disables one option. The runner checks every variant against DuckDB and records its EXPLAIN output. Each cell is one measurement in milliseconds.

| Query | All enabled | Hash join off | Join reordering off | Index scan off |
| --- | ---: | ---: | ---: | ---: |
| Q1 | 3.204 | 2.949 | 2.770 | 2.766 |
| Q2 | 0.440 | 0.250 | 0.278 | 0.273 |
| Q3 | 3.125 | 104.555 | 2.896 | 3.012 |
| Q4 | 1.486 | 1.265 | 1.237 | 10.140 |
| Q5 | 0.962 | 0.539 | 1.401 | 0.828 |
| Q6 | 1.233 | 1.186 | 1.169 | 1.168 |
| Q7 | 2.990 | 2.764 | 4.846 | 2.896 |
| Q8 | 1.122 | 4.968 | 1.025 | 0.961 |
| Q9 | 1.381 | 101.660 | 2.021 | 1.210 |
| Q10 | 3.207 | 30.262 | 3.024 | 2.926 |
| Q11 | 0.287 | 0.102 | 0.486 | 0.158 |
| Q12 | 2.921 | 9.359 | 2.867 | 2.790 |
| Q13 | 1.944 | 43.146 | 1.885 | 1.894 |
| Q14 | 2.827 | 5.862 | 2.576 | 2.532 |
| Q15 | 0.971 | 1.014 | 0.915 | 0.900 |
| Q16 | 0.416 | 2.182 | 0.387 | 0.340 |
| Q17 | 0.471 | 0.191 | 1.664 | 0.453 |
| Q18 | 2.897 | 2.323 | 2.824 | 2.594 |
| Q19 | 5.277 | 618.746 | 6.051 | 5.095 |
| Q20 | 1.679 | 1.565 | 1.565 | 2.697 |
| Q21 | 3.950 | 3.606 | 5.294 | 3.927 |
| Q22 | 0.493 | 0.403 | 0.333 | 0.885 |

## Order entry under faults

Each transaction inserts an order, decrements stock and advances the district order number. Replicas validate all three totals after the network heals. The run uses simulated nodes in one process. Wall throughput includes startup, fault injection, recovery and final checks. Latency counts simulator ticks between a client call and its reply.

| Nodes | Transactions | Transactions/wall second | p50 ticks | p95 ticks | p99 ticks |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | 200 | 1166.4 | 10 | 72 | 212 |
| 5 | 200 | 1111.2 | 10 | 49 | 66 |

## Separate Windows processes

A psycopg client submits new orders over the PostgreSQL protocol. Each commit writes two order lines, their stock balances and the district counter. Latency includes reconnecting after a leader dies mid-transaction. After timing, the runner removes quorum, cold-restarts the cluster and verifies the totals.

| Nodes | Transactions | Transactions/second | p50 ms | p95 ms | Maximum ms |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | 30 | 2.23 | 312.34 | 445.36 | 4610.50 |
| 5 | 30 | 1.19 | 500.35 | 2572.31 | 4179.84 |

## Concurrent order-entry mix

Four terminals submit new orders, payments, delivery, order-status and stock-level transactions. Each new order has five lines. Writes are pipelined inside an explicit serializable transaction. The leader is killed between two waves. Timing includes election and retries. The runner checks order and line counts, stock units, district totals and customer balances. This local mix omits TPC-C terminal delays, remote warehouses and the audited benchmark procedures.

| Nodes | Logged-read control tx/s | Quorum-read tx/s | p50 ms | p95 ms | p99 ms | Retries | Host CPU busy | Median journal sync ms | Multi-entry journal writes |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | 1.95 | 3.08 | 927.4 | 2213.1 | 5312.4 | 10 | 16.6% | 221.041 | 23 |
| 5 | 1.51 | 3.50 | 777.6 | 2724.2 | 3453.5 | 5 | 15.9% | 232.992 | 62 |

The control commits a durable barrier at BEGIN. The default confirms leadership with fresh quorum replies after committing an entry in the current term. Both paths sync writes at COMMIT. The raw samples include fsync time from all replicas over both workloads. The election pause is included in wall throughput.

[Live samples](results/live-cluster.json) · [Cluster runner](scripts/live_cluster.py)

[Raw measurements](results/workloads.json) · [Runner](scripts/workloads.py)
