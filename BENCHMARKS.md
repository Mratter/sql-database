# Workloads

## TPC-H

22 of 22 queries matched DuckDB 1.4.3 at scale factor 0.1. The runner loads the same generated rows into both engines and sends each upstream SQL string unchanged. Dates use ISO text and decimal columns use binary floating point. The comparison checks row order, NULLs and every value. Numeric tolerances are in the runner. Each time includes fetching the result. Engine time includes local JSON transport. SQLite uses equivalent date and substring syntax. The raw report lists the indexes built on the engine and SQLite. DuckDB uses its generated schema.

| Query | Expected rows | Result | Engine ms | SQLite ms | DuckDB ms | SQLite agrees |
| --- | ---: | --- | ---: | ---: | ---: | --- |
| Q1 | 4 | pass | 525.932 | 713.442 | 51.171 | True |
| Q2 | 44 | pass | 37.609 | 15.359 | 16.022 | True |
| Q3 | 10 | pass | 642.103 | 53.490 | 10.178 | True |
| Q4 | 5 | pass | 268.382 | 14.601 | 20.191 | True |
| Q5 | 5 | pass | 1436.923 | 265.131 | 13.400 | True |
| Q6 | 1 | pass | 219.357 | 48.924 | 3.075 | True |
| Q7 | 4 | pass | 649.644 | 36.608 | 11.129 | True |
| Q8 | 2 | pass | 259.464 | 1185.328 | 14.444 | True |
| Q9 | 175 | pass | 1051.967 | 575.444 | 18.814 | True |
| Q10 | 20 | pass | 589.382 | 122.512 | 25.455 | True |
| Q11 | 2541 | pass | 29.351 | 5.723 | 9.898 | True |
| Q12 | 2 | pass | 613.637 | 60.620 | 10.047 | True |
| Q13 | 37 | pass | 385.609 | 107.477 | 15.943 | True |
| Q14 | 1 | pass | 490.816 | 429.477 | 4.001 | True |
| Q15 | 1 | pass | 169.978 | 399.529 | 3.602 | True |
| Q16 | 2762 | pass | 64.249 | 17.528 | 8.281 | True |
| Q17 | 1 | pass | 127.855 | 3.631 | 7.554 | True |
| Q18 | 5 | pass | 566.119 | 84.867 | 13.179 | True |
| Q19 | 1 | pass | 1439.543 | 2.167 | 14.347 | True |
| Q20 | 9 | pass | 306.533 | 9.208 | 8.134 | True |
| Q21 | 47 | pass | 973.569 | 49.574 | 22.970 | True |
| Q22 | 7 | pass | 57.789 | 6.841 | 979.080 | True |

## Planner comparisons

Each column times the same upstream query at scale 0.001. The smaller data set lets the nested-loop control finish. Each control disables one option. The runner checks every variant against DuckDB and records its EXPLAIN output. Each cell is one measurement in milliseconds.

| Query | All enabled | Hash join off | Join reordering off | Index scan off |
| --- | ---: | ---: | ---: | ---: |
| Q1 | 3.219 | 3.054 | 2.888 | 2.858 |
| Q2 | 0.462 | 0.253 | 0.294 | 0.284 |
| Q3 | 3.386 | 116.311 | 3.008 | 3.058 |
| Q4 | 1.612 | 1.951 | 1.361 | 10.621 |
| Q5 | 1.139 | 0.607 | 1.616 | 0.896 |
| Q6 | 1.480 | 1.391 | 1.257 | 1.252 |
| Q7 | 3.650 | 2.901 | 5.408 | 3.154 |
| Q8 | 1.412 | 5.452 | 1.277 | 1.064 |
| Q9 | 1.925 | 105.889 | 2.322 | 1.271 |
| Q10 | 3.575 | 32.605 | 3.224 | 3.140 |
| Q11 | 0.170 | 0.060 | 0.456 | 0.110 |
| Q12 | 3.030 | 9.289 | 2.962 | 2.748 |
| Q13 | 2.087 | 43.846 | 1.910 | 1.904 |
| Q14 | 2.941 | 6.189 | 2.810 | 2.692 |
| Q15 | 1.196 | 1.009 | 0.998 | 0.990 |
| Q16 | 0.505 | 2.232 | 0.468 | 0.393 |
| Q17 | 0.627 | 0.209 | 1.892 | 0.473 |
| Q18 | 3.324 | 2.588 | 2.896 | 2.854 |
| Q19 | 5.858 | 686.894 | 6.380 | 6.158 |
| Q20 | 2.000 | 2.642 | 1.756 | 2.897 |
| Q21 | 4.519 | 3.996 | 5.754 | 4.126 |
| Q22 | 0.502 | 0.347 | 0.416 | 0.945 |

## Order entry under faults

Each transaction inserts an order, decrements stock and advances the district order number. Replicas validate all three totals after the network heals. The run uses simulated nodes in one process. Wall throughput includes startup, fault injection, recovery and final checks. Latency counts simulator ticks between a client call and its reply.

| Nodes | Transactions | Transactions/wall second | p50 ticks | p95 ticks | p99 ticks |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | 200 | 1035.6 | 10 | 72 | 212 |
| 5 | 200 | 1076.2 | 10 | 49 | 66 |

## Separate Windows processes

A psycopg client submits new orders over the PostgreSQL protocol. Each commit writes two order lines, their stock balances and the district counter. Latency includes reconnecting after a leader dies mid-transaction. After timing, the runner removes quorum, cold-restarts the cluster and verifies the totals.

| Nodes | Transactions | Transactions/second | p50 ms | p95 ms | Maximum ms |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | 30 | 3.44 | 78.02 | 102.63 | 6258.41 |
| 5 | 30 | 3.13 | 189.49 | 355.49 | 3626.97 |

## Concurrent order-entry mix

Four terminals submit new orders, payments, delivery, order-status and stock-level transactions. Each new order has five lines. Writes are pipelined inside an explicit serializable transaction. The leader is killed between two waves. Timing includes election and retries. The runner checks order and line counts, stock units, district totals and customer balances. This local mix omits TPC-C terminal delays, remote warehouses and the audited benchmark procedures.

| Nodes | Logged-read control tx/s | Quorum-read tx/s | p50 ms | p95 ms | p99 ms | Retries | Host CPU busy | Median journal sync ms | Multi-entry journal writes |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | 3.72 | 7.61 | 227.2 | 605.6 | 864.3 | 8 | 27.7% | 55.390 | 40 |
| 5 | 2.25 | 4.88 | 586.9 | 1196.7 | 1965.0 | 4 | 13.5% | 133.016 | 47 |

The control commits a durable barrier at BEGIN. The default confirms leadership with fresh quorum replies after committing an entry in the current term. Both paths sync writes at COMMIT. The raw samples include fsync time from all replicas over both workloads. The election pause is included in wall throughput.

[Live samples](results/live-cluster.json) · [Cluster runner](scripts/live_cluster.py)

[Raw measurements](results/workloads.json) · [Runner](scripts/workloads.py)
