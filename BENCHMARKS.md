# Workloads

## TPC-H

22 of 22 queries matched DuckDB 1.4.3 at scale factor 0.001. The runner loads the same generated rows into both engines and sends each upstream SQL string unchanged. Dates use ISO text and decimal columns use binary floating point. The comparison checks row order, NULLs and every value. Numeric tolerances are in the runner. Each time is one local SQL round trip.

| Query | Expected rows | Result | Milliseconds |
| --- | ---: | --- | ---: |
| Q1 | 4 | pass | 2.901 |
| Q2 | 0 | pass | 0.499 |
| Q3 | 8 | pass | 254.395 |
| Q4 | 5 | pass | 12.749 |
| Q5 | 0 | pass | 134.312 |
| Q6 | 1 | pass | 1.300 |
| Q7 | 0 | pass | 23.744 |
| Q8 | 2 | pass | 183.018 |
| Q9 | 60 | pass | 162.981 |
| Q10 | 20 | pass | 143.285 |
| Q11 | 0 | pass | 0.146 |
| Q12 | 2 | pass | 9.646 |
| Q13 | 27 | pass | 44.188 |
| Q14 | 1 | pass | 6.043 |
| Q15 | 1 | pass | 1.165 |
| Q16 | 34 | pass | 3.076 |
| Q17 | 1 | pass | 0.606 |
| Q18 | 0 | pass | 4.157 |
| Q19 | 1 | pass | 695.943 |
| Q20 | 0 | pass | 6.314 |
| Q21 | 0 | pass | 3.068 |
| Q22 | 7 | pass | 1.212 |

## Order entry under faults

Each transaction inserts an order, decrements stock and advances the district order number. Replicas validate all three totals after the network heals. The run uses simulated nodes in one process. Wall throughput includes startup, fault injection, recovery and final checks. Latency counts simulator ticks between a client call and its reply.

| Nodes | Transactions | Transactions/wall second | p50 ticks | p95 ticks | p99 ticks |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | 200 | 1638.2 | 10 | 72 | 212 |
| 5 | 200 | 1120.2 | 10 | 49 | 66 |

## Separate Windows processes

A psycopg client submits new orders over the PostgreSQL protocol. Each commit writes two order lines, their stock balances and the district counter. Latency includes reconnecting after a leader dies mid-transaction. After timing, the runner removes quorum, cold-restarts the cluster and verifies the totals.

| Nodes | Transactions | Transactions/second | p50 ms | p95 ms | Maximum ms |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | 30 | 1.49 | 333.65 | 1203.47 | 6879.94 |
| 5 | 30 | 2.69 | 255.92 | 401.51 | 3902.76 |

[Live samples](results/live-cluster.json) · [Cluster runner](scripts/live_cluster.py)

[Raw measurements](results/workloads.json) · [Runner](scripts/workloads.py)
