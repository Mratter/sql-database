# Workloads

## TPC-H

22 of 22 queries matched DuckDB 1.4.3 at scale factor 0.001. The runner loads the same generated rows into both engines and sends each upstream SQL string unchanged. Dates use ISO text and decimal columns use binary floating point. The comparison checks row order, NULLs and every value. Numeric tolerances are in the runner. Each time is one local SQL round trip.

| Query | Expected rows | Result | Milliseconds |
| --- | ---: | --- | ---: |
| Q1 | 4 | pass | 3.095 |
| Q2 | 0 | pass | 0.515 |
| Q3 | 8 | pass | 273.373 |
| Q4 | 5 | pass | 12.293 |
| Q5 | 0 | pass | 133.402 |
| Q6 | 1 | pass | 1.283 |
| Q7 | 0 | pass | 24.953 |
| Q8 | 2 | pass | 195.269 |
| Q9 | 60 | pass | 185.043 |
| Q10 | 20 | pass | 139.859 |
| Q11 | 0 | pass | 0.219 |
| Q12 | 2 | pass | 12.013 |
| Q13 | 27 | pass | 44.274 |
| Q14 | 1 | pass | 6.175 |
| Q15 | 1 | pass | 1.333 |
| Q16 | 34 | pass | 3.034 |
| Q17 | 1 | pass | 0.966 |
| Q18 | 0 | pass | 5.907 |
| Q19 | 1 | pass | 706.004 |
| Q20 | 0 | pass | 6.331 |
| Q21 | 0 | pass | 4.041 |
| Q22 | 7 | pass | 1.743 |

## Order entry under faults

Each transaction inserts an order, decrements stock and advances the district order number. Replicas validate all three totals after the network heals. The run uses simulated nodes in one process. Wall throughput includes startup, fault injection, recovery and final checks. Latency counts simulator ticks between a client call and its reply.

| Nodes | Transactions | Transactions/wall second | p50 ticks | p95 ticks | p99 ticks |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | 200 | 1296.3 | 10 | 72 | 212 |
| 5 | 200 | 1220.0 | 10 | 49 | 66 |

[Raw measurements](results/workloads.json) · [Runner](scripts/workloads.py)
