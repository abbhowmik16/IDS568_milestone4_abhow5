# Milestone 4 Report

# 1. Environment and Setup
- OS: Windows
- Python: 3.11
- Java: 17
- Framework: PySpark
- Input data: synthetic event data
- Seed: 42

# 2. Pipeline Overview
The pipeline processes synthetic event data containing event ID, user ID, session ID, timestamp, country, device type, event type, and amount. The feature engineering process adds:
- event date
- event hour
- weekend flag
- amount bucket
- user-level aggregates
- session-level aggregates
- country-hour aggregates

# 3. Local vs Distributed Comparison

| Metric | Local (`local[1]`) | Distributed-style (`local[4]`) |
|---|---:|---:|
| Runtime (sec) |  |  |
| Peak Memory (GB) |  |  |
| Input Rows | 10000000 | 10000000 |
| Output Rows | 10000000 | 10000000 |
| Shuffle Partitions | 4 | 16 |

# 4. Partition Tuning Analysis
I compared partition settings of 8, 16, and 32 under `local[4]`.  
Discuss:
- whether 8 was too low
- whether 16 gave the best balance
- whether 32 increased task overhead

# 5. Bottlenecks
The main bottlenecks were:
- shuffle-heavy groupBy operations
- repartitioning cost
- output write overhead
- Windows local filesystem overhead

# 6. Reliability and Trade-offs
Distributed processing improves throughput on larger datasets, but introduces overhead from task scheduling, shuffling, and memory pressure. For small data, local execution may be simpler and sufficiently fast. For large data, distributed-style execution provides better scalability.

# 7. Cost and Production Implications
For small workloads, distributed systems may not be cost-effective because orchestration overhead dominates runtime savings. For large feature engineering workloads, distributed execution becomes more attractive because it can reduce wall-clock time and improve scalability.

# 8. Visual Results
Include:
- runtime comparison plot
- memory comparison plot
- Spark UI screenshots

# 9. Reproducibility
This project is reproducible because:
- synthetic data generation uses a fixed seed
- commands are documented in README
- dependencies are listed in requirements.txt
- all files are stored at the repository root