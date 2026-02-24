# Theme 3: Anatomy of a Job - DAGs & Shuffle

## Overview
A Spark Application consists of **Jobs**, **Stages**, and **Tasks**.
- **Job**: Triggered by an Action (e.g., `write`, `count`).
- **Stage**: Bound by Shuffles (Wide Transformations).
- **Task**: A unit of work on a Partition.

## Scenarios
We compare two types of transformations:
1. **Narrow (Filter/Map)**: Data stays in the same pipeline. Parallel and fast.
2. **Wide (GroupBy/Join)**: Data must move across the network (Shuffle). Stops the pipeline.

## Production Nuances & Pro-Tips

### 1. The "Exchange" Barrier
**Nuance**: Every time you see `Exchange` in the query plan, it means **Shuffle**.
- **Cost**: It forces a write to disk (shuffle write) and a network read (shuffle read).
- **Optimization**: Minimize Shuffles. If you can filter *before* grouping, do it.

### 2. Shuffle Partitions Default
**Critical**: `spark.sql.shuffle.partitions` defaults to **200**.
- **Small Data**: 200 partitions for 10MB data = 10ms work + 50ms overhead per task. Too slow!
- **Big Data**: 200 partitions for 10TB data = OOM.
- **Tip**: Tune this number based on your data size. Aim for ~150-200MB per partition.

### 3. Stage Retry
**Tip**: If a Stage fails (e.g., network glitch), Spark only re-runs *that* stage, fetching the shuffle files from the previous stage. It doesn't restart the whole job. This is "Fault Tolerance".

---
**Run It**: `Manage Script > Theme 3`
**Check UI**: Look at the "Stages" tab. Notice how `groupBy` creates a new Stage, but `filter` does not.
