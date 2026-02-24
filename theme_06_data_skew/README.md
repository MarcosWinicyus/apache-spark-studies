# Theme 6: The Silent Spark Killer - Data Skew (Real Data Edition)

## Overview
Data Skew occurs when data is not evenly distributed across partitions. In a distributed system, **you are only as fast as your slowest executor**. If one partition has 100x more data than others, one executor works forever while others sit idle (Straggler Tasks).

In this theme, we simulate a massive skew by duplicating a specific Zip Code (`112xx`) in the Rejected Loans dataset and joining it with Accepted Loans.

## Scenarios
We split this theme into two jobs to clearly demonstrate the problem and the automatic solution provided by Spark 3+ Adaptive Query Execution (AQE).

### 1. The Problem (`job_06a_skew_problem.py`)
- **AQE Disabled**: `spark.sql.adaptive.enabled = false`
- **Behavior**: Spark performs a standard *SortMergeJoin*.
- **Consequence**: The partition containing key `112xx` is monolithic. One executor receives all ~30M+ rows for this key.
- **Symptom**: You will see one "Straggler" task in the Spark UI running for minutes while other tasks finish in seconds.
- **Risk**: Out Of Memory (OOM) errors if the partition exceeds executor RAM.

### 2. The Fix (`job_06b_skew_fixed.py`)
- **AQE Enabled**: `spark.sql.adaptive.enabled = true`
- **Skew Join Enabled**: `spark.sql.adaptive.skewJoin.enabled = true`
- **Behavior**: Spark detects the skew *during runtime* (after the shuffle stage). It splits the large skewed partition into N smaller sub-partitions.
- **Result**: The "monster task" is broken down and distributed across multiple executors, significantly reducing total runtime.

---

## Critical Learnings & Nuances

### 1. Hardware Concurrency Matters (Why "Fat" Cluster?)
**Insight**: AQE splits a skewed task into smaller pieces, but **you need free Cores to process them in parallel**.
- **Scenario A (2 Cores)**: If AQE splits the skew into 4 pieces, but you only have 2 cores, the tasks still run sequentially (2 at a time). The speedup is limited by the queue.
- **Scenario B (4 Cores)**: With 4 cores, all split pieces run simultaneously. The speedup is linear.
**Application**: For this theme, we force the **Fat Cluster** (4 Cores) in `manage_studies.sh` to ensure AQE has enough "lanes" to show its power.

### 2. AQE Thresholds (Data Volume)
**Insight**: Spark's default settings assume "Big Data" (TB/PB scale).
- **Default Threshold**: `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes = 256MB`.
- **Simulation**: Our local dataset is relatively small (~100MB Total). A skewed partition might only be 50MB.
- **The Fix**: To trigger AQE locally, we aggressively lowered the threshold to `64KB` (`spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes = 64KB`).
**Lesson**: In production, if AQE isn't triggering for "medium" skew, check if your partition sizes are below the default thresholds.

### 3. CPU vs I/O
**Insight**: Stragglers are often hidden if the work is purely I/O (disk write).
- **Simulation**: We added a CPU-intensive UDF (Logarithmic Calculation loop) to force the CPU to work hard on every row. This makes the "time cost" of skew undeniable in the metrics.

---

## How to Verify
1. Run `./manage_studies.sh` > **Theme 5**.
2. Run **(a) Skew Problem**.
   - Open Spark UI (http://localhost:4040/jobs/).
   - Look at the **Stages** tab.
   - You will see one green bar (Task) stretching far to the right.
3. Run **(b) Skew Fixed**.
   - Open Spark UI.
   - Look at the same Stage.
   - You will see multiple shorter bars running in parallel (replacing the single long bar).
   - Note the **"Skewed Partitions"** mention in the SQL Plan graph.

## Production Nuances & Pro-Tips

### 4. Broadcast Hash Join (BHJ) > Sort Merge Join (SMJ)
**Nuance**: The fastest join is the one that *doesn't shuffle*.
- If one side is small (<10MB default), Spark sends a copy to every Executor (Broadcast).
- **AQE Power**: AQE acts *after* the filter. If a 1TB table filters down to 5MB, AQE switches SMJ to BHJ dynamically at runtime.

### 5. When AQE Fails (Limits)
**Nuance**: AQE can't fix everything.
- **Broadcast Timeout**: If the "small" table is actually 2GB, broadcasting it might crash the driver (OOM) or timeout network.
- **Skew Limit**: If a partition is TOO skewed (e.g., larger than 256MB default), AQE splits it. But if it's 50GB? Splitting might create thousands of small tasks, creating overhead.

### 6. Explicit Broadcast
**Tip**: Don't rely blindly on thresholds. If you *know* a table is small (dictionaries, zip codes), use `F.broadcast(df)`. It forces the strategy and avoids the shuffle cost.

---

## Configuration Reference
Key properties for tuning AQE Skew Join:
```python
# Enable AQE
spark.sql.adaptive.enabled = true
spark.sql.adaptive.skewJoin.enabled = true

# Define what constitutes "Skew"
spark.sql.adaptive.skewJoin.skewedPartitionFactor = 5  # Partition is 5x larger than median
spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes = 256MB # Minimum size to split
```
