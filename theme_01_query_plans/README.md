# Theme 1: The Engine Room - Query Plans

## Overview
Understanding how your Python code becomes a Physical Execution Plan is the foundation of Spark optimization.

---

## The 3 Scenarios (`job_01.py`)
1.  **Narrow Transformation (Filter)**: Shows `PushedFilters`. The most efficient operation.
2.  **Wide Transformation (Aggregate)**: Shows `HashAggregate` and `Exchange` (Shuffle).
3.  **Complex Transformation (Join)**: Shows `SortMergeJoin`, requiring `Sort` and `Exchange`.

## Production Nuances
1.  **PushedFilters**: Always check if your filter is happening at the Source (DB/Parquet) or in Spark (Memory). Source is faster.
2.  **SortMergeJoin**: The default for big data. If you see this for small tables, you missed an opportunity to Broadcast.

---

## How to Run
Use `./manage_studies.sh` -> **Option 1**.
