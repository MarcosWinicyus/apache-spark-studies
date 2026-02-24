# Theme 8: Preparing for Links - Bucketing

## Overview
Bucketing is a "Physical Layout" optimization. You pre-hash and pre-sort data into fixed buckets (files) by a join key.

## Scenarios
We join two tables A and B.
1.  **Standard**: Both tables are shuffled (Exchange) and sorted (Sort) at runtime. Expensive.
2.  **Bucketed**: Tables are saved with `bucketBy("key")`. Spark skips the Shuffle and Sort.

## Production Nuances & Pro-Tips

### 1. The Pre-Sort Investment
**Nuance**: Writing bucketed data is **Slow**. It requires a complex shuffle and sort during write.
- **Payoff**: Only worth it if you Query/Join this dataset **multiple times**. If you write once and read once, you lost time.

### 2. Bucket Count Alignment
**Tip**: For the optimization to kick in fully (SortMergeJoin skipping both Shuffle and Sort), both tables usually need the **same number of buckets** (or multiples).
- If Table A has 50 buckets and Table B has 50 buckets, it's a perfect 1:1 match. Fastest.

### 3. The "Small File" Trap
**Critical**: `bucketBy(100)` creates *at least* 100 files (one per bucket). If you have small data, you create 100 tiny files.
- **Rule**: Bucketing is for Terabyte-scale tables where you control the layout strictly. Avoid for small/medium data.

---
**Run It**: `Manage Script > Theme 8`
**Check UI**: The Optimized plan should contain **NO** `Exchange` operator between the Scan and the Join.
