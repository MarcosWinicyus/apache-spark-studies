# Theme 5: The Double-Edged Sword - Caching

## Overview
`.cache()` or `.persist()` allows you to save an intermediate DataFrame in Memory (and/or Disk) to avoid re-computing it.

## Scenarios
We simulate a "Heavy Feature Engineering" pipeline (Explode + Math UDF + Sort).
1. **No Cache**: We run two aggregations. Spark re-runs the heavy pipeline twice.
2. **With Cache**: We run two aggregations. Spark runs the pipeline once, stores it, and the second run is instant.

## Production Nuances & Pro-Tips

### 1. Cache is NOT free
**Nuance**: Caching requires **Serialization** (CPU) and **Storage** (RAM).
- If your transformation is simple (e.g., `filter`), caching might be *slower* than just reading CSV again.
- **Rule of Thumb**: Only cache if you perform **Heavy Computing** (complex UDFs, Joins) AND you reuse the result **multiple times**.

### 2. The "Spill" Risk
**Nuance**: If you cache a 50GB dataset on a cluster with 30GB RAM, Spark will spill the rest to Disk.
- **Disk Spill** is slow. Sometimes slower than re-computing.
- **Tip**: Monitor the "Storage" tab. If `% Cached` is < 100% and Disk is involved, check if you really need all that data.

### 3. Unpersist!
**Tip**: In long-running jobs (or notebooks), `df.unpersist()` when you are done. Otherwise, you pollute the RAM for subsequent steps, causing GC overhead.

---
**Run It**: `Manage Script > Theme 5` (Select No Cache then Cache).
**Check UI**: Look at the "Storage" tab to see your cached RDD.
