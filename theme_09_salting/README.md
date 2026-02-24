# Theme 9: The Nuclear Option - Salting

## Overview
Salting is a manual technique to fix Data Skew when AQE (Theme 6) cannot or does not solve it. It involves adding a random key (Salt) to redistribute skewed keys.

## Scenarios
We solve the skew "112xx" problem manually:
1.  **Salt Skewed Side**: Add `Random(0-4)` to the zip code. `112xx` becomes `112xx_0`, `112xx_1`...
2.  **Explode Other Side**: Duplicate every matching row 5 times (`0-4`) to match all possible salts.
3.  **Join**: Now `112xx` is effectively processed by 5 executors instead of 1.

## Production Nuances & Pro-Tips

### 1. Data Explosion Cost
**Nuance**: Salting requires **Exploding** the dimension table (Accepted Loans).
- If your dimension table is huge, you are generating massive duplicate data (I/O usage).
- **Trade-off**: You trade "Disk/CPU Space" for "Concurrency/Speed".

### 2. When to use?
**Tip**: Since Spark 3.0, **AQE Skew Join (Theme 6)** solves 90% of cases automatically without explosion.
- Use Salting **only if**:
    - You are on Spark 2.x.
    - The Skew is so extreme that even AQE splits are too big.
    - You need to distribute a `GroupBy` (not a Join) - AQE handles Joins well, but Skewed Aggregations (`groupBy().count()`) sometimes still need partial aggregation or salting.

### 3. Salt Factor
**Tip**: How much to salt? Start small. Salt Factor 5-10 is usually enough to kill the straggler without exploding the data size too much.

---
**Run It**: `Manage Script > Theme 9`
**Check UI**: You won't see "Skew" indicators, but you will see balanced task durations in the Stage.
