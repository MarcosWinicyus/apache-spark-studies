# Theme 7: Smart Scans - Dynamic Partition Pruning (DPP)

## Overview
The fastest data usage is **Skipping Data**. DPP allows Spark to read only the specific "folders" (partitions) of a large Fact table based on the filter applied to a small Dimension table.

## Scenarios
We Join a `Sales` table (Partitioned by Date) with an `Items` table (Filtered by Category).
- **DPP**: Spark figures out which "Dates" correspond to that "Category" and *only reads* those folders from Sales.

## Production Nuances & Pro-Tips

### 1. Partitioning is Key
**Nuance**: DPP **only** works if the big table is Physically Partitioned (e.g., saved as `parquet/date=2023-01-01`).
- If you just have a `date` column in a single CSV file, DPP cannot help. Spark must scan the file.

### 2. Predicate Pushdown vs DPP
- **Pushdown**: "I know the filter value (e.g., id=5) before the job starts."
- **DPP**: "I won't know the filter values until I read the *other* table." Spark inserts a subquery at runtime to fetch the list of values to prune partitions.

### 3. Over-Partitioning
**Tip**: Don't partition by high-cardinality columns (e.g., `User_ID`). You'll create millions of small files ("Small File Problem"), which kills NameNode performance and listing speeds. Partition by low-cardinality keys (Date, Country).

---
**Run It**: `Manage Script > Theme 7`
**Check UI**: In the SQL Plan, look for `PartitionFilters` on the Scan node of the large table.
