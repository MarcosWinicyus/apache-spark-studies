# Theme 2: Reading Spark Errors - Error Analysis

## Overview
A gallery of classic Spark crashes. Ordered from **Most Common** to **Complex**. Learning to read Spark stack traces is essential for debugging in production.

---

## Error Catalog

### 1. Analysis Exception - Path Not Found (`job_02_error_01_path.py`)
*   **Context**: You typo'd the input path or permissions are wrong.
*   **Log**: `pkgs.org.apache.spark.sql.AnalysisException: Path does not exist`
*   **Fix**: Check `gsutil ls` or `hadoop fs -ls`.

### 2. Analysis Exception - Column Error (`job_02_error_02_column.py`)
*   **Context**: You selected `df.select("client_id")` but the column is `ClientId` (Case Sensitive).
*   **Log**: `AnalysisException: cannot resolve 'client_id' given input columns: [ClientId, ...]`
*   **Fix**: Check `df.printSchema()`.

### 3. UDF Failure - Python Exception (`job_02_error_03_udf.py`)
*   **Context**: Your Python logic crashed (e.g., Division by Zero, NoneType attribute).
*   **Log**: Big Java StackTrace -> `SparkException` -> **Scroll Down** -> `Py4JJavaError` -> `ZeroDivisionError`.
*   **Fix**: Wrap UDFs in `try/except` or handle Nulls explicitly.

### 4. Driver OOM (`job_02_error_04_driver_oom.py`)
*   **Context**: You did `df.collect()` on a big dataset to print it. Puts everything in the Driver's RAM.
*   **Log**: `java.lang.OutOfMemoryError: Java heap space` (Driver crashes).
*   **Fix**: Use `df.show()`, `df.take()`, or write to disk. **Never** collect in prod.

### 5. Executor OOM (`job_02_error_05_executor_oom.py`)
*   **Context**: Data Explosion (Cross Join) or Skew. The Worker runs out of RAM.
*   **Log**: `Container killed by YARN for exceeding memory limits` or `ExecutorLostFailure`.
*   **Fix**: Check logic for Cartesian Products or tune `spark.executor.memory`.

### 6. Serialization Error (`job_02_error_06_serialization.py`)
*   **Context**: You tried to use a "Socket", "DB Connection", or "Open File" inside a UDF mapped over partitions.
*   **Log**: `PicklingError: Could not serialize object`.
*   **Fix**: Initialize connections *inside* the function (use `mapPartitions`), not outside.

---

## How to Run
Use `./manage_studies.sh` -> **Option 2**.
- Choose **a-f)** to trigger specific crashes and practice reading the logs.
