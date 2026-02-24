from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import os
import sys

# Add parent directory
sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

def main():
    # Limit Executor Memory to ensure it crashes
    spark = SparkSession.builder \
        .appName("Theme 2: Error (Executor OOM)") \
        .config("spark.executor.memory", "400m") \
        .config("spark.memory.fraction", "0.6") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")
    print("\n" + "="*50)
    print("SCENARIO: Executor OOM (Data Spill/Memory Overflow)")
    print("EXPECTED RESULT: ExecutorLostFailure / Java heap space / Container killed")
    print("LESSON: 'collect_list' or massive skew can blow up a single executor's memory.")
    print("="*50 + "\n")

    # 1. Create a dataset that is definitely larger than 512MB when materialized
    # 200k rows * 2KB string = ~400MB. 
    # Plus object overhead (PySpark + JVM) -> Should easily crash a 400MB container.
    print("Generating memory-heavy dataset...")
    df = spark.range(0, 200000).withColumn("heavy_column", F.lpad(F.lit("a"), 2000, "a"))

    print("Forcing all data into a SINGLE partition (Skew)...")
    # This forces one executor to process EVERYTHING
    df_skewed = df.repartition(1)
    
    print("Attempting to materialize list in memory (collect_list)...")
    print("... CRASH IMMINENT ...")
    
    # Aggregation requires holding data in memory buffers
    # output action 'count' forces execution
    df_skewed.agg(F.collect_list("heavy_column")).count()

    spark.stop()

if __name__ == "__main__":
    main()
