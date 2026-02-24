from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import os
import sys

# Add parent directory
sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

def main():
    # Limiting Driver Memory to ensure it crashes fast
    spark = SparkSession.builder \
        .appName("Theme 2: Error (Driver OOM)") \
        .config("spark.driver.memory", "512m") \
        .config("spark.eventLog.enabled", "true") \
        .config("spark.eventLog.dir", "file:///opt/spark/events") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")
    print("\n" + "="*50)
    print("SCENARIO: Driver OOM (Collect huge data)")
    print("EXPECTED RESULT: java.lang.OutOfMemoryError: Java heap space")
    print("LESSON: Never use .collect() on production dataframes. Use .take(N) or write to disk.")
    print("="*50 + "\n")

    accepted_path = "/opt/spark/work-dir/data/financial/lending_club/accepted_2007_to_2018Q4.csv"
    
    print(f"Reading big file: {accepted_path}")
    df = spark.read.option("header", "true").option("inferSchema", "true").csv(accepted_path)
    
    print("Exploding data to guarantee crash...")
    df_exploded = df.select("id").withColumn("dummy", F.explode(F.array([F.lit(x) for x in range(10)])))
    
    print(f"Attempting to COLLECT {df_exploded.count()} rows to the Driver...")
    print("(This loads ALL data into the Driver's RAM)")
    print("... CRASH IMMINENT ...")
    
    # This will kill the Driver JVM
    rows = df_exploded.collect()
    print(f"Success? Collected {len(rows)} rows.")

    spark.stop()

if __name__ == "__main__":
    main()
