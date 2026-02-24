from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import time
import os
import sys

# Add parent directory to path to import common modules
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

def main():
    spark = SparkSession.builder \
        .appName("Theme 1: Query Plans (Advanced)") \
        .config("spark.eventLog.enabled", "true") \
        .config("spark.eventLog.dir", "file:///opt/spark/events") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")
    
    # Force SortMergeJoin even for small data (for educational visualization)
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
    
    print("\n" + "="*50)
    print("LIVE UI: http://localhost:4040")
    print("="*50 + "\n")

    # Use Lending Club Data
    accepted_path = "/opt/spark/work-dir/data/financial/lending_club/accepted_2007_to_2018Q4.csv"
    rejected_path = "/opt/spark/work-dir/data/financial/lending_club/rejected_2007_to_2018Q4.csv"
    
    print(f"Reading data from {accepted_path}...")
    # Read without inferSchema (faster) and limit data size for the exercise
    df_acc = spark.read.option("header", "true").csv(accepted_path).limit(10000)
    df_rej = spark.read.option("header", "true").csv(rejected_path).limit(10000)
    
    # ==========================================================
    # PLAN 1: Simple Filter & Project (Narrow Transformation)
    # ==========================================================
    # Goal: See 'Filter' and 'Project' operators.
    print("\n" + "-"*50)
    print("SCENARIO 1: The 'Scan & Filter' (Narrow)")
    print("-" * 50)
    
    df_filtered = df_acc.filter("loan_status = 'Fully Paid'") \
                        .select("loan_amnt", "grade", "term", "int_rate")
                        
    print(">> Explain: Look for 'PushedFilters' in FileScan to see if Spark optimized the read.")
    df_filtered.explain()

    # ==========================================================
    # PLAN 2: Aggregation (Wide Transformation)
    # ==========================================================
    # Goal: See 'HashAggregate' and 'Exchange' (Shuffle).
    print("\n" + "-"*50)
    print("SCENARIO 2: The 'GroupBy' (Wide)")
    print("-" * 50)
    
    df_grouped = df_acc.groupBy("grade").count()
    
    print(">> Explain: Look for 'HashAggregate' and 'Exchange hashpartitioning'.")
    df_grouped.explain()
    
    # ==========================================================
    # PLAN 3: Join (Complex Wide Transformation)
    # ==========================================================
    # Goal: See 'SortMergeJoin' and inputs being sorted.
    print("\n" + "-"*50)
    print("SCENARIO 3: The 'Join' (Complex)")
    print("-" * 50)
             
    # Rename for clarity
    df_rej_renamed = df_rej.withColumnRenamed("Zip Code", "zip_code_rej")
    
    # Join on Zip Code
    df_joined = df_acc.join(df_rej_renamed, df_acc.zip_code == df_rej_renamed.zip_code_rej, "inner")
    
    print(">> Explain: Look for 'SortMergeJoin', 'Sort', and 'Exchange'.")
    df_joined.explain()

    print("Job Completed.")
    print("Go to http://localhost:18080 (History Server) -> SQL Tab to visualize these 3 plans graphically.")
    
    spark.stop()

if __name__ == "__main__":
    main()
