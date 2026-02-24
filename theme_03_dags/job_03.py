from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import time
import os
import sys

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def main():
    spark = SparkSession.builder \
        .appName("Theme 3: DAG Anatomy") \
        .config("spark.sql.adaptive.enabled", "false") \
        .config("spark.eventLog.enabled", "true") \
        .config("spark.eventLog.dir", "file:///opt/spark/events") \
        .getOrCreate() # AQE off to keep DAG simple/predictable
    
    spark.sparkContext.setLogLevel("ERROR")

    print("\n" + "="*50)
    print("LIVE UI: http://localhost:4040")
    print("="*50 + "\n")

    # Lending Club Data (Accepted Loans)
    input_path = "/opt/spark/work-dir/data/financial/lending_club/accepted_2007_to_2018Q4.csv"
    output_base = "/opt/spark/work-dir/data/outputs/theme_03"
    
    print(f"Reading data from {input_path}...")
    print(">> Key Concept: AQE is OFF to keep the DAG simple and predictable for analysis.")
    df = spark.read.option("header", "true").option("inferSchema", "true").csv(input_path)

    # ----------------------------------------------------------
    # 1. Narrow Transformation
    # ----------------------------------------------------------
    # Filter: Grade 'A' only. No Shuffle required.
    print("\n" + "-"*50)
    print("SCENARIO 1: Narrow Transformation (Filter)")
    print("-"*50)
    print(">> Key Concept: A NARROW transformation does NOT require data movement between partitions.")
    print(">> Key Concept: Each partition processes its own data independently (map-only).")
    print(">> Observe: In the Spark UI > Stages, this job will have only 1 Stage (no shuffle boundary).")
    narrow_df = df.filter(df.grade == 'A').select("id", "loan_amnt", "grade", "int_rate")
    
    narrow_out = f"{output_base}/narrow"
    print(f"Saving Narrow result to {narrow_out}...")
    start_time_narrow = time.time()
    narrow_df.write.mode("overwrite").csv(narrow_out)
    end_time_narrow = time.time()
    print(f"Narrow Job Completed. Execution Time: {end_time_narrow - start_time_narrow:.2f} seconds")
    print(">> Observe: Check the DAG in the Spark UI. There should be NO 'Exchange' node (no shuffle).")
    print(">> Observe: All tasks ran in parallel within a single stage.")

    # ----------------------------------------------------------
    # 2. Wide Transformation
    # ----------------------------------------------------------
    # GroupBy: Average Loan Amount per Grade. Requires Shuffle.
    print("\n" + "-"*50)
    print("SCENARIO 2: Wide Transformation (GroupBy)")
    print("-"*50)
    print(">> Key Concept: A WIDE transformation requires data to move between partitions (SHUFFLE).")
    print(">> Key Concept: GroupBy needs all rows with the same key on the same partition.")
    print(">> Observe: In the Spark UI > Stages, this job will have 2+ Stages (shuffle boundary).")
    print(">> Observe: Look for 'Exchange' in the DAG — that's the shuffle operation.")
    wide_df = df.groupBy("grade").avg("loan_amnt")
    
    wide_out = f"{output_base}/wide"
    print(f"Saving Wide result to {wide_out}...")
    start_time_wide = time.time()
    wide_df.write.mode("overwrite").csv(wide_out)
    end_time_wide = time.time()
    print(f"Wide Job Completed. Execution Time: {end_time_wide - start_time_wide:.2f} seconds")
    print(">> Observe: Compare execution times. Wide is slower due to the shuffle cost.")
    print(">> Observe: In the DAG, notice how the Wide job has MORE stages than the Narrow job.")
    
    print("\n" + "="*50)
    print("SUMMARY")
    print("="*50)
    print(">> Narrow (Filter): 1 Stage, no data movement, fast.")
    print(">> Wide (GroupBy): 2+ Stages, shuffle required, slower.")
    print(">> Takeaway: Minimize shuffles! Every 'Exchange' in the plan is network I/O cost.")
    print("\nJob Completed.")
    print("Check the Spark History Server at http://localhost:18080 to compare the DAGs.")
    
    spark.stop()

if __name__ == "__main__":
    main()
