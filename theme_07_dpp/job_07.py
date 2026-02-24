from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import time
import os
import shutil

def main():
    spark = SparkSession.builder \
        .appName("Theme 7: DPP (Real Data)") \
        .config("spark.sql.optimizer.dynamicPartitionPruning.enabled", "true") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.eventLog.enabled", "true") \
        .config("spark.eventLog.dir", "file:///opt/spark/events") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")

    print("\n" + "="*50)
    print("LIVE UI: http://localhost:4040")
    print("="*50 + "\n")

    print(">> Key Concept: Dynamic Partition Pruning (DPP) skips reading irrelevant partitions.")
    print(">> Key Concept: When a Fact table (partitioned) is joined with a Dimension table (filtered),")
    print(">>   Spark can push the filter DOWN into the Fact table scan, reading only matching partitions.")
    print(">> Goal: Join a partitioned Loans table with a small Regions table and see partition pruning.")
    print("")

    # Paths
    input_path = "/opt/spark/work-dir/data/financial/lending_club/accepted_2007_to_2018Q4.csv"
    output_base = "/opt/spark/work-dir/data/outputs/theme_07"
    partitioned_path = f"{output_base}/loans_by_state"
    
    print(f"Reading Financial Data from {input_path}...")
    
    # 1. Prepare Data
    # We want to demonstrate pruning files based on a Join filter.
    # We will write the Lending Club data partitioned by 'addr_state'
    
    # Check if partitioned data already exists to save time, else create it
    # For idempotency, we'll write if not exists, but for this demo, let's just write a subset to be fast.
    
    try:
        df = spark.read.option("header", "true").option("inferSchema", "true").csv(input_path)
        
        # Select relevant cols and filter null states
        loans = df.select("id", "loan_amnt", "grade", "addr_state").where("addr_state is not null")
        
        print("Writing Data Partitioned by State (addr_state)...")
        print(">> Why: Partitioning by addr_state creates one folder per state (e.g., addr_state=CA/).")
        print(">> Why: DPP can then SKIP folders that don't match the join filter.")
        loans.limit(50000).write.mode("overwrite").partitionBy("addr_state").parquet(partitioned_path)
        
        # 2. Read back the partitioned data (Fact Table)
        loans_fact = spark.read.parquet(partitioned_path)
        
        # 3. Create a Dimension DataFrame (Target States)
        # Let's pretend we only want to analyze West Coast states: CA, OR, WA
        target_states_data = [("CA", "West Coast"), ("WA", "West Coast"), ("OR", "West Coast")]
        regions_dim = spark.createDataFrame(target_states_data, ["state_code", "region"])
        
        # 4. Join: Fact (Partitioned) JOIN Dim (Filtered)
        # Spark should push the "state_code" filter into the scan of loans_fact (DPP)
        
        print("\n" + "="*50)
        print("EXECUTING JOIN WITH DPP")
        print("="*50)
        print(">> Key Concept: The Dimension table (regions_dim) has only 3 states: CA, WA, OR.")
        print(">> Key Concept: DPP should push this filter into the Fact table scan.")
        print(">> Observe: Only ~3 partitions should be read instead of all ~50 state partitions.")
        
        # We filter the dim table implicitly or explicitly. 
        # Here we just join. The dim table IS the filter because it only contains 3 states.
        
        joined = loans_fact.join(regions_dim, loans_fact.addr_state == regions_dim.state_code)
        
        # Explain
        print("\n" + "-"*50)
        print("PHYSICAL PLAN")
        print("-"*50)
        print(">> Observe: Look for 'PartitionFilters' in the FileScan node.")
        print(">> Observe: It should list the 3 states (CA, WA, OR) as filters.")
        print(">> Observe: If DPP works, 'DynamicPruningExpression' appears in the plan.")
        joined.explain(extended=True)
        
        # Action
        print("Executing Action (Count)...")
        start_time = time.time()
        count = joined.count()
        end_time = time.time()
        print(f"Execution Time (Count): {end_time - start_time:.2f} seconds")
        print(f"\nTotal Loans in West Coast: {count}")
        
        print("\n>> Observe: In Spark UI > SQL tab > Scan Parquet, check 'number of files read'.")
        print(">> Observe: Should be ~3 (not 50). This proves DPP skipped irrelevant partitions.")
        print(">> Takeaway: DPP requires physical partitioning. It doesn't work with non-partitioned tables.")
        print(">> Takeaway: Choose your partition key wisely — a column you frequently filter/join on.")
        
    except Exception as e:
        print(f"Error: {e}")

    print("Job Completed.")
    print("Check the Spark History Server at http://localhost:18080 to verify Dynamic Partition Pruning.")

    spark.stop()

if __name__ == "__main__":
    main()
