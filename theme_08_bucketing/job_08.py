from pyspark.sql import SparkSession
import shutil
import time
import os

def main():
    spark = SparkSession.builder \
        .appName("Theme 8: Bucketing (Real Data)") \
        .config("spark.sql.warehouse.dir", "/opt/spark/work-dir/data/spark-warehouse") \
        .enableHiveSupport() \
        .config("spark.eventLog.enabled", "true") \
        .config("spark.eventLog.dir", "file:///opt/spark/events") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")

    print("\n" + "="*50)
    print("LIVE UI: http://localhost:4040")
    print("="*50 + "\n")
    # Force Disable Broadcast to ensure we are comparing SortMergeJoins
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1) 
    
    print(">> Key Concept: Bucketing PRE-SHUFFLES and PRE-SORTS data on disk by the join key.")
    print(">> Key Concept: At read time, Spark knows data is already shuffled — no Exchange needed!")
    print(">> Trade-off: Slower WRITE (pre-shuffle cost) for faster READ (no runtime shuffle).")
    print(">> Goal: Compare a Standard Join (with Exchange) vs a Bucketed Join (without Exchange).")
    print("")

    # Financial Data Paths
    input_path = "/opt/spark/work-dir/data/financial/lending_club/accepted_2007_to_2018Q4.csv"
    
    print(f"Reading Financial Data...")
    try:
        df = spark.read.option("header", "true").option("inferSchema", "true").csv(input_path)
        
        # We will separate the data into two tables to simulate a join
        # Table 1: Loans (id, amount, grade)
        # Table 2: Interest Details (id, int_rate, installment)
        
        loans = df.select("id", "loan_amnt", "grade").where("id is not null")
        details = df.select("id", "int_rate", "installment").where("id is not null")
        
        # 1. Write Standard Tables
        print("Writing Standard Tables...")
        print(">> Observe: This is a regular write — no pre-shuffling happens here.")
        loans.write.mode("overwrite").saveAsTable("loans_std")
        details.write.mode("overwrite").saveAsTable("details_std")
        
        # 2. Write Bucketed Tables
        # Bucket by JOIN KEY: id
        print("\nWriting Bucketed Tables (Pre-Shuffling by 'id')...")
        print(">> Observe: This WRITE will be slower because Spark hash-partitions and sorts the data.")
        print(">> Why: 8 buckets = data will be distributed into 8 files, each sorted by 'id'.")
        loans.write.mode("overwrite").bucketBy(8, "id").sortBy("id").saveAsTable("loans_bucketed")
        details.write.mode("overwrite").bucketBy(8, "id").sortBy("id").saveAsTable("details_bucketed")
        
        # JOIN 1: Standard
        print("\n" + "="*50)
        print("PLAN 1: STANDARD JOIN")
        print("="*50)
        print(">> Observe: Look for 'Exchange hashpartitioning' — this is the runtime shuffle.")
        print(">> Observe: Both tables need to be shuffled and sorted before joining.")
        std_join = spark.sql("""
            SELECT l.id, l.loan_amnt, d.int_rate
            FROM loans_std l
            JOIN details_std d ON l.id = d.id
        """)
        std_join.explain()
        
        # JOIN 2: Bucketed
        print("\n" + "="*50)
        print("PLAN 2: BUCKETED JOIN")
        print("="*50)
        print(">> Observe: NO 'Exchange' node in the plan! Data is already pre-shuffled.")
        print(">> Observe: SortMergeJoin reads directly from bucketed files — zero shuffle cost.")
        bucket_join = spark.sql("""
            SELECT l.id, l.loan_amnt, d.int_rate
            FROM loans_bucketed l
            JOIN details_bucketed d ON l.id = d.id
        """)
        bucket_join.explain()
        
        print("\nComparison Complete.")
        
        output_path = "/opt/spark/work-dir/data/outputs/theme_08/bucketed_result"
        print(f"Saving sample output to {output_path}...")
        start_time = time.time()
        bucket_join.limit(100).write.mode("overwrite").csv(output_path)
        end_time = time.time()
        print(f"Execution Time (Write): {end_time - start_time:.2f} seconds")
        
    except Exception as e:
        print(f"Error: {e}")

    
    print("\n" + "="*50)
    print("SUMMARY")
    print("="*50)
    print(">> Takeaway: Standard Join = Exchange (shuffle) at read time. Flexible but slow.")
    print(">> Takeaway: Bucketed Join = No Exchange. Fast reads, but slow writes (one-time cost).")
    print(">> Takeaway: Use bucketing when joins on the same key happen frequently.")
    print(">> Caution: Both tables MUST have the same number of buckets for this to work.")
    print("\nJob Completed.")
    print("Compare the two plans above: one has Exchange, the other doesn't.")

    spark.stop()

if __name__ == "__main__":
    main()
