from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import FloatType
import time
import os
import sys

# Add parent directory to path to import common modules
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

def main():
    spark = SparkSession.builder \
        .appName("Theme 6: Skew Fixed (AQE On)") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.skewJoin.enabled", "true") \
        .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "1.1") \
        .config("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "64KB") \
        .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "64KB") \
        .config("spark.sql.autoBroadcastJoinThreshold", -1) \
        .config("spark.eventLog.enabled", "true") \
        .config("spark.eventLog.dir", "file:///opt/spark/events") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")

    print("\n" + "="*50)
    print("LIVE UI: http://localhost:4041")
    print("="*50 + "\n")

    print(">> Key Concept: AQE is ON with aggressive skew thresholds.")
    print(">> Key Concept: AQE detects large partitions at runtime and SPLITS them.")
    print(">> Config: skewedPartitionFactor=1.1 (detect skew easily).")
    print(">> Config: skewedPartitionThresholdInBytes=64KB (very low threshold for this lab).")
    print(">> Goal: Same data as job_06a, but AQE should eliminate the straggler.")
    print("")

    accepted_path = "/opt/spark/work-dir/data/financial/lending_club/accepted_2007_to_2018Q4.csv"
    rejected_path = "/opt/spark/work-dir/data/financial/lending_club/rejected_2007_to_2018Q4.csv"
    
    print(f"Reading Financial Data...")
    try:
        df_accepted = spark.read.option("header", "true").option("inferSchema", "true").csv(accepted_path)
        df_rejected = spark.read.option("header", "true").option("inferSchema", "true").csv(rejected_path)
        
        # Select relevant columns
        df_accepted = df_accepted.select("id", "loan_amnt", "zip_code", "grade")
        df_rejected = df_rejected.select("Amount Requested", "Risk_Score", "Zip Code").withColumnRenamed("Zip Code", "zip_code_rej")
        
        # Amplify Skew for '112xx' (SAME as Problem job)
        popular_zip = "112xx" 
        print(f"Amplifying Skew for Zip Code {popular_zip} (10x duplication)...")
        
        popular_rejected = df_rejected.filter(F.col("zip_code_rej") == popular_zip)
        skewed_rejected = df_rejected
        
        # Duplicate 10 times
        for _ in range(10):
             skewed_rejected = skewed_rejected.union(popular_rejected)
        
        print(f"Rejected Count after Amplification: {skewed_rejected.count()}")

        # CPU Intensive UDF (SAME as Problem job)
        print("Defining CPU Intensive UDF...")
        @F.udf(returnType=FloatType())
        def complex_scoring(amount):
            import math
            val = 0.0
            if amount:
                try:
                    for i in range(500):
                        val += math.log(float(amount) + i + 1.0)
                except:
                    pass
            return val

        print("\n" + "="*50)
        print("STARTING SKEWED JOIN (AQE ON)")
        print("="*50)
        print(">> Observe: AQE will detect the large '112xx' partition and split it into smaller ones.")
        print(">> Observe: In Spark UI > SQL tab, look for 'CustomShuffleReader' or 'AQEShuffleRead'.")
        print(">> Observe: Task durations should be MUCH more uniform than job_06a.")
        print(">> Observe: The total execution time should be FASTER than AQE Off.")
        
        joined = df_accepted.join(skewed_rejected, df_accepted.zip_code == skewed_rejected.zip_code_rej) \
            .withColumn("processed_score", complex_scoring(F.col("loan_amnt")))
        
        output_path = "/opt/spark/work-dir/data/outputs/theme_06/skewed_join_fixed"
        print(f"Saving output to {output_path}...")
        
        start_time = time.time()
        joined.limit(1000).write.mode("overwrite").csv(output_path)
        end_time = time.time()
        
        print(f"Execution Time: {end_time - start_time:.2f} seconds")
        print("\n>> Takeaway: Compare this time to job_06a (AQE Off). Should be faster.")
        print(">> Takeaway: Check Tasks tab — Min/Median/Max should be more uniform now.")
        print(">> Takeaway: AQE is the preferred solution for skew. Use Salting (Theme 9) only when AQE is insufficient.")
        print("Job Completed.")

    except Exception as e:
        print(f"Error: {e}")
        
    spark.stop()

if __name__ == "__main__":
    main()
