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
        .appName("Theme 6: Skew Problem (AQE Off)") \
        .config("spark.sql.adaptive.enabled", "false") \
        .config("spark.sql.autoBroadcastJoinThreshold", -1) \
        .config("spark.eventLog.enabled", "true") \
        .config("spark.eventLog.dir", "file:///opt/spark/events") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")

    print("\n" + "="*50)
    print("LIVE UI: http://localhost:4041")
    print("="*50 + "\n")

    print(">> Key Concept: AQE is OFF and Broadcast is DISABLED.")
    print(">> Key Concept: This forces SortMergeJoin, which is sensitive to data skew.")
    print(">> Goal: See STRAGGLERS — tasks that take much longer than others.")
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
        
        # Amplify Skew for '112xx'
        popular_zip = "112xx" 
        print(f"Amplifying Skew for Zip Code {popular_zip} (10x duplication)...")
        print(">> Why: We artificially duplicate rows for one Zip Code to simulate real-world skew.")
        print(">> Why: In production, skew happens naturally (e.g., NY has more transactions than WY).")
        
        popular_rejected = df_rejected.filter(F.col("zip_code_rej") == popular_zip)
        skewed_rejected = df_rejected
        
        # Duplicate 10 times (Safe limit to avoid OOM but induce lag)
        for _ in range(10):
             skewed_rejected = skewed_rejected.union(popular_rejected)
        
        print(f"Rejected Count after Amplification: {skewed_rejected.count()}")

        # CPU Intensive UDF (Logarithmic Loop)
        print("Defining CPU Intensive UDF...")
        @F.udf(returnType=FloatType())
        def complex_scoring(amount):
            import math
            val = 0.0
            if amount:
                try:
                    # 500 iterations of math ops
                    for i in range(500):
                        val += math.log(float(amount) + i + 1.0)
                except:
                    pass
            return val

        print("\n" + "="*50)
        print("STARTING SKEWED JOIN (AQE OFF)")
        print("="*50)
        print(">> Observe: Some tasks will take MUCH longer than others (STRAGGLERS).")
        print(">> Observe: In Spark UI > Stages > Tasks, compare Min/Median/Max duration.")
        print(">> Observe: The partition handling '112xx' will be the SLOWEST.")
        print(">> Why: All '112xx' rows land on ONE reducer = one overloaded task.")
        
        joined = df_accepted.join(skewed_rejected, df_accepted.zip_code == skewed_rejected.zip_code_rej) \
            .withColumn("processed_score", complex_scoring(F.col("loan_amnt")))
        
        output_path = "/opt/spark/work-dir/data/outputs/theme_06/skewed_join_problem"
        print(f"Saving output to {output_path}...")
        
        start_time = time.time()
        joined.limit(1000).write.mode("overwrite").csv(output_path)
        end_time = time.time()
        
        print(f"Execution Time: {end_time - start_time:.2f} seconds")
        print("\n>> Takeaway: Note this time. Run job_06b (AQE ON) next and compare!")
        print(">> Takeaway: Check the UI — one task dominated the execution time.")
        print("Job Completed.")

    except Exception as e:
        print(f"Error: {e}")
        
    spark.stop()

if __name__ == "__main__":
    main()
