from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
import time
import sys

def main():
    spark = SparkSession.builder \
        .appName("Theme 9: Salting (Real Data)") \
        .config("spark.sql.adaptive.enabled", "false") \
        .config("spark.sql.autoBroadcastJoinThreshold", -1) \
        .config("spark.eventLog.enabled", "true") \
        .config("spark.eventLog.dir", "file:///opt/spark/events") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")

    print("\n" + "="*50)
    print("LIVE UI: http://localhost:4040")
    print("="*50 + "\n")

    print(">> Key Concept: Salting is a MANUAL technique to fix data skew.")
    print(">> Key Concept: Use it when AQE (Theme 6) cannot solve the problem.")
    print(">> Key Concept: AQE is OFF here to prove Salting works independently.")
    print(">> Trade-off: Salting EXPLODES data size (more I/O) but distributes load evenly.")
    print("")

    # Financial Data Paths
    accepted_path = "/opt/spark/work-dir/data/financial/lending_club/accepted_2007_to_2018Q4.csv"
    rejected_path = "/opt/spark/work-dir/data/financial/lending_club/rejected_2007_to_2018Q4.csv"
    
    print(f"Reading Financial Data...")
    
    try:
        # Load Data
        df_accepted = spark.read.option("header", "true").option("inferSchema", "true").csv(accepted_path)
        df_rejected = spark.read.option("header", "true").option("inferSchema", "true").csv(rejected_path)

        # Select relevant columns for Join
        df_accepted = df_accepted.select("id", "loan_amnt", "zip_code", "grade")
        df_rejected = df_rejected.select("Amount Requested", "Risk_Score", "Zip Code").withColumnRenamed("Zip Code", "zip_code_rej")
        
        # Amplify Skew (Same as Theme 6)
        popular_zip = "112xx" 
        print(f"Amplifying Skew for Zip Code {popular_zip}...")
        
        popular_rejected = df_rejected.filter(F.col("zip_code_rej") == popular_zip)
        skewed_rejected = df_rejected
        # Duplicate 10 times (Reduced from 50 to avoid OOM)
        for _ in range(10):
             skewed_rejected = skewed_rejected.union(popular_rejected)
        
        print(f"Skewed Table Count (Rejected): {skewed_rejected.count()}")
        
        # ==============================================================================
        # SALTING TECHNIQUE
        # ==============================================================================
        # Problem: 'skewed_rejected' has too many rows for '112xx'. 
        # A standard join puts all '112xx' into one reducer.
        # Solution:
        # 1. Salt the Skewed Table (Rejected): Split '112xx' into N smaller buckets.
        # 2. Explode the Non-Skewed Table (Accepted): Replicate each 'Accepted' row N times to match all buckets.
        
        SALT_FACTOR = 5 
        print(f"\n" + "="*50)
        print(f"SALTING TECHNIQUE (Factor: {SALT_FACTOR})")
        print("="*50)
        print(">> Step 1: SALT the skewed table — add a random int [0, N) to each row.")
        print(">> Step 2: EXPLODE the non-skewed table — replicate each row N times (one per salt).")
        print(">> Step 3: JOIN on (key + salt) — distributes '112xx' across N reducers instead of 1.")
        print("")
        
        # 1. Salt the Skewed Table (Rejected)
        # We add a random integer from 0 to SALT_FACTOR-1
        print("-"*50)
        print("Step 1: SALT the Skewed Table (Rejected)")
        print("-"*50)
        print(">> Adding random integer [0-4] to each row in the skewed table.")
        print(">> This SPLITS the hot key '112xx' into 5 sub-keys: ('112xx', 0), ('112xx', 1), ... ('112xx', 4).")
        salted_rejected = skewed_rejected.withColumn("salt", (F.rand() * SALT_FACTOR).cast("int"))

        # 2. Explode the Non-Skewed Table (Accepted)
        # We need to match ALL possible salts for every row in Accepted so it can find its match in Rejected
        print("\n" + "-"*50)
        print("Step 2: EXPLODE the Non-Skewed Table (Accepted)")
        print("-"*50)
        print(">> Each accepted row is replicated 5 times (one per salt value).")
        print(">> This ensures every accepted row can match ANY salt bucket in the rejected table.")
        print(">> WARNING: Data size increases by {SALT_FACTOR}x! This is the cost of salting.")
        exploded_accepted = df_accepted.withColumn("salt_array", F.array([F.lit(i) for i in range(SALT_FACTOR)])) \
            .withColumn("salt", F.explode(F.col("salt_array"))) \
            .drop("salt_array")

        # 3. Join on Key (zip_code) + Salt
        print("\n" + "-"*50)
        print("Step 3: JOIN on (zip_code + salt)")
        print("-"*50)
        print(">> Join condition: zip_code matches AND salt matches.")
        print(">> This distributes '112xx' across 5 reducers instead of 1.")
        print(">> Observe: In Spark UI > Tasks, durations should be MORE UNIFORM than without salting.")
        
        # Join condition: Zip Code matches AND Salt matches
        # This distributes the '112xx' load across 5 reducers instead of 1.
        
        result_df = exploded_accepted.join(
            salted_rejected, 
            (exploded_accepted.zip_code == salted_rejected.zip_code_rej) & 
            (exploded_accepted.salt == salted_rejected.salt)
        )
        
        # Action
        count = result_df.count()
        print(f"Salted Join Completed. Total Rows: {count}")
        
        print("\nNote: Salting increases Data Size (Explosion) but distributes CPU/Network load evenly.")
        
        output_path = "/opt/spark/work-dir/data/outputs/theme_09/salted_join"
        print(f"Saving sample output to {output_path}...")
        start_time = time.time()
        result_df.limit(100).write.mode("overwrite").csv(output_path)
        end_time = time.time()
        print(f"Execution Time (Write): {end_time - start_time:.2f} seconds")
        
    except Exception as e:
        print(f"Error: {e}")
        
    print("\n" + "="*50)
    print("SUMMARY")
    print("="*50)
    print(">> Takeaway: Salting distributes load but EXPLODES data size.")
    print(">> Takeaway: Prefer AQE (Theme 6) first — it's automatic and free.")
    print(">> Takeaway: Use Salting when: AQE doesn't help, or Spark version < 3.0 (no AQE).")
    print(">> Takeaway: SALT_FACTOR should match the skew ratio (skewed partition / normal partition).")
    print("\nJob Completed.")
    print("Compare task durations in Spark UI against the unsalted job_06a.")

    spark.stop()

if __name__ == "__main__":
    main()
