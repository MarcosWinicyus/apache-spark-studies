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
        .appName("Theme 5: Caching (With Cache)") \
        .config("spark.eventLog.enabled", "true") \
        .config("spark.eventLog.dir", "file:///opt/spark/events") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")
    
    print("\n" + "="*50)
    print("LIVE UI: http://localhost:4040")
    print("="*50 + "\n")

    input_path = "/opt/spark/work-dir/data/financial/lending_club/accepted_2007_to_2018Q4.csv"
    
    print(f"Reading data from {input_path}...")
    df = spark.read.option("header", "true").option("inferSchema", "true").csv(input_path)

    # ==============================================================================
    # 1. HEAVY FEATURE ENGINEERING SIMULATION
    # ==============================================================================
    print("\n" + "-"*50)
    print("STEP 1: Heavy Feature Engineering (Expensive Pipeline)")
    print("-"*50)
    print(">> Key Concept: Same expensive pipeline as job_05a (Explode + UDF + Sort).")
    print(">> Key Concept: But THIS time, we will CACHE the result before using it.")
    
    # 1.1 Explode Data (Volume Increase)
    # Original ~2.2M rows * 5 = ~11M rows
    EXPLOSION_FACTOR = 5
    print(f"- Exploding Dataset by {EXPLOSION_FACTOR}x...")
    df_exploded = df.select("id", "loan_amnt", "grade", "addr_state").withColumn("replication_id", F.explode(F.array([F.lit(x) for x in range(EXPLOSION_FACTOR)])))

    # 1.2 CPU Intensive UDF
    print("- Applying CPU Intensive UDF...")
    @F.udf(returnType=FloatType())
    def heavy_score(amount):
        import math
        # Burn CPU
        val = 0.0
        if amount:
            for i in range(100):
                val += math.sqrt(float(amount) + i)
        return val

    df_heavy = df_exploded.withColumn("feature_score", heavy_score(F.col("loan_amnt")))
    
    # 1.3 Force Shuffle (Sort)
    print("- Forcing Shuffle (Sort by feature_score)...")
    df_prepared = df_heavy.orderBy("feature_score")

    print("\n" + "="*50)
    print("CACHING THE PREPARED DATASET")
    print("="*50)
    print(">> Key Concept: .cache() marks the DataFrame for caching, but does NOT compute it yet!")
    print(">> Key Concept: The cache is MATERIALIZED only when the FIRST Action runs.")
    print(">> Observe: After Consumer A, go to Spark UI > Storage tab to see the cached data.")
    df_prepared.cache()
    
    # ==============================================================================
    # 3. CONSUMER A: Avg Score by Grade
    # ==============================================================================
    print("\n" + "="*30)
    print("CONSUMER A: Avg Score by Grade")
    print("="*30)
    print(">> Observe: This FIRST action pays the full cost (pipeline + cache write).")
    print(">> Observe: It may actually be SLOWER than no-cache because of the cache overhead.")
    
    start_time_a = time.time()
    
    # Action (Write)
    # This FIRST action will trigger the Heavy Calculation AND fill the Cache.
    output_a = "/opt/spark/work-dir/data/outputs/theme_05/with_cache_grade"
    df_prepared.groupBy("grade").avg("feature_score").write.mode("overwrite").csv(output_a)
    
    end_time_a = time.time()
    print(f"Consumer A Execution Time: {end_time_a - start_time_a:.2f} seconds")
    print("(Paid the Ingestion + Calc Cost + Cache Write Cost)")

    # ==============================================================================
    # 4. CONSUMER B: Avg Score by State
    # ==============================================================================
    print("\n" + "="*30)
    print("CONSUMER B: Avg Score by State")
    print("="*30)
    print(">> Observe: This SECOND action reads from CACHE (RAM). No UDF, no Sort, no re-read!")
    print(">> Observe: Time should be MUCH FASTER than Consumer A and both no-cache consumers.")
    
    start_time_b = time.time()
    
    # Action (Write)
    # WITH CACHE: This reads directly from Memory! Skip file read, skip UDF, skip Sort!
    output_b = "/opt/spark/work-dir/data/outputs/theme_05/with_cache_state"
    df_prepared.groupBy("addr_state").avg("feature_score").write.mode("overwrite").csv(output_b)
    
    end_time_b = time.time()
    print(f"Consumer B Execution Time: {end_time_b - start_time_b:.2f} seconds")
    print("(READ FROM RAM - SKIPPED HEAVY CALCULATION!)")
    
    print("\n" + "="*50)
    print("RESULT: WITH CACHE")
    print("="*50)
    print(f">> Consumer A: {end_time_a - start_time_a:.2f}s (paid full cost + cache write)")
    print(f">> Consumer B: {end_time_b - start_time_b:.2f}s (read from RAM!)")
    print(">> Takeaway: Cache is worth it when you reuse the same DataFrame multiple times.")
    print(">> Takeaway: If you only use it once, cache adds overhead with no benefit.")
    print("\njob_05b_with_cache Completed.")
    spark.stop()

if __name__ == "__main__":
    main()
