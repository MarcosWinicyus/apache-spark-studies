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
        .appName("Theme 5: Caching (No Cache)") \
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
    print(">> Key Concept: We build an EXPENSIVE pipeline (Explode + UDF + Sort).")
    print(">> Key Concept: WITHOUT cache, every Action re-executes this ENTIRE pipeline.")
    print(">> Observe: In Spark UI > Storage tab, you will see NO cached data.")
    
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
    # This ensures that we pay a high cost for Network I/O
    print("- Forcing Shuffle (Sort by feature_score)...")
    df_prepared = df_heavy.orderBy("feature_score")

    # NOTE: df_prepared is NOT cached here.
    # Every time we use it, Spark will re-execute steps 1.1, 1.2, and 1.3.
    print("\n>> WARNING: df_prepared is NOT cached!")
    print(">> Every Action (write/count) will re-execute the ENTIRE pipeline from scratch.")

    # ==============================================================================
    # 2. CONSUMER A: Avg Score by Grade
    # ==============================================================================
    print("\n" + "="*30)
    print("CONSUMER A: Avg Score by Grade")
    print("="*30)
    print(">> Observe: This triggers the FULL pipeline (Read + Explode + UDF + Sort + GroupBy).")
    print(">> Observe: Note the execution time. This is the 'baseline' cost.")
    
    start_time_a = time.time()
    
    # Action (Write)
    output_a = "/opt/spark/work-dir/data/outputs/theme_05/no_cache_grade"
    df_prepared.groupBy("grade").avg("feature_score").write.mode("overwrite").csv(output_a)
    
    end_time_a = time.time()
    print(f"Consumer A Execution Time: {end_time_a - start_time_a:.2f} seconds")
    print("(Paid the cost of Ingestion + Explosion + UDF + Shuffle)")

    # ==============================================================================
    # 3. CONSUMER B: Avg Score by State
    # ==============================================================================
    print("\n" + "="*30)
    print("CONSUMER B: Avg Score by State")
    print("="*30)
    print(">> Observe: Spark re-executes the ENTIRE pipeline again (Read + Explode + UDF + Sort).")
    print(">> Observe: Time should be similar to Consumer A — ALL work is duplicated!")
    
    start_time_b = time.time()
    
    # Action (Write)
    # WITHOUT CACHE: This triggers the whole lineage again!
    output_b = "/opt/spark/work-dir/data/outputs/theme_05/no_cache_state"
    df_prepared.groupBy("addr_state").avg("feature_score").write.mode("overwrite").csv(output_b)
    
    end_time_b = time.time()
    print(f"Consumer B Execution Time: {end_time_b - start_time_b:.2f} seconds")
    print("(Paid the cost AGAIN: Ingestion + Explosion + UDF + Shuffle)")
    
    print("\n" + "="*50)
    print("RESULT: NO CACHE")
    print("="*50)
    print(f">> Consumer A: {end_time_a - start_time_a:.2f}s | Consumer B: {end_time_b - start_time_b:.2f}s")
    print(f">> Total wasted: BOTH consumers paid the full cost.")
    print(">> Takeaway: Run job_05b (WITH cache) next and compare the times!")
    print("\njob_05a_no_cache Completed.")
    spark.stop()

if __name__ == "__main__":
    main()
