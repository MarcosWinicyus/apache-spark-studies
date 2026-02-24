from pyspark.sql import SparkSession
import time


def main():
    spark = SparkSession.builder \
        .appName("Theme 4: Workload Test") \
        .config("spark.eventLog.enabled", "true") \
        .config("spark.eventLog.dir", "file:///opt/spark/events") \
        .getOrCreate()

    sc = spark.sparkContext
    sc.setLogLevel("ERROR")

    print("\n" + "="*50)
    print("LIVE UI (Fat):  http://localhost:4041")
    print("LIVE UI (Thin): http://localhost:4042")
    print("="*50 + "\n")
    
    print(">> Key Concept: This SAME job runs on two different cluster configurations.")
    print(">> FAT Executor:  1 Executor, 4 Cores, more RAM — everything in one JVM.")
    print(">> THIN Executor: 4 Executors, 1 Core each, less RAM — distributed JVMs.")
    print(">> Goal: Compare execution time, GC overhead, and shuffle behavior.")
    print("")
    
    input_path = "/opt/spark/work-dir/data/financial/lending_club/accepted_2007_to_2018Q4.csv"
    output_path = "/opt/spark/work-dir/data/outputs/theme_04/stress_test"

    print(f"Reading data from {input_path}...")
    df = spark.read.option("header", "true").option("inferSchema", "true").csv(input_path)

    # 1. Select key columns (Full Dataset - ~2.2M rows)
    # Removing limit to process everything
    loans = df.select("id", "loan_amnt", "int_rate", "installment").where("loan_amnt is not null")
    
    # 2. Explode to simulate multiple scenarios per loan
    from pyspark.sql.functions import explode, array, lit, col, rand, udf
    from pyspark.sql.types import FloatType
    
    # Create 20 scenarios per loan -> ~44M rows total
    # Increasing this volume puts more pressure on Memory (GC) and Shuffle (Network),
    # distinct disadvantages for "Thin" small containers vs "Fat" monolithic one.
    EXPLOSION_FACTOR = 20
    print(f"Exploding dataset by factor of {EXPLOSION_FACTOR}...")
    print(">> Why: More data = more memory pressure. THIN executors (less RAM) may struggle with GC.")
    simulations = loans.withColumn("scenario_id", explode(array([lit(x) for x in range(EXPLOSION_FACTOR)])))
    
    # 3. Heavy Calculation: UDF (CPU Bound + Serialization Overhead)
    # Python UDFs are known to be slower, which helps demonstrate the "Thin" executor overhead 
    # (serialization between JVM and Python Worker) vs "Fat" (less total overhead if efficiently managed).
    print("Starting Heavy Computation (Simulating Risk Scenarios with UDF)...")
    print(">> Why: Python UDFs serialize data between JVM and Python. More executors = more serialization overhead.")
    print(">> Observe: FAT executor has 1 JVM ↔ 1 Python worker. THIN has 4 JVMs ↔ 4 Python workers.")
    
    @udf(returnType=FloatType())
    def complex_risk_calculation(loan_amount, installment, scenario):
        import math
        # Simulate heavy CPU cycle
        base_risk = 0.0
        # Loop to consume CPU
        for i in range(200):
            base_risk += (float(loan_amount) * math.sqrt(i + 1)) / (float(installment) + 1.0)
        
        # Add random noise based on scenario
        return base_risk * (1 + (scenario * 0.01))

    start_time = time.time()
    
    # Force a massive shuffle with repartition
    print(">> Key Concept: repartition(200) forces a FULL SHUFFLE of all data across the network.")
    print(">> Observe: THIN executors need to send data between 4 nodes (network I/O).")
    print(">> Observe: FAT executor shuffles data within the same JVM (local I/O, much faster).")
    result_df = simulations.repartition(200).withColumn("risk_score", complex_risk_calculation(col("loan_amnt"), col("installment"), col("scenario_id")))
    
    # Action: Write to Disk (this triggers the computation)
    print(f"Saving stress test results to {output_path}...")
    
    # Write summary
    result_df.groupBy("scenario_id").avg("risk_score").write.mode("overwrite").csv(output_path)
    
    end_time = time.time()
    
    print(f"Execution Time: {end_time - start_time:.2f} seconds")
    
    print("\n" + "="*50)
    print("WHAT TO COMPARE IN SPARK UI")
    print("="*50)
    print(">> Observe: Go to Executors tab — compare GC Time between FAT and THIN.")
    print(">> Observe: Go to Stages tab — compare Shuffle Read/Write sizes.")
    print(">> Observe: Go to Tasks — compare median vs max task duration (stragglers?).")
    print(">> Takeaway: FAT = less overhead, better for shuffle-heavy jobs.")
    print(">> Takeaway: THIN = better fault tolerance, but more network + serialization cost.")
    print("\nJob Completed.")
    print("Run this job on BOTH clusters and compare the History Server results.")
    
    spark.stop()

if __name__ == "__main__":
    main()
