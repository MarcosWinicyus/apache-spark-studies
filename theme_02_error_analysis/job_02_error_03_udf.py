from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType
import os
import sys

# Add parent directory
sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

def main():
    spark = SparkSession.builder \
        .appName("Theme 2: Error (UDF)") \
        .config("spark.eventLog.enabled", "true") \
        .config("spark.eventLog.dir", "file:///opt/spark/events") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")
    print("\n" + "="*50)
    print("SCENARIO: Python UDF Raising Exception (ZeroDivision)")
    print("EXPECTED RESULT: SparkException (Job Aborted) -> Py4JJavaError -> ZeroDivisionError")
    print("LESSON: Scroll down the huge Java Trace until you find 'Caused by: org.apache.spark.api.python.PythonException'.")
    print("="*50 + "\n")

    data = [(10,), (20,), (0,), (40,)] # The 0 will cause error
    df = spark.createDataFrame(data, ["amount"])

    @F.udf(returnType=IntegerType())
    def risky_division(val):
        return 100 // val 

    print("Applying Risky UDF...")
    df_res = df.withColumn("calc", risky_division(F.col("amount")))
    
    print("Collecting results...")
    print("... CRASH IMMINENT ...")
    
    # Trigger Action -> Error
    df_res.show()

    spark.stop()

if __name__ == "__main__":
    main()
