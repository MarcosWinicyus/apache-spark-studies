from pyspark.sql import SparkSession
import os
import sys

# Add parent directory
sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

def main():
    spark = SparkSession.builder \
        .appName("Theme 2: Error (Column)") \
        .config("spark.eventLog.enabled", "true") \
        .config("spark.eventLog.dir", "file:///opt/spark/events") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")
    print("\n" + "="*50)
    print("SCENARIO: Selecting a Non-Existent Column")
    print("EXPECTED RESULT: AnalysisException: cannot resolve 'ghost_column'")
    print("LESSON: Look for 'AnalysisException' in the stack trace. Check typos and case sensitivity.")
    print("="*50 + "\n")

    data = [("A", 1), ("B", 2)]
    df = spark.createDataFrame(data, ["id", "val"])
    
    print("DataFrame columns:", df.columns)
    print("Attempting to select 'ghost_column'...")
    print("... CRASH IMMINENT ...")
    
    # This will raise AnalysisException
    df.select("id", "ghost_column").show()

    spark.stop()

if __name__ == "__main__":
    main()
