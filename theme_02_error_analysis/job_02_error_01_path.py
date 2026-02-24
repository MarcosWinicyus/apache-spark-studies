from pyspark.sql import SparkSession
import os
import sys

# Add parent directory
sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

def main():
    spark = SparkSession.builder \
        .appName("Theme 2: Error (Path)") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")
    print("\n" + "="*50)
    print("SCENARIO: Path Does Not Exist")
    print("EXPECTED RESULT: AnalysisException: Path does not exist")
    print("LESSON: Verify your paths. In cloud (S3/ADLS), this might also mean Permission Denied.")
    print("="*50 + "\n")

    fake_path = "/opt/spark/work-dir/data/financial/this_does_not_exist.csv"

    print(f"Attempting to read: {fake_path}")
    print("... CRASH IMMINENT ...")
    
    # This will raise AnalysisException and show full stack trace
    df = spark.read.csv(fake_path)
    df.show()

    spark.stop()

if __name__ == "__main__":
    main()
