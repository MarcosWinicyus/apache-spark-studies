from pyspark.sql import SparkSession
import os
import sys
import socket

# Add parent directory
sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

def main():
    spark = SparkSession.builder \
        .appName("Theme 2: Error (Serialization)") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")
    print("\n" + "="*50)
    print("SCENARIO: Task Not Serializable")
    print("EXPECTED RESULT: PickleError / Task not serializable")
    print("LESSON: You cannot pass open connections/sockets to executors. Initialize them INSIDE the function.")
    print("="*50 + "\n")

    my_socket = socket.socket()

    def process_data(x):
        # ERROR: Referencing non-serializable 'my_socket' inside closure
        return str(my_socket) + str(x)

    rdd = spark.sparkContext.parallelize(range(10))
    print("Attempting to run map with non-serializable object...")
    print("... CRASH IMMINENT ...")
    
    # This will pickling error
    rdd.map(process_data).collect()

    spark.stop()

if __name__ == "__main__":
    main()
