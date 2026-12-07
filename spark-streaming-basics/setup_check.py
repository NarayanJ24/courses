"""
Setup check – run this ONCE after installing everything:

    ./run.sh setup_check.py          (macOS / Linux)
    .\run.cmd setup_check.py         (Windows PowerShell)

It starts a tiny streaming job for about 12 seconds (Spark's built-in "rate"
test source produces a few numbered rows per second), checks that the project
folder is writable, and prints SETUP OK at the end.
"""
import os

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("setup-check").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
print(f"\nSpark version: {spark.version}\n", flush=True)

stream = spark.readStream.format("rate").option("rowsPerSecond", 3).load()
query = (
    stream.writeStream.format("console")
    .option("truncate", "false")
    .trigger(processingTime="3 seconds")
    .start()
)
query.awaitTermination(12)
query.stop()

root = os.path.dirname(os.path.abspath(__file__))
probe = os.path.join(root, "data", ".setup_check")
os.makedirs(os.path.dirname(probe), exist_ok=True)
with open(probe, "w") as f:
    f.write("ok")
os.remove(probe)

print("\n" + "=" * 56)
print("  SETUP OK - Spark Structured Streaming works on your machine.")
print("=" * 56 + "\n", flush=True)
spark.stop()
