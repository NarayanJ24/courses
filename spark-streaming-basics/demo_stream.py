"""
Demo streaming job – works out of the box, no coding needed.

Use it to practise the two-terminal workflow before you start with the tasks:

    Terminal 1:  ./run.sh demo_stream.py        (Windows: .\run.cmd demo_stream.py)
    Terminal 2:  ./generate.sh                  (Windows: .\generate.cmd)

It reads every new file in data/input/ as plain text (one JSON line = one row,
not parsed) and prints, per micro-batch, how many lines arrived plus a few of
them. Stop it with Ctrl+C.
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = os.path.dirname(os.path.abspath(__file__))
INPUT = os.path.join(ROOT, "data", "input")
os.makedirs(INPUT, exist_ok=True)

spark = SparkSession.builder.appName("demo-stream").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

lines = spark.readStream.text(INPUT)          # text source: no schema needed


def show_batch(batch_df, batch_id):
    n = batch_df.count()
    print(f"\n=== Batch {batch_id}: {n} new lines ===", flush=True)
    batch_df.select(F.substring("value", 1, 110).alias("first lines of the batch")) \
        .show(3, truncate=False)


query = lines.writeStream.foreachBatch(show_batch).start()
print("\nDemo is running and waiting for files in data/input/ – "
      "now start the generator in a second terminal. Stop with Ctrl+C.\n", flush=True)
query.awaitTermination()
