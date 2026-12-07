"""
Warm-up: Spark Structured Streaming basics
==========================================

Run this BEFORE you start the exercise. It demonstrates, step by step, how a
streaming query works in PySpark – on a small made-up data set (orders in
three university cafés), so that the sensor exercise stays yours to solve.
It assumes you already know PySpark DataFrames (select, where, withColumn,
groupBy/agg) from the first exercise.

Read EXAMPLE.md next to this file while the output scrolls by.

How to run (in the project folder, container running – see SETUP_STEP_BY_STEP.md):

    Windows:        .\\run.cmd example/streaming_intro.py
    macOS / Linux:  ./run.sh example/streaming_intro.py

One terminal is enough: the script creates its own input files (no generator).
It runs for about 1-2 minutes and stops by itself.
"""
import json
import os
import threading
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
STREAM_INPUT = os.path.join(ROOT, "data", "example_stream_input")
STREAM_TMP = os.path.join(ROOT, "data", ".example_tmp")

# --------------------------------------------------------------------------- the data
# 12 café orders. The feeder below writes them as 4 files with 3 orders each.
ORDERS = [
    (1,  "campus",  "espresso",   2.20, 1, "2026-01-12T08:03:00.000Z"),   # file 1
    (2,  "campus",  "cappuccino", 3.40, 2, "2026-01-12T08:05:30.000Z"),
    (3,  "library", "latte",      3.90, 1, "2026-01-12T08:07:10.000Z"),
    (4,  "mensa",   "tea",        2.50, 1, "2026-01-12T08:12:45.000Z"),   # file 2
    (5,  "mensa",   "espresso",   2.20, 3, "2026-01-12T08:14:00.000Z"),
    (6,  "mensa",   "cappuccino", 3.80, 1, "2026-01-12T08:16:20.000Z"),
    (7,  "library", "cappuccino", 3.40, 1, "2026-01-12T08:21:05.000Z"),   # file 3
    (8,  "campus",  "latte",      3.60, 2, "2026-01-12T08:24:50.000Z"),
    (9,  "library", "latte",      3.90, 1, "2026-01-12T08:26:15.000Z"),
    (10, "mensa",   "tea",        2.10, 2, "2026-01-12T08:28:40.000Z"),   # file 4
    (11, "mensa",   "tea",        2.50, 1, "2026-01-12T08:33:00.000Z"),
    (12, "campus",  "espresso",   2.20, 2, "2026-01-12T08:35:30.000Z"),
]
ORDERS_PER_FILE = 3

SCHEMA = T.StructType([
    T.StructField("order_id", T.IntegerType()),
    T.StructField("shop", T.StringType()),
    T.StructField("product", T.StringType()),
    T.StructField("price", T.DoubleType()),
    T.StructField("quantity", T.IntegerType()),
    T.StructField("order_time", T.TimestampType()),
])


# --------------------------------------------------------------------------- helpers
def section(title: str):
    print("\n" + "=" * 78, flush=True)
    print(f"  {title}", flush=True)
    print("=" * 78, flush=True)


def note(text: str):
    print(f"  -> {text}", flush=True)


def first_line(error: Exception) -> str:
    """Spark error messages are long; the first line says what's wrong."""
    return str(error).strip().splitlines()[0][:160]


def progress_value(progress, key):
    """Read one value from a progress report (works with Spark 3.5 and 4.x)."""
    if progress is None:
        return None
    try:
        return progress[key]
    except (TypeError, KeyError):
        return getattr(progress, key, None)


def empty_input_folder():
    """Empty the input folder, but never delete it (a running query watches it)."""
    os.makedirs(STREAM_INPUT, exist_ok=True)
    for name in os.listdir(STREAM_INPUT):
        os.remove(os.path.join(STREAM_INPUT, name))


def feed_files(pause_s: float):
    """Background helper, like the sensor generator of the exercise: writes the
    orders as 4 JSON-lines files, one file every `pause_s` seconds.
    Each file is written to a temp folder first and then moved into the
    watched folder, so Spark never sees a half-written file."""
    os.makedirs(STREAM_TMP, exist_ok=True)
    for i in range(0, len(ORDERS), ORDERS_PER_FILE):
        time.sleep(pause_s)
        name = f"orders_{i // ORDERS_PER_FILE + 1:03d}.json"
        with open(os.path.join(STREAM_TMP, name), "w", encoding="utf-8") as f:
            for o in ORDERS[i:i + ORDERS_PER_FILE]:
                f.write(json.dumps({"order_id": o[0], "shop": o[1], "product": o[2],
                                    "price": o[3], "quantity": o[4],
                                    "order_time": o[5]}) + "\n")
        os.replace(os.path.join(STREAM_TMP, name), os.path.join(STREAM_INPUT, name))
        print(f"  [feeder] new file arrived: {name}", flush=True)


def read_orders(spark: SparkSession, one_file_per_batch: bool = True):
    """The streaming source used in steps 3-5."""
    reader = spark.readStream.schema(SCHEMA)
    if one_file_per_batch:
        reader = reader.option("maxFilesPerTrigger", 1)
    return reader.json(STREAM_INPUT)


# =========================================================================== step 1
def step1_start_spark() -> SparkSession:
    section("STEP 1  Start Spark")
    spark = (
        SparkSession.builder.appName("streaming-intro")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    note(f"Spark {spark.version} is running.")
    empty_input_folder()
    note("input folder data/example_stream_input/ is empty")
    return spark


# =========================================================================== step 2
def step2_streaming_dataframe(spark: SparkSession):
    section("STEP 2  A streaming DataFrame is not a normal DataFrame")

    orders = read_orders(spark)
    note(f"orders.isStreaming = {orders.isStreaming}")
    note("its columns are known before any data exists:")
    orders.printSchema()

    note("Try 1: orders.show()  - works for batch DataFrames, but here ...")
    try:
        orders.show()
    except Exception as e:
        print(f"     ERROR: {first_line(e)}")

    note("Try 2: spark.readStream.json(folder) without .schema(...) ...")
    try:
        spark.readStream.json(STREAM_INPUT)
    except Exception as e:
        print(f"     ERROR: {first_line(e)}")


# =========================================================================== step 3
def step3_first_query(spark: SparkSession):
    section("STEP 3  First streaming query: source -> transformation -> sink -> start()")

    big_orders = (
        read_orders(spark)
        .withColumn("revenue", F.round(F.col("price") * F.col("quantity"), 2))
        .where(F.col("quantity") >= 2)
        .select("order_id", "shop", "quantity", "revenue",
                F.col("_metadata.file_name").alias("file"))
    )

    query = (
        big_orders.writeStream
        .queryName("big_orders")
        .format("console")
        .outputMode("append")
        .option("truncate", "false")
        .trigger(processingTime="2 seconds")
        .start()
    )
    time.sleep(3)
    note(f"query '{query.name}' started; isActive = {query.isActive}")
    note(f"status: {progress_value(query.status, 'message')}")
    note("now 4 files arrive, one every 4 seconds - watch the batches appear:")

    feeder = threading.Thread(target=feed_files, args=(4.0,))
    feeder.start()
    feeder.join()
    query.processAllAvailable()          # wait until everything has been processed

    p = query.lastProgress
    note(f"last batch: batchId = {progress_value(p, 'batchId')}, "
         f"numInputRows = {progress_value(p, 'numInputRows')}")
    with_data = [r for r in query.recentProgress if progress_value(r, "numInputRows")]
    note(f"micro-batches that contained data: {len(with_data)}")
    query.stop()
    note(f"query stopped; isActive = {query.isActive}")


# =========================================================================== step 4
def summarize_batch(batch_df, batch_id):
    """foreachBatch function: print one line per micro-batch."""
    rows = batch_df.collect()
    files = sorted({r["file"] for r in rows})
    print(f"     batch {batch_id}: {len(rows):2d} rows from {files}", flush=True)


def step4_triggers(spark: SparkSession):
    section("STEP 4  Micro-batches and triggers (the 4 files are already there)")

    for one_file_per_batch in (False, True):
        label = "WITH maxFilesPerTrigger=1" if one_file_per_batch else "WITHOUT maxFilesPerTrigger"
        note(f"{label}, trigger(availableNow=True):")
        query = (
            read_orders(spark, one_file_per_batch)
            .select("order_id", F.col("_metadata.file_name").alias("file"))
            .writeStream
            .foreachBatch(summarize_batch)
            .trigger(availableNow=True)      # process what's there now, then stop
            .start()
        )
        query.awaitTermination()             # returns when the query has stopped
    note("availableNow stopped by itself after all available files were processed.")


# =========================================================================== step 5
def step5_output_modes(spark: SparkSession):
    section("STEP 5  A stateful query: running totals per café, two output modes")

    per_shop = (
        read_orders(spark)
        .withColumn("revenue", F.col("price") * F.col("quantity"))
        .groupBy("shop")
        .agg(F.count("*").alias("orders"),
             F.round(F.sum("revenue"), 2).alias("revenue"))
    )

    for mode in ("complete", "update"):
        note(f"outputMode('{mode}') - one table per file:")
        query = (
            per_shop.writeStream
            .queryName(f"per_shop_{mode}")
            .format("console")
            .outputMode(mode)
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()
        p = query.lastProgress
        ops = progress_value(p, "stateOperators") or []
        if ops:
            note(f"rows kept in state after the last batch: "
                 f"{progress_value(ops[0], 'numRowsTotal')}")


# =========================================================================== main
def main():
    spark = step1_start_spark()
    step2_streaming_dataframe(spark)
    step3_first_query(spark)
    step4_triggers(spark)
    step5_output_modes(spark)
    section("DONE - read EXAMPLE.md for the explanations, then start the exercise.")
    spark.stop()


if __name__ == "__main__":
    main()
