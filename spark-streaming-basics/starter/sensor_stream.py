"""
Exercise: Spark Structured Streaming Basics – Building Sensors
==============================================================

Starter code. Complete every TODO (see EXERCISE.md).

Run a task (from the project folder, container running, generator started in a 2nd terminal):

    ./run.sh starter/sensor_stream.py 1
    ./run.sh starter/sensor_stream.py 4a,4b
"""
import os
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
INPUT = os.path.join(ROOT, "data", "input")
os.makedirs(INPUT, exist_ok=True)       # the streaming source needs the folder to exist
OUTPUT = os.path.join(ROOT, "output")
CHECKPOINTS = os.path.join(ROOT, "checkpoints")

SCHEMA: T.StructType = T.StructType([
    T.StructField("sensor_id", T.StringType()),
    T.StructField("room", T.StringType()),
    T.StructField("temperature", T.DoubleType()),
    T.StructField("humidity", T.DoubleType()),
    T.StructField("event_time", T.TimestampType()),
])


# --------------------------------------------------------------------------- helpers (provided)
def build_spark() -> SparkSession:
    spark = (
        SparkSession.builder.appName("sensor-stream")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def console(df: DataFrame, name: str, mode: str = "append", rows: int = 50):
    """Start a streaming query that prints every micro-batch to the terminal."""
    return (
        df.writeStream.queryName(name)
        .format("console")
        .outputMode(mode)
        .option("truncate", "false")
        .option("numRows", rows)
        .start()
    )


# --------------------------------------------------------------------------- your code
def read_sensors(spark: SparkSession) -> DataFrame:
    """TODO (Task 1): streaming DataFrame over data/input, exactly one file per micro-batch."""

    return (
        spark.readStream
        .schema(SCHEMA)
        .option("maxFilesPerTrigger", 1)
        .json(INPUT)
    )


def task1(spark):
    """TODO: print the raw stream (+ the name of the file each row came from)."""

    df = read_sensors(spark).select(
        "*",
        F.col("_metadata.file_name").alias("file_name"),
    )
    return [console(df, "task1_raw")]


def task2(spark):
    """Print readings above 30 °C with their temperature in Fahrenheit."""
    df = (
        read_sensors(spark)
        .withColumn("temperature_f", F.col("temperature") * 9 / 5 + 32)
        .where(F.col("temperature") > 30)
    )
    return [console(df, "task2_alerts")]


def task3(spark):
    """Print cumulative reading counts and temperature statistics per room."""
    df = (
        read_sensors(spark)
        .groupBy("room")
        .agg(
            F.count("*").alias("reading_count"),
            F.avg("temperature").alias("avg_temperature"),
            F.max("temperature").alias("max_temperature"),
        )
        .orderBy("room")
    )
    return [console(df, "task3_running_stats", mode="complete")]


def task4a(spark):
    """Print per-room temperature statistics in 5-minute event-time windows."""
    df = (
        read_sensors(spark)
        .groupBy(F.window("event_time", "5 minutes"), "room")
        .agg(
            F.count("*").alias("reading_count"),
            F.avg("temperature").alias("avg_temperature"),
            F.max("temperature").alias("max_temperature"),
        )
    )
    return [console(df, "task4a_windows", mode="update")]


def task4b(spark):
    """Print server-room statistics in 10-minute windows sliding every 5 minutes."""
    df = (
        read_sensors(spark)
        .where(F.col("room") == "server-room")
        .groupBy(F.window("event_time", "10 minutes", "5 minutes"), "room")
        .agg(
            F.count("*").alias("reading_count"),
            F.avg("temperature").alias("avg_temperature"),
            F.max("temperature").alias("max_temperature"),
        )
    )
    return [console(df, "task4b_windows", mode="update")]


def task5(spark):
    """Write finalized 5-minute window statistics to the console and CSV."""
    windowed = (
        read_sensors(spark)
        .withWatermark("event_time", "5 minutes")
        .groupBy(F.window("event_time", "5 minutes"), "room")
        .agg(
            F.count("*").alias("reading_count"),
            F.avg("temperature").alias("avg_temperature"),
            F.max("temperature").alias("max_temperature"),
        )
    )
    df = windowed.select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "room",
        "reading_count",
        "avg_temperature",
        "max_temperature",
    )
    console_query = console(df, "task5_console", mode="append")
    csv_query = (
        df.writeStream
        .queryName("task5_csv")
        .format("csv")
        .outputMode("append")
        .option("path", os.path.join(OUTPUT, "task5_windows"))
        .option("checkpointLocation", os.path.join(CHECKPOINTS, "task5_windows"))
        .start()
    )
    return [console_query, csv_query]


def task6(spark):
    """Write finalized indoor-climate alert windows to the console and CSV."""
    df = (
        read_sensors(spark)
        .where(
            (F.col("temperature") > 26)
            | (F.col("humidity") > 57)
        )
        .withWatermark("event_time", "2 minutes")
        .groupBy(F.window("event_time", "10 minutes"), "room")
        .agg(
            F.count("*").alias("alerts"),
            F.max("temperature").alias("max_temp"),
            F.max("humidity").alias("max_humidity"),
        )
        .where(F.col("alerts") >= 5)
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "room",
            "alerts",
            "max_temp",
            "max_humidity",
        )
    )
    console_query = console(df, "task6_console", mode="append")
    csv_query = (
        df.writeStream
        .queryName("task6_csv")
        .format("csv")
        .outputMode("append")
        .option("header", "true")
        .option("path", os.path.join(OUTPUT, "task6_alerts"))
        .option("checkpointLocation", os.path.join(CHECKPOINTS, "task6_alerts"))
        .start()
    )
    return [console_query, csv_query]


# --------------------------------------------------------------------------- main (provided)
TASKS = {"1": task1, "2": task2, "3": task3, "4a": task4a, "4b": task4b, "5": task5,
         "6": task6}


def main():
    wanted = sys.argv[1].split(",") if len(sys.argv) > 1 else ["1"]
    unknown = [t for t in wanted if t not in TASKS]
    if unknown:
        sys.exit(f"unknown task(s) {unknown}; choose from {list(TASKS)}")
    spark = build_spark()
    queries = [q for t in wanted for q in TASKS[t](spark)]
    print("Running:", [q.name for q in queries], "– stop with Ctrl+C", flush=True)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
