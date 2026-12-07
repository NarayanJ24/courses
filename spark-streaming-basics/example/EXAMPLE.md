# Warm-up: Spark Structured Streaming Basics

**Do this before the exercise.** About 45 minutes: 2 minutes to run the script, the rest to read this document and try the experiments at the end.

**You need:**
- a working lab setup (Steps 1–5 of `SETUP_STEP_BY_STEP.md`, ending with "SETUP OK"),
- PySpark DataFrame basics from the first exercise: `SparkSession`, schemas, `select`, `where`, `withColumn`, `groupBy`/`agg`, `F.col` & co. This document doesn't repeat them.

**What's new here:** everything that changes when the data is a **stream** instead of a finished data set:

| Step | Topic |
|---|---|
| 2 | How a streaming DataFrame differs from a normal one |
| 3 | The anatomy of a streaming query: source → transformation → sink → `start()` |
| 4 | Micro-batches and triggers |
| 5 | Stateful queries and output modes |

The example uses a small made-up data set – **orders in three university cafés** (`campus`, `library`, `mensa`) – so the sensor exercise stays yours to solve. Event-time windows, watermarks and checkpoints are **not** covered here; you'll discover them in the exercise.

---

## Contents

0. [Run the example](#0-run-the-example)
1. [The idea: a table that keeps growing](#1-the-idea-a-table-that-keeps-growing)
2. [Step by step](#2-step-by-step)
3. [Summary: anatomy of a streaming query](#3-summary-anatomy-of-a-streaming-query)
4. [From the example to the exercise](#4-from-the-example-to-the-exercise)
5. [Try it yourself](#5-try-it-yourself)
6. [Cheat sheet](#6-cheat-sheet)

---

## 0. Run the example

With the container running (`docker compose up -d`), in a terminal in the project folder:

| Windows | macOS / Linux |
|---|---|
| `.\run.cmd example/streaming_intro.py` | `./run.sh example/streaming_intro.py` |

One terminal is enough. The script creates its own input files (no generator needed), runs for 1–2 minutes and stops by itself.

Each step starts with a heading, so you can find it in the output:

```
==============================================================================
  STEP 3  First streaming query: source -> transformation -> sink -> start()
==============================================================================
```

💡 To read the output at your own pace, save it to a file and open it in VS Code:

| Windows | macOS / Linux |
|---|---|
| `.\run.cmd example/streaming_intro.py > intro_output.txt` | `./run.sh example/streaming_intro.py > intro_output.txt` |

Open `example/streaming_intro.py` in VS Code next to this document.

---

## 1. The idea: a table that keeps growing

In batch processing, you read a finished data set, compute a result, done. In streaming, **new data keeps arriving** and the result must keep up.

Structured Streaming's central idea: **treat the stream as a table to which new rows are appended**. You write the same DataFrame code as in batch processing – `where`, `groupBy`, `agg` – against this ever-growing "input table". Spark then works out how to update the result **incrementally**, every time new data arrives, without recomputing everything from scratch.

```
 time ───────────────────────────────────────────────────────────▶

 files arrive      orders_001.json   orders_002.json   orders_003.json ...
                         │                 │                 │
 input table       ┌─────▼─────┐     ┌─────▼─────┐     ┌─────▼─────┐
 (keeps growing)   │ 3 rows    │     │ 6 rows    │     │ 9 rows    │
                   └─────┬─────┘     └─────┬─────┘     └─────┬─────┘
 your query              │                 │                 │
 runs on new data   micro-batch 0     micro-batch 1     micro-batch 2
                         │                 │                 │
 result / sink     result after 0    result after 1    result after 2
```

Spark processes new data in **micro-batches**: small portions that are processed one after the other. In this example (and in the exercise) each new file becomes one micro-batch.

---

## 2. Step by step

### Step 1 – Start Spark

```python
spark = (
    SparkSession.builder.appName("streaming-intro")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
```

Same as in batch processing. `shuffle.partitions = 2` matters more in streaming than in batch: the setting applies to **every** micro-batch, and the default of 200 would make each tiny batch slow.

The script also empties the input folder `data/example_stream_input/`.

### Step 2 – A streaming DataFrame is not a normal DataFrame

```python
orders = (
    spark.readStream                      # readStream instead of read
    .schema(SCHEMA)
    .option("maxFilesPerTrigger", 1)
    .json(STREAM_INPUT)                   # a FOLDER to watch
)
```

- `spark.readStream` instead of `spark.read`. The result is a **streaming DataFrame**: `orders.isStreaming` is `True`.
- `.json(folder)` names the folder Spark should **watch**. Every JSON file that appears there later becomes new input. At this moment the folder is still empty – and that's fine.
- `printSchema()` already works: the columns are known before any data exists.

The script then tries two things that work in batch processing but fail here:

**You should see:**

```
  -> Try 1: orders.show()  - works for batch DataFrames, but here ...
     ERROR: [...] Queries with streaming sources must be executed with writeStream.start() [...]
  -> Try 2: spark.readStream.json(folder) without .schema(...) ...
     ERROR: Schema must be specified when creating a streaming source DataFrame. [...]
```

(The exact wording can differ slightly between Spark versions.)

1. **No `show()`, `count()` or `collect()` on a stream.** These are batch actions: "compute the result now and give it to me". A stream has no end, so there's no "the result". Instead you **start a streaming query** that runs continuously and delivers results to a **sink** – that's step 3.
2. **The schema is mandatory.** For batch reads Spark can look at the data and guess the columns. A stream must know its columns before the first file arrives, and every future file must match them. So you have to provide the schema yourself.

### Step 3 – The first streaming query

```python
big_orders = (                                      # (1) transformation
    read_orders(spark)
    .withColumn("revenue", F.round(F.col("price") * F.col("quantity"), 2))
    .where(F.col("quantity") >= 2)
    .select("order_id", "shop", "quantity", "revenue",
            F.col("_metadata.file_name").alias("file"))
)

query = (
    big_orders.writeStream                          # (2) the sink side
    .queryName("big_orders")                        # (3) a name
    .format("console")                              # (4) sink type
    .outputMode("append")                           # (5) which rows to output
    .option("truncate", "false")
    .trigger(processingTime="2 seconds")            # (6) when to check for new data
    .start()                                        # (7) START
)
```

1. **Transformation:** ordinary DataFrame code, nothing streaming-specific. `_metadata.file_name` is a hidden column that file sources offer: the name of the file each row came from.
2. `writeStream` is the streaming counterpart of `write`. It describes where the results go.
3. `queryName`: shows up in the Spark UI and in the query object.
4. `format("console")`: the **console sink** prints every micro-batch as a table. Great for learning and debugging. Other sinks are files (CSV, Parquet, JSON), Kafka, or your own code (`foreachBatch`, step 4).
5. `outputMode("append")`: print only **new** result rows. More in step 5.
6. `trigger(processingTime="2 seconds")`: check for new data every 2 seconds. Without a trigger, Spark starts the next micro-batch as soon as the previous one is finished.
7. `start()` **starts the query and returns immediately**. The query keeps running in the background, and `start()` gives you a `StreamingQuery` object to observe and control it.

Then the script starts the **feeder**, a helper running in the background that writes the 12 orders as 4 files, one every 4 seconds. Like the generator in the exercise, it writes each file to a temporary folder first and then moves it into the watched folder, so Spark never reads a half-written file.

**You should see** (abbreviated):

```
  -> query 'big_orders' started; isActive = True
  -> status: Waiting for data to arrive
  -> now 4 files arrive, one every 4 seconds - watch the batches appear:
  [feeder] new file arrived: orders_001.json
-------------------------------------------
Batch: 0
-------------------------------------------
+--------+------+--------+-------+---------------+
|order_id|shop  |quantity|revenue|file           |
+--------+------+--------+-------+---------------+
|2       |campus|2       |6.8    |orders_001.json|
+--------+------+--------+-------+---------------+

  [feeder] new file arrived: orders_002.json
-------------------------------------------
Batch: 1
-------------------------------------------
|5       |mensa |3       |6.6    |orders_002.json|
...
Batch: 2   ->  order 8 (campus, 7.2)
Batch: 3   ->  orders 10 (mensa, 4.2) and 12 (campus, 4.4)
...
  -> last batch: batchId = 3, numInputRows = 3
  -> micro-batches that contained data: 4
  -> query stopped; isActive = False
```

What to notice:

- **Each new file triggers one micro-batch**, and each batch processes **only the new file**. Files Spark has already processed are not read again: the file source remembers which files it has seen.
- Before the first file, the query is **waiting**: it's running but has nothing to do.
- `numInputRows = 3`: the last batch read 3 orders (one file); the filter let 2 of them through.
- This query is **stateless**: every output row depends only on its own input row. Spark doesn't need to remember anything between batches.

**Observing a query** – useful attributes of the `query` object:

| Attribute / method | Meaning |
|---|---|
| `query.name`, `query.id` | name / unique id |
| `query.isActive` | is it running? |
| `query.status` | what it's doing right now, e.g. `Waiting for data to arrive` |
| `query.lastProgress` | report of the last micro-batch: `batchId`, `numInputRows`, durations, state size, … |
| `query.recentProgress` | the last few progress reports |
| `query.stop()` | stop the query |
| `query.awaitTermination()` | wait until the query has stopped |
| `query.processAllAvailable()` | wait until all data available now has been processed (for tests and demos) |

The same information appears graphically in the **Spark UI**, tab *Structured Streaming*, at <http://localhost:4040> – but only while a job is running (see experiment 5 in section 5).

### Step 4 – Micro-batches and triggers

Now the 4 files are already in the folder. The script runs two short queries on them and prints **one line per micro-batch**:

```python
query = (
    read_orders(spark, one_file_per_batch)          # with or without maxFilesPerTrigger=1
    .select("order_id", F.col("_metadata.file_name").alias("file"))
    .writeStream
    .foreachBatch(summarize_batch)                  # call my function for every micro-batch
    .trigger(availableNow=True)                     # process what's there now, then stop
    .start()
)
query.awaitTermination()
```

Two new things:

- **`foreachBatch(function)`** is a sink that calls your own Python function for every micro-batch. The function receives the batch as a **normal (batch) DataFrame** plus the batch number, so inside it you can use `count()`, `collect()`, `show()`, or write the batch anywhere you like. Here, `summarize_batch` prints how many rows came from which files.
- **`trigger(availableNow=True)`** processes all data that is available right now – possibly in several micro-batches – and then **stops by itself**. Handy for tests and for "catching up" on a backlog. `awaitTermination()` waits until that has happened.

**You should see:**

```
  -> WITHOUT maxFilesPerTrigger, trigger(availableNow=True):
     batch 0: 12 rows from ['orders_001.json', 'orders_002.json', 'orders_003.json', 'orders_004.json']
  -> WITH maxFilesPerTrigger=1, trigger(availableNow=True):
     batch 0:  3 rows from ['orders_001.json']
     batch 1:  3 rows from ['orders_002.json']
     batch 2:  3 rows from ['orders_003.json']
     batch 3:  3 rows from ['orders_004.json']
```

What to notice:

- **Without `maxFilesPerTrigger`**, Spark takes **all waiting files in one micro-batch**. **With `maxFilesPerTrigger=1`** each file is its own batch. This limit keeps batches small and predictable – and in the exercise it lets you watch, file by file, how results develop. In step 3 the difference wasn't visible, because the files arrived one by one anyway.
- **Each new query starts from the beginning.** Both queries read all 4 files again, although step 3 had already processed them. That's because a query remembers which files it has processed only in its **checkpoint** – and these demo queries have no permanent one (you'll use checkpoints in exercise Tasks 5 and 6).

**Triggers overview:**

| Trigger | Behaviour |
|---|---|
| *(none)* | next micro-batch as soon as the previous one has finished |
| `trigger(processingTime="10 seconds")` | a micro-batch every 10 seconds (if there is new data) |
| `trigger(availableNow=True)` | process everything available now, in batches, then stop |

### Step 5 – Stateful queries and output modes

A query that **aggregates** over the stream:

```python
per_shop = (
    read_orders(spark)
    .withColumn("revenue", F.col("price") * F.col("quantity"))
    .groupBy("shop")
    .agg(F.count("*").alias("orders"),
         F.round(F.sum("revenue"), 2).alias("revenue"))
)
```

These are **running totals**: orders and revenue per café **since the stream started**. This query is **stateful**: to update the totals with batch 3, Spark must remember the totals after batch 2. It keeps this **state** (here: one entry per café) between micro-batches and only processes the new rows – it never re-reads the old files.

The output mode decides **which rows of the result are written to the sink** after each micro-batch. The script runs the query twice:

**`complete`** – the whole result table, every time:

```
Batch: 0            Batch: 1            Batch: 2            Batch: 3
campus   2  9.0     campus   2  9.0     campus   3 16.2     campus   4 20.6
library  1  3.9     library  1  3.9     library  3 11.2     library  3 11.2
                    mensa    3 12.9     mensa    3 12.9     mensa    5 19.6
```

**`update`** – only the rows that **changed** in this micro-batch:

```
Batch: 0            Batch: 1            Batch: 2            Batch: 3
campus   2  9.0     mensa    3 12.9     campus   3 16.2     campus   4 20.6
library  1  3.9                         library  3 11.2     mensa    5 19.6
```

(Shown side by side to save space; in the terminal they appear one below the other, as tables with the columns `shop | orders | revenue`. Row order within a batch may differ.)

What to notice:

- File 2 only contains mensa orders, so in batch 1 `update` prints only mensa; campus and library didn't change.
- `complete` shows the full current picture each time – simple, but the output grows with the number of groups.
- `update` sends only changes – efficient, but the receiver has to combine them into the current picture.
- After the last batch the script reports `rows kept in state after the last batch: 3` – one state entry per café.

**The third output mode, `append`**, outputs only rows that are new and will **never change again**. For the stateless filter in step 3 that's every output row, so `append` fits. Whether it works for running totals like these is something you'll find out in the exercise (and in experiment 3 below).

| Output mode | Writes | Typical use |
|---|---|---|
| `append` | only new rows that are final | stateless queries; files as sink |
| `update` | only rows changed in this batch | aggregations with many groups |
| `complete` | the whole result table every batch | small aggregation results, dashboards |

---

## 3. Summary: anatomy of a streaming query

```python
query = (
    spark.readStream                    # SOURCE      where the data comes from
        .schema(SCHEMA)                 #             mandatory for file sources
        .option("maxFilesPerTrigger", 1)#             how much per micro-batch
        .json(folder)
    .where(...).groupBy(...).agg(...)   # TRANSFORMATION   normal DataFrame code
    .writeStream                        # SINK        where results go
        .queryName("name")
        .format("console")              #             console, csv, parquet, foreachBatch, ...
        .outputMode("update")           #             append / update / complete
        .trigger(processingTime="5 seconds")  #       when to run micro-batches
        .option("checkpointLocation", ...)    #       progress + state (exercise Task 5)
    .start()                            # START       runs in the background
)
```

Nothing happens until `start()`. Then Spark repeats, for every micro-batch: **find new data → run the transformation on it (using the stored state) → write the result rows chosen by the output mode → remember the progress**.

---

## 4. From the example to the exercise

**Same mechanics:** the exercise reads JSON files from a folder (`data/input/`) with `readStream`, a schema and `maxFilesPerTrigger`, and writes to the console sink (and later CSV). The provided helper `console(df, name, mode)` in `starter/sensor_stream.py` is exactly the `writeStream … start()` block from step 3.

**Differences in how it runs:**

| This example | The exercise |
|---|---|
| One terminal; the feeder runs inside the script | Two terminals: your job in one, the generator (`generate.sh` / `generate.cmd`) in the other |
| Queries are stopped by the script (`processAllAvailable` + `stop`, or `availableNow`) | Queries run until you press **Ctrl+C**; the program waits with `spark.streams.awaitAnyTermination()` |
| Café orders, 4 files | Sensor readings, 40 files (one per simulated minute) |

**New in the exercise:**

- **Event time.** Each sensor reading carries the time it was *measured* (`event_time`). That's not the same as the time its file arrived – and some readings arrive late.
- **Windows on event time:** statistics per 5-minute period, tumbling and sliding.
- **Watermarks:** how Spark decides that a time period is complete, and what happens to data that comes too late.
- **Checkpoints:** where Spark keeps the progress and state of a query that writes files.

**How the setup runs your code:** `run.sh`/`run.cmd` start `spark-submit` inside the container. Your project folder appears there as `/opt/work`; that's why the scripts build their paths from their own location (`ROOT = …`). Spark runs in *local mode* with 2 CPU cores – everything on your laptop, but the code would run unchanged on a cluster. Anything after the script name on the command line (e.g. the task number) is passed to your script (`sys.argv`).

---

## 5. Try it yourself

Copy the script first, so you keep the original:

| Windows (PowerShell) | macOS / Linux |
|---|---|
| `copy example\streaming_intro.py example\my_intro.py` | `cp example/streaming_intro.py example/my_intro.py` |

Edit `example/my_intro.py`, save, and run it with `.\run.cmd example/my_intro.py` or `./run.sh example/my_intro.py`. To save time, you can comment out steps you don't need in `main()` (put `#` in front of the line) – but keep `step1` and `step3`, because step 3 creates the files the later steps read.

1. **Another filter:** in step 3, output only orders from the `library`, with the product name. Which batches stay empty – and does Spark still print them?
2. **Faster files:** in step 3, change the trigger to `processingTime="10 seconds"` (the feeder still writes a file every 4 seconds). How many files end up in one micro-batch now, and why?
3. **Append and aggregation:** in step 5, add `"append"` to the list of output modes. What happens? Read the error message carefully – you'll need this insight in the exercise.
4. **More state:** in step 5, group by `shop` **and** `product`. How many rows are kept in state now? What would happen to the state if new products were added every day for a year?
5. **Look at the Spark UI:** in `feed_files`, the pause is set where step 3 calls it: `args=(4.0,)`. Change it to `(15.0,)`, run the script, and open <http://localhost:4040> → tab **Structured Streaming** while step 3 is running. Find the input rate and the batch durations.
6. **Break it on purpose:** in `read_orders`, remove `.schema(SCHEMA)`. Which step fails first, and with which message? Put it back afterwards.

---

## 6. Cheat sheet

| What | Code |
|---|---|
| Streaming source (folder of JSON files) | `spark.readStream.schema(S).option("maxFilesPerTrigger", 1).json(folder)` |
| Is it a stream? | `df.isStreaming` |
| Name of the source file of a row | `F.col("_metadata.file_name")` |
| Console sink | `df.writeStream.format("console").outputMode("append").start()` |
| Name a query | `.queryName("name")` |
| Output modes | `.outputMode("append" \| "update" \| "complete")` |
| Fixed interval | `.trigger(processingTime="5 seconds")` |
| Process backlog, then stop | `.trigger(availableNow=True)` |
| Own code per micro-batch | `.foreachBatch(lambda batch_df, batch_id: ...)` |
| Start | `.start()` → returns a `StreamingQuery` |
| Observe | `query.status`, `query.lastProgress`, `query.recentProgress`, Spark UI <http://localhost:4040> |
| Stop / wait | `query.stop()`, `query.awaitTermination()`, `spark.streams.awaitAnyTermination()` |
| Wait until all available data is processed (tests) | `query.processAllAvailable()` |

**Documentation:** [Structured Streaming Programming Guide](https://spark.apache.org/docs/latest/streaming/index.html) – sections *Programming Model*, *Input Sources*, *Output Modes*, *Triggers*, *Monitoring Streaming Queries*.
