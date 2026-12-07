# Exercise: Spark Structured Streaming Basics – Building Sensors


## 1. Learning objectives

After this exercise you can

1. turn a folder of files into a data stream with Spark's **file source**,
2. explain **micro-batches**, **triggers** and the **three output modes**,
3. distinguish **stateless** from **stateful** streaming queries,
4. aggregate by **event time** with **tumbling** and **sliding windows**,
5. handle **late data** with a **watermark** and explain when results become final,
6. combine **filters**, **windows** and **watermarks** in one streaming query.

## 2. Scenario and data

A university building has six sensors that measure temperature and humidity every 15 seconds. The facility-management system collects the readings and drops them as a new file into a folder, once per minute.

We simulate this with a small generator (`generator/generate_events.py`): it writes **40 files** (= 40 minutes, starting 08:00 UTC) into `data/input/`, one file every 5 seconds. Each file contains one JSON object per line:

```json
{"sensor_id": "S5", "room": "server-room", "temperature": 24.31, "humidity": 30.4, "event_time": "2026-01-12T08:00:15.917Z"}
```

| field | type | notes |
|---|---|---|
| `sensor_id` | string | `S1` … `S6` |
| `room` | string | `lecture-hall`, `office-a`, `office-b`, `lab`, `server-room`, `cafeteria` |
| `temperature` | double | °C |
| `humidity` | double | % |
| `event_time` | timestamp | ISO-8601, UTC: **when the reading was taken** (not when the file arrived) |

The data is the same for everyone (fixed random seed), so you can compare results with other teams.

## 3. Setup

Follow `SETUP_STEP_BY_STEP.md` (detailed, for beginners) or `SETUP.md` (short). In short: `docker compose up -d`, then use **two terminals**:

```bash
./run.sh starter/sensor_stream.py 1     # terminal 1: your streaming job
./generate.sh                           # terminal 2: start the "sensors"
```

**New to Spark Structured Streaming?** Run the warm-up example first (`./run.sh example/streaming_intro.py`, Windows: `.\run.cmd example/streaming_intro.py`) and read `example/EXAMPLE.md`. It demonstrates streaming DataFrames, streaming queries, micro-batches, triggers and output modes on a different data set.

Put your code into `starter/sensor_stream.py`. Stop a job with **Ctrl+C**. Restart the generator (`./generate.sh`) whenever you start a new job — it empties `data/input/` and replays all 40 files.

---

## 4. Tasks

### Task 1 – Your first stream

a) Define `SCHEMA` and implement `read_sensors()`: read `data/input/` as a stream of JSON files. Make sure that **each file becomes exactly one micro-batch** (hint: look up the options of the file source).

b) Implement `task1()`: print all columns plus the **name of the file** each row came from to the console.

c) Start the job first and the generator second. Then try the reverse order: generator first, wait until it has finished, then start the job.

### Task 2 – Stateless transformations

Implement `task2()`: add a column `temperature_f` (°F) and output only readings **above 30 °C** (overheating alerts).

### Task 3 – Running aggregation

Implement `task3()`: for each room, the number of readings, the average and the maximum temperature **since the start of the stream**. Print the result in `complete` mode, sorted by room.

### Task 4 – Windows on event time

a) Implement `task4a()`: per room, count, average and maximum temperature in **tumbling windows of 5 minutes**, based on `event_time`. Use `update` mode.

b) Implement `task4b()`: the same statistics for the **server room only**, in **sliding windows of 10 minutes that start every 5 minutes**.

### Task 5 – Late data and watermarks

Some readings arrive late: they are contained in a file of a *later* minute than the one in which they were taken.

a) Find the late readings. (Hint: compare `event_time` with the minute of the file name in the output of Task 1.) Which sensors are affected, and how late are the readings?

b) Implement `task5()`: the tumbling-window statistics of Task 4a with a **watermark of 5 minutes**, in **`append`** mode, written both to the console and to a **CSV file sink** in `output/task5_windows/` (with a checkpoint in `checkpoints/task5_windows/`).

c) Try `append` mode **without** a watermark and look at the error message.

### Task 6 – Indoor-climate alerts: filter, window, watermark

Facility management wants a report of where and when the indoor climate was outside the comfort range.

Implement `task6()`:

a) Keep only readings **outside the comfort range**: temperature above **26 °C** or humidity above **57 %**.

b) For these readings, compute per room and **10-minute tumbling window** (event time): the number of readings outside the range (`alerts`), the maximum temperature (`max_temp`) and the maximum humidity (`max_humidity`).

c) Use a **watermark of 2 minutes** and **`append`** mode.

d) Report only windows with **at least 5 alerts**.

e) Write the result to the console and to a **CSV file sink** in `output/task6_alerts/` (with a checkpoint in `checkpoints/task6_alerts/`). Columns: `window_start`, `window_end`, `room`, `alerts`, `max_temp`, `max_humidity`.

Run Task 6:

- Windows: 
Terminal 1 `.\run.cmd starter/sensor_stream.py [taskNo]`
Terminal 2 `.\generate.cmd`


