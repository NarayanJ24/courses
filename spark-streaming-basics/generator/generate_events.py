#!/usr/bin/env python3
"""Event generator for the "Spark Structured Streaming Basics" exercise.

Simulates 6 temperature/humidity sensors in a university building and writes
one JSON-lines file per simulated minute into data/input/ – a new file every
--interval seconds. Spark's file source picks each file up as new stream data.

The content is fully deterministic (fixed seed and fixed simulated clock
starting 2026-01-12 08:00:00 UTC), so every student sees the same data:
  * 40 files = 40 minutes of event time, 4 readings per sensor and minute
  * the server room overheats between 08:18 and 08:26
  * some readings arrive LATE, i.e. in a later file than their minute:
      - slightly late (1-3 minutes)    -> should be counted with a 5-min watermark
      - very late (14-15 minutes)      -> should be dropped with a 5-min watermark

Files are written to a temp folder first and then renamed into data/input/,
so Spark never sees a half-written file.

Usage (inside the container, from /opt/work):
    python3 generator/generate_events.py                 # one file every 5 s
    python3 generator/generate_events.py --interval 2    # faster
    python3 generator/generate_events.py --reset         # empty data/input first
    python3 generator/generate_events.py --dry-run       # only print what would be sent
"""
import argparse
import json
import os
import random
import shutil
import time
from datetime import datetime, timedelta, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
INPUT_DIR = os.path.join(ROOT, "data", "input")
TMP_DIR = os.path.join(ROOT, "data", ".tmp")

START = datetime(2026, 1, 12, 8, 0, 0, tzinfo=timezone.utc)
N_MINUTES = 40
READINGS_PER_MINUTE = 4          # one reading every 15 s per sensor
SEED = 42

# sensor_id, room, base temperature (°C), base humidity (%)
SENSORS = [
    ("S1", "lecture-hall", 21.0, 45.0),
    ("S2", "office-a", 22.0, 40.0),
    ("S3", "office-b", 21.5, 42.0),
    ("S4", "lab", 20.0, 50.0),
    ("S5", "server-room", 24.0, 30.0),
    ("S6", "cafeteria", 23.0, 55.0),
]

# (sensor_id, event minute) -> number of files the readings are delivered late
LATE = {
    ("S2", 7): 2,     # slightly late
    ("S4", 14): 3,    # slightly late
    ("S1", 22): 1,    # slightly late
    ("S6", 29): 2,    # slightly late
    ("S3", 12): 15,   # very late
    ("S5", 20): 14,   # very late (during the server-room overheating!)
}


def server_room_offset(minute: int) -> float:
    """Heat-up from 08:18 to 08:23, plateau, cool-down until 08:30."""
    if 18 <= minute <= 23:
        return (minute - 17) * 2.0            # up to +12 °C
    if 24 <= minute <= 26:
        return 12.0
    if 27 <= minute <= 30:
        return 12.0 - (minute - 26) * 3.0
    return 0.0


def iso(ts: datetime) -> str:
    return ts.strftime("%Y-%m-%dT%H:%M:%S.") + f"{ts.microsecond // 1000:03d}Z"


def build_files():
    """Returns a list of N_MINUTES lists of events (index = file / delivery minute)."""
    rng = random.Random(SEED)
    files = [[] for _ in range(N_MINUTES)]
    for minute in range(N_MINUTES):
        for sensor_id, room, base_t, base_h in SENSORS:
            delivery = minute + LATE.get((sensor_id, minute), 0)
            for k in range(READINGS_PER_MINUTE):
                ts = START + timedelta(minutes=minute, seconds=15 * k + rng.uniform(0, 3))
                temp = base_t + 0.02 * minute + rng.gauss(0, 0.3)
                if sensor_id == "S5":
                    temp += server_room_offset(minute)
                event = {
                    "sensor_id": sensor_id,
                    "room": room,
                    "temperature": round(temp, 2),
                    "humidity": round(base_h + rng.gauss(0, 2.0), 1),
                    "event_time": iso(ts),
                }
                if delivery < N_MINUTES:
                    files[delivery].append(event)
    for events in files:                       # order inside a file is arbitrary anyway
        rng.shuffle(events)
    return files


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--interval", type=float, default=5.0,
                        help="seconds between two files (default 5)")
    parser.add_argument("--reset", action="store_true",
                        help="delete all files in data/input before starting")
    parser.add_argument("--dry-run", action="store_true",
                        help="print a summary per file instead of writing files")
    args = parser.parse_args()

    files = build_files()

    if args.dry_run:
        for i, events in enumerate(files):
            late = [e for e in events
                    if e["event_time"] < iso(START + timedelta(minutes=i))]
            print(f"events_{i + 1:03d}.json  minute {START + timedelta(minutes=i):%H:%M}  "
                  f"{len(events):3d} events, {len(late)} late")
        return

    os.makedirs(INPUT_DIR, exist_ok=True)
    if args.reset:
        # Empty the folder but never delete it: a running Spark job is watching
        # it and fails if the directory disappears, even for a moment.
        for name in os.listdir(INPUT_DIR):
            path = os.path.join(INPUT_DIR, name)
            if os.path.isdir(path):
                shutil.rmtree(path, ignore_errors=True)
            else:
                os.remove(path)
    os.makedirs(TMP_DIR, exist_ok=True)

    for i, events in enumerate(files):
        name = f"events_{i + 1:03d}.json"
        tmp_path = os.path.join(TMP_DIR, name)
        with open(tmp_path, "w", encoding="utf-8") as f:
            for e in events:
                f.write(json.dumps(e) + "\n")
        os.replace(tmp_path, os.path.join(INPUT_DIR, name))   # atomic "arrival"
        print(f"[{i + 1:02d}/{N_MINUTES}] {name}: {len(events)} events "
              f"(simulated minute {START + timedelta(minutes=i):%H:%M})", flush=True)
        if i < N_MINUTES - 1:
            time.sleep(args.interval)
    print("done – all files written", flush=True)


if __name__ == "__main__":
    main()
