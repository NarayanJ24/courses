# Lab Setup with Docker

> New to Docker or the command line? Use **`SETUP_STEP_BY_STEP.md`** instead – it explains every step, incl. Windows commands (`run.cmd`, `generate.cmd`, `reset.cmd`) and a setup check (`setup_check.py`).

The whole lab is **one container** based on the official Apache Spark image. There is no Kafka and no cluster: Spark runs in local mode, and the "sensors" are a Python script that writes JSON files into a folder.

```
 ┌───────────────────────── container "spark-basics" (spark:4.0.4-python3) ────────────────────────┐
 │                                                                                                   │
 │   generate_events.py  ──writes 1 file / 5 s──▶  data/input/*.json  ──file source──▶  Spark job    │
 │   (terminal 2: ./generate.sh)                                                   (terminal 1:      │
 │                                                                                  ./run.sh …)      │
 └───────────────────────────────────────────────────────────────────────────────────────────────────┘
          project folder on your computer  ⇄  /opt/work in the container
```

## 1. Prerequisites

- **Docker Desktop** (Windows/macOS) or **Docker Engine with Compose v2** (Linux). Check: `docker compose version`.
- ~2 GB RAM for Docker, ~1.5 GB disk space for the image.
- Port **4040** free (Spark UI).
- Windows: run the `.sh` scripts in **WSL 2** or Git Bash — or use the plain `docker compose exec …` commands shown below in PowerShell.

## 2. Start

In the project folder (where `docker-compose.yml` is):

```bash
docker compose up -d          # downloads the Spark image on first start (~1 GB), then starts the container
chmod +x *.sh                 # Linux/macOS, once
```

Check that it runs: `docker compose ps` shows `spark-basics` as *running*.

## 3. Daily workflow (two terminals)

**Terminal 1 – start your streaming job:**

```bash
./run.sh starter/sensor_stream.py 1          # task 1; other tasks: 2, 3, 4a, 4b, 5, 6
```

which is short for

```bash
docker compose exec spark /opt/spark/bin/spark-submit --master "local[2]" \
  --conf spark.ui.showConsoleProgress=false --conf spark.log.level=WARN /opt/work/starter/sensor_stream.py 1
```

**Terminal 2 – start the sensors:**

```bash
./generate.sh                  # empties data/input/, then writes 40 files, one every 5 s (~3.5 min)
./generate.sh --interval 2     # faster
```

which is short for `docker compose exec spark python3 /opt/work/generator/generate_events.py --reset`.

Stop the job with **Ctrl+C**. You can watch the files arrive in `data/input/` on your own computer.

**Spark UI:** while a job is running, open <http://localhost:4040> → tab *Structured Streaming* (input rate, batch duration, state size, watermark per query).

## 4. Useful commands

| What | Command |
|---|---|
| Preview which file contains how many (late) events | `docker compose exec spark python3 generator/generate_events.py --dry-run` |
| Delete input, output and checkpoints | `./reset.sh` |
| Look at CSV output (Tasks 5, 6) | open `output/task5_windows/*.csv` or `output/task6_alerts/*.csv` on your computer, or batch-read it in `docker compose exec spark /opt/spark/bin/pyspark` |
| Shell in the container | `docker compose exec spark bash` |
| Stop the lab | `docker compose down` |
| Remove the image as well | `docker compose down --rmi all` |

## 5. Without Docker (optional)

If you prefer a local installation: Java 17 or 21 and Python ≥ 3.10, then

```bash
pip install pyspark==4.0.4
python generator/generate_events.py --reset            # terminal 2
spark-submit --master "local[2]" starter/sensor_stream.py 1   # terminal 1
```

All paths in the code are relative to the project folder, so no changes are needed.

## 6. Troubleshooting

| Symptom | Fix |
|---|---|
| `port is already allocated` (4040) | Another Spark job or program uses the port. Stop it or change the mapping to `"4041:4040"`. |
| `UnknownHostException: <container id>: Temporary failure in name resolution` | The container's host name isn't resolvable on some Docker setups. `docker-compose.yml` sets `hostname` + `extra_hosts` to fix this; after changing it run `docker compose up -d` (recreates the container). |
| Job prints nothing | Did you start the generator? Is `data/input/` filling up? Each file triggers one batch. |
| `Schema must be specified when creating a streaming source DataFrame` | Pass the schema with `.schema(SCHEMA)`. |
| A restarted job ignores the files | The checkpoint remembers processed files. Run `./reset.sh` and restart the generator. |
| `Permission denied` when deleting `output/` or `checkpoints/` (Linux) | Files were created by root in the container — use `./reset.sh`. |
| Windows: `./run.sh: not found` or `\r` errors | Use WSL/Git Bash, or run the `docker compose exec …` commands directly. |
