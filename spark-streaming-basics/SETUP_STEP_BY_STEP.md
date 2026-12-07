# Step-by-Step Setup Guide

**For:** the exercise "Spark Structured Streaming Basics – Building Sensors"
**Time needed:** about 30–45 minutes the first time (mostly waiting for downloads)
**You need:** a laptop with Windows 10/11, macOS or Linux, administrator rights, internet, and about 5 GB of free disk space

This guide assumes **no prior experience** with Docker, Spark or the command line. Follow the steps in order and don't skip any. After each step there is a box **"✅ You should see"**, so you can check that everything worked before you continue. If something looks different, go to the **"❌ If it doesn't work"** notes or to the troubleshooting section at the end.

---

## Contents

0. [What are we setting up? (2-minute overview)](#0-what-are-we-setting-up)
1. [Install Docker Desktop](#1-install-docker-desktop)
2. [Unpack the exercise files](#2-unpack-the-exercise-files)
3. [Open a terminal in the exercise folder](#3-open-a-terminal-in-the-exercise-folder)
4. [Start the lab environment](#4-start-the-lab-environment)
5. [Run the setup check](#5-run-the-setup-check)
6. [Install a code editor (VS Code)](#6-install-a-code-editor)
   - [6b. Warm-up: the streaming example](#6b-warm-up-the-streaming-example)
7. [Your daily workflow: run a job and send data](#7-your-daily-workflow)
8. [Look at the Spark web interface](#8-the-spark-web-interface)
9. [Start from scratch / reset](#9-start-from-scratch)
10. [Shut everything down](#10-shut-everything-down)
11. [Troubleshooting](#11-troubleshooting)
12. [Glossary](#12-glossary)
13. [Cheat sheet](#13-cheat-sheet)

---

## 0. What are we setting up?

You don't have to install Spark, Java or Python yourself. Instead we use **Docker**:

- **Docker** is a program that runs "mini computers" (called **containers**) on your laptop. A container comes pre-packaged with all the software it needs.
- We use one container that already contains **Apache Spark 4.0** and **Python**. It is downloaded automatically from the internet the first time (this download is called an **image**).
- The exercise folder on your laptop is **shared** with the container. When you edit a file on your laptop, the container sees the change immediately — and files that Spark creates appear in your folder.

You will use two programs that talk to this container:

1. A **terminal** (a text window where you type commands) to start and stop things.
2. A **code editor** (we recommend VS Code) to write your Python code.

```
   YOUR LAPTOP                                          DOCKER CONTAINER "spark-basics"
 ┌────────────────────────────┐                      ┌─────────────────────────────────┐
 │  VS Code: you edit          │   shared folder     │  Spark 4.0 + Python              │
 │  starter/sensor_stream.py   │ ◀────────────────▶  │  runs your code                  │
 │                             │                     │                                  │
 │  Terminal 1: run your job   │ ── commands ──────▶ │  your streaming job              │
 │  Terminal 2: send sensor    │ ── commands ──────▶ │  sensor generator writes files   │
 │              data           │                     │  into data/input/                │
 └────────────────────────────┘                      └─────────────────────────────────┘
```

---

## 1. Install Docker Desktop

Docker Desktop is free for students and for education.

### 1a. Windows 10 / 11

1. Open <https://www.docker.com/products/docker-desktop/> and click **Download for Windows**. Most laptops need **AMD64**; only pick **ARM64** if you have a Windows laptop with a Snapdragon/ARM processor (e.g. some Surface models).
2. Double-click the downloaded file `Docker Desktop Installer.exe`.
3. When asked, **keep the option "Use WSL 2 instead of Hyper-V" ticked.** (WSL = "Windows Subsystem for Linux", which Docker needs to run Linux containers.)
4. Click **OK** and wait until the installation has finished. Click **Close and restart** — your computer restarts.
5. After the restart, Docker Desktop usually opens by itself. If not: press the **Windows key**, type `Docker Desktop` and press **Enter**.
6. Accept the service agreement. You may **skip** the sign-in and the survey — you don't need a Docker account.
7. If Docker says **"WSL needs updating"** or **"WSL 2 installation is incomplete"**:
   - Press the Windows key, type `PowerShell`, right-click **Windows PowerShell** → **Run as administrator**.
   - Type `wsl --update` and press Enter. Wait until it's done, then restart your computer.
8. If Docker says **"Virtualization must be enabled"**: virtualization is switched off in your laptop's BIOS/UEFI settings. How to switch it on depends on the manufacturer — search the web for "enable virtualization BIOS" plus your laptop model, or ask your tutor.

✅ **You should see:** the Docker Desktop window with a green status indicator saying **"Engine running"** in the bottom-left corner. A small whale icon 🐳 appears in the taskbar (near the clock).

### 1b. macOS

1. Find out which processor your Mac has: click the  menu (top left) → **About This Mac**. If it says **Chip: Apple M1/M2/M3/M4**, you need the **Apple Silicon** version. If it says **Processor: Intel**, you need the **Intel chip** version.
2. Open <https://www.docker.com/products/docker-desktop/>, click **Download for Mac** and choose the matching version.
3. Open the downloaded `Docker.dmg` and drag the **Docker** icon into the **Applications** folder.
4. Open **Applications** in Finder and double-click **Docker**. Confirm that you want to open it.
5. Accept the service agreement, choose **Use recommended settings**, and enter your Mac password when asked. You may skip sign-in and the survey.

✅ **You should see:** a whale icon 🐳 in the menu bar at the top of the screen. When you click it, it says **"Docker Desktop is running"**.

### 1c. Linux (Ubuntu or similar)

Either install **Docker Desktop for Linux** (<https://docs.docker.com/desktop/setup/install/linux/>) or the **Docker Engine** with the Compose plugin (<https://docs.docker.com/engine/install/>). Then allow your user to run Docker without `sudo`:

```bash
sudo usermod -aG docker $USER
```

Log out and log in again afterwards.

### 1d. Give Docker enough memory (Windows and macOS)

1. Open Docker Desktop and click the **gear icon ⚙** (Settings) at the top right.
2. Go to **Resources**. (On Windows with WSL 2 there may be no memory slider — that's fine, Docker then uses memory automatically. Skip to step 4.)
3. Set **Memory** to at least **4 GB** (more is fine). Click **Apply & restart**.
4. Close the settings.

---

## 2. Unpack the exercise files

1. Download the file **`spark-streaming-basics-student.zip`** from the course page.
2. Choose a folder for your course work **whose path contains no spaces and no special characters** (like ä, ö, ü, é). Good examples:
   - Windows: `C:\courses\` (create it in File Explorer: open **This PC** → **Local Disk (C:)** → right-click → **New** → **Folder** → name it `courses`)
   - macOS: a folder `courses` in your home folder (Finder → **Go** → **Home**, then **File** → **New Folder**)
3. **Windows:** right-click the ZIP file → **Extract All…** → click **Browse**, select `C:\courses` → **Extract**.
   **macOS:** double-click the ZIP file; it is unpacked next to it. Drag the new folder `spark-streaming-basics` into your `courses` folder.
4. ⚠️ **Windows only:** do **not** put the folder into OneDrive, Dropbox or Google Drive folders (e.g. "Documents" is often synced to OneDrive). Syncing interferes with the files Spark writes.

✅ **You should see:** a folder `spark-streaming-basics` containing (among others) `docker-compose.yml`, `EXERCISE.md`, `run.sh`, `run.cmd`, `setup_check.py` and the subfolders `starter`, `generator` and `data`.

Make sure you don't have a folder *inside* a folder with the same name (e.g. `spark-streaming-basics\spark-streaming-basics\…`). If that happened, use the **inner** folder in all following steps.

---

## 3. Open a terminal in the exercise folder

A **terminal** is a window in which you type commands and press **Enter** to run them. Every command in this guide must be run **inside the exercise folder**.

### Windows

1. Open the folder `spark-streaming-basics` in **File Explorer**.
2. Click an empty area of the folder with the **right mouse button** → **Open in Terminal**.
   (On Windows 10, if you don't see this: hold **Shift** while right-clicking → **Open PowerShell window here**.)

A window opens with a line such as

```
PS C:\courses\spark-streaming-basics>
```

This is the **prompt**. The path tells you which folder you're in. 👍

> **Windows users:** in this guide you'll always see **two versions** of a command. Use the one marked **Windows**, e.g. `.\run.cmd …`. The `.\` at the beginning is important.

### macOS

1. Open **Finder** and go to your `courses` folder so that you can see the `spark-streaming-basics` folder.
2. Right-click the `spark-streaming-basics` folder → **New Terminal at Folder**.
   (If you don't see this entry: open **System Settings → Keyboard → Keyboard Shortcuts → Services → Files and Folders**, tick **New Terminal at Folder**, and try again.)

The prompt looks like

```
yourname@MacBook spark-streaming-basics %
```

### Linux

Open the folder in your file manager, right-click → **Open in Terminal** (or open a terminal and use `cd` to go to the folder).

### Check that you're in the right folder

Type the following and press **Enter**:

| Windows | macOS / Linux |
|---|---|
| `dir` | `ls` |

✅ **You should see:** a list of files that includes `docker-compose.yml`.

❌ **If you don't see `docker-compose.yml`**, you're in the wrong folder. Close the terminal and repeat this step (or see the "folder inside a folder" note in Step 2).

### Tips for working with the terminal

- Copy a command from this guide and paste it into the terminal: **Windows** right-click or **Ctrl+V**; **macOS** **Cmd+V**. Then press **Enter**.
- Press the **↑ arrow key** to get the previous command back.
- **Ctrl+C** stops the program that is currently running in the terminal (on macOS as well — it's **Ctrl**, not Cmd).
- Commands are case-sensitive: `run.sh` is not the same as `Run.sh`.

---

## 4. Start the lab environment

1. Make sure Docker Desktop is running (green "Engine running" / whale icon, see Step 1).
2. In the terminal (in the exercise folder), type:

   ```
   docker compose up -d
   ```

   (Same command for Windows, macOS and Linux.)

3. The **first time**, Docker downloads the Spark image (~1 GB). This takes **2–10 minutes** depending on your internet connection. You'll see progress bars. Later starts take only a few seconds.

✅ **You should see** at the end something like:

```
 ✔ Network spark-streaming-basics_default  Created
 ✔ Container spark-basics                  Started
```

4. Check that the container is running:

   ```
   docker compose ps
   ```

✅ **You should see** a line with `spark-basics` and the status **`Up`** (e.g. `Up 20 seconds`).

In Docker Desktop you can also click **Containers** in the left menu — you'll see `spark-streaming-basics` with a green dot.

5. **macOS / Linux only** – make the helper scripts executable (only needed once):

   ```
   chmod +x *.sh
   ```

   This command prints nothing if it works. That's normal.

❌ **If it doesn't work:**
- `docker: command not found` / `'docker' is not recognized` → Docker Desktop isn't installed or you need to close and reopen the terminal after installing it.
- `Cannot connect to the Docker daemon` / `error during connect` → Docker Desktop isn't running. Start it and wait until it shows "Engine running".
- `no configuration file provided: not found` → You're not in the exercise folder (see Step 3).
- `port is already allocated` → see [Troubleshooting](#11-troubleshooting).

---

## 5. Run the setup check

This runs a tiny test streaming job for about 15 seconds to prove that everything works.

| Windows | macOS / Linux |
|---|---|
| `.\run.cmd setup_check.py` | `./run.sh setup_check.py` |

The **first time**, Spark needs 10–30 seconds to start. You'll see a number of lines starting with `WARN` or `Using Spark's default log4j profile` — **these warnings are normal and can be ignored.**

✅ **You should see** a few small tables like this (numbers and times will differ):

```
-------------------------------------------
Batch: 1
-------------------------------------------
+-----------------------+-----+
|timestamp              |value|
+-----------------------+-----+
|2026-10-14 09:30:01.123|0    |
|2026-10-14 09:30:01.456|1    |
...
```

and at the very end:

```
========================================================
  SETUP OK - Spark Structured Streaming works on your machine.
========================================================
```

🎉 **Your setup is complete.** Take a screenshot of this message — your tutor may ask for it.

❌ **If it doesn't work:**
- `service "spark" is not running` → the container isn't running. Go back to Step 4.
- `.\run.cmd : The term '.\run.cmd' is not recognized` (Windows) → you're not in the exercise folder, or you forgot `.\`.
- `permission denied: ./run.sh` (macOS/Linux) → run `chmod +x *.sh` (Step 4.5).
- `bash: ./run.sh: /usr/bin/env: bad interpreter` or `\r: command not found` → the file was changed by a Windows editor. Download and unpack the ZIP again.

---

## 6. Install a code editor

You'll write Python code in the file `starter/sensor_stream.py`. Any text editor works, but we recommend **Visual Studio Code** (free):

1. Download and install it from <https://code.visualstudio.com/>. Accept the default options. (Windows: tick **"Add 'Open with Code' action to Windows Explorer context menu"** during installation – handy.)
2. Start VS Code → **File** → **Open Folder…** → select your `spark-streaming-basics` folder → **Select Folder** / **Open**. If asked "Do you trust the authors of the files in this folder?", click **Yes, I trust the authors**.
3. In the left sidebar (Explorer) you now see all project files. Click `starter` → `sensor_stream.py` to open it.
4. Optional: VS Code suggests the **Python extension** when you open a `.py` file. Click **Install** – it gives you syntax colouring and error highlighting. (You'll see some yellow/red underlines for `pyspark` because PySpark isn't installed on your laptop but only in the container. **This is fine and can be ignored.**)
5. **Always save your changes (Ctrl+S / Cmd+S) before you run the job.** An unsaved file has a white dot ● next to its name in the tab.

💡 VS Code has a built-in terminal: **Terminal** → **New Terminal**. It automatically opens in the project folder, so you don't need Step 3 anymore. You can open a second one with the **+** icon in the terminal panel.

---

## 6b. Warm-up: the streaming example

Before you start the exercise, run the warm-up example. It demonstrates the basics of Spark Structured Streaming (streaming DataFrames, streaming queries, micro-batches, triggers, output modes) on a small café-orders data set. It runs for 1–2 minutes in one terminal and stops by itself:

| Windows | macOS / Linux |
|---|---|
| `.\run.cmd example/streaming_intro.py` | `./run.sh example/streaming_intro.py` |

Then read **`example/EXAMPLE.md`**, which explains every step of the output and has small experiments to try.

---

## 7. Your daily workflow

You'll always need **two terminals** side by side:

- **Terminal 1** runs your Spark streaming job (it waits for new data and prints results).
- **Terminal 2** runs the sensor generator (it "sends" new data, i.e. writes a new file every 5 seconds).

### 7.1 Start Docker (every time you start working)

1. Start **Docker Desktop** and wait for "Engine running".
2. In a terminal in the project folder run `docker compose up -d` (takes a few seconds).

### 7.2 Terminal 1 – start a streaming job

> **Important:** the file `starter/sensor_stream.py` is **not finished yet** – completing it *is* the exercise. If you start it before writing any code, it stops immediately with `NotImplementedError` (see the example at the end of this step). That's why you **practise the workflow with the ready-made demo job first**.

**First time: run the demo job**

| Windows | macOS / Linux |
|---|---|
| `.\run.cmd demo_stream.py` | `./run.sh demo_stream.py` |

✅ **You should see** (after 10–30 seconds and possibly a few `WARN` lines):

```
Demo is running and waiting for files in data/input/ – now start the generator in a second terminal. Stop with Ctrl+C.
```

The job now **waits** for data. That's correct — nothing else happens until you start the generator (Step 7.3). Leave this terminal open.

> A line like `WARN Utils: Your hostname, spark-basics, resolves to a loopback address … using 172.x.x.x instead` is **harmless** – ignore it.

**Later: run your own code for a task**

Once you've implemented a task in `starter/sensor_stream.py`, the command has the form *run + file name + task number*. For Task 1:

| Windows | macOS / Linux |
|---|---|
| `.\run.cmd starter/sensor_stream.py 1` | `./run.sh starter/sensor_stream.py 1` |

For other tasks replace the `1` at the end by `2`, `3`, `4a`, `4b`, `5` or `6`. When your code works, you'll see `Running: ['task1_raw'] – stop with Ctrl+C`, and the job waits for data just like the demo.

As long as a task isn't implemented, the job ends with an error like this – **this is expected, not a setup problem**:

```
  File "/opt/work/starter/sensor_stream.py", line 60, in task1
    raise NotImplementedError
NotImplementedError
```

The line above `raise NotImplementedError` tells you which function to implement next (here: `task1`). Tip: Task 1 also needs `read_sensors()` and `SCHEMA`.

### 7.3 Terminal 2 – start the sensors

Open a **second** terminal in the project folder (Step 3 again, or the **+** in VS Code's terminal panel) and run:

| Windows | macOS / Linux |
|---|---|
| `.\generate.cmd` | `./generate.sh` |

✅ **You should see** in terminal 2 one line every 5 seconds:

```
[01/40] events_001.json: 24 events (simulated minute 08:00)
[02/40] events_002.json: 24 events (simulated minute 08:01)
...
```

and in **terminal 1** a new block for every file – for the demo job `=== Batch 0: 24 new lines ===`, `=== Batch 1: … ===` and so on (with your own task code: tables headed `Batch: 0`, `Batch: 1`, …). The generator is finished after 40 files (about 3.5 minutes) and prints `done – all files written`. You can watch the files arrive in the folder `data/input` in VS Code or File Explorer/Finder.

Want it faster? Use `.\generate.cmd --interval 2` or `./generate.sh --interval 2`.

### 7.4 Stop the job

Click into **terminal 1** and press **Ctrl+C** (on the Mac too: Ctrl, not Cmd). It may take a few seconds and print some error-looking lines – that's normal when stopping a job. You get your prompt back when it's done.

> **Windows:** if you're asked `Terminate batch job (Y/N)?`, type `Y` and press Enter.

### 7.5 The edit–run cycle

1. Change your code in VS Code and **save** (Ctrl+S / Cmd+S).
2. Terminal 1: stop the old job (Ctrl+C) and start it again (↑ arrow key, then Enter).
3. Terminal 2: start the generator again (↑, Enter). It automatically deletes the old input files and starts from minute 08:00.

⚠️ **Order matters:** first start the job (terminal 1), wait for `Running: …`, **then** start the generator (terminal 2). Task 1c asks you to also try the other way round.

### 7.6 Where do results appear?

- **Console output** (Tasks 1–5): directly in terminal 1. Scroll up to see earlier batches. Tip: make the terminal window wide so the tables don't wrap.
- **CSV files** (Tasks 5 and 6): in the folders `output/task5_windows/` and `output/task6_alerts/`. Open the `part-….csv` files with VS Code or Excel. Files that are still empty (0 KB) belong to batches that had no finished windows.
- **Checkpoints** (Tasks 5 and 6): in the folder `checkpoints/`. Spark stores the progress of these queries there.

---

## 8. The Spark web interface

While a job is running (terminal 1), open a web browser and go to **<http://localhost:4040>**.

- **Jobs** – every micro-batch runs as one or more Spark jobs.
- **Structured Streaming** (tab at the top) – click on your query's name (e.g. `task5_console`). You see charts for **Input Rate**, **Process Rate**, **Batch Duration**, **Aggregated State Rows** and, if you use a watermark, the watermark over time. Very useful for Tasks 3–5!

The page is only available **while** a job runs. When you stop the job, the browser shows "This site can't be reached" – that's normal.

---

## 9. Start from scratch

Spark remembers what it has already processed (in the **checkpoint** folder). If results look strange after changing your code, delete everything that was generated:

| Windows | macOS / Linux |
|---|---|
| `.\reset.cmd` | `./reset.sh` |

This empties `data/input` and deletes `output` and `checkpoints` (**not** your code). **Stop running jobs (Ctrl+C) before you reset.** Then start the job and the generator again.

> Please use the reset command instead of deleting these folders by hand: on Linux the files belong to the container's administrator account and can't be deleted normally.

---

## 10. Shut everything down

When you're done for the day:

1. Stop running jobs and the generator with **Ctrl+C**.
2. Stop the container:

   ```
   docker compose down
   ```

3. You can quit Docker Desktop (whale icon → **Quit Docker Desktop**). Your code and results stay in the project folder.

Next time: start Docker Desktop and continue with [Step 7.1](#71-start-docker-every-time-you-start-working).

After the course, you can free the disk space used by the Spark image with `docker compose down --rmi all`.

---

## 11. Troubleshooting

Read the **last lines** of an error message first – they usually say what's wrong. In a long Python/Spark error ("traceback"), the most useful line is often the one starting with `Error`, `Exception` or `AnalysisException`.

| Problem | What it means | What to do |
|---|---|---|
| `'docker' is not recognized…` / `command not found: docker` | Docker isn't installed or the terminal was opened before installation. | Install Docker Desktop (Step 1); close and reopen the terminal. |
| `Cannot connect to the Docker daemon…` / `error during connect…` / `The system cannot find the file specified` | Docker Desktop isn't running. | Start Docker Desktop, wait for "Engine running", try again. |
| `no configuration file provided: not found` | Terminal isn't in the project folder. | Open the terminal in the folder containing `docker-compose.yml` (Step 3). |
| `service "spark" is not running` | Container is stopped. | `docker compose up -d` |
| `Bind for 0.0.0.0:4040 failed: port is already allocated` | Another program (often a second Spark job) uses port 4040. | Stop other jobs (Ctrl+C in all terminals). If the problem remains: open `docker-compose.yml` in VS Code, change `"4040:4040"` to `"4041:4040"`, save, run `docker compose up -d`, and use <http://localhost:4041>. |
| `NotImplementedError` | You haven't implemented that function yet. | Expected — implement the function named in the message. |
| `can't open file '/opt/work/…': No such file or directory` or `ERROR: the file "…" was not found` | The file name or folder in your command is wrong. | `setup_check.py` and `demo_stream.py` are in the **main** folder (`.\run.cmd setup_check.py`); only your task code is in `starter/` (`.\run.cmd starter/sensor_stream.py 1`). Check spelling; use `/`, not spaces, in the path. |
| `Schema must be specified when creating a streaming source DataFrame` | The streaming reader needs a schema. | Pass the schema with `.schema(SCHEMA)` (Task 1). |
| Job starts but no batches appear | No new files arrive. | Start the generator in terminal 2. If you restarted the job without `reset`, the job may consider the files as already processed → run the reset command, start job, start generator. |
| `Invalid directory or I/O error occurred for dir: /opt/work/data/input` | An old version of the generator deleted the input folder while Spark was watching it. | Use the current exercise files (the generator now only empties the folder). Also: don't run the reset command while a job is running – stop the job with Ctrl+C first. |
| Job shows only one batch with lots of rows | The "one file per batch" option is missing. | See Task 1a. |
| `SyntaxError` / `IndentationError` / `NameError` | Error in your Python code. The message shows file and line number. | Fix the code at that line (VS Code shows red underlines), save, run again. |
| Windows: `Terminate batch job (Y/N)?` | Question after Ctrl+C. | Type `Y`, Enter. |
| macOS/Linux: `permission denied: ./run.sh` | Scripts not executable. | `chmod +x *.sh` |
| `\r: command not found` / `bad interpreter` | Script files were saved with Windows line endings. | Unpack the ZIP again; don't edit `.sh` files on Windows. |
| `UnknownHostException: …: Temporary failure in name resolution` (long Java error right after starting a job) | Spark can't look up the container's own name. | Make sure your `docker-compose.yml` contains the lines `hostname: spark-basics` and `extra_hosts: - "spark-basics:127.0.0.1"` (included in the current version of the ZIP). Then run `docker compose up -d` again – Docker recreates the container – and repeat the setup check. |
| Very slow, laptop fan loud, container stops with `exit code 137` | Not enough memory for Docker. | Close other programs; increase Docker memory (Step 1d). |
| Download of the image fails / very slow | Network problems (e.g. university Wi-Fi blocks large downloads). | Try another network (e.g. at home); `docker compose up -d` resumes the download. |
| Windows: `WSL 2 installation is incomplete` / Docker won't start | WSL needs an update. | Administrator PowerShell: `wsl --update`, restart the computer. |

---

## 12. Glossary

| Term | Meaning |
|---|---|
| **Terminal / command line / shell / PowerShell** | Text window for typing commands. |
| **Prompt** | The text before your cursor in the terminal (e.g. `PS C:\courses\spark-streaming-basics>`); shows the current folder. |
| **Docker** | Software that runs containers. |
| **Image** | A downloadable package with pre-installed software (here: Spark 4.0 + Python). |
| **Container** | A running instance of an image — a small, isolated Linux machine on your laptop. Ours is called `spark-basics`. |
| **docker compose** | Starts/stops containers as described in the file `docker-compose.yml`. |
| **Mounted / shared folder** | Your project folder appears inside the container as `/opt/work`. |
| **Spark job / application** | Your Python program running on Spark. |
| **spark-submit** | Spark's command to start a job (used inside `run.sh` / `run.cmd`). |
| **Micro-batch** | Structured Streaming processes new data in small portions; in this exercise, one file = one batch. |
| **Checkpoint** | Folder where Spark stores its progress so that a job can continue after a restart. |
| **localhost** | Your own computer, as an address in the browser. |
| **Port** | A "door number" for network connections; the Spark UI uses 4040. |

---

## 13. Cheat sheet

| What | Windows | macOS / Linux |
|---|---|---|
| Start the lab | `docker compose up -d` | `docker compose up -d` |
| Setup check | `.\run.cmd setup_check.py` | `./run.sh setup_check.py` |
| Warm-up example | `.\run.cmd example/streaming_intro.py` | `./run.sh example/streaming_intro.py` |
| Demo job (practise the workflow) | `.\run.cmd demo_stream.py` | `./run.sh demo_stream.py` |
| Run task *N* | `.\run.cmd starter/sensor_stream.py N` | `./run.sh starter/sensor_stream.py N` |
| Start sensors | `.\generate.cmd` | `./generate.sh` |
| Faster sensors | `.\generate.cmd --interval 2` | `./generate.sh --interval 2` |
| Stop the running program | Ctrl+C | Ctrl+C |
| Delete generated data | `.\reset.cmd` | `./reset.sh` |
| Spark UI (while a job runs) | <http://localhost:4040> | <http://localhost:4040> |
| Stop the lab | `docker compose down` | `docker compose down` |

Task numbers *N*: `1`, `2`, `3`, `4a`, `4b`, `5`, `6`.
