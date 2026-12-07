@echo off
REM Windows version of run.sh - run a Spark job inside the container.
REM Usage (PowerShell or Command Prompt, in the project folder):
REM     .\run.cmd starter/sensor_stream.py 1
REM     .\run.cmd setup_check.py
if "%~1"=="" (
  echo usage: .\run.cmd starter/sensor_stream.py 1
  exit /b 1
)
set "SCRIPT=%~1"
set "SCRIPT=%SCRIPT:\=/%"
docker compose exec spark test -f "/opt/work/%SCRIPT%"
if errorlevel 1 (
  echo.
  echo ERROR: the file "%SCRIPT%" was not found in the exercise folder.
  echo Check the spelling and the folder: setup_check.py and demo_stream.py are in the main folder,
  echo your task code is starter/sensor_stream.py. Examples:
  echo     .\run.cmd setup_check.py
  echo     .\run.cmd demo_stream.py
  echo     .\run.cmd starter/sensor_stream.py 1
  exit /b 1
)
docker compose exec spark /opt/spark/bin/spark-submit --master "local[2]" --conf spark.ui.showConsoleProgress=false --conf spark.log.level=WARN "/opt/work/%SCRIPT%" %2
