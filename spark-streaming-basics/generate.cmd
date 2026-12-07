@echo off
REM Windows version of generate.sh - start the sensor event generator.
REM Usage: .\generate.cmd              (one file every 5 seconds)
REM        .\generate.cmd --interval 2
docker compose exec spark python3 /opt/work/generator/generate_events.py --reset %*
