@echo off
REM Windows version of reset.sh - delete input files, output and checkpoints.
docker compose exec spark sh -c "mkdir -p /opt/work/data/input && find /opt/work/data/input -mindepth 1 -delete && rm -rf /opt/work/data/.tmp /opt/work/output /opt/work/checkpoints"
echo Removed data/input, output and checkpoints
