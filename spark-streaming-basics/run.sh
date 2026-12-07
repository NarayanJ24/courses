#!/usr/bin/env bash
# Run a Spark streaming job inside the container.
# Usage: ./run.sh starter/sensor_stream.py 1
#        ./run.sh setup_check.py
set -euo pipefail
[[ $# -ge 1 ]] || { echo "usage: $0 <script.py> [task]" >&2; exit 1; }
if ! docker compose exec spark test -f "/opt/work/$1"; then
  cat >&2 <<EOF

ERROR: the file "$1" was not found in the exercise folder.
Check the spelling and the folder: setup_check.py and demo_stream.py are in the main folder,
your task code is starter/sensor_stream.py. Examples:
    ./run.sh setup_check.py
    ./run.sh demo_stream.py
    ./run.sh starter/sensor_stream.py 1
EOF
  exit 1
fi
docker compose exec spark /opt/spark/bin/spark-submit --master "local[2]" \
  --conf spark.ui.showConsoleProgress=false --conf spark.log.level=WARN "/opt/work/$1" "${@:2}"
