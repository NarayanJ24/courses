#!/usr/bin/env bash
# Start the event generator inside the container (one file every 5 s by default).
# Usage: ./generate.sh                 -> empties data/input, then writes 40 files
#        ./generate.sh --interval 2    -> faster
set -euo pipefail
docker compose exec spark python3 /opt/work/generator/generate_events.py --reset "$@"
