#!/usr/bin/env bash
# Run the consistent-cut TLA+ spec with TLC (M0 Day 7 acceptance).
# Requires: java, and tla2tools.jar (TLC). Download once:
#   curl -sL -o tla2tools.jar \
#     https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar
set -euo pipefail
cd "$(dirname "$0")"
JAR="${TLA2TOOLS_JAR:-tla2tools.jar}"
if [[ ! -f "$JAR" ]]; then
  echo "error: $JAR not found; download it from the tlaplus v1.8.0 release" >&2
  exit 1
fi
exec java -jar "$JAR" -config cut.cfg cut.tla "$@"
