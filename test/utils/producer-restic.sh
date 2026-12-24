# Creates a restic repository with two snapshots and several data packs.
# Needs a writable current directory, restic in PATH and its environment.
set -eu
mkdir source
head -c 40000000 /dev/urandom > source/large
# In a cluster a Service can refuse connections for a moment after its pod is
# ready.
tries=0
until restic init; do
  tries=$((tries + 1))
  [ "$tries" -lt 30 ]
  sleep 1
done
restic backup source
date > source/small
restic backup source
