# Creates a restic repository with two snapshots and several data packs.
# Needs a writable current directory, restic in PATH and its environment.
set -eu
mkdir source
head -c 40000000 /dev/urandom > source/large
restic init
restic backup source
date > source/small
restic backup source
