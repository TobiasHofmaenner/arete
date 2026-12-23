#!/usr/bin/env bash
# Starts a built image and checks that it works, before it is published.
#
#   hack/check-image.sh manager IMAGE VERSION   the binary reports VERSION
#   hack/check-image.sh validator-walg IMAGE    wal-g and the shell tools that
#                                               the validation Jobs use all run
set -euo pipefail

kind=$1
image=$2

# The restrictions of the pods: no root, no capabilities, read-only for the
# manager, and no network because none of this needs it.
run=(docker run --rm --network none --user 65532:65532 --cap-drop ALL)

case "$kind" in
manager)
	version=$3
	got=$("${run[@]}" --read-only "$image" --version)
	if [ "$got" != "$version" ]; then
		echo "the manager in $image reports version '$got', expected '$version'" >&2
		exit 1
	fi
	;;
validator-walg)
	# One WAL segment goes through wal-g and back, then the tools that measure
	# and report a retrieval run on it. The script expands inside the container.
	# shellcheck disable=SC2016
	"${run[@]}" --entrypoint sh "$image" -euc '
		mkdir -p /tmp/repo /tmp/pg_wal/archive_status
		cd /tmp
		export WALG_FILE_PREFIX=/tmp/repo PGDATA=/tmp
		segment=000000010000000000000001
		head -c 16777216 /dev/urandom > "pg_wal/$segment"
		wal-g wal-push "/tmp/pg_wal/$segment"
		wal-g wal-fetch "$segment" /tmp/fetched
		cmp "pg_wal/$segment" /tmp/fetched
		bytes=$(du -sb /tmp/pg_wal | awk "{print \$1}")
		test "$bytes" -ge 16777216
		test "$(seq 1 20 | tail -10 | head -n 1)" = 11
		test "$(date +%s)" -gt 0
	'
	;;
*)
	echo "unknown image kind '$kind'" >&2
	exit 1
	;;
esac
echo "$image: ok"
