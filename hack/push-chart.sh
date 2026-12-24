#!/usr/bin/env bash
# Pushes a packaged chart by digest, without a version tag, and prints the
# digest. The release sets the tag last, when the chart is signed.
#
#   hack/push-chart.sh CHART.tgz REPOSITORY
#
# helm can only push a chart together with its version tag. So it pushes to a
# registry at localhost:5000, and the result is copied by digest.
set -euo pipefail

chart=$1
repository=$2

log=$(helm push --plain-http "${chart}" oci://localhost:5000/unsigned 2>&1) || {
	echo "${log}" >&2
	exit 1
}
echo "${log}" >&2
digest=$(grep -oE 'sha256:[0-9a-f]{64}' <<<"${log}" | head -n 1)

args=(--preserve-digests --src-tls-verify=false)
if [[ "${repository}" == localhost:* ]]; then args+=(--dest-tls-verify=false); fi
skopeo copy "${args[@]}" "docker://localhost:5000/unsigned/arete@${digest}" "docker://${repository}@${digest}" >&2
echo "${digest}"
