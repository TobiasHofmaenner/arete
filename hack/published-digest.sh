#!/usr/bin/env bash
# Prints the digest a version has in the registry, or nothing if the registry
# says that the version does not exist. Any other answer is an error, so that
# "could not find out" is never taken for "not published".
#
#   hack/published-digest.sh ghcr.io/OWNER/NAME VERSION
set -euo pipefail

registry=${1%%/*}
repository=${1#*/}
version=$2

token=$(curl -fsS --retry 3 "https://${registry}/token?scope=repository:${repository}:pull" | jq -er .token)
answer=$(curl -sS --retry 3 --head -o /dev/null -w '%{http_code} %header{docker-content-digest}' \
	-H "Authorization: Bearer ${token}" \
	-H 'Accept: application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json' \
	"https://${registry}/v2/${repository}/manifests/${version}")
case "${answer}" in
'200 sha256:'*) echo "${answer#200 }" ;;
'404 '*) ;;
*)
	echo "cannot look up ${repository}:${version}, ${registry} answered '${answer}'" >&2
	exit 1
	;;
esac
