#!/bin/sh
# Tags a manifest a registry already holds by digest.
#
#   ci/oci-tag.sh <registry> <repository> <sha256:digest> <tag>
#
# Helm 4 pushes a chart's manifest by digest and then tags it, and its tag
# step first reads the manifest back by digest. GHCR can answer that read,
# made right after the write, with "not found" although the manifest is
# stored (it is served moments later), and `helm push` then fails with
# `failed to perform "Tag" on destination: sha256:...: not found`, leaving the
# chart pushed but untagged. The release workflow calls this then: it waits
# until the registry serves the manifest, checks the bytes are the digest's,
# and PUTs them under the tag, which is how an image push tags.
#
# Credentials: REGISTRY_USER and REGISTRY_TOKEN, exchanged for a bearer token
# at <registry>/token (GHCR's flow), handed to curl in a file, never on its
# command line. Without REGISTRY_TOKEN the registry is used anonymously.
# https only; OCI_TAG_ALLOW_LOOPBACK_HTTP=1 allows http to 127.0.0.1 or
# localhost, for the test registry in tests/release/test_oci_tag.py, and
# OCI_TAG_BACKOFF (seconds, default 3) scales the wait between reads.
set -eu

case "${OCI_TAG_BACKOFF:-3}" in '' | *[!0-9]*) echo "oci-tag: OCI_TAG_BACKOFF is a whole number of seconds" >&2; exit 2 ;; esac
[ $# -eq 4 ] || { echo "usage: oci-tag.sh <registry> <repository> <sha256:digest> <tag>" >&2; exit 2; }
registry=$1 repo=$2 digest=$3 tag=$4

if ! printf '%s\n' "$digest" | grep -Eq '^sha256:[0-9a-f]{64}$'; then
	echo "oci-tag: $digest is not a sha256 digest" >&2
	exit 2
fi
if ! printf '%s\n' "$tag" | grep -Eq '^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$'; then
	echo "oci-tag: $tag is not a valid tag" >&2
	exit 2
fi
if ! printf '%s\n' "$repo" | grep -Eq '^[a-z0-9]+([._/-][a-z0-9]+)*$'; then
	echo "oci-tag: $repo is not a repository name" >&2
	exit 2
fi

scheme=https
proto="=https"
if [ "${OCI_TAG_ALLOW_LOOPBACK_HTTP:-0}" = 1 ]; then
	case "$registry" in
	127.0.0.1:* | localhost:*) scheme=http proto="=http" ;;
	esac
fi
base="$scheme://$registry/v2/$repo"

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
umask 077
: >"$tmp/curlrc"
if [ -n "${REGISTRY_TOKEN:-}" ]; then
	printf 'machine %s login %s password %s\n' "${registry%%:*}" "${REGISTRY_USER:?REGISTRY_USER is needed with REGISTRY_TOKEN}" \
		"$REGISTRY_TOKEN" >"$tmp/netrc"
	curl -fsS --proto "$proto" --netrc-file "$tmp/netrc" -o "$tmp/token.json" \
		"$scheme://$registry/token?service=${registry%%:*}&scope=repository:$repo:pull,push"
	bearer=$(python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["token"])' "$tmp/token.json")
	printf 'header = "Authorization: Bearer %s"\n' "$bearer" >"$tmp/curlrc"
	rm -f "$tmp/netrc" "$tmp/token.json"
fi

accept="application/vnd.oci.image.manifest.v1+json"
attempt=1
until curl -fsS --proto "$proto" -K "$tmp/curlrc" -H "Accept: $accept" -o "$tmp/manifest" "$base/manifests/$digest"; do
	if [ "$attempt" -ge 10 ]; then
		echo "oci-tag: $repo@$digest is still not served after $attempt reads" >&2
		exit 1
	fi
	sleep $((attempt * ${OCI_TAG_BACKOFF:-3}))
	attempt=$((attempt + 1))
done

got="sha256:$(shasum -a 256 "$tmp/manifest" | cut -d' ' -f1)"
if [ "$got" != "$digest" ]; then
	echo "oci-tag: the registry served $got for $digest" >&2
	exit 1
fi
curl -fsS --proto "$proto" -K "$tmp/curlrc" -X PUT -H "Content-Type: $accept" \
	--data-binary "@$tmp/manifest" -o /dev/null "$base/manifests/$tag"
echo "oci-tag: $registry/$repo:$tag -> $digest"
