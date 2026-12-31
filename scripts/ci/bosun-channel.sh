#!/bin/sh
#
# Prints the image of the Bosun release that Bosun's signed stable channel names, pinned by its digest, so no file of
# this repository selects a release. The script refuses a channel whose blobs miss their digests, whose signature no
# given signer made, or whose manifest names another channel or a malformed image. The registry token reaches curl
# on its standard input, out of every argument list.
#
# Usage: BOSUN_REGISTRY_TOKEN=<token> bosun-channel.sh <allowed signers file>
# Exit status: 0 when the script prints an image, 2 when an input is missing, and another status on a refusal.

set -eu

signers="${1:-}"
if [ -z "${BOSUN_REGISTRY_TOKEN:-}" ] || [ ! -s "$signers" ]; then
  echo "bosun-channel.sh: state BOSUN_REGISTRY_TOKEN and the file of allowed signers" >&2
  exit 2
fi

registry=https://ghcr.io
channel=pithecene/bosun-channel
directory="$(mktemp -d)"
trap 'rm -rf "$directory"' EXIT

# Reads one address into a file with the curl settings on standard input. The option -q comes first, so no .curlrc
# adds a header or a redirect rule. Curl from release 8.4.0 stops a response at the limit during its transfer, and
# the count of the file's bytes refuses a longer one under every release.
limit=1048576
fetch() {
  curl -q --config - --fail --silent --show-error --location --proto '=https' --retry 3 --max-time 60 \
    --max-filesize "$limit" --output "$2" "$1" || {
    echo "bosun-channel.sh: the transfer from $1 failed" >&2
    exit 1
  }
  if [ "$(wc -c < "$2")" -gt "$limit" ]; then
    echo "bosun-channel.sh: more than $limit bytes from $1" >&2
    exit 1
  fi
}

printf 'user = "bosun:%s"\n' "$BOSUN_REGISTRY_TOKEN" |
  fetch "$registry/token?service=ghcr.io&scope=repository:$channel:pull" "$directory/token.json"
# The token enters curl's settings, so only the characters of a bearer token pass.
bearer="$(jq -ser 'select(length == 1) | .[0].token
  | select(type == "string" and test("\\A[A-Za-z0-9._~+/-]+=*\\z"))' "$directory/token.json")" || {
  echo "bosun-channel.sh: the registry gave no bearer token" >&2
  exit 1
}

printf 'header = "Authorization: Bearer %s"\nheader = "Accept: application/vnd.oci.image.manifest.v1+json"\n' "$bearer" |
  fetch "$registry/v2/$channel/manifests/stable" "$directory/manifest.json"

# Reads the one layer of a media type into a file and holds the file to the layer's digest.
layer() {
  digest="$(jq -ser --arg type "$1" 'select(length == 1) | [.[0].layers[] | select(.mediaType == $type) | .digest]
    | select(length == 1) | .[0] | select(test("\\Asha256:[0-9a-f]{64}\\z"))' "$directory/manifest.json")" || {
    echo "bosun-channel.sh: the channel's manifest names no single layer of the type $1" >&2
    exit 1
  }
  printf 'header = "Authorization: Bearer %s"\n' "$bearer" |
    fetch "$registry/v2/$channel/blobs/$digest" "$2"
  actual="$(openssl dgst -sha256 -r "$2" | cut -d ' ' -f 1)"
  if [ "sha256:$actual" != "$digest" ]; then
    echo "bosun-channel.sh: a blob of the channel misses its digest $digest" >&2
    exit 1
  fi
}

layer application/vnd.bosun.channel.v1+json "$directory/channel.json"
layer application/vnd.bosun.channel.sig.v1 "$directory/channel.json.sig"
ssh-keygen -Y verify -f "$signers" -I bosun-channel -n bosun-channel \
  -s "$directory/channel.json.sig" < "$directory/channel.json" > /dev/null || {
  echo "bosun-channel.sh: no allowed signer signed the channel" >&2
  exit 1
}

jq -ser 'select(length == 1) | .[0]
  | select(.schema == 1 and .channel == "stable")
  | select(.release | type == "string" and test("\\A[0-9]+\\.[0-9]+\\.[0-9]+\\z"))
  | select(.image.digest | type == "string" and test("\\Asha256:[0-9a-f]{64}\\z"))
  | select(.image.reference == "ghcr.io/pithecene/bosun:" + .release + "@" + .image.digest)
  | .image.reference' "$directory/channel.json" || {
  echo "bosun-channel.sh: the channel names no image of a stable release" >&2
  exit 1
}
