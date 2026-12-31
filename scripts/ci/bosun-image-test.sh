#!/usr/bin/env bash
# Test the choice of the local check's image with stubs of bosun and docker, with no network.
# Usage: scripts/ci/bosun-image-test.sh

set -euo pipefail

directory=$(mktemp -d)
trap 'rm -rf "$directory"' EXIT
export STUB_CALLS="$directory/calls"
cat > "$directory/bosun" << 'STUB'
#!/bin/sh
echo "$*" >> "$STUB_CALLS"
[ "$*" = "hook selected" ] && [ -n "$STUB_RELEASE" ] || exit 1
echo "$STUB_RELEASE"
STUB
# The check's login task asks docker whether the registry admits the workstation.
printf '#!/bin/sh\nexit 0\n' > "$directory/docker"
chmod +x "$directory/bosun" "$directory/docker"
export PATH="$directory:$PATH"

fail() {
  echo "bosun-image-test.sh: $1" >&2
  exit 1
}

image=$(STUB_RELEASE=1.2.3 scripts/ci/bosun-image.sh)
[ "$image" = ghcr.io/pithecene/bosun:1.2.3 ] || fail "the selected release gave the image '$image'"
if image=$(STUB_RELEASE='' scripts/ci/bosun-image.sh) || [ -n "$image" ]; then
  fail "a workstation without a selection gave the image '$image'"
fi

rm "$STUB_CALLS"
STUB_RELEASE=1.2.3 task --dry scripts:lint 2> /dev/null
[ ! -e "$STUB_CALLS" ] || fail "a task that runs no check asked for the selected release"
plan=$(STUB_RELEASE=1.2.3 task --color=false --dry check 2>&1)
[[ $plan == *"scripts/ci/internal-check.sh ghcr.io/pithecene/bosun:1.2.3" ]] || fail "the check runs another image: $plan"
echo "bosun-image-test.sh: every case holds"
