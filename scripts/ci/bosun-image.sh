#!/usr/bin/env bash
# Print the internal check's image at the Bosun release that this workstation selects.
# Usage: scripts/ci/bosun-image.sh

set -euo pipefail

release=$(bosun hook selected)
printf 'ghcr.io/pithecene/bosun:%s\n' "$release"
