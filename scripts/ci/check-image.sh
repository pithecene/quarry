#!/usr/bin/env bash
# Write the internal check's image, from Bosun's signed stable channel, to the step's output `image`.
# Usage: BOSUN_REGISTRY_TOKEN=<token> scripts/ci/check-image.sh

set -euo pipefail

image=$(sh scripts/ci/bosun-channel.sh .github/bosun-channel-signers)
echo "image=$image" >> "$GITHUB_OUTPUT"
