#!/usr/bin/env bash
# State the policy of a runner that holds no Suds, which turns off Suds' enforcement in Bosun.
# Usage: scripts/ci/runner-policy.sh

set -euo pipefail

mkdir -p /etc/bosun
printf 'suds: disabled\n' > /etc/bosun/execution.yaml
