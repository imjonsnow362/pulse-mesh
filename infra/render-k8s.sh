#!/usr/bin/env bash
# Regenerates infra/k8s from the Helm chart. CI fails if the committed output differs.
set -euo pipefail
cd "$(dirname "$0")/.."
rm -rf infra/k8s
helm template pulsestream infra/helm/pulsestream --output-dir infra/k8s > /dev/null
