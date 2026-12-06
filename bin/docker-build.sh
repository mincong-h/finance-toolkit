#!/bin/bash
set -euxo pipefail

script_dir="$(cd "$( dirname "${BASH_SOURCE[0]}" )" &> /dev/null && pwd)"
project_dir="$(realpath ${script_dir}/..)"

short_commit="$(git rev-parse --short HEAD)"
commit_time="$(git log -1 --no-show-signature --format=%ct)"
pipeline_id="${GITHUB_RUN_ID:-0}"
tag="v${pipeline_id}-${short_commit}"

docker buildx build \
  --tag "mc144/finance-toolkit:${tag}" \
  --tag "mc144/finance-toolkit:latest" \
  --build-arg "FTK_GIT_COMMIT=${short_commit}" \
  --build-arg "FTK_GIT_COMMIT_TIME=${commit_time}" \
  --platform linux/amd64,linux/arm64 \
  --push \
  "$project_dir"
