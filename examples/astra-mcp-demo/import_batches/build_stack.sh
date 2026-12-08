#!/bin/sh
# Build the same pre-OAuth stack revision used for the recording.
set -eu

revision=a5f4273969f6091e0e10f8236df6bcb7a1a303ce
image=local/data-api-mcp-stack:a5f427396
repo=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
git -C "$repo" cat-file -e "$revision^{commit}"

output="${1:-$HOME/Downloads/data-api/import-batches-demo}"
mkdir -p "$output" "$HOME/.m2/repository" "$HOME/.m2/wrapper"
source_dir=$(mktemp -d "$output/stack-source.XXXXXX")
git -C "$repo" archive --output="$source_dir/source.tar" "$revision"
tar -xf "$source_dir/source.tar" -C "$source_dir"

docker run --rm \
  --mount "type=bind,source=$source_dir,target=/workspace" \
  --mount "type=bind,source=$HOME/.m2/repository,target=/root/.m2/repository" \
  --mount "type=bind,source=$HOME/.m2/wrapper,target=/root/.m2/wrapper" \
  --workdir /workspace eclipse-temurin:21-jdk \
  ./mvnw -B -ntp package -DskipTests

docker build --label "org.opencontainers.image.revision=$revision" \
  --label org.opencontainers.image.source=https://github.com/stargate/data-api \
  --tag "$image" --file "$source_dir/src/main/docker/Dockerfile.jvm" "$source_dir"
docker image inspect --format '{{index .Config.Labels "org.opencontainers.image.revision"}}' "$image"
