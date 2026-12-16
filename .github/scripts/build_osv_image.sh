#!/usr/bin/env bash
set -euo pipefail

# Use the same build settings for the pull request and its base.
export MAVEN_OPTS='-Xmx4g'
./mvnw -B -ntp clean package -DskipTests \
  -Dquarkus.container-image.build=false -Dquarkus.container-image.push=false
docker buildx build --platform "linux/$1" \
  --file src/main/docker/Dockerfile.jvm \
  --output "type=docker,dest=$2" .
