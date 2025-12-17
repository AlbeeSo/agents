#!/bin/bash

set -e

TAG=develop-$(date +%Y%m%d%H%M%S)
REPOSITORY=${REPOSITORY:-openkruise/sandbox-manager}
IMAGE=${REPOSITORY}:${TAG}

echo "Building image: ${IMAGE}"
podman build --platform linux/amd64 -t "${IMAGE}" -f dockerfiles/sandbox-manager.Dockerfile .

echo "Pushing image: ${IMAGE}"
podman push "${IMAGE}"

echo "Removing image: ${IMAGE}"
podman rmi "${IMAGE}"

echo "Updating tag in deploy/helm/values.yaml to ${TAG}"
sed -i "" "/^sandboxManager:/,/proxy:/ {/tag:/ s/tag: .*/tag: ${TAG}/;}" deploy/helm/values.yaml
