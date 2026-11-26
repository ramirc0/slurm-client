#!/usr/bin/env bash
# Cargo's test runner for the private cluster: copies a test binary into the cluster's container and
# runs it there as an ordinary user. The container cannot read the host's home directory.
set -euo pipefail

binary=$1
shift
docker exec --interactive "$CLUSTER" \
	sh -c 'cat > /tmp/test-binary && chmod 755 /tmp/test-binary' <"$binary"
exec docker exec --user alice --workdir /tmp "$CLUSTER" /tmp/test-binary "$@"
