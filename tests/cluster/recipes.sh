#!/usr/bin/env bash
# Runs every recipe under examples/ inside the private cluster that CLUSTER names, through cargo's
# target runner. A recipe that exits nonzero fails the run.
set -euo pipefail

docker exec --interactive "$CLUSTER" bash <tests/cluster/populate.sh
docker exec --user alice "$CLUSTER" sh -c 'printf "#!/bin/sh\ntrue\n" >/tmp/works.sh'

cargo run --quiet --example capacity
cargo run --quiet --example submit_and_wait works.sh 1 100
cargo run --quiet --example waiting 4
cargo run --quiet --example shorten 10 debug
cargo run --quiet --example efficiency 1 4
cargo run --quiet --example usage 1

# The exporter runs until it is stopped, so a timeout is its success.
timeout 15 cargo run --quiet --example exporter /tmp/slurm.prom 2 || [ $? -eq 124 ]
docker exec "$CLUSTER" grep --quiet '^slurm_up 1$' /tmp/slurm.prom
