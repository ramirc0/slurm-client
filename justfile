slurm_source := justfile_directory() / "../references/SchedMD-slurm"

# List the recipes.
default:
    @just --list

# Check formatting, lint with clippy, build the docs and run the tests.
check:
    cargo fmt --check
    cargo clippy --all-targets -- -D warnings
    RUSTDOCFLAGS="-D warnings" cargo doc --no-deps
    cargo test

# Run the comparisons against the cluster this host belongs to. One test submits a held job and cancels it.
live-check:
    cargo test --test live -- --ignored

# Fuzz every decoder with cargo-fuzz for a number of seconds, seeded by the fixtures. A crash is saved under fuzz/artifacts.
fuzz seconds="600" jobs="32":
    cargo fuzz run --sanitizer none --jobs {{ jobs }} decode fuzz/corpus/decode tests/fixtures -- \
        -max_total_time={{ seconds }} -max_len=8192 -timeout=10

# Build the private cluster's image from the Slurm source at a tag, such as slurm-23-11-4-1.
cluster-image tag="slurm-23-11-4-1":
    #!/usr/bin/env bash
    set -euo pipefail
    scratch=$(if [ -d /scratch ]; then echo "/scratch/$(whoami)"; else echo "/tmp/$(whoami)"; fi)
    mkdir -p "$scratch"
    source=$(mktemp -d -p "$scratch")
    trap 'rm -rf "$source"' EXIT
    git -C {{ slurm_source }} archive {{ tag }} | tar -x -C "$source"
    docker buildx build --quiet --build-context slurm="$source" \
        --tag slurm-client-test:{{ tag }} tests/cluster

# Run a command with CLUSTER naming a fresh private cluster, which is removed afterwards.
[private]
with-cluster tag +command: (cluster-image tag)
    #!/usr/bin/env bash
    set -euo pipefail
    export CLUSTER=slurm-client-test-$$
    docker run --detach --name "$CLUSTER" --hostname cluster slurm-client-test:{{ tag }} > /dev/null
    trap 'docker rm --force "$CLUSTER" > /dev/null' EXIT
    until docker exec "$CLUSTER" test -f /run/cluster-ready; do
        docker inspect --format '{{{{.State.Running}}' "$CLUSTER" | grep -q true
        sleep 0.5
    done
    export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUNNER=tests/cluster/run-inside.sh
    {{ command }}

# Run the tests that need the private cluster, inside a fresh one.
cluster-check tag="slurm-23-11-4-1": (with-cluster tag "cargo test --test cluster -- --ignored")

# Run the tests that change the private cluster's jobs, inside a fresh one.
cluster-control-check tag="slurm-23-11-4-1": (with-cluster tag "cargo test --test control -- --ignored")

# Compare the request of each pair of job settings with what sbatch and scontrol send, inside a fresh private cluster.
cluster-requests-check tag="slurm-23-11-4-1": (with-cluster tag "cargo test --lib -- --ignored each_pair_of_settings")

# Run the comparisons with Slurm's own commands inside a fresh private cluster.
cluster-live-check tag="slurm-23-11-4-1": (with-cluster tag "cargo test --test live -- --ignored")

# Fill a fresh private cluster with a job for each sbatch option, then run the comparisons with Slurm's own commands.
cluster-population-check tag="slurm-23-11-4-1": (with-cluster tag "docker exec -i $CLUSTER bash < tests/cluster/populate.sh && cargo test --test live -- --ignored")

# Run every recipe under examples/ inside a fresh private cluster, filled with a job for each sbatch option.
cluster-recipes-check tag="slurm-23-11-4-1": (with-cluster tag "tests/cluster/recipes.sh")

# Run the private-cluster tests and comparisons for every anchor version.
anchors-check:
    just cluster-check slurm-23-11-4-1
    just cluster-control-check slurm-23-11-4-1
    just cluster-live-check slurm-23-11-4-1
    just cluster-requests-check slurm-23-11-4-1
    just cluster-population-check slurm-23-11-4-1
    just cluster-recipes-check slurm-23-11-4-1
    just cluster-check slurm-25-11-9-1
    just cluster-control-check slurm-25-11-9-1
    just cluster-live-check slurm-25-11-9-1
    just cluster-requests-check slurm-25-11-9-1
    just cluster-population-check slurm-25-11-9-1
    just cluster-recipes-check slurm-25-11-9-1

# Record reply bodies from a fresh private cluster into tests/fixtures/<release>.
fixtures tag="slurm-23-11-4-1" release="23.11": (with-cluster tag "just copy-fixtures " + release)

[private]
copy-fixtures release:
    cargo test --lib -- --ignored record_fixtures
    mkdir -p tests/fixtures/{{ release }}
    docker exec "$CLUSTER" tar -c -C /tmp/fixtures . | tar -x -C tests/fixtures/{{ release }}
