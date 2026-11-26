# slurm-client

A Rust client for the Slurm workload manager that speaks Slurm's own RPC protocol.

## Description

`slurm-client` talks to slurmctld the way `squeue`, `sinfo` and `scontrol` do, over Slurm's binary protocol. It talks to slurmdbd the way `sacct` and `sacctmgr` do. It links no Slurm library and runs no Slurm command. It frames its own messages and asks the local munged or SACK socket for the credential that signs each one.

Each call returns typed records that hold every field Slurm sends. Unset values are `None`, and Slurm's "infinite" is `Limit::Unlimited`.

The client speaks two versions of the protocol. Slurm 25.11's serves controllers from 25.11 on, and Slurm 23.11's serves those from 23.11 through 25.05. `Client::connect` tries the newer one first. A field that only one version sends is `None` or empty under the other. It reads partitions, nodes, jobs, job steps, reservations and licenses. It also reads job priorities, fair-share data, the controller's statistics and the cluster configuration. From slurmdbd it reads the trackable resources, the associations with their limits, and the accounting records of jobs with their steps. It also acts on jobs: cancel, signal, hold, release, requeue, suspend, resume and update. It submits batch jobs.

## Getting Started

### Dependencies

* Rust 1.100 and a tokio runtime.
* A host on the cluster, with slurm.conf and a running munged (`auth/munge`) or a SACK socket (`auth/slurm`).
* For the private test cluster: Docker, [just](https://github.com/casey/just), and a clone of the Slurm source at `../references/SchedMD-slurm`.

### Installing

```
cargo add slurm-client
```

### Executing program

```rust
use slurm_client::{Client, Config};

let slurm = Client::connect(Config::discover()?).await?;
for partition in slurm.partitions().await?.records {
    println!("{} {:?} {}", partition.name, partition.state, partition.nodes);
}
```

Accounting calls go to slurmdbd over one connection. The query says which jobs to read, because slurmdbd filters them itself.

```rust
use std::time::{Duration, SystemTime};

use slurm_client::JobQuery;

let mut accounting = slurm.accounting().await?;
let kinds = accounting.tres().await?;
let a_week_ago = SystemTime::now() - Duration::from_secs(7 * 24 * 3600);
for job in accounting.jobs(&JobQuery::since(a_week_ago).account("zlab")).await? {
    let held = job.tres_alloc.map(|held| held.named(&kinds));
    println!("{} {:?} {:?} {held:?}", job.id, job.state.base, job.elapsed);
}
```

Job calls send what `scancel` and `scontrol` send. The controller decides who may do what.

```rust
use std::time::Duration;

use slurm_client::{JobId, JobUpdate, Limit};

let job = JobId(4242);
slurm.hold(job).await?;
let shorter = JobUpdate::default().time_limit(Limit::Finite(Duration::from_secs(1800)));
slurm.update(job, &shorter).await?;
slurm.release(job).await?;
slurm.cancel(job).await?;
```

`Client::submit` sends what `sbatch` sends for the same options. The job starts in the caller's working directory with the caller's environment, unless the `BatchJob` names others. `#SBATCH` lines in the script are not read.

```rust
use slurm_client::{BatchJob, Memory};

let job = BatchJob::new("#!/bin/sh\nsrun ./align reads.fq\n")
    .name("align")
    .partition("30mins")
    .cpus(4)
    .memory(Memory::PerNode(8000));
let submitted = slurm.submit(&job).await?;
```

Tests come in ten sets.

```
just check                # format, lint, docs, unit tests and properties
just cluster-check        # tests inside a private one-node cluster in Docker
just cluster-control-check  # job control and submit, in a private cluster of its own
just live-check           # comparison against this host's cluster, and one held job
just cluster-live-check   # the same comparison inside the private cluster
just cluster-requests-check  # each pair of job settings against what sbatch and scontrol send
just cluster-population-check  # the comparison, over a job for each sbatch option
just cluster-recipes-check  # every recipe under examples/, in a filled private cluster
just anchors-check        # the six cluster recipes, for Slurm 23.11 and 25.11
just fuzz                 # every decoder under cargo-fuzz, seeded by the fixtures
```

`just check` also decodes every fixture with each prefix cut and each field overwritten. `just fuzz` needs `cargo install cargo-fuzz`. It takes the seconds to run and the number of processes, as in `just fuzz 600 32`.

The cluster recipes take a Slurm tag, such as `just cluster-check slurm-25-11-9-1`.

`just fixtures` records reply bodies from the private cluster into `tests/fixtures/23.11`. `just fixtures slurm-25-11-9-1 25.11` records the other version's. It also records, under `requests/`, what `scontrol`, `scancel` and `sbatch` send for each job call, and the encoders are tested against those bytes.

## Help

The API reference for each release is on [docs.rs](https://docs.rs/slurm-client). The reference for `main` is at <https://ramirc0.github.io/slurm-client/>. Its [recipes](https://ramirc0.github.io/slurm-client/slurm_client/recipes/) walk through whole programs, which are under `examples/`.

`Error::Unreachable` with "unexpected end of file" means the controller closed the connection without a reply. It does that when it rejects the protocol version, the credential or the message hash. The controller's log says which.

A controller logs an error for each protocol version it rejects. A tool that runs for long or connects often SHOULD set `Config::protocol`, so `Client::connect` does not ask.

`Error::Unreachable` with "no reply within 10s" from slurmdbd means the query outlasted `Config::timeout`. A week of jobs with their steps on a busy cluster can take minutes. Narrow the query, call `JobQuery::without_steps`, or raise the timeout.

## Authors

Christian Ramirez

## Version History

See [CHANGELOG.md](CHANGELOG.md).

## License

This project is licensed under the GNU General Public License, version 2 or later. See [LICENSE](LICENSE).

## Acknowledgments

* [Slurm](https://github.com/SchedMD/slurm), whose source defines the protocol.
* [README template](https://gist.github.com/DomPizzie/7a5ff55ffa9081f2de27c315f5018afc)
