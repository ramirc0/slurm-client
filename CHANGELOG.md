# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- `recipes`, a module of seven worked programs with walkthroughs. Each is also an example, run with `cargo run --example <name>`.

## [0.2.0] - 2026-11-26

### Added

- `Error::Invalid`, which `Client::submit` and `Client::update` return for a setting whose value Slurm would read as another.

### Changed

- `Hostlist::expand` follows Slurm's own grammar. Text may follow a bracket, as in `a[1-2]b`. A name may hold several brackets, as in `rack[1-2]node[1-4]`. Spaces, tabs and newlines separate entries as commas do.
- `Hostlist::expand` fails for a list of over 1,048,576 hosts or a host name over 255 bytes.
- An `Accounting` connection closes when a call times out or is dropped before it finishes. Later calls on it fail with `Error::Unreachable`.

### Fixed

- `Hostlist::expand` returned an empty host name for an empty entry, as in `a,,b`. Slurm drops it.
- A setting at the top of its range was sent as unset or unlimited. Each is now refused.
  - A `nice` beyond 2147483645 either way.
  - A priority, task count or node count of 4294967294 or more.
  - 65534 CPUs or more for a task.
  - A time limit of 4294967294 minutes or more.
  - A memory amount that reaches bit 63.
- Text with a NUL byte was sent whole, and Slurm cut it at the NUL. It is now refused.
- A slurmdbd reply that came after its call had timed out was returned as the answer to the next call.
- A `JobQuery` whose window starts and ends at the far end of time overflowed.

## [0.1.0] - 2026-11-26

### Added

- `Client`, which speaks Slurm's binary protocol to slurmctld over TCP, with failover between controllers and a retry when the controller limits the rate of calls.
- Two protocol versions. Slurm 23.11's serves controllers from 23.11 through 25.05, and Slurm 25.11's serves those from 25.11 on.
- Credentials from munged (`auth/munge`) and from the SACK socket (`auth/slurm`).
- `Config::discover`, which reads the controllers, the accounting host and the authentication type from slurm.conf.
- Reads of partitions, nodes, jobs, job steps, reservations, licenses, job priorities, fair-share data, the controller's statistics and the cluster configuration.
- `Accounting`, which reads trackable resources, associations and the records of jobs with their steps from slurmdbd.
- Job control: `cancel`, `signal`, `hold`, `release`, `requeue`, `suspend`, `resume` and `update`.
- Batch submission with `Client::submit` and `BatchJob`.
- Typed errors that carry Slurm's return codes.

[Unreleased]: https://github.com/ramirc0/slurm-client/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/ramirc0/slurm-client/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/ramirc0/slurm-client/releases/tag/v0.1.0
