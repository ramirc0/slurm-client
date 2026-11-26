# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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

[Unreleased]: https://github.com/ramirc0/slurm-client/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/ramirc0/slurm-client/releases/tag/v0.1.0
