//! A batch job a caller describes, to be submitted.

use std::time::Duration;

use crate::limit::Limit;
use crate::memory::Memory;
use crate::rpc::job_description::JobDescription;

/// A batch job to submit with [`Client::submit`](crate::Client::submit): a script and the
/// resources it asks for. A setting left out takes the cluster's default. `#SBATCH` lines in the
/// script are not read.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
///
/// use slurm_client::{BatchJob, Limit, Memory};
///
/// let job = BatchJob::new("#!/bin/sh\nsrun ./align reads.fq\n")
///     .name("align")
///     .partition("30mins")
///     .cpus(4)
///     .memory(Memory::PerNode(8000))
///     .time_limit(Limit::Finite(Duration::from_secs(1200)));
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchJob(pub(crate) JobDescription);

impl BatchJob {
    /// A job that runs `script`, which must open with a `#!` line. As with sbatch, the job starts
    /// in the calling process's working directory and with its environment. The script reads no
    /// input.
    ///
    /// sbatch also sets `SLURM_SUBMIT_DIR`, `SLURM_SUBMIT_HOST` and `SLURM_UMASK` for the job. A
    /// script that reads them needs them in [`environment`](Self::environment).
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::BatchJob;
    ///
    /// let job = BatchJob::new("#!/bin/sh\nhostname\n");
    /// ```
    pub fn new(script: impl Into<String>) -> Self {
        let environment = std::env::vars_os()
            .map(|(name, value)| format!("{}={}", name.to_string_lossy(), value.to_string_lossy()))
            .collect();
        let work_dir = std::env::current_dir()
            .ok()
            .map(|dir| dir.to_string_lossy().into_owned());
        Self(JobDescription {
            script: Some(script.into()),
            environment,
            work_dir,
            ..JobDescription::default()
        })
    }

    /// Names the job.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::BatchJob;
    ///
    /// let job = BatchJob::new("#!/bin/sh\nhostname\n").name("align");
    /// ```
    #[must_use]
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.0.name = Some(name.into());
        self
    }

    /// Asks for a partition, or for the first that can run the job of several separated by commas.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::BatchJob;
    ///
    /// let job = BatchJob::new("#!/bin/sh\nhostname\n").partition("12hours,5days");
    /// ```
    #[must_use]
    pub fn partition(mut self, partition: impl Into<String>) -> Self {
        self.0.partition = Some(partition.into());
        self
    }

    /// Charges the job to an account.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::BatchJob;
    ///
    /// let job = BatchJob::new("#!/bin/sh\nhostname\n").account("zlab");
    /// ```
    #[must_use]
    pub fn account(mut self, account: impl Into<String>) -> Self {
        self.0.account = Some(account.into());
        self
    }

    /// Asks for a quality of service.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::BatchJob;
    ///
    /// let job = BatchJob::new("#!/bin/sh\nhostname\n").qos("long");
    /// ```
    #[must_use]
    pub fn qos(mut self, qos: impl Into<String>) -> Self {
        self.0.qos = Some(qos.into());
        self
    }

    /// Sets the job's time limit. Slurm counts it in whole minutes, so seconds beyond a minute
    /// are dropped.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use slurm_client::{BatchJob, Limit};
    ///
    /// let job = BatchJob::new("#!/bin/sh\nhostname\n")
    ///     .time_limit(Limit::Finite(Duration::from_secs(1800)));
    /// ```
    #[must_use]
    pub fn time_limit(mut self, limit: Limit<Duration>) -> Self {
        self.0.time_limit = Some(limit);
        self
    }

    /// Asks for `count` tasks, as `sbatch --ntasks` does.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::BatchJob;
    ///
    /// let job = BatchJob::new("#!/bin/sh\nsrun ./solver\n").tasks(16);
    /// ```
    #[must_use]
    pub fn tasks(mut self, count: u32) -> Self {
        self.0.num_tasks = Some(count);
        self
    }

    /// Asks for `count` CPUs for each task, as `sbatch --cpus-per-task` does.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::BatchJob;
    ///
    /// let job = BatchJob::new("#!/bin/sh\n./align --threads 8\n").cpus(8);
    /// ```
    #[must_use]
    pub fn cpus(mut self, count: u16) -> Self {
        self.0.cpus_per_task = Some(count);
        self
    }

    /// Asks for exactly `count` nodes, as `sbatch --nodes` does.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::BatchJob;
    ///
    /// let job = BatchJob::new("#!/bin/sh\nsrun ./solver\n").tasks(64).nodes(2);
    /// ```
    #[must_use]
    pub fn nodes(mut self, count: u32) -> Self {
        self.0.min_nodes = Some(count);
        self.0.max_nodes = Some(count);
        self
    }

    /// Asks for memory, on each node as `sbatch --mem` does or for each CPU as
    /// `sbatch --mem-per-cpu` does.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::{BatchJob, Memory};
    ///
    /// let job = BatchJob::new("#!/bin/sh\nhostname\n").memory(Memory::PerCpu(2000));
    /// ```
    #[must_use]
    pub fn memory(mut self, memory: Memory) -> Self {
        self.0.pn_min_memory = Some(memory);
        self
    }

    /// Starts the script in `directory` on the node, in place of the caller's working directory.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::BatchJob;
    ///
    /// let job = BatchJob::new("#!/bin/sh\nhostname\n").work_dir("/home/alice/run-3");
    /// ```
    #[must_use]
    pub fn work_dir(mut self, directory: impl Into<String>) -> Self {
        self.0.work_dir = Some(directory.into());
        self
    }

    /// Writes the script's output to `path`, which may hold sbatch's patterns such as `%j` for
    /// the job's number. A relative path starts at the job's working directory. The default is
    /// `slurm-%j.out` there. The script's errors go to the same file unless
    /// [`error`](Self::error) names another.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::BatchJob;
    ///
    /// let job = BatchJob::new("#!/bin/sh\nhostname\n").output("logs/align-%j.out");
    /// ```
    #[must_use]
    pub fn output(mut self, path: impl Into<String>) -> Self {
        self.0.std_out = Some(path.into());
        self
    }

    /// Writes the script's errors to `path`, which follows the rules of [`output`](Self::output).
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::BatchJob;
    ///
    /// let job = BatchJob::new("#!/bin/sh\nhostname\n").error("logs/align-%j.err");
    /// ```
    #[must_use]
    pub fn error(mut self, path: impl Into<String>) -> Self {
        self.0.std_err = Some(path.into());
        self
    }

    /// Gives the script these variables, in place of the caller's environment. The controller
    /// refuses a job without any.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::BatchJob;
    ///
    /// let job = BatchJob::new("#!/bin/sh\nhostname\n")
    ///     .environment([("PATH", "/usr/bin:/bin"), ("LANG", "C")]);
    /// ```
    #[must_use]
    pub fn environment<Name, Value>(
        mut self,
        variables: impl IntoIterator<Item = (Name, Value)>,
    ) -> Self
    where
        Name: AsRef<str>,
        Value: AsRef<str>,
    {
        self.0.environment = variables
            .into_iter()
            .map(|(name, value)| format!("{}={}", name.as_ref(), value.as_ref()))
            .collect();
        self
    }

    /// Passes arguments to the script.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::BatchJob;
    ///
    /// let job = BatchJob::new("#!/bin/sh\necho \"$1\"\n").arguments(["reads.fq"]);
    /// ```
    #[must_use]
    pub fn arguments<Argument: Into<String>>(
        mut self,
        arguments: impl IntoIterator<Item = Argument>,
    ) -> Self {
        // The node replaces the first entry with the path it saves the script under.
        self.0.argv = std::iter::once("script".to_owned())
            .chain(arguments.into_iter().map(Into::into))
            .collect();
        self
    }

    /// Submits the job held, so it waits until [`Client::release`](crate::Client::release).
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::BatchJob;
    ///
    /// let job = BatchJob::new("#!/bin/sh\nhostname\n").held();
    /// ```
    #[must_use]
    pub fn held(mut self) -> Self {
        self.0.priority = Some(Limit::Finite(0));
        self
    }
}
