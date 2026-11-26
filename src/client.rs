//! The client: where the servers are, how to sign requests, and one method per call.

mod accounting;
mod credential;
mod exchange;

pub use accounting::Accounting;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use crate::auth::Auth;
use crate::configuration::Configuration;
use crate::error::{DecodeError, Error, ReturnCode};
use crate::job::{BatchJob, Job, JobId, JobUpdate};
use crate::license::License;
use crate::limit::Limit;
use crate::listing::Listing;
use crate::message::MessageType;
use crate::node::Node;
use crate::partition::Partition;
use crate::priority::JobPriority;
use crate::protocol::Protocol;
use crate::reservation::Reservation;
use crate::rpc::job_description::JobDescription;
use crate::share::Shares;
use crate::statistics::Statistics;
use crate::step::Step;
use crate::user::Uid;
use crate::{conf, frame, rpc};

/// How long a rate-limited call waits before it asks again, as libslurm does.
const BACKOFF: Duration = Duration::from_secs(1);

/// How many times a rate-limited call asks again before it gives up.
const BACKOFF_RETRIES: usize = 5;

/// Where a cluster's controller listens and how to talk to it.
///
/// # Examples
///
/// ```
/// use slurm_client::{Auth, Config};
///
/// let auth = Auth::Munge { socket: "/run/munge/munge.socket.2".into() };
/// let config = Config::new(vec!["ctl-1:6817".into(), "ctl-2:6817".into()], auth);
/// assert_eq!(config.timeout.as_secs(), 10);
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    /// slurmctld's `host:port` addresses, primary first.
    pub controllers: Vec<String>,
    /// The daemon that issues credentials.
    pub auth: Auth,
    /// slurmdbd's `host:port` addresses, primary first. Empty when the site keeps no accounting
    /// there.
    pub accounting: Vec<String>,
    /// The cluster's name, which slurmdbd files its records under.
    pub cluster: Option<String>,
    /// The protocol version to speak. `None` asks the controller which one it accepts, which costs
    /// a round trip, and each version it rejects logs an error there.
    pub protocol: Option<Protocol>,
    /// How long to wait for each server and for the credential daemon.
    pub timeout: Duration,
}

impl Config {
    /// A configuration for the controllers at `controllers`, primary first, with Slurm's default
    /// timeout of ten seconds, no fixed protocol version and no accounting.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::{Auth, Config, Protocol};
    ///
    /// let auth = Auth::Slurm { socket: "/run/slurm/sack.socket".into() };
    /// let mut config = Config::new(vec!["ctl:6817".into()], auth);
    /// config.protocol = Some(Protocol::V23_11);
    /// ```
    pub fn new(controllers: Vec<String>, auth: Auth) -> Self {
        Self {
            controllers,
            auth,
            accounting: Vec::new(),
            cluster: None,
            protocol: None,
            timeout: Duration::from_secs(10),
        }
    }

    /// Reads the configuration from slurm.conf: the file `$SLURM_CONF` names, else
    /// `/etc/slurm/slurm.conf`, else the copy slurmd keeps on a configless cluster.
    ///
    /// # Errors
    ///
    /// Fails when no slurm.conf exists, it cannot be read, or it names no controller.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::Config;
    ///
    /// match Config::discover() {
    ///     Ok(config) => assert!(!config.controllers.is_empty()),
    ///     Err(error) => println!("this host is on no cluster: {error}"),
    /// }
    /// ```
    pub fn discover() -> Result<Self, Error> {
        let path = conf::path().ok_or(Error::NoConf)?;
        let text = std::fs::read_to_string(&path).map_err(|source| Error::ConfUnreadable {
            path: path.clone(),
            source,
        })?;
        let conf = conf::parse(&text);
        if conf.controllers.is_empty() {
            return Err(Error::NoController(path));
        }
        let mut config = Self::new(conf.controllers, conf.auth);
        config.accounting = conf.accounting;
        config.cluster = conf.cluster;
        Ok(config)
    }
}

/// A client for one cluster. Every call opens its own connection, as Slurm's commands do.
///
/// # Examples
///
/// ```no_run
/// # async fn show() -> Result<(), slurm_client::Error> {
/// use slurm_client::{Client, Config};
///
/// let slurm = Client::connect(Config::discover()?).await?;
/// for partition in slurm.partitions().await?.records {
///     println!("{} {}", partition.name, partition.nodes);
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct Client {
    config: Config,
    protocol: Protocol,
    /// The index of the controller that answered last, which each call tries first, so a dead
    /// primary costs one timeout and not one per call.
    answered: AtomicUsize,
}

impl Client {
    /// A client that speaks the newest protocol version the controller accepts, or the one
    /// `config` fixes. Fixing it sends nothing.
    ///
    /// # Errors
    ///
    /// Fails when the controller accepts none of the versions. Its last refusal is the error.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show() -> Result<(), slurm_client::Error> {
    /// use slurm_client::{Client, Config};
    ///
    /// let slurm = Client::connect(Config::discover()?).await?;
    /// println!("the controller speaks {:?}", slurm.protocol());
    /// # Ok(())
    /// # }
    /// ```
    pub async fn connect(config: Config) -> Result<Self, Error> {
        let mut client = Self {
            protocol: config.protocol.unwrap_or(Protocol::NEWEST_FIRST[0]),
            config,
            answered: AtomicUsize::new(0),
        };
        if client.config.protocol.is_some() {
            return Ok(client);
        }
        let mut refusal = Error::Unreachable(Vec::new());
        for protocol in Protocol::NEWEST_FIRST {
            client.protocol = protocol;
            match client.ping().await {
                Ok(()) => return Ok(client),
                Err(error) => refusal = error,
            }
        }
        Err(refusal)
    }

    /// The protocol version the client speaks.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) {
    /// assert!(slurm.protocol() >= slurm_client::Protocol::V23_11);
    /// # }
    /// ```
    pub fn protocol(&self) -> Protocol {
        self.protocol
    }

    /// Checks that a controller answers.
    ///
    /// # Errors
    ///
    /// Fails when no controller answers or it refuses the request.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
    /// slurm.ping().await?;
    /// println!("slurmctld is up");
    /// # Ok(())
    /// # }
    /// ```
    pub async fn ping(&self) -> Result<(), Error> {
        self.call(
            MessageType::REQUEST_PING,
            &[],
            MessageType::RESPONSE_SLURM_RC,
        )
        .await
        .map(drop)
    }

    /// Every job the controller still knows, with the resources each holds.
    ///
    /// # Errors
    ///
    /// Fails when no controller answers, it refuses, or its reply does not decode.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
    /// let jobs = slurm.jobs().await?.records;
    /// let cpus: u32 = jobs.iter().filter_map(|job| job.resources.as_ref()).map(|held| held.cpu_count).sum();
    /// println!("{} jobs hold {cpus} CPUs", jobs.len());
    /// # Ok(())
    /// # }
    /// ```
    pub async fn jobs(&self) -> Result<Listing<Job>, Error> {
        let request = rpc::jobs::request(self.protocol);
        self.job_listing(MessageType::REQUEST_JOB_INFO, &request)
            .await
    }

    /// The jobs of one user.
    ///
    /// # Errors
    ///
    /// Fails when no controller answers, it refuses, or its reply does not decode.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
    /// use slurm_client::Uid;
    ///
    /// for job in slurm.jobs_of(Uid(1000)).await?.records {
    ///     println!("{} {:?}", job.id, job.state.base);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn jobs_of(&self, user: Uid) -> Result<Listing<Job>, Error> {
        let request = rpc::jobs::user_request(user, self.protocol);
        self.job_listing(MessageType::REQUEST_JOB_USER_INFO, &request)
            .await
    }

    /// The records of one job: one for a plain job, and one or more for a job array. A job the
    /// controller no longer knows has none.
    ///
    /// # Errors
    ///
    /// Fails when no controller answers, it refuses for another reason than an unknown job, or its
    /// reply does not decode.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
    /// use slurm_client::JobId;
    ///
    /// match slurm.job(JobId(4242)).await?.first() {
    ///     Some(job) => println!("job 4242 runs on {}", job.nodes),
    ///     None => println!("the controller no longer knows job 4242"),
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn job(&self, job: JobId) -> Result<Vec<Job>, Error> {
        let request = rpc::jobs::single_request(job, self.protocol);
        match self
            .job_listing(MessageType::REQUEST_JOB_INFO_SINGLE, &request)
            .await
        {
            Ok(listing) => Ok(listing.records),
            Err(Error::Slurm(ReturnCode::ESLURM_INVALID_JOB_ID)) => Ok(Vec::new()),
            Err(error) => Err(error),
        }
    }

    async fn job_listing(&self, request: MessageType, body: &[u8]) -> Result<Listing<Job>, Error> {
        let message = MessageType::RESPONSE_JOB_INFO;
        let body = self.call(request, body, message).await?;
        rpc::jobs::decode(&body, self.protocol).map_err(|source| Error::Decode { message, source })
    }

    /// Every node, with the resources its jobs hold.
    ///
    /// # Errors
    ///
    /// Fails when no controller answers, it refuses, or its reply does not decode.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
    /// for node in slurm.nodes().await?.records {
    ///     println!("{} {}/{} CPUs allocated", node.name, node.alloc_cpus, node.cpus);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn nodes(&self) -> Result<Listing<Node>, Error> {
        let message = MessageType::RESPONSE_NODE_INFO;
        let request = rpc::nodes::request(self.protocol);
        let body = self
            .call(MessageType::REQUEST_NODE_INFO, &request, message)
            .await?;
        rpc::nodes::decode(&body, self.protocol).map_err(|source| Error::Decode { message, source })
    }

    /// Every partition, hidden ones included.
    ///
    /// # Errors
    ///
    /// Fails when no controller answers, it refuses, or its reply does not decode.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
    /// for partition in slurm.partitions().await?.records {
    ///     println!("{} has {} CPUs", partition.name, partition.total_cpus);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn partitions(&self) -> Result<Listing<Partition>, Error> {
        let message = MessageType::RESPONSE_PARTITION_INFO;
        let request = rpc::partitions::request(self.protocol);
        let body = self
            .call(MessageType::REQUEST_PARTITION_INFO, &request, message)
            .await?;
        rpc::partitions::decode(&body, self.protocol)
            .map_err(|source| Error::Decode { message, source })
    }

    /// Every step of every job, the batch scripts included.
    ///
    /// # Errors
    ///
    /// Fails when no controller answers, it refuses, or its reply does not decode.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
    /// for step in slurm.steps().await?.records {
    ///     println!("{}.{} has run for {:?}", step.job_id, step.id, step.run_time);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn steps(&self) -> Result<Listing<Step>, Error> {
        let message = MessageType::RESPONSE_JOB_STEP_INFO;
        let request = rpc::steps::request(self.protocol);
        let body = self
            .call(MessageType::REQUEST_JOB_STEP_INFO, &request, message)
            .await?;
        rpc::steps::decode(&body, self.protocol).map_err(|source| Error::Decode { message, source })
    }

    /// The priority of every pending job that is not held, with the factors behind it.
    ///
    /// # Errors
    ///
    /// Fails when no controller answers, it refuses, or its reply does not decode.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
    /// for job in slurm.priorities().await? {
    ///     println!("{} in {:?}: {:?}", job.job_id, job.partition, job.priority);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn priorities(&self) -> Result<Vec<JobPriority>, Error> {
        let message = MessageType::RESPONSE_PRIORITY_FACTORS;
        let request = rpc::priorities::request(self.protocol);
        let body = self
            .call(MessageType::REQUEST_PRIORITY_FACTORS, &request, message)
            .await?;
        rpc::priorities::decode(&body, self.protocol)
            .map_err(|source| Error::Decode { message, source })
    }

    /// The fair-share standing of every account and user the caller may see.
    ///
    /// # Errors
    ///
    /// Fails when no controller answers, it refuses, or its reply does not decode.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
    /// for association in slurm.shares().await?.associations {
    ///     println!("{} has used {}", association.name, association.raw_usage);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn shares(&self) -> Result<Shares, Error> {
        let message = MessageType::RESPONSE_SHARE_INFO;
        let request = rpc::shares::request(self.protocol);
        let body = self
            .call(MessageType::REQUEST_SHARE_INFO, &request, message)
            .await?;
        rpc::shares::decode(&body, self.protocol)
            .map_err(|source| Error::Decode { message, source })
    }

    /// The controller's counters about its threads, jobs, schedulers and served calls.
    ///
    /// # Errors
    ///
    /// Fails when no controller answers, it refuses, or its reply does not decode.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
    /// let statistics = slurm.statistics().await?;
    /// println!("{} jobs started since {:?}", statistics.jobs_started, statistics.since);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn statistics(&self) -> Result<Statistics, Error> {
        let message = MessageType::RESPONSE_STATS_INFO;
        let request = rpc::statistics::request(self.protocol);
        let body = self
            .call(MessageType::REQUEST_STATS_INFO, &request, message)
            .await?;
        rpc::statistics::decode(&body, self.protocol)
            .map_err(|source| Error::Decode { message, source })
    }

    /// The cluster's configuration, as `scontrol show config` shows it.
    ///
    /// # Errors
    ///
    /// Fails when no controller answers, it refuses, or its reply does not decode.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
    /// let configuration = slurm.configuration().await?;
    /// println!("scheduler: {:?}", configuration.scheduler_type);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn configuration(&self) -> Result<Configuration, Error> {
        let message = MessageType::RESPONSE_BUILD_INFO;
        let request = rpc::configuration::request(self.protocol);
        let body = self
            .call(MessageType::REQUEST_BUILD_INFO, &request, message)
            .await?;
        rpc::configuration::decode(&body, self.protocol)
            .map_err(|source| Error::Decode { message, source })
    }

    /// Every reservation.
    ///
    /// # Errors
    ///
    /// Fails when no controller answers, it refuses, or its reply does not decode.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
    /// for reservation in slurm.reservations().await?.records {
    ///     println!("{} holds {}", reservation.name, reservation.nodes);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn reservations(&self) -> Result<Listing<Reservation>, Error> {
        let message = MessageType::RESPONSE_RESERVATION_INFO;
        let request = rpc::reservations::request(self.protocol);
        let body = self
            .call(MessageType::REQUEST_RESERVATION_INFO, &request, message)
            .await?;
        rpc::reservations::decode(&body, self.protocol)
            .map_err(|source| Error::Decode { message, source })
    }

    /// Every license, with how many are in use.
    ///
    /// # Errors
    ///
    /// Fails when no controller answers, it refuses, or its reply does not decode.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
    /// for license in slurm.licenses().await?.records {
    ///     println!("{}: {} of {} in use", license.name, license.in_use, license.total);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn licenses(&self) -> Result<Listing<License>, Error> {
        let message = MessageType::RESPONSE_LICENSE_INFO;
        let request = rpc::licenses::request(self.protocol);
        let body = self
            .call(MessageType::REQUEST_LICENSE_INFO, &request, message)
            .await?;
        rpc::licenses::decode(&body, self.protocol)
            .map_err(|source| Error::Decode { message, source })
    }

    /// Submits a batch job and returns its number. The controller takes the job's owner and the
    /// submitting host from the request's credential.
    ///
    /// # Errors
    ///
    /// Fails when no controller answers, it refuses the job, or its reply does not decode. Fails
    /// with [`Error::Invalid`], before anything is sent, for a setting whose value Slurm would
    /// read as another.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
    /// use slurm_client::BatchJob;
    ///
    /// let job = BatchJob::new("#!/bin/sh\nhostname\n").partition("30mins").cpus(4);
    /// let submitted = slurm.submit(&job).await?;
    /// println!("Submitted batch job {submitted}");
    /// # Ok(())
    /// # }
    /// ```
    pub async fn submit(&self, job: &BatchJob) -> Result<JobId, Error> {
        let message = MessageType::RESPONSE_SUBMIT_BATCH_JOB;
        let request = rpc::job_description::encode(&job.0, self.protocol)?;
        let body = self
            .call(MessageType::REQUEST_SUBMIT_BATCH_JOB, &request, message)
            .await?;
        let (submitted, words) = rpc::job_description::submitted(&body, self.protocol)
            .map_err(|source| Error::Decode { message, source })?;
        // sbatch prints what the site's submit plugin says to the user, and this logs it.
        if let Some(words) = words {
            tracing::info!("slurmctld: {words}");
        }
        Ok(submitted)
    }

    /// Cancels a job: its steps are killed and it leaves the queue.
    ///
    /// # Errors
    ///
    /// Fails when no controller answers or it refuses, as it does for another user's job.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
    /// use slurm_client::JobId;
    ///
    /// slurm.cancel(JobId(4242)).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn cancel(&self, job: JobId) -> Result<(), Error> {
        const SIGKILL: u16 = 9;
        self.signal(job, SIGKILL).await
    }

    /// Sends a signal to a job's steps, by its number on the cluster's nodes, such as 15 for
    /// `SIGTERM`. Signal 9, `SIGKILL`, cancels the job.
    ///
    /// # Errors
    ///
    /// Fails when no controller answers or it refuses, as it does for a job that does not run.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
    /// use slurm_client::JobId;
    ///
    /// let sigusr1 = 10;
    /// slurm.signal(JobId(4242), sigusr1).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn signal(&self, job: JobId, signal: u16) -> Result<(), Error> {
        let request = rpc::control::kill_request(&job.to_string(), signal, self.protocol);
        self.control(MessageType::REQUEST_KILL_JOB, &request).await
    }

    /// Holds a pending job, so the scheduler passes it over until it is released.
    ///
    /// # Errors
    ///
    /// Fails when no controller answers or it refuses, as it does for a job that has started.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
    /// use slurm_client::JobId;
    ///
    /// slurm.hold(JobId(4242)).await?;
    /// slurm.release(JobId(4242)).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn hold(&self, job: JobId) -> Result<(), Error> {
        let held = JobDescription {
            priority: Some(Limit::Finite(0)),
            alloc_sid: Some(0),
            ..JobDescription::default()
        };
        self.describe(job, held).await
    }

    /// Releases a held job. An owner cannot release a job that an operator holds.
    ///
    /// # Errors
    ///
    /// Fails when no controller answers or it refuses.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
    /// use slurm_client::JobId;
    ///
    /// slurm.release(JobId(4242)).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn release(&self, job: JobId) -> Result<(), Error> {
        let released = JobDescription {
            priority: Some(Limit::Unlimited),
            ..JobDescription::default()
        };
        self.describe(job, released).await
    }

    /// Changes a job's settings.
    ///
    /// # Errors
    ///
    /// Fails when no controller answers or it refuses a change. [`Error::Refused`] names the
    /// array tasks it refused the change for. Fails with [`Error::Invalid`], before anything is
    /// sent, for a setting whose value Slurm would read as another.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
    /// use std::time::Duration;
    ///
    /// use slurm_client::{JobId, JobUpdate, Limit};
    ///
    /// let shorter = JobUpdate::default().time_limit(Limit::Finite(Duration::from_secs(1800)));
    /// slurm.update(JobId(4242), &shorter).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn update(&self, job: JobId, changes: &JobUpdate) -> Result<(), Error> {
        self.describe(job, changes.0.clone()).await
    }

    async fn describe(&self, job: JobId, mut changes: JobDescription) -> Result<(), Error> {
        changes.job_id_str = Some(job.to_string());
        let request = rpc::job_description::encode(&changes, self.protocol)?;
        self.control(MessageType::REQUEST_UPDATE_JOB, &request)
            .await
    }

    /// Puts a running batch job back in the queue, to start again from the top of its script.
    ///
    /// # Errors
    ///
    /// Fails when no controller answers or it refuses, as it does for a job that may not be
    /// requeued.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
    /// use slurm_client::JobId;
    ///
    /// slurm.requeue(JobId(4242)).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn requeue(&self, job: JobId) -> Result<(), Error> {
        let request = rpc::control::requeue_request(&job.to_string(), self.protocol);
        self.control(MessageType::REQUEST_JOB_REQUEUE, &request)
            .await
    }

    /// Suspends a running job: its processes stop and it keeps its memory. Only an operator may.
    ///
    /// # Errors
    ///
    /// Fails when no controller answers or it refuses.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
    /// use slurm_client::JobId;
    ///
    /// slurm.suspend(JobId(4242)).await?;
    /// slurm.resume(JobId(4242)).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn suspend(&self, job: JobId) -> Result<(), Error> {
        self.suspension(job, rpc::control::SUSPEND).await
    }

    /// Resumes a suspended job. Only an operator may.
    ///
    /// # Errors
    ///
    /// Fails when no controller answers or it refuses.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
    /// use slurm_client::JobId;
    ///
    /// slurm.resume(JobId(4242)).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn resume(&self, job: JobId) -> Result<(), Error> {
        self.suspension(job, rpc::control::RESUME).await
    }

    async fn suspension(&self, job: JobId, op: u16) -> Result<(), Error> {
        let request = rpc::control::suspend_request(&job.to_string(), op, self.protocol);
        self.control(MessageType::REQUEST_SUSPEND, &request).await
    }

    /// Sends one request and returns the body of the reply, which must be of type `expected`.
    async fn call(
        &self,
        message: MessageType,
        body: &[u8],
        expected: MessageType,
    ) -> Result<Vec<u8>, Error> {
        match self.reply(message, body, expected).await? {
            (got, body) if got == expected => Ok(body),
            (got, _) => Err(Error::Unexpected { expected, got }),
        }
    }

    /// Sends one request that acts on jobs. The controller answers with one return code, or with
    /// one for each group of array tasks.
    async fn control(&self, message: MessageType, body: &[u8]) -> Result<(), Error> {
        let expected = MessageType::RESPONSE_SLURM_RC;
        match self.reply(message, body, expected).await? {
            (MessageType::RESPONSE_SLURM_RC, _) => Ok(()),
            (message @ MessageType::RESPONSE_JOB_ARRAY_ERRORS, body) => {
                let refusals = rpc::control::array_errors(&body, self.protocol)
                    .map_err(|source| Error::Decode { message, source })?;
                if refusals.is_empty() {
                    Ok(())
                } else {
                    Err(Error::Refused(refusals))
                }
            }
            (got, _) => Err(Error::Unexpected { expected, got }),
        }
    }

    /// Sends one request to the controllers in turn and returns the reply's type and body. A
    /// controller in standby passes the call on to the next, and a rate-limited call is asked
    /// again. `expected` names the reply in a decoding error.
    async fn reply(
        &self,
        message: MessageType,
        body: &[u8],
        expected: MessageType,
    ) -> Result<(MessageType, Vec<u8>), Error> {
        let hash = frame::hash(message, body);
        let issue = credential::credential(&self.config.auth, self.protocol, &hash);
        let credential = tokio::time::timeout(self.config.timeout, issue)
            .await
            .map_err(|_| Error::Credential {
                socket: self.config.auth.socket().to_owned(),
                reason: format!("no reply within {:?}", self.config.timeout),
            })??;
        let request = frame::request(self.protocol, message, &credential, body);

        let controllers = &self.config.controllers;
        let first = self.answered.load(Ordering::Relaxed);
        let mut failures = Vec::new();
        for i in (0..controllers.len()).map(|n| (first + n) % controllers.len()) {
            let address = &controllers[i];
            let mut retries = 0;
            let answer = loop {
                match self.answer(address, &request, expected).await {
                    Err(Error::Slurm(ReturnCode::SLURMCTLD_COMMUNICATIONS_BACKOFF))
                        if retries < BACKOFF_RETRIES =>
                    {
                        retries += 1;
                        tokio::time::sleep(BACKOFF).await;
                    }
                    answer => break answer,
                }
            };
            match answer {
                Err(Error::Slurm(
                    ReturnCode::ESLURM_IN_STANDBY_MODE | ReturnCode::ESLURM_IN_STANDBY_USE_BACKUP,
                )) => failures.push(format!("{address}: in standby")),
                Err(Error::Unreachable(reasons)) => failures.extend(reasons),
                answer => {
                    if self.answered.swap(i, Ordering::Relaxed) != i {
                        tracing::info!("slurmctld at {address} answers now");
                    }
                    return answer;
                }
            }
        }
        Err(Error::Unreachable(failures))
    }

    /// One controller's answer to a framed request: the reply's type and body. A return code other
    /// than success is an error, and one that comes with words reads as a plain return code.
    async fn answer(
        &self,
        address: &str,
        request: &[u8],
        expected: MessageType,
    ) -> Result<(MessageType, Vec<u8>), Error> {
        let unreachable = |reason: String| Error::Unreachable(vec![format!("{address}: {reason}")]);
        let reply =
            tokio::time::timeout(self.config.timeout, exchange::round_trip(address, request))
                .await
                .map_err(|_| unreachable(format!("no reply within {:?}", self.config.timeout)))?
                .map_err(|error| unreachable(error.to_string()))?;
        let decode = |source: DecodeError| Error::Decode {
            message: expected,
            source,
        };
        let (got, body) = frame::reply(&reply, self.protocol).map_err(decode)?;
        let code = match got {
            MessageType::RESPONSE_SLURM_RC => rpc::return_code(body).map_err(decode)?,
            MessageType::RESPONSE_SLURM_RC_MSG => {
                let (code, words) = rpc::control::return_code_message(body).map_err(decode)?;
                // libslurm logs the words and returns the code, and so does this.
                if let Some(words) = words {
                    tracing::warn!("slurmctld at {address}: {words}");
                }
                code
            }
            _ => return Ok((got, body.to_vec())),
        };
        if code != ReturnCode(0) {
            return Err(Error::Slurm(code));
        }
        Ok((MessageType::RESPONSE_SLURM_RC, Vec::new()))
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::Arc;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, UnixListener};

    use super::*;
    use crate::pack::Pack;

    /// A SACK socket that signs every request.
    fn sack(socket: &Path) {
        let listener = UnixListener::bind(socket).unwrap();
        tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let _protocol = stream.read_u16().await.unwrap();
                let len = stream.read_u32().await.unwrap() as usize;
                let mut rest = vec![0; len - 4];
                stream.read_exact(&mut rest).await.unwrap();
                stream.write_u32(4).await.unwrap();
                stream.write_all(b"a.b\0").await.unwrap();
            }
        });
    }

    /// A reply frame with its length prefix, without a credential, as slurmctld sends it.
    fn reply(message: MessageType, body: &[u8]) -> Vec<u8> {
        let mut frame = Pack::default();
        frame
            .u16(Protocol::V23_11.number())
            .u16(1 << 6)
            .u16(message.0)
            .u32(u32::try_from(body.len()).unwrap())
            .u16(0)
            .u16(0)
            .u16(0)
            .raw(body);
        let frame = frame.into_bytes();
        let mut prefixed = Pack::default();
        prefixed.mem(&frame);
        prefixed.into_bytes()
    }

    fn return_code(code: ReturnCode) -> Vec<u8> {
        reply(MessageType::RESPONSE_SLURM_RC, &code.0.to_be_bytes())
    }

    /// A slurmctld that sends `replies` in turn, then repeats the last, and counts requests.
    /// An empty reply hangs up.
    async fn controller(replies: Vec<Vec<u8>>) -> (String, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let requests = Arc::new(AtomicUsize::new(0));
        let counted = requests.clone();
        tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let served = counted.fetch_add(1, Ordering::SeqCst);
                let reply = &replies[served.min(replies.len() - 1)];
                if reply.is_empty() {
                    continue;
                }
                let len = stream.read_u32().await.unwrap() as usize;
                let mut request = vec![0; len];
                stream.read_exact(&mut request).await.unwrap();
                stream.write_all(reply).await.unwrap();
            }
        });
        (address, requests)
    }

    /// A client of the controllers at `addresses` that signs through a mock SACK socket.
    async fn client(addresses: Vec<String>, dir: &Path) -> Client {
        let socket = dir.join("sack.socket");
        sack(&socket);
        let mut config = Config::new(addresses, Auth::Slurm { socket });
        config.protocol = Some(Protocol::V23_11);
        Client::connect(config).await.unwrap()
    }

    fn count(requests: &AtomicUsize) -> usize {
        requests.load(Ordering::SeqCst)
    }

    #[tokio::test]
    async fn calls_go_first_to_the_controller_that_answered_last() {
        let dir = tempfile::tempdir().unwrap();
        let (primary, refused) = controller(vec![Vec::new()]).await;
        let (backup, answered) = controller(vec![return_code(ReturnCode(0))]).await;
        let slurm = client(vec![primary, backup], dir.path()).await;
        slurm.ping().await.unwrap();
        assert_eq!((count(&refused), count(&answered)), (1, 1));
        slurm.ping().await.unwrap();
        slurm.ping().await.unwrap();
        assert_eq!((count(&refused), count(&answered)), (1, 3));
    }

    #[tokio::test]
    async fn a_controller_in_standby_passes_calls_on_to_the_next() {
        let dir = tempfile::tempdir().unwrap();
        let standby = return_code(ReturnCode::ESLURM_IN_STANDBY_MODE);
        let (backup, standing_by) = controller(vec![standby]).await;
        let (primary, answered) = controller(vec![return_code(ReturnCode(0))]).await;
        let slurm = client(vec![backup, primary], dir.path()).await;
        slurm.ping().await.unwrap();
        slurm.ping().await.unwrap();
        assert_eq!((count(&standing_by), count(&answered)), (1, 2));
    }

    #[tokio::test(start_paused = true)]
    async fn a_rate_limited_call_is_asked_again() {
        let dir = tempfile::tempdir().unwrap();
        let limited = return_code(ReturnCode::SLURMCTLD_COMMUNICATIONS_BACKOFF);
        let (address, requests) =
            controller(vec![limited.clone(), limited, return_code(ReturnCode(0))]).await;
        let slurm = client(vec![address], dir.path()).await;
        slurm.ping().await.unwrap();
        assert_eq!(count(&requests), 3);
    }

    #[tokio::test]
    async fn refusals_and_wrong_replies_are_typed_errors() {
        let dir = tempfile::tempdir().unwrap();
        let denied = return_code(ReturnCode::ESLURM_ACCESS_DENIED);
        let (address, _) = controller(vec![denied, return_code(ReturnCode(0))]).await;
        let slurm = client(vec![address], dir.path()).await;
        assert!(matches!(
            slurm.partitions().await,
            Err(Error::Slurm(ReturnCode::ESLURM_ACCESS_DENIED))
        ));
        assert!(matches!(
            slurm.partitions().await,
            Err(Error::Unexpected {
                expected: MessageType::RESPONSE_PARTITION_INFO,
                got: MessageType::RESPONSE_SLURM_RC,
            })
        ));
    }

    #[tokio::test]
    async fn a_job_request_reads_each_form_of_the_controllers_answer() {
        let dir = tempfile::tempdir().unwrap();
        let mut worded = Pack::default();
        worded
            .u32(ReturnCode::ESLURM_ACCESS_DENIED.0)
            .str(Some("not yours"));
        let mut tasks = Pack::default();
        tasks.u32(2);
        tasks.u32(0).str(Some("7_1")).str(None);
        tasks
            .u32(ReturnCode::ESLURM_JOB_NOT_PENDING.0)
            .str(Some("7_2"))
            .str(None);
        let mut accepted = Pack::default();
        accepted.u32(1).u32(0).str(Some("7_[1-2]")).str(None);
        let array_errors = MessageType::RESPONSE_JOB_ARRAY_ERRORS;
        let (address, _) = controller(vec![
            reply(MessageType::RESPONSE_SLURM_RC_MSG, &worded.into_bytes()),
            reply(array_errors, &tasks.into_bytes()),
            reply(array_errors, &accepted.into_bytes()),
            return_code(ReturnCode(0)),
        ])
        .await;
        let slurm = client(vec![address], dir.path()).await;
        assert!(matches!(
            slurm.hold(JobId(7)).await,
            Err(Error::Slurm(ReturnCode::ESLURM_ACCESS_DENIED))
        ));
        let Err(Error::Refused(refusals)) = slurm.hold(JobId(7)).await else {
            panic!("a refused task is an error");
        };
        assert_eq!(refusals.len(), 1);
        assert_eq!(refusals[0].job, "7_2");
        assert_eq!(refusals[0].code, ReturnCode::ESLURM_JOB_NOT_PENDING);
        slurm.hold(JobId(7)).await.unwrap();
        slurm.cancel(JobId(7)).await.unwrap();
    }

    #[tokio::test]
    async fn no_controller_and_no_credential_daemon_are_typed_errors() {
        let dir = tempfile::tempdir().unwrap();
        let (dead, _) = controller(vec![Vec::new()]).await;
        let slurm = client(vec![dead], dir.path()).await;
        assert!(
            matches!(slurm.ping().await, Err(Error::Unreachable(reasons)) if reasons.len() == 1)
        );

        let socket = dir.path().join("absent.socket");
        let mut config = Config::new(vec!["127.0.0.1:1".into()], Auth::Munge { socket });
        config.protocol = Some(Protocol::V23_11);
        let slurm = Client::connect(config).await.unwrap();
        assert!(matches!(slurm.ping().await, Err(Error::Credential { .. })));
    }

    #[tokio::test(start_paused = true)]
    async fn a_credential_daemon_that_never_answers_fails_the_call() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("munge.socket");
        let _listener = UnixListener::bind(&socket).unwrap();
        let mut config = Config::new(Vec::new(), Auth::Munge { socket });
        config.protocol = Some(Protocol::V23_11);
        let slurm = Client::connect(config).await.unwrap();
        assert!(matches!(slurm.ping().await, Err(Error::Credential { .. })));
    }

    /// Saves reply bodies from the private cluster as fixtures. `just fixtures` runs this inside
    /// the cluster's container and copies the files out.
    #[tokio::test]
    #[ignore = "needs the private cluster"]
    async fn record_fixtures() {
        let slurm = Client::connect(Config::discover().unwrap()).await.unwrap();
        let calls = [
            (
                "configuration",
                MessageType::REQUEST_BUILD_INFO,
                rpc::configuration::request(slurm.protocol),
                MessageType::RESPONSE_BUILD_INFO,
            ),
            (
                "jobs",
                MessageType::REQUEST_JOB_INFO,
                rpc::jobs::request(slurm.protocol),
                MessageType::RESPONSE_JOB_INFO,
            ),
            (
                "licenses",
                MessageType::REQUEST_LICENSE_INFO,
                rpc::licenses::request(slurm.protocol),
                MessageType::RESPONSE_LICENSE_INFO,
            ),
            (
                "nodes",
                MessageType::REQUEST_NODE_INFO,
                rpc::nodes::request(slurm.protocol),
                MessageType::RESPONSE_NODE_INFO,
            ),
            (
                "partitions",
                MessageType::REQUEST_PARTITION_INFO,
                rpc::partitions::request(slurm.protocol),
                MessageType::RESPONSE_PARTITION_INFO,
            ),
            (
                "priorities",
                MessageType::REQUEST_PRIORITY_FACTORS,
                rpc::priorities::request(slurm.protocol),
                MessageType::RESPONSE_PRIORITY_FACTORS,
            ),
            (
                "reservations",
                MessageType::REQUEST_RESERVATION_INFO,
                rpc::reservations::request(slurm.protocol),
                MessageType::RESPONSE_RESERVATION_INFO,
            ),
            (
                "shares",
                MessageType::REQUEST_SHARE_INFO,
                rpc::shares::request(slurm.protocol),
                MessageType::RESPONSE_SHARE_INFO,
            ),
            (
                "statistics",
                MessageType::REQUEST_STATS_INFO,
                rpc::statistics::request(slurm.protocol),
                MessageType::RESPONSE_STATS_INFO,
            ),
            (
                "steps",
                MessageType::REQUEST_JOB_STEP_INFO,
                rpc::steps::request(slurm.protocol),
                MessageType::RESPONSE_JOB_STEP_INFO,
            ),
        ];
        std::fs::create_dir_all("fixtures").unwrap();
        for (name, message, request, expected) in calls {
            let body = slurm.call(message, &request, expected).await.unwrap();
            std::fs::write(format!("fixtures/{name}.bin"), body).unwrap();
        }

        let mut accounting = slurm.accounting().await.unwrap();
        let every_job = crate::accounting::JobQuery::since(std::time::SystemTime::UNIX_EPOCH);
        let calls = [
            (
                "accounting-tres",
                MessageType::DBD_GET_TRES,
                rpc::accounting::tres_request(slurm.protocol),
                MessageType::DBD_GOT_TRES,
            ),
            (
                "accounting-associations",
                MessageType::DBD_GET_ASSOCS,
                rpc::accounting::associations_request(
                    slurm.config.cluster.as_deref(),
                    slurm.protocol,
                ),
                MessageType::DBD_GOT_ASSOCS,
            ),
            (
                "accounting-jobs",
                MessageType::DBD_GET_JOBS_COND,
                rpc::accounting::jobs_request(
                    &every_job,
                    slurm.config.cluster.as_deref(),
                    std::time::SystemTime::now(),
                    slurm.protocol,
                ),
                MessageType::DBD_GOT_JOBS,
            ),
        ];
        for (name, message, request, expected) in calls {
            let body = accounting.call(message, &request, expected).await.unwrap();
            std::fs::write(format!("fixtures/{name}.bin"), body).unwrap();
        }

        // The requests of Slurm's own commands, which the encoders must match byte for byte. The
        // commands that end a job come last.
        let update = MessageType::REQUEST_UPDATE_JOB;
        std::fs::create_dir_all("fixtures/requests").unwrap();
        std::fs::write("fixtures/requests/submit.sh", "#!/bin/sh\necho \"$@\"\n").unwrap();
        let commands: [(&str, MessageType, &[&str]); 9] = [
            ("hold", update, &["scontrol", "hold", "4"]),
            ("release", update, &["scontrol", "release", "4"]),
            (
                "update",
                update,
                &[
                    "scontrol",
                    "update",
                    "JobId=4",
                    "JobName=renamed",
                    "Partition=long",
                    "TimeLimit=10",
                    "Nice=7",
                    "Priority=5000",
                    "Account=lab",
                    "QOS=normal",
                    "Comment=moved",
                    "StartTime=2030-01-01T00:00:00",
                ],
            ),
            (
                "suspend",
                MessageType::REQUEST_SUSPEND,
                &["scontrol", "suspend", "1"],
            ),
            (
                "resume",
                MessageType::REQUEST_SUSPEND,
                &["scontrol", "resume", "1"],
            ),
            (
                "signal",
                MessageType::REQUEST_KILL_JOB,
                &["scancel", "--signal=CONT", "1"],
            ),
            ("cancel", MessageType::REQUEST_KILL_JOB, &["scancel", "5"]),
            (
                "requeue",
                MessageType::REQUEST_JOB_REQUEUE,
                &["scontrol", "requeue", "1"],
            ),
            (
                "submit",
                MessageType::REQUEST_SUBMIT_BATCH_JOB,
                &[
                    "sbatch",
                    "--propagate=NONE",
                    "--hold",
                    "--job-name=align",
                    "--partition=long",
                    "--account=lab",
                    "--qos=normal",
                    "--time=10",
                    "--ntasks=2",
                    "--cpus-per-task=2",
                    "--nodes=1",
                    "--mem=100",
                    "--chdir=/home/alice",
                    "--output=align-%j.out",
                    "--error=align-%j.err",
                    "fixtures/requests/submit.sh",
                    "first",
                    "second",
                ],
            ),
        ];
        for (name, message, command) in commands {
            let controller = &slurm.config.controllers[0];
            match request_of(command, message, controller).await {
                Some(body) => {
                    std::fs::write(format!("fixtures/requests/{name}.bin"), body).unwrap();
                }
                None => println!("{command:?} sent no {message}"),
            }
        }

        let job = BatchJob::new("#!/bin/sh\ntrue\n").held();
        let request = rpc::job_description::encode(&job.0, slurm.protocol).unwrap();
        let body = slurm
            .call(
                MessageType::REQUEST_SUBMIT_BATCH_JOB,
                &request,
                MessageType::RESPONSE_SUBMIT_BATCH_JOB,
            )
            .await
            .unwrap();
        std::fs::write("fixtures/submitted.bin", body).unwrap();
    }

    async fn read_frame(stream: &mut tokio::net::TcpStream) -> Vec<u8> {
        let len = stream.read_u32().await.unwrap() as usize;
        let mut frame = vec![0; len];
        stream.read_exact(&mut frame).await.unwrap();
        frame
    }

    async fn write_frame(stream: &mut tokio::net::TcpStream, frame: &[u8]) {
        stream
            .write_u32(u32::try_from(frame.len()).unwrap())
            .await
            .unwrap();
        stream.write_all(frame).await.unwrap();
    }

    /// Runs one of Slurm's commands through a proxy in front of the controller, and returns the
    /// body of the request of type `message` that the command sent, if it sent one.
    async fn request_of(
        command: &[&str],
        message: MessageType,
        controller: &str,
    ) -> Option<Vec<u8>> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let conf = std::fs::read_to_string("/etc/slurm/slurm.conf").unwrap();
        let conf = conf.replace("SlurmctldHost=cluster", "SlurmctldHost=cluster(127.0.0.1)");
        // sbatch sends this path in its environment, so it is the same for every command.
        let path = "proxied.conf";
        std::fs::write(path, format!("{conf}\nSlurmctldPort={port}\n")).unwrap();

        let sent = Arc::new(std::sync::Mutex::new(None));
        let seen = sent.clone();
        let controller = controller.to_owned();
        let proxy = tokio::spawn(async move {
            loop {
                let (mut client, _) = listener.accept().await.unwrap();
                let request = read_frame(&mut client).await;
                // The header opens with the version, the flags, the type and the body's length.
                if MessageType(u16::from_be_bytes([request[4], request[5]])) == message {
                    let len = u32::from_be_bytes(request[6..10].try_into().unwrap()) as usize;
                    *seen.lock().unwrap() = Some(request[request.len() - len..].to_vec());
                }
                let mut server = tokio::net::TcpStream::connect(&controller).await.unwrap();
                write_frame(&mut server, &request).await;
                let reply = read_frame(&mut server).await;
                write_frame(&mut client, &reply).await;
            }
        });
        let command: Vec<String> = command.iter().map(|&word| word.to_owned()).collect();
        let conf = std::env::current_dir().unwrap().join(path);
        tokio::task::spawn_blocking(move || {
            std::process::Command::new(&command[0])
                .args(&command[1..])
                // sbatch sends its environment, so the recorded one is kept short.
                .env_clear()
                .env("PATH", "/usr/bin:/bin")
                .env("SLURM_CONF", conf)
                .status()
                .unwrap()
        })
        .await
        .unwrap();
        proxy.abort();
        sent.lock().unwrap().take()
    }

    /// The description that `command` sent for `ours`, compared byte for byte. The environment is
    /// taken from the command's request, because only the command knows what it adds.
    async fn assert_sent_as(command: &[&str], ours: JobDescription, slurm: &Client) {
        use rpc::job_description::tests::first_difference;
        let message = if ours.script.is_some() {
            MessageType::REQUEST_SUBMIT_BATCH_JOB
        } else {
            MessageType::REQUEST_UPDATE_JOB
        };
        let Some(theirs) = request_of(command, message, &slurm.config.controllers[0]).await else {
            panic!("{command:?} sent no {message}");
        };
        let with = |environment: Vec<String>| {
            let job = JobDescription {
                environment,
                ..ours.clone()
            };
            rpc::job_description::encode(&job, slurm.protocol).unwrap()
        };
        // The array's count ends where no variable and one variable first differ.
        let count = first_difference(&with(Vec::new()), &with(vec![String::new()])).unwrap() - 3;
        let environment = theirs.get(count..).unwrap_or_default();
        let environment = crate::pack::Unpack::new(environment).str_array();
        let ours = with(environment.unwrap_or_default());
        if let Some(at) = first_difference(&ours, &theirs) {
            let around = |bytes: &[u8]| {
                let bytes = &bytes[at.saturating_sub(24)..bytes.len().min(at + 40)];
                format!("{bytes:?}\n{}", String::from_utf8_lossy(bytes))
            };
            panic!(
                "{command:?} at {at}\nours:   {}\ntheirs: {}",
                around(&ours),
                around(&theirs)
            );
        }
    }

    #[tokio::test]
    #[ignore = "needs the private cluster"]
    async fn each_pair_of_settings_is_sent_as_slurms_commands_send_it() {
        type Setting = (&'static str, fn(&mut JobDescription));
        let slurm = Client::connect(Config::discover().unwrap()).await.unwrap();

        let script = "#!/bin/sh\ntrue\n";
        std::fs::write("pairs.sh", script).unwrap();
        // sbatch sends the session it runs in, which is this test's: the sixth field.
        let stat = std::fs::read_to_string("/proc/self/stat").unwrap();
        let session = stat.split_whitespace().nth(5).unwrap().parse().unwrap();
        let options: [Setting; 13] = [
            ("--job-name=pair", |job| job.name = Some("pair".into())),
            ("--partition=long", |job| {
                job.partition = Some("long".into());
            }),
            ("--account=lab", |job| job.account = Some("lab".into())),
            ("--qos=normal", |job| job.qos = Some("normal".into())),
            ("--time=10", |job| {
                job.time_limit = Some(Limit::Finite(Duration::from_secs(600)));
            }),
            ("--ntasks=2", |job| job.num_tasks = Some(2)),
            ("--cpus-per-task=2", |job| job.cpus_per_task = Some(2)),
            ("--nodes=1", |job| {
                (job.min_nodes, job.max_nodes) = (Some(1), Some(1));
            }),
            ("--mem=100", |job| {
                job.pn_min_memory = Some(crate::Memory::PerNode(100));
            }),
            ("--mem-per-cpu=50", |job| {
                job.pn_min_memory = Some(crate::Memory::PerCpu(50));
            }),
            ("--chdir=/home/alice", |job| {
                job.work_dir = Some("/home/alice".into());
            }),
            ("--output=pair-%j.out", |job| {
                job.std_out = Some("pair-%j.out".into());
            }),
            ("--error=/tmp/pair-%j.err", |job| {
                job.std_err = Some("/tmp/pair-%j.err".into());
            }),
        ];
        // sbatch refuses the two memory forms together, and sends nothing.
        let exclusive = ["--mem=100", "--mem-per-cpu=50"];
        for (first, (option, set)) in options.iter().enumerate() {
            for (other, set_other) in &options[first..] {
                if [*option, *other] == exclusive {
                    continue;
                }
                let mut command = vec!["sbatch", "--propagate=NONE", "--hold", option];
                if other != option {
                    command.push(other);
                }
                command.push("./pairs.sh");
                let mut job = JobDescription {
                    script: Some(script.into()),
                    argv: vec!["./pairs.sh".into()],
                    submit_line: Some(command.join(" ")),
                    alloc_sid: Some(session),
                    name: Some("pairs.sh".into()),
                    work_dir: Some("/tmp".into()),
                    priority: Some(Limit::Finite(0)),
                    ..JobDescription::default()
                };
                set(&mut job);
                set_other(&mut job);
                assert_sent_as(&command, job, &slurm).await;
            }
        }

        let changes: [Setting; 9] = [
            ("JobName=renamed", |job| job.name = Some("renamed".into())),
            ("Partition=long", |job| job.partition = Some("long".into())),
            ("TimeLimit=10", |job| {
                job.time_limit = Some(Limit::Finite(Duration::from_secs(600)));
            }),
            ("Nice=7", |job| job.nice = Some(7)),
            ("Priority=5000", |job| {
                job.priority = Some(Limit::Finite(5000));
            }),
            ("Account=lab", |job| job.account = Some("lab".into())),
            ("QOS=normal", |job| job.qos = Some("normal".into())),
            ("Comment=moved", |job| job.comment = Some("moved".into())),
            ("StartTime=2030-01-01T00:00:00", |job| {
                job.begin_time =
                    Some(std::time::SystemTime::UNIX_EPOCH + Duration::from_hours(525_960));
            }),
        ];
        for (first, (change, set)) in changes.iter().enumerate() {
            for (other, set_other) in &changes[first..] {
                let mut command = vec!["scontrol", "update", "JobId=4", change];
                if other != change {
                    command.push(other);
                }
                let mut job = JobDescription {
                    job_id_str: Some("4".into()),
                    ..JobDescription::default()
                };
                set(&mut job);
                set_other(&mut job);
                assert_sent_as(&command, job, &slurm).await;
            }
        }
    }
}
