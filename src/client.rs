//! The client: where the servers are, how to sign requests, and one method per call.

mod credential;
mod exchange;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use crate::auth::Auth;
use crate::error::{DecodeError, Error, ReturnCode};
use crate::listing::Listing;
use crate::message::MessageType;
use crate::partition::Partition;
use crate::protocol::Protocol;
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
    /// The protocol version to speak. `None` asks the controller which one it accepts, which costs
    /// a round trip, and each version it rejects logs an error there.
    pub protocol: Option<Protocol>,
    /// How long to wait for each server and for the credential daemon.
    pub timeout: Duration,
}

impl Config {
    /// A configuration for the controllers at `controllers`, primary first, with Slurm's default
    /// timeout of ten seconds and no fixed protocol version.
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
        let (controllers, auth) = conf::parse(&text);
        if controllers.is_empty() {
            return Err(Error::NoController(path));
        }
        Ok(Self::new(controllers, auth))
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

    /// Sends one request to the controllers in turn and returns the body of the reply, which must
    /// be of type `expected`. A controller in standby passes the call on to the next, and a
    /// rate-limited call is asked again.
    async fn call(
        &self,
        message: MessageType,
        body: &[u8],
        expected: MessageType,
    ) -> Result<Vec<u8>, Error> {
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

    /// One controller's answer to a framed request.
    async fn answer(
        &self,
        address: &str,
        request: &[u8],
        expected: MessageType,
    ) -> Result<Vec<u8>, Error> {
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
        if got == MessageType::RESPONSE_SLURM_RC {
            let code = rpc::return_code(body).map_err(decode)?;
            if code != ReturnCode(0) {
                return Err(Error::Slurm(code));
            }
        }
        if got != expected {
            return Err(Error::Unexpected { expected, got });
        }
        Ok(body.to_vec())
    }
}
