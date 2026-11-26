//! slurmdbd's persistent connection: one handshake, then requests and replies without headers.

use std::io;
use std::time::{Duration, SystemTime};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use super::{Client, credential};
use crate::accounting::{JobQuery, JobRecord};
use crate::association::Association;
use crate::error::{DecodeError, Error, ReturnCode};
use crate::frame::{self, MAX_LEN};
use crate::message::MessageType;
use crate::pack::{Pack, Unpack};
use crate::protocol::Protocol;
use crate::rpc;
use crate::tres::TresKind;

/// A connection to slurmdbd, which holds what the cluster's jobs used. Each call sends one request
/// on it and waits for the reply, so calls take `&mut self`. A call that fails to finish, or is
/// dropped before it does, closes the connection, and every later call fails.
///
/// # Examples
///
/// ```no_run
/// # async fn show() -> Result<(), slurm_client::Error> {
/// use slurm_client::{Client, Config};
///
/// let slurm = Client::connect(Config::discover()?).await?;
/// let mut accounting = slurm.accounting().await?;
/// println!("slurmdbd tracks {} resources", accounting.tres().await?.len());
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct Accounting {
    /// `None` once a call did not finish. Its reply may still come, and would answer the next
    /// request.
    stream: Option<TcpStream>,
    address: String,
    cluster: Option<String>,
    protocol: Protocol,
    timeout: Duration,
}

impl Client {
    /// Opens a connection to slurmdbd, at the first of its addresses that answers.
    ///
    /// # Errors
    ///
    /// Fails when the configuration names no slurmdbd, none answers, or it refuses the
    /// connection.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
    /// let mut accounting = slurm.accounting().await?;
    /// for resource in accounting.tres().await? {
    ///     println!("{}: {}", resource.id, resource.kind);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn accounting(&self) -> Result<Accounting, Error> {
        if self.config.accounting.is_empty() {
            return Err(Error::NoAccounting);
        }
        let message = MessageType::PERSIST_INIT;
        let body = rpc::accounting::init(self.config.cluster.as_deref(), self.protocol);
        let hash = frame::hash(message, &body);
        let issue = credential::credential(&self.config.auth, self.protocol, &hash);
        let credential = tokio::time::timeout(self.config.timeout, issue)
            .await
            .map_err(|_| Error::Credential {
                socket: self.config.auth.socket().to_owned(),
                reason: format!("no reply within {:?}", self.config.timeout),
            })??;
        let request = frame::persistent_request(self.protocol, message, &credential, &body);

        let mut failures = Vec::new();
        for address in &self.config.accounting {
            let opened = tokio::time::timeout(self.config.timeout, open(address, &request)).await;
            let (stream, reply) = match opened {
                Ok(Ok(opened)) => opened,
                Ok(Err(error)) => {
                    failures.push(format!("{address}: {error}"));
                    continue;
                }
                Err(_) => {
                    failures.push(format!(
                        "{address}: no reply within {:?}",
                        self.config.timeout
                    ));
                    continue;
                }
            };
            let accounting = Accounting {
                stream: Some(stream),
                address: address.clone(),
                cluster: self.config.cluster.clone(),
                protocol: self.protocol,
                timeout: self.config.timeout,
            };
            accepted(&reply, MessageType::PERSIST_RC)?;
            return Ok(accounting);
        }
        Err(Error::Unreachable(failures))
    }
}

/// Connects, sends the framed handshake and reads the reply.
async fn open(address: &str, request: &[u8]) -> io::Result<(TcpStream, Vec<u8>)> {
    let mut stream = TcpStream::connect(address).await?;
    stream.write_all(request).await?;
    let reply = read(&mut stream).await?;
    Ok((stream, reply))
}

/// Reads one length-prefixed message.
async fn read(stream: &mut TcpStream) -> io::Result<Vec<u8>> {
    let len = stream.read_u32().await? as usize;
    if len > MAX_LEN {
        return Err(io::Error::other(format!("a {len}-byte reply is too large")));
    }
    let mut reply = vec![0; len];
    stream.read_exact(&mut reply).await?;
    Ok(reply)
}

/// The body of a reply of type `expected`. A `PERSIST_RC` with a nonzero code is slurmdbd's refusal.
fn accepted(reply: &[u8], expected: MessageType) -> Result<&[u8], Error> {
    let decode = |source: DecodeError| Error::Decode {
        message: expected,
        source,
    };
    let mut unpack = Unpack::new(reply);
    let got = MessageType(unpack.u16().map_err(decode)?);
    let body = &reply[unpack.offset()..];
    if got == MessageType::PERSIST_RC {
        let verdict = rpc::accounting::verdict(body).map_err(decode)?;
        if verdict.code != ReturnCode(0) {
            return Err(Error::Slurmdbd {
                code: verdict.code,
                comment: verdict.comment.unwrap_or_default(),
            });
        }
    }
    if got != expected {
        return Err(Error::Unexpected { expected, got });
    }
    Ok(body)
}

impl Accounting {
    /// Sends one request and returns the body of the reply, which must be of type `expected`.
    pub(super) async fn call(
        &mut self,
        message: MessageType,
        body: &[u8],
        expected: MessageType,
    ) -> Result<Vec<u8>, Error> {
        let mut request = Pack::default();
        let len = u32::try_from(body.len() + 2).expect("under 4 GiB");
        request.u32(len).u16(message.0).raw(body);
        let request = request.into_bytes();
        let unreachable =
            |reason: String| Error::Unreachable(vec![format!("{}: {reason}", self.address)]);
        let mut stream = self.stream.take().ok_or_else(|| {
            unreachable("the connection closed when a call did not finish".into())
        })?;
        let round_trip = async {
            stream.write_all(&request).await?;
            read(&mut stream).await
        };
        let reply = tokio::time::timeout(self.timeout, round_trip)
            .await
            .map_err(|_| unreachable(format!("no reply within {:?}", self.timeout)))?
            .map_err(|error| unreachable(error.to_string()))?;
        self.stream = Some(stream);
        accepted(&reply, expected).map(<[u8]>::to_vec)
    }

    /// Every kind of trackable resource slurmdbd knows, deleted ones included, because old jobs
    /// can hold a resource that was deleted since.
    ///
    /// # Errors
    ///
    /// Fails when slurmdbd does not answer, it refuses, or its reply does not decode.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
    /// let mut accounting = slurm.accounting().await?;
    /// let resources = accounting.tres().await?;
    /// let gpu = resources.iter().find(|resource| resource.name.as_deref() == Some("gpu"));
    /// println!("GPUs are resource {:?}", gpu.map(|gpu| gpu.id));
    /// # Ok(())
    /// # }
    /// ```
    pub async fn tres(&mut self) -> Result<Vec<TresKind>, Error> {
        let request = rpc::accounting::tres_request(self.protocol);
        self.list(
            MessageType::DBD_GET_TRES,
            &request,
            MessageType::DBD_GOT_TRES,
            rpc::accounting::tres,
        )
        .await
    }

    /// The jobs `query` selects on this cluster, with their steps, as sacct reads them.
    ///
    /// # Errors
    ///
    /// Fails when slurmdbd does not answer, it refuses, or its reply does not decode.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
    /// use std::time::{Duration, SystemTime};
    ///
    /// use slurm_client::JobQuery;
    ///
    /// let a_week_ago = SystemTime::now() - Duration::from_secs(7 * 24 * 3600);
    /// let mut accounting = slurm.accounting().await?;
    /// for job in accounting.jobs(&JobQuery::since(a_week_ago).account("zlab")).await? {
    ///     println!("{} {:?} used {:?} of CPU", job.id, job.state.base, job.total_cpu);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn jobs(&mut self, query: &JobQuery) -> Result<Vec<JobRecord>, Error> {
        let request = rpc::accounting::jobs_request(
            query,
            self.cluster.as_deref(),
            SystemTime::now(),
            self.protocol,
        );
        self.list(
            MessageType::DBD_GET_JOBS_COND,
            &request,
            MessageType::DBD_GOT_JOBS,
            rpc::accounting::jobs,
        )
        .await
    }

    /// Every association on this cluster that the caller may see: each account, and each user in
    /// an account, with its limits. `sacctmgr show associations` lists the same.
    ///
    /// # Errors
    ///
    /// Fails when slurmdbd does not answer, it refuses, or its reply does not decode.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
    /// let mut accounting = slurm.accounting().await?;
    /// let associations = accounting.associations().await?;
    /// let users = associations.iter().filter(|association| association.user.is_some());
    /// println!("{} users may submit jobs", users.count());
    /// # Ok(())
    /// # }
    /// ```
    pub async fn associations(&mut self) -> Result<Vec<Association>, Error> {
        let request = rpc::accounting::associations_request(self.cluster.as_deref(), self.protocol);
        self.list(
            MessageType::DBD_GET_ASSOCS,
            &request,
            MessageType::DBD_GOT_ASSOCS,
            rpc::accounting::associations,
        )
        .await
    }

    /// Sends one request whose reply is a list of records and a return code.
    async fn list<T>(
        &mut self,
        message: MessageType,
        request: &[u8],
        expected: MessageType,
        decode: fn(&[u8], Protocol) -> rpc::accounting::Listed<T>,
    ) -> Result<Vec<T>, Error> {
        let body = self.call(message, request, expected).await?;
        let (records, code) = decode(&body, self.protocol).map_err(|source| Error::Decode {
            message: expected,
            source,
        })?;
        if code != ReturnCode(0) {
            return Err(Error::Slurm(code));
        }
        Ok(records)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reply(message: MessageType, body: &[u8]) -> Vec<u8> {
        let mut reply = Pack::default();
        reply.u16(message.0).raw(body);
        reply.into_bytes()
    }

    fn verdict(code: u32) -> Vec<u8> {
        let mut body = Pack::default();
        body.str(Some("who are you")).u16(0).u32(code).u16(0);
        reply(MessageType::PERSIST_RC, &body.into_bytes())
    }

    #[test]
    fn a_reply_of_the_expected_type_gives_its_body() {
        let got = reply(MessageType::DBD_GOT_TRES, b"body");
        assert_eq!(accepted(&got, MessageType::DBD_GOT_TRES).unwrap(), b"body");
        assert!(accepted(&verdict(0), MessageType::PERSIST_RC).is_ok());
    }

    #[test]
    fn refusals_and_wrong_replies_are_typed_errors() {
        let refused = accepted(&verdict(2), MessageType::DBD_GOT_TRES).unwrap_err();
        assert_eq!(
            refused.to_string(),
            format!("slurmdbd: {}: who are you", ReturnCode(2))
        );
        let bare = accepted(&verdict(0), MessageType::DBD_GOT_TRES).unwrap_err();
        assert!(matches!(bare, Error::Unexpected { .. }));
        let cut = accepted(&[5], MessageType::DBD_GOT_TRES).unwrap_err();
        assert!(matches!(cut, Error::Decode { .. }));
    }

    /// A connection to a slurmdbd that answers each request after `delay`, with a count of the
    /// requests it has read so far.
    async fn slow_slurmdbd(delay: Duration, timeout: Duration) -> Accounting {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            for served in 1_u8.. {
                if read(&mut stream).await.is_err() {
                    return;
                }
                tokio::time::sleep(delay).await;
                let answer = reply(MessageType::DBD_GOT_TRES, &[served]);
                let len = u32::try_from(answer.len()).unwrap();
                let _ = stream.write_all(&len.to_be_bytes()).await;
                let _ = stream.write_all(&answer).await;
            }
        });
        Accounting {
            stream: Some(TcpStream::connect(&address).await.unwrap()),
            address,
            cluster: None,
            protocol: Protocol::V23_11,
            timeout,
        }
    }

    async fn ask(accounting: &mut Accounting) -> Result<Vec<u8>, Error> {
        let (asked, got) = (MessageType::DBD_GET_TRES, MessageType::DBD_GOT_TRES);
        accounting.call(asked, b"", got).await
    }

    #[tokio::test]
    async fn a_reply_that_comes_after_its_call_gave_up_answers_no_later_call() {
        let delay = Duration::from_millis(100);
        let mut accounting = slow_slurmdbd(delay, Duration::from_millis(20)).await;
        assert!(matches!(
            ask(&mut accounting).await,
            Err(Error::Unreachable(_))
        ));
        tokio::time::sleep(delay * 2).await;
        accounting.timeout = Duration::from_secs(5);
        let later = ask(&mut accounting).await;
        assert!(matches!(later, Err(Error::Unreachable(_))), "{later:?}");
    }

    #[tokio::test]
    async fn a_reply_to_a_dropped_call_answers_no_later_call() {
        let delay = Duration::from_millis(100);
        let mut accounting = slow_slurmdbd(delay, Duration::from_secs(5)).await;
        let dropped = tokio::time::timeout(Duration::from_millis(20), ask(&mut accounting));
        assert!(dropped.await.is_err());
        tokio::time::sleep(delay * 2).await;
        let later = ask(&mut accounting).await;
        assert!(matches!(later, Err(Error::Unreachable(_))), "{later:?}");
    }

    #[tokio::test]
    async fn calls_that_finish_share_the_connection() {
        let mut accounting = slow_slurmdbd(Duration::ZERO, Duration::from_secs(5)).await;
        assert_eq!(ask(&mut accounting).await.unwrap(), [1]);
        assert_eq!(ask(&mut accounting).await.unwrap(), [2]);
    }
}
