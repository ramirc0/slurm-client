//! How a client proves who it is.

pub(crate) mod munge;
pub(crate) mod sack;

use std::path::PathBuf;

/// The local daemon that issues the credential for each request.
///
/// # Examples
///
/// ```
/// use slurm_client::Auth;
///
/// let auth = Auth::Munge { socket: "/run/munge/munge.socket.2".into() };
/// assert_eq!(auth.socket().to_str(), Some("/run/munge/munge.socket.2"));
/// ```
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Auth {
    /// munged, for `AuthType=auth/munge`.
    Munge {
        /// munged's socket.
        socket: PathBuf,
    },
    /// slurmd's or sackd's SACK socket, for `AuthType=auth/slurm`.
    Slurm {
        /// The SACK socket.
        socket: PathBuf,
    },
}

impl Auth {
    /// The daemon that runs on this host, for a client that reads no slurm.conf: munged when its
    /// socket exists, else slurmd's or sackd's SACK socket. `None` when neither exists.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::Auth;
    ///
    /// match Auth::discover() {
    ///     Some(auth) => assert!(auth.socket().exists()),
    ///     None => println!("this host runs neither munged nor a SACK socket"),
    /// }
    /// ```
    pub fn discover() -> Option<Self> {
        let munge = PathBuf::from(munge::SOCKET);
        if munge.exists() {
            return Some(Self::Munge { socket: munge });
        }
        Some(sack::socket())
            .filter(|socket| socket.exists())
            .map(|socket| Self::Slurm { socket })
    }

    /// The socket the daemon listens on.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::Auth;
    ///
    /// let auth = Auth::Slurm { socket: "/run/slurm/sack.socket".into() };
    /// assert!(auth.socket().ends_with("sack.socket"));
    /// ```
    pub fn socket(&self) -> &std::path::Path {
        match self {
            Self::Munge { socket } | Self::Slurm { socket } => socket,
        }
    }
}
