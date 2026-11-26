//! Finds slurm.conf and reads the few keys a client needs from it.

use std::path::PathBuf;

use crate::auth::{Auth, munge, sack};

/// The paths libslurm tries for slurm.conf, after `$SLURM_CONF`. The last is slurmd's cache on a
/// configless cluster.
const PATHS: [&str; 2] = ["/etc/slurm/slurm.conf", "/run/slurm/conf/slurm.conf"];

const DEFAULT_PORT: u16 = 6817;

/// The first slurm.conf that exists.
pub(crate) fn path() -> Option<PathBuf> {
    std::env::var_os("SLURM_CONF")
        .map(PathBuf::from)
        .into_iter()
        .chain(PATHS.iter().map(PathBuf::from))
        .find(|path| path.is_file())
}

/// slurmctld's `host:port` addresses, primary first, and the credential daemon the site uses.
///
/// Keys are case-insensitive and `#` starts a comment. `SlurmctldHost=name(address)` gives the
/// address. A port range gives its first port.
pub(crate) fn parse(conf: &str) -> (Vec<String>, Auth) {
    let mut hosts = Vec::new();
    let mut port = DEFAULT_PORT;
    let mut auth_slurm = false;
    let mut munge_socket = PathBuf::from(munge::SOCKET);
    for line in conf.lines() {
        let line = line.split('#').next().unwrap_or_default().trim();
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        let value = value.trim();
        match key.trim().to_ascii_lowercase().as_str() {
            "slurmctldhost" | "controlmachine" | "backupcontroller" => {
                let host = value
                    .split_once('(')
                    .map_or(value, |(_, address)| address.trim_end_matches(')'));
                hosts.push(host.to_owned());
            }
            "slurmctldport" => {
                port = value
                    .split('-')
                    .next()
                    .and_then(|first| first.parse().ok())
                    .unwrap_or(DEFAULT_PORT);
            }
            "authtype" => auth_slurm = value.eq_ignore_ascii_case("auth/slurm"),
            "authinfo" => {
                if let Some(socket) = value
                    .split(',')
                    .find_map(|option| option.trim().strip_prefix("socket="))
                {
                    munge_socket = PathBuf::from(socket);
                }
            }
            _ => {}
        }
    }
    let controllers = hosts
        .into_iter()
        .map(|host| format!("{host}:{port}"))
        .collect();
    let auth = if auth_slurm {
        Auth::Slurm {
            socket: sack::socket(),
        }
    } else {
        Auth::Munge {
            socket: munge_socket,
        }
    };
    (controllers, auth)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn controllers_come_from_slurmctld_host_lines() {
        let conf = "# comment\nSlurmctldHost=ctl-1(192.0.2.11)\nslurmctldhost=backup\nSlurmctldPort=6820-6821\n";
        assert_eq!(parse(conf).0, ["192.0.2.11:6820", "backup:6820"]);
        assert_eq!(parse("ControlMachine=ctl\n").0, ["ctl:6817"]);
        assert_eq!(parse("ClusterName=x\n").0, Vec::<String>::new());
    }

    #[test]
    fn auth_follows_auth_type_and_auth_info() {
        let (_, auth) = parse("AuthType=auth/munge\nAuthInfo=cred_expire=60,socket=/tmp/m.sock\n");
        assert_eq!(
            auth,
            Auth::Munge {
                socket: "/tmp/m.sock".into()
            }
        );
        let (_, auth) = parse("");
        assert_eq!(
            auth,
            Auth::Munge {
                socket: munge::SOCKET.into()
            }
        );
        let (_, auth) = parse("AuthType=auth/slurm # shared key\n");
        assert!(matches!(auth, Auth::Slurm { .. }));
    }
}
