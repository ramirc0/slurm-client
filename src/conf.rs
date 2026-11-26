//! Finds slurm.conf and reads the few keys a client needs from it.

use std::path::PathBuf;

use crate::auth::{Auth, munge, sack};

/// The paths libslurm tries for slurm.conf, after `$SLURM_CONF`. The last is slurmd's cache on a
/// configless cluster.
const PATHS: [&str; 2] = ["/etc/slurm/slurm.conf", "/run/slurm/conf/slurm.conf"];

const DEFAULT_PORT: u16 = 6817;
const DEFAULT_ACCOUNTING_PORT: u16 = 6819;

/// What a client needs from slurm.conf.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SlurmConf {
    /// slurmctld's `host:port` addresses, primary first.
    pub(crate) controllers: Vec<String>,
    /// The credential daemon the site uses.
    pub(crate) auth: Auth,
    /// slurmdbd's `host:port` addresses, primary first. Empty when accounting is not in slurmdbd.
    pub(crate) accounting: Vec<String>,
    /// `ClusterName`.
    pub(crate) cluster: Option<String>,
}

/// The first slurm.conf that exists.
pub(crate) fn path() -> Option<PathBuf> {
    std::env::var_os("SLURM_CONF")
        .map(PathBuf::from)
        .into_iter()
        .chain(PATHS.iter().map(PathBuf::from))
        .find(|path| path.is_file())
}

/// Reads slurm.conf. Keys are case-insensitive and `#` starts a comment.
/// `SlurmctldHost=name(address)` gives the address. A port range gives its first port.
pub(crate) fn parse(conf: &str) -> SlurmConf {
    let mut hosts = Vec::new();
    let mut port = DEFAULT_PORT;
    let mut accounting_hosts = [None, None];
    let mut accounting_port = DEFAULT_ACCOUNTING_PORT;
    let mut accounting_in_slurmdbd = false;
    let mut cluster = None;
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
            "accountingstoragehost" => accounting_hosts[0] = Some(value.to_owned()),
            "accountingstoragebackuphost" => accounting_hosts[1] = Some(value.to_owned()),
            "accountingstorageport" => {
                accounting_port = value.parse().unwrap_or(DEFAULT_ACCOUNTING_PORT);
            }
            "accountingstoragetype" => {
                accounting_in_slurmdbd = value.eq_ignore_ascii_case("accounting_storage/slurmdbd");
            }
            "clustername" => cluster = Some(value.to_owned()),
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
    let accounting = accounting_hosts
        .into_iter()
        .flatten()
        .filter(|_| accounting_in_slurmdbd)
        .map(|host| format!("{host}:{accounting_port}"))
        .collect();
    SlurmConf {
        controllers,
        auth,
        accounting,
        cluster,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn controllers_come_from_slurmctld_host_lines() {
        let conf = "# comment\nSlurmctldHost=ctl-1(192.0.2.11)\nslurmctldhost=backup\nSlurmctldPort=6820-6821\n";
        assert_eq!(parse(conf).controllers, ["192.0.2.11:6820", "backup:6820"]);
        assert_eq!(parse("ControlMachine=ctl\n").controllers, ["ctl:6817"]);
        assert_eq!(parse("ClusterName=x\n").controllers, Vec::<String>::new());
    }

    #[test]
    fn auth_follows_auth_type_and_auth_info() {
        let auth = parse("AuthType=auth/munge\nAuthInfo=cred_expire=60,socket=/tmp/m.sock\n").auth;
        assert_eq!(
            auth,
            Auth::Munge {
                socket: "/tmp/m.sock".into()
            }
        );
        let auth = parse("").auth;
        assert_eq!(
            auth,
            Auth::Munge {
                socket: munge::SOCKET.into()
            }
        );
        let auth = parse("AuthType=auth/slurm # shared key\n").auth;
        assert!(matches!(auth, Auth::Slurm { .. }));
    }

    #[test]
    fn accounting_addresses_need_slurmdbd_as_the_storage_type() {
        let conf =
            "ClusterName=zoo\nAccountingStorageHost=dbd\nAccountingStorageBackupHost=dbd-2\n";
        assert_eq!(parse(conf).accounting, Vec::<String>::new());
        assert_eq!(parse(conf).cluster.as_deref(), Some("zoo"));
        let conf = format!("{conf}AccountingStorageType=accounting_storage/slurmdbd\n");
        assert_eq!(parse(&conf).accounting, ["dbd:6819", "dbd-2:6819"]);
        let conf = format!("{conf}AccountingStoragePort=7031\n");
        assert_eq!(parse(&conf).accounting, ["dbd:7031", "dbd-2:7031"]);
    }
}
