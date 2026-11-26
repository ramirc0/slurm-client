//! The numbers that name Slurm's messages.

use std::fmt;

/// The type of a message, as the number Slurm puts in its header.
///
/// # Examples
///
/// ```
/// use slurm_client::MessageType;
///
/// assert_eq!(MessageType::REQUEST_PING.to_string(), "REQUEST_PING (1008)");
/// assert_eq!(MessageType(9).to_string(), "message 9");
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct MessageType(pub u16);

/// Declares the named message types and the table that prints them.
macro_rules! message_types {
    ($($name:ident = $number:literal,)*) => {
        impl MessageType {
            $(
                #[doc = concat!("Slurm's `", stringify!($name), "`.")]
                pub const $name: Self = Self($number);
            )*

            /// Slurm's name for the type, when this crate knows it.
            ///
            /// # Examples
            ///
            /// ```
            /// use slurm_client::MessageType;
            ///
            /// assert_eq!(MessageType(8001).name(), Some("RESPONSE_SLURM_RC"));
            /// assert_eq!(MessageType(9).name(), None);
            /// ```
            pub fn name(self) -> Option<&'static str> {
                match self.0 {
                    $($number => Some(stringify!($name)),)*
                    _ => None,
                }
            }
        }
    };
}

message_types! {
    REQUEST_PING = 1008,
    REQUEST_LICENSE_INFO = 1021,
    RESPONSE_LICENSE_INFO = 1022,
    DBD_GET_ASSOCS = 1410,
    DBD_GOT_ASSOCS = 1417,
    DBD_GOT_JOBS = 1421,
    PERSIST_RC = 1433,
    DBD_GET_JOBS_COND = 1444,
    DBD_GET_TRES = 1486,
    DBD_GOT_TRES = 1487,
    REQUEST_BUILD_INFO = 2001,
    RESPONSE_BUILD_INFO = 2002,
    REQUEST_JOB_INFO = 2003,
    RESPONSE_JOB_INFO = 2004,
    REQUEST_JOB_STEP_INFO = 2005,
    RESPONSE_JOB_STEP_INFO = 2006,
    REQUEST_NODE_INFO = 2007,
    RESPONSE_NODE_INFO = 2008,
    REQUEST_PARTITION_INFO = 2009,
    RESPONSE_PARTITION_INFO = 2010,
    REQUEST_JOB_INFO_SINGLE = 2021,
    REQUEST_SHARE_INFO = 2022,
    RESPONSE_SHARE_INFO = 2023,
    REQUEST_RESERVATION_INFO = 2024,
    RESPONSE_RESERVATION_INFO = 2025,
    REQUEST_PRIORITY_FACTORS = 2026,
    RESPONSE_PRIORITY_FACTORS = 2027,
    REQUEST_STATS_INFO = 2035,
    RESPONSE_STATS_INFO = 2036,
    REQUEST_JOB_USER_INFO = 2039,
    REQUEST_UPDATE_JOB = 3001,
    REQUEST_SUBMIT_BATCH_JOB = 4003,
    RESPONSE_SUBMIT_BATCH_JOB = 4004,
    REQUEST_SUSPEND = 5014,
    REQUEST_JOB_REQUEUE = 5023,
    REQUEST_KILL_JOB = 5032,
    RESPONSE_JOB_ARRAY_ERRORS = 5034,
    PERSIST_INIT = 6500,
    RESPONSE_SLURM_RC = 8001,
    RESPONSE_SLURM_RC_MSG = 8002,
}

impl fmt::Display for MessageType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self.name() {
            Some(name) => write!(f, "{name} ({})", self.0),
            None => write!(f, "message {}", self.0),
        }
    }
}
