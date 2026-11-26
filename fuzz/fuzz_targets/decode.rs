//! Feeds bytes to every decoder of the crate. A decoder may refuse them. It must not panic or hang.
#![no_main]

libfuzzer_sys::fuzz_target!(|bytes: &[u8]| slurm_client::decode_every(bytes));
