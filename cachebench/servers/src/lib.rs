//! What the cachebench servers in this crate share beyond `cachebench-core`:
//! the tokio connection loop (used by the multi-thread and per-core arms),
//! thread pinning and the `SO_REUSEPORT` listener of the per-core arms.
//!
//! Each arm is a binary under `src/bin`; see `cachebench/README.md` for the
//! lineup and what differs between the arms.

pub mod cpu;
pub mod tokio_arm;
