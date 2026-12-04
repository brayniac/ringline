//! cachebench on one tokio `current_thread` runtime per core, each pinned
//! with its own `SO_REUSEPORT` listener (see `cachebench::tokio_arm`).

use clap::Parser;

fn main() -> std::io::Result<()> {
    cachebench::tokio_arm::run_per_core(cachebench_core::args::Args::parse())
}
