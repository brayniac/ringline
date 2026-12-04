//! cachebench on tokio's default multi-thread runtime (see
//! `cachebench::tokio_arm`).

use clap::Parser;

fn main() -> std::io::Result<()> {
    cachebench::tokio_arm::run_multi_thread(cachebench_core::args::Args::parse())
}
