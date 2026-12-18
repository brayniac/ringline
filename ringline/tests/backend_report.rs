//! `ringline::backend()` reports the backend the build chose, checked against
//! what the test can see without ringline's cfgs: the target, the `force-mio`
//! feature and the build host's kernel.

use ringline::Backend;

/// The kernel release of this host is at least 6.8, the floor `build.rs`
/// applies. The test runs on the host it was built on, so this is the
/// kernel `build.rs` read.
#[cfg(target_os = "linux")]
fn kernel_at_least_6_8() -> bool {
    let release = std::fs::read_to_string("/proc/sys/kernel/osrelease").unwrap();
    let mut parts = release.trim().split('.');
    let major: u32 = parts.next().unwrap().parse().unwrap();
    let minor: u32 = parts
        .next()
        .unwrap()
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect::<String>()
        .parse()
        .unwrap();
    (major, minor) >= (6, 8)
}

/// On Linux 6.8+ without `force-mio` both io_uring builds, the default
/// portable driver on `UringBackend` and the io_uring driver
/// (`--cfg ringline_uring_driver`), report `Backend::IoUring`.
#[cfg(target_os = "linux")]
#[test]
fn linux_reports_io_uring_unless_forced_to_mio() {
    let want = if cfg!(feature = "force-mio") || !kernel_at_least_6_8() {
        Backend::Mio
    } else {
        Backend::IoUring
    };
    assert_eq!(ringline::backend(), want);
    let name = if want == Backend::IoUring {
        "io_uring"
    } else {
        "mio"
    };
    assert_eq!(ringline::backend().to_string(), name);
}

#[cfg(target_os = "macos")]
#[test]
fn macos_reports_mio() {
    assert_eq!(ringline::backend(), Backend::Mio);
    assert_eq!(ringline::backend().to_string(), "mio");
}
