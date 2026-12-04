//! Thread placement for the arms that pin their own threads (tokio
//! per-core and tokio-uring). ringline and tokio-multiring pin through their
//! own configuration; all of them place worker `i` on the `i`-th CPU of the
//! process's affinity mask, so a `taskset` mask of one hardware thread per
//! core gives every arm the same CPUs.

use std::io;
use std::net::SocketAddr;

/// The CPUs this process may run on, in ascending order. Empty where the
/// mask cannot be read (outside Linux).
pub fn allowed_cpus() -> Vec<usize> {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: a zeroed cpu_set_t is valid, and the call fills it.
        let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
        // SAFETY: the size passed is the size of `set`.
        if unsafe { libc::sched_getaffinity(0, std::mem::size_of_val(&set), &mut set) } != 0 {
            return Vec::new();
        }
        (0..libc::CPU_SETSIZE as usize)
            // SAFETY: in range for the set.
            .filter(|&cpu| unsafe { libc::CPU_ISSET(cpu, &set) })
            .collect()
    }
    #[cfg(not(target_os = "linux"))]
    {
        Vec::new()
    }
}

/// Pins the calling thread to `cpu`. A no-op outside Linux.
pub fn pin_current_thread(cpu: usize) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: a zeroed cpu_set_t is valid; CPU_SET stays in range for
        // any cpu below CPU_SETSIZE, which allowed_cpus guarantees.
        unsafe {
            let mut set: libc::cpu_set_t = std::mem::zeroed();
            libc::CPU_SET(cpu, &mut set);
            if libc::sched_setaffinity(0, std::mem::size_of_val(&set), &set) != 0 {
                return Err(io::Error::last_os_error());
            }
        }
        Ok(())
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = cpu;
        Ok(())
    }
}

/// The CPU worker `worker` runs on when pinning: the `worker`-th CPU of the
/// affinity mask. `None` when the mask is unreadable or too small, and the
/// worker then runs unpinned.
pub fn worker_cpu(cpus: &[usize], worker: usize) -> Option<usize> {
    cpus.get(worker).copied()
}

/// A blocking `std` listener on `addr` with `SO_REUSEPORT` and
/// `SO_REUSEADDR`, one per worker of a per-core arm, so the kernel spreads
/// connections over the workers' accept queues.
pub fn reuseport_listener(addr: SocketAddr) -> io::Result<std::net::TcpListener> {
    use socket2::{Domain, Socket, Type};
    let socket = Socket::new(Domain::for_address(addr), Type::STREAM, None)?;
    socket.set_reuse_address(true)?;
    #[cfg(unix)]
    socket.set_reuse_port(true)?;
    socket.bind(&addr.into())?;
    socket.listen(4096)?;
    Ok(socket.into())
}
