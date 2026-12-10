//! Cross-platform process-tree containment (`ProcessJob`) supporting multi-process assignment.
//!
//! - **Windows:** wraps a safe `win32job::Job` configured with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`
//!   (zero `unsafe` code). Assigning multiple child process handles to one shared `Arc<ProcessJob>`
//!   guarantees every assigned process and all of its descendants terminate together when the job
//!   is terminated, dropped, or when the host process exits/crashes.
//! - **Unix:** tracks assigned process-group/process IDs and terminates them on [`ProcessJob::terminate`]
//!   or drop.

use std::io;
use std::sync::Mutex;

#[cfg(not(windows))]
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(windows)]
use win32job::{ExtendedLimitInfo, Job};

/// Windows `CREATE_NO_WINDOW` flag for silent fallback teardown commands.
#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

/// Kill-on-close process container supporting assignment of one or more processes.
#[derive(Debug)]
pub struct ProcessJob {
    #[cfg(windows)]
    job: Mutex<Option<Job>>,
    #[cfg(windows)]
    fallback_pids: Mutex<Vec<u32>>,
    #[cfg(not(windows))]
    pids: Mutex<Vec<u32>>,
    #[cfg(not(windows))]
    terminated: AtomicBool,
}

impl ProcessJob {
    /// Create a new kill-on-close process job.
    pub fn new() -> io::Result<Self> {
        #[cfg(windows)]
        {
            Self::create_windows(false)
        }
        #[cfg(not(windows))]
        {
            Ok(Self {
                pids: Mutex::new(Vec::new()),
                terminated: AtomicBool::new(false),
            })
        }
    }

    /// Create a new Windows kill-on-close job that allows opted-in spawns to break away via
    /// [`crate::CREATE_BREAKAWAY_FROM_JOB`].
    #[cfg(windows)]
    pub fn new_with_breakaway() -> io::Result<Self> {
        Self::create_windows(true)
    }

    #[cfg(windows)]
    fn create_windows(breakaway_ok: bool) -> io::Result<Self> {
        let mut limits = ExtendedLimitInfo::new();
        limits.limit_kill_on_job_close();
        if breakaway_ok {
            limits.limit_breakaway_ok();
        }
        let job = Job::create_with_limit_info(&limits).map_err(io::Error::other)?;
        Ok(Self {
            job: Mutex::new(Some(job)),
            fallback_pids: Mutex::new(Vec::new()),
        })
    }

    /// Assign a Windows child process to this job using its raw process handle.
    ///
    /// Multiple processes may be assigned to the same [`ProcessJob`] (for example via
    /// `Arc<ProcessJob>` shared across panes).
    #[cfg(windows)]
    pub fn assign_raw_handle(&self, raw_handle: std::os::windows::io::RawHandle) -> io::Result<()> {
        let guard = self
            .job
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(job) = guard.as_ref() else {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "process job has already been terminated",
            ));
        };
        job.assign_process(raw_handle as isize)
            .map_err(io::Error::other)
    }

    /// Assign the current process to this Windows job object.
    #[cfg(windows)]
    pub fn assign_current_process(&self) -> io::Result<()> {
        let guard = self
            .job
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(job) = guard.as_ref() else {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "process job has already been terminated",
            ));
        };
        job.assign_current_process().map_err(io::Error::other)
    }

    /// Register a process (or Unix process-group leader) by PID for teardown when this job is
    /// terminated or dropped.
    ///
    /// On Windows, prefer `ProcessJob::assign_raw_handle` when a process handle is available so the
    /// kernel enforces `KILL_ON_JOB_CLOSE` even across host crashes; `assign_pid` tracks the PID
    /// for best-effort tree teardown via `taskkill /F /T` on [`Self::terminate`] / drop.
    pub fn assign_pid(&self, pid: u32) -> io::Result<()> {
        if pid == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "process id must be non-zero",
            ));
        }
        #[cfg(windows)]
        {
            let job_guard = self
                .job
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if job_guard.is_none() {
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "process job has already been terminated",
                ));
            }
            drop(job_guard);
            let mut pids = self
                .fallback_pids
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !pids.contains(&pid) {
                pids.push(pid);
            }
            Ok(())
        }
        #[cfg(not(windows))]
        {
            if self.terminated.load(Ordering::Acquire) {
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "process job has already been terminated",
                ));
            }
            let mut pids = self
                .pids
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !pids.contains(&pid) {
                pids.push(pid);
            }
            Ok(())
        }
    }

    /// Whether this job is still open and accepting process assignments.
    pub fn is_active(&self) -> bool {
        #[cfg(windows)]
        {
            self.job
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .is_some()
        }
        #[cfg(not(windows))]
        {
            !self.terminated.load(Ordering::Acquire)
        }
    }

    /// Number of currently active processes inside this job object, when available from the OS.
    pub fn active_process_count(&self) -> Option<u32> {
        #[cfg(windows)]
        {
            let guard = self
                .job
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard
                .as_ref()?
                .query_basic_and_io_accounting_info()
                .ok()
                .map(|info| info.active_processes)
        }
        #[cfg(not(windows))]
        {
            None
        }
    }

    /// Terminate every process tree contained in this job. Calling this more than once is a no-op.
    ///
    /// # Errors
    /// Returns an I/O error if process termination fails on the active platform.
    pub fn terminate(&self) -> io::Result<()> {
        #[cfg(windows)]
        {
            let job = self
                .job
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            drop(job);
            let pids = std::mem::take(
                &mut *self
                    .fallback_pids
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
            );
            for pid in pids {
                terminate_windows_pid_tree(pid);
            }
            Ok(())
        }
        #[cfg(not(windows))]
        {
            self.terminated.store(true, Ordering::Release);
            let pids = std::mem::take(
                &mut *self
                    .pids
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
            );
            for pid in pids {
                terminate_unix_process_group(pid);
            }
            Ok(())
        }
    }

    /// Leak the underlying Windows job handle without closing it so assigned processes keep
    /// running until the OS closes the handle at process exit.
    #[cfg(windows)]
    pub(crate) fn leak(self) {
        if let Some(job) = self
            .job
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            let _ = job.into_handle();
        }
        self.fallback_pids
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
    }
}

impl Drop for ProcessJob {
    fn drop(&mut self) {
        let _ = self.terminate();
    }
}

/// Query the current working-set / private RSS bytes of a running `tokio::process::Child`,
/// without spawning external tools or enumerating the OS process list.
pub fn query_child_rss_bytes(child: &tokio::process::Child) -> Option<u64> {
    #[cfg(windows)]
    {
        let raw = child.raw_handle()?;
        let counters = win32job::utils::get_process_memory_info(raw as isize).ok()?;
        let bytes = counters.working_set_size.max(counters.private_usage);
        u64::try_from(bytes).ok()
    }
    #[cfg(target_os = "linux")]
    {
        let pid = child.id()?;
        let statm = std::fs::read_to_string(format!("/proc/{pid}/statm")).ok()?;
        let resident_pages: u64 = statm.split_whitespace().nth(1)?.parse().ok()?;
        Some(resident_pages.saturating_mul(4096))
    }
    #[cfg(all(not(windows), not(target_os = "linux")))]
    {
        let _ = child;
        None
    }
}

#[cfg(windows)]
pub(crate) fn terminate_windows_pid_tree(pid: u32) {
    use std::os::windows::process::CommandExt as _;
    use std::process::{Command, Stdio};

    let _ = Command::new("taskkill")
        .args(["/F", "/T", "/PID", &pid.to_string()])
        .creation_flags(CREATE_NO_WINDOW)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
}

#[cfg(not(windows))]
fn terminate_unix_process_group(pid: u32) {
    use std::process::{Command, Stdio};

    // Signal the process group (`-<pid>`) first, then the leader PID itself if not a group leader.
    for target in [format!("-{pid}"), pid.to_string()] {
        let _ = Command::new("kill")
            .args(["-KILL", "--", &target])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::{Command, Stdio};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    #[test]
    fn reject_zero_pid_and_track_termination_state() {
        let job = ProcessJob::new().expect("create process job");
        assert!(job.is_active());
        assert!(job.assign_pid(0).is_err());
        job.terminate().expect("terminate");
        assert!(!job.is_active());
        assert!(job.assign_pid(1234).is_err());
    }

    #[test]
    fn shared_job_terminates_multiple_assigned_children() {
        let job = Arc::new(ProcessJob::new().expect("create process job"));
        let spawn_sleeper = || {
            #[cfg(windows)]
            let mut cmd = {
                use std::os::windows::process::CommandExt as _;
                let mut c = Command::new("cmd");
                c.args(["/C", "ping -n 30 127.0.0.1 >NUL"])
                    .creation_flags(CREATE_NO_WINDOW);
                c
            };
            #[cfg(not(windows))]
            let mut cmd = {
                let mut c = Command::new("sh");
                c.args(["-c", "sleep 30"]);
                c
            };
            cmd.stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn sleeper")
        };

        let mut c1 = spawn_sleeper();
        let mut c2 = spawn_sleeper();
        #[cfg(windows)]
        {
            use std::os::windows::io::AsRawHandle as _;
            job.assign_raw_handle(c1.as_raw_handle())
                .expect("assign c1");
            job.assign_raw_handle(c2.as_raw_handle())
                .expect("assign c2");
        }
        #[cfg(not(windows))]
        {
            job.assign_pid(c1.id()).expect("assign c1");
            job.assign_pid(c2.id()).expect("assign c2");
        }

        let started = Instant::now();
        job.terminate().expect("terminate shared job");
        let _ = c1.wait();
        let _ = c2.wait();
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "shared job must terminate all children promptly"
        );
    }
}
