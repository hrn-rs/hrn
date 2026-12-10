//! The async runtime as modules see it. Module crates may not depend on external crates, and
//! the runtime (tasks, timers, sockets, process and file I/O) is infrastructure every I/O-doing
//! module needs, so it enters the workspace here, at the edge, once.

pub use tokio;

use hrn_kernel::{HrnError, Result};
use std::future::Future;
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;
use tokio::runtime::{Handle, RuntimeFlavor};

/// Acquire a [`Mutex`] guard, recovering transparently from lock poisoning.
pub fn lock_unpoisoned<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Execute an async future synchronously from either a plain OS thread or inside a Tokio worker
/// without panicking ("Cannot start a runtime from within a runtime") or deadlocking a
/// `CurrentThread` runtime (such as `#[tokio::test]`).
///
/// - When `handle` is supplied and the caller is outside any Tokio runtime, runs directly on
///   `handle.block_on(fut)`.
/// - When called inside a Tokio runtime and an active `MultiThread` handle is available
///   (`handle` or [`Handle::try_current`]), drives `fut` on a scoped OS thread via `h.block_on`.
/// - When called inside a `CurrentThread` runtime (where driving the same runtime from another
///   thread would deadlock), drives `fut` on an ephemeral helper runtime in a scoped OS thread.
/// - When called outside any Tokio runtime with `handle == None`, drives `fut` on an ephemeral
///   current-thread runtime directly on the calling thread.
pub fn block_on_safe<F, T>(handle: Option<&Handle>, fut: F) -> Result<T>
where
    F: Future<Output = Result<T>> + Send,
    T: Send,
{
    let current = Handle::try_current().ok();
    match (handle, current) {
        (Some(h), None) => h.block_on(fut),
        (Some(h), Some(_)) if h.runtime_flavor() == RuntimeFlavor::MultiThread => {
            std::thread::scope(|scope| {
                scope
                    .spawn(|| h.block_on(fut))
                    .join()
                    .map_err(|_| HrnError::Internal("async bridge worker thread panicked".into()))?
            })
        }
        (None, Some(cur)) if cur.runtime_flavor() == RuntimeFlavor::MultiThread => {
            std::thread::scope(|scope| {
                scope
                    .spawn(|| cur.block_on(fut))
                    .join()
                    .map_err(|_| HrnError::Internal("async bridge worker thread panicked".into()))?
            })
        }
        (_, Some(_)) => std::thread::scope(|scope| {
            scope
                .spawn(move || run_ephemeral_current_thread(fut))
                .join()
                .map_err(|_| HrnError::Internal("async bridge worker thread panicked".into()))?
        }),
        (None, None) => run_ephemeral_current_thread(fut),
    }
}

/// Like [`block_on_safe`], enforcing a wall-clock `timeout` that maps expiration to
/// [`HrnError::Tool`].
pub fn block_on_safe_timeout<F, T>(handle: Option<&Handle>, timeout: Duration, fut: F) -> Result<T>
where
    F: Future<Output = Result<T>> + Send,
    T: Send,
{
    block_on_safe(handle, async move {
        tokio::time::timeout(timeout, fut).await.map_err(|_| {
            HrnError::Tool(format!("request timed out after {}s", timeout.as_secs()))
        })?
    })
}

fn run_ephemeral_current_thread<F, T>(fut: F) -> Result<T>
where
    F: Future<Output = Result<T>>,
{
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| HrnError::Internal(format!("cannot create helper runtime: {e}")))?;
    rt.block_on(fut)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_on_safe_runs_from_sync_thread_with_and_without_handle() {
        let v = block_on_safe(None, async { Ok::<_, HrnError>(42u32) }).expect("ephemeral");
        assert_eq!(v, 42);

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("mt rt");
        let v2 = block_on_safe(Some(rt.handle()), async { Ok::<_, HrnError>(7u32) })
            .expect("explicit handle");
        assert_eq!(v2, 7);
    }

    #[tokio::test]
    async fn block_on_safe_avoids_deadlock_inside_current_thread_runtime() {
        let a = block_on_safe(None, async {
            tokio::time::sleep(Duration::from_millis(5)).await;
            Ok::<_, HrnError>("ok-none")
        })
        .expect("current_thread none");
        assert_eq!(a, "ok-none");

        let handle = Handle::current();
        let b = block_on_safe(Some(&handle), async {
            tokio::time::sleep(Duration::from_millis(5)).await;
            Ok::<_, HrnError>("ok-handle")
        })
        .expect("current_thread handle");
        assert_eq!(b, "ok-handle");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn block_on_safe_and_timeout_work_inside_multi_thread_runtime() {
        let handle = Handle::current();
        let val = block_on_safe(Some(&handle), async { Ok::<_, HrnError>(99u32) }).expect("mt");
        assert_eq!(val, 99);

        let err = block_on_safe_timeout(Some(&handle), Duration::from_millis(15), async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok::<_, HrnError>(())
        })
        .expect_err("must time out");
        assert!(matches!(err, HrnError::Tool(_)), "{err:?}");
    }

    #[test]
    fn lock_unpoisoned_recovers_after_thread_panic() {
        let m = std::sync::Arc::new(Mutex::new(10u32));
        let m2 = std::sync::Arc::clone(&m);
        let _ = std::thread::spawn(move || {
            let mut guard = m2.lock().expect("lock");
            *guard = 20;
            std::panic::panic_any("intentional poison");
        })
        .join();
        assert!(m.is_poisoned());
        assert_eq!(*lock_unpoisoned(&m), 20);
    }
}
