use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use futures::FutureExt;
use futures::stream::{FuturesUnordered, StreamExt};
use thiserror::Error;
use tokio::sync::{AcquireError, Mutex as AsyncMutex, Notify, OwnedSemaphorePermit, Semaphore, mpsc};
use tokio::task::{JoinError, JoinSet};

/// Minimum number of lazy, unpolled futures staged in the bounded work channel to amortize
/// coordinator/worker handoffs when `max_concurrent` is small.
const MIN_STAGING_WINDOW: usize = 64;

/// Upper bound on the work channel's buffer capacity. Tokio's `mpsc::channel` allocates blocks
/// lazily in 32-slot chunks, so this ceiling does not pre-allocate memory for small iterators.
const MAX_CHANNEL_CAPACITY: usize = 1024;

#[derive(Debug, Error)]
pub enum ParutilsError<E: Send + Sync + 'static> {
    #[error(transparent)]
    Join(#[from] JoinError),
    #[error(transparent)]
    Acquire(#[from] AcquireError),
    #[error(transparent)]
    Task(E),
    #[error("Infallible, this should not be possible: {0}")]
    Infallible(String),
}

enum WorkerMsg<T, E: Send + Sync + 'static> {
    Batch(Vec<Result<(usize, T), ParutilsError<E>>>),
    ScaleUp(usize),
}

struct CancelSignal {
    cancelled: AtomicBool,
    notify: Notify,
}

struct CancelOnDrop(Arc<CancelSignal>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancelled.store(true, Ordering::Release);
        self.0.notify.notify_waiters();
    }
}

async fn run_one_constrained<Fut, T, E>(
    semaphore: Arc<Semaphore>,
    cancel: Arc<CancelSignal>,
    permit: Option<OwnedSemaphorePermit>,
    i: usize,
    fut: Fut,
) -> Option<Result<(usize, T), ParutilsError<E>>>
where
    Fut: Future<Output = Result<T, E>> + Send + 'static,
    T: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    if cancel.cancelled.load(Ordering::Acquire) {
        return None;
    }
    let permit = match permit {
        Some(p) => p,
        None => match semaphore.clone().try_acquire_owned() {
            Ok(p) => p,
            Err(_) => {
                let acquired = tokio::select! {
                    biased;
                    _ = cancel.notify.notified(), if cancel.cancelled.load(Ordering::Acquire) => return None,
                    res = semaphore.acquire_owned() => res,
                };
                match acquired {
                    Ok(p) => p,
                    Err(err) => return Some(Err(ParutilsError::Acquire(err))),
                }
            },
        },
    };
    if cancel.cancelled.load(Ordering::Acquire) {
        return None;
    }
    let out = fut.await.map_err(ParutilsError::Task);
    drop(permit);
    Some(out.map(|res| (i, res)))
}

async fn run_worker_pool<Fut, T, E>(
    work_rx: Arc<AsyncMutex<mpsc::Receiver<(usize, Fut)>>>,
    semaphore: Arc<Semaphore>,
    res_tx: mpsc::UnboundedSender<WorkerMsg<T, E>>,
    cores: usize,
    active_workers: Arc<AtomicUsize>,
    cancel: Arc<CancelSignal>,
) where
    Fut: Future<Output = Result<T, E>> + Send + 'static,
    T: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    let mut local = FuturesUnordered::new();
    let mut batch: Vec<Result<(usize, T), ParutilsError<E>>> = Vec::with_capacity(64);
    let mut channel_open = true;
    let mut saw_pending = false;
    let mut scaled_for_permits = 0usize;

    let compute_pull_limit =
        |channel_open: bool, saw_pending: bool, local_len: usize, free_now: usize, active: usize| -> usize {
            if !channel_open {
                0
            } else if !saw_pending {
                if local_len == 0 { 1 } else { usize::MAX }
            } else if local_len == 0 {
                let projected_workers = cores.min(free_now.max(1)).max(active);
                free_now.div_ceil(projected_workers).max(1)
            } else if free_now > 0 {
                let total_demand = free_now.saturating_add(local_len);
                let projected_workers = cores.min(total_demand).max(active);
                free_now.div_ceil(projected_workers)
            } else {
                0
            }
        };

    loop {
        if cancel.cancelled.load(Ordering::Acquire) {
            return;
        }

        // Before observing any pending future, probe one item and greedily pull ready work on a
        // single worker with zero sibling spawns. Once async/pending work is observed, derive both
        // worker scale-up and per-worker pull budgets dynamically from live semaphore permits so
        // permits added or released later on a shared semaphore scale immediately.
        let active = active_workers.load(Ordering::Relaxed).max(1);
        let free_now = semaphore.available_permits();

        if saw_pending {
            let active_demand = free_now.saturating_add(local.len());
            if active_demand > scaled_for_permits {
                scaled_for_permits = active_demand;
                let _ = res_tx.send(WorkerMsg::ScaleUp(active_demand));
            }
        }

        let pull_limit = compute_pull_limit(channel_open, saw_pending, local.len(), free_now, active);

        if pull_limit > 0
            && batch.is_empty()
            && let Ok(mut rx) = work_rx.try_lock()
        {
            for _ in 0..pull_limit {
                match rx.try_recv() {
                    Ok((i, fut)) => local.push(run_one_constrained(semaphore.clone(), cancel.clone(), None, i, fut)),
                    Err(mpsc::error::TryRecvError::Empty) => break,
                    Err(mpsc::error::TryRecvError::Disconnected) => {
                        channel_open = false;
                        break;
                    },
                }
            }
        }

        // Drain all immediately-ready futures before touching tokio::select! or flushing a batch.
        while let Some(Some(outcome_opt)) = local.next().now_or_never() {
            let Some(outcome) = outcome_opt else {
                return;
            };
            let is_err = outcome.is_err();
            batch.push(outcome);
            if is_err {
                let _ = res_tx.send(WorkerMsg::Batch(std::mem::take(&mut batch)));
                return;
            }
        }

        if !batch.is_empty() {
            if res_tx.send(WorkerMsg::Batch(std::mem::take(&mut batch))).is_err() {
                return;
            }
            batch = Vec::with_capacity(64);
        }

        if local.is_empty() {
            if !channel_open {
                break;
            }
            let mut got_any = false;
            let active = active_workers.load(Ordering::Relaxed).max(1);
            let free_now = semaphore.available_permits();
            let limit = compute_pull_limit(channel_open, saw_pending, 0, free_now, active);
            if let Ok(mut rx) = work_rx.try_lock() {
                for _ in 0..limit {
                    match rx.try_recv() {
                        Ok((i, fut)) => {
                            local.push(run_one_constrained(semaphore.clone(), cancel.clone(), None, i, fut));
                            got_any = true;
                        },
                        Err(mpsc::error::TryRecvError::Disconnected) => {
                            channel_open = false;
                            break;
                        },
                        Err(mpsc::error::TryRecvError::Empty) => break,
                    }
                }
            }
            if !got_any {
                if !channel_open {
                    break;
                }
                let next = {
                    let mut rx = work_rx.lock().await;
                    rx.recv().await
                };
                match next {
                    Some((i, fut)) => local.push(run_one_constrained(semaphore.clone(), cancel.clone(), None, i, fut)),
                    None => break,
                }
            }
            continue;
        }

        // At least one future yielded Pending: transition to async mode and scale workers based on
        // observed live permit demand.
        if !saw_pending {
            saw_pending = true;
            let active_demand = semaphore.available_permits().saturating_add(local.len());
            if active_demand > scaled_for_permits {
                scaled_for_permits = active_demand;
                let _ = res_tx.send(WorkerMsg::ScaleUp(active_demand));
            }
        }

        let active = active_workers.load(Ordering::Relaxed).max(1);
        let free_now = semaphore.available_permits();
        let active_demand = free_now.saturating_add(local.len());
        if active_demand > scaled_for_permits {
            scaled_for_permits = active_demand;
            let _ = res_tx.send(WorkerMsg::ScaleUp(active_demand));
        }

        let pull_limit = compute_pull_limit(channel_open, true, local.len(), free_now, active);
        let can_recv = pull_limit > 0 && batch.is_empty();
        let can_wait_permit = channel_open && batch.is_empty() && free_now == 0;

        tokio::select! {
            biased;
            _ = cancel.notify.notified(), if cancel.cancelled.load(Ordering::Acquire) => return,
            Some(outcome_opt) = local.next() => {
                let Some(outcome) = outcome_opt else {
                    return;
                };
                let is_err = outcome.is_err();
                batch.push(outcome);
                if is_err {
                    let _ = res_tx.send(WorkerMsg::Batch(std::mem::take(&mut batch)));
                    return;
                }
            },
            item = async {
                let mut rx = work_rx.lock().await;
                rx.recv().await
            }, if can_recv => {
                match item {
                    Some((i, fut)) => local.push(run_one_constrained(semaphore.clone(), cancel.clone(), None, i, fut)),
                    None => channel_open = false,
                }
            },
            permit = semaphore.clone().acquire_owned(), if can_wait_permit => {
                match permit {
                    Ok(permit) => {
                        if cancel.cancelled.load(Ordering::Acquire) {
                            return;
                        }
                        // A permit became available (e.g., dynamically added or released on a
                        // shared semaphore). Pair it immediately with one staged task so this
                        // worker wakes up and re-evaluates live permit capacity.
                        let next_item = match work_rx.try_lock() {
                            Ok(mut rx) => match rx.try_recv() {
                                Ok(item) => Some(item),
                                Err(mpsc::error::TryRecvError::Disconnected) => {
                                    channel_open = false;
                                    None
                                },
                                Err(mpsc::error::TryRecvError::Empty) => None,
                            },
                            Err(_) => None,
                        };
                        match next_item {
                            Some((i, fut)) => {
                                local.push(run_one_constrained(semaphore.clone(), cancel.clone(), Some(permit), i, fut))
                            },
                            None => drop(permit),
                        }
                    },
                    Err(err) => {
                        let _ = res_tx.send(WorkerMsg::Batch(vec![Err(ParutilsError::Acquire(err))]));
                        return;
                    },
                }
            },
        }
    }
}

/// Runs all the futures in the provided iterator with a maximum concurrency limit.
///
/// This function ensures that a permit is acquired from the provided semaphore before any work
/// is done for a future, thus limiting concurrency based on the number of permits in the semaphore.
///
/// Each future in the iterator must return a `Result<T, E>`. If any future returns an error,
/// or if there is a `JoinError` or failure to acquire a semaphore permit, the function will
/// return an error as soon as possible.
///
/// If all tasks complete successfully, the function returns a `Vec<T>` containing the results
/// of the successful futures, in the same order as they were produced by the iterator.
///
/// # Arguments
///
/// * `futures_it` - An iterator of futures, where each future resolves to a `Result<T, E>`.
/// * `max_concurrent` - An `Arc<Semaphore>` that limits the number of concurrent tasks.
///
/// # Type Parameters
///
/// * `Fut` - The type of the futures in the iterator. Each future must output a `Result<T, E>`.
/// * `T` - The type of the successful result produced by each future.
/// * `E` - The type of the error produced by each future.
///
/// # Returns
///
/// A `Result` containing:
/// * `Ok(Vec<T>)` - A vector of successful results if all tasks complete successfully.
/// * `Err(ParutilsError<E>)` - An error if any task fails, a semaphore permit cannot be acquired, or a `JoinError`
///   occurs.
///
/// # Errors
///
/// This function returns a `ParutilsError<E>` in the following cases:
/// * A task returns an error of type `E`.
/// * A semaphore permit cannot be acquired.
/// * A `JoinError` occurs while waiting for a task to complete.
///
/// # Example
///
/// ```rust
/// use std::sync::Arc;
///
/// use tokio::sync::Semaphore;
/// use xet_runtime::core::par_utils::run_constrained_with_semaphore;
///
/// #[tokio::main]
/// async fn main() {
///     let semaphore = Arc::new(Semaphore::new(2)); // Limit concurrency to 2 tasks.
///     let futures = (1..=3).map(|n| async move { Ok::<_, ()>(n) });
///
///     let results = run_constrained_with_semaphore(futures.into_iter(), semaphore).await;
///     assert_eq!(results.unwrap(), vec![1, 2, 3]);
/// }
/// ```
pub async fn run_constrained_with_semaphore<Fut, T, E>(
    mut futures_it: impl Iterator<Item = Fut>,
    max_concurrent: Arc<Semaphore>,
) -> Result<Vec<T>, ParutilsError<E>>
where
    Fut: Future<Output = Result<T, E>> + Send + 'static,
    T: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    let handle = tokio::runtime::Handle::current();
    let channel_cap = MAX_CHANNEL_CAPACITY;
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    let active_workers = Arc::new(AtomicUsize::new(0));
    let cancel = Arc::new(CancelSignal {
        cancelled: AtomicBool::new(false),
        notify: Notify::new(),
    });
    let mut target_workers = 1usize;

    let (work_tx, work_rx) = mpsc::channel::<(usize, Fut)>(channel_cap);
    let mut work_tx = Some(work_tx);
    let work_rx = Arc::new(AsyncMutex::new(work_rx));
    let (res_tx, mut res_rx) = mpsc::unbounded_channel::<WorkerMsg<T, E>>();
    let mut js: JoinSet<()> = JoinSet::new();
    let _cancel_guard = CancelOnDrop(cancel.clone());
    let mut results: Vec<Option<T>> = Vec::new();
    let mut next_idx = 0usize;
    let mut completed = 0usize;
    let mut workers_spawned = 0usize;
    let mut pending: Option<(usize, Fut)> = None;
    let mut channel_closed = false;

    let handle_msg = |msg: WorkerMsg<T, E>,
                      js: &mut JoinSet<()>,
                      target_workers: &mut usize,
                      workers_spawned: &mut usize,
                      results: &mut [Option<T>],
                      completed: &mut usize|
     -> Result<(), ParutilsError<E>> {
        match msg {
            WorkerMsg::Batch(chunk) => {
                for item in chunk {
                    match item {
                        Ok((idx, res)) => {
                            debug_assert!(results[idx].is_none());
                            results[idx] = Some(res);
                            *completed += 1;
                        },
                        Err(err) => return Err(err),
                    }
                }
            },
            WorkerMsg::ScaleUp(desired_permits) => {
                let new_target = cores.min(desired_permits.max(1));
                if new_target > *target_workers {
                    *target_workers = new_target;
                }
                while *workers_spawned < *target_workers {
                    js.spawn_on(
                        run_worker_pool(
                            work_rx.clone(),
                            max_concurrent.clone(),
                            res_tx.clone(),
                            cores,
                            active_workers.clone(),
                            cancel.clone(),
                        ),
                        &handle,
                    );
                    *workers_spawned += 1;
                }
                active_workers.store(*workers_spawned, Ordering::Relaxed);
            },
        }
        Ok(())
    };

    loop {
        // 1. Drain all immediately ready worker messages without suspending.
        loop {
            match res_rx.try_recv() {
                Ok(msg) => {
                    if let Err(err) = handle_msg(
                        msg,
                        &mut js,
                        &mut target_workers,
                        &mut workers_spawned,
                        &mut results,
                        &mut completed,
                    ) {
                        drop(work_tx.take());
                        js.abort_all();
                        while js.join_next().await.is_some() {}
                        return Err(err);
                    }
                },
                Err(mpsc::error::TryRecvError::Empty) => break,
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    channel_closed = true;
                    break;
                },
            }
        }

        // 2. Exit once the iterator is exhausted and all spawned futures have completed.
        if work_tx.is_none() && pending.is_none() && completed == results.len() {
            js.abort_all();
            while js.join_next().await.is_some() {}
            break;
        }
        if js.is_empty() && work_tx.is_none() && pending.is_none() && (channel_closed || res_rx.is_empty()) {
            while js.join_next().await.is_some() {}
            break;
        }

        // 3. Keep up to `staging_window` lazy futures queued in the bounded work channel, adapting dynamically if
        //    permits on a shared semaphore increase over time.
        let staging_window = max_concurrent.available_permits().max(MIN_STAGING_WINDOW);
        loop {
            if work_tx.is_none() {
                break;
            }
            let item = match pending.take() {
                Some(item) => item,
                None => {
                    if results.len() - completed >= staging_window {
                        break;
                    }
                    let Some(fut) = futures_it.next() else {
                        work_tx = None;
                        break;
                    };
                    let i = next_idx;
                    next_idx += 1;
                    results.push(None);
                    (i, fut)
                },
            };

            match work_tx.as_ref().unwrap().try_send(item) {
                Ok(()) => {
                    if workers_spawned == 0 {
                        js.spawn_on(
                            run_worker_pool(
                                work_rx.clone(),
                                max_concurrent.clone(),
                                res_tx.clone(),
                                cores,
                                active_workers.clone(),
                                cancel.clone(),
                            ),
                            &handle,
                        );
                        workers_spawned = 1;
                        active_workers.store(1, Ordering::Relaxed);
                    }
                },
                Err(mpsc::error::TrySendError::Full(returned)) => {
                    pending = Some(returned);
                    break;
                },
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    work_tx = None;
                    break;
                },
            }
        }

        if work_tx.is_none() && pending.is_none() && completed == results.len() {
            js.abort_all();
            while js.join_next().await.is_some() {}
            break;
        }

        // 4. Wait for the next completed batch, worker scale request, or worker panic/exit.
        tokio::select! {
            biased;
            msg = res_rx.recv(), if !channel_closed => {
                match msg {
                    Some(msg) => {
                        if let Err(err) = handle_msg(
                            msg,
                            &mut js,
                            &mut target_workers,
                            &mut workers_spawned,
                            &mut results,
                            &mut completed,
                        ) {
                            drop(work_tx.take());
                            js.abort_all();
                            while js.join_next().await.is_some() {}
                            return Err(err);
                        }
                    },
                    None => channel_closed = true,
                }
            },
            joined = js.join_next(), if !js.is_empty() => {
                match joined {
                    Some(Ok(())) => {},
                    Some(Err(join_err)) => {
                        drop(work_tx.take());
                        js.abort_all();
                        while js.join_next().await.is_some() {}
                        return Err(ParutilsError::Join(join_err));
                    },
                    None => {},
                }
            },
        }
    }

    debug_assert!(js.is_empty());
    debug_assert!(results.iter().all(|r| r.is_some()));

    // Convert from Vec<Option<T>> to Option<Vec<T>>
    // Should be impossible to get back a None, that would indicate the js.join_next() should have
    // more tasks
    let Some(result) = results.into_iter().collect() else {
        return Err(ParutilsError::Infallible("A task was unaccounted for when collecting result".to_string()));
    };
    Ok(result)
}

/// Like tokio_run_max_concurrency_fold_result_with_semaphore but callers can pass in the number
/// of concurrent tasks they wish to allow and the semaphore is created inside this function scope
pub async fn run_constrained<Fut, T, E>(
    futures_it: impl Iterator<Item = Fut>,
    max_concurrent: usize,
) -> Result<Vec<T>, ParutilsError<E>>
where
    Fut: Future<Output = Result<T, E>> + Send + 'static,
    T: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    let semaphore = Arc::new(Semaphore::new(max_concurrent));
    run_constrained_with_semaphore(futures_it, semaphore).await
}

#[cfg(test)]
mod parallel_tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn test_simple_parallel() {
        let data: Vec<String> = (0..400).map(|i| format!("Number = {}", &i)).collect();

        let data_ref: Vec<String> = data.iter().enumerate().map(|(i, s)| format!("{}{}{}", &s, ":", &i)).collect();

        let r = run_constrained(
            data.into_iter()
                .enumerate()
                .map(|(i, s)| async move { Result::<_, ()>::Ok(format!("{}{}{}", &s, ":", &i)) }),
            4,
        )
        .await
        .unwrap();

        assert_eq!(data_ref.len(), r.len());
        for i in 0..data_ref.len() {
            assert_eq!(data_ref[i], r[i]);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_parallel_with_sleeps() {
        let data: Vec<String> = (0..400).map(|i| format!("Number = {}", &i)).collect();

        let data_ref: Vec<String> = data.iter().enumerate().map(|(i, s)| format!("{}{}{}", &s, ":", &i)).collect();

        let r = run_constrained(
            data.into_iter().enumerate().map(|(i, s)| async move {
                tokio::time::sleep(std::time::Duration::from_millis(401 - i as u64)).await;
                Result::<_, ()>::Ok(format!("{}{}{}", &s, ":", &i))
            }),
            100,
        )
        .await
        .unwrap();

        assert_eq!(data_ref.len(), r.len());
        for i in 0..data_ref.len() {
            assert_eq!(data_ref[i], r[i]);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_max_concurrent_constraint() {
        const NUM_TASKS: u64 = 100;
        const TASK_DURATION_BASE_MS: u64 = 100;
        const MAX_CONCURRENT: usize = 5;

        // Counters to track concurrent task execution
        let current_running = Arc::new(AtomicU32::new(0));
        let max_concurrent_observed = Arc::new(AtomicU32::new(0));

        let futures = (0..NUM_TASKS).map(|i| {
            let current_running = current_running.clone();
            let max_concurrent_observed = max_concurrent_observed.clone();

            async move {
                // Increment running counter
                let running = current_running.fetch_add(1, Ordering::SeqCst) + 1;

                // Update max observed if necessary
                max_concurrent_observed.fetch_max(running, Ordering::SeqCst);

                // Simulate work
                tokio::time::sleep(std::time::Duration::from_millis(TASK_DURATION_BASE_MS - i)).await;

                // Decrement running counter
                current_running.fetch_sub(1, Ordering::SeqCst);

                Result::<_, ()>::Ok(i)
            }
        });

        let results = run_constrained(futures, MAX_CONCURRENT).await.unwrap();

        // Verify all tasks completed successfully
        assert_eq!(results.len(), NUM_TASKS as usize);
        for i in 0..NUM_TASKS {
            assert_eq!(results[i as usize], i);
        }

        // Verify that we never exceeded the concurrency limit
        let max_observed = max_concurrent_observed.load(Ordering::SeqCst);
        assert!(
            max_observed <= MAX_CONCURRENT as u32,
            "Max concurrent tasks observed: {}, but limit was: {}",
            max_observed,
            MAX_CONCURRENT
        );

        assert_eq!(
            max_observed, MAX_CONCURRENT as u32,
            "Expected to see exactly {} concurrent tasks, but saw {}",
            MAX_CONCURRENT, max_observed
        );

        // Ensure no tasks are still running
        assert_eq!(current_running.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_returns_error() {
        let futures = (0..10).map(|i| async move {
            if i == 5 {
                Result::<_, i32>::Err(5)
            } else {
                Result::<_, i32>::Ok(i)
            }
        });

        let result = run_constrained(futures, 2).await;
        assert!(matches!(result, Err(ParutilsError::Task(5))));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_returns_join_error_on_panic() {
        let futures = (0..10).map(|i| async move { if i == 5 { panic!("5") } else { Result::<_, i32>::Ok(i) } });

        let result = run_constrained(futures, 2).await;
        if let Err(ParutilsError::Join(e)) = result {
            assert!(e.is_panic());
        } else {
            assert!(false, "Expected to panic, but got {:?}", result);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_empty_and_single_task() {
        let empty: Vec<usize> = run_constrained(std::iter::empty::<std::future::Ready<Result<usize, ()>>>(), 0)
            .await
            .unwrap();
        assert!(empty.is_empty());

        let single = run_constrained(std::iter::once(async move { Result::<_, ()>::Ok(42usize) }), 1)
            .await
            .unwrap();
        assert_eq!(single, vec![42]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_zero_initial_permits_released_dynamically() {
        let sem = Arc::new(Semaphore::new(0));
        let sem_bg = sem.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            sem_bg.add_permits(4);
        });

        let res = run_constrained_with_semaphore(
            (0..32usize).map(|i| async move {
                tokio::task::yield_now().await;
                Result::<_, ()>::Ok(i * 3)
            }),
            sem,
        )
        .await
        .unwrap();
        assert_eq!(res, (0..32usize).map(|i| i * 3).collect::<Vec<_>>());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_closed_semaphore_returns_acquire_error() {
        let sem = Arc::new(Semaphore::new(0));
        let sem_bg = sem.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            sem_bg.close();
        });

        let res =
            run_constrained_with_semaphore((0..16usize).map(|i| async move { Result::<_, ()>::Ok(i) }), sem).await;
        assert!(matches!(res, Err(ParutilsError::Acquire(_))));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_fail_fast_bounds_executed_tasks() {
        let executed = Arc::new(AtomicU32::new(0));
        let executed_ref = executed.clone();
        let res = run_constrained(
            (0..2_000usize).map(move |i| {
                let ex = executed_ref.clone();
                async move {
                    ex.fetch_add(1, Ordering::SeqCst);
                    if i == 0 {
                        Err(i)
                    } else {
                        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                        Ok(i)
                    }
                }
            }),
            4,
        )
        .await;
        assert!(matches!(res, Err(ParutilsError::Task(0))));
        assert!(
            executed.load(Ordering::SeqCst) <= 4,
            "expected fail-fast to execute at most 4 tasks, got {}",
            executed.load(Ordering::SeqCst)
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_async_scaling_preserves_order_and_concurrency() {
        let current = Arc::new(AtomicU32::new(0));
        let peak = Arc::new(AtomicU32::new(0));
        let current_ref = current.clone();
        let peak_ref = peak.clone();

        let res = run_constrained(
            (0..64usize).map(move |i| {
                let cur = current_ref.clone();
                let pk = peak_ref.clone();
                async move {
                    let now = cur.fetch_add(1, Ordering::SeqCst) + 1;
                    pk.fetch_max(now, Ordering::SeqCst);
                    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                    cur.fetch_sub(1, Ordering::SeqCst);
                    Result::<_, ()>::Ok(i * 10)
                }
            }),
            12,
        )
        .await
        .unwrap();

        assert_eq!(res, (0..64usize).map(|i| i * 10).collect::<Vec<_>>());
        let max_seen = peak.load(Ordering::SeqCst);
        assert!((2..=12).contains(&max_seen), "unexpected peak concurrency {max_seen}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_cancellation_aborts_in_flight_tasks() {
        let started = Arc::new(AtomicU32::new(0));
        let dropped = Arc::new(AtomicU32::new(0));
        struct DropGuard(Arc<AtomicU32>);
        impl Drop for DropGuard {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

        let started_ref = started.clone();
        let dropped_ref = dropped.clone();
        let handle = tokio::spawn(async move {
            let _ = run_constrained(
                (0..100usize).map(move |_| {
                    let s = started_ref.clone();
                    let d = dropped_ref.clone();
                    async move {
                        let _guard = DropGuard(d);
                        s.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                        Result::<_, ()>::Ok(())
                    }
                }),
                4,
            )
            .await;
        });

        while started.load(Ordering::SeqCst) < 4 {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        handle.abort();
        let _ = handle.await;

        for _ in 0..100 {
            if dropped.load(Ordering::SeqCst) == started.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let started_count = started.load(Ordering::SeqCst);
        assert_eq!(dropped.load(Ordering::SeqCst), started_count);
        assert!(started_count <= 8, "expected bounded active tasks, got {started_count}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_dynamic_permit_growth_scales_concurrency() {
        let current = Arc::new(AtomicU32::new(0));
        let peak = Arc::new(AtomicU32::new(0));
        let sem = Arc::new(Semaphore::new(1));
        let sem_bg = sem.clone();
        let current_bg = current.clone();
        tokio::spawn(async move {
            while current_bg.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            sem_bg.add_permits(15);
        });

        let current_ref = current.clone();
        let peak_ref = peak.clone();
        let res = run_constrained_with_semaphore(
            (0..48usize).map(move |i| {
                let cur = current_ref.clone();
                let pk = peak_ref.clone();
                async move {
                    let now = cur.fetch_add(1, Ordering::SeqCst) + 1;
                    pk.fetch_max(now, Ordering::SeqCst);
                    tokio::time::sleep(std::time::Duration::from_millis(40)).await;
                    cur.fetch_sub(1, Ordering::SeqCst);
                    Result::<_, ()>::Ok(i * 7)
                }
            }),
            sem,
        )
        .await
        .unwrap();

        assert_eq!(res, (0..48usize).map(|i| i * 7).collect::<Vec<_>>());
        let max_seen = peak.load(Ordering::SeqCst);
        assert!(
            max_seen >= 8 && max_seen <= 16,
            "expected concurrency to scale dynamically up to 16, observed peak {max_seen}"
        );
    }
}
