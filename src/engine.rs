//! The engine: moves a source's events into a destination, and confirms
//! positions back to the source only after the destination has flushed them.

use std::future::Future;
use std::time::Duration;

use tokio::time::{Instant, sleep_until};

use crate::dest::Destination;
use crate::position::Position;
use crate::source::{Source, SourceEvent};

/// When the engine flushes, and when it records a quiet stream's progress.
#[derive(Debug, Clone, Copy)]
pub struct Timings {
    /// The longest a marker waits for the flush that makes it durable.
    pub flush_delay: Duration,
    /// How long after the last marker a position the source reported between
    /// transactions is written as a progress marker.
    pub quiet: Duration,
}

impl Default for Timings {
    fn default() -> Self {
        Timings {
            flush_delay: Duration::from_millis(100),
            quiet: Duration::from_secs(10),
        }
    }
}

/// What stopped the stream: the source's error or the destination's.
#[derive(Debug)]
pub enum EngineError<S, D> {
    Source(S),
    Destination(D),
}

/// Streams `source` into `dest` until `stop` resolves or the source ends.
/// Transactions whose `Begin.commit` is below `resume`, the destination's
/// position, are skipped. A position is confirmed to the source only after
/// `dest.flush()` has reported it durable. On a clean stop, returns the last
/// marker, or `resume` when nothing was written.
pub async fn stream<S: Source, D: Destination>(
    source: &mut S,
    dest: &mut D,
    resume: Position,
    timings: Timings,
    stop: impl Future<Output = ()>,
) -> Result<Position, EngineError<S::Error, D::Error>> {
    tokio::pin!(stop);
    let mut last_marker = resume;
    let mut in_txn = false;
    let mut skipping = false;
    let mut first_unflushed: Option<Instant> = None;
    let mut last_marker_at = Instant::now();
    // The furthest position the source reported between transactions, past
    // the last marker.
    let mut pending_progress: Option<Position> = None;
    loop {
        let flush_at = first_unflushed.map(|at| at + timings.flush_delay);
        let quiet_at = last_marker_at + timings.quiet;
        // Never inside a transaction: recovery could cut the file there.
        let progress_due = !in_txn && pending_progress.is_some();
        tokio::select! {
            biased;
            () = &mut stop => {
                flush_and_confirm(source, dest, &mut first_unflushed)?;
                return Ok(last_marker);
            }
            () = sleep_until(flush_at.unwrap_or(quiet_at)), if flush_at.is_some() => {
                flush_and_confirm(source, dest, &mut first_unflushed)?;
            }
            () = sleep_until(quiet_at), if progress_due => {
                if let Some(position) = pending_progress.take() {
                    dest.progress(position).map_err(EngineError::Destination)?;
                    last_marker = position;
                    last_marker_at = Instant::now();
                    flush_and_confirm(source, dest, &mut first_unflushed)?;
                }
            }
            event = source.next() => {
                let Some(event) = event.map_err(EngineError::Source)? else {
                    flush_and_confirm(source, dest, &mut first_unflushed)?;
                    return Ok(last_marker);
                };
                match event {
                    SourceEvent::Begin { commit, .. } => {
                        in_txn = true;
                        // Every resume position is a `Commit.end` or a
                        // `Progress` position, so by the rules on
                        // `SourceEvent` this is a transaction the destination
                        // already holds.
                        skipping = commit < resume;
                    }
                    SourceEvent::Changes(batch) => {
                        if !skipping {
                            dest.changes(&batch).map_err(EngineError::Destination)?;
                        }
                    }
                    SourceEvent::Truncate { table } => {
                        if !skipping {
                            dest.truncate(&table).map_err(EngineError::Destination)?;
                        }
                    }
                    SourceEvent::Commit { end, committed_at } => {
                        if !skipping {
                            dest.commit(end, committed_at)
                                .map_err(EngineError::Destination)?;
                            let now = Instant::now();
                            last_marker = end;
                            last_marker_at = now;
                            first_unflushed.get_or_insert(now);
                            if pending_progress.is_some_and(|position| position <= end) {
                                pending_progress = None;
                            }
                        }
                        in_txn = false;
                        skipping = false;
                    }
                    SourceEvent::Progress { position } => {
                        if position > last_marker {
                            pending_progress = pending_progress.max(Some(position));
                        }
                    }
                }
            }
        }
    }
}

/// Makes everything written durable, then confirms what the destination
/// reports durable; never anything later.
fn flush_and_confirm<S: Source, D: Destination>(
    source: &mut S,
    dest: &mut D,
    first_unflushed: &mut Option<Instant>,
) -> Result<(), EngineError<S::Error, D::Error>> {
    if let Some(position) = dest.flush().map_err(EngineError::Destination)? {
        source.confirm(position);
    }
    *first_unflushed = None;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::fmt;
    use std::sync::{Arc, Mutex};
    use std::time::{SystemTime, UNIX_EPOCH};

    use tokio::time::Instant;

    use super::*;
    use crate::change::{ChangeBatch, ChangeBatchBuilder, ColumnSpec, Op, ValueKind, ValueRef};
    use crate::config::TableName;
    use crate::source::{SourceEvent, StreamIdentity};

    /// What the fake source and destination were asked to do.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Call {
        /// A batch holding the row with this id.
        Changes(i64),
        Truncate,
        Commit(u64),
        Progress(u64),
        /// A flush, and the position it reported durable.
        Flush(Option<u64>),
        /// The source was told this position is durable.
        Confirm(u64),
    }

    /// Every call, with the milliseconds since the test began, in order.
    #[derive(Clone)]
    struct Recorder {
        start: Instant,
        calls: Arc<Mutex<Vec<(u64, Call)>>>,
    }

    impl Recorder {
        fn new() -> Recorder {
            Recorder {
                start: Instant::now(),
                calls: Arc::default(),
            }
        }

        fn record(&self, call: Call) {
            let ms = self.start.elapsed().as_millis() as u64;
            self.calls.lock().unwrap().push((ms, call));
        }

        fn calls(&self) -> Vec<(u64, Call)> {
            self.calls.lock().unwrap().clone()
        }
    }

    #[derive(Debug)]
    struct FakeError;

    impl fmt::Display for FakeError {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("fake failure")
        }
    }

    impl std::error::Error for FakeError {}

    enum Step {
        Event(SourceEvent),
        /// Nothing arrives for this long.
        Wait(Duration),
    }

    /// Plays a script of events, then waits forever.
    struct FakeSource {
        identity: StreamIdentity,
        script: VecDeque<Step>,
        /// Kept across cancelled `next` calls, so a wait is never restarted.
        until: Option<Instant>,
        recorder: Recorder,
    }

    impl Source for FakeSource {
        type Error = FakeError;

        fn identity(&self) -> &StreamIdentity {
            &self.identity
        }

        async fn start(&mut self, _after: Option<Position>) -> Result<(), FakeError> {
            Ok(())
        }

        async fn next(&mut self) -> Result<Option<SourceEvent>, FakeError> {
            loop {
                if let Some(until) = self.until {
                    tokio::time::sleep_until(until).await;
                    self.until = None;
                }
                match self.script.pop_front() {
                    Some(Step::Event(event)) => return Ok(Some(event)),
                    Some(Step::Wait(wait)) => self.until = Some(Instant::now() + wait),
                    None => std::future::pending().await,
                }
            }
        }

        fn confirm(&mut self, position: Position) {
            self.recorder.record(Call::Confirm(position.0));
        }

        async fn shutdown(self) {}
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Fail {
        Commit,
        Flush,
    }

    /// Records what it receives; `flush` reports the last marker, as the
    /// change file does.
    struct FakeDest {
        recorder: Recorder,
        last: Option<Position>,
        fail: Option<Fail>,
    }

    impl Destination for FakeDest {
        type Error = FakeError;

        fn open(&mut self, _identity: &StreamIdentity) -> Result<Option<Position>, FakeError> {
            Ok(self.last)
        }

        fn changes(&mut self, batch: &ChangeBatch) -> Result<(), FakeError> {
            let ValueRef::Int(id) = batch.value(0, 0) else {
                panic!("the fake batches hold one id");
            };
            self.recorder.record(Call::Changes(id));
            Ok(())
        }

        fn truncate(&mut self, _table: &TableName) -> Result<(), FakeError> {
            self.recorder.record(Call::Truncate);
            Ok(())
        }

        fn commit(&mut self, end: Position, _committed_at: SystemTime) -> Result<(), FakeError> {
            if self.fail == Some(Fail::Commit) {
                return Err(FakeError);
            }
            self.recorder.record(Call::Commit(end.0));
            self.last = Some(end);
            Ok(())
        }

        fn progress(&mut self, position: Position) -> Result<(), FakeError> {
            self.recorder.record(Call::Progress(position.0));
            self.last = Some(position);
            Ok(())
        }

        fn flush(&mut self) -> Result<Option<Position>, FakeError> {
            if self.fail == Some(Fail::Flush) {
                return Err(FakeError);
            }
            self.recorder.record(Call::Flush(self.last.map(|p| p.0)));
            Ok(self.last)
        }
    }

    fn table() -> TableName {
        TableName::parse("public.orders").unwrap()
    }

    fn begin(commit: u64) -> Step {
        Step::Event(SourceEvent::Begin {
            commit: Position(commit),
            committed_at: UNIX_EPOCH,
        })
    }

    fn row(id: i64) -> Step {
        let columns = [ColumnSpec {
            name: "id".to_string(),
            kind: ValueKind::Int64,
        }];
        let mut builder = ChangeBatchBuilder::new(&columns, &[0]);
        builder.push(Op::Upsert, &[ValueRef::Int(id)]);
        Step::Event(SourceEvent::Changes(builder.finish(&table())))
    }

    fn truncate() -> Step {
        Step::Event(SourceEvent::Truncate { table: table() })
    }

    fn commit(end: u64) -> Step {
        Step::Event(SourceEvent::Commit {
            end: Position(end),
            committed_at: UNIX_EPOCH,
        })
    }

    fn progress(position: u64) -> Step {
        Step::Event(SourceEvent::Progress {
            position: Position(position),
        })
    }

    fn wait(ms: u64) -> Step {
        Step::Wait(Duration::from_millis(ms))
    }

    /// A transaction of one row; `commit` is below `end`, as the source
    /// contract requires.
    fn txn(commit_at: u64, id: i64, end: u64) -> [Step; 3] {
        [begin(commit_at), row(id), commit(end)]
    }

    type Outcome = (
        Result<Position, EngineError<FakeError, FakeError>>,
        Vec<(u64, Call)>,
    );

    /// Streams `script` with the default timings until `stop_ms` has passed.
    async fn run(script: Vec<Step>, resume: u64, stop_ms: u64, fail: Option<Fail>) -> Outcome {
        let recorder = Recorder::new();
        let mut source = FakeSource {
            identity: StreamIdentity {
                names: vec![("table", "public.orders".to_string())],
                timeline: 1,
                confirmed: Position(resume),
            },
            script: script.into(),
            until: None,
            recorder: recorder.clone(),
        };
        let mut dest = FakeDest {
            recorder: recorder.clone(),
            last: Some(Position(resume)),
            fail,
        };
        let stop = tokio::time::sleep(Duration::from_millis(stop_ms));
        let result = stream(
            &mut source,
            &mut dest,
            Position(resume),
            Timings::default(),
            stop,
        )
        .await;
        (result, recorder.calls())
    }

    fn position(result: Result<Position, EngineError<FakeError, FakeError>>) -> u64 {
        match result {
            Ok(position) => position.0,
            Err(error) => panic!("the stream failed: {error:?}"),
        }
    }

    use Call::*;

    #[tokio::test(start_paused = true)]
    async fn transactions_at_or_before_resume_are_skipped() {
        let script = [
            // ended before the resume position
            txn(0x100, 1, 0x180).into_iter().collect::<Vec<_>>(),
            // ended at it, with a truncate
            vec![begin(0x1F0), row(2), truncate(), commit(0x200)],
            // begins at it: written
            txn(0x200, 3, 0x280).into(),
            txn(0x300, 4, 0x380).into(),
        ]
        .into_iter()
        .flatten()
        .collect();
        let (result, calls) = run(script, 0x200, 1000, None).await;
        assert_eq!(position(result), 0x380);
        assert_eq!(
            calls,
            [
                (0, Changes(3)),
                (0, Commit(0x280)),
                (0, Changes(4)),
                (0, Commit(0x380)),
                (100, Flush(Some(0x380))),
                (100, Confirm(0x380)),
                (1000, Flush(Some(0x380))),
                (1000, Confirm(0x380)),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn confirmations_follow_flushes_and_never_lead_them() {
        let mut script: Vec<Step> = txn(0x100, 1, 0x110).into();
        script.push(wait(50));
        script.extend(txn(0x110, 2, 0x120));
        script.push(wait(200));
        script.extend(txn(0x120, 3, 0x130));
        let (result, calls) = run(script, 0x10, 1000, None).await;
        assert_eq!(position(result), 0x130);
        // a flush no later than 100 ms after the first unflushed marker
        assert_eq!(
            calls,
            [
                (0, Changes(1)),
                (0, Commit(0x110)),
                (50, Changes(2)),
                (50, Commit(0x120)),
                (100, Flush(Some(0x120))),
                (100, Confirm(0x120)),
                (250, Changes(3)),
                (250, Commit(0x130)),
                (350, Flush(Some(0x130))),
                (350, Confirm(0x130)),
                (1000, Flush(Some(0x130))),
                (1000, Confirm(0x130)),
            ]
        );
        // every confirmation is the position the flush just before it reported
        for (i, (_, call)) in calls.iter().enumerate() {
            if let Confirm(position) = call {
                assert_eq!(calls[i - 1].1, Flush(Some(*position)), "{calls:?}");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_quiet_table_gets_a_progress_marker_after_the_quiet_period() {
        let mut script: Vec<Step> = txn(0x100, 1, 0x110).into();
        script.extend([wait(1000), progress(0x200), wait(2000), progress(0x300)]);
        let (result, calls) = run(script, 0x10, 30_000, None).await;
        assert_eq!(position(result), 0x300);
        assert_eq!(
            calls,
            [
                (0, Changes(1)),
                (0, Commit(0x110)),
                (100, Flush(Some(0x110))),
                (100, Confirm(0x110)),
                // 10 s after the commit marker, the latest progress
                (10_000, Progress(0x300)),
                (10_000, Flush(Some(0x300))),
                (10_000, Confirm(0x300)),
                (30_000, Flush(Some(0x300))),
                (30_000, Confirm(0x300)),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn progress_inside_the_quiet_period_writes_nothing() {
        // Stopped before the quiet period ends.
        let mut script: Vec<Step> = txn(0x100, 1, 0x110).into();
        script.extend([wait(1000), progress(0x200)]);
        let (result, calls) = run(script, 0x10, 9_999, None).await;
        assert_eq!(position(result), 0x110);
        assert_eq!(
            calls,
            [
                (0, Changes(1)),
                (0, Commit(0x110)),
                (100, Flush(Some(0x110))),
                (100, Confirm(0x110)),
                (9_999, Flush(Some(0x110))),
                (9_999, Confirm(0x110)),
            ]
        );

        // A commit marker within the quiet period covers the progress before it.
        let mut script: Vec<Step> = txn(0x100, 1, 0x110).into();
        script.extend([wait(2000), progress(0x200), wait(3000)]);
        script.extend(txn(0x200, 2, 0x220));
        let (result, calls) = run(script, 0x10, 30_000, None).await;
        assert_eq!(position(result), 0x220);
        assert_eq!(
            calls,
            [
                (0, Changes(1)),
                (0, Commit(0x110)),
                (100, Flush(Some(0x110))),
                (100, Confirm(0x110)),
                (5_000, Changes(2)),
                (5_000, Commit(0x220)),
                (5_100, Flush(Some(0x220))),
                (5_100, Confirm(0x220)),
                (30_000, Flush(Some(0x220))),
                (30_000, Confirm(0x220)),
            ]
        );

        // Progress at or below the last marker is ignored, however long the
        // table stays quiet.
        let mut script: Vec<Step> = txn(0x100, 1, 0x110).into();
        script.extend([wait(1000), progress(0x100), progress(0x110)]);
        let (result, calls) = run(script, 0x10, 30_000, None).await;
        assert_eq!(position(result), 0x110);
        assert!(
            !calls.iter().any(|(_, call)| matches!(call, Progress(_))),
            "{calls:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn progress_never_lands_inside_a_transaction() {
        let script = vec![
            begin(0x100),
            row(1),
            progress(0x150),
            wait(20_000),
            commit(0x200),
        ];
        let (result, calls) = run(script, 0x10, 40_000, None).await;
        assert_eq!(position(result), 0x200);
        assert_eq!(
            calls,
            [
                (0, Changes(1)),
                (20_000, Commit(0x200)),
                (20_100, Flush(Some(0x200))),
                (20_100, Confirm(0x200)),
                (40_000, Flush(Some(0x200))),
                (40_000, Confirm(0x200)),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn stop_flushes_and_confirms_the_last_marker() {
        // Stopped before the flush delay is up.
        let (result, calls) = run(txn(0x100, 1, 0x110).into(), 0x10, 50, None).await;
        assert_eq!(position(result), 0x110);
        assert_eq!(
            calls,
            [
                (0, Changes(1)),
                (0, Commit(0x110)),
                (50, Flush(Some(0x110))),
                (50, Confirm(0x110)),
            ]
        );

        // Nothing written: the resume position.
        let (result, calls) = run(txn(0x5, 1, 0x8).into(), 0x10, 50, None).await;
        assert_eq!(position(result), 0x10);
        assert_eq!(calls, [(50, Flush(Some(0x10))), (50, Confirm(0x10))]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_destination_error_stops_without_confirming() {
        // The flush fails.
        let (result, calls) = run(txn(0x100, 1, 0x110).into(), 0x10, 1000, Some(Fail::Flush)).await;
        assert!(
            matches!(result, Err(EngineError::Destination(FakeError))),
            "{result:?}"
        );
        assert_eq!(calls, [(0, Changes(1)), (0, Commit(0x110))]);

        // A write fails.
        let (result, calls) =
            run(txn(0x100, 1, 0x110).into(), 0x10, 1000, Some(Fail::Commit)).await;
        assert!(
            matches!(result, Err(EngineError::Destination(FakeError))),
            "{result:?}"
        );
        assert_eq!(calls, [(0, Changes(1))]);
    }
}
