use super::{
    MediaError, MediaId, MediaStorage, StorageError,
    tests::{Fixture, OTHER, ROUTE, job_for, publish_original, validated_settings},
    wall_time_ms,
};
use crate::{
    config::Settings,
    delivery::{
        DeliveryFailure, Dispatch, PayloadError, Preparation, Receipt, SendOutcome, SourceSpan,
    },
    storage::{StartupProgress, StoragePreflight},
};
use std::io::{Cursor, Read, Seek, Write};

const FIRST: SourceSpan = SourceSpan { start: 0, end: 2 };
const SECOND: SourceSpan = SourceSpan { start: 2, end: 4 };

fn preview(store: &mut MediaStorage, now: i64) -> (MediaId, MediaId) {
    let part = store.start_incident(now).unwrap();
    let original = publish_original(store, part, &[ROUTE, OTHER]);
    // The test clock is fixed. Give archive and preview the same closure time.
    store
        .storage
        .db
        .execute(
            "UPDATE media SET closed_ms = ? WHERE id = ?",
            (now, original.0),
        )
        .unwrap();
    let preview = store.begin_preview(part.incident).unwrap();
    store
        .grow(preview, 4, 0)
        .unwrap()
        .source
        .write_all(b"abcd")
        .unwrap();
    store.publish(preview, now, &[]).unwrap();
    (preview, original)
}

fn manifest(store: &mut MediaStorage, prep: &mut Preparation, now: i64) {
    for (span, bytes, last) in [(FIRST, *b"ab", false), (SECOND, *b"cd", true)] {
        let part = prep.describe(span, last, &mut Cursor::new(bytes)).unwrap();
        store.record_delivery_part(prep, part, now).unwrap();
    }
}

#[derive(Default)]
struct FakeTransport(Vec<(crate::delivery::TransferPartId, Vec<u8>)>);

impl FakeTransport {
    fn accept(&mut self, send: &mut Dispatch<impl Read>) {
        let mut bytes = Vec::new();
        send.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes.len() as u64, send.byte_len());
        self.0.push((send.part(), bytes));
    }
}

fn receipt(value: &str) -> SendOutcome {
    SendOutcome::Accepted(Receipt::new(value.to_owned()).unwrap())
}

#[test]
fn checkpoint_validates_regenerated_boundaries_and_bytes_after_partial_confirmation() {
    let fixture = Fixture::new();
    let now = wall_time_ms().unwrap();
    let mut store = fixture.open();
    let (preview, original) = preview(&mut store, now);
    let job = job_for(&store, preview, ROUTE);
    let original = job_for(&store, original, ROUTE);
    assert_eq!(store.lease(job).err(), Some(MediaError::Unavailable));
    let mut prep = store.begin_delivery(job, now).unwrap();
    assert!(prep.next_part().is_none());
    assert_eq!(prep.source().unwrap().byte_len(), 4);
    let mut bounded = Vec::new();
    prep.source().unwrap().read_to_end(&mut bounded).unwrap();
    assert_eq!(bounded, b"abcd");
    prep.source().unwrap().rewind().unwrap();
    manifest(&mut store, &mut prep, now);
    let first = prep.next_part().unwrap().0;
    let payload = prep.verify(FIRST, false, Cursor::new(*b"ab")).unwrap();
    let deadline = prep.deadline().unwrap();
    let mut send = store.dispatch_delivery(&mut prep, payload, now).unwrap();
    assert_eq!(send.deadline(), deadline);
    let mut transport = FakeTransport::default();
    transport.accept(&mut send);
    store
        .finish_delivery(&send.complete(receipt("one"), now))
        .unwrap();
    assert!(!store.delivery_status(job).unwrap().confirmed);
    assert_eq!(
        store.begin_delivery(original, now).err(),
        Some(MediaError::Unavailable)
    );
    drop(store);

    let mut store = fixture.open();
    let prep = store.begin_delivery(job, now).unwrap();
    let second = prep.next_part().unwrap().0;
    assert_eq!(second.ordinal, first.ordinal + 1);
    let changed = SourceSpan { start: 1, end: 4 };
    assert_eq!(
        prep.verify(changed, true, Cursor::new(*b"cd")).err(),
        Some(PayloadError::Changed)
    );
    assert_eq!(
        prep.verify(SECOND, true, Cursor::new(*b"ef")).err(),
        Some(PayloadError::Changed)
    );
    assert_eq!(
        store.delivery_receipt(first).unwrap().unwrap().as_str(),
        "one"
    );
    store.fail_delivery_preparation(&prep, now).unwrap();
    drop(prep);
    let retry = store.delivery_status(job).unwrap().retry_at_ms.unwrap();
    assert_eq!(
        store.begin_delivery(job, retry - 1).err(),
        Some(MediaError::Unavailable)
    );

    let mut prep = store.begin_delivery(job, retry).unwrap();
    let payload = prep.verify(SECOND, true, Cursor::new(*b"cd")).unwrap();
    let mut send = store.dispatch_delivery(&mut prep, payload, retry).unwrap();
    transport.accept(&mut send);
    store
        .finish_delivery(&send.complete(receipt("two"), retry))
        .unwrap();
    assert_eq!(
        transport.0,
        [(first, b"ab".to_vec()), (second, b"cd".to_vec())]
    );
    assert!(store.delivery_status(job).unwrap().confirmed);
    assert!(store.begin_delivery(original, retry).is_ok());
}

#[test]
fn checkpoint_charges_failed_and_oversized_preparation_and_releases_only_one_hold() {
    let fixture = Fixture::new();
    let settings = Settings::parse(
        &fixture
            .settings_text("delivery_routes = [2001, 2002]")
            .replace("video_max_bytes = 45000000", "video_max_bytes = 256000")
            .replace("max_attempts = 12", "max_attempts = 3"),
    )
    .unwrap();
    let mut store = MediaStorage::open(&settings).unwrap();
    let now = wall_time_ms().unwrap();
    let (preview, original) = preview(&mut store, now);
    let job = job_for(&store, preview, ROUTE);
    let other_job = job_for(&store, preview, OTHER);
    let first_original = job_for(&store, original, ROUTE);
    let other_original = job_for(&store, original, OTHER);
    let mut time = now;
    for ordinal in 0..3 {
        let mut prep = store.begin_delivery(job, time).unwrap();
        if ordinal == 0 {
            manifest(&mut store, &mut prep, time);
            // The descriptor advertises a two-byte part. The actual reader exceeds the ceiling.
            let mut oversized = Cursor::new(vec![b'x'; prep.video_max_bytes() as usize + 1]);
            assert_eq!(
                prep.describe(FIRST, false, &mut oversized),
                Err(PayloadError::Size)
            );
            assert_eq!(
                prep.verify(FIRST, false, oversized).err(),
                Some(PayloadError::Size)
            );
        }
        if ordinal == 1 {
            time += i64::from(settings.delivery().attempt_timeout_seconds) * 1000;
        }
        store.fail_delivery_preparation(&prep, time).unwrap();
        drop(prep);
        if let Some(retry) = store.delivery_status(job).unwrap().retry_at_ms {
            time = retry;
        }
    }
    let status = store.delivery_status(job).unwrap();
    assert_eq!(status.failure, Some(DeliveryFailure::Exhausted));
    assert!(status.failure_notice_pending);
    assert!(!status.possible_duplicate);
    let (attempts, sends): (u32, u32) = store
        .storage
        .db
        .query_row(
            "SELECT count(*), count(dispatched_ms) FROM delivery_attempts WHERE job = ?",
            [job.0],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!((attempts, sends), (3, 0));
    assert!(store.begin_delivery(first_original, time).is_ok());
    assert_eq!(
        store.begin_delivery(other_original, time).err(),
        Some(MediaError::Unavailable)
    );
    assert!(!store.reclaim_preview(preview).unwrap());
    assert!(store.begin_delivery(other_job, time).is_ok());
}

#[test]
fn checkpoint_replays_only_unconfirmed_parts_and_coalesces_lost_receipt_warning() {
    let fixture = Fixture::new();
    let mut time = wall_time_ms().unwrap();
    let mut store = fixture.open();
    let (preview, _) = preview(&mut store, time);
    let job = job_for(&store, preview, ROUTE);
    let mut prep = store.begin_delivery(job, time).unwrap();
    manifest(&mut store, &mut prep, time);
    let first = prep.next_part().unwrap().0;
    let payload = prep.verify(FIRST, false, Cursor::new(*b"ab")).unwrap();
    let mut send = store.dispatch_delivery(&mut prep, payload, time).unwrap();
    let mut transport = FakeTransport::default();
    transport.accept(&mut send);
    store
        .finish_delivery(&send.complete(receipt("first"), time))
        .unwrap();

    let mut prep = store.begin_delivery(job, time).unwrap();
    let second = prep.next_part().unwrap().0;
    let payload = prep.verify(SECOND, true, Cursor::new(*b"cd")).unwrap();
    let mut send = store.dispatch_delivery(&mut prep, payload, time).unwrap();
    let interrupted = send.attempt();
    let mut partial = [0];
    send.read_exact(&mut partial).unwrap();
    assert_eq!(&partial, b"c");
    drop(send);
    drop(store);

    let mut store = fixture.open();
    let status = store.delivery_status(job).unwrap();
    assert!(status.possible_duplicate && status.ambiguity_notice_pending);
    assert!(store.delivery_receipt(second).unwrap().is_none());
    assert_eq!(
        store.delivery_receipt(first).unwrap().unwrap().as_str(),
        "first"
    );
    let outcome: String = store
        .storage
        .db
        .query_row(
            "SELECT outcome FROM delivery_attempts WHERE id = ?",
            [interrupted.0],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(outcome, "dispatch_interrupted");
    // Simulate acknowledgement of the one job warning by a later notice consumer.
    store
        .storage
        .db
        .execute(
            "UPDATE media_jobs SET ambiguity_notice_pending = 0 WHERE id = ?",
            [job.0],
        )
        .unwrap();

    time = status.retry_at_ms.unwrap();
    let mut prep = store.begin_delivery(job, time).unwrap();
    assert_eq!(prep.next_part().unwrap().0, second);
    let payload = prep.verify(SECOND, true, Cursor::new(*b"cd")).unwrap();
    let mut send = store.dispatch_delivery(&mut prep, payload, time).unwrap();
    transport.accept(&mut send);
    let completion = send.complete(SendOutcome::Ambiguous, time);
    store.finish_delivery(&completion).unwrap();
    assert_eq!(
        store.finish_delivery(&completion),
        Err(MediaError::Unavailable)
    );
    assert!(store.delivery_receipt(second).unwrap().is_none());
    drop(completion);

    let status = store.delivery_status(job).unwrap();
    assert!(status.possible_duplicate);
    assert!(!status.ambiguity_notice_pending);
    time = status.retry_at_ms.unwrap();
    let mut prep = store.begin_delivery(job, time).unwrap();
    let payload = prep.verify(SECOND, true, Cursor::new(*b"cd")).unwrap();
    let mut send = store.dispatch_delivery(&mut prep, payload, time).unwrap();
    transport.accept(&mut send);
    store
        .finish_delivery(&send.complete(receipt("last"), time))
        .unwrap();
    drop(store);
    let store = fixture.open();
    assert!(store.delivery_status(job).unwrap().confirmed);
    assert_eq!(
        store.delivery_receipt(second).unwrap().unwrap().as_str(),
        "last"
    );
    assert_eq!(
        transport.0.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        [first, second, second]
    );
}

#[test]
fn checkpoint_recovers_unsealed_preparation_and_keeps_manual_sends_out_of_replay() {
    let fixture = Fixture::new();
    let now = wall_time_ms().unwrap();
    let mut store = fixture.open();
    let (preview, _) = preview(&mut store, now);
    let job = job_for(&store, preview, ROUTE);
    let mut prep = store.begin_delivery(job, now).unwrap();
    let part = prep
        .describe(FIRST, false, &mut Cursor::new(*b"ab"))
        .unwrap();
    store.record_delivery_part(&mut prep, part, now).unwrap();

    let manual = store.begin_spool(None).unwrap();
    store
        .grow(manual, 1, 0)
        .unwrap()
        .source
        .write_all(b"m")
        .unwrap();
    store.publish(manual, now, &[ROUTE]).unwrap();
    let manual_job = job_for(&store, manual, ROUTE);
    let lease = store.lease(manual_job).unwrap();
    drop(lease);
    drop(prep);
    drop(store);

    let mut store = fixture.open();
    let retry = store.delivery_status(job).unwrap().retry_at_ms.unwrap();
    assert!(retry >= now + 5_000);
    assert!(!store.delivery_status(job).unwrap().possible_duplicate);
    let mut prep = store.begin_delivery(job, retry).unwrap();
    assert_eq!(prep.next_manifest_ordinal(), Some(0));
    manifest(&mut store, &mut prep, retry);
    assert_eq!(
        store.begin_delivery(manual_job, retry).err(),
        Some(MediaError::Unavailable)
    );
    assert!(store.automatic_jobs_after(manual, None).unwrap().is_empty());
    assert_eq!(
        store.delivery_status(manual_job),
        Err(MediaError::Unavailable)
    );
}

#[test]
fn checkpoint_rechecks_age_at_dispatch_and_discards_late_acceptance() {
    let fixture = Fixture::new();
    let mut store = fixture.open();
    let now = wall_time_ms().unwrap();
    let age = store.retention_ms;
    let (old_preview, _) = preview(&mut store, now - age + 1);
    let old = job_for(&store, old_preview, ROUTE);
    let mut prep = store.begin_delivery(old, now).unwrap();
    manifest(&mut store, &mut prep, now);
    let payload = prep.verify(FIRST, false, Cursor::new(*b"ab")).unwrap();
    assert_eq!(
        store.dispatch_delivery(&mut prep, payload, now + 1).err(),
        Some(MediaError::Unavailable)
    );
    assert_eq!(
        store.delivery_status(old).unwrap().failure,
        Some(DeliveryFailure::Retention)
    );
    drop(prep);

    let (fresh, _) = preview(&mut store, now);
    let job = job_for(&store, fresh, ROUTE);
    let mut prep = store.begin_delivery(job, now).unwrap();
    manifest(&mut store, &mut prep, now);
    let payload = prep.verify(FIRST, false, Cursor::new(*b"ab")).unwrap();
    let send = store.dispatch_delivery(&mut prep, payload, now).unwrap();
    let (part, deadline) = (send.part(), send.deadline_ms);
    store
        .finish_delivery(&send.complete(receipt("too late"), deadline))
        .unwrap();
    assert!(store.delivery_receipt(part).unwrap().is_none());
    assert!(store.delivery_status(job).unwrap().possible_duplicate);
}

#[test]
fn checkpoint_rejects_payload_from_another_store_with_matching_ids() {
    let now = wall_time_ms().unwrap();
    let first_fixture = Fixture::new();
    let second_fixture = Fixture::new();
    let mut first = first_fixture.open();
    let mut second = second_fixture.open();
    let (first_media, _) = preview(&mut first, now);
    let (second_media, _) = preview(&mut second, now);
    let first_job = job_for(&first, first_media, ROUTE);
    let second_job = job_for(&second, second_media, ROUTE);
    let mut first_prep = first.begin_delivery(first_job, now).unwrap();
    let mut second_prep = second.begin_delivery(second_job, now).unwrap();
    manifest(&mut first, &mut first_prep, now);
    let other = second_prep
        .describe(FIRST, true, &mut Cursor::new(*b"xy"))
        .unwrap();
    second
        .record_delivery_part(&mut second_prep, other, now)
        .unwrap();
    assert_eq!(first_prep.attempt(), second_prep.attempt());
    assert_eq!(
        first_prep.next_part().unwrap().0,
        second_prep.next_part().unwrap().0
    );

    let swapped = second_prep
        .verify(FIRST, true, Cursor::new(*b"xy"))
        .unwrap();
    assert_eq!(
        first.dispatch_delivery(&mut first_prep, swapped, now).err(),
        Some(MediaError::Unavailable)
    );
    let own = first_prep
        .verify(FIRST, false, Cursor::new(*b"ab"))
        .unwrap();
    // The rejected dispatch left the original attempt available.
    let mut send = first.dispatch_delivery(&mut first_prep, own, now).unwrap();
    let mut bytes = Vec::new();
    send.read_to_end(&mut bytes).unwrap();
    assert_eq!(bytes, b"ab");
}

#[test]
fn checkpoint_reconciles_a_reduced_attempt_budget_on_restart() {
    let now = wall_time_ms().unwrap();
    let fixture = Fixture::new();
    let mut store = fixture.open();
    let (preview, original) = preview(&mut store, now);
    let job = job_for(&store, preview, ROUTE);
    let original_job = job_for(&store, original, ROUTE);
    let other_original = job_for(&store, original, OTHER);
    let prep = store.begin_delivery(job, now).unwrap();
    store.fail_delivery_preparation(&prep, now).unwrap();
    assert!(store.delivery_status(job).unwrap().retry_at_ms.is_some());
    drop(prep);
    drop(store);

    let settings = Settings::parse(
        &fixture
            .settings_text("delivery_routes = [2001, 2002]")
            .replace("max_attempts = 12", "max_attempts = 1"),
    )
    .unwrap();
    let mut store = MediaStorage::open(&settings).unwrap();
    let status = store.delivery_status(job).unwrap();
    assert_eq!(status.failure, Some(DeliveryFailure::Exhausted));
    assert!(status.failure_notice_pending);
    assert_eq!(status.retry_at_ms, None);
    let attempts: u32 = store
        .storage
        .db
        .query_row(
            "SELECT count(*) FROM delivery_attempts WHERE job = ?",
            [job.0],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(attempts, 1);
    assert!(store.begin_delivery(original_job, now).is_ok());
    assert_eq!(
        store.begin_delivery(other_original, now).err(),
        Some(MediaError::Unavailable)
    );
}

#[test]
fn startup_settles_interrupted_attempts_and_reduced_budgets_before_dispatch() {
    let now = wall_time_ms().unwrap();
    let fixture = Fixture::new();
    let routes = "delivery_routes = [2001, 2002]";
    let validated = validated_settings(&fixture, routes);
    let mut store = MediaStorage::open(&validated).unwrap();
    let (preview, original) = preview(&mut store, now);
    let failed = job_for(&store, preview, ROUTE);
    let interrupted = job_for(&store, preview, OTHER);
    let prep = store.begin_delivery(failed, now).unwrap();
    store.fail_delivery_preparation(&prep, now).unwrap();
    drop(prep);
    drop(store.begin_delivery(interrupted, now).unwrap());
    drop(store);

    let reduced = Settings::parse(
        &fixture
            .settings_text(routes)
            .replace("max_attempts = 12", "max_attempts = 1")
            .replace(
                "/run/surveillance/scratch",
                validated.storage().scratch_path.to_str().unwrap(),
            ),
    )
    .unwrap();
    let mut startup = MediaStorage::prepare(&reduced, StoragePreflight::check(&reduced).unwrap())
        .unwrap()
        .startup_replay();
    while startup.progress() == StartupProgress::Pending {
        startup
            .advance(
                || false,
                |_, _| panic!("dispatch prerequisites must settle first"),
            )
            .unwrap();
    }
    assert_eq!(startup.progress(), StartupProgress::DeliveryReady);
    let storage = startup.delivery_storage().unwrap();
    let store = storage.lock().unwrap();
    for job in [failed, interrupted] {
        let status = store.delivery_status(job).unwrap();
        assert_eq!(status.failure, Some(DeliveryFailure::Exhausted));
        assert_eq!(status.retry_at_ms, None);
        let attempts: (u32, u32) = store
            .storage
            .db
            .query_row(
                "SELECT count(*), count(outcome) FROM delivery_attempts WHERE job = ?",
                [job.0],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(attempts, (1, 1));
    }
    assert_eq!(store.automatic_jobs_after(original, None).unwrap().len(), 2);
}

#[test]
fn checkpoint_preserves_on_time_receipt_across_a_busy_database() {
    let fixture = Fixture::new();
    let mut store = fixture.open();
    let now = wall_time_ms().unwrap();
    let (preview, _) = preview(&mut store, now);
    let job = job_for(&store, preview, ROUTE);
    let mut prep = store.begin_delivery(job, now).unwrap();
    manifest(&mut store, &mut prep, now);
    let payload = prep.verify(FIRST, false, Cursor::new(*b"ab")).unwrap();
    let mut send = store.dispatch_delivery(&mut prep, payload, now).unwrap();
    FakeTransport::default().accept(&mut send);
    let part = send.part();
    let mut completion = send.complete(receipt("on time"), now);

    let blocker = rusqlite::Connection::open(fixture.0.join("state/surveillance.db")).unwrap();
    blocker.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert_eq!(
        store.finish_delivery(&completion),
        Err(MediaError::State(StorageError::Busy))
    );
    assert!(store.delivery_receipt(part).unwrap().is_none());
    blocker.execute_batch("ROLLBACK").unwrap();

    // Simulate the deadline passing between database write attempts.
    completion.lease.deadline = std::time::Instant::now();
    store.finish_delivery(&completion).unwrap();
    assert_eq!(
        store.delivery_receipt(part).unwrap().unwrap().as_str(),
        "on time"
    );
    assert!(!store.delivery_status(job).unwrap().possible_duplicate);
}

#[test]
fn checkpoint_rejects_payload_from_another_job_in_the_same_store() {
    let now = wall_time_ms().unwrap();
    let fixture = Fixture::new();
    let mut store = fixture.open();
    let (preview, _) = preview(&mut store, now);
    let first_job = job_for(&store, preview, ROUTE);
    let second_job = job_for(&store, preview, OTHER);
    let mut first = store.begin_delivery(first_job, now).unwrap();
    let mut second = store.begin_delivery(second_job, now).unwrap();
    manifest(&mut store, &mut first, now);
    let other = second
        .describe(FIRST, true, &mut Cursor::new(*b"xy"))
        .unwrap();
    store.record_delivery_part(&mut second, other, now).unwrap();

    let swapped = second.verify(FIRST, true, Cursor::new(*b"xy")).unwrap();
    assert_eq!(
        store.dispatch_delivery(&mut first, swapped, now).err(),
        Some(MediaError::Unavailable)
    );
    let markers: u32 = store
        .storage
        .db
        .query_row(
            "SELECT count(dispatched_ms) FROM delivery_attempts",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(markers, 0);

    let own = first.verify(FIRST, false, Cursor::new(*b"ab")).unwrap();
    let mut send = store.dispatch_delivery(&mut first, own, now).unwrap();
    assert_eq!(send.route(), ROUTE);
    let mut bytes = Vec::new();
    send.read_to_end(&mut bytes).unwrap();
    assert_eq!(bytes, b"ab");
}
