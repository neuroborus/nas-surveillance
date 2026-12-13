use std::sync::mpsc::{self, Receiver};

use super::*;

const INITIAL: Duration = Duration::ZERO;
const REFRESH_AT: Duration = Duration::from_secs(7 * 60);
const EXPIRE_AT: Duration = Duration::from_secs(15 * 60);
const RECHECK: Duration = Duration::from_secs(5 * 60);
const SECOND: Duration = Duration::from_secs(1);
const WAIT: Duration = Duration::from_secs(3);
const NOT_FOUND: &str =
    r#"{"ok":false,"error_code":400,"description":"Bad Request: chat not found"}"#;

fn settings(routes: &str) -> Settings {
    Settings::parse(
        &include_str!("../../../../config.example.toml")
            .replace("control = []", "control = [{actor = 1, route = 2001}]")
            .replace(
                "delivery_routes = []",
                &format!("delivery_routes = [{routes}]"),
            ),
    )
    .unwrap()
}

struct Harness {
    client: Arc<BotClient>,
    clock: TestClock,
    verifier: DeliveryVerifier,
    requests: Receiver<LookupRequest>,
}

impl Harness {
    fn new(settings: &Settings) -> Self {
        let (mut client, requests) = scripted_lookup(settings);
        let clock = TestClock::install(&mut client);
        let client = Arc::new(client);
        let verifier = start_test_verifier(&client);
        Self {
            client,
            clock,
            verifier,
            requests,
        }
    }

    fn request(&self, route: RouteId) -> LookupRequest {
        let request = self.requests.recv_timeout(WAIT).unwrap();
        assert_eq!(request.route, route);
        request
    }

    fn no_request(&self) {
        assert!(matches!(
            self.requests.recv_timeout(Duration::from_millis(15)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
    }

    fn advance_to(&self, at: Duration) {
        self.clock.advance_to(&self.client, at);
    }

    fn status_at(&self, route: RouteId, expires: Option<Duration>, next: Option<Duration>) {
        let expires_at = expires.map(|at| self.clock.base + at);
        let next_check = next.map(|at| self.clock.base + at);
        wait_for_status(&self.verifier, route, |status| {
            !status.blocked && status.expires_at == expires_at && status.next_check == next_check
        });
    }

    fn verify(&self) {
        self.request(LOOKUP_ROUTE).accept();
        self.status_at(LOOKUP_ROUTE, Some(EXPIRE_AT), Some(REFRESH_AT));
    }
}

#[test]
fn startup_caps_lookup_concurrency_and_spacing_for_64_routes() {
    let ids = (2001..2065)
        .map(|id| id.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    let harness = Harness::new(&settings(&ids));
    let first = harness.request(LOOKUP_ROUTE);
    assert!(harness.client.verification.routes().is_empty());
    let operation = Arc::new(send_operation());
    assert!(!harness.client.verification.bind(LOOKUP_ROUTE, &operation));
    harness.advance_to(SECOND - Duration::from_millis(1));
    harness.no_request();
    first.accept();
    harness.status_at(
        LOOKUP_ROUTE,
        Some(EXPIRE_AT + SECOND - Duration::from_millis(1)),
        Some(REFRESH_AT + SECOND - Duration::from_millis(1)),
    );
    harness.no_request();
    for offset in 1..64 {
        harness.advance_to(SECOND * offset);
        let route = RouteId(2001 + u64::from(offset));
        harness.request(route).accept();
        harness.status_at(
            route,
            Some(EXPIRE_AT + SECOND * offset),
            Some(REFRESH_AT + SECOND * offset),
        );
    }
    assert_eq!(harness.client.verification.routes().len(), 64);
}

#[test]
fn retry_backoff_caps_at_five_minutes_and_honors_rate_limit() {
    let harness = Harness::new(&settings("2001"));
    let mut at = INITIAL;
    for delay in [1, 2, 4, 8, 16, 32, 64, 128, 256, 300, 300] {
        harness
            .request(LOOKUP_ROUTE)
            .reply
            .send(Err(Failure::Exchange))
            .unwrap();
        at += Duration::from_secs(delay);
        harness.status_at(LOOKUP_ROUTE, None, Some(at));
        harness.advance_to(at - Duration::from_millis(1));
        harness.no_request();
        harness.advance_to(at);
    }
    harness.request(LOOKUP_ROUTE).respond(
        429,
        r#"{"ok":false,"error_code":429,"parameters":{"retry_after":365}}"#,
    );
    at += Duration::from_secs(365);
    harness.status_at(LOOKUP_ROUTE, None, Some(at));
    harness.advance_to(at - SECOND);
    harness.no_request();
    harness.advance_to(at);
    harness.request(LOOKUP_ROUTE).accept();
    harness.status_at(LOOKUP_ROUTE, Some(at + EXPIRE_AT), Some(at + REFRESH_AT));
}

#[test]
fn initial_rejection_and_malformed_lookup_recover_without_updates() {
    for (status, body) in [(400, NOT_FOUND), (200, r#"{"ok":"not a boolean"}"#)] {
        let harness = Harness::new(&settings("2001"));
        harness.request(LOOKUP_ROUTE).respond(status, body);
        harness.status_at(LOOKUP_ROUTE, None, Some(RECHECK));
        assert!(harness.client.verification.routes().is_empty());
        harness.advance_to(RECHECK - SECOND);
        harness.no_request();
        harness.advance_to(RECHECK);
        harness.request(LOOKUP_ROUTE).accept();
        harness.status_at(
            LOOKUP_ROUTE,
            Some(RECHECK + EXPIRE_AT),
            Some(RECHECK + REFRESH_AT),
        );
    }
}

#[test]
fn transient_refresh_retains_ttl_and_unchanged_success_keeps_active_binding() {
    let harness = Harness::new(&settings("2001"));
    harness.verify();
    let operation = Arc::new(send_operation());
    assert!(harness.client.verification.bind(LOOKUP_ROUTE, &operation));
    let reader = operation.send_reader_operation();
    harness.advance_to(REFRESH_AT);
    harness
        .request(LOOKUP_ROUTE)
        .respond(503, r#"{"ok":false,"error_code":503}"#);
    let at = REFRESH_AT + SECOND;
    harness.status_at(LOOKUP_ROUTE, Some(EXPIRE_AT), Some(at));
    assert!(!operation.is_cancelled());
    harness.advance_to(at);
    harness.request(LOOKUP_ROUTE).accept();
    harness.status_at(LOOKUP_ROUTE, Some(at + EXPIRE_AT), Some(at + REFRESH_AT));
    assert!(
        harness
            .client
            .verification
            .is_bound(LOOKUP_ROUTE, &operation)
    );
    assert!(!reader.is_cancelled());
    let other = Harness::new(&settings("2001"));
    other.verify();
    assert!(!other.client.verification.is_bound(LOOKUP_ROUTE, &operation));
    assert!(!operation.is_cancelled());
}

#[test]
fn definitive_and_unusable_refresh_withdraw_proof_and_recheck() {
    for (status, body) in [
        (
            403,
            br#"{"ok":false,"error_code":403,"description":"Forbidden"}"#.to_vec(),
        ),
        (
            200,
            br#"{"ok":true,"result":{"id":2002,"type":"private"}}"#.to_vec(),
        ),
        (200, br#"{"ok":true,"result":{"type":"private"}}"#.to_vec()),
        (200, vec![b' '; MAX_RESPONSE_BYTES as usize + 1]),
    ] {
        let harness = Harness::new(&settings("2001"));
        harness.verify();
        let operation = Arc::new(send_operation());
        assert!(harness.client.verification.bind(LOOKUP_ROUTE, &operation));
        harness.advance_to(REFRESH_AT);
        harness.request(LOOKUP_ROUTE).respond(status, body);
        let recheck = REFRESH_AT + RECHECK;
        harness.status_at(LOOKUP_ROUTE, None, Some(recheck));
        assert!(operation.is_cancelled());
        harness.advance_to(recheck);
        harness.request(LOOKUP_ROUTE).accept();
        harness.status_at(
            LOOKUP_ROUTE,
            Some(recheck + EXPIRE_AT),
            Some(recheck + REFRESH_AT),
        );
        assert!(
            !harness
                .client
                .verification
                .is_bound(LOOKUP_ROUTE, &operation)
        );
    }
}

#[test]
fn shutdown_revokes_an_active_route_before_joining_lookup_and_discards_late_proof() {
    let harness = Harness::new(&settings("2001"));
    harness.verify();
    let operation = Arc::new(send_operation());
    assert!(harness.client.verification.bind(LOOKUP_ROUTE, &operation));
    harness.advance_to(REFRESH_AT);
    let stalled = harness.request(LOOKUP_ROUTE);
    let Harness {
        client, verifier, ..
    } = harness;
    let (done, joined) = mpsc::channel();
    let start = Instant::now();
    let shutdown = thread::spawn(move || {
        drop(verifier);
        done.send(()).unwrap();
    });
    let watchdog = start + WAIT;
    while !operation.is_cancelled() {
        assert!(Instant::now() < watchdog);
        thread::yield_now();
    }
    assert!(joined.try_recv().is_err());
    stalled.accept();
    joined.recv_timeout(GET_CHAT_TIMEOUT).unwrap();
    shutdown.join().unwrap();
    assert!(start.elapsed() < GET_CHAT_TIMEOUT);
    assert!(client.verification.routes().is_empty());
    assert!(DeliveryVerifier::start_inner(client, None, None).is_err());
}

#[test]
fn bot_block_requires_a_well_formed_exact_typed_rejection() {
    let explicit =
        r#"{"ok":false,"error_code":403,"description":"Forbidden: bot was blocked by the user"}"#;
    let malformed = r#"{"ok":false,"error_code":403,"description":"Forbidden: bot was blocked by the user","result":[]}"#;
    let generic =
        r#"{"ok":false,"error_code":403,"description":"Forbidden: private-content blocked"}"#;
    for (status, body, failure) in [
        (403, explicit, Failure::BotBlocked),
        (403, generic, Failure::Rejected),
        (403, malformed, Failure::InvalidResponse),
        (401, explicit, Failure::InvalidResponse),
    ] {
        let (client, _) = mock(move |_, _, _| Ok(response(status, body)));
        assert_lookup_error(&client, LOOKUP_ROUTE, Error::Terminal(failure));
    }
}
