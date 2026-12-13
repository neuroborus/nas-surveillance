use std::{
    io::{self, Cursor, Read, Seek, SeekFrom},
    sync::{Arc, Mutex, Weak, mpsc},
    time::Instant,
};

use crate::{
    delivery::{
        AttemptId, CheckedDeliveryAdapter, DeliveryAdapter, DeliveryNotice, Dispatch,
        NoticeOutcome, Operation, PartRequest, PayloadError, PayloadIo, PreparedPart,
        PreparedReader, Receipt, SendOutcome, SourceReader, SourceSpan, TransferPartId,
    },
    orchestrator::RouteId,
};

use super::{EXPORT_LIMIT, POLL, ROUTE};

pub(super) struct Adapter {
    deadline: Instant,
    offers: mpsc::SyncSender<Offer>,
    bound: Mutex<Vec<Weak<Operation>>>,
}

impl Adapter {
    pub(super) fn new(deadline: Instant, offers: mpsc::SyncSender<Offer>) -> Self {
        Self {
            deadline,
            offers,
            bound: Mutex::default(),
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Identity {
    pub route: RouteId,
    pub part: TransferPartId,
    pub attempt: AttemptId,
}

impl Identity {
    pub(super) fn receipt(self) -> String {
        format!("synthetic-{}-{}", self.part, self.attempt)
    }
}

pub(super) struct Offer {
    pub identity: Identity,
    pub deadline: Instant,
    reply: mpsc::SyncSender<()>,
}

impl Offer {
    pub(super) fn accept(self) -> bool {
        Instant::now() < self.deadline && self.reply.try_send(()).is_ok()
    }
}

pub(super) struct Payload(Cursor<Vec<u8>>);

impl PayloadIo for Payload {
    fn read(&mut self, buf: &mut [u8], operation: &Operation) -> io::Result<usize> {
        operation.check()?;
        self.0.read(buf)
    }

    fn seek(&mut self, position: SeekFrom, operation: &Operation) -> io::Result<u64> {
        operation.check()?;
        self.0.seek(position)
    }
}

impl CheckedDeliveryAdapter for Adapter {
    fn verify_route(&self, route: RouteId) -> bool {
        route == ROUTE
    }

    fn bind_attempt(&self, route: RouteId, operation: &Arc<Operation>) -> bool {
        if !self.verify_route(route) || Instant::now() >= self.deadline {
            return false;
        }
        let mut bound = self.bound.lock().unwrap();
        bound.retain(|entry| entry.strong_count() > 0);
        bound.push(Arc::downgrade(operation));
        true
    }

    fn verify_attempt(&self, route: RouteId, operation: &Operation) -> bool {
        self.verify_route(route)
            && self
                .bound
                .lock()
                .unwrap()
                .iter()
                .any(|bound| std::ptr::eq(bound.as_ptr(), operation))
    }
}

impl DeliveryAdapter for Adapter {
    type Payload = Payload;

    fn prepare(
        &self,
        mut source: SourceReader<'_>,
        request: PartRequest,
        limit: u64,
        operation: &Operation,
    ) -> Result<PreparedPart<Self::Payload>, PayloadError> {
        let end = source.byte_len();
        if end == 0 || end > limit.min(EXPORT_LIMIT) {
            return Err(PayloadError::Size);
        }
        let source_span = SourceSpan { start: 0, end };
        match request {
            PartRequest::Describe {
                ordinal: 0,
                previous: None,
            } => {}
            PartRequest::Regenerate { part, expected }
                if part.job == source.job()
                    && part.ordinal == 0
                    && expected.source == source_span
                    && expected.last => {}
            _ => return Err(PayloadError::Changed),
        }
        let mut bytes = Vec::with_capacity(end as usize);
        let mut input = (&mut source).take(end);
        let mut buffer = [0; 16 * 1024];
        loop {
            if operation.is_cancelled() || Instant::now() >= self.deadline {
                return Err(PayloadError::Deadline);
            }
            let count = input.read(&mut buffer).map_err(|_| PayloadError::Io)?;
            if count == 0 {
                break;
            }
            bytes.extend_from_slice(&buffer[..count]);
        }
        if bytes.len() as u64 != end {
            return Err(PayloadError::Changed);
        }
        Ok(PreparedPart {
            source: source_span,
            last: true,
            payload: Payload(Cursor::new(bytes)),
        })
    }

    fn send(
        &self,
        dispatch: &mut Dispatch<PreparedReader<Payload>>,
        operation: &Operation,
    ) -> SendOutcome {
        let identity = Identity {
            route: dispatch.route(),
            part: dispatch.part(),
            attempt: dispatch.attempt(),
        };
        let deadline = self
            .deadline
            .min(operation.deadline())
            .min(dispatch.deadline());
        let mut bytes = 0;
        let mut buffer = [0; 16 * 1024];
        while !operation.is_cancelled() && Instant::now() < deadline {
            match dispatch.read(&mut buffer) {
                Ok(0) => break,
                Ok(count) => bytes += count as u64,
                Err(_) => return SendOutcome::NotStarted,
            }
        }
        if bytes != dispatch.byte_len() {
            return SendOutcome::NotStarted;
        }
        let (reply, accepted) = mpsc::sync_channel(1);
        if !self.verify_attempt(identity.route, operation)
            || operation.is_cancelled()
            || Instant::now() >= deadline
            || self
                .offers
                .try_send(Offer {
                    identity,
                    deadline,
                    reply,
                })
                .is_err()
        {
            return SendOutcome::NotStarted;
        }
        while !operation.is_cancelled() && Instant::now() < deadline {
            match accepted
                .recv_timeout(POLL.min(deadline.saturating_duration_since(Instant::now())))
            {
                Ok(()) if Instant::now() < deadline && !operation.is_cancelled() => {
                    return SendOutcome::Accepted(
                        Receipt::new(identity.receipt()).expect("bounded receipt"),
                    );
                }
                Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => break,
                Err(mpsc::RecvTimeoutError::Timeout) => {}
            }
        }
        SendOutcome::NotStarted
    }

    fn notify(&self, notice: DeliveryNotice, operation: &Operation) -> NoticeOutcome {
        if self.verify_attempt(notice.route, operation)
            && !operation.is_cancelled()
            && Instant::now() < self.deadline
        {
            NoticeOutcome::Delivered
        } else {
            NoticeOutcome::Retry
        }
    }
}
