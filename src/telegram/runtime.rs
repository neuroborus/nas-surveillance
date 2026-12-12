//! Telegram composition for the checked archive lifecycle.

use super::{BotClient, DeliveryVerifier, Error, HostedDelivery};
use crate::{
    config::{BotToken, Settings},
    service::{
        Control, POLL,
        runtime::{BoundInterface, CheckedArchiveRuntime, RuntimeError, StartupCancellation},
    },
    storage::{MediaStorage, StoragePreflight},
};
use std::{
    sync::{Arc, Mutex},
    thread,
};

/// Shared client for callers that schedule hosted control themselves.
#[derive(Clone, Default)]
pub struct HostedClient(Arc<Mutex<Option<Arc<BotClient>>>>);

impl CheckedArchiveRuntime<HostedClient> {
    /// Start hosted delivery and verification. The caller schedules polling.
    pub fn start(
        settings: Settings,
        checked: StoragePreflight,
        token: BotToken,
    ) -> Result<Self, RuntimeError> {
        Self::start_hosted(settings, checked, token, StartupCancellation::default())
    }

    pub fn start_hosted(
        settings: Settings,
        checked: StoragePreflight,
        token: BotToken,
        startup: StartupCancellation,
    ) -> Result<Self, RuntimeError> {
        let hosted = HostedClient::default();
        Self::start_physical(
            settings,
            checked,
            startup,
            hosted.clone(),
            move |settings, _, store| {
                let client = BotClient::bind(&token, settings, store)?;
                Ok(hosted.bind(client, store))
            },
        )
    }

    /// The client becomes available after recovery enables hosted delivery.
    pub fn hosted_client(&self) -> Option<Arc<BotClient>> {
        let client = self.interface.0.lock().unwrap();
        if self.control().is_shutting_down() {
            return None;
        }
        client.clone()
    }
}

impl HostedClient {
    pub(crate) fn bind(self, client: BotClient, store: &MediaStorage) -> BoundInterface {
        let client = Arc::new(client);
        BoundInterface::default()
            .with_delivery(HostedDelivery::new(
                Arc::clone(&client),
                store.checked_transfer_spool(),
            ))
            .with_session(move |control: Control, delivery| {
                let delivery = delivery.ok_or(Error::NotStarted)?;
                let _verifier = DeliveryVerifier::start(Arc::clone(&client), delivery.clone())?;
                *self.0.lock().unwrap() = Some(client);
                while !control.is_shutting_down() {
                    thread::park_timeout(POLL);
                }
                self.0.lock().unwrap().take();
                // Keep bound proofs until the stopped scheduler has settled
                // receipts and joined its workers.
                while delivery.is_active() {
                    thread::park_timeout(POLL);
                }
                Ok(())
            })
    }
}
