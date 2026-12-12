use std::sync::{Arc, Mutex, Weak};

use crate::orchestrator::RouteId;

pub(crate) type PolicyObserver = dyn Fn(&[RouteId]) + Send + Sync;

#[derive(Clone)]
pub(crate) struct DeliveryRoutePolicy(Arc<Mutex<State>>);

struct State {
    routes: Vec<RouteId>,
    verification: Option<Weak<PolicyObserver>>,
    notices: Option<Weak<PolicyObserver>>,
}

impl DeliveryRoutePolicy {
    pub(crate) fn new(routes: &[RouteId]) -> Self {
        Self(Arc::new(Mutex::new(State {
            routes: routes.to_vec(),
            verification: None,
            notices: None,
        })))
    }

    pub(crate) fn allows(&self, route: RouteId) -> bool {
        self.0.lock().unwrap().routes.contains(&route)
    }

    pub(crate) fn observe_verification(&self, observer: &Arc<PolicyObserver>) -> bool {
        self.observe(observer, |state| &mut state.verification)
    }

    pub(crate) fn observe_notices(&self, observer: &Arc<PolicyObserver>) -> bool {
        self.observe(observer, |state| &mut state.notices)
    }

    /// The observer runs under the publication lock and only updates local
    /// state. Attach and initial publication are one operation.
    fn observe(
        &self,
        observer: &Arc<PolicyObserver>,
        slot: impl FnOnce(&mut State) -> &mut Option<Weak<PolicyObserver>>,
    ) -> bool {
        let mut state = self.0.lock().unwrap();
        let routes = state.routes.clone();
        let slot = slot(&mut state);
        if slot.as_ref().and_then(Weak::upgrade).is_some() {
            return false;
        }
        observer(&routes);
        *slot = Some(Arc::downgrade(observer));
        true
    }

    pub(super) fn publish(&self, routes: &[RouteId]) {
        let mut state = self.0.lock().unwrap();
        if state.routes != routes {
            state.routes = routes.to_vec();
            for observer in [&state.verification, &state.notices]
                .into_iter()
                .filter_map(|slot| slot.as_ref().and_then(Weak::upgrade))
            {
                observer(routes);
            }
        }
    }
}
