use crate::api::model::AppState;
use shared::model::EventMessage;
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

/// A held slot ends when its time is up, without a signal.
const HELD_SLOT_CHECK: Duration = Duration::from_secs(1);

/// Sends an event whenever the slots in use of a provider account change.
pub fn exec_provider_usage_events(app_state: &Arc<AppState>, cancel: &CancellationToken) {
    let app_state = Arc::clone(app_state);
    let cancel = cancel.clone();
    tokio::spawn(async move {
        let mut published = HashMap::new();
        loop {
            for (name, slots) in app_state.active_provider.take_slot_changes(&mut published) {
                app_state.event_manager.send_event(EventMessage::ActiveProvider(name, slots));
            }
            tokio::select! {
                () = cancel.cancelled() => return,
                () = tokio::time::sleep(HELD_SLOT_CHECK) => {},
                () = app_state.active_provider.connection_usage_changed() => {}
            }
        }
    });
}
