//! HTTP API handlers split by endpoint area.

mod ai;
mod annotations;
mod channels;
mod errors;
mod events;
mod history;
mod json_response;
#[cfg(feature = "live-objects")]
pub(crate) mod live_objects;
mod presence_history;
mod system;
mod versioned_messages;

#[cfg(test)]
pub(crate) mod test_support;

pub use annotations::{channel_message_annotations, delete_annotation, publish_annotation};
pub use channels::{
    app_connections, channel, channel_users, channels, force_reconnect_user,
    revoke_capability_tokens, terminate_channel_connections, terminate_user_connections,
};
pub use errors::AppError;
pub use events::{batch_events, events};
pub use history::{
    channel_history, channel_history_purge, channel_history_reset, channel_history_state,
};
pub use presence_history::{
    channel_presence_history, channel_presence_history_reset, channel_presence_history_snapshot,
    channel_presence_history_state,
};
pub use sockudo_core::auth::EventQuery;
pub use system::{
    accept_traffic, app_health, fallback_404, live, metrics, operator_stats, ready, stats, up,
    usage,
};
pub use versioned_messages::{
    append_message, channel_message, channel_message_versions, delete_message, update_message,
};

#[cfg(test)]
pub use channels::ChannelQuery;
#[cfg(test)]
pub use history::HistoryQuery;
#[cfg(test)]
pub use versioned_messages::VersionMutationPath;
