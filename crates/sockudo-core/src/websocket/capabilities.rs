use crate::utils::wildcard_pattern_matches;
use serde::{Deserialize, Serialize};
use sonic_rs::Value;

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct UserInfo {
    pub id: String,
    pub watchlist: Option<Vec<String>>,
    pub info: Option<Value>,
    pub capabilities: Option<ConnectionCapabilities>,
    pub meta: Option<Value>,
}

#[derive(Debug, Serialize, Deserialize, Clone, Default, PartialEq, Eq)]
#[serde(default)]
pub struct ConnectionCapabilities {
    pub subscribe: Option<Vec<String>>,
    pub publish: Option<Vec<String>>,
    pub history: Option<Vec<String>>,
    pub presence: Option<Vec<String>>,
    #[serde(rename = "annotation-subscribe", alias = "annotation_subscribe")]
    pub annotation_subscribe: Option<Vec<String>>,
    #[serde(rename = "annotation-publish", alias = "annotation_publish")]
    pub annotation_publish: Option<Vec<String>>,
    #[serde(rename = "annotation-delete-own", alias = "annotation_delete_own")]
    pub annotation_delete_own: Option<Vec<String>>,
    #[serde(rename = "annotation-delete-any", alias = "annotation_delete_any")]
    pub annotation_delete_any: Option<Vec<String>>,
    #[serde(rename = "object-subscribe", alias = "object_subscribe")]
    pub object_subscribe: Option<Vec<String>>,
    #[serde(rename = "object-publish", alias = "object_publish")]
    pub object_publish: Option<Vec<String>>,
    #[serde(
        rename = "channel-metadata",
        alias = "channel_metadata",
        skip_serializing_if = "Option::is_none"
    )]
    pub channel_metadata: Option<Vec<String>>,
    pub message_update_own: Option<Vec<String>>,
    pub message_update_any: Option<Vec<String>>,
    pub message_delete_own: Option<Vec<String>>,
    pub message_delete_any: Option<Vec<String>>,
    pub message_append_own: Option<Vec<String>>,
    pub message_append_any: Option<Vec<String>>,
    #[serde(rename = "push-admin", alias = "push_admin")]
    pub push_admin: Option<Vec<String>>,
    #[serde(rename = "push-subscribe", alias = "push_subscribe")]
    pub push_subscribe: Option<Vec<String>>,
}

impl ConnectionCapabilities {
    pub fn matches_any(patterns: &[String], channel: &str) -> bool {
        patterns.iter().any(|pattern| {
            pattern == "*" || pattern == channel || wildcard_pattern_matches(channel, pattern)
        })
    }

    pub fn allows_subscribe(&self, channel: &str) -> bool {
        if channel.starts_with("presence-")
            && let Some(patterns) = self.presence.as_deref()
        {
            return Self::matches_any(patterns, channel);
        }

        self.subscribe
            .as_deref()
            .is_none_or(|patterns| Self::matches_any(patterns, channel))
    }

    pub fn allows_publish(&self, channel: &str) -> bool {
        self.publish
            .as_deref()
            .is_none_or(|patterns| Self::matches_any(patterns, channel))
    }

    pub fn allows_history(&self, channel: &str) -> bool {
        self.history
            .as_deref()
            .is_none_or(|patterns| Self::matches_any(patterns, channel))
    }

    pub fn allows_annotation_subscribe(&self, channel: &str) -> bool {
        self.annotation_subscribe
            .as_deref()
            .is_some_and(|patterns| Self::matches_any(patterns, channel))
    }

    pub fn allows_annotation_publish(&self, channel: &str) -> bool {
        self.annotation_publish
            .as_deref()
            .is_some_and(|patterns| Self::matches_any(patterns, channel))
    }

    pub fn allows_annotation_delete_own(&self, channel: &str) -> bool {
        self.annotation_delete_own
            .as_deref()
            .is_some_and(|patterns| Self::matches_any(patterns, channel))
    }

    pub fn allows_annotation_delete_any(&self, channel: &str) -> bool {
        self.annotation_delete_any
            .as_deref()
            .is_some_and(|patterns| Self::matches_any(patterns, channel))
    }

    pub fn allows_object_subscribe(&self, channel: &str) -> bool {
        self.object_subscribe
            .as_deref()
            .is_some_and(|patterns| Self::matches_any(patterns, channel))
    }

    pub fn allows_object_publish(&self, channel: &str) -> bool {
        self.object_publish
            .as_deref()
            .is_some_and(|patterns| Self::matches_any(patterns, channel))
    }

    /// Returns whether this capability set explicitly grants channel metadata
    /// subscriptions for `channel`.
    #[must_use]
    pub fn allows_channel_metadata(&self, channel: &str) -> bool {
        self.channel_metadata
            .as_deref()
            .is_some_and(|patterns| Self::matches_any(patterns, channel))
    }

    pub fn allows_push_admin(&self, channel: &str) -> bool {
        self.push_admin
            .as_deref()
            .is_some_and(|patterns| Self::matches_any(patterns, channel))
    }

    pub fn allows_push_subscribe(&self, channel: &str) -> bool {
        self.push_subscribe
            .as_deref()
            .is_some_and(|patterns| Self::matches_any(patterns, channel))
    }

    pub fn allows_message_mutation_own(
        &self,
        kind: crate::versioned_message_auth::MutationKind,
        channel: &str,
    ) -> bool {
        self.mutation_patterns(kind, false)
            .is_some_and(|patterns| Self::matches_any(patterns, channel))
    }

    pub fn allows_message_mutation_any(
        &self,
        kind: crate::versioned_message_auth::MutationKind,
        channel: &str,
    ) -> bool {
        self.mutation_patterns(kind, true)
            .is_some_and(|patterns| Self::matches_any(patterns, channel))
    }

    fn mutation_patterns(
        &self,
        kind: crate::versioned_message_auth::MutationKind,
        any_scope: bool,
    ) -> Option<&[String]> {
        match (kind, any_scope) {
            (crate::versioned_message_auth::MutationKind::Update, false) => {
                self.message_update_own.as_deref()
            }
            (crate::versioned_message_auth::MutationKind::Update, true) => {
                self.message_update_any.as_deref()
            }
            (crate::versioned_message_auth::MutationKind::Delete, false) => {
                self.message_delete_own.as_deref()
            }
            (crate::versioned_message_auth::MutationKind::Delete, true) => {
                self.message_delete_any.as_deref()
            }
            (crate::versioned_message_auth::MutationKind::Append, false) => {
                self.message_append_own.as_deref()
            }
            (crate::versioned_message_auth::MutationKind::Append, true) => {
                self.message_append_any.as_deref()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn push_capabilities_are_explicit_and_channel_scoped() {
        let capabilities = ConnectionCapabilities {
            push_admin: Some(vec!["pushenabled:admin:*".to_string()]),
            push_subscribe: Some(vec!["pushenabled:*".to_string()]),
            ..Default::default()
        };

        assert!(capabilities.allows_push_admin("pushenabled:admin:ops"));
        assert!(!capabilities.allows_push_admin("pushenabled:client"));
        assert!(capabilities.allows_push_subscribe("pushenabled:client"));
        assert!(!capabilities.allows_push_subscribe("private:client"));
    }

    #[test]
    fn object_capabilities_are_explicit_and_channel_scoped() {
        let capabilities = ConnectionCapabilities {
            object_subscribe: Some(vec!["objects:*".to_string()]),
            object_publish: Some(vec!["objects:editable".to_string()]),
            ..Default::default()
        };

        assert!(capabilities.allows_object_subscribe("objects:read-only"));
        assert!(!capabilities.allows_object_subscribe("chat:room"));
        assert!(capabilities.allows_object_publish("objects:editable"));
        assert!(!capabilities.allows_object_publish("objects:read-only"));
    }

    #[test]
    fn channel_metadata_capability_is_explicit_and_supports_both_spellings() {
        let default_caps = ConnectionCapabilities::default();
        assert!(!default_caps.allows_channel_metadata("chat:room"));

        let hyphenated: ConnectionCapabilities =
            sonic_rs::from_str(r#"{"channel-metadata":["chat:*"]}"#).unwrap();
        assert!(hyphenated.allows_channel_metadata("chat:room"));
        assert!(!hyphenated.allows_channel_metadata("news:room"));

        let underscored: ConnectionCapabilities =
            sonic_rs::from_str(r#"{"channel_metadata":["news:*"]}"#).unwrap();
        assert!(underscored.allows_channel_metadata("news:room"));
        assert!(!underscored.allows_channel_metadata("chat:room"));
    }
}
