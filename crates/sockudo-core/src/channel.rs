use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChannelType {
    Public,
    Private,
    Presence,
    PrivateEncrypted,
    Cache,
}

impl ChannelType {
    /// Classifies a channel by its access and protocol prefix.
    ///
    /// Authenticated cache channels (`private-cache-*`, `presence-cache-*`,
    /// `private-encrypted-cache-*`) classify by their auth/access type; use
    /// [`crate::utils::is_cache_channel`] to check whether a channel uses
    /// last-event caching.
    #[must_use]
    pub fn from_name(channel_name: &str) -> Self {
        if channel_name.starts_with("private-encrypted-") {
            Self::PrivateEncrypted
        } else if channel_name.starts_with("private-") {
            Self::Private
        } else if channel_name.starts_with("presence-") {
            Self::Presence
        } else if channel_name.starts_with("cache-") {
            Self::Cache
        } else {
            Self::Public
        }
    }

    #[must_use]
    pub fn requires_authentication(&self) -> bool {
        matches!(
            self,
            ChannelType::Private | ChannelType::Presence | ChannelType::PrivateEncrypted
        )
    }

    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            ChannelType::Public => "public",
            ChannelType::Private => "private",
            ChannelType::Presence => "presence",
            ChannelType::PrivateEncrypted => "private_encrypted",
            ChannelType::Cache => "cache",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PresenceMemberInfo {
    pub user_id: String,
    pub user_info: Option<sonic_rs::Value>,
}

#[cfg(test)]
mod tests {
    use super::ChannelType;

    #[test]
    fn channel_type_classification_preserves_auth_and_presence_over_cache() {
        let cases = [
            ("public-channel", ChannelType::Public, false, "public"),
            ("my-cache-1", ChannelType::Public, false, "public"),
            ("cache-prices", ChannelType::Cache, false, "cache"),
            ("private-room", ChannelType::Private, true, "private"),
            (
                "private-cache-secret",
                ChannelType::Private,
                true,
                "private",
            ),
            (
                "private-user-cache-1",
                ChannelType::Private,
                true,
                "private",
            ),
            ("presence-lobby", ChannelType::Presence, true, "presence"),
            (
                "presence-cache-lobby",
                ChannelType::Presence,
                true,
                "presence",
            ),
            (
                "presence-user-cache-1",
                ChannelType::Presence,
                true,
                "presence",
            ),
            (
                "private-encrypted-chat",
                ChannelType::PrivateEncrypted,
                true,
                "private_encrypted",
            ),
            (
                "private-encrypted-cache-secret",
                ChannelType::PrivateEncrypted,
                true,
                "private_encrypted",
            ),
            (
                "private-encrypted-user-cache-1",
                ChannelType::PrivateEncrypted,
                true,
                "private_encrypted",
            ),
        ];

        for (channel, expected_type, expected_auth, expected_label) in cases {
            let actual = ChannelType::from_name(channel);
            assert_eq!(actual, expected_type, "channel: {channel}");
            assert_eq!(
                actual.requires_authentication(),
                expected_auth,
                "requires_authentication for {channel}"
            );
            assert_eq!(actual.as_str(), expected_label, "as_str for {channel}");
        }
    }
}
