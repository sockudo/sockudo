#[cfg(feature = "solace")]
pub use inner::*;

#[cfg(feature = "solace")]
mod inner {
    use crate::horizontal_adapter_base::HorizontalAdapterBase;
    use crate::transports::SolaceTransport;
    use sockudo_core::error::Result;
    pub(crate) use sockudo_core::options::SolaceAdapterConfig;

    /// Solace PubSub+ adapter for horizontal scaling over MQTT 5 (TCP, TLS, WebSocket, or
    /// secure WebSocket).
    pub type SolaceAdapter = HorizontalAdapterBase<SolaceTransport>;

    impl SolaceAdapter {
        pub async fn with_host(host: impl Into<String>) -> Result<Self> {
            let config = SolaceAdapterConfig {
                host: host.into(),
                ..Default::default()
            };
            HorizontalAdapterBase::new(config).await
        }
    }
}
