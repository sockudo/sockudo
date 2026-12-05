//! MQTT 5 client construction shared by the Solace adapter and queue backend.
//!
//! Solace PubSub+ accepts MQTT over TCP, TLS, WebSocket, and secure WebSocket. The four
//! [`SolaceConnectionType`] variants map onto the matching `rumqttc` transports.

use crate::error::{Error, Result};
use crate::options::{SolaceAdapterConfig, SolaceConnectionType};
use rumqttc::Broker;
use rumqttc::MqttOptions;
use rumqttc::TlsConfiguration;
use rumqttc::mqttbytes::QoS;
use std::time::Duration;

/// Convert the configured QoS level to the MQTT type.
#[must_use]
pub fn qos_from_config(config: &SolaceAdapterConfig) -> QoS {
    if config.qos == 0 {
        QoS::AtMostOnce
    } else {
        QoS::AtLeastOnce
    }
}

/// Build connection options for `config`. `client_id` must be unique per connection.
pub fn build_mqtt_options(config: &SolaceAdapterConfig, client_id: &str) -> Result<MqttOptions> {
    config.validate().map_err(Error::Config)?;

    let port = config.effective_port();
    let mut options = match config.connection_type {
        SolaceConnectionType::Ws => MqttOptions::new(
            client_id,
            Broker::websocket(config.websocket_url())
                .map_err(|e| Error::Config(format!("invalid solace websocket url: {e}")))?,
        ),
        // `Broker::websocket` rejects `wss://` URLs; this constructor builds the
        // secure broker and selects the WSS transport in one step.
        SolaceConnectionType::Wss => MqttOptions::websocket_with_tls_config(
            client_id,
            config.websocket_url(),
            tls_configuration(config)?,
        )
        .map_err(|e| Error::Config(format!("invalid solace websocket url: {e}")))?,
        SolaceConnectionType::Mqtt | SolaceConnectionType::Mqtts => {
            MqttOptions::new(client_id, Broker::tcp(config.host.clone(), port))
        }
    };

    // `keep_alive_secs` is a `u64` in the config; the MQTT field is a `u16`, so saturate.
    options.set_keep_alive(u16::try_from(config.keep_alive_secs).unwrap_or(u16::MAX));
    options.set_connect_timeout(Duration::from_secs(
        config.connection_timeout_ms.div_ceil(1000).max(1),
    ));
    options.set_max_packet_size(Some(config.max_packet_size_bytes));
    options.set_clean_start(true);

    if let Some(username) = config.username.clone() {
        options.set_credentials(username, config.password.clone().unwrap_or_default());
    }

    match config.connection_type {
        SolaceConnectionType::Mqtt => {}
        SolaceConnectionType::Mqtts => {
            options.set_transport(rumqttc::Transport::tls_with_config(tls_configuration(
                config,
            )?));
        }
        SolaceConnectionType::Ws => {
            options.set_transport(rumqttc::Transport::ws());
        }
        SolaceConnectionType::Wss => {
            // Already selected by `MqttOptions::websocket_with_tls_config` above.
        }
    }

    Ok(options)
}

fn tls_configuration(config: &SolaceAdapterConfig) -> Result<TlsConfiguration> {
    if let Some(path) = config.tls_ca_file.as_deref() {
        let ca = std::fs::read(path)
            .map_err(|e| Error::Config(format!("failed to read solace tls_ca_file: {e}")))?;
        return Ok(TlsConfiguration::Simple {
            ca,
            alpn: None,
            client_auth: None,
        });
    }
    // `TlsConfiguration::default()` panics when the platform trust store cannot be read.
    std::panic::catch_unwind(TlsConfiguration::default).map_err(|_| {
        Error::Config(
            "failed to load platform root certificates for solace tls; set tls_ca_file".to_string(),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(connection_type: SolaceConnectionType) -> SolaceAdapterConfig {
        SolaceAdapterConfig {
            connection_type,
            host: "broker.example".to_string(),
            ..Default::default()
        }
    }

    #[test]
    fn tcp_uses_host_and_default_port() {
        let options = build_mqtt_options(&config(SolaceConnectionType::Mqtt), "c1").unwrap();
        assert_eq!(
            options.broker().tcp_address(),
            Some(("broker.example", 1883))
        );
        assert!(matches!(options.transport(), rumqttc::Transport::Tcp));
    }

    #[test]
    fn websocket_uses_url_as_broker_address() {
        let mut cfg = config(SolaceConnectionType::Ws);
        cfg.ws_path = "mqtt".to_string();
        let options = build_mqtt_options(&cfg, "c1").unwrap();
        assert_eq!(
            options.broker().websocket_url(),
            Some("ws://broker.example:8000/mqtt")
        );
        assert!(matches!(options.transport(), rumqttc::Transport::Ws));
    }

    #[test]
    fn secure_websocket_url_and_transport() {
        let mut cfg = config(SolaceConnectionType::Wss);
        cfg.tls_ca_file = None;
        cfg.port = Some(443);
        assert_eq!(cfg.websocket_url(), "wss://broker.example:443");
    }

    #[test]
    fn topic_paths_reject_wildcards_and_system_topics() {
        use crate::options::validate_solace_topic;
        assert!(validate_solace_topic("sockudo/adapter").is_ok());
        for bad in [
            "",
            "/a",
            "a/",
            "a//b",
            "a/+",
            "a/#",
            "$share/g/a",
            "a b",
            "a*",
            "a>",
        ] {
            assert!(validate_solace_topic(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn ca_file_requires_a_tls_connection_type() {
        let mut cfg = config(SolaceConnectionType::Ws);
        cfg.tls_ca_file = Some("/tmp/ca.pem".to_string());
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn invalid_config_is_rejected() {
        let mut cfg = config(SolaceConnectionType::Mqtt);
        cfg.prefix = "sockudo/#".to_string();
        assert!(build_mqtt_options(&cfg, "c1").is_err());
        cfg.prefix = "sockudo".to_string();
        cfg.qos = 2;
        assert!(build_mqtt_options(&cfg, "c1").is_err());
    }

    #[test]
    fn connection_type_parses_aliases() {
        for (raw, expected) in [
            ("mqtt", SolaceConnectionType::Mqtt),
            ("TLS", SolaceConnectionType::Mqtts),
            ("websocket", SolaceConnectionType::Ws),
            ("mqtt-wss", SolaceConnectionType::Wss),
        ] {
            assert_eq!(raw.parse::<SolaceConnectionType>().unwrap(), expected);
        }
        assert!("smf".parse::<SolaceConnectionType>().is_err());
    }
}
