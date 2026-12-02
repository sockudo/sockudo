use std::time::Duration;

use laravel::config::broadcasting::Reverb;
use laravel::config::{Config, Env};
use laravel::container::Registrar;
use laravel::foundation::ServiceProvider;

use crate::{Sockudo, SockudoConfig};

/// The name of the broadcast connection the provider adds.
pub const CONNECTION: &str = "sockudo";

/// Registers the `sockudo` broadcast connection, the [`SockudoConfig`] section, and the
/// [`Sockudo`] service.
#[derive(Clone, Copy, Debug, Default)]
pub struct SockudoServiceProvider;

impl ServiceProvider for SockudoServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        let sockudo = SockudoConfig::from_env(env);

        // Laravel Rust's Reverb transport is a Pusher-compatible HTTP API client, which is
        // exactly Sockudo's publish API. Reusing it keeps the framework's queueing, retries,
        // `to_others`, and channel authorization routes.
        config
            .broadcasting
            .add_connection(CONNECTION, broadcast_connection(&sockudo));
        config.set(sockudo);
    }

    fn register(&self, app: &mut Registrar) {
        app.singleton(async |app| {
            let config = app.config().section::<SockudoConfig>().clone();

            Ok(Sockudo::new(config)?)
        });
    }
}

/// The Laravel Rust broadcast connection that publishes to Sockudo.
pub fn broadcast_connection(config: &SockudoConfig) -> Reverb {
    let mut connection =
        Reverb::new(&config.app_id, &config.key, &config.secret).endpoint(config.endpoint());
    connection.timeout = Duration::from_secs(config.timeout_seconds.max(1)).into();

    connection
}
