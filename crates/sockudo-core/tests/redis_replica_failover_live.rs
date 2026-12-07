//! Live test for a standalone Redis endpoint that is demoted to a replica, as
//! after a failover that moves a DNS endpoint (for example a managed primary
//! endpoint) while client connections stay on the old primary.
//!
//! `#[ignore]`d like the other live Redis tests. It needs two disposable Redis
//! servers: the client connects to A, and the test turns A into a replica of B
//! (which replaces A's data with B's) and back. There are no defaults, so it
//! never touches a Redis that was not named explicitly. The tests share A, so
//! run them one at a time.
//!
//! ```bash
//! docker network create sockudo-failover
//! docker run -d --rm --name redis-a --network sockudo-failover -p 6390:6379 redis:7
//! docker run -d --rm --name redis-b --network sockudo-failover redis:7
//! # REPLICAOF is executed on A, so it names B as A reaches it.
//! SOCKUDO_FAILOVER_REDIS_URL=redis://127.0.0.1:6390 \
//!   SOCKUDO_FAILOVER_REPLICAOF="redis-b 6379" \
//!   cargo test -p sockudo-core --features redis --test redis_replica_failover_live -- \
//!   --ignored --test-threads=1
//! ```

#![cfg(feature = "redis")]

use std::time::{Duration, Instant};

use redis::AsyncCommands;
use redis::aio::ConnectionManager;
use sockudo_core::redis_client::{RedisClient, is_read_only};

const KEY: &str = "sockudo:failover-live";

fn required_env(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| panic!("set {name} to a disposable Redis server; see the module docs"))
}

async fn replicaof(url: &str, target: Option<(&str, &str)>) {
    let mut admin = redis::Client::open(url)
        .expect("admin client")
        .get_multiplexed_async_connection()
        .await
        .expect("admin connection");
    let (host, port) = target.unwrap_or(("NO", "ONE"));
    let _: () = redis::cmd("REPLICAOF")
        .arg(host)
        .arg(port)
        .query_async(&mut admin)
        .await
        .expect("REPLICAOF");
}

async fn client_id(connection: &mut ConnectionManager) -> i64 {
    redis::cmd("CLIENT")
        .arg("ID")
        .query_async(connection)
        .await
        .expect("CLIENT ID")
}

#[tokio::test]
#[ignore = "requires two disposable Redis servers; see the module docs"]
async fn standalone_client_leaves_an_endpoint_demoted_to_replica() {
    let url = required_env("SOCKUDO_FAILOVER_REDIS_URL");
    let replicaof_target = required_env("SOCKUDO_FAILOVER_REPLICAOF");
    let (peer_host, peer_port) = replicaof_target
        .split_once(' ')
        .expect("SOCKUDO_FAILOVER_REPLICAOF is \"<host> <port>\"");

    replicaof(&url, None).await;
    let client = RedisClient::connect(&url, None).await.expect("connect");
    let mut changes = client.master_changes();
    let mut connection = client
        .command_connection()
        .await
        .expect("command connection");
    let original_id = client_id(&mut connection).await;
    let _: () = connection
        .set(KEY, "before")
        .await
        .expect("write to the primary");

    // Failover: the endpoint the client uses now answers as a replica, and the
    // open connection is not dropped.
    replicaof(&url, Some((peer_host, peer_port))).await;
    let detected = tokio::time::timeout(Duration::from_secs(5), changes.changed()).await;
    let detected_at = Instant::now();
    changes.mark_seen();

    // The cached connection was replaced. The endpoint still points at the
    // replica, so the new connection reaches it again and writes keep failing.
    let mut rebuilt = client
        .command_connection()
        .await
        .expect("rebuilt connection");
    let rebuilt_id = client_id(&mut rebuilt).await;
    let write = rebuilt.set::<_, _, ()>(KEY, "replica").await;

    // Promote the endpoint again before asserting, so a failure leaves A writable.
    // The watch backs off for a second after a detection, so a notification after
    // the promotion can only be the recovery one if the promotion came well before.
    replicaof(&url, None).await;
    let fast_enough = detected_at.elapsed() < Duration::from_millis(500);
    let promoted = tokio::time::timeout(Duration::from_secs(5), changes.changed()).await;

    detected.expect("the client notices its connections reached a replica");
    assert!(
        fast_enough,
        "test took too long to tell the recovery notification from a replica retry"
    );
    assert_ne!(
        rebuilt_id, original_id,
        "the connection on the replica is replaced, not reused"
    );
    let error = write.expect_err("a replica rejects writes");
    assert!(is_read_only(&error), "unexpected error: {error}");
    promoted.expect("listeners resubscribe once the endpoint answers as a primary again");

    let mut recovered = client.command_connection().await.expect("connection");
    let _: () = recovered
        .set(KEY, "after")
        .await
        .expect("writes succeed once the endpoint is a primary again");
    let _: () = recovered.del(KEY).await.expect("cleanup");
}

#[tokio::test]
#[ignore = "requires two disposable Redis servers; see the module docs"]
async fn idle_client_sees_the_endpoint_answer_as_a_primary_again() {
    let url = required_env("SOCKUDO_FAILOVER_REDIS_URL");
    let replicaof_target = required_env("SOCKUDO_FAILOVER_REPLICAOF");
    let (peer_host, peer_port) = replicaof_target
        .split_once(' ')
        .expect("SOCKUDO_FAILOVER_REPLICAOF is \"<host> <port>\"");

    replicaof(&url, None).await;
    let client = RedisClient::connect(&url, None).await.expect("connect");
    let mut changes = client.master_changes();

    replicaof(&url, Some((peer_host, peer_port))).await;
    let detected = tokio::time::timeout(Duration::from_secs(5), changes.changed()).await;
    let detected_at = Instant::now();
    changes.mark_seen();

    // Nothing uses the client after the detection emptied its cache, like a node
    // that only listens on Pub/Sub. Promote within the watch's backoff, so the
    // only notification left is the one for the endpoint answering as a primary.
    replicaof(&url, None).await;
    let fast_enough = detected_at.elapsed() < Duration::from_millis(500);
    let promoted = tokio::time::timeout(Duration::from_secs(5), changes.changed()).await;

    detected.expect("the client notices its connections reached a replica");
    assert!(
        fast_enough,
        "test took too long to tell the recovery notification from a replica retry"
    );
    promoted.expect("an idle client still notices the endpoint answering as a primary");
}
