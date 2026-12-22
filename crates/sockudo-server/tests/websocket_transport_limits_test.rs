use axum::Router;
use axum::extract::State;
use axum::response::IntoResponse;
use axum::routing::get;
use sockudo_core::options::WebSocketConfig;
use sockudo_ws::axum_integration::WebSocketUpgrade;
use sockudo_ws::{Error as WebSocketError, Message};
use std::net::SocketAddr;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::timeout;

const IO_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Clone)]
struct LimitTestState {
    websocket: WebSocketConfig,
    events: mpsc::UnboundedSender<ServerEvent>,
}

#[derive(Debug, PartialEq, Eq)]
enum ServerEvent {
    TextBytes(usize),
    FrameTooLarge,
    MessageTooLarge,
    UnexpectedError(String),
}

struct TestServer {
    address: SocketAddr,
    task: JoinHandle<()>,
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn limit_handler(
    State(state): State<LimitTestState>,
    upgrade: WebSocketUpgrade,
) -> impl IntoResponse {
    let ws_config = state
        .websocket
        .to_sockudo_ws_config_with_native_heartbeat(120, false);

    upgrade
        .config(ws_config)
        .on_upgrade(move |socket| async move {
            let (mut reader, _writer) = socket.split();
            while let Some(result) = reader.next().await {
                let event = match result {
                    Ok(Message::Text(bytes)) => ServerEvent::TextBytes(bytes.len()),
                    Err(WebSocketError::FrameTooLarge) => ServerEvent::FrameTooLarge,
                    Err(WebSocketError::MessageTooLarge) => ServerEvent::MessageTooLarge,
                    Err(error) => ServerEvent::UnexpectedError(error.to_string()),
                    Ok(_) => continue,
                };
                let terminal = matches!(
                    event,
                    ServerEvent::FrameTooLarge
                        | ServerEvent::MessageTooLarge
                        | ServerEvent::UnexpectedError(_)
                );
                if state.events.send(event).is_err() || terminal {
                    break;
                }
            }
        })
}

async fn spawn_test_server(
    websocket: WebSocketConfig,
) -> (TestServer, mpsc::UnboundedReceiver<ServerEvent>) {
    let (events, event_receiver) = mpsc::unbounded_channel();
    let state = LimitTestState { websocket, events };
    let app = Router::new()
        .route("/app/test", get(limit_handler))
        .with_state(state);
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("test server should bind");
    let address = listener
        .local_addr()
        .expect("test server should have a local address");
    let task = tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("test server should run");
    });

    (TestServer { address, task }, event_receiver)
}

async fn connect_raw_websocket(address: SocketAddr) -> TcpStream {
    let mut stream = TcpStream::connect(address)
        .await
        .expect("test client should connect");
    let request = format!(
        "GET /app/test?protocol=2 HTTP/1.1\r\n\
         Host: {address}\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Version: 13\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
         \r\n"
    );
    stream
        .write_all(request.as_bytes())
        .await
        .expect("WebSocket handshake should be written");
    stream
        .flush()
        .await
        .expect("WebSocket handshake should be flushed");

    let response = timeout(IO_TIMEOUT, async {
        let mut response = Vec::new();
        let mut byte = [0_u8; 1];
        while !response.ends_with(b"\r\n\r\n") {
            stream
                .read_exact(&mut byte)
                .await
                .expect("WebSocket handshake response should be readable");
            response.push(byte[0]);
        }
        response
    })
    .await
    .expect("timed out waiting for WebSocket handshake");
    let response = String::from_utf8(response).expect("handshake response should be UTF-8");
    assert!(
        response.starts_with("HTTP/1.1 101"),
        "expected switching protocols response, got: {response}"
    );

    stream
}

async fn send_masked_frame(stream: &mut TcpStream, fin: bool, opcode: u8, payload: &[u8]) {
    let mask = [0x12, 0x34, 0x56, 0x78];
    let mut frame = Vec::with_capacity(14 + payload.len());
    frame.push((if fin { 0x80 } else { 0x00 }) | (opcode & 0x0f));

    if payload.len() <= 125 {
        frame.push(0x80 | payload.len() as u8);
    } else if payload.len() <= u16::MAX as usize {
        frame.push(0x80 | 126);
        frame.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    } else {
        frame.push(0x80 | 127);
        frame.extend_from_slice(&(payload.len() as u64).to_be_bytes());
    }

    frame.extend_from_slice(&mask);
    frame.extend(
        payload
            .iter()
            .enumerate()
            .map(|(index, byte)| byte ^ mask[index % mask.len()]),
    );

    stream
        .write_all(&frame)
        .await
        .expect("masked WebSocket frame should be written");
    stream
        .flush()
        .await
        .expect("masked WebSocket frame should be flushed");
}

async fn next_server_event(events: &mut mpsc::UnboundedReceiver<ServerEvent>) -> ServerEvent {
    timeout(IO_TIMEOUT, events.recv())
        .await
        .expect("timed out waiting for server event")
        .expect("server event channel closed")
}

#[tokio::test]
async fn default_transport_limits_accept_128kib_and_reject_oversized_frame() {
    let (server, mut events) = spawn_test_server(WebSocketConfig::default()).await;
    let mut client = connect_raw_websocket(server.address).await;

    let allowed_payload = vec![b'a'; 128 * 1024];
    send_masked_frame(&mut client, true, 0x01, &allowed_payload).await;
    assert_eq!(
        next_server_event(&mut events).await,
        ServerEvent::TextBytes(allowed_payload.len()),
        "128 KiB payload within the 256 KiB default must be accepted"
    );

    let oversized_payload = vec![b'b'; WebSocketConfig::DEFAULT_MAX_FRAME_SIZE + 1];
    send_masked_frame(&mut client, true, 0x01, &oversized_payload).await;
    assert!(
        matches!(
            next_server_event(&mut events).await,
            ServerEvent::FrameTooLarge | ServerEvent::MessageTooLarge
        ),
        "single frame above the default 256 KiB limit must be rejected at the transport layer"
    );
}

#[tokio::test]
async fn fragmented_message_exceeding_max_message_size_is_rejected() {
    let websocket = WebSocketConfig {
        max_frame_size: 32 * 1024,
        max_message_size: 48 * 1024,
        ..WebSocketConfig::default()
    };
    let (server, mut events) = spawn_test_server(websocket).await;
    let mut client = connect_raw_websocket(server.address).await;

    let first_fragment = vec![b'a'; 32 * 1024];
    let second_fragment = vec![b'b'; 20 * 1024];
    send_masked_frame(&mut client, false, 0x01, &first_fragment).await;
    send_masked_frame(&mut client, true, 0x00, &second_fragment).await;

    assert_eq!(
        next_server_event(&mut events).await,
        ServerEvent::MessageTooLarge,
        "reassembled fragments exceeding max_message_size must be rejected"
    );
}

#[tokio::test]
async fn single_frame_exceeding_max_frame_size_is_rejected_with_frame_too_large() {
    let websocket = WebSocketConfig {
        max_frame_size: 32 * 1024,
        max_message_size: 128 * 1024,
        ..WebSocketConfig::default()
    };
    let (server, mut events) = spawn_test_server(websocket).await;
    let mut client = connect_raw_websocket(server.address).await;

    let oversized_frame = vec![b'c'; 48 * 1024];
    send_masked_frame(&mut client, true, 0x01, &oversized_frame).await;

    assert_eq!(
        next_server_event(&mut events).await,
        ServerEvent::FrameTooLarge,
        "single frame between max_frame_size and max_message_size must fail with FrameTooLarge"
    );
}
