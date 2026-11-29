//! The options of impit's client: default headers and the local address, seen by a local server.

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use crawlee::Url;
use crawlee::http_client::{HttpRequest, Transport, TransportOptions};
use crawlee_impit::ImpitTransport;

/// Answers one plain-HTTP request and returns its head and the client's address.
async fn capture_request(listener: TcpListener) -> (String, std::net::SocketAddr) {
    let (mut socket, peer) = listener.accept().await.unwrap();
    let mut head = Vec::new();
    let mut buffer = [0u8; 4096];
    while !head.windows(4).any(|window| window == b"\r\n\r\n") {
        let read = socket.read(&mut buffer).await.unwrap();
        if read == 0 {
            break;
        }
        head.extend_from_slice(&buffer[..read]);
    }
    socket.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok").await.unwrap();
    (String::from_utf8_lossy(&head).to_lowercase(), peer)
}

#[tokio::test]
async fn default_headers_and_the_local_address_are_used() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(capture_request(listener));

    let transport = ImpitTransport::new()
        .with_headers([("x-default", "from-transport"), ("x-overridden", "from-transport")])
        .with_local_address("127.0.0.1")
        .unwrap();
    let mut request = HttpRequest::get(Url::parse(&format!("http://{addr}/")).unwrap());
    request.headers.insert("x-overridden", "from-request".parse().unwrap());
    let response = transport.fetch(request, &TransportOptions::default()).await.unwrap();
    assert_eq!(response.status.as_u16(), 200);

    let (head, peer) = server.await.unwrap();
    assert!(head.contains("x-default: from-transport"), "{head}");
    assert!(head.contains("x-overridden: from-request"), "{head}");
    assert!(!head.contains("x-overridden: from-transport"), "{head}");
    assert_eq!(peer.ip().to_string(), "127.0.0.1");
}

#[test]
fn an_invalid_local_address_is_an_error() {
    assert!(ImpitTransport::new().with_local_address("not an address").is_err());
}
