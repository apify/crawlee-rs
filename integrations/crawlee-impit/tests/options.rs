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

/// Values that are not ASCII are sent, and those of a repeated name are joined, as fetch's
/// `Headers` joins them: impit sends one value per name.
#[tokio::test]
async fn non_ascii_and_repeated_headers_are_sent() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(capture_request(listener));

    let mut request = HttpRequest::get(Url::parse(&format!("http://{addr}/")).unwrap());
    let value = |bytes: &[u8]| http::HeaderValue::from_bytes(bytes).unwrap();
    request.headers.insert("cookie", value("a=é".as_bytes()));
    request.headers.insert("x-latin1", value(b"\xFC"));
    request.headers.append("x-repeated", value(b"1"));
    request.headers.append("x-repeated", value(b"2"));
    ImpitTransport::new().fetch(request, &TransportOptions::default()).await.unwrap();

    let (head, _) = server.await.unwrap();
    assert!(head.contains("cookie: a=é\r\n"), "{head}");
    assert!(head.contains("x-latin1: ü\r\n"), "{head}");
    assert!(head.contains("x-repeated: 1, 2\r\n"), "{head}");
}

/// The error of a body that breaks off says why.
#[tokio::test]
async fn body_errors_include_their_cause() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let _ = socket.read(&mut [0u8; 4096]).await.unwrap();
        socket.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 50\r\n\r\nok").await.unwrap();
    });
    let request = HttpRequest::get(Url::parse(&format!("http://{addr}/")).unwrap());
    let response = ImpitTransport::new().fetch(request, &TransportOptions::default()).await.unwrap();
    let error = response.bytes().await.unwrap_err().to_string();
    assert!(error.contains("end of file before message length reached"), "{error}");
}
