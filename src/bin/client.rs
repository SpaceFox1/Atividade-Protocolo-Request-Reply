use request_reply::{RemoteRef, RequestReplyClient};
use std::io;
use std::net::SocketAddr;
use std::time::Duration;

fn main() -> io::Result<()> {
    let address: SocketAddr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:4000".to_string())
        .parse()
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
    let text = std::env::args()
        .nth(2)
        .unwrap_or_else(|| "Olá, servidor!".to_string());
    let client = RequestReplyClient::bind(
        "0.0.0.0:0".parse().expect("endereço local válido"),
        Duration::from_secs(1),
        3,
    )?;

    let result = client.do_operation(&RemoteRef::new(address), 1, text.as_bytes())?;
    println!("{}", String::from_utf8_lossy(&result));
    Ok(())
}
