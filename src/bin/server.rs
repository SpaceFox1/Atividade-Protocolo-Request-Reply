use request_reply::RequestReplyServer;
use std::io;
use std::net::SocketAddr;

fn main() -> io::Result<()> {
    let address: SocketAddr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:4000".to_string())
        .parse()
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
    let mut server = RequestReplyServer::bind(address)?;
    println!("Servidor ouvindo em {}", server.local_addr());

    loop {
        let request = server.get_request()?;
        let reply = match request.operation_id {
            1 => String::from_utf8_lossy(&request.arguments)
                .to_uppercase()
                .into_bytes(),
            _ => format!("Operação desconhecida: {}", request.operation_id).into_bytes(),
        };
        server.send_reply(&request, &reply)?;
    }
}
