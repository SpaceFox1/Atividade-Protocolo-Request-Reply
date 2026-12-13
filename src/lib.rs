//! Implementação UDP do protocolo de requisição-resposta descrito na seção 5.2.
//!
//! O cliente bloqueia até receber uma resposta válida ou esgotar as tentativas.
//! Cada chamada tem um identificador; o servidor usa esse identificador para
//! reconhecer retransmissões e reenviar a última resposta sem repetir a operação.

use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

const REQUEST: u8 = 0;
const REPLY: u8 = 1;
const MAX_DATAGRAM_SIZE: usize = 65_507;
const MAX_IPV4_HEADER_SIZE: usize = 1 + 8 + 1 + 4 + 2 + 4 + 4;
const MAX_IPV6_HEADER_SIZE: usize = 1 + 8 + 1 + 16 + 2 + 4 + 4;
static NEXT_REQUEST_ID: AtomicU64 = AtomicU64::new(1);

/// Referência de rede para um servidor remoto.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RemoteRef {
    addr: SocketAddr,
}

impl RemoteRef {
    /// Cria uma referência remota com o endereço IP e a porta do servidor.
    pub fn new(addr: SocketAddr) -> Self {
        Self { addr }
    }

    /// Retorna o endereço IP e a porta associados a esta referência.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }
}

/// Requisição recebida pelo servidor, incluindo os dados necessários para responder.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Request {
    /// Identificador único desta chamada do cliente.
    pub request_id: u64,
    /// Referência remota do servidor indicada pelo cliente.
    pub remote_reference: RemoteRef,
    /// Identificador numérico da operação solicitada.
    pub operation_id: u32,
    /// Argumentos da operação, serializados como bytes pela aplicação.
    pub arguments: Vec<u8>,
    client_addr: SocketAddr,
}

/// Cliente do protocolo de requisição-resposta sobre UDP.
pub struct RequestReplyClient {
    socket: UdpSocket,
    timeout: Duration,
    max_retries: u32,
}

impl RequestReplyClient {
    /// Vincula um socket local e configura timeout e número máximo de retransmissões.
    ///
    /// `max_retries` conta apenas as retransmissões; portanto, zero ainda permite
    /// o envio inicial da requisição.
    pub fn bind(local_addr: SocketAddr, timeout: Duration, max_retries: u32) -> io::Result<Self> {
        if timeout.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "o timeout deve ser maior que zero",
            ));
        }

        let socket = UdpSocket::bind(local_addr)?;
        socket.set_read_timeout(Some(timeout))?;

        Ok(Self {
            socket,
            timeout,
            max_retries,
        })
    }

    /// Envia uma requisição e aguarda a resposta correspondente, retransmitindo
    /// após cada timeout até esgotar `max_retries`.
    ///
    /// Respostas de outro servidor ou com identificador diferente são ignoradas.
    /// Um erro de timeout indica que nenhuma resposta correspondente foi recebida;
    /// não permite concluir se o servidor chegou a executar a operação.
    pub fn do_operation(
        &self,
        remote: &RemoteRef,
        operation_id: u32,
        arguments: &[u8],
    ) -> io::Result<Vec<u8>> {
        let request_id = NEXT_REQUEST_ID.fetch_add(1, Ordering::Relaxed);
        let request = Message {
            message_type: REQUEST,
            request_id,
            remote_reference: remote.clone(),
            operation_id,
            body: arguments.to_vec(),
        };
        let bytes = encode_message(&request)?;
        let mut response_buffer = [0_u8; MAX_DATAGRAM_SIZE];
        let attempts = self.max_retries.saturating_add(1);

        for attempt in 0..attempts {
            self.socket.send_to(&bytes, remote.addr())?;
            let deadline = Instant::now() + self.timeout;

            loop {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break;
                }
                self.socket.set_read_timeout(Some(remaining))?;

                match self.socket.recv_from(&mut response_buffer) {
                    Ok((length, sender)) => {
                        if sender != remote.addr() {
                            continue;
                        }

                        let response = match decode_message(&response_buffer[..length]) {
                            Ok(response) => response,
                            Err(_) => continue,
                        };

                        if response.message_type == REPLY
                            && response.request_id == request_id
                            && response.remote_reference == *remote
                            && response.operation_id == operation_id
                        {
                            return Ok(response.body);
                        }
                    }
                    Err(error)
                        if matches!(
                            error.kind(),
                            io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                        ) =>
                    {
                        break;
                    }
                    Err(error) => return Err(error),
                }
            }

            if attempt + 1 == attempts {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!(
                        "nenhuma resposta para a requisição {request_id} após {} tentativa(s)",
                        attempts
                    ),
                ));
            }
        }

        Err(io::Error::new(
            io::ErrorKind::TimedOut,
            format!("nenhuma resposta para a requisição {request_id}"),
        ))
    }

    /// Retorna o timeout aplicado à espera de cada resposta.
    pub fn timeout(&self) -> Duration {
        self.timeout
    }

    /// Retorna o endereço local do socket do cliente.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }
}

/// Servidor UDP que recebe requisições e envia respostas.
pub struct RequestReplyServer {
    socket: UdpSocket,
    local_addr: SocketAddr,
    last_replies: HashMap<SocketAddr, CachedReply>,
}

#[derive(Clone)]
struct CachedReply {
    request_id: u64,
    bytes: Vec<u8>,
}

impl RequestReplyServer {
    /// Vincula o socket do servidor ao endereço e à porta informados.
    pub fn bind(addr: SocketAddr) -> io::Result<Self> {
        let socket = UdpSocket::bind(addr)?;
        let local_addr = socket.local_addr()?;

        Ok(Self {
            socket,
            local_addr,
            last_replies: HashMap::new(),
        })
    }

    /// Retorna o endereço local em que o servidor está recebendo requisições.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Aguarda uma requisição válida e a retorna para processamento pela aplicação.
    ///
    /// Se receber novamente a última requisição respondida de um cliente, reenvia
    /// a resposta armazenada e continua aguardando, sem retornar a duplicata.
    pub fn get_request(&mut self) -> io::Result<Request> {
        let mut buffer = [0_u8; MAX_DATAGRAM_SIZE];

        loop {
            let (length, client_addr) = self.socket.recv_from(&mut buffer)?;
            let message = match decode_message(&buffer[..length]) {
                Ok(message) if message.message_type == REQUEST => message,
                _ => continue,
            };

            if !self.is_local_reference(&message.remote_reference) {
                continue;
            }

            if let Some(cached) = self.last_replies.get(&client_addr) {
                if message.request_id == cached.request_id {
                    self.socket.send_to(&cached.bytes, client_addr)?;
                    continue;
                }
                if message.request_id < cached.request_id {
                    continue;
                }
            }

            return Ok(Request {
                request_id: message.request_id,
                remote_reference: message.remote_reference,
                operation_id: message.operation_id,
                arguments: message.body,
                client_addr,
            });
        }
    }

    /// Envia a resposta para o cliente que originou `request` e a guarda para
    /// retransmiti-la caso a mesma requisição UDP chegue novamente.
    pub fn send_reply(&mut self, request: &Request, reply: &[u8]) -> io::Result<()> {
        let response = Message {
            message_type: REPLY,
            request_id: request.request_id,
            remote_reference: request.remote_reference.clone(),
            operation_id: request.operation_id,
            body: reply.to_vec(),
        };
        let bytes = encode_message(&response)?;

        self.last_replies.insert(
            request.client_addr,
            CachedReply {
                request_id: request.request_id,
                bytes: bytes.clone(),
            },
        );
        self.socket.send_to(&bytes, request.client_addr)?;
        Ok(())
    }

    /// Verifica se a referência remota aponta para a porta e o endereço local do servidor.
    fn is_local_reference(&self, remote: &RemoteRef) -> bool {
        let expected = remote.addr();
        expected.port() == self.local_addr.port()
            && (self.local_addr.ip().is_unspecified() || expected.ip() == self.local_addr.ip())
    }
}

struct Message {
    message_type: u8,
    request_id: u64,
    remote_reference: RemoteRef,
    operation_id: u32,
    body: Vec<u8>,
}

/// Serializa uma mensagem nos campos binários do protocolo.
fn encode_message(message: &Message) -> io::Result<Vec<u8>> {
    let address = message.remote_reference.addr();
    let header_size = match address.ip() {
        IpAddr::V4(_) => MAX_IPV4_HEADER_SIZE,
        IpAddr::V6(_) => MAX_IPV6_HEADER_SIZE,
    };
    if message.body.len() > MAX_DATAGRAM_SIZE - header_size {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "argumentos/resposta excedem o tamanho máximo de um datagrama UDP",
        ));
    }

    let mut bytes = Vec::with_capacity(header_size + message.body.len());
    bytes.push(message.message_type);
    bytes.extend_from_slice(&message.request_id.to_be_bytes());

    match address.ip() {
        IpAddr::V4(ip) => {
            bytes.push(4);
            bytes.extend_from_slice(&ip.octets());
        }
        IpAddr::V6(ip) => {
            bytes.push(6);
            bytes.extend_from_slice(&ip.octets());
        }
    }
    bytes.extend_from_slice(&address.port().to_be_bytes());
    bytes.extend_from_slice(&message.operation_id.to_be_bytes());
    bytes.extend_from_slice(&(message.body.len() as u32).to_be_bytes());
    bytes.extend_from_slice(&message.body);

    Ok(bytes)
}

/// Valida e decodifica os campos binários de um datagrama.
fn decode_message(bytes: &[u8]) -> io::Result<Message> {
    let mut cursor = 0;
    let message_type = read_u8(bytes, &mut cursor)?;
    if message_type != REQUEST && message_type != REPLY {
        return Err(invalid_data("tipo de mensagem desconhecido"));
    }
    let request_id = read_u64(bytes, &mut cursor)?;
    let address_family = read_u8(bytes, &mut cursor)?;
    let ip = match address_family {
        4 => IpAddr::V4(Ipv4Addr::from(read_array::<4>(bytes, &mut cursor)?)),
        6 => IpAddr::V6(Ipv6Addr::from(read_array::<16>(bytes, &mut cursor)?)),
        _ => return Err(invalid_data("família de endereço desconhecida")),
    };
    let port = u16::from_be_bytes(read_array::<2>(bytes, &mut cursor)?);
    let operation_id = read_u32(bytes, &mut cursor)?;
    let body_length = read_u32(bytes, &mut cursor)? as usize;
    if bytes.len().saturating_sub(cursor) != body_length {
        return Err(invalid_data("comprimento do corpo da mensagem inválido"));
    }

    Ok(Message {
        message_type,
        request_id,
        remote_reference: RemoteRef::new(SocketAddr::new(ip, port)),
        operation_id,
        body: bytes[cursor..].to_vec(),
    })
}

/// Lê um campo de um byte e avança o cursor.
fn read_u8(bytes: &[u8], cursor: &mut usize) -> io::Result<u8> {
    Ok(read_array::<1>(bytes, cursor)?[0])
}

/// Lê um inteiro de 32 bits em big-endian e avança o cursor.
fn read_u32(bytes: &[u8], cursor: &mut usize) -> io::Result<u32> {
    Ok(u32::from_be_bytes(read_array::<4>(bytes, cursor)?))
}

/// Lê um inteiro de 64 bits em big-endian e avança o cursor.
fn read_u64(bytes: &[u8], cursor: &mut usize) -> io::Result<u64> {
    Ok(u64::from_be_bytes(read_array::<8>(bytes, cursor)?))
}

/// Lê exatamente `N` bytes ou retorna erro caso a mensagem esteja truncada.
fn read_array<const N: usize>(bytes: &[u8], cursor: &mut usize) -> io::Result<[u8; N]> {
    let end = cursor
        .checked_add(N)
        .ok_or_else(|| invalid_data("mensagem truncada"))?;
    let slice = bytes
        .get(*cursor..end)
        .ok_or_else(|| invalid_data("mensagem truncada"))?;
    *cursor = end;
    slice
        .try_into()
        .map_err(|_| invalid_data("campo de mensagem inválido"))
}

/// Cria um erro padronizado para dados de protocolo inválidos.
fn invalid_data(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    #[test]
    fn request_and_reply_round_trip_over_udp() {
        let mut server = RequestReplyServer::bind("127.0.0.1:0".parse().expect("endereço válido"))
            .expect("servidor deve iniciar");
        let server_addr = server.local_addr();
        let server_thread = thread::spawn(move || {
            let request = server.get_request().expect("requisição deve chegar");
            assert_eq!(request.operation_id, 7);
            assert_eq!(request.arguments, b"argumentos");
            server
                .send_reply(&request, b"resultado")
                .expect("resposta deve ser enviada");
        });

        let client = RequestReplyClient::bind(
            "127.0.0.1:0".parse().expect("endereço válido"),
            Duration::from_secs(1),
            1,
        )
        .expect("cliente deve iniciar");
        let result = client
            .do_operation(&RemoteRef::new(server_addr), 7, b"argumentos")
            .expect("resposta deve ser recebida");

        assert_eq!(result, b"resultado");
        server_thread.join().expect("servidor deve terminar");
    }

    #[test]
    fn malformed_packet_is_rejected() {
        assert!(matches!(
            decode_message(&[REQUEST, 0]),
            Err(error) if error.kind() == io::ErrorKind::InvalidData
        ));
    }

    #[test]
    fn zero_timeout_is_rejected() {
        let result = RequestReplyClient::bind(
            "127.0.0.1:0".parse().expect("endereço válido"),
            Duration::ZERO,
            0,
        );
        assert!(matches!(
            result,
            Err(error) if error.kind() == io::ErrorKind::InvalidInput
        ));
    }
}
