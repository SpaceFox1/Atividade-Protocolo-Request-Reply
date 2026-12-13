# Protocolo Request-Reply em Rust

## Como funciona

O cliente empacota o tipo da mensagem, o identificador da requisição, a
referência remota do servidor, o identificador da operação e os argumentos em
bytes. `do_operation` envia a requisição e bloqueia até receber uma resposta
com o mesmo identificador ou até esgotar o número de tentativas. O servidor
obtém a mensagem com `get_request`, executa a operação e responde usando
`send_reply`.

O formato binário usa ordem de bytes big-endian:

| Campo | Tamanho | Descrição |
| --- | ---: | --- |
| Tipo | 1 byte | `0` para requisição; `1` para resposta |
| Identificador | 8 bytes | Identifica a chamada e correlaciona a resposta |
| Família e endereço IP | 5 ou 17 bytes | Família (`4` ou `6`) e endereço do servidor |
| Porta | 2 bytes | Porta do servidor |
| Operação | 4 bytes | Identificador da operação remota |
| Tamanho do corpo | 4 bytes | Quantidade de bytes dos argumentos ou resultado |
| Corpo | Variável | Argumentos ou resultado da operação |

O servidor mantém a última resposta de cada cliente. Se a requisição mais
recente for retransmitida, ele reenvia a resposta armazenada sem executar a
operação novamente. Requisições antigas são descartadas. Como no protocolo UDP
descrito no livro, podem ocorrer perdas; após as retransmissões configuradas, o
cliente recebe um erro de timeout. Um timeout não informa se o servidor chegou a
executar a operação. O histórico é mantido somente em memória e contém uma
resposta por cliente.

Esta implementação não inclui autenticação, persistência do histórico ou
garantia de execução exatamente uma vez em caso de reinício do servidor. O
servidor de exemplo processa uma requisição de cada vez.

## Requisitos

- Rust e Cargo (edição 2021).
- Não há dependências externas.

## Testes

Na raiz do projeto, execute:

```bash
cargo test
```

Os testes verificam uma troca completa entre cliente e servidor via UDP, a
rejeição de mensagem truncada e a validação de timeout.

## Executar o exemplo

Em um terminal, inicie o servidor:

```bash
cargo run --bin server
```

Por padrão, ele escuta em `127.0.0.1:4000`. Em outro terminal, execute o cliente:

```bash
cargo run --bin client
```

O cliente envia `"Olá, servidor!"` como argumentos da operação `1`, e o servidor
responde com o texto em maiúsculas. Endereço e texto podem ser informados na
linha de comando:

```bash
cargo run --bin server -- 127.0.0.1:5000
cargo run --bin client -- 127.0.0.1:5000 "mensagem de teste"
```

## API

- `RemoteRef::new(addr)`: cria a referência de rede do servidor.
- `RemoteRef::addr()`: retorna o endereço IP e a porta da referência.
- `RequestReplyClient::bind(local_addr, timeout, max_retries)`: cria o cliente
  UDP; `max_retries` conta retransmissões além do envio inicial.
- `RequestReplyClient::do_operation(remote, operation_id, arguments)`: envia a
  chamada remota e retorna os bytes da resposta ou um erro de comunicação.
- `RequestReplyClient::timeout()`: informa o timeout configurado por tentativa.
- `RequestReplyClient::local_addr()`: informa o endereço local do socket.
- `RequestReplyServer::bind(addr)`: inicia o servidor no endereço informado.
- `RequestReplyServer::local_addr()`: informa o endereço local efetivamente usado.
- `RequestReplyServer::get_request()`: aguarda uma solicitação e fornece seus
  identificadores e argumentos à aplicação; retransmissões já respondidas são
  atendidas pelo histórico.
- `RequestReplyServer::send_reply(request, reply)`: envia a resposta ao cliente
  associado à requisição e a registra no histórico para retransmissões.

`Request` expõe `request_id`, `remote_reference`, `operation_id` e `arguments`.
Os argumentos e resultados são bytes; cabe à aplicação definir sua codificação.
