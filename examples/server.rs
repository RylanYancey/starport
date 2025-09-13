
use std::{net::SocketAddr, time::Duration};

use starport::*;

fn main() {
    env_logger::init();

    let mut clients = SessionMap::<Client>::default();
    let mut server = Server::init(
        &[
            ChannelOptions { 
                name: "chat-message".into(),
                send_protocol: Protocol::Udp,
                recv_capacity: 8,
                sent_by: SentBy::Both,
            },
        ],
        ServerConfig {
            auth_timeout: Duration::from_secs_f32(10.0),
            max_tcp_recv: 4096,
            tcp_send_cap: 64,
            udp_send_cap: 64,
        }
    );
    server.bind("127.0.0.1:12345".parse::<SocketAddr>().unwrap()).unwrap();

    loop {
        for client in clients.values() {
            for message in client.transport.recv("chat-message") {
                // extract the chat message from the Bytes
                let message = format!("{}: {}",
                    client.username, String::from_utf8(message.to_vec()).unwrap());
                log::info!("{message}");

                // send all connected clients the message
                let data = Bytes::from(message.clone());
                for client in clients.values() {
                    client.transport.send("chat-message", data.clone());
                }
            }
        }

        for event in server.tick() {
            match event {
                ServerEvent::Joined(transport) => {
                    transport.accept();
                    let username = String::from_utf8(transport.auth_payload().to_vec()).unwrap();
                    log::info!("{username} Joined");
                    clients.insert(transport.session(), Client { transport, username });
                },
                ServerEvent::Left(session) => {
                    log::info!("{} Left", clients.remove(&session).unwrap().username);
                }
            }
        }

        std::thread::sleep(Duration::from_secs_f32(1.0 / 20.0))
    }
}

struct Client {
    transport: Transport,
    username: String,
}