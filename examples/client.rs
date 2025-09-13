
use std::time::Duration;

use starport::*;

fn main() {
    env_logger::init();

    let mut client = Client::new(
        ClientConfig {
            auth_timeout: Duration::from_secs(10),
            udp_send_cap: 64,
            tcp_send_cap: 64,
            max_tcp_recv: 4096,
        }
    );

    client.set_auth_payload("TestUser".as_bytes());
    client.connect("127.0.0.1:12345");

    loop {
        if client.status() == ClientStatus::Joined {
            let mut buf = String::new();
            std::io::stdin().read_line(&mut buf).unwrap();
            buf = buf.trim_end().to_owned();
            client.send("chat-message", Bytes::from(buf));
        } 

        if let Some(change) = client.tick() {
            match change.curr {
                ClientStatus::Offline => {
                    panic!("Client Disconnected with exit code: '{:?}'", client.exit_code());
                },
                ClientStatus::Connecting => {
                    println!("Connecting...");
                },
                ClientStatus::Authenticating => {
                    println!("Authenticating...");
                },
                ClientStatus::Joined => {
                    println!("Joined Successfully!");
                }
            }
        }

        std::thread::sleep(Duration::from_secs_f32(1.0 / 10.0))
    }
}