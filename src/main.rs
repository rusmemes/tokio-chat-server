use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::broadcast;

#[tokio::main]
async fn main() {
    let listener = TcpListener::bind("0.0.0.0:8080").await.unwrap();
    let (tx, _) = broadcast::channel(10);

    while let Ok((mut stream, my_address)) = listener.accept().await {
        let sender = tx.clone();

        tokio::spawn(async move {

            let mut receiver = sender.subscribe();
            let (reader, mut writer) = stream.split();
            let mut buf_reader = BufReader::new(reader);
            let mut string = String::new();

            loop {
                tokio::select! {
                    biased;

                    result = buf_reader.read_line(&mut string) => {
                        match result {
                            Ok(0) => break, // EOF
                            Ok(_) => {
                                if !string.trim().is_empty() {
                                    let _ = sender.send((string.clone(), my_address));
                                }
                                string.clear();
                            }
                            Err(_) => break,
                        }
                    }

                    result = receiver.recv() => {
                        match result {
                            Ok((msg, client_address)) => {
                                if client_address != my_address {
                                    let _ = writer.write_all(msg.as_bytes()).await;
                                }
                            }
                            Err(_) => {}
                        }
                    }
                }
            }
        });
    }
}
