use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::select;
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
                select! {
                    result = buf_reader.read_line(&mut string) => {
                        match result {
                            Ok(bytes_read) => {
                                if bytes_read == 0 {
                                    break;
                                }
                                sender.send((string.clone(), my_address)).unwrap();
                            },
                            Err(_) => {
                                break;
                            }
                        }
                    }
                    result = receiver.recv() => {
                        let  (msg, client_address) = result.unwrap();
                        if client_address != my_address {
                            writer.write_all(msg.as_bytes()).await.unwrap();
                        }
                    }
                }
            }
        });
    }
}
