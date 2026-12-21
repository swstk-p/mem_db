use tokio::{net::TcpStream, sync::mpsc::{self, {UnboundedReceiver, UnboundedSender}}, io::{AsyncWriteExt, AsyncBufReadExt, BufReader}};
use std::{env};

#[tokio::main(flavor="current_thread")]
async fn main(){
    let port:String = env::var("port").unwrap_or_else(|_| String::from("6739"));
    let addr_with_port:String = format!("127.0.0.1:{port}");
    let stream = match TcpStream::connect(addr_with_port).await{
        Ok(a) => a,
        Err(e) => {
            eprintln!("ERR: Unable to connect to server due to error: {e}");
            return;
        }
    };
    let (tx, rx) = mpsc::unbounded_channel::<String>();
    let (p_tx, p_rx) = mpsc::unbounded_channel::<bool>();
    tokio::join!(
        get_terminal_input(tx, p_rx),
        run_connection(stream, p_tx, rx)
    );

}

async fn run_connection(stream:TcpStream, tx: UnboundedSender<bool>, rx:UnboundedReceiver<String>){
    let mut rx = rx;
    let mut stream = stream;
    let mut reader = BufReader::new(&mut stream);
    while let Some(input) = rx.recv().await{
        let bytes_to_send = format!("{input}\n").into_bytes();
        match reader.get_mut().write_all(&bytes_to_send).await{
            Ok(_a) => (),
            Err(e) => {
                println!("ERR: {e}");
                if let Err(e) = tx.send(false){
                    eprintln!("ERR: Unable to coordinate with input task due to error: {e}");
                };
                break;
            }
        };
        let mut buf = Vec::new();
        match reader.read_until(b'\n', &mut buf).await{
            Ok(0) => {
                println!("Closing connection...");
                if let Err(e) = tx.send(false){
                    eprintln!("ERR: Unable to coordinate with input task due to error: {e}");
                };
                break;
            },
            Ok(_n) => {
                println!("{}", String::from_utf8(buf).unwrap().trim());
                if let Err(e) = tx.send(true){
                    eprintln!("ERR: Unable to coordinate with input task due to error: {e}");
                };
            },
            Err(e) => {
                println!("ERR: {e}");
                if let Err(e) = tx.send(false){
                    eprintln!("ERR: Unable to coordinate with input task due to error: {e}");
                };
                break;
            }
        };
    };
}

async fn get_terminal_input(tx: UnboundedSender<String>, mut rx:UnboundedReceiver<bool>){
    let stdin = tokio::io::stdin();
    let mut stdout = tokio::io::stdout();
    let mut reader = BufReader::new(stdin).lines();

    loop{
        if let Err(e) = stdout.write_all(b"> ").await {
            eprintln!("Output error: {e}");
            return;
        };

        if let Err(e) = stdout.flush().await {
            eprintln!("Output error: {e}");
            return;
        };
        match reader.next_line().await{
            Ok(Some(line)) => {
                if let Err(e) = tx.send(format!("{line}")){
                    eprintln!("ERR: Connection not reached due to error: {e}");
                    return;
                };
            },
            Ok(None) => {
                println!("Terminating input listening due to EOF.");
                break;
            },
            Err(e) => {
                eprintln!("ERR: Unable to read input due to error: {e}");
                break;
            }
        }
        match rx.recv().await{
            Some(true) => {
                continue;
            },
            Some(false) => {
                break;
            },
            None => {
                break;
            }
        }
    };
}