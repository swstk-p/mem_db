use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::{TcpListener, TcpStream}, select, sync::mpsc::{self, UnboundedReceiver, UnboundedSender, WeakUnboundedSender}, task::{self, JoinHandle, JoinSet}};
use std::{env, fmt::format};


use crate::{DBEvent, TaskEvent};

pub enum ServerEvent{
    Shutdown
}

pub struct Server{
    addr_with_port:String,
    listener: TcpListener,
    rx: UnboundedReceiver<ServerEvent>,
    join_set: JoinSet<()>
}

impl Server{
    pub async fn new(rx:UnboundedReceiver<ServerEvent>)->Result<Self, String>{
        let port:String = env::var("port").unwrap_or_else(|_| String::from("6739"));
        let addr_with_port:String = format!("127.0.0.1:{port}");

        let listener:TcpListener = match TcpListener::bind(&addr_with_port).await{
            Ok(l) => l,
            Err(e) => return Err(format!("Unable to start TCP server due to error: {e}. Retrying with a different port may help."))
        };

        let join_set:JoinSet<()> = JoinSet::new();
        println!("Listening on {addr_with_port}...");
        Ok(Server{addr_with_port, listener, rx, join_set})
    }

    pub async fn run_service(&mut self, db_tx: &WeakUnboundedSender<DBEvent>, ttx: &WeakUnboundedSender<TaskEvent>)->Result<bool, String>{
        let t: UnboundedSender<DBEvent> = match db_tx.upgrade(){
            Some(a) => a,
            None => return Err(format!("Shutting down network due to DB unavailablity"))
        };
        let tx: UnboundedSender<TaskEvent> = match ttx.upgrade(){
            Some(x) => x,
            None => return Err(format!("Shutting down network due to Task manager unavailablity"))
        };
        select! {
            res = async {self.listener.accept().await} => {
                match res {
                    Ok(a) => {
                        let (socket, addr) = a;
                        println!("Connected from {addr}");
                        self.process_request(socket);
                    },
                    Err(e) => return Err(format!("Unable to accept new connections due to error: {e}."))
                }
            },
            shut = async {self.rx.recv().await} => {
                match shut{
                    Some(ServerEvent::Shutdown) | None => {
                        self.join_set.abort_all();
                        while let Some(a) = self.join_set.join_next().await{
                            ()
                        };
                        return Ok(true)
                    }
                }
            },
            connection_done = async {self.join_set.join_next().await}, if !self.join_set.is_empty() => {
                match connection_done{
                    Some(Ok(())) => (),
                    Some(Err(e)) => eprint!("Connection task error: {e}"),
                    None => unreachable!()
                }
            }
        }
        Ok(false)
    }

    fn process_request(&mut self, mut socket:TcpStream){
        self.join_set.spawn(async move{
            let mut buf = vec![0u8; 1024];
            loop{
                match socket.read(&mut buf).await {
                    Ok(0) => {
                        return
                    },
                    Ok(n) => {
                        match socket.write_all(&buf[..n]).await{
                            Ok(a) => (),
                            Err(_e) => return
                        }
                    },
                    Err(_) => return
                }
            }
        });
    }
}