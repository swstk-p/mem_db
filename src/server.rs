use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::{TcpListener, TcpStream}, select, sync::{mpsc::{UnboundedReceiver, UnboundedSender, WeakUnboundedSender}, oneshot}, task::{JoinSet}};
use std::{env};
use core::net::SocketAddr;
use crate::{DBEvent, Command};

pub enum ProcessRes{
    Res{msg: String},
    Err{msg: String},
    ClientExit
}

pub enum ServerEvent{
    Shutdown
}

pub struct Server{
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
        Ok(Server{listener, rx, join_set})
    }

    pub async fn run_service(&mut self, db_tx: &WeakUnboundedSender<DBEvent>)->Result<bool, String>{
        select! {
            res = async {self.listener.accept().await} => {
                match res {
                    Ok(a) => {
                        let (socket, addr) = a;
                        println!("Connected: {addr}");
                        let _ = self.process_request(socket, addr, db_tx);
                    },
                    Err(e) => return Err(format!("Unable to accept new connections due to error: {e}."))
                }
            },
            shut = async {self.rx.recv().await} => {
                match shut{
                    Some(ServerEvent::Shutdown) | None => {
                        self.join_set.abort_all();
                        while let Some(_a) = self.join_set.join_next().await{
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

    fn process_request(&mut self, mut socket:TcpStream, addr:SocketAddr, db_tx: &WeakUnboundedSender<DBEvent>)->Result<(), String>{
        let d_tx:WeakUnboundedSender<DBEvent> = db_tx.clone();
        
        self.join_set.spawn(async move{
            let mut buf = vec![0u8; 1024];
            let mut acc_buf:Vec<u8> = vec![];
            loop{
                match socket.read(&mut buf).await {
                    Ok(0) => {
                        if acc_buf.len()>0{
                            match Self::extract_and_fire_commands(&mut acc_buf, &d_tx, &mut socket, addr, true).await{
                                Ok(shutdown) => {
                                    if shutdown{
                                        println!("Connection termination requested: {addr}");
                                        break;
                                    }
                                },
                                Err(e) => {
                                    eprintln!("{e}");
                                    return
                                }
                            };
                        }
                        break;
                    }
                    Ok(n) => {
                        acc_buf.extend_from_slice(&buf[0..n]);
                        match Self::extract_and_fire_commands(&mut acc_buf, &d_tx, &mut socket, addr, false).await{
                            Ok(shutdown) => {
                                if shutdown{
                                    println!("Connection termination requested: {addr}");
                                    break;
                                }
                            },
                            Err(e) => {
                                eprintln!("{e}");
                                return
                            }
                        };
                    },
                    Err(_) => {
                        println!("Connection lost: {addr}");
                        return
                    }
                }
            }
            println!("Connection terminated: {addr}");
        });
        Ok(())
    }

    async fn extract_and_fire_commands(buf: &mut Vec<u8>, db_tx: &WeakUnboundedSender<DBEvent>, socket: &mut TcpStream, addr:SocketAddr, eof_extraction:bool)->Result<bool, String>{
        let tx:UnboundedSender<DBEvent> = match db_tx.upgrade(){
            Some(a) => a,
            None => return Err(format!("Shutting down network due to DB unavailablity"))
        };

        while let Some(a) = buf.iter().position(|&x| x==b'\n'){
            let (con_tx, con_rx) = oneshot::channel::<ProcessRes>();
            let s_command:String = match String::from_utf8(buf.drain(0..=a).collect()){
                Ok(a) => a,
                Err(e) => {
                    eprintln!("Invalid format of input from client: {e}");
                    continue;
                }
            };
            println!("Input from {addr}: {s_command}");
            let args:Vec<&str> = s_command.trim().split_whitespace().collect();
            // builds and executes command
            let cmd:Command = Command::new(&args);
            if let Err(e) = tx.send(DBEvent::NetExec{cmd, con_tx}){
                eprintln!("{e}");
                return Ok(true);
            } else {
                let mut write_buf:Vec<u8> = vec![];
                match con_rx.await{
                    Ok(ProcessRes::Res { msg }) => {
                        write_buf.append(&mut format!("{msg}\n").into_bytes());
                        match socket.write_all(&write_buf).await{
                            Ok(_n) => (),
                            Err(e) => {
                                eprintln!("{e}");
                                return Ok(true);
                            }
                        }
                    },
                    Ok(ProcessRes::Err { msg }) => {
                        write_buf.append(&mut format!("{msg}\n").into_bytes());
                        match socket.write_all(&write_buf).await{
                            Ok(_n) => (),
                            Err(e) => {
                                eprintln!("{e}");
                                return Ok(true);
                            }
                        }
                    },
                    Ok(ProcessRes::ClientExit) => {
                        return Ok(true)
                    },
                    Err(e) => {
                        write_buf.append(&mut format!("{}\n", e.to_string()).into_bytes());
                        match socket.write_all(&write_buf).await{
                            Ok(_n) => (),
                            Err(e) => {
                                eprintln!("{e}");
                                return Ok(true);
                            }
                        }
                    }
                };
            }
        };

        if eof_extraction && buf.len() > 0{
            let (con_tx, con_rx) = oneshot::channel::<ProcessRes>();
            let s_command:String = match String::from_utf8(buf.drain(0..).collect()){
                Ok(a) => a,
                Err(e) => {
                    eprintln!("Invalid format of input from client: {e}");
                    return Ok(false);
                }
            };
            let args:Vec<&str> = s_command.trim().split_whitespace().collect();
            // builds and executes command
            let cmd:Command = Command::new(&args);
            if let Err(e) = tx.send(DBEvent::NetExec{cmd, con_tx}){
                eprintln!("{e}");
                return Ok(true);
            } else {
                let mut write_buf:Vec<u8> = vec![];
                match con_rx.await{
                    Ok(ProcessRes::Res { msg }) => {
                        write_buf.append(&mut format!("{msg}\n").into_bytes());
                        match socket.write_all(&write_buf).await{
                            Ok(_n) => (),
                            Err(e) => {
                                eprintln!("{e}");
                                return Ok(true);
                            }
                        }
                    },
                    Ok(ProcessRes::Err { msg }) => {
                        write_buf.append(&mut format!("{msg}\n").into_bytes());
                        match socket.write_all(&write_buf).await{
                            Ok(_n) => (),
                            Err(e) => {
                                eprintln!("{e}");
                                return Ok(true);
                            }
                        }
                    },
                    Ok(ProcessRes::ClientExit) => {
                        return Ok(true)
                    },
                    Err(e) => {
                        write_buf.append(&mut format!("{}\n", e.to_string()).into_bytes());
                        match socket.write_all(&write_buf).await{
                            Ok(_n) => (),
                            Err(e) => {
                                eprintln!("{e}");
                                return Ok(true);
                            }
                        }
                    }
                };
            }
        };
        Ok(false)
    }
}