use std::{collections::HashMap, eprintln};
use serde::{Serialize, Deserialize};
use tokio::sync::{mpsc::{UnboundedSender, WeakUnboundedSender}, oneshot};
use crate::{ArchEvent, Command, CommandTypes, TaskEvent, server::ProcessRes};

pub enum WriteFor{
    Shutdown,
    PeriodicPersistence,
    Oneshot
}

pub enum ReadFor{
    InitialLoad,
    Command
}

pub enum DBError{
    None{msg:String},
    // Set{msg:String},
    Get{msg:String},
    Del{msg:String},
    // Save{msg:String},
    // Load{msg:String},
    // Exit{msg:String},
    Serialize{msg:String},
    Send{msg:String}
}

pub enum DBEvent{
    Exec(Command),
    NetExec{cmd: Command, con_tx: oneshot::Sender<ProcessRes>},
    WriteRes{purpose: WriteFor},
    ReadRes{result:HashMap<String, String>, purpose: ReadFor},
    ExtWriteReq{purpose: WriteFor}
}
#[derive(Serialize, Deserialize)]
pub struct Mem{
    map: HashMap<String, String>,
}

impl Mem{
    pub fn new(tx: &UnboundedSender<ArchEvent>)-> Mem{
        match dotenvy::dotenv(){
            Ok(_p) => (),
            Err(_e) => {
                ()
            }
        };
        let mem:Mem = Mem{map:HashMap::new()};
        match mem.req_arch_load(&tx, ReadFor::InitialLoad){
            Err(DBError::Send { msg }) => eprint!("Unable to load at startup due to error: {msg}"),
            _ => ()
        }
        mem
    }

    // Returns Ok(&str) intended for print for now
    fn exec(&mut self, cmd:Command, ar_tx: &UnboundedSender<ArchEvent>)->Result<&str, DBError>{
        // matches command type to determine execution
        match cmd.command {
            CommandTypes::NONE => Err(DBError::None{msg: String::from("Invalid command. Please try again.")}),
            CommandTypes::GET{key} => {
                self.exec_get(key)
            },
            CommandTypes::SET{key, val} => {
                match self.exec_set(key, val){
                    Ok(()) => Ok("Set key successfully"),
                    Err(err_msg) => Err(err_msg)
                }
            },
            CommandTypes::DEL{key} => {
                match self.exec_del(key){
                    Ok(()) => Ok("Deleted key successfully"),
                    Err(err_msg) => Err(err_msg)
                }
            },
            CommandTypes::SAVE => {
                if let Err(DBError::Send { msg }) = self.req_arch_write(ar_tx, WriteFor::Oneshot){
                    Err(DBError::Send { msg })
                } else {
                    Ok("Requested snapshot write")
                }
            },
            CommandTypes::LOAD => {
                if let Err(DBError::Send { msg }) = self.req_arch_load(ar_tx, ReadFor::Command){
                    Err(DBError::Send { msg })
                } else {
                    Ok("Requested snapshot read")
                }
            },
            CommandTypes::EXIT => {
                // if let Err(e) = ttx.send(TaskEvent::BeginShutdown){
                //     Err(DBError::Send{msg: format!("Unable to request exit due to error: {e}")})
                // }
                // else{
                //     Ok("Requesting Shutdown")
                // }
                Ok("")
            }
        }
    }

    fn exec_get(&self, key:String)->Result<&str, DBError>{
        if self.key_exists(&key){
            Ok(self.map.get(&key).unwrap())
        } else {
            Err(DBError::Get { msg: String::from("ERR: Key doesn't exist") })
        }
    }

    fn exec_set(&mut self, key:String, val:String)->Result<(), DBError>{
        self.map.insert(String::from(key), val);
        Ok(())
    }

    fn exec_del(&mut self, key:String)->Result<(), DBError>{
        if self.key_exists(&key){
            self.map.remove(&key);
            Ok(())
        } else {
            Err(DBError::Del { msg: String::from("ERR: Key doesn't exist") })
        }
    }

    fn req_arch_load(&self, tx: &UnboundedSender<ArchEvent>, purpose: ReadFor) -> Result<(), DBError>{
        if let Err(e) = tx.send(ArchEvent::ReadReq{purpose}){
            Err(DBError::Send{msg: format!("ERR: Umable to request load from snapshot due to error: {e}")})
        } else {
            Ok(())
        }
    }

    fn req_arch_write(&self, tx: &UnboundedSender<ArchEvent>, purpose:WriteFor) -> Result<(), DBError>{
        if let Err(e) = tx.send(ArchEvent::WriteReq{msg:self.map.clone(), purpose}){
            Err(DBError::Send { msg: format!("ERR: {e}") })
        } else {
            Ok(())
        }
    }

    // fn get_ser_data(&self) -> Result<String, DBError>{
    //     match serde_json::to_string(&self.map){
    //         Ok(msg)=> {
    //             Ok(msg)
    //         },
    //         Err(err)=> Err(DBError::Serialize { msg: err.to_string() })
    //     }
    // }

    fn load_into_mem(&mut self, data:HashMap<String, String>, purpose:ReadFor, ttx: &UnboundedSender<TaskEvent>) -> Result<(), DBError>{
        self.map = data;
        match purpose{
            ReadFor::InitialLoad => {
                if let Err(e) = ttx.send(TaskEvent::InitialLoadComplete){
                    return Err(DBError::Send { msg: format!("ERR: {e}") })
                } else {
                    Ok(())
                }
            },
            _ => Ok(())
        }
    }

    fn receive_write_response(&self, tx: &UnboundedSender<TaskEvent>, purpose:WriteFor) -> Result<(), DBError>{
        match purpose {
            WriteFor::Shutdown => {
                if let Err(e) =  tx.send(TaskEvent::SafeShutdown){
                    Err(DBError::Send { msg: format!("ERR: {e}") })
                } else {
                    Ok(())
                }
            },
            _ => Ok(())

        }
    }
       
    fn key_exists(&self, key:&str)->bool{
        self.map.contains_key(key)
    }

    pub async fn run_service(&mut self, e: DBEvent, ar_tx: &WeakUnboundedSender<ArchEvent>, task_tx: &WeakUnboundedSender<TaskEvent>){
        let ar_t:UnboundedSender<ArchEvent> = match ar_tx.upgrade(){
            Some(t) => t,
            None => return
        };
        let tsk:UnboundedSender<TaskEvent> = match task_tx.upgrade(){
            Some(t) => t,
            None => return
        };
        match e{
                DBEvent::Exec(cmd) => {
                    match self.exec(cmd, &ar_t){
                        Ok(msg) => {
                            println!("{msg}");
                        },
                        Err(DBError::Get { msg }) => {
                            eprintln!("Get Error: {msg}");
                        },
                        // Err(DBError::Set { msg }) => {eprintln!("Set Error: {msg}")},
                        Err(DBError::Del { msg }) => {
                            eprintln!("Del Error: {msg}");
                        },
                        // Err(DBError::Load { msg }) => {eprintln!("Load {msg}")},
                        // Err(DBError::Exit { msg }) => {eprintln!("Exit Error: {msg}")},
                        // Err(DBError::Save { msg }) => {eprintln!("Save Error: {msg}")},
                        Err(DBError::None { msg }) => {
                            eprintln!("None Error: {msg}");
                        },
                        // retry here
                        Err(DBError::Serialize { msg }) => {
                            eprintln!("Serialize Error: {msg}");
                        },
                        Err(DBError::Send { msg }) => {
                            eprintln!("Send Error: {msg}");
                        }
                    }
                },
                DBEvent::NetExec{cmd, con_tx} => {
                    match self.exec(cmd, &ar_t){
                        Ok(msg) => {
                            if msg.len()>0{
                                con_tx.send(ProcessRes::Res { msg: format!("OK: {msg}") });
                            } else {
                                con_tx.send(ProcessRes::ClientExit);
                            }
                        },
                        Err(DBError::Get { msg }) => {
                            con_tx.send(ProcessRes::Err { msg: format!("{msg}") });
                        },
                        // Err(DBError::Set { msg }) => {eprintln!("Set Error: {msg}")},
                        Err(DBError::Del { msg }) => {
                            con_tx.send(ProcessRes::Err { msg: format!("{msg}") });
                        },
                        // Err(DBError::Load { msg }) => {eprintln!("Load {msg}")},
                        // Err(DBError::Exit { msg }) => {eprintln!("Exit Error: {msg}")},
                        // Err(DBError::Save { msg }) => {eprintln!("Save Error: {msg}")},
                        Err(DBError::None { msg }) => {
                            con_tx.send(ProcessRes::Err { msg: format!("{msg}") });
                        },
                        // retry here
                        Err(DBError::Serialize { msg }) => {
                            con_tx.send(ProcessRes::Err { msg: format!("{msg}") });
                        },
                        Err(DBError::Send { msg }) => {
                            con_tx.send(ProcessRes::Err { msg: format!("{msg}") });
                        }
                    }
                },
                DBEvent::WriteRes{purpose: write_for} => match self.receive_write_response(&tsk, write_for){
                    // retry here
                    Err(DBError::Send { msg }) => {
                        eprintln!("Send Error: {msg}");
                    },
                    _ => ()
                }
                DBEvent::ReadRes{result:s, purpose} => {
                    match self.load_into_mem(s, purpose, &tsk){
                        // retry here
                        Err(DBError::Serialize { msg }) => {
                            eprintln!("Send Error: {msg}");
                        }
                    _ => ()
                    }
                },
                DBEvent::ExtWriteReq{purpose: write_for} => {
                    match self.req_arch_write(&ar_t, write_for){
                        //retry here
                        Err(DBError::Send { msg }) => {
                            eprintln!("Send Error: {msg}");
                        }
                        _ => ()
                    }
                }
            }
    }
}