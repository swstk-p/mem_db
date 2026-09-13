use std::{collections::HashMap, eprintln};
use serde::{Serialize, Deserialize};
use tokio::sync::mpsc::{UnboundedSender};
use crate::{Command, CommandTypes, UserEvent, ArchEvent};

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
    WriteRes{shutdown: bool},
    ReadRes(String),
    ExtWriteReq{shutdown: bool}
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
        match mem.req_arch_load(&tx){
            Err(DBError::Send { msg }) => eprint!("Unable to load at startup due to error: {msg}"),
            _ => ()
        }
        mem
    }

    // Returns Ok(&str) intended for print for now
    fn exec(&mut self, cmd:Command, ar_tx: &UnboundedSender<ArchEvent>, utx:&UnboundedSender<UserEvent>)->Result<&str, DBError>{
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
                if let Err(DBError::Send { msg }) = self.req_arch_write(ar_tx, false){
                    Err(DBError::Send { msg })
                } else {
                    Ok("Requested snapshot write")
                }
            },
            CommandTypes::LOAD => {
                if let Err(DBError::Send { msg }) = self.req_arch_load(ar_tx){
                    Err(DBError::Send { msg })
                } else {
                    Ok("Requested snapshot read")
                }
            },
            CommandTypes::EXIT => {
                if let Err(e) = utx.send(UserEvent::WriteAndShutdown){
                    Err(DBError::Send{msg: format!("Unable to request exit due to error: {e}")})
                }
                else{
                    Ok("Requesting Shutdown")
                }
            }
        }
    }

    fn exec_get(&self, key:String)->Result<&str, DBError>{
        if self.key_exists(&key){
            Ok(self.map.get(&key).unwrap())
        } else {
            Err(DBError::Get { msg: String::from("Key doesn't exist") })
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
            Err(DBError::Del { msg: String::from("Key doesn't exist") })
        }
    }

    fn req_arch_load(&self, tx: &UnboundedSender<ArchEvent>) -> Result<(), DBError>{
        if let Err(e) = tx.send(ArchEvent::ReadReq){
            Err(DBError::Send{msg: format!("Umable to request load from snapshot due to error: {e}")})
        } else {
            Ok(())
        }
    }

    fn req_arch_write(&self, tx: &UnboundedSender<ArchEvent>, shutdown:bool) -> Result<(), DBError>{
        let ser_data:String = match self.get_ser_data(){
            Ok(d) => d,
            Err(e) => {
                return Err(e);
            }
        };
        if let Err(e) = tx.send(ArchEvent::WriteReq{msg:ser_data, shutdown:shutdown}){
            Err(DBError::Send { msg: e.to_string() })
        } else {
            Ok(())
        }
    }

    fn get_ser_data(&self) -> Result<String, DBError>{
        match serde_json::to_string(&self.map){
            Ok(msg)=> {
                Ok(msg)
            },
            Err(err)=> Err(DBError::Serialize { msg: err.to_string() })
        }
    }

    fn load_into_mem(&mut self, str_data:String) -> Result<(), DBError>{
        self.map = match serde_json::from_str(&str_data){
            Ok(v) => v,
            Err(e) => {
                return Err(DBError::Serialize { msg: e.to_string() });
            }
        };
        Ok(())
    }

    fn receive_write_response(&self, tx: &UnboundedSender<UserEvent>, e:DBEvent) -> Result<bool, DBError>{
        match e {
            DBEvent::WriteRes { shutdown } => {
                if shutdown {
                    if let Err(e) =  tx.send(UserEvent::Shutdown){
                        Err(DBError::Send { msg: e.to_string() })
                    } else {
                        Ok((true))
                    }
                } else {
                    Ok((false))
                }
            },
            _ => Ok((false))

        }
    }
       
    fn key_exists(&self, key:&str)->bool{
        self.map.contains_key(key)
    }

    pub async fn run_service(&mut self, e: DBEvent, ar_tx: &UnboundedSender<ArchEvent>, utx: &UnboundedSender<UserEvent>)->bool{
        match e{
                DBEvent::Exec(cmd) => {
                    match self.exec(cmd, ar_tx, utx){
                        Ok(msg) => {
                            println!("{msg}");
                            false
                        },
                        Err(DBError::Get { msg }) => {
                            eprintln!("Get Error: {msg}");
                            false
                        },
                        // Err(DBError::Set { msg }) => {eprintln!("Set Error: {msg}")},
                        Err(DBError::Del { msg }) => {
                            eprintln!("Del Error: {msg}");
                            false
                        },
                        // Err(DBError::Load { msg }) => {eprintln!("Load {msg}")},
                        // Err(DBError::Exit { msg }) => {eprintln!("Exit Error: {msg}")},
                        // Err(DBError::Save { msg }) => {eprintln!("Save Error: {msg}")},
                        Err(DBError::None { msg }) => {
                            eprintln!("None Error: {msg}");
                            false
                        },
                        // retry here
                        Err(DBError::Serialize { msg }) => {
                            eprintln!("Serialize Error: {msg}");
                            false
                        },
                        Err(DBError::Send { msg }) => {
                            eprintln!("Send Error: {msg}");
                            false
                        }
                    }
                },
                DBEvent::WriteRes{shutdown} => match self.receive_write_response(utx, DBEvent::WriteRes { shutdown }){
                    // retry here
                    Err(DBError::Send { msg }) => {
                        eprintln!("Send Error: {msg}");
                        false
                    },
                    Ok(shutdown) => shutdown,
                    _ => false
                }
                DBEvent::ReadRes(s) => {
                    match self.load_into_mem(s){
                        // retry here
                        Err(DBError::Serialize { msg }) => {
                            eprintln!("Send Error: {msg}");
                            false
                        }
                    _ => false
                    }
                },
                DBEvent::ExtWriteReq{shutdown} => {
                    match self.req_arch_write(ar_tx, shutdown){
                        //retry here
                        Err(DBError::Send { msg }) => {
                            eprintln!("Send Error: {msg}");
                            false
                        }
                        _ => false
                    }
                }
            }
    }
}