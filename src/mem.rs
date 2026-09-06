use std::{collections::HashMap, eprintln};
use serde::{Serialize, Deserialize};
use tokio::{sync::mpsc::{UnboundedSender}};
use crate::{Command, CommandTypes, UserEvent, ArchEvent};

pub enum DBEvent{
    Exec(Command),
    WriteRes,
    ReadRes(String)
}
#[derive(Serialize, Deserialize)]
pub struct Mem{
    map: HashMap<String, String>,
}

impl Mem{
    pub async fn new(tx: &UnboundedSender<ArchEvent>)-> Mem{
        match dotenvy::dotenv(){
            Ok(_p) => (),
            Err(_e) => {
                ()
            }
        };
        let mem:Mem = Mem{map:HashMap::new()};
        mem.req_arch_load(&tx);
        mem
    }

    // Returns Ok(&str) intended for print for now
    pub async fn exec<'a>(&mut self, cmd:Command, ar_tx: &UnboundedSender<ArchEvent>, ap_tx:&UnboundedSender<UserEvent>)->Result<&str, String>{
        // matches command type to determine execution
        match cmd.command {
            CommandTypes::NONE => Err(String::from("Invalid command. Please try again.")),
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
                self.req_arch_write(ar_tx);
                Ok("Requested snapshot write")
            },
            CommandTypes::LOAD => {
                self.req_arch_load(ar_tx);
                Ok("Requested load from snapshot")
            },
            CommandTypes::EXIT => {
                if let Err(e) = ap_tx.send(UserEvent::Shutdown){
                    Err(format!("Unable to request exit due to error: {e}"))
                }
                else{
                    Ok("Requesting Shutdown")
                }
            }
        }
    }

    fn exec_get(&self, key:String)->Result<&str, String>{
        if self.key_exists(&key){
            Ok(self.map.get(&key).unwrap())
        } else {
            Err(String::from("Key doesn't exist"))
        }
    }

    fn exec_set(&mut self, key:String, val:String)->Result<(), String>{
        self.map.insert(String::from(key), val);
        Ok(())
    }

    fn exec_del(&mut self, key:String)->Result<(), String>{
        if self.key_exists(&key){
            self.map.remove(&key);
            Ok(())
        } else {
            Err(String::from("Key doesn't exist"))
        }
    }

    fn req_arch_load(&self, tx: &UnboundedSender<ArchEvent>){
        if let Err(e) = tx.send(ArchEvent::ReadReq){
            eprintln!("Umable to request load from snapshot due to error: {e}");
        }
    }

    fn req_arch_write(&self, tx: &UnboundedSender<ArchEvent>){
        let ser_data:String = match self.get_ser_data(){
            Ok(d) => d,
            Err(e) => {
                eprintln!("Unable to get serialized data to write into snapshot due to error: {e}");
                return;
            }
        };
        if let Err(e) = tx.send(ArchEvent::WriteReq(ser_data)){
            eprintln!("Umable to request write to snapshot due to error: {e}");
        }
    }

    pub fn get_ser_data(&self) -> Result<String, String>{
        match serde_json::to_string(&self.map){
            Ok(msg)=> {
                Ok(msg)
            },
            Err(err)=> Err(err.to_string())
        }
    }

    pub fn load_into_mem(&mut self, str_data:String){
        self.map = match serde_json::from_str(&str_data){
            Ok(v) => v,
            Err(e) => {
                eprint!("Unable to load snapshot due to error: {e}\n");
                return;
            }
        };
    }

    // async fn begin_channel_task(&mut self, tx:UnboundedSender<Event>, rx:UnboundedReceiver<DBEvent>){
    //     task::spawn(async move {
    //         let moved_tx:UnboundedSender<Event> = tx;
    //         while let Some(i) = rx.recv().await{
    //             match i{
    //                 DBEvent::Exec(cmd) => {
    //                     // self.exec(cmd, &moved_tx);
    //                 }
    //             }
    //         }
    //     });
    // }
       
    fn key_exists(&self, key:&str)->bool{
        self.map.contains_key(key)
    }

    // fn archive_snapshot()
}