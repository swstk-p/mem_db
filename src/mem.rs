use std::{collections::HashMap, eprintln};
use serde::{Serialize, Deserialize};
use tokio::{sync::mpsc::UnboundedSender};
use crate::{Command, CommandTypes, IO};

#[derive(Serialize, Deserialize)]
pub struct Mem{
    map: HashMap<String, String>,
}

impl Mem{
    pub async fn new(tx: &UnboundedSender<IO>)-> Mem{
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
    pub fn exec(&mut self, cmd:Command, tx: &UnboundedSender<IO>)->impl Future<Output = Result<&str, String>>{
        async{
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
                    self.req_arch_write(tx);
                    Ok("Requested snapshot write")
                },
                CommandTypes::LOAD => {
                    self.req_arch_load(tx);
                    Ok("Requested load from snapshot")
                },
                CommandTypes::EXIT => {
                    if let Err(e) = tx.send(IO::Shutdown){
                        Err(format!("Unable to request exit due to error: {e}"))
                    }
                    else{
                        Ok("Requesting Shutdown")
                    }
                }
            }
        }
    }

    fn exec_get(&self, key:&str)->Result<&str, String>{
        if self.key_exists(key){
            Ok(self.map.get(key).unwrap())
        } else {
            Err(String::from("Key doesn't exist"))
        }
    }

    fn exec_set(&mut self, key:&str, val:String)->Result<(), String>{
        self.map.insert(String::from(key), val);
        Ok(())
    }

    fn exec_del(&mut self, key:&str)->Result<(), String>{
        if self.key_exists(key){
            self.map.remove(key);
            Ok(())
        } else {
            Err(String::from("Key doesn't exist"))
        }
    }

    // fn exec_save_to_file(&self)->impl Future<Output=Result<(), String>>{
    //     async {
    //         let serialzed_mem:String;
    //         // serialize and store in string
    //         match serde_json::to_string(&self.map){
    //             Ok(msg)=> {
    //                 serialzed_mem = msg;
    //             },
    //             Err(err)=> return Err(err.to_string())
    //         };
    //         let file:File = match self.write_fh.get_handle().await {
    //             Ok(f)=> f,
    //             Err(e) => return Err(e)
    //         };
    //         match write_file(file, serialzed_mem).await{
    //             Ok(_) => Ok(()),
    //             Err(e) => return Err(e)
    //         }
    //     }
    // }

    // fn exec_load_from_file(&mut self)-> impl Future<Output = Result<(), String>>{
    //     async{
    //         let file:File = match self.read_fh.get_handle().await{
    //             Ok(f) => f,
    //             Err(e) => return Err(e.to_string())
    //         };

    //         let serialized_mem:String = match read_file(file).await {
    //             Ok(c) => c,
    //             Err(e) => return Err(e)
    //         };

    //         self.map = match serde_json::from_str(&serialized_mem){
    //         Ok(v) => v,
    //         Err(e) => return Err(e.to_string())
    //         };
    //         Ok(())
    //     }
    // }

    fn req_arch_load(&self, tx: &UnboundedSender<IO>){
        if let Err(e) = tx.send(IO::ArchRead){
            eprintln!("Umable to request load from snapshot due to error: {e}");
        }
    }

    fn req_arch_write(&self, tx: &UnboundedSender<IO>){
        let ser_data:String = match self.get_ser_data(){
            Ok(d) => d,
            Err(e) => {
                eprintln!("Unable to get serialized data to write into snapshot due to error: {e}");
                return;
            }
        };
        if let Err(e) = tx.send(IO::ArchWrite(ser_data)){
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
       
    fn key_exists(&self, key:&str)->bool{
        self.map.contains_key(key)
    }

    // fn archive_snapshot()
}