use std::{collections::HashMap, env, eprintln, println, process::exit};
use serde::{Serialize, Deserialize};
use tokio::{fs::File};
use crate::{Command, CommandTypes, file_handler::FileHandler, file_op::{write_file, read_file}};

#[derive(Serialize, Deserialize)]
pub struct Mem{
    map: HashMap<String, String>,
    #[serde(skip_serializing, skip_deserializing)]
    read_fh: FileHandler,
    #[serde(skip_serializing, skip_deserializing)]
    write_fh: FileHandler
}

impl Mem{
    pub fn new()->impl Future<Output = Mem>{
        match dotenvy::dotenv(){
            Ok(_p) => (),
            Err(_e) => {
                ()
            }
        };
        async {
            let file_path:String = env::var("archive_path").unwrap_or_else(|_| String::from("archive/snapshot.json"));
            let mut mem:Mem = Mem{
            map:HashMap::new(),
            read_fh: FileHandler::new(&file_path, false, true, false, false),
            write_fh: FileHandler::new(&file_path, true, false, true, true)
            };
            match mem.exec_load_from_file().await{
                Ok(()) => println!("Archive data loaded."),
                Err(e) => eprintln!("Unable to load from archive due to error: {e}")
            };
            mem
        }
    }

    // Returns Ok(&str) intended for print for now
    pub fn exec(&mut self, cmd:Command)->impl Future<Output = Result<&str, String>>{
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
                    match self.exec_save_to_file().await{
                        Ok(())=>Ok("Successfully serialized and saved."),
                        Err(e)=> Err(e)
                    }
                },
                CommandTypes::LOAD => {
                    match self.exec_load_from_file().await{
                        Ok(()) => Ok("Successfully loaded from archive"),
                        Err(e) => Err(e)
                    }
                },
                CommandTypes::EXIT => {
                    match self.exec_save_to_file().await{
                        Ok(()) => {
                            println!("Successfully saved to archive.");
                        },
                        Err(e) => {
                            eprintln!("Unable to save to archive due to error: {e}")
                        }
                    };
                    println!("Exiting...");
                    exit(0);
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

    fn exec_save_to_file(&self)->impl Future<Output=Result<(), String>>{
        async {
            let serialzed_mem:String;
            // serialize and store in string
            match serde_json::to_string(&self.map){
                Ok(msg)=> {
                    serialzed_mem = msg;
                },
                Err(err)=> return Err(err.to_string())
            };
            let file:File = match self.write_fh.get_handle().await {
                Ok(f)=> f,
                Err(e) => return Err(e)
            };
            match write_file(file, serialzed_mem).await{
                Ok(_) => Ok(()),
                Err(e) => return Err(e)
            }
        }
    }

    fn exec_load_from_file(&mut self)-> impl Future<Output = Result<(), String>>{
        async{
            let file:File = match self.read_fh.get_handle().await{
                Ok(f) => f,
                Err(e) => return Err(e.to_string())
            };

            let serialized_mem:String = match read_file(file).await {
                Ok(c) => c,
                Err(e) => return Err(e)
            };

            self.map = match serde_json::from_str(&serialized_mem){
            Ok(v) => v,
            Err(e) => return Err(e.to_string())
            };
            Ok(())
        }
    }
       
    fn key_exists(&self, key:&str)->bool{
        self.map.contains_key(key)
    }

    // fn archive_snapshot()
}