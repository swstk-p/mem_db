use std::{collections::HashMap, fs::{self, File, OpenOptions}, io::{Read, Write}, path::Path, println, process::{exit, ExitCode}};
use serde::{Serialize, Deserialize};
use crate::{Command, CommandTypes};

#[derive(Serialize, Deserialize)]
pub struct Mem{
    map: HashMap<String, String>
}

impl Mem{
    pub fn new()->Mem{
        Mem{map:HashMap::new()}
    }

    // Returns Ok(&str) intended for print for now
    pub fn exec(&mut self, cmd:Command)->Result<&str, String>{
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
                match self.exec_save_to_file(){
                    Ok(())=>Ok("Successfully serialized."),
                    Err(e)=> Err(e)
                }
            },
            CommandTypes::LOAD => {
                match self.exec_load_from_file(){
                    Ok(()) => Ok("Successfully loaded from archive"),
                    Err(e) => Err(e)
                }
            },
            CommandTypes::EXIT => {
                println!("Exiting...");
                exit(0);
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

    fn exec_save_to_file(&self)->Result<(), String>{
        let file_path:&str = "archive/snapshot.json";
        let serialzed_mem:String;
        // serialize and store in string
        match serde_json::to_string(&self.map){
            Ok(msg)=> {
                serialzed_mem = msg;
            },
            Err(err)=> return Err(err.to_string())
        }
        //create directories if don't exist - first create a path obj, then directories from the path
        if let Some(p) = Path::new(file_path).parent(){
            match fs::create_dir_all(p) {
                Ok(()) => (),
                Err(e) => return Err(e.to_string())
            }
        } else {
            return Err(String::from("Unable to create archive directory"))
        }
        // write to file; create if file doesn't exist
        let mut file:File = match OpenOptions::new().write(true).truncate(true).create(true).open(file_path){
            Ok(f)=> f,
            Err(e) => return Err(e.to_string())
        };
        match file.write(&serialzed_mem.as_bytes()) {
            Ok(_i) => Ok(()),
            Err(e)=> Err(e.to_string())
        }
    }

    fn exec_load_from_file(&mut self)->Result<(), String>{
        let file_path:&str = "archive/snapshot.json";
        let mut file:File = match OpenOptions::new().read(true).open(file_path){
            Ok(f) => f,
            Err(e) => return Err(e.to_string())
        };
        let mut serialized_mem:String = String::new();
        match file.read_to_string(&mut serialized_mem) {
            Ok(_u) => (),
            Err(e) => return Err(e.to_string())
        };
        self.map = match serde_json::from_str(&serialized_mem){
            Ok(v) => v,
            Err(e) => return Err(e.to_string())
        };
        Ok(())
    }

    fn key_exists(&self, key:&str)->bool{
        self.map.contains_key(key)
    }
}