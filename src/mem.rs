use std::{collections::HashMap, println};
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
            CommandTypes::SAVE =>{
                match self.exec_save_to_file(){
                    Ok(())=>Ok("Successfully serialized."),
                    Err(e)=> Err(e)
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

    fn exec_save_to_file(&self)->Result<(), String>{
        match serde_json::to_string(&self.map){
            Ok(msg)=> {
                println!("{msg}");
                Ok(())
            },
            Err(err)=> Err(err.to_string())
        }
    }

    fn key_exists(&self, key:&str)->bool{
        self.map.contains_key(key)
    }
}