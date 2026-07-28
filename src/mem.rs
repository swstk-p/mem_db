use std::{collections::HashMap, fmt::Error};
use crate::{Command, CommandTypes};
pub struct Mem{
    map: HashMap<String, String>
}

impl Mem{
    pub fn new()->Mem{
        Mem{map:HashMap::new()}
    }

    pub fn exec(&mut self, cmd:Command)->Result<&str, String>{
        match cmd.command {
            CommandTypes::NONE => Err(String::from("Invalid command. Please try again.")),
            CommandTypes::GET{key} => {
                self.exec_get(key)
            },
            CommandTypes::SET{key, val} => {
                self.exec_set(key, val);
                Ok("Set key successfully")
            },
            CommandTypes::DEL{key, val} => {
                self.exec_set(key, val);
                Ok("Deleted key successfully")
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
        if self.key_exists(key){
            self.map.insert(String::from(key), val);
            Ok(())
        } else {
            Err(String::from("Key doesn't exist"))
        }
    }

    fn exec_del(&mut self, key:&str)->Result<(), String>{
        if self.key_exists(key){
            self.map.remove(key);
            Ok(())
        } else {
            Err(String::from("Key doesn't exist"))
        }
    }

    fn key_exists(&self, key:&str)->bool{
        self.map.contains_key(key)
    }
}