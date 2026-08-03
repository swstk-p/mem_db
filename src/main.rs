use std::{io::stdin, eprintln, println};

mod mem;
mod command;
mod file_handler;

use mem::{Mem};
use command::{Command, CommandTypes};

fn main() {
    let mut db:Mem = Mem::new();
    loop{
        // waits for input and stores in Vec
        let mut input:String = String::new();
        match stdin().read_line(&mut input){
            Ok(_i) => (),
            Err(_) => continue
        };
        let args:Vec<&str> = input.trim().split(" ").collect();

        // parses commands and executes
        let cmd:Command = Command::new(&args);
        match db.exec(cmd) {
            Ok(msg) => {println!("{msg}")},
            Err(err_msg) => {eprintln!("Error: {err_msg}")}
        }
    }
}