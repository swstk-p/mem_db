use std::{io::stdin, eprintln, println};

mod mem;
mod command;
mod file_handler;

use mem::{Mem};
use command::{Command, CommandTypes};

fn main() {
    let mut db:Mem = Mem::new();
    match ctrlc_tiny::init_ctrlc(){
        Ok(()) => (),
        Err(_e) => (),
    };
    loop{
        // waits for input and stores in Vec
        let mut input:String = String::new();
        match stdin().read_line(&mut input){
            Ok(_i) => (),
            Err(_) => continue
        };
        let args:Vec<&str> = input.trim().split(" ").collect();
        // handles ctrlc if detected
        if ctrlc_tiny::is_ctrlc_received(){
            handle_ctrlc(&mut db);
        }
        // parses commands and executes
        let cmd:Command = Command::new(&args);
        match db.exec(cmd) {
            Ok(msg) => {println!("{msg}")},
            Err(err_msg) => {eprintln!("Error: {err_msg}")}
        }
    }
}

fn handle_ctrlc(db: &mut Mem) -> () {
    println!("Exiting on Ctrl+C...");
    let cmd:Command = Command::new(&["EXIT"]);
    match &mut db.exec(cmd){
        Ok(_msg) => (),
        Err(_e) => ()
    };
    ()
}