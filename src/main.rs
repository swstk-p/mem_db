use std::{io::stdin, eprintln, println};
mod mem;

use mem::{Mem};

#[derive(Debug)]
enum CommandTypes<'a>{
    GET{key: &'a str},
    SET{key: &'a str, val: String},
    DEL{key: &'a str},
    SAVE,
    LOAD,
    EXIT,
    NONE
}

#[derive(Debug)]
struct Command<'a>{
    command: CommandTypes<'a>
}

impl<'a> Command<'a> {
    fn new(args: &[&'a str])->Command <'a>{
        // returns a new command that is of type CommmandTypes based on the first arg passed
        match args.get(0){
            Some(arg)=> {
                if arg.to_uppercase() == "GET" && args.len() >= 2{
                    Command{command: CommandTypes::GET{key: args.get(1).unwrap()}}
                } else if arg.to_uppercase() == "SET" && args.len() >= 3 {
                    Command{command: CommandTypes::SET{key: args.get(1).unwrap(), val: String::from(args[2..].join(" "))}}
                } else if arg.to_uppercase() == "DEL" && args.len() >= 2 {
                    Command{command: CommandTypes::DEL{key: args.get(1).unwrap()}}
                } else if arg.to_uppercase() == "SAVE" {
                    Command{command: CommandTypes::SAVE}
                } else if arg.to_uppercase() == "LOAD" {
                    Command{command: CommandTypes::LOAD}
                } else if arg.to_uppercase() == "EXIT" {
                    Command{command: CommandTypes::EXIT}
                } else {
                    Command{command: CommandTypes::NONE}
                }
            },
            None => Command{command: CommandTypes::NONE}
        }
    }
}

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
        let cmd:Command = parse_commands(&args);
        match db.exec(cmd) {
            Ok(msg) => {println!("{msg}")},
            Err(err_msg) => {eprintln!("Error: {err_msg}")}
        }
    }
}

/// Returns **Command** type after parsing input
fn parse_commands<'a>(args:&Vec<&'a str>)->Command<'a>{
    Command::new(&args[0..])
}