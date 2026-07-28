use std::{env, eprint, eprintln, println};
mod mem;

use mem::{Mem};

#[derive(Debug)]
enum CommandTypes<'a>{
    GET{key: &'a str},
    SET{key: &'a str, val: String},
    DEL{key: &'a str, val: String},
    NONE
}

#[derive(Debug)]
struct Command<'a>{
    command: CommandTypes<'a>
}

impl<'a> Command<'a> {
    fn new(args: &'a [String])->Command <'a>{
        // returns a new command that is of type CommmandTypes based on the first arg passed
        match args.get(0){
            Some(arg)=> {
                if arg.to_uppercase() == "GET" && args.len() >= 2{
                    Command{command: CommandTypes::GET{key: args.get(1).unwrap()}}
                } else if arg.to_uppercase() == "SET" && args.len() >= 3 {
                    Command{command: CommandTypes::SET{key: args.get(1).unwrap(), val: String::from(args[2..].join(" "))}}
                } else if arg.to_uppercase() == "DEL" && args.len() >= 2 {
                    Command{command: CommandTypes::DEL{key: args.get(1).unwrap(), val: String::from(args[2..].join(" "))}}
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
        let args:Vec<String> = env::args().collect();
        let cmd:Command = process_env(&args);
        match db.exec(cmd) {
            Ok(msg) => {println!("{msg}")},
            Err(err_msg) => {eprintln!("Error: {err_msg}")}
        }
    }
}

/// Returns **Command** type after parsing args
fn process_env(args:&[String])->Command{
    Command::new(&args[1..])
}