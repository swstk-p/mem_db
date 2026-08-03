#[derive(Debug)]
pub enum CommandTypes<'a>{
    GET{key: &'a str},
    SET{key: &'a str, val: String},
    DEL{key: &'a str},
    SAVE,
    LOAD,
    EXIT,
    NONE
}

#[derive(Debug)]
pub struct Command<'a>{
    pub command: CommandTypes<'a>
}

impl<'a> Command<'a> {
    pub fn new(args: &[&'a str])->Command <'a>{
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