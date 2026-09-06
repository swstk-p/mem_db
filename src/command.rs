#[derive(Debug)]
pub enum CommandTypes{
    GET{key: String},
    SET{key: String, val: String},
    DEL{key: String},
    SAVE,
    LOAD,
    EXIT,
    NONE
}

#[derive(Debug)]
pub struct Command{
    pub command: CommandTypes
}

impl<'a> Command {
    pub fn new(args: &[&'a str])->Command{
        // returns a new command that is of type CommmandTypes based on the first arg passed
        match args.get(0){
            Some(arg)=> {
                if arg.to_uppercase() == "GET" && args.len() >= 2{
                    Command{command: CommandTypes::GET{key: String::from(*args.get(1).unwrap())}}
                } else if arg.to_uppercase() == "SET" && args.len() >= 3 {
                    Command{command: CommandTypes::SET{key: String::from(*args.get(1).unwrap()), val: String::from(args[2..].join(" "))}}
                } else if arg.to_uppercase() == "DEL" && args.len() >= 2 {
                    Command{command: CommandTypes::DEL{key: String::from(*args.get(1).unwrap())}}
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