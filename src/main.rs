use std::env;

#[derive(Debug)]
enum CommandTypes<'a>{
    GET(&'a str),
    SET(Vec<&'a str>),
    DEL(&'a str),
    NONE
}

#[derive(Debug)]
struct Command<'a>{
    command: CommandTypes<'a>
}

impl<'a> Command<'a> {
    fn new(args: &'a [String])->Command <'a>{
        match args.get(0){
            Some(arg)=> {
                if arg.to_uppercase() == "GET" && args.len() >= 2{
                    Command{command: CommandTypes::GET(args.get(1).unwrap())}
                } else if arg.to_uppercase() == "SET" && args.len() >= 3 {
                    Command{command: CommandTypes::SET(vec![args.get(1).unwrap(), args.get(2).unwrap()])}
                } else if arg.to_uppercase() == "DEL" && args.len() >= 2 {
                    Command{command: CommandTypes::DEL(args.get(1).unwrap())}
                } else {
                    Command{command: CommandTypes::NONE}
                }
            },
            None => Command{command: CommandTypes::NONE}
        }
    }
}

fn main() {
    process_env();
}

fn process_env(){
    let args:Vec<String> = env::args().collect();
    dbg!(&args);
    let cmd:Command = Command::new(&args[1..]);
    dbg!(&cmd);
}