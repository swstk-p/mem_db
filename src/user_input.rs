use tokio::sync::mpsc::{UnboundedSender};
use std::{process::exit, thread::{self, JoinHandle}, io::stdin};
use crate::{DBEvent, Command};

pub enum UserEvent{
    Input(String),
    Shutdown,
    WriteAndShutdown
}

pub struct UserInput{
    db_tx:Option<UnboundedSender<DBEvent>>
}

impl UserInput{
    pub fn new(thread_tx:UnboundedSender<UserEvent>, ctrlc_tx:UnboundedSender<UserEvent>, db_tx:UnboundedSender<DBEvent>)->Self{
        let user_input = UserInput{db_tx:Some(db_tx)};
        user_input.setup_ctrl_c_handler(ctrlc_tx);
        user_input.create_input_io_thread(thread_tx);
        user_input
    }

    pub async fn run_service(&self, e:UserEvent) -> bool{
        match e {
            UserEvent::Shutdown => {
                exit(0);
                // return false;
            },
            UserEvent::WriteAndShutdown => {
                if let Err(e) = self.db_tx.as_ref().unwrap().send(DBEvent::ExtWriteReq{shutdown: true}){
                    eprint!("{e}");
                    false
                } else {
                    // handle closing stdin thread here
                    // break;
                    false
                }
            },
            UserEvent::Input(input) => {
                self.build_and_exec_command(input);
                false
            }
        }
    }

    fn setup_ctrl_c_handler(&self, tx:UnboundedSender<UserEvent>){
        match ctrlc::set_handler(move|| {
            if let Err(e) = tx.send(UserEvent::WriteAndShutdown){
                eprintln!("Unable to safely exit after forced termination due to error: {e}.\tTry command EXIT instead.")
            }
        }) {
            Ok(_b) => (),
            Err(e) => eprintln!("Unable to listen to CTRL+C due to error: {e}.\t Use EXIT command to terminate.")
        };
    }

    fn build_and_exec_command(&self, input:String){
        // waits for input and stores in Vec
        let input_recv:String = input;
        let args:Vec<&str> = input_recv.trim().split(" ").collect();
        // builds and executes command
        let cmd:Command = Command::new(&args);
        if let Err(e) = self.db_tx.as_ref().unwrap().send(DBEvent::Exec(cmd)){
            eprintln!("{e}");
        }
    }

    fn create_input_io_thread(&self, tx:UnboundedSender<UserEvent>) -> JoinHandle<()>{
        thread::spawn(move || {
            loop{
                // performs blocking IO and sends input to main thread via thread channel
                let mut input:String = String::new();
                match stdin().read_line(&mut input){
                    Ok(_i) => (),
                    Err(_) => continue
                };
                match tx.send(UserEvent::Input(input)){
                        Ok(a) => a,
                        Err(e) => eprintln!("Unable to read input command due to error: {e}.")
                    };
            }
        })
    }
}