use tokio::sync::mpsc::{UnboundedSender, WeakUnboundedSender};
use std::{thread::{self, JoinHandle}, io::stdin};
use crate::{DBEvent, Command, TaskEvent};

pub enum UserInputEvent{
    Input(String),
    WriteAndShutdown
}

pub struct UserInput{
}

impl UserInput{
    pub fn new(thread_tx:WeakUnboundedSender<UserInputEvent>, ctrlc_tx:WeakUnboundedSender<UserInputEvent>)->Self{
        let user_input = UserInput{};
        user_input.setup_ctrl_c_handler(ctrlc_tx);
        user_input.create_input_io_thread(thread_tx);
        user_input
    }

    pub async fn run_service(&self, e:UserInputEvent, db_tx: &WeakUnboundedSender<DBEvent>, ttx: &WeakUnboundedSender<TaskEvent>){
        let t: UnboundedSender<DBEvent> = match db_tx.upgrade(){
            Some(a) => a,
            None => return
        };
        let tx: UnboundedSender<TaskEvent> = match ttx.upgrade(){
            Some(x) => x,
            None => return
        };
        match e {
            UserInputEvent::WriteAndShutdown => {
                if let Err(e) = tx.send(TaskEvent::BeginShutdown){
                    eprint!("{e}");
                } else {
                    // handle closing stdin thread here
                    // break;
                }
            },
            UserInputEvent::Input(input) => {
                self.build_and_exec_command(input, &t);
            }
        }
    }

    fn setup_ctrl_c_handler(&self, tx:WeakUnboundedSender<UserInputEvent>){
        match ctrlc::set_handler(move|| {
            match tx.upgrade(){
                Some(t) => {
                    if let Err(e) = t.send(UserInputEvent::WriteAndShutdown){
                        eprintln!("Unable to safely exit after forced termination due to error: {e}.\tTry command EXIT instead.")
                    }
                },
                None => eprintln!("Unable to listen to CTRL+C due to error: Channel already shutdown.")
            }
        }) {
            Ok(_b) => (),
            Err(e) => eprintln!("Unable to listen to CTRL+C due to error: {e}.\t Use EXIT command to terminate.")
        };
    }

    fn build_and_exec_command(&self, input:String, tx:&UnboundedSender<DBEvent>){
        // waits for input and stores in Vec
        let input_recv:String = input;
        let args:Vec<&str> = input_recv.trim().split(" ").collect();
        // builds and executes command
        let cmd:Command = Command::new(&args);
        if let Err(e) = tx.send(DBEvent::Exec(cmd)){
            eprintln!("{e}");
        }
    }

    fn create_input_io_thread(&self, tx:WeakUnboundedSender<UserInputEvent>) -> JoinHandle<()>{
        thread::spawn(move || {
            loop{
                // performs blocking IO and sends input to main thread via thread channel
                let mut input:String = String::new();
                match stdin().read_line(&mut input){
                    Ok(_i) => (),
                    Err(_) => continue
                };
                match tx.upgrade() {
                    Some(t) => {
                        match t.send(UserInputEvent::Input(input)){
                            Ok(a) => a,
                            Err(e) => eprintln!("Unable to read input command due to error: {e}.")
                        };
                    },
                    None => break
                }
            }
        })
    }
}