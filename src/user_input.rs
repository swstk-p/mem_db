use tokio::sync::mpsc::{UnboundedSender, WeakUnboundedSender};
use crate::{DBEvent, TaskEvent};

pub enum UserInputEvent{
    WriteAndShutdown
}

pub struct UserInput{
}

impl UserInput{
    pub fn new(ctrlc_tx:WeakUnboundedSender<UserInputEvent>)->Self{
        let user_input = UserInput{};
        user_input.setup_ctrl_c_handler(ctrlc_tx);
        user_input
    }

    pub async fn run_service(&self, e:UserInputEvent, ttx: &WeakUnboundedSender<TaskEvent>){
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
}