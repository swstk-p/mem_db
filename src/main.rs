use std::{io::stdin, eprintln, println, thread};
use std::sync::mpsc::{self, Sender};
use tokio::task;

mod mem;
mod command;
mod file_handler;
mod file_op;

use mem::{Mem};
use command::{Command, CommandTypes};

enum IO{
    Input(String),
    CtrlC
}

#[tokio::main(flavor="current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>>{
    let mem_ins:Mem = Mem::new();// await this

     // create transmitters, receiver for message passing channel
    let (tx, rx) = mpsc::channel::<IO>();
    let tx1 = tx.clone();

    // set ctrlc handler that uses one transmitter
    setup_ctrl_c_handler(tx1); // await this

    task::spawn(async move{
        let mut db:Mem = mem_ins;

        // create thread which uses another trasmitter
        create_input_io_thread(tx); // await this

        loop{
            match rx.recv() {
                // if command input is received
                Ok(IO::Input(input)) => build_and_exec_command(&mut db, input),
                    // if ctrlc is received 
                Ok(IO::CtrlC) => terminate_with_exit_cmd(&mut db),
                Err(e) => eprintln!("Recv error: {e}")
            };
        }
    });
    Ok(())
}

fn terminate_with_exit_cmd(db: &mut Mem) -> () {
    println!("\nExiting on Ctrl+C...");
    let cmd:Command = Command::new(&["EXIT"]);
    match &mut db.exec(cmd){
        Ok(_msg) => (),
        Err(_e) => ()
    };
    ()
}

fn create_input_io_thread(tx:Sender<IO>){
    thread::spawn(move || {
        loop{
            // performs blocking IO and sends input to main thread via thread channel
            let mut input:String = String::new();
            match stdin().read_line(&mut input){
                Ok(_i) => (),
                Err(_) => continue
            };
            match tx.send(IO::Input(input)){
                    Ok(a) => a,
                    Err(e) => eprintln!("Unable to read input command due to error: {e}.")
                };
        }
    });
}

fn build_and_exec_command(db: &mut Mem, input:String){
    // waits for input and stores in Vec
    let input_recv:String = input;
    let args:Vec<&str> = input_recv.trim().split(" ").collect();
    // builds and executes command
    let cmd:Command = Command::new(&args);
    match &mut db.exec(cmd) {
        Ok(msg) => {println!("{msg}")},
        Err(err_msg) => {eprintln!("Error: {err_msg}")}
    }
}

fn setup_ctrl_c_handler(tx:Sender<IO>){
     match ctrlc::set_handler(move|| {
        if let Err(e) = tx.send(IO::CtrlC){
            eprintln!("Unable to safely exit after forced termination due to error: {e}.\tTry command EXIT instead.")
        }
    }) {
        Ok(_b) => (),
        Err(e) => eprintln!("Unable to listen to CTRL+C due to error: {e}.\t Use EXIT command to terminate.")
    };
}