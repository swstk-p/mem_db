use std::{io::stdin, eprintln, println, thread};
use std::sync::mpsc::{self, Sender};

mod mem;
mod command;
mod file_handler;

use mem::{Mem};
use command::{Command, CommandTypes};

fn main() {
    let mut db:Mem = Mem::new();

    // init to listen for ctrl+c
    match ctrlc_tiny::init_ctrlc(){
        Ok(()) => (),
        Err(_e) => (),
    };

    // create transmitter, receiver for message passing channel
    let (tx, rx) = mpsc::channel::<String>();

    // create thread which uses the message passing trasmitter
    create_input_io_thread(tx);

    loop{
        // terminates program if ctrl+c detected
        if ctrlc_tiny::is_ctrlc_received(){
            handle_ctrlc(&mut db);
        }
        // if received input string from thread channel
        match rx.try_recv(){
            Ok(a) => {
                build_and_exec_command(&mut db, a);
            },
            Err(_e) => {
                // if no input received, does nothing
                ()
            }
        };
    }
}

fn handle_ctrlc(db: &mut Mem) -> () {
    println!("\nExiting on Ctrl+C...");
    let cmd:Command = Command::new(&["EXIT"]);
    match &mut db.exec(cmd){
        Ok(_msg) => (),
        Err(_e) => ()
    };
    ()
}

fn create_input_io_thread(tx:Sender<String>){
    thread::spawn(move || {
        loop{
            // performs blocking IO and sends input to main thread via thread channel
            let mut input:String = String::new();
            match stdin().read_line(&mut input){
                Ok(_i) => (),
                Err(_) => continue
            };
            match tx.send(input){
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