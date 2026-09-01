use std::{io::stdin, eprintln, println, thread};
// use std::sync::mpsc::{self, Sender};
use tokio::{task, sync::mpsc::{self, UnboundedSender}};

mod mem;
mod command;
mod file_handler;
mod file_op;
mod archive_io;

use mem::{Mem};
use command::{Command, CommandTypes};

enum IO{
    Input(String),
    CtrlC
}

#[tokio::main(flavor="current_thread")]
async fn main(){
    let mut db:Mem = Mem::new().await;

    // create transmistters, receiver for message passing channel
    let (tx, mut rx) = mpsc::unbounded_channel::<IO>();
    let tx1 = tx.clone();

    // set ctrl+c handler
    setup_ctrl_c_handler(tx1);

    // create stdin thread
    create_input_io_thread(tx);

    
}

// #[tokio::main(flavor="current_thread")]
// async fn main(){
    // let mut db:Mem = Mem::new().await;// await this

    //  // create transmitters, receiver for message passing channel
    // let (tx, mut rx) = mpsc::unbounded_channel::<IO>();
    // let tx1 = tx.clone();

    // // set ctrlc handler that uses one transmitter
    // setup_ctrl_c_handler(tx1);

    // // create thread which uses another trasmitter
    // create_input_io_thread(tx);

    // let recv_task = task::spawn(async move{
    //     loop{
    //     match rx.recv().await {
    //         // if command input is received
    //         Some(IO::Input(input)) => build_and_exec_command(&mut db, input).await,
    //             // if ctrlc is received 
    //         Some(IO::CtrlC) => terminate_with_exit_cmd(&mut db).await,
    //         None => eprintln!("Recv error")
    //     };
    // }
    // });

    // match recv_task.await{
    //     Ok(_a) => return Ok(()),
    //     Err(_e) => eprintln!("Exiting the program due to error")
    // };
    // Ok(())
// }

fn terminate_with_exit_cmd(db: &mut Mem) -> impl Future<Output=()> {
    async{
        println!("\nExiting on Ctrl+C...");
        let cmd:Command = Command::new(&["EXIT"]);
        match &mut db.exec(cmd).await{
            Ok(_msg) => (),
            Err(_e) => ()
        };
        ()
    }
}

fn create_input_io_thread(tx:UnboundedSender<IO>){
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

fn build_and_exec_command(db: &mut Mem, input:String) -> impl Future<Output=()>{
    async{
        // waits for input and stores in Vec
        let input_recv:String = input;
        let args:Vec<&str> = input_recv.trim().split(" ").collect();
        // builds and executes command
        let cmd:Command = Command::new(&args);
        match &mut db.exec(cmd).await{
            Ok(msg) => {println!("{msg}")},
            Err(err_msg) => {eprintln!("Error: {err_msg}")}
        };
        ()
    }
}

fn setup_ctrl_c_handler(tx:UnboundedSender<IO>){
     match ctrlc::set_handler(move|| {
        if let Err(e) = tx.send(IO::CtrlC){
            eprintln!("Unable to safely exit after forced termination due to error: {e}.\tTry command EXIT instead.")
        }
    }) {
        Ok(_b) => (),
        Err(e) => eprintln!("Unable to listen to CTRL+C due to error: {e}.\t Use EXIT command to terminate.")
    };
}