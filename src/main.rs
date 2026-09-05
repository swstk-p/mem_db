use std::{io::stdin, eprintln, println, thread, process::exit};
use tokio::{sync::mpsc::{self, UnboundedSender}};

mod mem;
mod command;
mod file_handler;
mod file_op;
mod archive_io;

use mem::{Mem};
use command::{Command, CommandTypes};
use archive_io::{ArchiveIO};

// #[derive(Default)]
enum IO{
    Input(String),
    Shutdown,
    ArchRead,
    ArchWrite(String),
}

impl Default for IO{
    fn default() -> Self {
        IO::ArchRead
    }
}

#[tokio::main(flavor="current_thread")]
async fn main(){
     // create transmistters, receiver for message passing channel
    let (tx_input, mut rx) = mpsc::unbounded_channel::<IO>();
    let tx_ctrlc = tx_input.clone();
    let tx_db = tx_input.clone();

    // create arch_io
    let arch_io:ArchiveIO = ArchiveIO::new().await;

    // create db instance and load
    let mut db:Mem = Mem::new(&tx_db).await;

    // set ctrl+c handler
    setup_ctrl_c_handler(tx_ctrlc);

    // create stdin thread
    create_input_io_thread(tx_input);

    while let Some(i ) = rx.recv().await{
        match i {
            IO::Input(input) => build_and_exec_command(&mut db, input, &tx_db).await,
            IO::Shutdown => terminate_with_write(&arch_io, &mut db).await,
            IO::ArchRead => {
                let str_data:String = match arch_io.read_snapshot().await{
                    Ok(s) => s,
                    Err(e) => {
                        eprint!("{e}");
                        return;
                    }
                };

                db.load_into_mem(str_data);
            },
            IO::ArchWrite(data) => {
                match arch_io.write_snapshot(data).await {
                    Ok(_a) => (),
                    Err(e) => {
                        eprint!("{e}");
                        return;
                    }
                }
            }
        };
    }
}

async fn terminate_with_write(arch_io: &ArchiveIO, db: &mut Mem) {
    match db.get_ser_data(){
        Ok(data) => {
            match arch_io.write_snapshot(data).await {
                Ok(_a) => (),
                Err(e) => {
                    eprint!("{e}");
                    return;
                }
            };
        },
        Err(e) => {
            eprintln!("Unable to write to snapshot due to error: {e}");
        }
    };
    println!("\nExiting...");
    exit(0);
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

fn build_and_exec_command(db: &mut Mem, input:String, tx: &UnboundedSender<IO>) -> impl Future<Output=()>{
    async{
        // waits for input and stores in Vec
        let input_recv:String = input;
        let args:Vec<&str> = input_recv.trim().split(" ").collect();
        // builds and executes command
        let cmd:Command = Command::new(&args);
        match &mut db.exec(cmd, tx).await{
            Ok(msg) => {println!("{msg}")},
            Err(err_msg) => {eprintln!("Error: {err_msg}")}
        };
        ()
    }
}

fn setup_ctrl_c_handler(tx:UnboundedSender<IO>){
     match ctrlc::set_handler(move|| {
        if let Err(e) = tx.send(IO::Shutdown){
            eprintln!("Unable to safely exit after forced termination due to error: {e}.\tTry command EXIT instead.")
        }
    }) {
        Ok(_b) => (),
        Err(e) => eprintln!("Unable to listen to CTRL+C due to error: {e}.\t Use EXIT command to terminate.")
    };
}