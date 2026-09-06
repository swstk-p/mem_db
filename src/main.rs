use std::{io::stdin, eprintln, println, thread, process::exit};
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};

mod mem;
mod command;
mod file_handler;
mod file_op;
mod archive_io;

use mem::{Mem, DBEvent};
use command::{Command, CommandTypes};
use archive_io::{ArchiveIO, ArchEvent};

enum UserEvent{
    Input(String),
    Shutdown,
}

impl Default for UserEvent{
    fn default() -> Self {
        UserEvent::ArchRead
    }
}

#[tokio::main(flavor="current_thread")]
async fn main(){
     // create transmistters, receiver for message passing channel
    let (user_ev_tx, mut user_ev_rx) = mpsc::unbounded_channel::<UserEvent>();
    let (arch_ev_tx, mut arch_ev_rx) = mpsc::unbounded_channel::<ArchEvent>();
    let (db_ev_tx, mut db_ev_rx) = mpsc::unbounded_channel::<DBEvent>();
    let user_ev_tx2: UnboundedSender<UserEvent> = user_ev_tx.clone();
    let db_ev_tx2: UnboundedSender<DBEvent> = db_ev_tx.clone();

    // create arch_io
    let arch_io:ArchiveIO = ArchiveIO::new(db_ev_tx);

    // create db instance and load
    let mut db:Mem = Mem::new(&arch_ev_tx).await;

    // set ctrl+c handler
    setup_ctrl_c_handler(user_ev_tx);

    // create stdin thread
    create_input_io_thread(user_ev_tx2);

    while let Some(i ) = user_ev_rx.recv().await{
        match i {
            UserEvent::Input(input) => build_and_exec_command(&mut db, input, &tx_db).await,
            UserEvent::Shutdown => terminate_with_write(&arch_io, &mut db).await,
            UserEvent::ArchRead => {
                let str_data:String = match arch_io.read_snapshot().await{
                    Ok(s) => s,
                    Err(e) => {
                        eprint!("{e}");
                        return;
                    }
                };

                db.load_into_mem(str_data);
            },
            UserEvent::ArchWrite(data) => {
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

fn create_input_io_thread(tx:UnboundedSender<UserEvent>){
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
    });
}

async fn build_and_exec_command(db: &mut Mem, input:String, tx: &UnboundedSender<UserEvent>){
    // waits for input and stores in Vec
    let input_recv:String = input;
    let args:Vec<&str> = input_recv.trim().split(" ").collect();
    // builds and executes command
    let cmd:Command = Command::new(&args);
    match &mut db.exec(cmd, tx).await{
        Ok(msg) => {println!("{msg}")},
        Err(err_msg) => {eprintln!("Error: {err_msg}")}
    };
}

fn setup_ctrl_c_handler(tx:UnboundedSender<UserEvent>){
     match ctrlc::set_handler(move|| {
        if let Err(e) = tx.send(UserEvent::Shutdown){
            eprintln!("Unable to safely exit after forced termination due to error: {e}.\tTry command EXIT instead.")
        }
    }) {
        Ok(_b) => (),
        Err(e) => eprintln!("Unable to listen to CTRL+C due to error: {e}.\t Use EXIT command to terminate.")
    };
}

fn start_db_channel(mut db:Mem, ar_tx:UnboundedSender<ArchEvent>, utx:UnboundedSender<UserEvent>, mut rx: UnboundedReceiver<DBEvent>){
    tokio::spawn(async move{
        let moved_utx:UnboundedSender<UserEvent> = utx;
        let moved_ar_tx:UnboundedSender<ArchEvent> = ar_tx;
        let mut moved_db: Mem = db;
        while let Some(e) = rx.recv().await{
            match e{
                DBEvent::Exec(cmd) => {
                    match &moved_db.exec(cmd, &moved_ar_tx, &moved_utx).await{
                        Ok(msg) => {println!("{msg}")},
                        Err(err_msg) => {eprintln!("Error: {err_msg}")}
                    }
                },
                DBEvent::WriteRes => (),
                DBEvent::ReadRes(s) => {
                    db.load_into_mem(s);
                }
            }
        }
    });   
}

fn start_arch_channel(arch_io:ArchiveIO, mut rx:UnboundedReceiver<ArchEvent>){
    tokio::spawn(async move{
        let moved_arch_io:ArchiveIO = arch_io;
        while let Some(e) = rx.recv().await{
            match e{
                ArchEvent::ReadReq => {
                    match &moved_arch_io.read_snapshot().await{
                        Ok(()) => (),
                        Err(e) => {eprintln!("{e}");}
                    }
                },
                ArchEvent::WriteReq(s) => {
                    match &moved_arch_io.write_snapshot(s).await {
                        Ok(()) => (),
                        Err(e) => {eprint!("{e}");}
                    }
                }
            }
        }
    });
}

fn start_user_channel()