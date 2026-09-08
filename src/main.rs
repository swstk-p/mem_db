use std::{eprintln, io::stdin, process::exit, thread};
use tokio::{sync::mpsc::{self, UnboundedReceiver, UnboundedSender}, task::JoinHandle};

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
    WriteAndShutdown
}

#[tokio::main(flavor="current_thread")]
async fn main(){
     // create transmistters, receiver for message passing channel
    let (user_ev_tx, user_ev_rx) = mpsc::unbounded_channel::<UserEvent>();
    let (arch_ev_tx, arch_ev_rx) = mpsc::unbounded_channel::<ArchEvent>();
    let (db_ev_tx, db_ev_rx) = mpsc::unbounded_channel::<DBEvent>();
    let user_ev_tx2: UnboundedSender<UserEvent> = user_ev_tx.clone();
    let user_ev_tx3: UnboundedSender<UserEvent> = user_ev_tx.clone();
    let db_ev_tx2: UnboundedSender<DBEvent> = db_ev_tx.clone();

    println!("starting arch channel...");
    // create arch_io
    let arch_io:ArchiveIO = ArchiveIO::new(db_ev_tx);
    let arch_handle:JoinHandle<()> = start_arch_channel(arch_io, arch_ev_rx);

    println!("starting db channel...");
    // create db instance and load
    let db:Mem = Mem::new(&arch_ev_tx).await;
    let db_handle:JoinHandle<()> = start_db_channel(db, arch_ev_tx, user_ev_tx, db_ev_rx);

    println!("setting up ctrl c handler...");
    // set ctrl+c handler
    setup_ctrl_c_handler(user_ev_tx2);

    println!("setting input thread...");
    // create stdin thread
    create_input_io_thread(user_ev_tx3);

    println!("starting user channel...");
    let user_handle:JoinHandle<()> = start_user_channel(db_ev_tx2, user_ev_rx);

    let (arch_res, db_res, user_res) = tokio::join!(arch_handle, db_handle, user_handle);
    if let Err(e) = arch_res{
        eprintln!("{e}");
    }
    if let Err(e) = db_res{
        eprintln!("{e}");
    }
    if let Err(e) = user_res{
        eprintln!("{e}");
    }

}

// async fn terminate_with_write(arch_io: &ArchiveIO, db: &mut Mem) {
//     match db.get_ser_data(){
//         Ok(data) => {
//             match arch_io.write_snapshot(data).await {
//                 Ok(_a) => (),
//                 Err(e) => {
//                     eprint!("{e}");
//                     return;
//                 }
//             };
//         },
//         Err(e) => {
//             eprintln!("Unable to write to snapshot due to error: {e}");
//         }
//     };
//     println!("\nExiting...");
//     exit(0);
// }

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

fn build_and_exec_command(input:String, tx: &UnboundedSender<DBEvent>){
    // waits for input and stores in Vec
    let input_recv:String = input;
    let args:Vec<&str> = input_recv.trim().split(" ").collect();
    // builds and executes command
    let cmd:Command = Command::new(&args);
    if let Err(e) = tx.send(DBEvent::Exec(cmd)){
        eprintln!("{e}");
    }
}

fn setup_ctrl_c_handler(tx:UnboundedSender<UserEvent>){
     match ctrlc::set_handler(move|| {
        if let Err(e) = tx.send(UserEvent::WriteAndShutdown){
            eprintln!("Unable to safely exit after forced termination due to error: {e}.\tTry command EXIT instead.")
        }
    }) {
        Ok(_b) => (),
        Err(e) => eprintln!("Unable to listen to CTRL+C due to error: {e}.\t Use EXIT command to terminate.")
    };
}

fn start_db_channel(db:Mem, ar_tx:UnboundedSender<ArchEvent>, utx:UnboundedSender<UserEvent>, mut rx: UnboundedReceiver<DBEvent>) -> JoinHandle<()>{
    tokio::spawn(async move{
        let moved_utx:UnboundedSender<UserEvent> = utx;
        let moved_ar_tx:UnboundedSender<ArchEvent> = ar_tx;
        let mut moved_db: Mem = db;
        while let Some(e) = rx.recv().await{
            moved_db.run_service(e, &moved_ar_tx, &moved_utx).await;
        }
    })
}

fn start_arch_channel(arch_io:ArchiveIO, mut rx:UnboundedReceiver<ArchEvent>) -> JoinHandle<()>{
    tokio::spawn(async move{
        let moved_arch_io:ArchiveIO = arch_io;
        while let Some(e) = rx.recv().await{
           moved_arch_io.run_service(e).await;
        }
    })
}

fn start_user_channel(db_tx:UnboundedSender<DBEvent>, mut rx:UnboundedReceiver<UserEvent>) -> JoinHandle<()>{
    tokio::spawn(async move{
        let moved_db_tx:UnboundedSender<DBEvent> = db_tx;
        while let Some(e) = rx.recv().await{
        match e {
            UserEvent::Shutdown => {
                exit(0);
            },
            UserEvent::WriteAndShutdown => {
                if let Err(e) = &moved_db_tx.send(DBEvent::ExtWriteReq){
                    eprint!("{e}");
                }
            },
            UserEvent::Input(input) => {
                build_and_exec_command(input, &moved_db_tx);
            }
        }
       } 
    })
}