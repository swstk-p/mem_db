use std::{eprintln};
use tokio::{sync::mpsc::{self, UnboundedReceiver, UnboundedSender}, task};

mod mem;
mod command;
mod file_handler;
mod file_op;
mod archive_io;
mod user_input;

use mem::{Mem, DBEvent};
use command::{Command, CommandTypes};
use archive_io::{ArchiveIO, ArchEvent, ArchError};
use user_input::{UserInput, UserEvent};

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
    // create arch_io and start service
    let arch_io:ArchiveIO = ArchiveIO::new(db_ev_tx);
    let arch_handle:task::JoinHandle<()> = start_arch_channel(arch_io, arch_ev_rx);

    println!("starting db channel...");
    // create db instance and start service
    let db:Mem = Mem::new(&arch_ev_tx);
    let db_handle:task::JoinHandle<()> = start_db_channel(db, arch_ev_tx, user_ev_tx, db_ev_rx);

    // set user input instance
    let user_ipnut:UserInput = UserInput::new(user_ev_tx3, user_ev_tx2, db_ev_tx2);

    println!("starting user channel...\n");
    // start user service
    let user_handle:task::JoinHandle<()> = start_user_input_channel(user_ipnut, user_ev_rx);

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

fn start_db_channel(db:Mem, ar_tx:UnboundedSender<ArchEvent>, utx:UnboundedSender<UserEvent>, mut rx: UnboundedReceiver<DBEvent>) -> task::JoinHandle<()>{
    tokio::spawn(async move{
        let moved_utx:UnboundedSender<UserEvent> = utx;
        let moved_ar_tx:UnboundedSender<ArchEvent> = ar_tx;
        let mut moved_db: Mem = db;
        while let Some(e) = rx.recv().await{
            let shutdown:bool = moved_db.run_service(e, &moved_ar_tx, &moved_utx).await;
            if shutdown{
                break;
            }
        }
    })
}

fn start_arch_channel(arch_io:ArchiveIO, mut rx:UnboundedReceiver<ArchEvent>) -> task::JoinHandle<()>{
    tokio::spawn(async move{
        let moved_arch_io:ArchiveIO = arch_io;
        while let Some(e) = rx.recv().await{
           moved_arch_io.run_service(e).await;
        }
    })
}

fn start_user_input_channel(user_input:UserInput, mut rx:UnboundedReceiver<UserEvent>) -> task::JoinHandle<()>{
    tokio::spawn(async move{
        let moved_user_input:UserInput = user_input;
        while let Some(e) = rx.recv().await{
            moved_user_input.run_service(e).await;
        }
    })
}