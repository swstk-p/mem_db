mod mem;
mod command;
mod file_handler;
mod file_op;
mod archive_io;
mod user_input;
mod task_manager;
mod automatic_persistence;
mod server;

use mem::{DBEvent};
use command::{Command, CommandTypes};
use archive_io::{ArchEvent};
use task_manager::{TaskManager, TaskEvent};
use server::{Server};

#[tokio::main(flavor="current_thread")]
async fn main(){
    dotenvy::dotenv().ok();
    let mut task_manager:TaskManager = TaskManager::new().await;
    task_manager.start_services().await;
}