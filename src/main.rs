mod mem;
mod command;
mod file_handler;
mod file_op;
mod archive_io;
mod user_input;
mod task_manager;

use mem::{DBEvent};
use command::{Command, CommandTypes};
use archive_io::{ArchEvent};
use user_input::{UserInputEvent};
use task_manager::{TaskManager, TaskEvent};

#[tokio::main(flavor="current_thread")]
async fn main(){
    let mut task_manager:TaskManager = TaskManager::new();
    task_manager.start_services().await;
}