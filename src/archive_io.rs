use std::{env};

use tokio::sync::mpsc::{UnboundedSender, WeakUnboundedSender};

use crate::{
    file_handler::{FileHandler, FileHandlerError},
    file_op::{write_file, read_file, FileOpError},
    mem::{DBEvent, WriteFor, ReadFor}
};

pub enum ArchError{
    Write{msg:String},
    Read{msg:String}
}

pub enum ArchEvent{
    ReadReq{purpose: ReadFor},
    WriteReq{msg: String, purpose:WriteFor}
}
pub struct ArchiveIO{
    sn_reader: FileHandler,
    sn_writer: FileHandler,
    aof_fh:FileHandler,
}

impl ArchiveIO{
    pub fn new()->ArchiveIO{
        let file_path:String = env::var("archive_path").unwrap_or_else(|_| String::from("archive/snapshot.json"));
        let sn_writer:FileHandler = FileHandler::new(&file_path, true, false, true, true);
        let sn_reader:FileHandler = FileHandler::new(&file_path, false, true, false, false);
        let file_path:String = env::var("aof_path").unwrap_or_else(|_| String::from("archive/aof.json"));
        let aof_fh:FileHandler = FileHandler::new(&file_path, true, true, true, true);
        
        ArchiveIO{sn_reader, sn_writer, aof_fh}
    }

    async fn write_snapshot(&self, buf:String, purpose:WriteFor, tx: &UnboundedSender<DBEvent>) -> Result<(), ArchError>{
        let file = match self.sn_writer.get_handle().await {
            Ok(f) => f,
            // retry here
            Err(FileHandlerError::CreateDir { msg }) => return Err(ArchError::Write { msg }),
            Err(FileHandlerError::FileAccess { msg }) => return Err(ArchError::Write { msg }),
            Err(FileHandlerError::FileNotFound { msg }) => return Err(ArchError::Write { msg })
        };

        match write_file(file, buf).await{
            Ok(()) => {
                if let Err(e) = tx.send(DBEvent::WriteRes{purpose}) {
                    // retry here
                    Err(ArchError::Write { msg: e.to_string() })
                } else {
                    Ok(())
                }
            },
            // retry here
            Err(FileOpError::Write { msg }) => Err(ArchError::Write { msg }),
            Err(FileOpError::Read { msg }) => Err(ArchError::Write { msg })
        }
    }

    async fn read_snapshot(&self, tx: &UnboundedSender<DBEvent>, purpose: ReadFor) -> Result<(), ArchError>{
        let file = match self.sn_reader.get_handle().await {
            Ok(f) => f,
            Err(FileHandlerError::CreateDir { msg }) => return Err(ArchError::Read { msg }),
            Err(FileHandlerError::FileAccess { msg }) => return Err(ArchError::Read { msg }),
            Err(FileHandlerError::FileNotFound { msg }) => return Err(ArchError::Read { msg })
        };

        match read_file(file).await{
            Ok(read_info) => {
                if read_info.bytes > 0 {
                    if let Err(e) = tx.send(DBEvent::ReadRes{result: read_info.result, purpose}) {
                        // retry here
                        Err(ArchError::Read { msg: e.to_string() })
                    } else {
                        Ok(())
                    }   
                } else {
                    Err(ArchError::Read{msg: format!("No data found in snapshot file to load.")})
                }
            },
             // retry here
            Err(FileOpError::Write { msg }) => Err(ArchError::Read { msg }),
            Err(FileOpError::Read { msg }) => Err(ArchError::Read { msg })
        }
    }

    pub async fn run_service(&self, e:ArchEvent, tx: &WeakUnboundedSender<DBEvent>){
        let t:UnboundedSender<DBEvent> = match tx.upgrade(){
            Some(a) => a,
            None => return
        };
         match e{
                ArchEvent::ReadReq{purpose} => {
                    match self.read_snapshot(&t, purpose).await{
                        Ok(()) => (),
                        // actually retry here, and communicate error to db upon retrial failure
                        Err(ArchError::Read { msg }) => {eprintln!("Unable to perform snapshot read due to error: {msg}");}
                        Err(ArchError::Write { msg }) => {eprintln!("Unable to perform snapshot read due to error: {msg}");}
                    }
                },
                ArchEvent::WriteReq{msg, purpose} => {
                    match self.write_snapshot(msg, purpose, &t).await {
                        Ok(()) => (),
                        // actually retry here, and communicate error to db upon retrial failure
                        Err(ArchError::Read { msg }) => {eprintln!("Unable to perform snapshot read due to error: {msg}");}
                        Err(ArchError::Write { msg }) => {eprintln!("Unable to perform snapshot read due to error: {msg}");}
                    }
                }
            }
    }
}