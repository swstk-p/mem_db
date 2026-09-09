use std::{env};

use tokio::sync::mpsc::UnboundedSender;

use crate::{
    file_handler::FileHandler,
    file_op::{write_file, read_file, FileReadInfo},
    mem::{DBEvent}
};

pub enum ArchEvent{
    ReadReq,
    WriteReq{msg: String, shutdown:bool}
}
pub struct ArchiveIO{
    sn_reader: FileHandler,
    sn_writer: FileHandler,
    aof_fh:FileHandler,
    tx: UnboundedSender<DBEvent>
}

impl ArchiveIO{
    pub fn new(tx: UnboundedSender<DBEvent>)->ArchiveIO{
        let file_path:String = env::var("archive_path").unwrap_or_else(|_| String::from("archive/snapshot.json"));
        let sn_writer:FileHandler = FileHandler::new(&file_path, true, false, true, true);
        let sn_reader:FileHandler = FileHandler::new(&file_path, false, true, false, false);
        let file_path:String = env::var("aof_path").unwrap_or_else(|_| String::from("archive/aof.json"));
        let aof_fh:FileHandler = FileHandler::new(&file_path, true, true, true, true);
        
        ArchiveIO{sn_reader, sn_writer, aof_fh, tx}
    }

    async fn write_snapshot(&self, buf:String, shutdown:bool) -> Result<(), String>{
        let file = match self.sn_writer.get_handle().await {
            Ok(f) => f,
            Err(e) => return Err(e)
        };

        match write_file(file, buf).await{
            Ok(()) => {
                if let Err(e) = self.tx.send(DBEvent::WriteRes{shutdown: shutdown}) {
                    Err(e.to_string())
                } else {
                    Ok(())
                }
            },
            Err(e) => Err(e)
        }
    }

    async fn read_snapshot(&self) -> Result<(), String>{
        let file = match self.sn_reader.get_handle().await {
            Ok(f) => f,
            Err(e) => return Err(e)
        };

        match read_file(file).await{
            Ok(read_info) => {
                if read_info.bytes > 0 {
                    if let Err(e) = self.tx.send(DBEvent::ReadRes(read_info.result)) {
                        Err(e.to_string())
                    } else {
                        Ok(())
                    }   
                } else {
                    Err(format!("No data found in snapshot file to load."))
                }
            },
            Err(e) => Err(e)
        }
    }

    pub async fn run_service(&self, e:ArchEvent){
         match e{
                ArchEvent::ReadReq => {
                    match self.read_snapshot().await{
                        Ok(()) => (),
                        Err(e) => {eprintln!("{e}");}
                    }
                },
                ArchEvent::WriteReq{shutdown, msg} => {
                    match self.write_snapshot(msg, shutdown).await {
                        Ok(()) => (),
                        Err(e) => {eprint!("{e}");}
                    }
                }
            }
    }
}