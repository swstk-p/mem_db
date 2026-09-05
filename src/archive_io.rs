use std::{env, fs::File};

use crate::{
    file_handler::FileHandler,
    file_op::{write_file, read_file}
};

#[derive(Default)]
pub struct ArchiveIO{
    sn_reader: FileHandler,
    sn_writer: FileHandler,
    aof_fh:FileHandler
}

impl ArchiveIO{
    pub fn new()->impl Future<Output = ArchiveIO>{
        async{
            let file_path:String = env::var("archive_path").unwrap_or_else(|_| String::from("archive/snapshot.json"));
            let sn_writer:FileHandler = FileHandler::new(&file_path, true, false, true, true);
            let sn_reader:FileHandler = FileHandler::new(&file_path, false, true, false, false);
            let file_path:String = env::var("aof_path").unwrap_or_else(|_| String::from("archive/aof.json"));
            let aof_fh:FileHandler = FileHandler::new(&file_path, true, true, true, true);
            
            ArchiveIO{sn_reader, sn_writer, aof_fh}
        }
    }

    pub async fn write_snapshot(&self, buf:String) -> Result<(), String>{
        let file = match self.sn_writer.get_handle().await {
            Ok(f) => f,
            Err(e) => return Err(e)
        };

        write_file(file, buf).await
    }

    pub async fn read_snapshot(&self) -> Result<String, String>{
        let file = match self.sn_reader.get_handle().await {
            Ok(f) => f,
            Err(e) => return Err(e)
        };

        read_file(file).await
    }
}