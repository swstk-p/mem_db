use std::{path::Path};
use tokio::{fs::{self, OpenOptions, File}};

#[derive(Default)]
pub struct FileHandler{
    read:bool,
    write:bool,
    truncate:bool,
    create:bool,
    path:String
}

pub enum FileHandlerError{
    CreateDir{msg:String},
    FileAccess{msg:String},
    FileNotFound{msg:String}
}

impl FileHandler{
    pub fn new(path:&str, write:bool, read:bool, truncate:bool, create:bool) -> FileHandler{
        FileHandler { read, write, truncate, create, path: String::from(path) }
    }

    pub async fn get_handle(&self) ->  Result<File, FileHandlerError>{
        //create directories
        match self.create_directories().await{
            Ok(()) => (),
            Err(e) => return Err(e)
        };
        //return file handler
        match OpenOptions::new().write(self.write).read(self.read).truncate(self.truncate).create(self.create).open(&self.path).await {
            Ok(f) => Ok(f),
            Err(e) => Err(FileHandlerError::FileAccess { msg: e.to_string() })
        }
    }

    async fn create_directories(&self) -> Result<(), FileHandlerError>{
        //create path obj and directories from that
        if let Some(p) = Path::new(&self.path).parent(){
            match fs::create_dir_all(p).await{
                Ok(()) => (),
                Err(e) => return Err(FileHandlerError::CreateDir { msg: e.to_string() })
            };
            match OpenOptions::new().write(true).create(true).open(&self.path).await{
                Ok(_f) => Ok(()),
                Err(e) => return Err(FileHandlerError::FileNotFound { msg: e.to_string() })
            }
        } else {
            Err(FileHandlerError::FileNotFound { msg: String::from("File not found in specified path.") })
        }
    }
}