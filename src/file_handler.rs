// use std::{fs::{self, File, OpenOptions}, path::Path, println};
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

impl FileHandler{
    pub fn new(path:&str, write:bool, read:bool, truncate:bool, create:bool) -> FileHandler{
        FileHandler { read, write, truncate, create, path: String::from(path) }
    }

    pub fn get_handle(&self) ->  impl Future<Output = Result<File, String>>{
        async{
            //create directories
            match self.create_directories().await{
                Ok(()) => (),
                Err(e) => return Err(e)
            };
            //return file handler
            match OpenOptions::new().write(self.write).read(self.read).truncate(self.truncate).create(self.create).open(&self.path).await {
                Ok(f) => Ok(f),
                Err(e) => Err(e.to_string())
            }
        }
    }

    fn create_directories(&self) -> impl Future<Output = Result<(), String>>{
        async{
            //create path obj and directories from that
            if let Some(p) = Path::new(&self.path).parent(){
                match fs::create_dir_all(p).await{
                    Ok(()) => (),
                    Err(e) => return Err(e.to_string())
                };
                match OpenOptions::new().write(true).create(true).open(&self.path).await{
                    Ok(_f) => Ok(()),
                    Err(e) => return Err(e.to_string())
                }
            } else {
                Err(String::from("Unable to find specified path."))
            }
        }
    }
}