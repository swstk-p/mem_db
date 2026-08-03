use std::{fs::{self, File, OpenOptions}, path::Path, println};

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

    pub fn get_handle(&self) -> Result<File, String>{
        //create directories
        match self.create_directories(){
            Ok(()) => (),
            Err(e) => return Err(e)
        };
        //return file handler
        match OpenOptions::new().write(self.write).read(self.read).truncate(self.truncate).create(self.create).open(&self.path){
            Ok(f) => Ok(f),
            Err(e) => Err(e.to_string())
        }
    }

    fn create_directories(&self) -> Result<(), String>{
        //create path obj and directories from that
        if let Some(p) = Path::new(&self.path).parent(){
            match fs::create_dir_all(p){
                Ok(()) => Ok(()),
                Err(e) => return Err(e.to_string())
            }
        } else {
            return Err(String::from("Unable to find specified path."))
        }
    }
}