use std::{collections::HashMap, env, time::{Duration, SystemTime, UNIX_EPOCH}};
use serde::{Serialize, Deserialize};

use tokio::{fs::File, sync::mpsc::{UnboundedSender, WeakUnboundedSender}};

use crate::{
    file_handler::{FileHandler, FileHandlerError}, file_op::{FileOpError, read_file, write_file, rename_file}, mem::{DBEvent, ReadFor, WriteFor}
};

pub enum ArchError{
    Write{msg:String},
    Read{msg:String},
    Serialize{msg:String}
} 

pub enum ArchEvent{
    ReadReq{purpose: ReadFor},
    WriteReq{msg: HashMap<String, String>, purpose:WriteFor}
}

#[derive(Serialize, Deserialize)]
struct Snapshot{
    data: HashMap<String, String>,
    timestamp: u128
}
#[derive(Serialize, Deserialize)]
struct AppLifeCycle{
    startup_time:u128,
    shutdown_time:u128,
    clean_reindex:bool
}
#[derive(Serialize, Deserialize)]
struct VersionMetadata{
    current_index:u8
}

pub struct ArchiveIO{
    sn_readers: Vec<FileHandler>,
    sn_writers: Vec<FileHandler>,
    // aof_readers:Vec<FileHandler>,
    // aof_writers:Vec<FileHandler>,
    app_time_reader:FileHandler,
    app_time_writer:FileHandler,
    sn_version_reader:FileHandler,
    sn_version_writer:FileHandler,
    max_slots:u8,
    current_index:u8
}

impl ArchiveIO{
    pub async fn new()->ArchiveIO{
        let mut max_slots:u8 = env::var("max_archive_slots").unwrap_or_else(|_| String::from("3")).parse().unwrap();
        if max_slots < 3{
            max_slots = 3;
        } else if max_slots > 253 {
            max_slots = 253;
        }
        // snapshot writers and readers
        let dir:String = env::var("snapshots_dir").unwrap_or_else(|_| String::from("archive/snapshots/"));
        let mut sn_readers:Vec<FileHandler> = Vec::new();
        let mut sn_writers:Vec<FileHandler> = Vec::new();
        for i in 0..max_slots{
            let name:String = format!("{predir}00{index}.json", predir=dir, index=i);
            let writer:FileHandler = FileHandler::new(&name, true, false, true, true);
            let reader:FileHandler = FileHandler::new(&name, false, true, false, false);
            sn_writers.push(writer);
            sn_readers.push(reader);
        }
        // aof writers and readers
        // let dir:String = env::var("aof_dir").unwrap_or_else(|_| String::from("archive/aof/"));
        // let mut aof_readers:Vec<FileHandler> = Vec::new();
        // let mut aof_writers:Vec<FileHandler> = Vec::new();
        // for i in 0..max_slots{
        //     let name:String = format!("{predir}00{index}.json", predir=dir, index=i);
        //     let writer:FileHandler = FileHandler::new(&name, true, false, true, true);
        //     let reader:FileHandler = FileHandler::new(&name, false, true, false, false);
        //     aof_writers.push(writer);
        //     aof_readers.push(reader);
        // }
        // remaining file handlers
        let path:String = env::var("runtime_info_path").unwrap_or_else(|_| String::from("archive/metadata/runtime_info.json"));
        let app_time_reader:FileHandler = FileHandler::new(&path, false, true, false, false);
        let app_time_writer:FileHandler = FileHandler::new(&path, true, false, true, true);
        let path:String = env::var("metadata_path").unwrap_or_else(|_| String::from("archive/metadata/metadata.json"));
        let sn_version_writer:FileHandler = FileHandler::new(&path, true, false, true, true);
        let sn_version_reader:FileHandler = FileHandler::new(&path, false, true, false, false);

        // let mut a = ArchiveIO{sn_readers, sn_writers, aof_readers, aof_writers, app_time_reader, app_time_writer, sn_version_reader, sn_version_writer, max_slots, current_index:0};
        let mut a = ArchiveIO{sn_readers, sn_writers, app_time_reader, app_time_writer, sn_version_reader, sn_version_writer, max_slots, current_index:0};

        a.calculate_latest_index(true).await;
        a
    }

    async fn write_snapshot(&mut self, buf:HashMap<String, String>, purpose:WriteFor, tx: &UnboundedSender<DBEvent>) -> Result<(), ArchError>{
        let write_index:u8 = (self.current_index + 1) % self.max_slots;
        let timestamp:Duration = SystemTime::now().duration_since(UNIX_EPOCH).expect("Time went backwards");
        let write_snapshot:Snapshot = Snapshot{data:buf, timestamp: timestamp.as_millis()};
        let ser_data:String = match serde_json::to_string(&write_snapshot){
            Ok(msg)=> {
                msg
            },
            Err(err)=> return Err(ArchError::Serialize { msg: err.to_string() })
        };
        let file = match self.sn_writers[usize::from(write_index)].get_handle().await {
            Ok(f) => f,
            // retry here
            Err(FileHandlerError::CreateDir { msg }) => return Err(ArchError::Write { msg }),
            Err(FileHandlerError::FileAccess { msg }) => return Err(ArchError::Write { msg }),
            Err(FileHandlerError::FileNotFound { msg }) => return Err(ArchError::Write { msg })
        };

        match write_file(file, ser_data).await{
            Ok(()) => {
                self.current_index = write_index;
                match self.write_version_metadata().await{
                    Ok(()) => (),
                    Err(_) => ()
                }
                match purpose{
                    WriteFor::Shutdown => {
                        match self.perform_shutdown_snapshot_reindex().await{
                            Ok(()) => {
                                self.current_index = self.max_slots - 1;
                                match self.write_version_metadata().await{
                                    Ok(()) => (),
                                    Err(ArchError::Read { msg }) => {
                                        eprintln!("Error while updating version metadata: {msg}");
                                        ()
                                    },
                                    Err(ArchError::Write { msg }) => {
                                        eprintln!("Error while updating version metadata: {msg}");
                                        ()
                                    },
                                    Err(ArchError::Serialize { msg }) => {
                                        eprintln!("Error while updating version metadata: {msg}");
                                        ()
                                    },
                                }
                                match self.set_app_lifecycle(true).await{
                                    Ok(()) => (),
                                    Err(e) => {eprint!("{e}");}
                                };
                            },
                            Err(e) => {eprint!("{e}");}
                        };
                    },
                    _ => ()
                };
                if let Err(e) = tx.send(DBEvent::WriteRes{purpose}) {
                    // retry here
                    Err(ArchError::Write { msg: e.to_string() })
                } else {
                    Ok(())
                }
            },
            // retry here
            Err(FileOpError::Write { msg }) => Err(ArchError::Write { msg }),
            Err(FileOpError::Read { msg }) => Err(ArchError::Write { msg }),
            Err(FileOpError::Rename { msg }) => Err(ArchError::Read { msg })
        }
    }

    async fn write_version_metadata(&self) -> Result<(), ArchError>{
        let file = match self.sn_version_writer.get_handle().await {
            Ok(f) => f,
            // retry here
            Err(FileHandlerError::CreateDir { msg }) => return Err(ArchError::Write { msg }),
            Err(FileHandlerError::FileAccess { msg }) => return Err(ArchError::Write { msg }),
            Err(FileHandlerError::FileNotFound { msg }) => return Err(ArchError::Write { msg })
        };
        let v_metadata:VersionMetadata = VersionMetadata { current_index: self.current_index };
        let ser_data:String = match serde_json::to_string(&v_metadata){
            Ok(msg)=> {
                msg
            },
            Err(err)=> return Err(ArchError::Serialize { msg: err.to_string() })
        };
         match write_file(file, ser_data).await{
            Ok(()) => Ok(()),
            // retry here
            Err(FileOpError::Write { msg }) => Err(ArchError::Write { msg }),
            Err(FileOpError::Read { msg }) => Err(ArchError::Write { msg }),
            Err(FileOpError::Rename { msg }) => Err(ArchError::Read { msg }),
        }
    }

    async fn read_snapshot(&self, tx: &UnboundedSender<DBEvent>, purpose: ReadFor) -> Result<(), ArchError>{
        // calculate index here
        let file = match self.sn_readers[usize::from(self.current_index)].get_handle().await {
            Ok(f) => f,
            Err(FileHandlerError::CreateDir { msg }) => return Err(ArchError::Read { msg }),
            Err(FileHandlerError::FileAccess { msg }) => return Err(ArchError::Read { msg }),
            Err(FileHandlerError::FileNotFound { msg }) => return Err(ArchError::Read { msg })
        };

        match read_file(file).await{
            Ok(read_info) => {
                let read_snapshot:Snapshot;
                if read_info.bytes > 0 {
                    read_snapshot = match serde_json::from_str(&read_info.result){
                        Ok(v) => v,
                        Err(e) => {
                            return Err(ArchError::Serialize { msg: e.to_string() });
                        }
                    }
                } else {
                    eprintln!("No previous snapshot found on read: Initializing new snapshot on file.");
                    read_snapshot = Snapshot { data: HashMap::new(), timestamp: 0 };
                }
                if let Err(e) = tx.send(DBEvent::ReadRes{result: read_snapshot.data, purpose}) {
                    // retry here
                    Err(ArchError::Read { msg: e.to_string() })
                } else {
                    Ok(())
                }
            }
        ,
            // retry here
            Err(FileOpError::Write { msg }) => Err(ArchError::Read { msg }),
            Err(FileOpError::Read { msg }) => Err(ArchError::Read { msg }),
            Err(FileOpError::Rename { msg }) => Err(ArchError::Read { msg }),
        }
    }
    

    pub async fn run_service(&mut self, e:ArchEvent, tx: &WeakUnboundedSender<DBEvent>){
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
                        Err(ArchError::Serialize{msg}) => {eprintln!("Unable to perform snapshot read due to serialize error: {msg}");}
                    }
                },
                ArchEvent::WriteReq{msg, purpose} => {
                    match self.write_snapshot(msg, purpose, &t).await {
                        Ok(()) => (),
                        // actually retry here, and communicate error to db upon retrial failure
                        Err(ArchError::Read { msg }) => {eprintln!("Unable to perform snapshot write due to error: {msg}");}
                        Err(ArchError::Write { msg }) => {eprintln!("Unable to perform snapshot write due to error: {msg}");}
                        Err(ArchError::Serialize{msg}) => {eprintln!("Unable to perform snapshot write due to serialize error: {msg}");}
                    }
                }
            }
    }

    async fn calculate_latest_index(&mut self, startup:bool){
        if startup{
            if self.is_previous_startup_good().await{
                self.current_index = self.max_slots - 1;
            } else {
                eprintln!("Falling back to metadata for recent snapshot identification...");
                match self.get_index_from_metadata().await {
                    Some(i) => {
                        self.current_index = i;
                    },
                    None => {
                        eprintln!("Using the previously selected snapshot instead...");
                        self.current_index = self.max_slots - 1;
                    }
                }
            }
            match self.walk_to_get_latest_timestamp().await{
                Some(i) => {
                    self.current_index =  i;
                },
                None => {
                    eprintln!("Using the previously selected snapshot instead...");
                    ()
                }
            };
        }
    }

    async fn is_previous_startup_good(&self)->bool{
        println!("Conducting integrity check for previous application lifetime status...");
        let file = match self.app_time_reader.get_handle().await {
            Ok(f) => f,
            Err(FileHandlerError::CreateDir { msg }) => {
                eprintln!("Unable to verify previous application lifetime status due to error: {msg}");
                return false;
            },
            Err(FileHandlerError::FileAccess { msg }) => {
                eprintln!("Unable to verify previous application lifetime status due to error: {msg}");
                return false;
            },
            Err(FileHandlerError::FileNotFound { msg }) => {
                eprintln!("Unable to verify previous application lifetime status due to error: {msg}");
                return false;
            }
        };

        let file_string:Result<String, ()>;

        match read_file(file).await{
            Ok(read_info) => {
                if read_info.bytes > 0 {
                    file_string = Ok(read_info.result);
                    ()
                } else {
                    file_string = Err(());
                }
            },
             // retry here
            Err(FileOpError::Write { msg }) => {
                eprintln!("Unable to verify previous application lifetime status due to error: {msg}");
                return false;
            },
            Err(FileOpError::Read { msg }) => {
                eprintln!("Unable to verify previous application lifetime status due to error: {msg}");
                return false;
            },
            Err(FileOpError::Rename { msg }) => {
                eprintln!("Unable to verify previous application lifetime status due to error: {msg}");
                return false;
            }
        };

        match file_string{
            Ok(str_data) => {
                let v:AppLifeCycle = match serde_json::from_str(&str_data){
                    Ok(v) => v,
                    Err(e) => {
                        eprintln!("Unable to verify previous application lifetime status due to error: {e}");
                        return false;
                    }
                };

                let prev_reindex_clean:bool = v.clean_reindex;

                if !prev_reindex_clean{
                    eprintln!("Previous application lifetime cycle integrity check failed.");
                    return false;
                }

                let startup_time:u128 = v.startup_time;
                let shutdown_time:u128 = v.shutdown_time;
                if !(shutdown_time>startup_time){
                    eprintln!("Previous application lifetime cycle integrity check failed.");
                    return false
                }
            },
            Err(()) => {
                eprintln!("Previous application lifetime cycle integrity check failed: Unable to read metadata.");
                return false;
            }
        }
        println!("Previous application lifetime cycle integrity check successful.");
        true
    }

    async fn get_index_from_metadata(&self) -> Option<u8>{
        println!("Obtaining latest snapshot metadata...");
        let file = match self.sn_version_reader.get_handle().await {
            Ok(f) => f,
            Err(FileHandlerError::CreateDir { msg }) => {
                eprintln!("Unable to obtain latest snapshot metadata due to error: {msg}");
                return None;
            },
            Err(FileHandlerError::FileAccess { msg }) => {
                eprintln!("Unable to obtain latest snapshot metadata due to error: {msg}");
                return None;
            },
            Err(FileHandlerError::FileNotFound { msg }) => {
                eprintln!("Unable to obtain latest snapshot metadata due to error: {msg}");
                return None;
            }
        };

        let file_string:Result<String, ()>;

        match read_file(file).await{
            Ok(read_info) => {
                if read_info.bytes > 0 {
                    file_string = Ok(read_info.result);
                    ()
                } else {
                    file_string = Err(());
                }
            },
             // retry here
            Err(FileOpError::Write { msg }) => {
                eprintln!("Unable to obtain latest snapshot metadata due to error: {msg}");
                return None;
            },
            Err(FileOpError::Read { msg }) => {
                eprintln!("Unable to obtain latest snapshot metadata due to error: {msg}");
                return None;
            },
            Err(FileOpError::Rename { msg }) => {
                eprintln!("Unable to obtain latest snapshot metadata due to error: {msg}");
                return None;
            }
        };

         match file_string{
            Ok(str_data) => {
                let v:HashMap<String, String> = match serde_json::from_str(&str_data){
                    Ok(v) => v,
                    Err(e) => {
                        eprintln!("Unable to obtain latest snapshot metadata due to error: {e}");
                        return None;
                    }
                };
                let index:u8 = match v.get("current_index"){
                    Some(a) => {
                        match a.parse(){
                            Ok(v) => v,
                            Err(e) => {
                                eprintln!("Unable to obtain latest snapshot metadata due to error: {e}");
                                return None;
                            }
                        }
                    },
                    None => {
                        eprintln!("Unable to obtain latest snapshot metadata.");
                        return None;
                    }
                };
                if index >= self.max_slots {
                    eprintln!("Invalid metadata for latest snapshot.");
                    return None;
                } else {
                    println!("Successfully obtained netadata on latest snapshot version.");
                    Some(index)
                }
            },
            Err(()) => {
                eprintln!("Failed to obtain latest snapshot metadata: Unable to read metadata.");
                return None;
            }
        }
    }

    async fn walk_to_get_latest_timestamp(&self)->Option<u8>{
        println!("Verifying that the selected snapshot is the most recent...");
        let mut i:u8 = self.max_slots;

        loop{
            let prev_index:usize = usize::from((self.current_index + i - 1) % self.max_slots);
            let next_index:usize = usize::from((self.current_index + i + 1) % self.max_slots);
            let current_index:usize = usize::from((self.current_index + i) % self.max_slots);
            let prev_file = match self.sn_readers[prev_index].get_handle().await {
                Ok(f) => f,
                Err(FileHandlerError::CreateDir { msg }) => {
                    eprintln!("Unable to perform verification for the selected snapshot as the latest due to error: {msg}");
                    return None;
                },
                Err(FileHandlerError::FileAccess { msg }) => {
                    eprintln!("Unable to perform verification for the selected snapshot as the latest due to error: {msg}");
                    return None;
                },
                Err(FileHandlerError::FileNotFound { msg }) => {
                    eprintln!("Unable to perform verification for the selected snapshot as the latest due to error: {msg}");
                    return None;
                }
            };
            let next_file = match self.sn_readers[next_index].get_handle().await {
                Ok(f) => f,
                Err(FileHandlerError::CreateDir { msg }) => {
                    eprintln!("Unable to perform verification for the selected snapshot as the latest due to error: {msg}");
                    return None;
                },
                Err(FileHandlerError::FileAccess { msg }) => {
                    eprintln!("Unable to perform verification for the selected snapshot as the latest due to error: {msg}");
                    return None;
                },
                Err(FileHandlerError::FileNotFound { msg }) => {
                    eprintln!("Unable to perform verification for the selected snapshot as the latest due to error: {msg}");
                    return None;
                }
            };
            let current_file = match self.sn_readers[current_index].get_handle().await {
                Ok(f) => f,
                Err(FileHandlerError::CreateDir { msg }) => {
                    eprintln!("Unable to perform verification for the selected snapshot as the latest due to error: {msg}");
                    return None;
                },
                Err(FileHandlerError::FileAccess { msg }) => {
                    eprintln!("Unable to perform verification for the selected snapshot as the latest due to error: {msg}");
                    return None;
                },
                Err(FileHandlerError::FileNotFound { msg }) => {
                    eprintln!("Unable to perform verification for the selected snapshot as the latest due to error: {msg}");
                    return None;
                }
            };
            let prev_timestamp:Option<u128> = self.get_snapshot_timestamp(prev_file).await;
            let prev_timestamp:u128 = match prev_timestamp{
                Some(i) => i,
                None => {
                    eprintln!("Unable to perform verification for the selected snapshot as the latest due to error: Unable to read required timestamp.");
                    return None;
                }
            };
            let next_timestamp:Option<u128> = self.get_snapshot_timestamp(next_file).await;
            let next_timestamp:u128 = match next_timestamp{
                Some(i) => i,
                None => {
                    eprintln!("Unable to perform verification for the selected snapshot as the latest due to error: Unable to read required timestamp.");
                    return None;
                }
            };
            let current_timestamp:Option<u128> = self.get_snapshot_timestamp(current_file).await;
            let current_timestamp:u128 = match current_timestamp{
                    Some(i) => i,
                    None => {
                        eprintln!("Unable to perform verification for the selected snapshot as the latest due to error: Unable to read required timestamp.");
                        return None;
                    }
            };
            if current_timestamp>prev_timestamp && current_timestamp>next_timestamp{
                match u8::try_from(current_index){
                    Ok(v) => {
                        if self.current_index == v{
                            println!("Successfully verified that the selected snapshot is the most recent one.");
                        } else{
                            println!("Unable to verify that the selected snapshot is the most recent one. Choosing another snapshot based on the timestamp.");
                        }
                        return Some(v)
                    },
                    Err(e) => {
                        eprintln!("Unable to perform verification for the selected snapshot as the latest due to error: {e}.");
                        return None;
                    }
                };
            } else if prev_timestamp > current_timestamp && i > 0{
                i = i - 1;
            } else if prev_timestamp > current_timestamp {
                i = self.max_slots - 1;
            } else  {
                i = (i + 1) % self.max_slots;
            }
        };
    }

    async fn get_snapshot_timestamp(&self, file:File)->Option<u128>{
        let file_string:Result<String, ()>;
        match read_file(file).await{
                Ok(read_info) => {
                    if read_info.bytes > 0 {
                        file_string = Ok(read_info.result);
                        ()
                    } else {
                        eprint!("No information found on attempt to read timestamp.");
                        file_string = Err(());
                    }
                },
                // retry here
                Err(FileOpError::Write { msg }) => {
                    eprint!("Error on attempt to read timestamp: {msg}");
                    return None;
                },
                Err(FileOpError::Read { msg }) => {
                    eprint!("Error on attempt to read timestamp: {msg}");
                    return None;
                },
                Err(FileOpError::Rename { msg }) => {
                    eprint!("Error on attempt to read timestamp: {msg}");
                    return None;
                }
            };
            match file_string{
                Ok(str_data) => {
                    let v:Snapshot = match serde_json::from_str(&str_data){
                        Ok(v) => v,
                        Err(e) => {
                            eprint!("Unable to read snapshot on attempt to read file due to error: {e}. Initializing a new snapshot instead.");
                            Snapshot { data: HashMap::new(), timestamp: 0 }
                        }
                    };
                    let timestamp:u128 = v.timestamp;
                    return Some(timestamp);
                },
                Err(()) => {
                    eprintln!("Failed to read timestamp: Unable to read.");
                    return None;
                }
            };
    }

    pub async fn set_app_lifecycle(&self, shutdown:bool)->Result<(), String>{
        if shutdown{
            println!("Setting app lifecycle status during shutdown...");
        } else{
            println!("Setting app lifecycle status during startup...");
        }
        let file = match self.app_time_reader.get_handle().await {
            Ok(f) => f,
            Err(FileHandlerError::CreateDir { msg}) => return Err(format!("Unable to set app timestamp due to error: {msg}")),
            Err(FileHandlerError::FileAccess { msg}) => return Err(format!("Unable to set app timestamp due to error: {msg}")),
            Err(FileHandlerError::FileNotFound { msg}) => return Err(format!("Unable to set app timestamp due to error: {msg}"))
        };

        let file_string:Result<String, ()>;

        match read_file(file).await{
            Ok(read_info) => {
                if read_info.bytes > 0 {
                    file_string = Ok(read_info.result);
                    ()
                } else {
                    file_string = Err(());
                }
            },
             // retry here
            Err(FileOpError::Write { msg }) => return Err(format!("Unable to set app timestamp due to error: {msg}")),
            Err(FileOpError::Read { msg }) => return Err(format!("Unable to set app timestamp due to error: {msg}")),
            Err(FileOpError::Rename { msg }) => return Err(format!("Unable to set app timestamp due to error: {msg}"))
        };

        let mut app_life_cycle:AppLifeCycle = match file_string{
            Ok(str_data) => {
                match serde_json::from_str(&str_data){
                    Ok(a) => a,
                    Err(e) => {
                        eprintln!("Unable to read previous app timestamp due to error: {e}. Initialzed a new timestamp instead.");
                        AppLifeCycle { startup_time: 0, shutdown_time: 0, clean_reindex: false }
                    }
                }
            },
            Err(()) => {
                eprintln!("Unable to read previous app timestamp due to error: Unable to find app timestamp on file read. Initialzed a new timestamp instead.");
                AppLifeCycle { startup_time: 0, shutdown_time: 0, clean_reindex: false }
            }
        };
        let timestamp:Duration = SystemTime::now().duration_since(UNIX_EPOCH).expect("Time went backwards");
        if shutdown{
            app_life_cycle.shutdown_time = timestamp.as_millis();
            app_life_cycle.clean_reindex = true;
        } else {
            app_life_cycle.startup_time = timestamp.as_millis();
            app_life_cycle.clean_reindex = false;
        };
        
        let file = match self.app_time_writer.get_handle().await {
            Ok(f) => f,
            // retry here
            Err(FileHandlerError::CreateDir { msg }) => return Err(format!("Unable to set app timestamp due to error: {msg}")),
            Err(FileHandlerError::FileAccess { msg }) => return Err(format!("Unable to set app timestamp due to error: {msg}")),
            Err(FileHandlerError::FileNotFound { msg }) => return Err(format!("Unable to set app timestamp due to error: {msg}"))
        };
        let ser_data:String = match serde_json::to_string(&app_life_cycle){
            Ok(msg)=> {
                msg
            },
            Err(err)=> return Err(format!("Unable to set app timestamp due to error: {err}"))
        };
         match write_file(file, ser_data).await{
            Ok(()) => {
                println!("Successfully set app lifetime status.");
                Ok(())
            },
            // retry here
            Err(FileOpError::Write { msg }) => Err(format!("Unable to set app timestamp due to error: {msg}")),
            Err(FileOpError::Read { msg }) => Err(format!("Unable to set app timestamp due to error: {msg}")),
            Err(FileOpError::Rename { msg }) => Err(format!("Unable to set app timestamp due to error: {msg}"))
            
        }
    }

    async fn perform_shutdown_snapshot_reindex(&self)->Result<(), String>{
        println!("Performing snapshot reindexing on shutdown...");
        let reindex_offset:u8 = (self.max_slots - 1) - self.current_index;
        if reindex_offset==0{
            println!("No need to reindex snapshots due as the current snapshots are already in required order.");
            return Ok(());
        };
        let mut total_success:bool = true;
        let dir:String = env::var("snapshots_dir").unwrap_or_else(|_| String::from("archive/snapshots/"));
        for i in 0..self.max_slots{
            let old_name:String = format!("{predir}00{index}.json", predir=dir, index=i);
            let new_name:String = format!("{predir}00{index}temp.json", predir=dir, index=(i+reindex_offset)%self.max_slots);
            match rename_file(old_name, new_name).await{
                Ok(_a) => (),
                Err(FileOpError::Write { msg }) => {
                    eprintln!("Error during shutdown reindex operation: {msg}");
                    total_success = false;
                },
                Err(FileOpError::Read { msg }) => {
                    eprintln!("Error during shutdown reindex operation: {msg}");
                    total_success = false;
                },
                Err(FileOpError::Rename { msg }) => {
                    eprintln!("Error during shutdown reindex operation: {msg}");
                    total_success = false;
                }
            }
        }
        if !total_success{
            return Err(format!("File reindex operation failed."));
        }
        for i in 0..self.max_slots{
            let old_name:String = format!("{predir}00{index}temp.json", predir=dir, index=i);
            let new_name:String = format!("{predir}00{index}.json", predir=dir, index=i);
            match rename_file(old_name, new_name).await{
                Ok(_a) => (),
                Err(FileOpError::Write { msg }) => {
                    eprintln!("Error during shutdown reindex operation: {msg}");
                    total_success = false;
                },
                Err(FileOpError::Read { msg }) => {
                    eprintln!("Error during shutdown reindex operation: {msg}");
                    total_success = false;
                },
                Err(FileOpError::Rename { msg }) => {
                    eprintln!("Error during shutdown reindex operation: {msg}");
                    total_success = false;
                }
            }
        }
        if total_success{
            println!("Successfully reindexed snapshots in correct order.");
            Ok(())
        } else {
            Err(format!("File reindex operation failed."))
        }
    }
}