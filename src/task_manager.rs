use tokio::{sync::mpsc::{self, UnboundedReceiver, UnboundedSender, WeakUnboundedSender}, task::{self, JoinHandle}, join, select};
use tokio_stream::{StreamExt, wrappers::IntervalStream};

use crate::{archive_io::{ArchEvent, ArchiveIO}, automatic_persistence::AutomaticPersistence, mem::{DBEvent, Mem, WriteFor}, task_manager::TaskEvent::{BeginShutdown, PeriodicSnapshot, SafeShutdown}, user_input::{UserInput, UserInputEvent}, server::{Server, ServerEvent}};

pub enum TaskEvent{
    BeginShutdown,
    SafeShutdown,
    PeriodicSnapshot,
    InitialLoadComplete
}

struct Senders{
    user_input_tx: UnboundedSender<UserInputEvent>,
    pub db_tx: UnboundedSender<DBEvent>,
    arch_io_tx: UnboundedSender<ArchEvent>,
    net_tx: UnboundedSender<ServerEvent>,
    tx: UnboundedSender<TaskEvent>,
}

struct Receivers{
    user_input_rx: UnboundedReceiver<UserInputEvent>,
    db_rx: UnboundedReceiver<DBEvent>,
    arch_io_rx: UnboundedReceiver<ArchEvent>,
    rx: UnboundedReceiver<TaskEvent>
}

struct Components{
    user_input:UserInput,
    db: Mem,
    arch_io: ArchiveIO,
    server:Server
}

struct Protocol{
    txs: Option<Senders>,
    auto_persistence_task: Option<JoinHandle<()>>
}

struct Spawner{
}

pub struct TaskManager{
    components: Option<Components>,
    senders: Option<Senders>,
    receivers: Option<Receivers>,
}

impl Components{
    async fn new(s: &mut Senders, net_rx: UnboundedReceiver<ServerEvent>)->Self{
        println!("initializing archive interface...");
        // create arch_iso
        let arch_io:ArchiveIO = ArchiveIO::new().await;

        println!("initializing db...");
        // create db instance
        let db:Mem = Mem::new(&s.arch_io_tx);

        //initialize user_input
        println!("Initializing user input...");
        let user_input:UserInput = UserInput::new(s.user_input_tx.downgrade(), s.user_input_tx.downgrade());

        //initialize network server
        println!("Initializing network server...");
        let server:Server = match Server::new(net_rx).await{
            Ok(s) => s,
            Err(e) => {
                eprint!("{e}");
                panic!();
            }
        };

        Components{user_input, db, arch_io, server}
    }
}

impl Protocol{
    fn new(txs:Senders, auto_persistence_task:Option<JoinHandle<()>>)->Self{
        Self{txs: Some(txs), auto_persistence_task}
    }

    async fn run(&mut self, e:TaskEvent){
        match self.txs{
            None => {
                eprintln!("Unable to run protocol as channels have already been dropped.");
                return;
            },
            _ => ()
        };
        match e{
            SafeShutdown => {
                match self.auto_persistence_task.take(){
                    Some(t) => {
                        t.abort();
                    },
                    None => ()
                };
                if let Some(txs) = self.txs.take(){
                    let Senders{..} = txs;
                }
            },
            BeginShutdown => {
                if let Err(e) = &self.txs.as_ref().unwrap().net_tx.send(ServerEvent::Shutdown){
                    eprintln!("Error in Network Shutdown protocol: {e}");
                }
                if let Err(e) = &self.txs.as_ref().unwrap().db_tx.send(DBEvent::ExtWriteReq { purpose: WriteFor::Shutdown }){
                    eprintln!("Error in Shutdown protocol: {e}");
                };
            },
            PeriodicSnapshot => {
                if let Err(e) = &self.txs.as_ref().unwrap().db_tx.send(DBEvent::ExtWriteReq { purpose: WriteFor::PeriodicPersistence }){
                    eprintln!("Error in Periodic Snapshot protocol: {e}");
                }
            },
            TaskEvent::InitialLoadComplete => {
                let pp_task:JoinHandle<()> = Spawner::start_periodic_persistence_channel( self.txs.as_mut().unwrap());
                self.auto_persistence_task = Some(pp_task);
            }
        };
    }
}

impl Spawner{
    pub fn start_db_channel(mut db:Mem, senders:&mut Senders, mut rx: UnboundedReceiver<DBEvent>) -> task::JoinHandle<()>{
        let weak_arch_tx: WeakUnboundedSender<ArchEvent> = senders.arch_io_tx.downgrade();
        let weak_tx: WeakUnboundedSender<TaskEvent> = senders.tx.downgrade();

        tokio::spawn(async move{
            while let Some(e) = rx.recv().await{
                db.run_service(e, &weak_arch_tx, &weak_tx).await;
            }
        })
    }

    pub fn start_arch_channel(mut arch_io:ArchiveIO, senders:&mut Senders, mut rx: UnboundedReceiver<ArchEvent>) -> task::JoinHandle<()>{
        let weak_db_tx:WeakUnboundedSender<DBEvent> = senders.db_tx.downgrade();

        tokio::spawn(async move{
            while let Some(e) = rx.recv().await{
                arch_io.run_service(e, &weak_db_tx).await;
            }
        })
    }

    pub fn start_user_input_channel(user_input:UserInput, senders:&mut Senders, mut rx: UnboundedReceiver<UserInputEvent>) -> task::JoinHandle<()>{
        let weak_db_tx:WeakUnboundedSender<DBEvent> = senders.db_tx.downgrade();
        let weak_ttx:WeakUnboundedSender<TaskEvent> = senders.tx.downgrade();

        tokio::spawn(async move{
            while let Some(e) = rx.recv().await{
                user_input.run_service(e, &weak_db_tx, &weak_ttx).await;
            }
        })
    }

    pub fn start_server_channel(mut server:Server, senders:&mut Senders)->task::JoinHandle<()>{
        let weak_db_tx:WeakUnboundedSender<DBEvent> = senders.db_tx.downgrade();
        let weak_ttx:WeakUnboundedSender<TaskEvent> = senders.tx.downgrade();

        tokio::spawn(async move{
            loop{
                match server.run_service(&weak_db_tx, &weak_ttx).await{
                    Ok(true) => {
                        println!("Shutting down network server...");
                        break
                    },
                    Ok(false) => (),
                    Err(e) => {
                        eprint!("{e}");
                        break;
                    }
                }
            }
        })
    }

    pub fn start_periodic_persistence_channel(senders:&mut Senders) -> task::JoinHandle<()>{
        //initialize automatic persistence
        println!("Initializing automatic persistence...");

        let mut automatic_persistence:AutomaticPersistence = AutomaticPersistence::new();
        let mut stream:IntervalStream = automatic_persistence.get_stream();

        let weak_ttx: WeakUnboundedSender<TaskEvent> = senders.tx.downgrade();

        tokio::spawn(async move{
            while let Some(_i) = stream.next().await{
                automatic_persistence.run_service(&weak_ttx).await;
            }
        })
    }
}

impl TaskManager{
    pub async fn new()->Self{
        let (user_input_tx, user_input_rx) = mpsc::unbounded_channel::<UserInputEvent>();
        let (arch_io_tx, arch_io_rx) = mpsc::unbounded_channel::<ArchEvent>();
        let (db_tx, db_rx) = mpsc::unbounded_channel::<DBEvent>();
        let (task_tx, task_rx) = mpsc::unbounded_channel::<TaskEvent>();
        let (net_tx, net_rx) = mpsc::unbounded_channel::<ServerEvent>();

        let mut senders:Senders = Senders { user_input_tx, db_tx, arch_io_tx, net_tx, tx: task_tx };
        let receivers: Receivers = Receivers { user_input_rx, db_rx, arch_io_rx, rx: task_rx };
        let components: Components = Components::new(&mut senders, net_rx).await;

        TaskManager {senders: Some(senders), receivers: Some(receivers), components: Some(components)}
    }

    pub async fn start_services(&mut self){
        let Receivers { user_input_rx, db_rx, arch_io_rx, rx } = self.receivers.take().unwrap();
        let Components { user_input, db, arch_io, server } = self.components.take().unwrap();
        match arch_io.set_app_lifecycle(false).await{
            Ok(()) => (),
            Err(e) => {eprintln!("{e}");}
        };

        let arch_handle:JoinHandle<()> = Spawner::start_arch_channel(arch_io, &mut self.senders.as_mut().unwrap(), arch_io_rx);
        let db_handle:JoinHandle<()> = Spawner::start_db_channel(db, &mut self.senders.as_mut().unwrap(), db_rx);
        let user_input_handle:JoinHandle<()> = Spawner::start_user_input_channel(user_input, &mut self.senders.as_mut().unwrap(), user_input_rx);
        let network_server_handle:JoinHandle<()> = Spawner::start_server_channel(server, &mut self.senders.as_mut().unwrap());
        let task_handle:JoinHandle<()> = self.start_task_channel(rx);

        // let network_abort_handle = network_server_handle.abort_handle();

        let (task_res, arch_res, db_res, user_res, network_server_res) = join!(task_handle, arch_handle, db_handle, user_input_handle, network_server_handle);
        if let Err(e) = task_res{
            eprintln!("{e}");
        }
        if let Err(e) = arch_res{
            eprintln!("{e}");
        }
        if let Err(e) = db_res{
            eprintln!("{e}");
        }
        if let Err(e) = user_res{
            eprintln!("{e}");
        }
        if let Err(e) = network_server_res{
            eprintln!("{e}");
        }

        // select! {
        //     (task_res, arch_res, db_res, user_res) = async {join!(task_handle, arch_handle, db_handle, user_input_handle)} => {
        //         println!("Aborting network task");
        //         network_abort_handle.abort();
        //     }
        //     _ = network_server_handle => {

        //     }
        // }
    }

    fn start_task_channel(&mut self, mut rx: UnboundedReceiver<TaskEvent>) -> task::JoinHandle<()>{
        let mut protocol:Protocol = Protocol::new(self.senders.take().unwrap(), None);
        
        tokio::spawn(async move{
            while let Some(e) = rx.recv().await{
                protocol.run(e).await;
            }
        })
    }
}