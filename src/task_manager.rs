use tokio::{sync::mpsc::{self, UnboundedReceiver, UnboundedSender, WeakUnboundedSender}, task::{self, JoinHandle}, join};

use crate::{archive_io::{ArchEvent, ArchiveIO}, mem::{DBEvent, Mem}, task_manager::TaskEvent::{BeginShutdown, SafeShutdown}, user_input::{UserInput, UserInputEvent}};

pub enum TaskEvent{
    BeginShutdown,
    SafeShutdown
}

struct Senders{
    user_input_tx: UnboundedSender<UserInputEvent>,
    pub db_tx: UnboundedSender<DBEvent>,
    arch_io_tx: UnboundedSender<ArchEvent>,
    tx: UnboundedSender<TaskEvent>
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
    arch_io: ArchiveIO
}

struct Protocol{
    txs: Option<Senders>
}

pub struct TaskManager{
    components: Option<Components>,
    senders: Option<Senders>,
    receivers: Option<Receivers>
}

impl Components{
    fn new(s: &mut Senders)->Self{
        println!("initializing archive interface...");
        // create arch_iso
        let arch_io:ArchiveIO = ArchiveIO::new();

        println!("initializing db...");
        // create db instance
        let db:Mem = Mem::new(&s.arch_io_tx);

        //initialize user_input
        println!("Initializing user input...");
        let user_input:UserInput = UserInput::new(s.user_input_tx.downgrade(), s.user_input_tx.downgrade());

        Components{user_input, db, arch_io}
    }
}

impl Protocol{
    fn new(txs:Senders)->Self{
        Self{txs: Some(txs)}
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
                if let Some(txs) = self.txs.take(){
                    let Senders{..} = txs;
                }
            },
            BeginShutdown => {
                if let Err(e) = &self.txs.as_ref().unwrap().db_tx.send(DBEvent::ExtWriteReq { shutdown: true }){
                    eprintln!("Error in Shutdown protocol: {e}");
                }
            }
        };
    }
}

impl TaskManager{
    pub fn new()->Self{
        let (user_input_tx, user_input_rx) = mpsc::unbounded_channel::<UserInputEvent>();
        let (arch_io_tx, arch_io_rx) = mpsc::unbounded_channel::<ArchEvent>();
        let (db_tx, db_rx) = mpsc::unbounded_channel::<DBEvent>();
        let (task_tx, task_rx) = mpsc::unbounded_channel::<TaskEvent>();

        let mut senders:Senders = Senders { user_input_tx, db_tx, arch_io_tx, tx: task_tx };
        let receivers: Receivers = Receivers { user_input_rx, db_rx, arch_io_rx, rx: task_rx };
        let components: Components = Components::new(&mut senders);

        TaskManager {senders: Some(senders), receivers: Some(receivers), components: Some(components)}
    }

    pub async fn start_services(&mut self){
        let Receivers { user_input_rx, db_rx, arch_io_rx, rx } = self.receivers.take().unwrap();
        let Components { user_input, db, arch_io } = self.components.take().unwrap();

        let arch_handle:JoinHandle<()> = self.start_arch_channel(arch_io, arch_io_rx);
        let db_handle:JoinHandle<()> = self.start_db_channel(db, db_rx);
        let user_input_handle:JoinHandle<()> = self.start_user_input_channel(user_input, user_input_rx);
        let task_handle:JoinHandle<()> = self.start_task_channel(rx);

        let (task_res, arch_res, db_res, user_res) = join!(task_handle, arch_handle, db_handle, user_input_handle);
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
    }

    fn start_db_channel(&mut self, mut db:Mem, mut rx: UnboundedReceiver<DBEvent>) -> task::JoinHandle<()>{
        let weak_arch_tx: WeakUnboundedSender<ArchEvent> = self.senders.as_mut().unwrap().arch_io_tx.downgrade();
        let weak_utx: WeakUnboundedSender<UserInputEvent> = self.senders.as_mut().unwrap().user_input_tx.downgrade();
        let weak_tx: WeakUnboundedSender<TaskEvent> = self.senders.as_mut().unwrap().tx.downgrade();

        tokio::spawn(async move{
            while let Some(e) = rx.recv().await{
                db.run_service(e, &weak_arch_tx, &weak_utx, &weak_tx).await;
            }
        })
    }

    fn start_arch_channel(&mut self, arch_io:ArchiveIO, mut rx: UnboundedReceiver<ArchEvent>) -> task::JoinHandle<()>{
        let weak_db_tx:WeakUnboundedSender<DBEvent> = self.senders.as_mut().unwrap().db_tx.downgrade();

        tokio::spawn(async move{
            while let Some(e) = rx.recv().await{
                arch_io.run_service(e, &weak_db_tx).await;
            }
        })
    }

    fn start_user_input_channel(&mut self, user_input:UserInput, mut rx: UnboundedReceiver<UserInputEvent>) -> task::JoinHandle<()>{
        let weak_db_tx:WeakUnboundedSender<DBEvent> = self.senders.as_mut().unwrap().db_tx.downgrade();

        tokio::spawn(async move{
            while let Some(e) = rx.recv().await{
                user_input.run_service(e, &weak_db_tx).await;
            }
        })
    }

    fn start_task_channel(&mut self, mut rx: UnboundedReceiver<TaskEvent>) -> task::JoinHandle<()>{
        let mut protocol:Protocol = Protocol::new(self.senders.take().unwrap());
        
        tokio::spawn(async move{
            while let Some(e) = rx.recv().await{
                protocol.run(e).await;
            }
        })
    }
}