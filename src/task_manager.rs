use tokio::{sync::mpsc::{self, UnboundedReceiver, UnboundedSender, WeakUnboundedSender}, task::{self, JoinHandle}, join};

use crate::{archive_io::{ArchEvent, ArchiveIO}, mem::{DBEvent, Mem}, user_input::{UserInputEvent, UserInput}};

pub struct TaskManager{
    // components
    user_input:Option<UserInput>,
    db:Option<Mem>,
    arch_io: Option<ArchiveIO>,
    // transmitters
    user_input_tx:UnboundedSender<UserInputEvent>,
    db_tx:UnboundedSender<DBEvent>,
    arch_io_tx: UnboundedSender<ArchEvent>,
    //receivers
    user_input_rx:Option<UnboundedReceiver<UserInputEvent>>,
    db_rx:Option<UnboundedReceiver<DBEvent>>,
    arch_io_rx:Option<UnboundedReceiver<ArchEvent>>
}

impl TaskManager{
    pub fn new()->Self{
        let (user_input_tx, user_input_rx) = mpsc::unbounded_channel::<UserInputEvent>();
        let (arch_io_tx, arch_io_rx) = mpsc::unbounded_channel::<ArchEvent>();
        let (db_tx, db_rx) = mpsc::unbounded_channel::<DBEvent>();

        let stdin_to_user_input: WeakUnboundedSender<UserInputEvent> = user_input_tx.downgrade();
        let ctrlc_to_user_input: WeakUnboundedSender<UserInputEvent> = user_input_tx.downgrade();

         println!("initializing archive interface...");
        // create arch_iso
        let arch_io:ArchiveIO = ArchiveIO::new();

        println!("initializing db...");
        // create db instance
        let db:Mem = Mem::new(&arch_io_tx);

        //initialize user_input
        let user_input:UserInput = UserInput::new(stdin_to_user_input,ctrlc_to_user_input);

        TaskManager { db: Some(db), arch_io: Some(arch_io), user_input: Some(user_input), user_input_tx, db_tx, arch_io_tx, user_input_rx: Some(user_input_rx), db_rx: Some(db_rx), arch_io_rx: Some(arch_io_rx) }
    }

    pub async fn start_services(&mut self){
        let arch_handle:JoinHandle<()> = self.start_arch_channel();
        let db_handle:JoinHandle<()> = self.start_db_channel();
        let user_input_handle:JoinHandle<()> = self.start_user_input_channel();

        let (arch_res, db_res, user_res) = join!(arch_handle, db_handle, user_input_handle);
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

    fn start_db_channel(&mut self) -> task::JoinHandle<()>{
        let mut db:Mem = self.db.take().unwrap();

        let weak_arch_tx: WeakUnboundedSender<ArchEvent> = self.arch_io_tx.downgrade();
        let weak_utx: WeakUnboundedSender<UserInputEvent> = self.user_input_tx.downgrade();

        let mut rx:UnboundedReceiver<DBEvent> = self.db_rx.take().unwrap();

        tokio::spawn(async move{
            while let Some(e) = rx.recv().await{
                db.run_service(e, &weak_arch_tx, &weak_utx).await;
            }
        })
    }

    fn start_arch_channel(&mut self) -> task::JoinHandle<()>{
        let arch_io:ArchiveIO = self.arch_io.take().unwrap();

        let weak_db_tx:WeakUnboundedSender<DBEvent> = self.db_tx.downgrade();

        let mut rx:UnboundedReceiver<ArchEvent> = self.arch_io_rx.take().unwrap();

        tokio::spawn(async move{
            while let Some(e) = rx.recv().await{
                arch_io.run_service(e, &weak_db_tx).await;
            }
        })
    }

    fn start_user_input_channel(&mut self) -> task::JoinHandle<()>{
        let user_input:UserInput = self.user_input.take().unwrap();

        let weak_db_tx:WeakUnboundedSender<DBEvent> = self.db_tx.downgrade();

        let mut rx:UnboundedReceiver<UserInputEvent> = self.user_input_rx.take().unwrap();
        tokio::spawn(async move{
            while let Some(e) = rx.recv().await{
                user_input.run_service(e, &weak_db_tx).await;
            }
        })
    }
}