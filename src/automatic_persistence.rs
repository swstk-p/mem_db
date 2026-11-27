use std::env;
use tokio::{sync::mpsc::{WeakUnboundedSender, UnboundedSender}, time::{interval, Duration}};
use tokio_stream::{wrappers::IntervalStream};

use crate::task_manager::TaskEvent;

pub struct AutomaticPersistence{
    interval_secs: u64,
}

impl AutomaticPersistence{
    pub fn new() -> Self{
        let interval_secs:u64 = match u64::from_str_radix(&env::var("snapshot_duration_secs").unwrap_or_else(|_| String::from("10")), 10){
            Err(e) => {
                eprintln!("Unable to setup periodic persistence service while configuring from the env due to error: {e}\nSetting to default interval of 10 seconds");
                10
            },
            Ok(i) => {
                if i==0{
                    eprintln!("Unable to set automatic snapshot interval as 0 seconds. Using the fallback of 10 seconds instead.")
                }
                i
            }
        };
        AutomaticPersistence { interval_secs }
    }

    pub fn get_stream(&self) -> IntervalStream {
        IntervalStream::new(interval(Duration::from_secs(self.interval_secs)))
    }

    pub async fn run_service(&mut self, ttx: &WeakUnboundedSender<TaskEvent>){
        let t: UnboundedSender<TaskEvent> = match ttx.upgrade(){
            Some(a) => a,
            None => return
        };

        if let Err(e) =  t.send(TaskEvent::PeriodicSnapshot){
            eprintln!("Send Error: {e}");
        };
    }
}