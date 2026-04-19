use std::{sync::{Arc, Mutex, MutexGuard, RwLock}, thread::{Builder, JoinHandle}, time::{Duration, Instant}};

use agave_geyser_plugin_interface::geyser_plugin_interface::{GeyserPlugin, ReplicaAccountInfoVersions, Result};
use rusqlite::{Connection, params};
use solana_clock::Slot;
use crossbeam::{channel::{Sender, unbounded}};

pub struct AccountUpdate {
    slot: Slot,
    is_startup: bool,
    pubkey: [u8; 32],
    owner: [u8; 32],
    lamports: u64,
    data: Vec<u8>,
    write_version: u64
}


#[derive(Debug)]
pub struct DryRunGeyserPlugin{
    inner: Option<PluginInner>
}

#[derive(Debug)]
struct PluginInner {
    sender: Sender<AccountUpdate>,
    worker: JoinHandle<()>,
    // conn: Arc<Mutex<Connection>>
}

impl GeyserPlugin for DryRunGeyserPlugin {

    fn name(&self) -> &'static str {
        "DryRunGeyserPlugin"
    }

    fn on_load(&mut self, _config_file: &str, _is_reload: bool) -> Result<()> {
        let (sender, receiver) = unbounded::<AccountUpdate>();

        let conn = Connection::open("/Users/mctursh/Documents/blockchain/open-source/geyser-dryrun/data/geyser_dryrun.db").unwrap(); // Todo handle error correctly
        conn.execute("CREATE TABLE IF NOT EXISTS account_updates (slot INTEGER, is_startup BOOLEAN, pubkey BLOB, owner BLOB, lamports INTEGER, data BLOB, write_version INTEGER)", []).unwrap();

        // let conn = Arc::new(Mutex::new(conn));
        // let worker_conn = Arc::clone(&conn);

        let worker = Builder::new()
            .name("acc_update_worker".to_string())
            .spawn(move || {
                // conn;
                // let worker_conn = worker_conn.lock().unwrap();
                loop {
                    let mut batch = Vec::new();
                    match receiver.recv() {
                        Ok(account_update) => {
                            batch.push(account_update);
                            
                            // println!("Inserted account update in {:?}", duration);
                        }
                        Err(_) => {
                            println!("Worker thread exiting");
                            break;
                        }
                    }

                    while let Ok(account_update) = receiver.try_recv() {
                        batch.push(account_update);
                    }

                    let start = Instant::now();
                    // DryRunGeyserPlugin::insert_account_update(&conn, account_update);
                    conn.execute("BEGIN", []).unwrap();
                    let tx_count = batch.len();
                    for update in batch {
                        DryRunGeyserPlugin::insert_account_update(&conn, update);
                    }
                    conn.execute("COMMIT", []).unwrap();
                    let duration = start.elapsed();
                    println!("Inserted {:?} accounts updates in {:?}",tx_count, duration);
                    // if duration > Duration::from_millis(1) {
                    //     println!("Slow insert: {:?}", duration);
                    // }
                }
            }).unwrap();
        self.inner = Some (PluginInner { sender, worker });
        // self.inner = Some (PluginInner { sender, worker, conn });


        println!("Loaded called");
        Ok(())
    }

    fn on_unload(&mut self) {
        if let Some(inner) = self.inner.take() {
            drop(inner.sender);
            inner.worker.join().unwrap()
        }
        println!("Unloaded called");
    }

    fn update_account(
            &self,
            account: ReplicaAccountInfoVersions,
            slot: Slot,
            is_startup: bool,
        ) -> Result<()> {

        if let Some(inner) = &self.inner {
            let (pubkey, owner, lamports, data, write_version) = match account {
                ReplicaAccountInfoVersions::V0_0_1(account_info) => (
                    account_info.pubkey.to_vec().try_into().unwrap(),
                    account_info.owner.to_vec().try_into().unwrap(),
                    account_info.lamports,
                    account_info.data.to_vec(),
                    account_info.write_version
                ),
                ReplicaAccountInfoVersions::V0_0_2(account_info) => (
                    account_info.pubkey.to_vec().try_into().unwrap(),
                    account_info.owner.to_vec().try_into().unwrap(),
                    account_info.lamports,
                    account_info.data.to_vec(), // TODO - handle 
                    account_info.write_version
                ),
                ReplicaAccountInfoVersions::V0_0_3(account_info) => (
                    account_info.pubkey.to_vec().try_into().unwrap(),
                    account_info.owner.to_vec().try_into().unwrap(),
                    account_info.lamports,
                    account_info.data.to_vec(),
                    account_info.write_version
                )
            };
            
            let data = AccountUpdate {
                slot,
                is_startup,
                pubkey,
                owner,
                lamports,
                data,
                write_version
            };
            inner.sender.send(data).ok();
        }

        

        Ok(())
    }

    fn account_data_notifications_enabled(&self) -> bool {
        true
    }
}

impl DryRunGeyserPlugin {
    pub fn new() -> Self {
        Self {
            inner: None
        }
    }

    pub fn insert_account_update(conn: &Connection, account_update: AccountUpdate) {
    // pub fn insert_account_update(conn: &MutexGuard<Connection>, account_update: AccountUpdate) {
        conn.execute(
            "INSERT INTO account_updates (slot, is_startup, pubkey, owner, lamports, data, write_version) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                account_update.slot as i64,
                account_update.is_startup,
                &account_update.pubkey,
                &account_update.owner[..],
                account_update.lamports as i64,
                &account_update.data[..],
                account_update.write_version as i64
            ],
        ).unwrap();
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn _create_plugin() -> *mut dyn GeyserPlugin {
    let plugin = DryRunGeyserPlugin::new();
    Box::into_raw(Box::new(plugin))
}
