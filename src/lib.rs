mod account;

use std::{thread::{Builder, JoinHandle}};

use agave_geyser_plugin_interface::geyser_plugin_interface::{GeyserPlugin, ReplicaAccountInfoVersions, Result};
use solana_clock::Slot;
// use crossbeam::{channel::{Sender, unbounded}};
use tokio::sync::broadcast::{Sender, channel};
use tokio_stream::{StreamExt, wrappers::BroadcastStream};

use account::account_update::{AccountUpdate, SubscribeRequest, account_update_service_server::{AccountUpdateService}};
use tonic::{Request, Response, Status, transport::Server};

use crate::account::account_update::account_update_service_server::AccountUpdateServiceServer;

#[derive(Debug)]
pub struct DryRunGeyserPlugin{
    inner: Option<PluginInner>
}

#[derive(Debug)]
struct PluginInner {
    sender: Sender<AccountUpdate>,
    worker: JoinHandle<()>,
}

struct AccountUpdateGrpc {
    sender: Sender<AccountUpdate>
}

#[tonic::async_trait]
impl AccountUpdateService for AccountUpdateGrpc {

    type SubscribeAccountUpdatesStream = 
    std::pin::Pin<Box<dyn tokio_stream::Stream<Item = std::result::Result<AccountUpdate, tonic::Status>> + Send>>;

    async fn subscribe_account_updates(&self, _req: Request<SubscribeRequest>) -> std::result::Result<Response<Self::SubscribeAccountUpdatesStream>, Status> {
        let subscriber = self.sender.subscribe();
        let stream = BroadcastStream::new(subscriber).map(|val| {
            match val {
                Ok(account_update) => Ok(account_update),
                Err(_errtype) => Err(Status::internal("Failed to receive account update"))
            }
        });

        let stream = Box::pin(stream);
        Ok(Response::new(stream))
    }
}

impl GeyserPlugin for DryRunGeyserPlugin {

    fn name(&self) -> &'static str {
        "DryRunGeyserPlugin"
    }

    fn on_load(&mut self, _config_file: &str, _is_reload: bool) -> Result<()> {
        let (sender, _receiver) = channel::<AccountUpdate>(10_000);
        let grpc_sender = sender.clone();

        let worker = Builder::new()
            .name("grpc_server".to_string())
            .spawn(move || {
                let runtime = tokio::runtime::Runtime::new().unwrap();
                runtime.block_on(async {
                    let account_update_grpc = AccountUpdateGrpc {
                        sender: grpc_sender
                    };
                    let _grpc_server = Server::builder()
                        .add_service(AccountUpdateServiceServer::new(account_update_grpc))
                        .serve("0.0.0.0:50051".parse().unwrap())
                        .await
                        .unwrap();
                })
            }).unwrap();
        self.inner = Some (PluginInner { sender, worker });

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
                    account_info.pubkey.to_vec(),
                    account_info.owner.to_vec(),
                    account_info.lamports,
                    account_info.data.to_vec(),
                    account_info.write_version
                ),
                ReplicaAccountInfoVersions::V0_0_2(account_info) => (
                    account_info.pubkey.to_vec(),
                    account_info.owner.to_vec(),
                    account_info.lamports,
                    account_info.data.to_vec(),
                    account_info.write_version
                ),
                ReplicaAccountInfoVersions::V0_0_3(account_info) => (
                    account_info.pubkey.to_vec(),
                    account_info.owner.to_vec(),
                    account_info.lamports,
                    account_info.data.to_vec(),
                    account_info.write_version
                )
            };
            
            let data = AccountUpdate {
                slot: slot as u64,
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
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn _create_plugin() -> *mut dyn GeyserPlugin {
    let plugin = DryRunGeyserPlugin::new();
    Box::into_raw(Box::new(plugin))
}
