use anyhow::Result;
use async_trait::async_trait;
use clap::Parser;
use fuel_core::{service::FuelService, ShutdownListener};
use fuel_core_importer::ImporterResult;
use fuel_core_storage::transactional::AtomicView;
use fuel_core_types::blockchain::block::Block;
use fuel_core_types::fuel_tx::UniqueIdentifier;

use tokio_graceful_shutdown::{
    errors::CancelledByShutdown, FutureExt, IntoSubsystem, SubsystemBuilder, SubsystemHandle,
    Toplevel,
};

struct FuelCoreSystem {
    fuel_core: std::sync::Arc<FuelService>,
    shutdown_listener: ShutdownListener,
}

impl FuelCoreSystem {
    async fn new(config: fuel_core_bin::cli::run::Command) -> anyhow::Result<Self> {
        let (fuel_core, shutdown_listener) =
            fuel_core_bin::cli::run::get_service_with_shutdown_listeners(config).await?;
        let fuel_core = std::sync::Arc::new(fuel_core);
        Ok(Self {
            fuel_core,
            shutdown_listener,
        })
    }
}

#[async_trait]
impl IntoSubsystem<anyhow::Error> for FuelCoreSystem {
    async fn run(self, subsys: SubsystemHandle) -> anyhow::Result<()> {
        use fuel_core::service::genesis::NotifyCancel;

        self.fuel_core.start_and_await().await?;
        match self
            .shutdown_listener
            .wait_until_cancelled()
            .cancel_on_shutdown(&subsys)
            .await
        {
            Err(CancelledByShutdown) => {
                self.fuel_core.send_stop_signal_and_await_shutdown().await?;
            }
            Ok(_) => {
                subsys.request_shutdown();
            }
        }

        Ok(())
    }
}

struct NATSSystem {
    started_sender: tokio::sync::oneshot::Sender<()>,
}

impl NATSSystem {
    fn new() -> (Self, tokio::sync::oneshot::Receiver<()>) {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        (
            NATSSystem {
                started_sender: sender,
            },
            receiver,
        )
    }
}

#[async_trait]
impl IntoSubsystem<anyhow::Error> for NATSSystem {
    async fn run(mut self, subsys: SubsystemHandle) -> anyhow::Result<()> {
        use tokio::process::Command;

        // Start the NATS server with JetStream enabled
        let mut child = Command::new("nats-server")
            .arg("-js")
            .spawn()
            .expect("Failed to start nats-server");

        // Wait for the NATS server to come online
        let max_retries = 30;
        let retry_delay = std::time::Duration::from_millis(500);
        let connect_timeout = std::time::Duration::from_secs(5);

        let mut connected = false;
        for attempt in 1..=max_retries {
            tracing::info!(
                "Waiting for NATS server to come online (attempt {}/{})",
                attempt,
                max_retries
            );
            match tokio::time::timeout(
                connect_timeout,
                async_nats::ConnectOptions::new().connect("nats://0.0.0.0:4222"),
            )
            .await
            {
                Ok(client) => match client {
                    Ok(client) => {
                        let info = client.server_info();
                        tracing::info!("NATS server {} is online", info.server_name);
                        let _ = self.started_sender.send(());
                        connected = true;
                        break;
                    }
                    // Connection error
                    Err(_) => {
                        if attempt == max_retries {
                            return Err(anyhow::anyhow!(
                                "Failed to connect to NATS server after maximum retries"
                            ));
                        }
                        tokio::time::sleep(retry_delay).await;
                    }
                },
                // Elapsed is expected when the NATS server is not ready yet
                Err(_) => {
                    continue;
                }
            }
        }

        if !connected {
            child.kill().await.expect("Failed to kill nats-server");
            return Err(anyhow::anyhow!(
                "Failed to connect to NATS server after maximum retries"
            ));
        }

        // Wait for shutdown signal
        subsys.on_shutdown_requested().await;

        // Kill the NATS server process on shutdown
        child.kill().await.expect("Failed to kill nats-server");

        Ok(())
    }
}

struct PublisherSystem {
    fuel_service: std::sync::Arc<FuelService>,
}

impl PublisherSystem {
    async fn new(fuel_service: std::sync::Arc<FuelService>) -> Result<Self> {
        Ok(Self { fuel_service })
    }
}

const PUBLISHER_NAME: &str = "Publisher";

#[async_trait]
impl IntoSubsystem<anyhow::Error> for PublisherSystem {
    async fn run(self, subsys: SubsystemHandle) -> Result<()> {
        tracing::info!("{PUBLISHER_NAME}: Starting NATS Subsystem");
        let (nats_system, nats_started) = NATSSystem::new();
        subsys.start(SubsystemBuilder::new(
            "NATS System",
            nats_system.into_subsystem(),
        ));

        // Wait for NATS to start
        nats_started
            .await
            .expect("Failed to receive NATS start signal");

        tracing::info!("{PUBLISHER_NAME}: Connecting to NATS");
        match async_nats::ConnectOptions::new()
            .connect("nats://0.0.0.0:4222")
            .cancel_on_shutdown(&subsys)
            .await
        {
            Ok(Ok(nats_client)) => {
                tracing::info!("{PUBLISHER_NAME}: Connected to NATS");
                let jetstream = async_nats::jetstream::new(nats_client.clone());
                // Create a JetStream stream
                let _stream = jetstream
                    .get_or_create_stream(async_nats::jetstream::stream::Config {
                        name: fuel_streams_ng::STREAM_NAME.to_string(),
                        subjects: fuel_streams_ng::STREAM_TOPICS
                            .into_iter()
                            .map(Into::into)
                            .collect(),
                        storage: async_nats::jetstream::stream::StorageType::File,
                        ..Default::default()
                    })
                    .await?;
                tracing::info!(
                    "{PUBLISHER_NAME}: Initialized JetStream stream {:?} with topics {:?}",
                    fuel_streams_ng::STREAM_NAME,
                    fuel_streams_ng::STREAM_TOPICS
                );
                let mut block_subscription = self
                    .fuel_service
                    .shared
                    .block_importer
                    .block_importer
                    .subscribe();

                while let Ok(importer_result) =
                    block_subscription.recv().cancel_on_shutdown(&subsys).await
                {
                    match importer_result {
                        Ok(importer_result) => {
                            tracing::info!(
                                "{PUBLISHER_NAME}: Received block {:?}",
                                importer_result.sealed_block.entity.header().height()
                            );
                            publish_block(&self.fuel_service, &jetstream, importer_result).await?;
                        }
                        Err(e) => {
                            tracing::error!("{PUBLISHER_NAME}: Failed to receive block: {:?}", e);
                        }
                    }
                }
            }
            Ok(Err(e)) => {
                tracing::error!("{PUBLISHER_NAME}: Failed to connect to NATS: {:?}", e);
                subsys.request_shutdown();
            }
            Err(CancelledByShutdown) => {}
        };

        Ok(())
    }
}

async fn publish_block(
    fuel_core: &std::sync::Arc<FuelService>,
    jetstream: &async_nats::jetstream::Context,
    importer_result: ImporterResult,
) -> Result<()> {
    let block: &Block = &importer_result.sealed_block.entity;
    let off_chain_database = fuel_core.shared.database.off_chain().latest_view()?;
    let chain_config = fuel_core.shared.config.snapshot_reader.chain_config();
    let chain_id = chain_config.consensus_parameters.chain_id();
    let transactions = block.transactions();
    let block_height = block.header().consensus().height;
    for (tx_index, tx) in transactions.iter().enumerate() {
        let tx_id = tx.id(&chain_id);
        let status: fuel_streams_ng::TransactionStatus = off_chain_database
            .get_tx_status(&tx_id)?
            .map(|status| status.into())
            .unwrap_or(fuel_streams_ng::TransactionStatus::None);

        let topic = fuel_streams_ng::Streams::from_transaction(
            block_height,
            status,
            tx_index,
            &chain_id,
            tx,
        );
        tracing::info!(
            "Publishing transaction {:?} to {:?}",
            tx_id,
            topic.to_string()
        );
        jetstream
            .publish(topic, bytes::Bytes::from(serde_json::to_vec(&tx).unwrap()))
            .await?;

        let receipts = fuel_core.receipts(&tx_id)?;
        for (index, receipt) in receipts.into_iter().enumerate() {
            let receipt_bytes = serde_json::to_vec(&receipt).unwrap();
            if let Some(topic) =
                fuel_streams_ng::Streams::from_receipt(index, &chain_id, tx, receipt)
            {
                jetstream
                    .publish(topic, bytes::Bytes::from(receipt_bytes))
                    .await?;
            }
        }
    }

    Ok(())
}

use fuel_streams_ng::FuelServiceExt;

#[tokio::main]
async fn main() -> Result<()> {
    match std::env::current_dir() {
        Ok(path) => println!("Current working directory: {:?}", path),
        Err(e) => eprintln!("Error getting current directory: {:?}", e),
    };

    fuel_core_bin::cli::init_logging();
    let command = fuel_core_bin::cli::run::Command::parse();
    let fuel_core_system = FuelCoreSystem::new(command).await?;

    let publisher_system = PublisherSystem::new(fuel_core_system.fuel_core.clone()).await?;

    Toplevel::new(|s| async move {
        s.start(SubsystemBuilder::new(
            "Fuel Core",
            fuel_core_system.into_subsystem(),
        ));
        s.start(SubsystemBuilder::new(
            "Publisher System",
            publisher_system.into_subsystem(),
        ));
    })
    .catch_signals()
    .handle_shutdown_requests(std::time::Duration::from_millis(3000))
    .await
    .map_err(Into::into)
}
