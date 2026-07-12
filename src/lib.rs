//! Typed stream subjects for Fuel Network data.
//!
//! The crate models subscription intent as Rust algebraic data types and
//! serializes those values into NATS subjects. Callers can construct typed
//! values such as [`Streams::Transactions`] or [`Streams::Receipts`] instead of
//! assembling subject strings by hand.
//!
//! Optional fields become NATS `*` wildcards, and open stream families use `>`.

use fuel_core_types::{fuel_tx, fuel_types};
use fuel_types::BlockHeight;
use std::ops::Deref;

/// Name of the JetStream stream used by the prototype publisher.
pub const STREAM_NAME: &str = "fuel";

/// Top-level subject families included in the JetStream stream.
pub const STREAM_TOPICS: [&str; 8] = [
    "blocks.>",
    "transactions.>",
    "inputs.>",
    "outputs.>",
    "receipts.>",
    "utxos.>",
    "logs.>",
    "by_id.>",
];

/// Typed representation of Fuel stream subscriptions.
///
/// Each variant corresponds to a subject family. Formatting a value produces
/// the NATS subject used for publishing or subscribing.
pub enum Streams {
    Blocks {
        producer: Option<String>,
        height: Option<u64>,
    },
    Transactions {
        block_height: Option<BlockHeight>,
        tx_index: Option<u64>,
        tx_id: Option<fuel_tx::Bytes32>,
        status: Option<TransactionStatus>,
        kind: Option<TransactionKind>,
    },
    Inputs {
        tx_id: Option<fuel_tx::Bytes32>,
        index: Option<u64>,
        kind: Option<InputKind>,
    },
    Outputs {
        tx_id: Option<fuel_tx::Bytes32>,
        index: Option<u64>,
        kind: Option<OutputKind>,
    },
    Receipts {
        tx_id: Option<fuel_tx::Bytes32>,
        index: Option<u64>,
        kind: Option<ReceiptKind>,
    },
    UTXOs {
        kind: Option<UTXOKind>,
    },
    Logs {
        block_height: Option<u64>,
        tx_id: Option<String>,
        receipt_index: Option<u64>,
        log_id: Option<String>,
    },
    ById(ByIdCategory),
}

/// Transaction execution status as represented in stream subjects.
pub enum TransactionStatus {
    Success,
    Failed,
    Submitted,
    SqueezedOut,
    None,
}

use fuel_core_types::services::txpool;

impl From<txpool::TransactionStatus> for TransactionStatus {
    fn from(value: txpool::TransactionStatus) -> Self {
        match value {
            txpool::TransactionStatus::Success { .. } => TransactionStatus::Success,
            txpool::TransactionStatus::Failed { .. } => TransactionStatus::Failed,
            txpool::TransactionStatus::Submitted { .. } => TransactionStatus::Submitted,
            txpool::TransactionStatus::SqueezedOut { .. } => TransactionStatus::SqueezedOut,
        }
    }
}

/// Fuel transaction variants supported by the stream subject model.
pub enum TransactionKind {
    Mint,
    Script,
    Create,
    Upgrade,
    Upload,
    Blob,
}

impl From<fuel_tx::Transaction> for TransactionKind {
    fn from(value: fuel_tx::Transaction) -> Self {
        match value {
            fuel_tx::Transaction::Script(_) => TransactionKind::Script,
            fuel_tx::Transaction::Create(_) => TransactionKind::Create,
            fuel_tx::Transaction::Mint(_) => TransactionKind::Mint,
            fuel_tx::Transaction::Upgrade(_) => TransactionKind::Upgrade,
            fuel_tx::Transaction::Upload(_) => TransactionKind::Upload,
            fuel_tx::Transaction::Blob(_) => TransactionKind::Blob,
        }
    }
}

/// Fuel input variants supported by the stream subject model.
pub enum InputKind {
    Coin {
        owner: Option<fuel_tx::Address>,
        asset_id: Option<fuel_types::AssetId>,
    },
    Contract {
        contract_id: Option<fuel_tx::ContractId>,
    },
    Message {
        sender: Option<fuel_tx::Address>,
        recipient: Option<fuel_tx::Address>,
    },
}

/// Fuel output variants supported by the stream subject model.
pub enum OutputKind {
    Coin {
        to: Option<fuel_tx::Address>,
        asset_id: Option<fuel_types::AssetId>,
    },
    Contract {
        contract_id: Option<fuel_tx::ContractId>,
    },
    Change {
        to: Option<fuel_tx::Address>,
        asset_id: Option<fuel_types::AssetId>,
    },
    Variable {
        to: Option<fuel_tx::Address>,
        asset_id: Option<fuel_types::AssetId>,
    },
    ContractCreated {
        contract_id: Option<fuel_tx::ContractId>,
    },
}

/// Fuel receipt variants supported by the stream subject model.
pub enum ReceiptKind {
    Call {
        from: Option<fuel_tx::ContractId>,
        to: Option<fuel_tx::ContractId>,
        asset_id: Option<fuel_types::AssetId>,
    },
    Return {
        id: Option<fuel_tx::ContractId>,
    },
    ReturnData {
        id: Option<fuel_tx::ContractId>,
    },
    Panic {
        id: Option<fuel_tx::ContractId>,
    },
    Revert {
        id: Option<fuel_tx::ContractId>,
    },
    Log {
        id: Option<fuel_tx::ContractId>,
    },
    LogData {
        id: Option<fuel_tx::ContractId>,
    },
    Transfer {
        from: Option<fuel_tx::ContractId>,
        to: Option<fuel_tx::ContractId>,
        asset_id: Option<fuel_types::AssetId>,
    },
    TransferOut {
        from: Option<fuel_tx::ContractId>,
        to: Option<fuel_tx::Address>,
        asset_id: Option<fuel_types::AssetId>,
    },
    ScriptResult,
    MessageOut {
        sender: Option<String>,
        recipient: Option<String>,
    },
    Mint {
        contract_id: Option<fuel_tx::ContractId>,
        sub_id: Option<fuel_tx::Bytes32>,
    },
    Burn {
        contract_id: Option<fuel_tx::ContractId>,
        sub_id: Option<fuel_tx::Bytes32>,
    },
}

/// UTXO categories supported by the stream subject model.
pub enum UTXOKind {
    Coin { hash: Option<String> },
    Message { hash: Option<String> },
}

/// ID-indexed stream categories.
pub enum ByIdCategory {
    Transactions(Option<Identifier>),
    Inputs(Option<Identifier>),
    Outputs(Option<Identifier>),
    Receipts(Option<Identifier>),
}

/// Identifier kinds used by `by_id` subjects.
pub enum Identifier {
    ContractId(Option<fuel_tx::ContractId>),
    AssetId(Option<fuel_types::AssetId>),
    Address(Option<fuel_tx::Address>),
}

use std::fmt;

impl fmt::Display for Streams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Streams::Blocks { producer, height } => {
                if producer.is_none() && height.is_none() {
                    write!(f, "blocks.>")
                } else {
                    write!(
                        f,
                        "blocks.{}.{}",
                        producer.as_deref().unwrap_or("*"),
                        height.map_or("*".to_string(), |h| h.to_string())
                    )
                }
            }
            Streams::Transactions {
                block_height,
                tx_index,
                tx_id,
                status,
                kind,
            } => {
                if block_height.is_none()
                    && tx_index.is_none()
                    && tx_id.is_none()
                    && status.is_none()
                    && kind.is_none()
                {
                    write!(f, "transactions.>")
                } else {
                    write!(
                        f,
                        "transactions.{}.{}.{}.{}.{}",
                        block_height.map_or("*".to_string(), |h| h.deref().to_string()),
                        tx_index.map_or("*".to_string(), |i| i.to_string()),
                        tx_id.map_or("*".to_string(), |id| format!("0x{}", id)),
                        status.as_ref().map_or("*".to_string(), |s| s.to_string()),
                        kind.as_ref().map_or("*".to_string(), |k| k.to_string())
                    )
                }
            }
            Streams::Inputs { tx_id, index, kind } => {
                if tx_id.is_none() && index.is_none() && kind.is_none() {
                    write!(f, "inputs.>")
                } else {
                    write!(
                        f,
                        "inputs.{}.{}.{}",
                        tx_id.map_or("*".to_string(), |id| format!("0x{}", id)),
                        index.map_or("*".to_string(), |i| i.to_string()),
                        kind.as_ref().map_or(">".to_string(), |k| k.to_string())
                    )
                }
            }
            Streams::Outputs { tx_id, index, kind } => {
                if tx_id.is_none() && index.is_none() && kind.is_none() {
                    write!(f, "outputs.>")
                } else {
                    write!(
                        f,
                        "outputs.{}.{}.{}",
                        tx_id.map_or("*".to_string(), |id| format!("0x{}", id)),
                        index.map_or("*".to_string(), |i| i.to_string()),
                        kind.as_ref().map_or(">".to_string(), |k| k.to_string())
                    )
                }
            }
            Streams::Receipts { tx_id, index, kind } => {
                if tx_id.is_none() && index.is_none() && kind.is_none() {
                    write!(f, "receipts.>")
                } else {
                    write!(
                        f,
                        "receipts.{}.{}.{}",
                        tx_id.map_or("*".to_string(), |id| format!("0x{}", id)),
                        index.map_or("*".to_string(), |i| i.to_string()),
                        kind.as_ref().map_or(">".to_string(), |k| k.to_string())
                    )
                }
            }
            Streams::UTXOs { kind } => match kind {
                Some(kind) => write!(f, "utxos.{}", kind),
                None => write!(f, "utxos.>"),
            },
            Streams::Logs {
                block_height,
                tx_id,
                receipt_index,
                log_id,
            } => {
                if block_height.is_none()
                    && tx_id.is_none()
                    && receipt_index.is_none()
                    && log_id.is_none()
                {
                    write!(f, "logs.>")
                } else {
                    write!(
                        f,
                        "logs.{}.{}.{}.{}",
                        block_height.map_or("*".to_string(), |h| h.to_string()),
                        tx_id.as_deref().unwrap_or("*"),
                        receipt_index.map_or("*".to_string(), |i| i.to_string()),
                        log_id.as_deref().unwrap_or("*")
                    )
                }
            }
            Streams::ById(category) => {
                write!(f, "by_id.{}", category)
            }
        }
    }
}

// Implement Display for subenums
impl fmt::Display for TransactionStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TransactionStatus::Success => write!(f, "success"),
            TransactionStatus::Failed => write!(f, "failed"),
            TransactionStatus::Submitted => write!(f, "submitted"),
            TransactionStatus::SqueezedOut => write!(f, "squeezed_out"),
            TransactionStatus::None => write!(f, "none"),
        }
    }
}

impl fmt::Display for TransactionKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TransactionKind::Mint => write!(f, "mint"),
            TransactionKind::Script => write!(f, "script"),
            TransactionKind::Create => write!(f, "create"),
            TransactionKind::Upgrade => write!(f, "upgrade"),
            TransactionKind::Upload => write!(f, "upload"),
            TransactionKind::Blob => write!(f, "blob"),
        }
    }
}

impl fmt::Display for InputKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            InputKind::Coin { owner, asset_id } => write!(
                f,
                "coin.{}.{}",
                owner.map_or("*".to_string(), |addr| format!("0x{}", addr)),
                asset_id.map_or("*".to_string(), |id| format!("0x{}", id))
            ),
            InputKind::Contract { contract_id } => write!(
                f,
                "contract.{}",
                contract_id.map_or("*".to_string(), |id| format!("0x{}", id))
            ),
            InputKind::Message { sender, recipient } => write!(
                f,
                "message.{}.{}",
                sender.map_or("*".to_string(), |addr| format!("0x{}", addr)),
                recipient.map_or("*".to_string(), |addr| format!("0x{}", addr))
            ),
        }
    }
}

impl fmt::Display for OutputKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            OutputKind::Coin { to, asset_id } => write!(
                f,
                "coin.{}.{}",
                to.map_or("*".to_string(), |addr| format!("0x{}", addr)),
                asset_id.map_or("*".to_string(), |id| format!("0x{}", id))
            ),
            OutputKind::Contract { contract_id } => write!(
                f,
                "contract.{}",
                contract_id.map_or("*".to_string(), |id| format!("0x{}", id))
            ),
            OutputKind::Change { to, asset_id } => write!(
                f,
                "change.{}.{}",
                to.map_or("*".to_string(), |addr| format!("0x{}", addr)),
                asset_id.map_or("*".to_string(), |id| format!("0x{}", id))
            ),
            OutputKind::Variable { to, asset_id } => write!(
                f,
                "variable.{}.{}",
                to.map_or("*".to_string(), |addr| format!("0x{}", addr)),
                asset_id.map_or("*".to_string(), |id| format!("0x{}", id))
            ),
            OutputKind::ContractCreated { contract_id } => write!(
                f,
                "contract_created.{}",
                contract_id.map_or("*".to_string(), |id| format!("0x{}", id))
            ),
        }
    }
}

impl fmt::Display for ReceiptKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ReceiptKind::Call { from, to, asset_id } => write!(
                f,
                "call.{}.{}.{}",
                from.map_or("*".to_string(), |addr| format!("0x{}", addr)),
                to.map_or("*".to_string(), |addr| format!("0x{}", addr)),
                asset_id.map_or("*".to_string(), |id| format!("0x{}", id))
            ),
            ReceiptKind::Return { id } => write!(
                f,
                "return.{}",
                id.map_or("*".to_string(), |id| format!("0x{}", id))
            ),
            ReceiptKind::ReturnData { id } => {
                write!(
                    f,
                    "return_data.{}",
                    id.map_or("*".to_string(), |id| format!("0x{}", id))
                )
            }
            ReceiptKind::Panic { id } => write!(
                f,
                "panic.{}",
                id.map_or("*".to_string(), |id| format!("0x{}", id))
            ),
            ReceiptKind::Revert { id } => write!(
                f,
                "revert.{}",
                id.map_or("*".to_string(), |id| format!("0x{}", id))
            ),
            ReceiptKind::Log { id } => write!(
                f,
                "log.{}",
                id.map_or("*".to_string(), |id| format!("0x{}", id))
            ),
            ReceiptKind::LogData { id } => write!(
                f,
                "log_data.{}",
                id.map_or("*".to_string(), |id| format!("0x{}", id))
            ),
            ReceiptKind::Transfer { from, to, asset_id } => write!(
                f,
                "transfer.{}.{}.{}",
                from.map_or("*".to_string(), |id| format!("0x{}", id)),
                to.map_or("*".to_string(), |id| format!("0x{}", id)),
                asset_id.map_or("*".to_string(), |id| format!("0x{}", id))
            ),
            ReceiptKind::TransferOut { from, to, asset_id } => write!(
                f,
                "transfer_out.{}.{}.{}",
                from.map_or("*".to_string(), |id| format!("0x{}", id)),
                to.map_or("*".to_string(), |addr| format!("0x{}", addr)),
                asset_id.map_or("*".to_string(), |id| format!("0x{}", id))
            ),
            ReceiptKind::ScriptResult => write!(f, "script_result"),
            ReceiptKind::MessageOut { sender, recipient } => write!(
                f,
                "message_out.{}.{}",
                sender.as_deref().unwrap_or("*"),
                recipient.as_deref().unwrap_or("*")
            ),
            ReceiptKind::Mint {
                contract_id,
                sub_id,
            } => write!(
                f,
                "mint.{}.{}",
                contract_id.map_or("*".to_string(), |id| format!("0x{}", id)),
                sub_id.map_or("*".to_string(), |id| format!("0x{}", id))
            ),
            ReceiptKind::Burn {
                contract_id,
                sub_id,
            } => write!(
                f,
                "burn.{}.{}",
                contract_id.map_or("*".to_string(), |id| format!("0x{}", id)),
                sub_id.map_or("*".to_string(), |id| format!("0x{}", id))
            ),
        }
    }
}

impl fmt::Display for UTXOKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            UTXOKind::Coin { hash } => write!(f, "coin.{}", hash.as_deref().unwrap_or("*")),
            UTXOKind::Message { hash } => write!(f, "message.{}", hash.as_deref().unwrap_or("*")),
        }
    }
}

impl fmt::Display for ByIdCategory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ByIdCategory::Transactions(identifier) => {
                write!(
                    f,
                    "transactions.{}",
                    identifier
                        .as_ref()
                        .map_or(">".to_string(), |i| i.to_string())
                )
            }
            ByIdCategory::Inputs(identifier) => {
                write!(
                    f,
                    "input.{}",
                    identifier
                        .as_ref()
                        .map_or(">".to_string(), |i| i.to_string())
                )
            }
            ByIdCategory::Outputs(identifier) => {
                write!(
                    f,
                    "output.{}",
                    identifier
                        .as_ref()
                        .map_or(">".to_string(), |i| i.to_string())
                )
            }
            ByIdCategory::Receipts(identifier) => {
                write!(
                    f,
                    "receipts.{}",
                    identifier
                        .as_ref()
                        .map_or(">".to_string(), |i| i.to_string())
                )
            }
        }
    }
}

impl fmt::Display for Identifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Identifier::ContractId(id) => write!(
                f,
                "contract_id.{}",
                id.map_or("*".to_string(), |id| format!("0x{}", id))
            ),
            Identifier::AssetId(id) => write!(
                f,
                "asset_id.{}",
                id.map_or("*".to_string(), |id| format!("0x{}", id))
            ),
            Identifier::Address(addr) => write!(
                f,
                "address.{}",
                addr.map_or("*".to_string(), |addr| format!("0x{}", addr))
            ),
        }
    }
}

/// Convenience helpers used by the prototype publisher.
pub trait FuelServiceExt {
    fn receipts(&self, tx_id: &fuel_tx::Bytes32) -> anyhow::Result<Vec<fuel_tx::Receipt>>;
}

impl FuelServiceExt for std::sync::Arc<fuel_core_bin::FuelService> {
    fn receipts(&self, tx_id: &fuel_tx::Bytes32) -> anyhow::Result<Vec<fuel_tx::Receipt>> {
        use fuel_core_storage::transactional::AtomicView;
        let off_chain_database = self.shared.database.off_chain().latest_view()?;
        let receipts = off_chain_database
            .get_tx_status(tx_id)?
            .map(|status| match status {
                txpool::TransactionStatus::Success { receipts, .. } => receipts,
                txpool::TransactionStatus::Failed { receipts, .. } => receipts,
                _ => vec![],
            })
            .unwrap_or_default();
        Ok(receipts)
    }
}

impl Streams {
    pub fn from_transaction(
        block_height: BlockHeight,
        status: TransactionStatus,
        index: usize,
        chain_id: &fuel_types::ChainId,
        tx: &fuel_tx::Transaction,
    ) -> Self {
        use fuel_core_types::fuel_tx::UniqueIdentifier;

        let tx_id = tx.id(chain_id);
        let tx_index = Some(index as u64);

        let kind = match tx {
            fuel_tx::Transaction::Script(_) => Some(TransactionKind::Script),
            fuel_tx::Transaction::Create(_) => Some(TransactionKind::Create),
            fuel_tx::Transaction::Mint(_) => Some(TransactionKind::Mint),
            fuel_tx::Transaction::Upgrade(_) => Some(TransactionKind::Upgrade),
            fuel_tx::Transaction::Upload(_) => Some(TransactionKind::Upload),
            fuel_tx::Transaction::Blob(_) => Some(TransactionKind::Blob),
        };

        Streams::Transactions {
            block_height: Some(block_height),
            tx_index,
            tx_id: Some(tx_id),
            status: Some(status),
            kind,
        }
    }

    pub fn from_receipt(
        index: usize,
        chain_id: &fuel_types::ChainId,
        tx: &fuel_tx::Transaction,
        receipt: fuel_tx::Receipt,
    ) -> Option<Self> {
        match receipt {
            fuel_tx::Receipt::Call {
                id, to, asset_id, ..
            } => Some(Self::Receipts {
                tx_id: Some(tx.id(&chain_id)),
                index: Some(index as u64),
                kind: Some(ReceiptKind::Call {
                    from: Some(id),
                    to: Some(to),
                    asset_id: Some(asset_id),
                }),
            }),
            fuel_tx::Receipt::Mint {
                contract_id,
                sub_id,
                ..
            } => Some(Self::Receipts {
                tx_id: Some(tx.id(&chain_id)),
                index: Some(index as u64),
                kind: Some(ReceiptKind::Mint {
                    contract_id: Some(contract_id),
                    sub_id: Some(sub_id),
                }),
            }),
            fuel_tx::Receipt::Burn {
                contract_id,
                sub_id,
                ..
            } => Some(Self::Receipts {
                tx_id: Some(tx.id(&chain_id)),
                index: Some(index as u64),
                kind: Some(ReceiptKind::Burn {
                    contract_id: Some(contract_id),
                    sub_id: Some(sub_id),
                }),
            }),
            fuel_tx::Receipt::Transfer {
                id, to, asset_id, ..
            } => Some(Self::Receipts {
                tx_id: Some(tx.id(&chain_id)),
                index: Some(index as u64),
                kind: Some(ReceiptKind::Transfer {
                    from: Some(id),
                    to: Some(to),
                    asset_id: Some(asset_id),
                }),
            }),
            fuel_tx::Receipt::TransferOut {
                id, to, asset_id, ..
            } => Some(Self::Receipts {
                tx_id: Some(tx.id(&chain_id)),
                index: Some(index as u64),
                kind: Some(ReceiptKind::TransferOut {
                    from: Some(id),
                    to: Some(to),
                    asset_id: Some(asset_id),
                }),
            }),
            fuel_tx::Receipt::Log { id, .. } => Some(Self::Receipts {
                tx_id: Some(tx.id(&chain_id)),
                index: Some(index as u64),
                kind: Some(ReceiptKind::Log { id: Some(id) }),
            }),
            fuel_tx::Receipt::LogData { id, .. } => Some(Self::Receipts {
                tx_id: Some(tx.id(&chain_id)),
                index: Some(index as u64),
                kind: Some(ReceiptKind::LogData { id: Some(id) }),
            }),
            fuel_tx::Receipt::Return { id, .. } => Some(Self::Receipts {
                tx_id: Some(tx.id(&chain_id)),
                index: Some(index as u64),
                kind: Some(ReceiptKind::Return { id: Some(id) }),
            }),
            fuel_tx::Receipt::ReturnData { id, .. } => Some(Self::Receipts {
                tx_id: Some(tx.id(&chain_id)),
                index: Some(index as u64),
                kind: Some(ReceiptKind::ReturnData { id: Some(id) }),
            }),
            fuel_tx::Receipt::Panic { id, .. } => Some(Self::Receipts {
                tx_id: Some(tx.id(&chain_id)),
                index: Some(index as u64),
                kind: Some(ReceiptKind::Panic { id: Some(id) }),
            }),
            fuel_tx::Receipt::Revert { id, .. } => Some(Self::Receipts {
                tx_id: Some(tx.id(&chain_id)),
                index: Some(index as u64),
                kind: Some(ReceiptKind::Revert { id: Some(id) }),
            }),
            fuel_tx::Receipt::ScriptResult { .. } => Some(Self::Receipts {
                tx_id: Some(tx.id(&chain_id)),
                index: Some(index as u64),
                kind: Some(ReceiptKind::ScriptResult),
            }),
            fuel_tx::Receipt::MessageOut {
                sender, recipient, ..
            } => Some(Self::Receipts {
                tx_id: Some(tx.id(&chain_id)),
                index: Some(index as u64),
                kind: Some(ReceiptKind::MessageOut {
                    sender: Some(sender.to_string()),
                    recipient: Some(recipient.to_string()),
                }),
            }),
        }
    }
}

use async_nats::subject::ToSubject;
impl ToSubject for Streams {
    fn to_subject(&self) -> async_nats::Subject {
        async_nats::Subject::from(self.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_blocks_display() {
        let blocks_all_some = Streams::Blocks {
            producer: Some("producer123".to_string()),
            height: Some(42),
        };
        assert_eq!(blocks_all_some.to_string(), "blocks.producer123.42");

        let blocks_producer_none = Streams::Blocks {
            producer: None,
            height: Some(42),
        };
        assert_eq!(blocks_producer_none.to_string(), "blocks.*.42");

        let blocks_height_none = Streams::Blocks {
            producer: Some("producer123".to_string()),
            height: None,
        };
        assert_eq!(blocks_height_none.to_string(), "blocks.producer123.*");

        let blocks_all_none = Streams::Blocks {
            producer: None,
            height: None,
        };
        assert_eq!(blocks_all_none.to_string(), "blocks.>");
    }

    #[test]
    fn test_transactions_display() {
        let tx_id = fuel_tx::Bytes32::from([1u8; 32]);
        let transactions_all_some = Streams::Transactions {
            block_height: Some(BlockHeight::from(100)),
            tx_index: Some(5),
            tx_id: Some(tx_id),
            status: Some(TransactionStatus::Success),
            kind: Some(TransactionKind::Script),
        };
        assert_eq!(transactions_all_some.to_string(), "transactions.100.5.0x0101010101010101010101010101010101010101010101010101010101010101.success.script");

        let transactions_some_none = Streams::Transactions {
            block_height: Some(BlockHeight::from(100)),
            tx_index: None,
            tx_id: Some(tx_id),
            status: None,
            kind: Some(TransactionKind::Mint),
        };
        assert_eq!(transactions_some_none.to_string(), "transactions.100.*.0x0101010101010101010101010101010101010101010101010101010101010101.*.mint");

        let transactions_all_none = Streams::Transactions {
            block_height: None,
            tx_index: None,
            tx_id: None,
            status: None,
            kind: None,
        };
        assert_eq!(transactions_all_none.to_string(), "transactions.>");
    }

    #[test]
    fn test_inputs_display() {
        let tx_id = fuel_tx::Bytes32::from([2u8; 32]);
        let owner = fuel_tx::Address::from([3u8; 32]);
        let asset_id = fuel_types::AssetId::from([4u8; 32]);

        let inputs_all_some = Streams::Inputs {
            tx_id: Some(tx_id),
            index: Some(2),
            kind: Some(InputKind::Coin {
                owner: Some(owner),
                asset_id: Some(asset_id),
            }),
        };
        assert_eq!(inputs_all_some.to_string(), "inputs.0x0202020202020202020202020202020202020202020202020202020202020202.2.coin.0x0303030303030303030303030303030303030303030303030303030303030303.0x0404040404040404040404040404040404040404040404040404040404040404");

        let inputs_some_none = Streams::Inputs {
            tx_id: Some(tx_id),
            index: None,
            kind: Some(InputKind::Contract { contract_id: None }),
        };
        assert_eq!(inputs_some_none.to_string(), "inputs.0x0202020202020202020202020202020202020202020202020202020202020202.*.contract.*");

        let inputs_all_none = Streams::Inputs {
            tx_id: None,
            index: None,
            kind: None,
        };
        assert_eq!(inputs_all_none.to_string(), "inputs.>");
    }

    #[test]
    fn test_outputs_display() {
        let tx_id = fuel_tx::Bytes32::from([5u8; 32]);
        let to = fuel_tx::Address::from([6u8; 32]);
        let asset_id = fuel_types::AssetId::from([7u8; 32]);

        let outputs_all_some = Streams::Outputs {
            tx_id: Some(tx_id),
            index: Some(1),
            kind: Some(OutputKind::Coin {
                to: Some(to),
                asset_id: Some(asset_id),
            }),
        };
        assert_eq!(outputs_all_some.to_string(), "outputs.0x0505050505050505050505050505050505050505050505050505050505050505.1.coin.0x0606060606060606060606060606060606060606060606060606060606060606.0x0707070707070707070707070707070707070707070707070707070707070707");

        let outputs_some_none = Streams::Outputs {
            tx_id: Some(tx_id),
            index: None,
            kind: Some(OutputKind::Change {
                to: None,
                asset_id: Some(asset_id),
            }),
        };
        assert_eq!(outputs_some_none.to_string(), "outputs.0x0505050505050505050505050505050505050505050505050505050505050505.*.change.*.0x0707070707070707070707070707070707070707070707070707070707070707");

        let outputs_all_none = Streams::Outputs {
            tx_id: None,
            index: None,
            kind: None,
        };
        assert_eq!(outputs_all_none.to_string(), "outputs.>");
    }

    #[test]
    fn test_receipts_display() {
        let tx_id = fuel_tx::Bytes32::from([8u8; 32]);
        let from = fuel_tx::ContractId::from([9u8; 32]);
        let to = fuel_tx::ContractId::from([10u8; 32]);
        let asset_id = fuel_types::AssetId::from([11u8; 32]);

        let receipts_all_some = Streams::Receipts {
            tx_id: Some(tx_id),
            index: Some(0),
            kind: Some(ReceiptKind::Call {
                from: Some(from),
                to: Some(to),
                asset_id: Some(asset_id),
            }),
        };
        assert_eq!(receipts_all_some.to_string(), "receipts.0x0808080808080808080808080808080808080808080808080808080808080808.0.call.0x0909090909090909090909090909090909090909090909090909090909090909.0x0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a.0x0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b");

        let receipts_some_none = Streams::Receipts {
            tx_id: Some(tx_id),
            index: None,
            kind: Some(ReceiptKind::Return { id: None }),
        };
        assert_eq!(receipts_some_none.to_string(), "receipts.0x0808080808080808080808080808080808080808080808080808080808080808.*.return.*");

        let receipts_all_none = Streams::Receipts {
            tx_id: None,
            index: None,
            kind: None,
        };
        assert_eq!(receipts_all_none.to_string(), "receipts.>");
    }

    #[test]
    fn test_utxos_display() {
        let utxos_some = Streams::UTXOs {
            kind: Some(UTXOKind::Coin {
                hash: Some("hash123".to_string()),
            }),
        };
        assert_eq!(utxos_some.to_string(), "utxos.coin.hash123");

        let utxos_some_none = Streams::UTXOs {
            kind: Some(UTXOKind::Message { hash: None }),
        };
        assert_eq!(utxos_some_none.to_string(), "utxos.message.*");

        let utxos_none = Streams::UTXOs { kind: None };
        assert_eq!(utxos_none.to_string(), "utxos.>");
    }

    #[test]
    fn test_logs_display() {
        let logs_all_some = Streams::Logs {
            block_height: Some(100),
            tx_id: Some("tx123".to_string()),
            receipt_index: Some(2),
            log_id: Some("log456".to_string()),
        };
        assert_eq!(logs_all_some.to_string(), "logs.100.tx123.2.log456");

        let logs_some_none = Streams::Logs {
            block_height: Some(100),
            tx_id: None,
            receipt_index: Some(2),
            log_id: None,
        };
        assert_eq!(logs_some_none.to_string(), "logs.100.*.2.*");

        let logs_all_none = Streams::Logs {
            block_height: None,
            tx_id: None,
            receipt_index: None,
            log_id: None,
        };
        assert_eq!(logs_all_none.to_string(), "logs.>");
    }

    #[test]
    fn test_by_id_display() {
        let contract_id = fuel_tx::ContractId::from([12u8; 32]);
        let asset_id = fuel_types::AssetId::from([13u8; 32]);
        let address = fuel_tx::Address::from([14u8; 32]);

        let by_id_transactions = Streams::ById(ByIdCategory::Transactions(Some(
            Identifier::ContractId(Some(contract_id)),
        )));
        assert_eq!(by_id_transactions.to_string(), "by_id.transactions.contract_id.0x0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c");

        let by_id_inputs = Streams::ById(ByIdCategory::Inputs(Some(Identifier::AssetId(Some(
            asset_id,
        )))));
        assert_eq!(by_id_inputs.to_string(), "by_id.input.asset_id.0x0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d");

        let by_id_outputs = Streams::ById(ByIdCategory::Outputs(Some(Identifier::Address(Some(
            address,
        )))));
        assert_eq!(by_id_outputs.to_string(), "by_id.output.address.0x0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e");

        let by_id_receipts = Streams::ById(ByIdCategory::Receipts(None));
        assert_eq!(by_id_receipts.to_string(), "by_id.receipts.>");
    }

    #[test]
    fn test_utxo_kind_display_with_none() {
        let utxo_kind = UTXOKind::Message { hash: None };
        assert_eq!(utxo_kind.to_string(), "message.*");
    }

    #[test]
    fn test_contract_id_inputs() {
        let contract_id = fuel_tx::ContractId::from([1u8; 32]);
        let input = Streams::Inputs {
            tx_id: Some(fuel_tx::Bytes32::from([4u8; 32])),
            index: Some(2),
            kind: Some(InputKind::Contract {
                contract_id: Some(contract_id),
            }),
        };
        assert_eq!(input.to_string(), format!("inputs.0x0404040404040404040404040404040404040404040404040404040404040404.2.contract.0x{}", contract_id));

        // Test with None contract_id
        let input = Streams::Inputs {
            tx_id: Some(fuel_tx::Bytes32::from([5u8; 32])),
            index: Some(2),
            kind: Some(InputKind::Contract { contract_id: None }),
        };
        assert_eq!(input.to_string(), "inputs.0x0505050505050505050505050505050505050505050505050505050505050505.2.contract.*");
    }

    #[test]
    fn test_contract_id_outputs() {
        let contract_id = fuel_tx::ContractId::from([2u8; 32]);

        // Test Contract output
        let output = Streams::Outputs {
            tx_id: Some(fuel_tx::Bytes32::from([6u8; 32])),
            index: Some(1),
            kind: Some(OutputKind::Contract {
                contract_id: Some(contract_id),
            }),
        };
        assert_eq!(output.to_string(), format!("outputs.0x0606060606060606060606060606060606060606060606060606060606060606.1.contract.0x0202020202020202020202020202020202020202020202020202020202020202"));

        // Test ContractCreated output
        let output = Streams::Outputs {
            tx_id: Some(fuel_tx::Bytes32::from([7u8; 32])),
            index: Some(1),
            kind: Some(OutputKind::ContractCreated {
                contract_id: Some(contract_id),
            }),
        };
        assert_eq!(output.to_string(), format!("outputs.0x0707070707070707070707070707070707070707070707070707070707070707.1.contract_created.0x{}", contract_id));

        // Test with None contract_id
        let output = Streams::Outputs {
            tx_id: Some(fuel_tx::Bytes32::from([8u8; 32])),
            index: Some(1),
            kind: Some(OutputKind::Contract { contract_id: None }),
        };
        assert_eq!(output.to_string(), "outputs.0x0808080808080808080808080808080808080808080808080808080808080808.1.contract.*");
    }

    #[test]
    fn test_contract_id_receipts() {
        let contract_id = fuel_tx::ContractId::from([1u8; 32]);
        let sub_id = fuel_tx::Bytes32::from([2u8; 32]);

        // Test Mint receipt
        let receipt = Streams::Receipts {
            tx_id: Some(fuel_tx::Bytes32::from([9u8; 32])),
            index: Some(0),
            kind: Some(ReceiptKind::Mint {
                contract_id: Some(contract_id),
                sub_id: Some(sub_id),
            }),
        };
        assert_eq!(receipt.to_string(), format!("receipts.0x0909090909090909090909090909090909090909090909090909090909090909.0.mint.0x0101010101010101010101010101010101010101010101010101010101010101.0x0202020202020202020202020202020202020202020202020202020202020202"));

        // Test Burn receipt
        let receipt = Streams::Receipts {
            tx_id: Some(fuel_tx::Bytes32::from([10u8; 32])),
            index: Some(0),
            kind: Some(ReceiptKind::Burn {
                contract_id: Some(contract_id),
                sub_id: None,
            }),
        };
        assert_eq!(receipt.to_string(), format!("receipts.0x0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a.0.burn.0x0101010101010101010101010101010101010101010101010101010101010101.*"));

        // Test with None contract_id
        let receipt = Streams::Receipts {
            tx_id: Some(fuel_tx::Bytes32::from([11u8; 32])),
            index: Some(0),
            kind: Some(ReceiptKind::Mint {
                contract_id: None,
                sub_id: Some(sub_id),
            }),
        };
        assert_eq!(receipt.to_string(), format!("receipts.0x0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b.0.mint.*.0x0202020202020202020202020202020202020202020202020202020202020202"));
    }

    #[test]
    fn test_by_id_with_contract_id() {
        let contract_id = fuel_tx::ContractId::from([4u8; 32]);

        // Test ByIdCategory::Transactions
        let by_id = Streams::ById(ByIdCategory::Transactions(Some(Identifier::ContractId(
            Some(contract_id),
        ))));
        assert_eq!(
            by_id.to_string(),
            format!("by_id.transactions.contract_id.0x{}", contract_id)
        );

        // Test ByIdCategory::Inputs
        let by_id = Streams::ById(ByIdCategory::Inputs(Some(Identifier::ContractId(Some(
            contract_id,
        )))));
        assert_eq!(
            by_id.to_string(),
            format!("by_id.input.contract_id.0x{}", contract_id)
        );

        // Test ByIdCategory::Outputs
        let by_id = Streams::ById(ByIdCategory::Outputs(Some(Identifier::ContractId(Some(
            contract_id,
        )))));
        assert_eq!(
            by_id.to_string(),
            format!("by_id.output.contract_id.0x{}", contract_id)
        );

        // Test ByIdCategory::Receipts
        let by_id = Streams::ById(ByIdCategory::Receipts(Some(Identifier::ContractId(Some(
            contract_id,
        )))));
        assert_eq!(
            by_id.to_string(),
            format!("by_id.receipts.contract_id.0x{}", contract_id)
        );
    }

    #[test]
    fn test_asset_id_inputs() {
        let asset_id = fuel_types::AssetId::from([1u8; 32]);
        let owner = fuel_tx::Address::from([2u8; 32]);
        let input = Streams::Inputs {
            tx_id: Some(fuel_tx::Bytes32::from([3u8; 32])),
            index: Some(2),
            kind: Some(InputKind::Coin {
                owner: Some(owner),
                asset_id: Some(asset_id),
            }),
        };
        assert_eq!(input.to_string(), format!("inputs.0x0303030303030303030303030303030303030303030303030303030303030303.2.coin.0x{}.0x{}", owner, asset_id));

        // Test with None asset_id
        let input = Streams::Inputs {
            tx_id: Some(fuel_tx::Bytes32::from([4u8; 32])),
            index: Some(2),
            kind: Some(InputKind::Coin {
                owner: Some(owner),
                asset_id: None,
            }),
        };
        assert_eq!(input.to_string(), format!("inputs.0x0404040404040404040404040404040404040404040404040404040404040404.2.coin.0x{}.*", owner));
    }

    #[test]
    fn test_asset_id_outputs() {
        let asset_id = fuel_types::AssetId::from([2u8; 32]);

        // Test Coin output
        let output = Streams::Outputs {
            tx_id: Some(fuel_tx::Bytes32::from([5u8; 32])),
            index: Some(1),
            kind: Some(OutputKind::Coin {
                to: Some(fuel_tx::Address::from([3u8; 32])),
                asset_id: Some(asset_id),
            }),
        };
        assert_eq!(output.to_string(), format!("outputs.0x0505050505050505050505050505050505050505050505050505050505050505.1.coin.0x{}.0x{}", fuel_tx::Address::from([3u8; 32]), asset_id));

        // Test Change output
        let output = Streams::Outputs {
            tx_id: Some(fuel_tx::Bytes32::from([6u8; 32])),
            index: Some(1),
            kind: Some(OutputKind::Change {
                to: Some(fuel_tx::Address::from([4u8; 32])),
                asset_id: Some(asset_id),
            }),
        };
        assert_eq!(output.to_string(), format!("outputs.0x0606060606060606060606060606060606060606060606060606060606060606.1.change.0x{}.0x{}", fuel_tx::Address::from([4u8; 32]), asset_id));
    }

    #[test]
    fn test_asset_id_receipts() {
        let asset_id = fuel_types::AssetId::from([3u8; 32]);

        // Test Call receipt
        let receipt = Streams::Receipts {
            tx_id: Some(fuel_tx::Bytes32::from([7u8; 32])),
            index: Some(0),
            kind: Some(ReceiptKind::Call {
                from: Some(fuel_tx::ContractId::from([4u8; 32])),
                to: Some(fuel_tx::ContractId::from([5u8; 32])),
                asset_id: Some(asset_id),
            }),
        };
        assert_eq!(receipt.to_string(), format!("receipts.0x0707070707070707070707070707070707070707070707070707070707070707.0.call.0x{}.0x{}.0x{}", fuel_tx::Address::from([4u8; 32]), fuel_tx::Address::from([5u8; 32]), asset_id));

        // Test Transfer receipt
        let receipt = Streams::Receipts {
            tx_id: Some(fuel_tx::Bytes32::from([8u8; 32])),
            index: Some(0),
            kind: Some(ReceiptKind::Transfer {
                from: Some(fuel_tx::ContractId::from([4u8; 32])),
                to: Some(fuel_tx::ContractId::from([5u8; 32])),
                asset_id: Some(asset_id),
            }),
        };
        assert_eq!(receipt.to_string(), format!("receipts.0x0808080808080808080808080808080808080808080808080808080808080808.0.transfer.0x{}.0x{}.0x{}", fuel_tx::ContractId::from([4u8; 32]), fuel_tx::ContractId::from([5u8; 32]), asset_id));
    }

    #[test]
    fn test_message_input() {
        let sender = fuel_tx::Address::from([3u8; 32]);
        let recipient = fuel_tx::Address::from([4u8; 32]);
        let input = Streams::Inputs {
            tx_id: Some(fuel_tx::Bytes32::from([5u8; 32])),
            index: Some(1),
            kind: Some(InputKind::Message {
                sender: Some(sender),
                recipient: Some(recipient),
            }),
        };
        assert_eq!(input.to_string(), format!("inputs.0x0505050505050505050505050505050505050505050505050505050505050505.1.message.0x{}.0x{}", sender, recipient));
    }

    #[test]
    fn test_message_input_with_none() {
        let sender = fuel_tx::Address::from([5u8; 32]);
        let input = Streams::Inputs {
            tx_id: Some(fuel_tx::Bytes32::from([6u8; 32])),
            index: Some(1),
            kind: Some(InputKind::Message {
                sender: Some(sender),
                recipient: None,
            }),
        };
        assert_eq!(input.to_string(), format!("inputs.0x0606060606060606060606060606060606060606060606060606060606060606.1.message.0x{}.*", sender));
    }

    #[test]
    fn test_message_input_all_none() {
        let input = Streams::Inputs {
            tx_id: Some(fuel_tx::Bytes32::from([7u8; 32])),
            index: Some(1),
            kind: Some(InputKind::Message {
                sender: None,
                recipient: None,
            }),
        };
        assert_eq!(input.to_string(), "inputs.0x0707070707070707070707070707070707070707070707070707070707070707.1.message.*.*");
    }

    #[test]
    fn test_output_kind_coin() {
        let to = fuel_tx::Address::from([1u8; 32]);
        let asset_id = fuel_types::AssetId::from([2u8; 32]);
        let output = Streams::Outputs {
            tx_id: Some(fuel_tx::Bytes32::from([8u8; 32])),
            index: Some(0),
            kind: Some(OutputKind::Coin {
                to: Some(to),
                asset_id: Some(asset_id),
            }),
        };
        assert_eq!(output.to_string(), format!("outputs.0x0808080808080808080808080808080808080808080808080808080808080808.0.coin.0x{}.0x{}", to, asset_id));
    }

    #[test]
    fn test_output_kind_change() {
        let to = fuel_tx::Address::from([3u8; 32]);
        let asset_id = fuel_types::AssetId::from([4u8; 32]);
        let output = Streams::Outputs {
            tx_id: Some(fuel_tx::Bytes32::from([9u8; 32])),
            index: Some(1),
            kind: Some(OutputKind::Change {
                to: Some(to),
                asset_id: Some(asset_id),
            }),
        };
        assert_eq!(output.to_string(), format!("outputs.0x0909090909090909090909090909090909090909090909090909090909090909.1.change.0x{}.0x{}", to, asset_id));
    }

    #[test]
    fn test_output_kind_variable() {
        let to = fuel_tx::Address::from([5u8; 32]);
        let asset_id = fuel_types::AssetId::from([6u8; 32]);
        let output = Streams::Outputs {
            tx_id: Some(fuel_tx::Bytes32::from([10u8; 32])),
            index: Some(2),
            kind: Some(OutputKind::Variable {
                to: Some(to),
                asset_id: Some(asset_id),
            }),
        };
        assert_eq!(output.to_string(), format!("outputs.0x0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a.2.variable.0x{}.0x{}", to, asset_id));
    }

    #[test]
    fn test_output_kind_with_none_to() {
        let asset_id = fuel_types::AssetId::from([7u8; 32]);
        let output = Streams::Outputs {
            tx_id: Some(fuel_tx::Bytes32::from([11u8; 32])),
            index: Some(0),
            kind: Some(OutputKind::Coin {
                to: None,
                asset_id: Some(asset_id),
            }),
        };
        assert_eq!(output.to_string(), format!("outputs.0x0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b.0.coin.*.0x{}", asset_id));
    }

    #[test]
    fn test_output_kind_with_none_asset_id() {
        let to = fuel_tx::Address::from([8u8; 32]);
        let output = Streams::Outputs {
            tx_id: Some(fuel_tx::Bytes32::from([12u8; 32])),
            index: Some(1),
            kind: Some(OutputKind::Change {
                to: Some(to),
                asset_id: None,
            }),
        };
        assert_eq!(output.to_string(), format!("outputs.0x0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c.1.change.0x{}.*", to));
    }

    #[test]
    fn test_output_kind_all_none() {
        let output = Streams::Outputs {
            tx_id: Some(fuel_tx::Bytes32::from([13u8; 32])),
            index: Some(2),
            kind: Some(OutputKind::Variable {
                to: None,
                asset_id: None,
            }),
        };
        assert_eq!(output.to_string(), "outputs.0x0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d.2.variable.*.*");
    }

    #[test]
    fn test_identifier_contract_id() {
        let contract_id = fuel_tx::ContractId::from([1u8; 32]);
        let identifier = Identifier::ContractId(Some(contract_id));
        assert_eq!(
            identifier.to_string(),
            format!("contract_id.0x{}", contract_id)
        );
    }

    #[test]
    fn test_identifier_asset_id() {
        let asset_id = fuel_types::AssetId::from([2u8; 32]);
        let identifier = Identifier::AssetId(Some(asset_id));
        assert_eq!(identifier.to_string(), format!("asset_id.0x{}", asset_id));
    }

    #[test]
    fn test_identifier_address() {
        let address = fuel_tx::Address::from([3u8; 32]);
        let identifier = Identifier::Address(Some(address));
        assert_eq!(identifier.to_string(), format!("address.0x{}", address));
    }

    #[test]
    fn test_identifier_none() {
        let identifier = Identifier::ContractId(None);
        assert_eq!(identifier.to_string(), "contract_id.*");
    }

    #[test]
    fn test_receipt_transfer_out_with_all_fields() {
        let from = fuel_tx::ContractId::from([1u8; 32]);
        let to = fuel_tx::Address::from([2u8; 32]);
        let asset_id = fuel_types::AssetId::from([3u8; 32]);

        let receipt_kind = ReceiptKind::TransferOut {
            from: Some(from),
            to: Some(to),
            asset_id: Some(asset_id),
        };
        assert_eq!(receipt_kind.to_string(),
            "transfer_out.0x0101010101010101010101010101010101010101010101010101010101010101.0x0202020202020202020202020202020202020202020202020202020202020202.0x0303030303030303030303030303030303030303030303030303030303030303");
    }

    #[test]
    fn test_receipt_transfer_out_with_none() {
        let receipt_kind = ReceiptKind::TransferOut {
            from: None,
            to: None,
            asset_id: None,
        };
        assert_eq!(receipt_kind.to_string(), "transfer_out.*.*.*");
    }

    #[test]
    fn test_receipt_transfer_out_with_partial_fields() {
        let from = fuel_tx::ContractId::from([4u8; 32]);
        let to = fuel_tx::Address::from([5u8; 32]);

        let receipt_kind = ReceiptKind::TransferOut {
            from: Some(from),
            to: Some(to),
            asset_id: None,
        };
        assert_eq!(receipt_kind.to_string(),
            "transfer_out.0x0404040404040404040404040404040404040404040404040404040404040404.0x0505050505050505050505050505050505050505050505050505050505050505.*");
    }

    #[test]
    fn test_blocks_display_all_none() {
        let block = Streams::Blocks {
            producer: None,
            height: None,
        };
        assert_eq!(block.to_string(), "blocks.>");
    }

    #[test]
    fn test_inputs_display_kind_none() {
        let input = Streams::Inputs {
            tx_id: Some(fuel_tx::Bytes32::from([1u8; 32])),
            index: Some(0),
            kind: None,
        };
        assert_eq!(
            input.to_string(),
            "inputs.0x0101010101010101010101010101010101010101010101010101010101010101.0.>"
        );
    }

    #[test]
    fn test_outputs_display_kind_none() {
        let output = Streams::Outputs {
            tx_id: Some(fuel_tx::Bytes32::from([2u8; 32])),
            index: Some(1),
            kind: None,
        };
        assert_eq!(
            output.to_string(),
            "outputs.0x0202020202020202020202020202020202020202020202020202020202020202.1.>"
        );
    }

    #[test]
    fn test_receipts_display_kind_none() {
        let receipt = Streams::Receipts {
            tx_id: Some(fuel_tx::Bytes32::from([3u8; 32])),
            index: Some(2),
            kind: None,
        };
        assert_eq!(
            receipt.to_string(),
            "receipts.0x0303030303030303030303030303030303030303030303030303030303030303.2.>"
        );
    }

    #[test]
    fn test_logs_display_all_none() {
        let log = Streams::Logs {
            block_height: None,
            tx_id: None,
            receipt_index: None,
            log_id: None,
        };
        assert_eq!(log.to_string(), "logs.>");
    }

    #[test]
    fn test_by_id_transactions_none() {
        let by_id = Streams::ById(ByIdCategory::Transactions(None));
        assert_eq!(by_id.to_string(), "by_id.transactions.>");
    }

    #[test]
    fn test_by_id_inputs_none() {
        let by_id = Streams::ById(ByIdCategory::Inputs(None));
        assert_eq!(by_id.to_string(), "by_id.input.>");
    }

    #[test]
    fn test_by_id_outputs_none() {
        let by_id = Streams::ById(ByIdCategory::Outputs(None));
        assert_eq!(by_id.to_string(), "by_id.output.>");
    }

    #[test]
    fn test_by_id_receipts_none() {
        let by_id = Streams::ById(ByIdCategory::Receipts(None));
        assert_eq!(by_id.to_string(), "by_id.receipts.>");
    }
}
