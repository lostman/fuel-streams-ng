#!/bin/bash

# Check if chain-configuration directory exists
if [ ! -d "./chain-configuration" ]; then
    echo "Error: chain-configuration directory not found."
    echo "Please clone it from GitHub using:"
    echo "git clone https://github.com/FuelLabs/chain-configuration.git"
    exit 1
fi

# Load environment variables from the .env file
if [ -f .env ]; then
    export $(grep -v '^#' .env | xargs)
fi

# Check required environment variables
if [ -z "${RELAYER}" ]; then
    echo "Error: RELAYER environment variable is not set."
    echo "Please set it in your .env file or environment."
    exit 1
fi

if [ -z "${P2P_PRIVATE_KEY}" ]; then
    echo "Error: P2P_PRIVATE_KEY environment variable is not set."
    echo "Please set it in your .env file or environment."
    exit 1
fi

cargo run -- \
    --service-name=sepolia-testnet \
    --keypair "${P2P_PRIVATE_KEY}" \
    --relayer "${RELAYER}" \
    --ip=0.0.0.0 --port=4000 --peering-port=30333 \
    --db-path=~/.fuel-sepolia-testnet \
    --snapshot "./chain-configuration/ignition-dev" \
    --utxo-validation \
    --poa-instant false \
    --enable-p2p \
    --reserved-nodes /dns4/p2p-testnet.fuel.network/tcp/30333/p2p/16Uiu2HAmDxoChB7AheKNvCVpD4PHJwuDGn8rifMBEHmEynGHvHrf \
    --sync-header-batch-size 100 \
    --enable-relayer \
    --relayer-v2-listening-contracts=0x01855B78C1f8868DE70e84507ec735983bf262dA \
    --relayer-da-deploy-height=5827607 \
    --relayer-log-page-size=500 \
    --sync-block-stream-buffer-size 30