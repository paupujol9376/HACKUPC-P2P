# HACKUPC-P2P
﻿# HACKUPC-P2P
# Tether AI: P2P Decentralized AI Cluster

Tether AI is a decentralized, peer-to-peer (P2P) infrastructure designed to distribute Artificial Intelligence inference across local or global clusters of devices. By leveraging the collective compute power of multiple "worker" nodes, the system allows for parallel processing of prompts without reliance on centralized cloud providers.

## Project Vision
Tether AI introduces the concept of Broadcast Computing. In this model, a single user prompt is received by a Master node and orchestrated across multiple worker nodes simultaneously. This architecture enables real-time comparison of model outputs and efficient distribution of inference tasks across consumer-grade hardware.

## Technical Stack
Frontend: Developed using React and Vite.
P2P Networking: Utilizes hyperswarm for decentralized node discovery through a Distributed Hash Table (DHT).
Runtime Environment: Built on Node.js.
AI Engine: Implemented via @huggingface/transformers, specifically utilizing the SmolLM2-135M-Instruct model for local execution on worker nodes.
Communication: WebSockets serve as the bridge between the P2P Orchestrator and the React user interface.

---

## System Architecture

### 1. Master Node (Orchestrator)
The Master node functions as the central hub and administrative bridge for the cluster:
 **WebSocket Server**: Hosts the communication gateway for the React frontend on port 8080.
 **P2P Host**: Manages the Hyperswarm network to discover and monitor worker nodes.
 **Task Management**: Signs every outbound task using **HMAC (SHA256)** with a secure key to ensure only authorized prompts are processed by the cluster.
 **Integration**: Automatically initiates the frontend development server upon startup.

### 2. Worker Nodes (Execution)
Any device on the network can be configured as a worker node:
 **Local Inference**: Loads the **SmolLM2** model into local memory for execution.
 **Task Verification**: Validates the Master node's HMAC signature before processing any prompt to prevent unauthorized task injection.
 **Response Generation**: Generates results locally and transmits them back to the Master node via the P2P stream.

### 3. Frontend Interface
 **Real-time Monitoring**: Provides a dynamic visualization of currently connected nodes and their active status.
 **Parallel Output**: Features a specialized interface that displays responses from all active worker nodes simultaneously, demonstrating the system's broadcast capabilities.

---

## Installation and Deployment

### Prerequisites
 Node.js version 18 or higher.
 The `npm` or `yarn` package manager.

### Installation
```bash
git clone [https://github.com/your-repo/tether-ai.git](https://github.com/your-repo/tether-ai.git)
cd tether-ai
npm install

### How to use it:
1. node small.js master
2. npx vite
3. (From other nodes) node small.js worker
