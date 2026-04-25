import { Worker, isMainThread, parentPort } from 'node:worker_threads';
import hyperswarm from 'hyperswarm';
import crypto from 'node:crypto';
import b4a from 'b4a';
import { fileURLToPath } from 'node:url';

// ==========================================
// CORE DOMAIN: SHARDING LOGIC
// ==========================================

class WorkloadDistributor {
    constructor(modelLayers, kvCacheSizePerToken) {
        this.layers = modelLayers;
        this.kvCacheSizePerToken = kvCacheSizePerToken;
        this.totalMemory = this.layers.reduce((sum, l) => sum + l.memory_req_bytes, 0);
    }

    _calculateTensorParallelSplit(nodes) {
        // High-bandwidth threshold for synchronous TP (e.g., 10+ Gbps)
        const tpCandidates = nodes.filter(n => n.network_bandwidth_mbps > 10000);
        
        if (tpCandidates.length >= 2) {
            // Performance Optimization: Group by similar VRAM to minimize bottlenecking
            // Then sort by compute capability (TFLOPS)
            tpCandidates.sort((a, b) => b.vram_bytes - a.vram_bytes || b.tflops - a.tflops);
            
            const degree = Math.min(tpCandidates.length, 8); // Max 8-way TP
            const selected = tpCandidates.slice(0, degree).map(n => n.node_id);
            return { selected, degree };
        }
        return { selected: [], degree: 1 };
    }

    distributeWorkload(availableNodes, batchSize, seqLen) {
        // Greedy Packing: Prioritize nodes with largest VRAM
        let remainingNodes = [...availableNodes].sort((a, b) => b.vram_bytes - a.vram_bytes);
        const subtasks = [];
        let currentLayerIdx = 0;
        
        const kvMemoryReq = batchSize * seqLen * this.kvCacheSizePerToken;

        while (currentLayerIdx < this.layers.length) {
            if (remainingNodes.length === 0) {
                throw new Error("Insufficient cluster VRAM to distribute the complete model.");
            }

            let accumulatedMemory = 0;
            const layerStart = currentLayerIdx;

            const tpResult = this._calculateTensorParallelSplit(remainingNodes);
            let possibleTpVram = 0;
            
            if (tpResult.degree > 1) {
                const usedNodes = remainingNodes.filter(n => tpResult.selected.includes(n.node_id));
                // Logical Fix: TP splits tensors equally; effective VRAM is bounded by the smallest node
                const minVram = Math.min(...usedNodes.map(n => n.vram_bytes));
                possibleTpVram = minVram * tpResult.degree;
            }

            const nextLayer = this.layers[currentLayerIdx];
            const nextLayerMem = nextLayer.memory_req_bytes + (nextLayer.is_attention ? kvMemoryReq : 0);

            let assignedNodes, availableVram, strategy, tpDegree;

            // Decision Matrix: Use TP if viable AND it provides enough memory for the next layer
            if (tpResult.degree > 1 && possibleTpVram * 0.9 >= nextLayerMem) {
                assignedNodes = tpResult.selected;
                tpDegree = tpResult.degree;
                availableVram = possibleTpVram;
                strategy = "tensor";
                
                // Remove assigned nodes from remaining pool immutably
                remainingNodes = remainingNodes.filter(n => !assignedNodes.includes(n.node_id));
            } else {
                const currentNode = remainingNodes.shift();
                assignedNodes = [currentNode.node_id];
                availableVram = currentNode.vram_bytes;
                strategy = "pipeline";
                tpDegree = 1;
            }

            while (currentLayerIdx < this.layers.length) {
                const layer = this.layers[currentLayerIdx];
                let memoryNeeded = layer.memory_req_bytes;
                
                if (layer.is_attention) memoryNeeded += kvMemoryReq;

                // Enforce 10% VRAM safety margin for activations
                if (accumulatedMemory + memoryNeeded > availableVram * 0.9) break;

                accumulatedMemory += memoryNeeded;
                currentLayerIdx++;
            }

            // Prevent infinite loop (architectural orphan) if a layer cannot fit
            if (currentLayerIdx === layerStart) {
                throw new Error(`Nodes [${assignedNodes}] have insufficient VRAM for layer ${layerStart}. Required: ${nextLayerMem}, Available: ${availableVram * 0.9}`);
            }

            // Generate P2P KV Cache Pointers
            const hasAttention = this.layers.slice(layerStart, currentLayerIdx).some(l => l.is_attention);
            const kvMap = {};
            if (hasAttention) {
                for (let i = 0; i < batchSize; i++) {
                    kvMap[`seq_${i}`] = `p2p://${assignedNodes[0]}/kv_cache/seq_${i}/layers_${layerStart}-${currentLayerIdx - 1}`;
                }
            }

            subtasks.push({
                subtaskId: `task_L${layerStart}_L${currentLayerIdx - 1}`,
                targetNodes: assignedNodes,
                layerStart,
                layerEnd: currentLayerIdx - 1,
                requiresKvCache: Object.keys(kvMap).length > 0,
                kvCacheIdMap: kvMap,
                parallelismStrategy: strategy,
                tensorParallelDegree: tpDegree
            });
        }

        return subtasks;
    }
}

// ==========================================
// INFRASTRUCTURE: MASTER/WORKER & NETWORKING
// ==========================================

const mode = process.argv[2] || 'master';

if (mode === 'master') {
    // --- MASTER PROCESS (ORCHESTRATOR) ---
    console.log("[MASTER] Initializing P2P Mesh...");
    
    const swarm = new hyperswarm();
    const topic = crypto.createHash('sha256').update('distributed-llm-mesh').digest();
    swarm.join(topic, { server: true, client: true });

    // Internal cluster representation
    const clusterNodes = [];
    const localNodeId = b4a.toString(swarm.keyPair.publicKey, 'hex').slice(0, 8);
    console.log(`[MASTER] Node ID: ${localNodeId}`);

    // Register local compute capability
    clusterNodes.push({
        node_id: localNodeId,
        vram_bytes: 24 * 1024 ** 3, // 24GB
        tflops: 82.5,
        network_bandwidth_mbps: 20000 // High-speed backplane
    });

    let distributionTriggered = false;

    // Handle incoming peer connections
    swarm.on('connection', (peer) => {
        const peerId = b4a.toString(peer.remotePublicKey, 'hex').slice(0, 8);
        console.log(`[MASTER] Peer connected: ${peerId}`);

        peer.on('data', (rawBuffer) => {
            try {
                const msg = JSON.parse(rawBuffer.toString('utf8'));

                if (msg.type === 'NODE_CAPABILITIES') {
                    console.log(`[MASTER] Received capabilities from: ${peerId}`);
                    // Only add if not already present
                    if (!clusterNodes.find(n => n.node_id === peerId)) {
                        clusterNodes.push({ node_id: peerId, ...msg.data });
                    }
                    
                    // Trigger distribution when cluster reaches at least 2 nodes
                    if (clusterNodes.length >= 2 && !distributionTriggered) {
                        distributionTriggered = true;
                        // Wait slightly to allow more connections
                        setTimeout(() => executeDistribution(clusterNodes, swarm), 1000);
                    }
                } else if (msg.type === 'EXECUTION_COMPLETE') {
                    console.log(`[MASTER] Peer ${peerId} finished Task: ${msg.subtaskId}`);
                }
            } catch (e) {
                // Ignore non-JSON messages
            }
        });
    });

    function executeDistribution(nodes, activeSwarm) {
        console.log("[MASTER] Calculating optimal tensor routing...");
        
        // Mock Model Profiling Data
        const layers = Array.from({ length: 32 }, (_, i) => ({
            layer_idx: i,
            memory_req_bytes: 1.5 * 1024 ** 3, // 1.5GB per layer
            flops_req: 4.2,
            is_attention: i % 2 === 0
        }));

        const distributor = new WorkloadDistributor(layers, 131072); // 128KB KV per token
        
        try {
            const manifest = distributor.distributeWorkload(nodes, 8, 2048);
            console.log(`[MASTER] Sharding Complete. Subtasks Generated: ${manifest.length}`);
            
            // Dispatch via P2P Streams
            manifest.forEach(task => {
                if (task.targetNodes.includes(localNodeId)) {
                    console.log(`[MASTER] Executing local Task: ${task.subtaskId}`);
                    setTimeout(() => {
                        console.log(`[MASTER] Local Task ${task.subtaskId} completed.`);
                    }, (task.layerEnd - task.layerStart + 1) * 150);
                } else {
                    // Route to peer
                    const targetPeerId = task.targetNodes[0];
                    const peerConnection = Array.from(activeSwarm.connections).find(
                        p => b4a.toString(p.remotePublicKey, 'hex').slice(0, 8) === targetPeerId
                    );
                    
                    if (peerConnection) {
                        peerConnection.write(Buffer.from(JSON.stringify({
                            type: 'ASSIGN_SHARD',
                            payload: task
                        })));
                    } else {
                        console.log(`[MASTER] Could not find connection for peer ${targetPeerId}`);
                    }
                }
            });
        } catch (err) {
            console.error(`[MASTER] Distribution Failed: ${err.message}`);
        }
    }

} else if (mode === 'worker') {
    // --- WORKER PROCESS (EXECUTION ENGINE) ---
    console.log("[WORKER] Initializing P2P Mesh...");
    
    const swarm = new hyperswarm();
    const topic = crypto.createHash('sha256').update('distributed-llm-mesh').digest();
    swarm.join(topic, { server: true, client: true });
    
    const localNodeId = b4a.toString(swarm.keyPair.publicKey, 'hex').slice(0, 8);
    console.log(`[WORKER] Node ID: ${localNodeId}`);

    swarm.on('connection', (peer) => {
        const peerId = b4a.toString(peer.remotePublicKey, 'hex').slice(0, 8);
        console.log(`[WORKER] Connected to peer: ${peerId}`);
        
        // Announce capabilities to any new connection
        peer.write(Buffer.from(JSON.stringify({
            type: 'NODE_CAPABILITIES',
            data: {
                vram_bytes: 8 * 1024 ** 3, // 8GB worker
                tflops: 15.0,
                network_bandwidth_mbps: 1000
            }
        })));

        peer.on('data', (rawBuffer) => {
            try {
                const msg = JSON.parse(rawBuffer.toString('utf8'));
                
                if (msg.type === 'ASSIGN_SHARD') {
                    const task = msg.payload;
                    console.log(`[WORKER] Received Subtask ${task.subtaskId} [Strategy: ${task.parallelismStrategy}]`);
                    
                    const executionTimeMs = (task.layerEnd - task.layerStart + 1) * 150;
                    
                    setTimeout(() => {
                        console.log(`[WORKER] Task ${task.subtaskId} completed.`);
                        peer.write(Buffer.from(JSON.stringify({
                            type: 'EXECUTION_COMPLETE',
                            subtaskId: task.subtaskId,
                            status: 'success'
                        })));
                    }, executionTimeMs);
                }
            } catch (e) {
                // Ignore non-JSON messages
            }
        });
    });
} else {
    console.log("Usage: node dividirModel.js [master|worker]");
    process.exit(1);
}