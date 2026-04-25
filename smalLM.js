import hyperswarm from 'hyperswarm';
import crypto from 'node:crypto';
import b4a from 'b4a';
import os from 'node:os';
import { pipeline, env } from '@xenova/transformers';

// 1. CONFIGURACIÓ CRÍTICA ANTI-BLOQUEIG
env.allowLocalModels = false;
env.useBrowserCache = false;
// Forçem un User-Agent de navegador per evitar l'error "Unauthorized"
env.remoteHost = 'https://huggingface.co';
env.remotePathTemplate = '{model}/resolve/{revision}/{file}';

const swarm = new hyperswarm();
const topic = crypto.createHash('sha256').update('hackupc-tether-mesh-2026').digest();
const SECRET_KEY = 'tether-ultra-secure-key'; 
swarm.join(topic, { server: true, client: true });

const mode = process.argv[2] || 'master';
const nomPC = os.hostname();

// ==========================================
// LÒGICA DEL MASTER (ORQUESTRADOR)
// ==========================================
if (mode === 'master') {
    console.log(`\n🚀 [MASTER] "${nomPC}" orquestrant xarxa P2P...`);
    const clusterNodes = new Map(); 
    let cuaDeTasques = [
        { id: "task_1", prompt: "The future of decentralized computing is", mem: 0.2 },
        { id: "task_2", prompt: "Peer-to-peer networks allow us to", mem: 0.2 }
    ];
    let assignacionsActives = new Map();

    swarm.on('connection', (peer) => {
        peer.on('error', () => {}); 
        const peerId = b4a.toString(peer.remotePublicKey, 'hex').slice(0, 8);

        peer.on('data', (raw) => {
            try {
                const msg = JSON.parse(raw.toString());
                if (msg.type === 'NODE_CAPABILITIES') {
                    clusterNodes.set(peerId, { name: msg.workerName, vram: msg.vram });
                    console.log(`✅ [NODE] "${msg.workerName}" connectat al clúster.`);
                    repartirFeina(peer, peerId);
                }
                if (msg.type === 'EXECUTION_COMPLETE') {
                    console.log(`📩 [RESULTAT] Rebut de ${msg.workerName}:`);
                    console.log(`💬 IA diu: "${msg.result}"`);
                    assignacionsActives.delete(peerId);
                    repartirFeina(peer, peerId);
                }
            } catch (e) {}
        });

        peer.on('close', () => {
            const pendent = assignacionsActives.get(peerId);
            if (pendent) {
                cuaDeTasques.push(pendent.originalData);
                assignacionsActives.delete(peerId);
            }
            clusterNodes.delete(peerId);
        });
    });

    function repartirFeina(peer, peerId) {
        if (cuaDeTasques.length === 0) return;
        const task = cuaDeTasques[0];
        
        cuaDeTasques.shift();
        const signatura = crypto.createHmac('sha256', SECRET_KEY).update(task.id).digest('hex');
        assignacionsActives.set(peerId, { id: task.id, originalData: task });

        peer.write(JSON.stringify({
            type: 'ASSIGN_SHARD',
            subtaskId: task.id,
            prompt: task.prompt,
            signature: signatura
        }));
        console.log(`➡️  Enviant "${task.id}" a la xarxa...`);
    }

// ==========================================
// LÒGICA DEL WORKER (ENGINE ESTABLE)
// ==========================================
} else {
    console.log(`\n⚙️ [WORKER] "${nomPC}" preparant motor d'IA estable...`);
    
    // GPT-2 és el model més compatible i obert per evitar errors d'autorització
    const modelID = 'Xenova/gpt2'; 
    
    try {
        console.log(`🧠 Carregant ${modelID} des de Hugging Face...`);
        const generator = await pipeline('text-generation', modelID);
        console.log("🚀 IA LLESTA. Connectant a la malla P2P...");

        swarm.on('connection', (peer) => {
            peer.on('error', () => {}); 

            peer.write(JSON.stringify({
                type: 'NODE_CAPABILITIES',
                workerName: nomPC,
                vram: 4
            }));

            peer.on('data', async (raw) => {
                try {
                    const msg = JSON.parse(raw.toString());
                    if (msg.type === 'ASSIGN_SHARD') {
                        console.log(`[Worker] Generant text per a: ${msg.subtaskId}...`);
                        
                        const output = await generator(msg.prompt, { 
                            max_new_tokens: 20,
                            temperature: 0.8,
                            do_sample: true
                        });
                        
                        peer.write(JSON.stringify({
                            type: 'EXECUTION_COMPLETE',
                            subtaskId: msg.subtaskId,
                            workerName: nomPC,
                            result: output[0].generated_text.trim(),
                            signature: msg.signature
                        }));
                        console.log("✅ Resposta enviada.");
                    }
                } catch (e) { console.error("Error en processar tasca:", e); }
            });
        });
    } catch (err) {
        console.error("❌ Error carregant el model:", err.message);
        console.log("Consell: Revisa la teva connexió a Internet o prova de desactivar el firewall.");
    }
}