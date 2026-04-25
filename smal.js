import hyperswarm from 'hyperswarm';
import crypto from 'node:crypto';
import b4a from 'b4a';
import os from 'node:os';
import { pipeline, env } from '@huggingface/transformers';

// ==========================================
// CONFIGURACIÓ (OPCIÓ 2 - CAU AUTOMÀTICA)
// ==========================================
// Deixem que Transformers.js gestioni la descàrrega i la memòria cau per defecte.
// No cal forçar rutes remotes ni bloquejar models locals.

const swarm = new hyperswarm();
const topic = crypto.createHash('sha256').update('hackupc-tether-smollm-2026').digest();
const SECRET_KEY = 'tether-ultra-secure-key'; 
swarm.join(topic, { server: true, client: true });

const mode = process.argv[2] || 'master';
const nomPC = os.hostname();

// ==========================================
// LÒGICA DEL MASTER (ORQUESTRADOR)
// ==========================================
if (mode === 'master') {
    console.log(`\n🚀 [MASTER] "${nomPC}" orquestrant xarxa SmolLM2...`);
    const clusterNodes = new Map(); 
    let cuaDeTasques = [
        { id: "task_1", prompt: "What is a peer-to-peer network?", mem: 0.3 },
        { id: "task_2", prompt: "Explain the importance of data privacy.", mem: 0.3 }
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
                    console.log(`✅ [NODE] "${msg.workerName}" llast per calcular.`);
                    repartirFeina(peer, peerId);
                }
                if (msg.type === 'EXECUTION_COMPLETE') {
                    console.log(`📩 [RESULTAT] Rebut de ${msg.workerName}:`);
                    console.log(`💬 SmolLM2 diu: "${msg.result}"\n`);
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
        console.log(`➡️  Enviant tasca intel·ligent a la malla...`);
    }

// ==========================================
// LÒGICA DEL WORKER (SMOLLM ENGINE)
// ==========================================
} else {
    console.log(`\n⚙️ [WORKER] "${nomPC}" preparant SmolLM2-135M...`);
    
    // Aquest model és més avançat que GPT-2 i entén instruccions
    const modelID = 'HuggingFaceTB/SmolLM2-135M-Instruct';
    
    // Fem servir una funció asíncrona autoejecutable per poder fer l'await del model
    (async () => {
        try {
            console.log(`🧠 Carregant ${modelID} (aprox 360MB la primera vegada)...`);
            console.log(`⏳ Tingues paciència, si és el primer cop trigarà una mica en descarregar-se.`);
            
            const generator = await pipeline('text-generation', modelID);
            console.log("🚀 SMOLLM LLEST. Esperant ordres P2P...");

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
                            console.log(`\n[Worker] Generant resposta per a: ${msg.subtaskId}...`);
                            
                            // Format de xat per a SmolLM2
                            const chatPrompt = `<|im_start|>user\n${msg.prompt}<|im_end|>\n<|im_start|>assistant\n`;
                            
                            const output = await generator(chatPrompt, { 
                                max_new_tokens: 60,
                                temperature: 0.7,
                                do_sample: true,
                                repetition_penalty: 1.2
                            });
                            
                            // Netegem la resposta per treure el prompt del xat
                            const fullText = output[0].generated_text;
                            const parts = fullText.split('<|im_start|>assistant\n');
                            const result = parts[parts.length - 1].trim();
                            
                            peer.write(JSON.stringify({
                                type: 'EXECUTION_COMPLETE',
                                subtaskId: msg.subtaskId,
                                workerName: nomPC,
                                result: result,
                                signature: msg.signature
                            }));
                            console.log("✅ Resposta enviada al Master.");
                        }
                    } catch (e) { 
                        console.error("❌ Error en processar la tasca:", e); 
                    }
                });
            });
        } catch (err) {
            console.error("❌ Error carregant SmolLM2:", err.message);
        }
    })();
}