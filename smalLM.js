import hyperswarm from 'hyperswarm';
import crypto from 'node:crypto';
import b4a from 'b4a';
import os from 'node:os';
import readline from 'node:readline';
import { pipeline, env } from '@huggingface/transformers';

env.allowLocalModels = false;
env.useBrowserCache = false;

const swarm = new hyperswarm();
const topic = crypto.createHash('sha256').update('hackupc-tether-cluster-2026').digest();
const SECRET_KEY = 'tether-ultra-secure-key'; 
swarm.join(topic, { server: true, client: true });

const mode = process.argv[2] || 'master';
const nomPC = os.hostname();

if (mode === 'master') {
    console.log(`\n🚀 [MASTER] "${nomPC}" actiu.`);
    
    // ESTRUCTURES PER A GESTIÓ MULTI-NODE
    const nodesActius = new Map(); // peerId -> dades del node i objecte peer
    const rl = readline.createInterface({ input: process.stdin, output: process.stdout });

    // 1. INTERFÍCIE D'USUARI INDEPENDENT
    const iniciarChatEscalat = () => {
        rl.question('\n✍️  Prompt per al clúster: ', (input) => {
            if (!input.trim() || nodesActius.size === 0) {
                if (nodesActius.size === 0) console.log("⚠️ Esperant connexió de workers...");
                return iniciarChatEscalat();
            }

            // --- MATRIU DE DECISIÓ (Decision Matrix) ---
            // Busquem el node amb millors specs (més VRAM o més TFLOPS)
            let millorNodeId = null;
            let maxVram = -1;

            for (const [id, info] of nodesActius) {
                if (info.vram > maxVram) {
                    maxVram = info.vram;
                    millorNodeId = id;
                }
            }

            const seleccionat = nodesActius.get(millorNodeId);
            const taskId = "task_" + Date.now();
            const signatura = crypto.createHmac('sha256', SECRET_KEY).update(taskId).digest('hex');

            seleccionat.peer.write(JSON.stringify({
                type: 'ASSIGN_SHARD',
                subtaskId: taskId,
                prompt: input,
                signature: signatura
            }));

            console.log(`➡️  Assignat a "${seleccionat.name}" (${seleccionat.vram}GB VRAM)`);
            iniciarChatEscalat(); // Permet escriure la següent mentre la IA pensa
        });
    };

    iniciarChatEscalat();

    // 2. GESTIÓ DE CONNEXIONS P2P
    swarm.on('connection', (peer) => {
        const peerId = b4a.toString(peer.remotePublicKey, 'hex').slice(0, 8);
        peer.on('error', () => {});

        peer.on('data', (raw) => {
            try {
                const msg = JSON.parse(raw.toString());

                if (msg.type === 'NODE_CAPABILITIES') {
                    // Guardem el node a la nostra Matriu de Recursos
                    nodesActius.set(peerId, {
                        peer: peer,
                        name: msg.workerName,
                        vram: msg.vram,
                        tflops: msg.tflops
                    });
                    console.log(`\n✅ [NODE AFEGIT] "${msg.workerName}" | ${msg.vram}GB VRAM | ${msg.tflops} TFLOPS`);
                }

                if (msg.type === 'EXECUTION_COMPLETE') {
                    console.log(`\n📩 [RESULTAT REBUT] de ${msg.workerName}:`);
                    console.log(`🤖 IA: ${msg.result}`);
                }
            } catch (e) {}
        });

        peer.on('close', () => {
            const node = nodesActius.get(peerId);
            if (node) console.log(`\n❌ Node "${node.name}" desconnectat.`);
            nodesActius.delete(peerId);
        });
    });

} else {
    // ==========================================
    // LÒGICA DEL WORKER (MOTOR IA)
    // ==========================================
    console.log(`\n⚙️ [WORKER] "${nomPC}" mesurant hardware...`);
    
    // Simulem specs reals del PC (podeu posar-les fixes segons el vostre portàtil)
    const hardware = {
        vram: Math.floor(Math.random() * 8) + 4, // Entre 4 i 12 GB
        tflops: (Math.random() * 20 + 10).toFixed(1)
    };

    const modelID = 'HuggingFaceTB/SmolLM2-135M-Instruct';

    (async () => {
        try {
            console.log(`🧠 Carregant ${modelID}...`);
            const generator = await pipeline('text-generation', modelID);
            console.log("🚀 IA LLESTA.");

            swarm.on('connection', (peer) => {
                peer.on('error', () => {});
                
                // Enviem les nostres capacitats al Master
                peer.write(JSON.stringify({
                    type: 'NODE_CAPABILITIES',
                    workerName: nomPC,
                    ...hardware
                }));

                peer.on('data', async (raw) => {
                    const msg = JSON.parse(raw.toString());
                    if (msg.type === 'ASSIGN_SHARD') {
                        console.log(`\n[Processant...] ${msg.prompt}`);
                        const chatPrompt = `<|im_start|>user\n${msg.prompt}<|im_end|>\n<|im_start|>assistant\n`;
                        
                        const output = await generator(chatPrompt, { max_new_tokens: 60 });
                        const result = output[0].generated_text.split('<|im_start|>assistant\n')[1] || "Error en format";

                        peer.write(JSON.stringify({
                            type: 'EXECUTION_COMPLETE',
                            workerName: nomPC,
                            result: result.trim(),
                            signature: msg.signature
                        }));
                    }
                });
            });
        } catch (err) { console.error("Error Worker:", err); }
    })();
}