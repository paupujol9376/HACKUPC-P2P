import hyperswarm from 'hyperswarm';
import crypto from 'node:crypto';
import b4a from 'b4a';
import os from 'node:os';
import readline from 'node:readline';
import { pipeline, env } from '@huggingface/transformers';

// 1. CONFIGURACIÓ DE L'ENTORN
env.allowLocalModels = false;
env.useBrowserCache = false;

const swarm = new hyperswarm();
const topic = crypto.createHash('sha256').update('hackupc-tether-final-2026').digest();
const SECRET_KEY = 'tether-ultra-secure-key'; 
swarm.join(topic, { server: true, client: true });

const mode = process.argv[2] || 'master';
const nomPC = os.hostname();

// ==========================================
// LÒGICA DEL MASTER (ORQUESTRADOR INTERACTIU)
// ==========================================
if (mode === 'master') {
    console.log(`\n🚀 [MASTER] "${nomPC}" orquestrant clúster P2P...`);
    console.log(`📡 Esperant que un Worker es connecti per començar el xat...`);

    const clusterNodes = new Map();
    const rl = readline.createInterface({ input: process.stdin, output: process.stdout });

    // Funció per demanar input a l'usuari
    const ferPreguntaAlTeclat = (peer) => {
        rl.question('\n✍️  Escriu prompt per a la xarxa: ', (input) => {
            if (!input.trim()) return ferPreguntaAlTeclat(peer);

            const taskId = "task_" + Date.now();
            // Generem signatura HMAC per a la integritat
            const signatura = crypto.createHmac('sha256', SECRET_KEY).update(taskId).digest('hex');

            const payload = {
                type: 'ASSIGN_SHARD',
                subtaskId: taskId,
                prompt: input,
                signature: signatura
            };

            peer.write(JSON.stringify(payload));
            console.log(`➡️  Enviant a la xarxa P2P...`);
        });
    };

    swarm.on('connection', (peer) => {
        peer.on('error', () => {});
        const peerId = b4a.toString(peer.remotePublicKey, 'hex').slice(0, 8);

        peer.on('data', (raw) => {
            try {
                const msg = JSON.parse(raw.toString());

                if (msg.type === 'NODE_CAPABILITIES') {
                    clusterNodes.set(peerId, msg.workerName);
                    console.log(`\n✅ [NODE] "${msg.workerName}" connectat i llest per calcular.`);
                    ferPreguntaAlTeclat(peer);
                }

                if (msg.type === 'EXECUTION_COMPLETE') {
                    console.log(`\n📩 [RESULTAT REBUT]`);
                    console.log(`🤖 IA (${msg.workerName}): ${msg.result}`);
                    // Tornem a demanar una pregunta un cop rebuda la resposta
                    ferPreguntaAlTeclat(peer);
                }
            } catch (e) {
                console.error("❌ Error processant resposta.");
            }
        });

        peer.on('close', () => {
            console.log(`\n❌ Node desconnectat. Esperant nova connexió...`);
            clusterNodes.delete(peerId);
        });
    });

// ==========================================
// LÒGICA DEL WORKER (MOTOR IA SMOLLM2)
// ==========================================
} else {
    console.log(`\n⚙️ [WORKER] "${nomPC}" preparant SmolLM2...`);
    const modelID = 'HuggingFaceTB/SmolLM2-135M-Instruct';

    (async () => {
        try {
            console.log(`🧠 Carregant ${modelID}...`);
            const generator = await pipeline('text-generation', modelID);
            console.log("🚀 IA LLESTA. Connectat a la malla i esperant ordres...");

            swarm.on('connection', (peer) => {
                peer.on('error', () => {});

                // S'anuncia al Master
                peer.write(JSON.stringify({
                    type: 'NODE_CAPABILITIES',
                    workerName: nomPC,
                    vram: 4
                }));

                peer.on('data', async (raw) => {
                    try {
                        const msg = JSON.parse(raw.toString());
                        if (msg.type === 'ASSIGN_SHARD') {
                            console.log(`\n[Worker] Processant: "${msg.prompt}"`);

                            const chatPrompt = `<|im_start|>user\n${msg.prompt}<|im_end|>\n<|im_start|>assistant\n`;
                            
                            const output = await generator(chatPrompt, { 
                                max_new_tokens: 80,
                                temperature: 0.7,
                                do_sample: true
                            });

                            const fullText = output[0].generated_text;
                            const result = fullText.split('<|im_start|>assistant\n')[1] || fullText;

                            peer.write(JSON.stringify({
                                type: 'EXECUTION_COMPLETE',
                                subtaskId: msg.subtaskId,
                                workerName: nomPC,
                                result: result.trim(),
                                signature: msg.signature
                            }));
                            console.log("✅ Resposta enviada.");
                        }
                    } catch (e) {
                        console.error("❌ Error en la inferència.");
                    }
                });
            });
        } catch (err) {
            console.error("❌ Error carregant el model:", err.message);
        }
    })();
}