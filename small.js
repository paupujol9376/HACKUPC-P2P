import hyperswarm from 'hyperswarm';
import crypto     from 'node:crypto';
import b4a        from 'b4a';
import os         from 'node:os';
import readline   from 'node:readline';
import { pipeline, env } from '@huggingface/transformers';

// ─── Configuració de l'Entorn ───────────────────────────────────────────────
env.allowLocalModels = false;
env.useBrowserCache  = false;

const SECRET_KEY  = 'tether-ultra-secure-key';
const nomPC       = os.hostname();
const mode        = process.argv[2] || 'master';

// ─── Tòpic de xarxa P2P ──────────────────────────────────────────────────────
function makeTopic() {
    return crypto.createHash('sha256').update('hackupc-tether-final-2026').digest();
}

// ─── Helpers NDJSON (Evita errors de trames tallades) ────────────────────────
function writeJSON(peer, obj) {
    try {
        peer.write(JSON.stringify(obj) + '\n');
    } catch (err) { /* Socket tancat */ }
}

function makeNDJSONParser(onMessage) {
    let buf = '';
    return (rawChunk) => {
        buf += rawChunk.toString('utf8');
        const lines = buf.split('\n');
        buf = lines.pop();
        for (const line of lines) {
            const t = line.trim();
            if (!t) continue;
            try { onMessage(JSON.parse(t)); } catch { }
        }
    };
}

// ─── Seguretat HMAC ──────────────────────────────────────────────────────────
function signTask(taskId) {
    return crypto.createHmac('sha256', SECRET_KEY).update(taskId).digest('hex');
}

function verifyTask(taskId, sig) {
    const expected = signTask(taskId);
    try {
        return crypto.timingSafeEqual(Buffer.from(sig, 'hex'), Buffer.from(expected, 'hex'));
    } catch { return false; }
}

function peerShortId(publicKey) {
    return b4a.toString(publicKey, 'hex').slice(0, 8);
}

// =============================================================================
// MASTER — Orquestrador Paral·lel (Broadcast)
// =============================================================================
if (mode === 'master') {
    console.log(`\n🚀 [MASTER] "${nomPC}" - Mode Paral·lel Actiu`);
    console.log(`📡 Esperant workers... (Recorda: sudo systemctl stop firewalld)`);

    const workers = new Map(); // pid -> { peer, workerName }
    const swarm = new hyperswarm();
    swarm.join(makeTopic(), { server: true, client: false });

    const rl = readline.createInterface({ input: process.stdin, output: process.stdout });

    // Funció per enviar a tots els nodes alhora
    function broadcast(input) {
        if (workers.size === 0) {
            console.log("\n⚠️  No hi ha workers connectats. Tasca ignorada.");
            return;
        }
        const taskId = `task_${Date.now()}`;
        const sig = signTask(taskId);
        
        console.log(`\n➡️  [${taskId}] Difonent a ${workers.size} nodes en paral·lel...`);
        for (const [pid, info] of workers) {
            writeJSON(info.peer, {
                type: 'ASSIGN_SHARD',
                subtaskId: taskId,
                prompt: input.trim(),
                signature: sig
            });
            console.log(`   👉 Enviat a "${info.workerName}" (${pid})`);
        }
    }

    // Bucle d'input independent (No bloqueja l'event loop)
    const startInput = () => {
        rl.question('\n✍️  Prompt: ', (answer) => {
            if (answer.trim()) {
                broadcast(answer);
            }
            startInput(); // Reinicia el prompt immediatament
        });
    };

    startInput();

    swarm.on('connection', (peer) => {
        const pid = peerShortId(peer.remotePublicKey);
        
        // Salutació inicial per confirmar que som el Master
        setTimeout(() => writeJSON(peer, { type: 'MASTER_HELLO', masterId: pid }), 200);

        peer.on('data', makeNDJSONParser((msg) => {
            if (msg.type === 'NODE_CAPABILITIES') {
                workers.set(pid, { peer, workerName: msg.workerName });
                console.log(`\n✅ [NODE] "${msg.workerName}" (${pid}) connectat.`);
                console.log(`📊 Clúster actual: ${workers.size} nodes.`);
            }
            if (msg.type === 'EXECUTION_COMPLETE') {
                console.log(`\n📩 [RESULTAT] de "${msg.workerName}" (${pid}):`);
                console.log(`💬 IA: ${msg.result}`);
            }
        }));

        peer.on('close', () => {
            workers.delete(pid);
            console.log(`\n❌ Node ${pid} desconnectat. Restants: ${workers.size}`);
        });
        
        peer.on('error', () => {}); 
    });

// =============================================================================
// WORKER — Motor d'IA (SmolLM2)
// =============================================================================
} else {
    const workerName = `${nomPC}:${process.pid}`;
    console.log(`\n⚙️  [WORKER] "${workerName}" carregant SmolLM2...`);

    (async () => {
        try {
            // Carrega el model d'IA
            const generator = await pipeline('text-generation', 'HuggingFaceTB/SmolLM2-135M-Instruct');
            console.log('🚀 IA LLESTA. Buscant el Master...');

            const swarm = new hyperswarm();
            swarm.join(makeTopic(), { server: false, client: true });

            swarm.on('connection', (peer) => {
                const pid = peerShortId(peer.remotePublicKey);
                let masterConfirmed = false;

                const parse = makeNDJSONParser(async (msg) => {
                    // 1. Identificació amb el Master
                    if (msg.type === 'MASTER_HELLO') {
                        masterConfirmed = true;
                        console.log(`🔗 Connectat al Master (${pid}). S'estan enviant capacitats...`);
                        writeJSON(peer, { 
                            type: 'NODE_CAPABILITIES', 
                            workerName, 
                            vram: 4 
                        });
                        return;
                    }

                    // 2. Processament de tasques
                    if (msg.type === 'ASSIGN_SHARD' && masterConfirmed) {
                        // Verificació d'integritat
                        if (!verifyTask(msg.subtaskId, msg.signature)) {
                            console.error("🚨 Signatura invàlida! Ignorant tasca.");
                            return;
                        }

                        console.log(`\n🧠 Processant tasca: "${msg.prompt}"`);
                        
                        const chatPrompt = `<|im_start|>user\n${msg.prompt}<|im_end|>\n<|im_start|>assistant\n`;

                        try {
                            const output = await generator(chatPrompt, { 
                                max_new_tokens: 100, 
                                temperature: 0.7, 
                                do_sample: true 
                            });

                            const fullText = output[0].generated_text;
                            const result = fullText.split('<|im_start|>assistant\n')[1] || fullText;

                            writeJSON(peer, {
                                type: 'EXECUTION_COMPLETE',
                                subtaskId: msg.subtaskId,
                                workerName,
                                result: result.trim(),
                                signature: signTask(msg.subtaskId)
                            });
                            console.log(`✅ Resposta enviada.`);
                        } catch (err) {
                            console.error("❌ Error en la inferència:", err.message);
                        }
                    }
                });

                peer.on('data', parse);
                peer.on('close', () => console.log("⚠️ Connexió amb el Master perduda. Reintentant..."));
                peer.on('error', () => {});
            });
        } catch (err) {
            console.error(`❌ No s'ha pogut carregar el model: ${err.message}`);
            process.exit(1);
        }
    })();
}

screenTop