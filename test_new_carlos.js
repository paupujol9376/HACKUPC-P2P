import hyperswarm from 'hyperswarm';
import crypto     from 'node:crypto';
import b4a        from 'b4a';
import os         from 'node:os';
import readline   from 'node:readline';
import { pipeline, env } from '@huggingface/transformers';

// ─── CONFIGURACIÓ DE L'ENTORN ───────────────────────────────────────────────
env.allowLocalModels = false;
env.useBrowserCache  = false;

const SECRET_KEY  = 'tether-ultra-secure-key';
const nomPC       = os.hostname();
const mode        = process.argv[2] || 'master';

// ─── TÒPIC P2P ──────────────────────────────────────────────────────────────
function makeTopic() {
    return crypto.createHash('sha256').update('hackupc-tether-cluster-2026').digest();
}

// ─── HELPERS NDJSON ─────────────────────────────────────────────────────────
function writeJSON(peer, obj) {
    try { peer.write(JSON.stringify(obj) + '\n'); } catch (err) {}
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

// ─── SEGURETAT HMAC ──────────────────────────────────────────────────────────
function signTask(taskId) {
    return crypto.createHmac('sha256', SECRET_KEY).update(taskId).digest('hex');
}

function verifyTask(taskId, sig) {
    const expected = signTask(taskId);
    try { return crypto.timingSafeEqual(Buffer.from(sig, 'hex'), Buffer.from(expected, 'hex')); } catch { return false; }
}

function peerShortId(publicKey) {
    return b4a.toString(publicKey, 'hex').slice(0, 8);
}

// =============================================================================
// LÒGICA DEL MASTER (ORQUESTRADOR)
// =============================================================================
if (mode === 'master') {
    console.log(`\n🚀 [MASTER] "${nomPC}" actiu.`);
    
    const workers = new Map();
    const swarm = new hyperswarm();
    swarm.join(makeTopic(), { server: true, client: false });

    const rl = readline.createInterface({ input: process.stdin, output: process.stdout });

    function dispatchTask(input) {
        if (workers.size === 0) {
            console.log("\n⚠️ No hi ha workers connectats.");
            return;
        }

        // Selecció del millor node disponible (més VRAM)
        let bestPeerId = null;
        let maxPower = -1;

        for (const [pid, info] of workers) {
            if (!info.busy) {
                const power = info.vram; 
                if (power > maxPower) {
                    maxPower = power;
                    bestPeerId = pid;
                }
            }
        }

        if (!bestPeerId) {
            bestPeerId = Array.from(workers.keys())[0];
            console.log("⏳ Nodes ocupats, enviant al primer disponible...");
        }

        const target = workers.get(bestPeerId);
        const taskId = `task_${Date.now()}`;
        
        target.busy = true;
        writeJSON(target.peer, {
            type: 'ASSIGN_SHARD',
            subtaskId: taskId,
            prompt: input.trim(),
            signature: signTask(taskId)
        });

        console.log(`➡️  [${taskId}] Assignat a "${target.workerName}"`);
    }

    const startInput = () => {
        rl.question('\n✍️  Prompt: ', (answer) => {
            if (answer.trim()) dispatchTask(answer);
            startInput();
        });
    };

    startInput();

    swarm.on('connection', (peer) => {
        const pid = peerShortId(peer.remotePublicKey);
        setTimeout(() => writeJSON(peer, { type: 'MASTER_HELLO', masterId: pid }), 200);

        peer.on('data', makeNDJSONParser((msg) => {
            if (msg.type === 'NODE_CAPABILITIES') {
                workers.set(pid, { 
                    peer, 
                    workerName: msg.workerName, 
                    vram: msg.vram || 4, 
                    busy: false 
                });
                console.log(`\n✅ [NODE] "${msg.workerName}" connectat.`);
            }
            if (msg.type === 'EXECUTION_COMPLETE') {
                const w = workers.get(pid);
                if (w) w.busy = false;
                console.log(`\n📩 [RESULTAT] de "${msg.workerName}":\n💬 ${msg.result}`);
            }
        }));

        peer.on('close', () => {
            workers.delete(pid);
            console.log(`\n❌ Node ${pid} perdut.`);
        });
    });

// =============================================================================
// LÒGICA DEL WORKER (MOTOR D'IA)
// =============================================================================
} else {
    const workerName = `${nomPC}:${process.pid}`;
    const myHardware = { vram: os.totalmem() > 10000000000 ? 8 : 4 };

    (async () => {
        try {
            console.log(`⚙️  [WORKER] "${workerName}" carregant SmolLM2...`);
            const generator = await pipeline('text-generation', 'onnx-community/SmolLM2-135M-Instruct');
            console.log('🚀 IA LLESTA. Connectant al clúster...');

            const swarm = new hyperswarm();
            swarm.join(makeTopic(), { server: false, client: true });

            swarm.on('connection', (peer) => {
                const pid = peerShortId(peer.remotePublicKey);
                let masterConfirmed = false;

                const parse = makeNDJSONParser(async (msg) => {
                    if (msg.type === 'MASTER_HELLO') {
                        masterConfirmed = true;
                        writeJSON(peer, { type: 'NODE_CAPABILITIES', workerName, ...myHardware });
                        return;
                    }

                    if (msg.type === 'ASSIGN_SHARD' && masterConfirmed) {
                        if (!verifyTask(msg.subtaskId, msg.signature)) return;

                        console.log(`\n🧠 Processant: "${msg.prompt}"`);
                        const chatPrompt = `<|im_start|>user\n${msg.prompt}<|im_end|>\n<|im_start|>assistant\n`;

                        try {
                            const output = await generator(chatPrompt, { 
                                max_new_tokens: 80,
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
                            console.log(`✅ Fet.`);
                        } catch (e) { console.error("❌ Error inferència:", e); }
                    }
                });
                peer.on('data', parse);
            });
        } catch (err) { console.error("❌ Error crític:", err.message); }
    })();
}