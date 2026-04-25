import hyperswarm from 'hyperswarm';
import crypto     from 'node:crypto';
import b4a        from 'b4a';
import os         from 'node:os';
import readline   from 'node:readline';
import { pipeline, env } from '@huggingface/transformers';

// ─── Environment ─────────────────────────────────────────────────────────────
env.allowLocalModels = false;
env.useBrowserCache  = false;

const SECRET_KEY  = 'tether-ultra-secure-key';
const nomPC       = os.hostname();
const mode        = process.argv[2] || 'master';

// ─── Shared topic ────────────────────────────────────────────────────────────
function makeTopic() {
    return crypto.createHash('sha256').update('hackupc-tether-final-2026').digest();
}

// ─── NDJSON helpers ──────────────────────────────────────────────────────────
function writeJSON(peer, obj) {
    try {
        peer.write(JSON.stringify(obj) + '\n');
    } catch (err) { throw err; }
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

// ─── HMAC helpers ────────────────────────────────────────────────────────────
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
// MASTER — Broadcast Orchestrator (Parallel execution)
// =============================================================================
if (mode === 'master') {
    console.log(`\n🚀 [MASTER] "${nomPC}" - Parallel Broadcast Mode`);
    console.log(`📡 Esperant workers... la mateixa tasca s'enviarà a TOTS els nodes.\n`);

    const swarm = new hyperswarm();
    swarm.join(makeTopic(), { server: true, client: false });

    const workers = new Map(); // Map<pid, { peer, workerName }>

    function broadcastTask(prompt) {
        if (workers.size === 0) {
            console.log("⚠️ No hi ha workers connectats!");
            return;
        }

        const taskId = `task_${Date.now()}`;
        const signature = signTask(taskId);

        console.log(`\n➡️  [${taskId}] Difonent a ${workers.size} nodes en paral·lel...`);

        for (const [pid, info] of workers) {
            try {
                writeJSON(info.peer, {
                    type: 'ASSIGN_SHARD',
                    subtaskId: taskId,
                    prompt: prompt,
                    signature
                });
                console.log(`   👉 Enviat a "${info.workerName}" (${pid})`);
            } catch (err) {
                console.error(`   ❌ Error enviant a ${pid}: ${err.message}`);
            }
        }
    }

    const rl = readline.createInterface({ input: process.stdin, output: process.stdout });
    const askUser = () => {
        rl.question('\n✍️  Escriu prompt: ', (input) => {
            if (input.trim()) broadcastTask(input.trim());
            askUser();
        });
    };

    swarm.on('connection', (peer) => {
        const pid = peerShortId(peer.remotePublicKey);
        writeJSON(peer, { type: 'MASTER_HELLO', masterId: pid });

        const parse = makeNDJSONParser((msg) => {
            if (msg.type === 'NODE_CAPABILITIES') {
                workers.set(pid, { peer, workerName: msg.workerName });
                console.log(`✅ [NODE] "${msg.workerName}" connectat. Total clúster: ${workers.size}`);
                if (workers.size === 1) askUser();
            }

            if (msg.type === 'EXECUTION_COMPLETE') {
                console.log(`\n📩 [RESULTAT] Rebut de "${msg.workerName}" (${pid}):`);
                console.log(`💬 IA: ${msg.result}`);
            }
        });

        peer.on('data', parse);
        peer.on('close', () => {
            workers.delete(pid);
            console.log(`❌ Node ${pid} desconnectat. Restants: ${workers.size}`);
        });
    });

// =============================================================================
// WORKER — SmolLM2 Inference Engine
// =============================================================================
} else {
    const workerName = `${nomPC}:${process.pid}`;
    console.log(`\n⚙️  [WORKER] "${workerName}" preparant SmolLM2...`);

    (async () => {
        try {
            const generator = await pipeline('text-generation', 'HuggingFaceTB/SmolLM2-135M-Instruct');
            console.log('🚀 Model a punt. Esperant tasques paral·leles...');

            const swarm = new hyperswarm();
            swarm.join(makeTopic(), { server: false, client: true });

            swarm.on('connection', (peer) => {
                const pid = peerShortId(peer.remotePublicKey);
                let masterConfirmed = false;

                const parse = makeNDJSONParser(async (msg) => {
                    if (msg.type === 'MASTER_HELLO') {
                        masterConfirmed = true;
                        writeJSON(peer, { type: 'NODE_CAPABILITIES', workerName, vram: 4 });
                        return;
                    }

                    if (msg.type === 'ASSIGN_SHARD' && masterConfirmed) {
                        if (!verifyTask(msg.subtaskId, msg.signature)) return;

                        console.log(`\n[Processant...] ${msg.prompt}`);
                        const chatPrompt = `<|im_start|>user\n${msg.prompt}<|im_end|>\n<|im_start|>assistant\n`;

                        const output = await generator(chatPrompt, { max_new_tokens: 80, temperature: 0.7, do_sample: true });
                        const result = output[0].generated_text.split('<|im_start|>assistant\n')[1] || "Error";

                        writeJSON(peer, {
                            type: 'EXECUTION_COMPLETE',
                            subtaskId: msg.subtaskId,
                            workerName,
                            result: result.trim(),
                            signature: signTask(msg.subtaskId)
                        });
                        console.log(`✅ Fet.`);
                    }
                });

                peer.on('data', parse);
            });
        } catch (err) { console.error(`❌ Error: ${err.message}`); }
    })();
}