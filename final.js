import hyperswarm from 'hyperswarm';
import crypto from 'node:crypto';
import b4a from 'b4a';
import os from 'node:os';
import { WebSocketServer } from 'ws';
import { exec } from 'node:child_process';
import { pipeline, env } from '@huggingface/transformers';

env.allowLocalModels = false;
env.useBrowserCache = false;

const SECRET_KEY = 'tether-ultra-secure-key';
const nomPC = os.hostname();
const mode = process.argv[2] || 'master'; // Si no li diem res, serà master

// --- HELPERS P2P ---
function makeTopic() {
    return crypto.createHash('sha256').update('hackupc-tether-final-2026').digest();
}

function writeJSON(peer, obj) {
    try { peer.write(JSON.stringify(obj) + '\n'); } catch { }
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
// MODE MASTER (Orquestrador + Bridge WebSocket + Vite)
// =============================================================================
if (mode === 'master') {
    console.log(`\n🚀 [MASTER] "${nomPC}" orquestrant clúster P2P...`);

    const workers = new Map();
    let frontendSocket = null;

    // 1. WebSockets per parlar amb el teu App.jsx
    const wss = new WebSocketServer({ port: 8080 });
    
    // 2. Aixecar la teva web React (Vite) automàticament
    console.log('⏳ Aixecant el servidor web del frontend...');
    const viteProcess = exec('npm run dev');
    viteProcess.stdout.on('data', (data) => {
        if (data.includes('Local:')) {
            console.log(`\n✨ FRONTEND LLEST! Obre aquesta URL:\n   👉 ${data.trim().split('Local:')[1].trim()}\n`);
        }
    });

    function sendToFrontend(payload) {
        if (frontendSocket && frontendSocket.readyState === 1) {
            frontendSocket.send(JSON.stringify(payload));
        }
    }

    wss.on('connection', (ws) => {
        frontendSocket = ws;
        console.log('🖥️ Frontend React connectat.');

        sendToFrontend({
            type: 'NODES_SNAPSHOT',
            nodes: [...workers.entries()].map(([id, n]) => ({ id, name: n.workerName }))
        });

        ws.on('message', (raw) => {
            const msg = JSON.parse(raw.toString());
            if (msg.type === 'SEND_PROMPT') {
                if (workers.size === 0) {
                    sendToFrontend({ type: 'ERROR', message: 'Cap worker connectat.' });
                    return;
                }
                const taskId = `task_${Date.now()}`;
                const sig = signTask(taskId);
                for (const [pid, info] of workers) {
                    writeJSON(info.peer, { type: 'ASSIGN_SHARD', subtaskId: taskId, prompt: msg.prompt, signature: sig });
                }
            }
        });

        ws.on('close', () => { frontendSocket = null; });
    });

    // 3. Connexions P2P amb els Workers
    const swarm = new hyperswarm();
    swarm.join(makeTopic(), { server: true, client: false });

    swarm.on('connection', (peer) => {
        const pid = peerShortId(peer.remotePublicKey);
        setTimeout(() => writeJSON(peer, { type: 'MASTER_HELLO', masterId: pid }), 200);

        peer.on('data', makeNDJSONParser((msg) => {
            if (msg.type === 'NODE_CAPABILITIES') {
                workers.set(pid, { peer, workerName: msg.workerName });
                console.log(`✅ [NODE] "${msg.workerName}" connectat.`);
                sendToFrontend({ type: 'NODE_JOINED', id: pid, name: msg.workerName });
            }
            if (msg.type === 'EXECUTION_COMPLETE') {
                sendToFrontend({ type: 'RESULT', workerName: msg.workerName, subtaskId: msg.subtaskId, result: msg.result });
            }
        }));

        peer.on('close', () => {
            workers.delete(pid);
            sendToFrontend({ type: 'NODE_LEFT', id: pid });
        });
    });

// =============================================================================
// MODE WORKER (Executa la IA Local)
// =============================================================================
} else {
    const workerName = `${nomPC}:${process.pid}`;
    console.log(`\n⚙️  [WORKER] "${workerName}" carregant SmolLM2...`);

    (async () => {
        try {
            const generator = await pipeline('text-generation', 'HuggingFaceTB/SmolLM2-135M-Instruct');
            console.log('🚀 IA LLESTA. Connectant al clúster...');

            const swarm = new hyperswarm();
            swarm.join(makeTopic(), { server: false, client: true });

            swarm.on('connection', (peer) => {
                let masterConfirmed = false;

                peer.on('data', makeNDJSONParser(async (msg) => {
                    if (msg.type === 'MASTER_HELLO') {
                        masterConfirmed = true;
                        writeJSON(peer, { type: 'NODE_CAPABILITIES', workerName });
                    }

                    if (msg.type === 'ASSIGN_SHARD' && masterConfirmed) {
                        if (!verifyTask(msg.subtaskId, msg.signature)) return;
                        
                        console.log(`🧠 Generant: "${msg.prompt}"`);
                        const chatPrompt = `<|im_start|>user\n${msg.prompt}<|im_end|>\n<|im_start|>assistant\n`;
                        
                      // Li diem explícitament que NO ens torni el prompt, només la resposta
const output = await generator(chatPrompt, { 
    max_new_tokens: 150, 
    return_full_text: false 
});

// Agafem la resposta directament i netegem etiquetes extra si en queden
let result = output[0].generated_text.replace('<|im_end|>', '').trim();
if (!result) result = "L'IA ha processat però no ha escrit res.";

                        writeJSON(peer, {
                            type: 'EXECUTION_COMPLETE',
                            subtaskId: msg.subtaskId,
                            workerName,
                            result: result.trim()
                        });
                        console.log(`✅ Tasca finalitzada.`);
                    }
                }));
            });
        } catch (err) { console.error("❌ Error Worker:", err.message); }
    })();
}