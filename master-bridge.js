import hyperswarm from 'hyperswarm';
import crypto from 'node:crypto';
import b4a from 'b4a';
import os from 'node:os';
import { WebSocketServer } from 'ws';
import { exec } from 'node:child_process';

const SECRET_KEY = 'tether-ultra-secure-key';
const nomPC = os.hostname();

// ─── Topic idéntico al de small.js ───────────────────────────────────────────
function makeTopic() {
    return crypto.createHash('sha256').update('hackupc-tether-final-2026').digest();
}

// ─── NDJSON helpers (igual que small.js) ─────────────────────────────────────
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

// ─── HMAC (idéntico a small.js) ──────────────────────────────────────────────
function signTask(taskId) {
    return crypto.createHmac('sha256', SECRET_KEY).update(taskId).digest('hex');
}

function peerShortId(publicKey) {
    return b4a.toString(publicKey, 'hex').slice(0, 8);
}

// ─── Master ───────────────────────────────────────────────────────────────────
console.log(`\n🚀 [MASTER] "${nomPC}" orquestrant clúster P2P (small.js compatible)...`);

const workers = new Map(); // pid -> { peer, workerName }
let frontendSocket = null;

// WebSocket para el frontend React
const wss = new WebSocketServer({ port: 8080 });
console.log('🌐 WebSocket bridge escoltant al port 8080...');

// Arrancar Vite automáticamente
console.log('⏳ Aixecant el servidor web del frontend...');
const viteProcess = exec('npm run dev');
viteProcess.stdout.on('data', (data) => {
    if (data.includes('Local:')) {
        console.log(`\n✨ FRONTEND LLEST! Obre aquesta URL:\n   👉 ${data.trim().split('Local:')[1].trim()}\n`);
    }
});
viteProcess.stderr.on('data', (data) => {
    if (!data.includes('warning')) console.error(`\n⚠️ Error Frontend: ${data}`);
});

function sendToFrontend(payload) {
    if (frontendSocket && frontendSocket.readyState === 1) {
        frontendSocket.send(JSON.stringify(payload));
    }
}

// ─── Frontend WS ─────────────────────────────────────────────────────────────
wss.on('connection', (ws) => {
    frontendSocket = ws;
    console.log('\n🖥️  Frontend React connectat.');

    // Snapshot de workers ya conectados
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

            // Broadcast a TODOS los workers (como hace small.js)
            const taskId = `task_${Date.now()}`;
            const sig = signTask(taskId);

            console.log(`\n➡️  [${taskId}] Difonent a ${workers.size} nodes...`);
            for (const [pid, info] of workers) {
                writeJSON(info.peer, {
                    type: 'ASSIGN_SHARD',
                    subtaskId: taskId,
                    prompt: msg.prompt,
                    signature: sig
                });
                console.log(`   👉 Enviat a "${info.workerName}" (${pid})`);
            }
        }
    });

    ws.on('close', () => {
        console.log('\n🖥️  Frontend desconnectat.');
        frontendSocket = null;
    });
});

// ─── P2P Swarm ───────────────────────────────────────────────────────────────
const swarm = new hyperswarm();
swarm.join(makeTopic(), { server: true, client: false });

swarm.on('connection', (peer) => {
    const pid = peerShortId(peer.remotePublicKey);
    peer.on('error', () => {});

    // Handshake: master se presenta primero (igual que small.js)
    setTimeout(() => writeJSON(peer, { type: 'MASTER_HELLO', masterId: pid }), 200);

    peer.on('data', makeNDJSONParser((msg) => {
        if (msg.type === 'NODE_CAPABILITIES') {
            workers.set(pid, { peer, workerName: msg.workerName });
            console.log(`\n✅ [NODE] "${msg.workerName}" (${pid}) connectat. Clúster: ${workers.size} nodes.`);
            sendToFrontend({ type: 'NODE_JOINED', id: pid, name: msg.workerName });
        }

        if (msg.type === 'EXECUTION_COMPLETE') {
            console.log(`\n📩 [RESULTAT] de "${msg.workerName}": ${msg.result}`);
            sendToFrontend({
                type: 'RESULT',
                workerName: msg.workerName,
                subtaskId: msg.subtaskId,
                result: msg.result
            });
        }
    }));

    peer.on('close', () => {
        const node = workers.get(pid);
        if (node) console.log(`\n❌ Node "${node.workerName}" desconnectat.`);
        workers.delete(pid);
        sendToFrontend({ type: 'NODE_LEFT', id: pid });
    });
});