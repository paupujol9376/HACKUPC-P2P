/**
 * smal.js — P2P SmolLM2 Cluster Orchestrator
 *
 * Architecture:
 *   master  → pure P2P SERVER. Workers connect to it, never to each other.
 *             Reads prompts from stdin, dispatches tasks Round Robin across
 *             all free workers in parallel, auto-retries on disconnect.
 *   worker  → pure P2P CLIENT. Connects only to the master (not to other
 *             workers). Runs SmolLM2 inference and reports results.
 *
 * Run:
 *   node smal.js master    → interactive orchestrator
 *   node smal.js worker    → SmolLM2 inference node
 *
 * ── Key fixes vs previous version ──────────────────────────────────────────
 *  1. Master uses { server: true,  client: false } — pure server.
 *     Workers use { server: false, client: true  } — pure clients.
 *     → Prevents Hyperswarm from forming worker↔worker mesh connections
 *       that caused worker #2's NODE_CAPABILITIES to land on worker #1
 *       instead of the master (worker #1 silently ignored it).
 *
 *  2. Master sends MASTER_HELLO immediately on every new connection.
 *     Workers ONLY send NODE_CAPABILITIES in response to MASTER_HELLO.
 *     → Workers can safely ignore or close non-master connections.
 *
 *  3. Each worker tracks its own active task; on disconnect the master
 *     re-queues the in-flight task automatically.
 *
 *  4. Worker name includes process.pid so two workers on the same host
 *     are always distinguishable in logs and the registry.
 *
 *  5. NDJSON framing prevents JSON parse errors from TCP chunk splits.
 */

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
    } catch (err) {
        // peer may have closed between selection and write — caller handles
        throw err;
    }
}

/**
 * Stateful NDJSON parser: accumulates bytes across TCP segments and calls
 * onMessage(obj) exactly once per complete JSON line.
 */
function makeNDJSONParser(onMessage) {
    let buf = '';
    return (rawChunk) => {
        buf += rawChunk.toString('utf8');
        const lines = buf.split('\n');
        buf = lines.pop();                  // keep trailing incomplete fragment
        for (const line of lines) {
            const t = line.trim();
            if (!t) continue;
            try { onMessage(JSON.parse(t)); } catch { /* drop malformed */ }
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
        return crypto.timingSafeEqual(
            Buffer.from(sig,      'hex'),
            Buffer.from(expected, 'hex')
        );
    } catch { return false; }
}

// ─── Peer ID helper ──────────────────────────────────────────────────────────
function peerShortId(publicKey) {
    return b4a.toString(publicKey, 'hex').slice(0, 8);
}

// =============================================================================
// MASTER — Pure P2P server, Round Robin task dispatcher
// =============================================================================
if (mode === 'master') {
    console.log(`\n🚀 [MASTER] "${nomPC}" starting — pure server mode`);
    console.log(`📡 Waiting for workers to connect...\n`);

    // ── FIX 1: server:true, client:false → master never dials workers,
    //           so workers can ONLY end up connected to the master, not to each other.
    const swarm = new hyperswarm();
    swarm.join(makeTopic(), { server: true, client: false });
    swarm.on('error', (err) => {
        if (err.code === 'ETIMEDOUT' || err.code === 'ECONNRESET') return;
        console.error(`[SWARM] ${err.message}`);
    });

    // ── Worker registry ───────────────────────────────────────────────────────
    // Map<pid, { peer, workerName, busy, activeTask: {taskId, prompt, retries} | null }>
    const workers = new Map();

    // ── Round Robin ──────────────────────────────────────────────────────────
    let rrIndex = 0;

    function pickWorker() {
        const ids = [...workers.keys()];
        if (!ids.length) return null;
        for (let i = 0; i < ids.length; i++) {
            const idx  = (rrIndex + i) % ids.length;
            const id   = ids[idx];
            const info = workers.get(id);
            if (!info.busy) {
                rrIndex = (idx + 1) % ids.length;
                return { id, ...info };
            }
        }
        return null;
    }

    // ── Task queue ───────────────────────────────────────────────────────────
    const taskQueue = [];   // { taskId, prompt, retries }

    function enqueueTask(taskId, prompt, retries = 0) {
        taskQueue.push({ taskId, prompt, retries });
        flushQueue();
    }

    function flushQueue() {
        while (taskQueue.length > 0) {
            const worker = pickWorker();
            if (!worker) break;

            const item      = taskQueue.shift();
            const signature = signTask(item.taskId);

            // Mark busy BEFORE writing so a racing 'close' event sees it
            const info = workers.get(worker.id);
            info.busy       = true;
            info.activeTask = item;

            try {
                writeJSON(worker.peer, {
                    type:      'ASSIGN_SHARD',
                    subtaskId: item.taskId,
                    prompt:    item.prompt,
                    signature,
                });
                console.log(`➡️  [${item.taskId}] → "${info.workerName}" (attempt ${item.retries + 1})`);
            } catch (writeErr) {
                // Peer died mid-write — restore state and re-queue
                console.warn(`⚠️  Write error for ${worker.id}: ${writeErr.message}. Re-queueing.`);
                info.busy       = false;
                info.activeTask = null;
                taskQueue.unshift(item);
            }
        }
    }

    // ── stdin prompt loop ────────────────────────────────────────────────────
    const rl = readline.createInterface({ input: process.stdin, output: process.stdout });
    let stdinStarted = false;

    function askUser() {
        rl.question('\n✍️  Prompt for the cluster: ', (input) => {
            if (!input.trim()) return askUser();
            const taskId = `task_${Date.now()}_${Math.random().toString(36).slice(2, 6)}`;
            enqueueTask(taskId, input.trim());
            askUser();                          // immediate — non-blocking
        });
    }

    // ── Connection handler ───────────────────────────────────────────────────
    swarm.on('connection', (peer) => {
        const pid = peerShortId(peer.remotePublicKey);
        console.log(`[MASTER] Raw connection from ${pid}`);

        peer.on('error', (err) => {
            if (err.code === 'ETIMEDOUT' || err.code === 'ECONNRESET') return;
            console.error(`[MASTER] Peer ${pid} error: ${err.message}`);
        });

        // ── FIX 2: Master identifies itself first.
        //    Workers will NOT send NODE_CAPABILITIES until they receive this.
        writeJSON(peer, { type: 'MASTER_HELLO', masterId: pid });

        const parse = makeNDJSONParser((msg) => {

            // ── Worker registration ──────────────────────────────────────────
            if (msg.type === 'NODE_CAPABILITIES') {
                if (workers.has(pid)) return;   // already registered (duplicate hello)

                workers.set(pid, {
                    peer,
                    workerName: msg.workerName,
                    busy:       false,
                    activeTask: null,
                });
                console.log(`✅ [NODE] "${msg.workerName}" registered (${pid}). Cluster: ${workers.size} worker(s).`);

                if (!stdinStarted) {
                    stdinStarted = true;
                    askUser();
                }
                flushQueue();
                return;
            }

            // ── Task completion ──────────────────────────────────────────────
            if (msg.type === 'EXECUTION_COMPLETE') {
                const info = workers.get(pid);
                if (!info) return;

                if (!verifyTask(msg.subtaskId, msg.signature ?? '')) {
                    console.warn(`⚠️  Signature mismatch for ${msg.subtaskId} from ${pid}`);
                }

                console.log(`\n📩 [RESULT] "${info.workerName}" → ${msg.result}`);
                info.busy       = false;
                info.activeTask = null;
                flushQueue();
                return;
            }

            // ── Worker reported inference failure ────────────────────────────
            if (msg.type === 'EXECUTION_FAILED') {
                const info = workers.get(pid);
                if (!info) return;

                console.error(`❌ Worker "${info.workerName}" failed task ${msg.subtaskId}: ${msg.error}`);
                const failed = info.activeTask;
                info.busy       = false;
                info.activeTask = null;

                if (failed && failed.retries < 3) {
                    console.log(`🔁 Re-queueing ${failed.taskId} (attempt ${failed.retries + 2}/4)...`);
                    enqueueTask(failed.taskId, failed.prompt, failed.retries + 1);
                } else if (failed) {
                    console.error(`💀 Task ${failed.taskId} permanently dropped after ${failed.retries + 1} attempts.`);
                }
            }
        });

        peer.on('data', parse);

        // ── FIX 3: On disconnect, re-queue the in-flight task ────────────────
        peer.on('close', () => {
            const info = workers.get(pid);
            if (info?.activeTask) {
                const t = info.activeTask;
                console.warn(`⚠️  "${info.workerName}" disconnected mid-task. Re-queueing ${t.taskId}...`);
                enqueueTask(t.taskId, t.prompt, t.retries + 1);
            }
            workers.delete(pid);
            console.log(`❌ ${pid} gone. Active workers: ${workers.size}`);
            if (workers.size > 0) flushQueue();
        });
    });

// =============================================================================
// WORKER — Pure P2P client, SmolLM2 inference engine
// =============================================================================
} else {
    // ── FIX 4: Include process.pid so two workers on the same host are unique ──
    const workerName = `${nomPC}:${process.pid}`;
    console.log(`\n⚙️  [WORKER] "${workerName}" loading SmolLM2...`);

    const modelID = 'HuggingFaceTB/SmolLM2-135M-Instruct';

    (async () => {
        try {
            console.log(`🧠 Loading ${modelID}...`);
            const generator = await pipeline('text-generation', modelID);
            console.log('🚀 Model ready. Joining mesh and waiting for tasks...');

            // ── FIX 1 (worker side): server:false, client:true
            //    Workers ONLY connect to announced servers (i.e., the master).
            //    They never get paired with each other.
            const swarm = new hyperswarm();
            swarm.join(makeTopic(), { server: false, client: true });
            swarm.on('error', (err) => {
                if (err.code === 'ETIMEDOUT' || err.code === 'ECONNRESET') return;
                console.error(`[SWARM] ${err.message}`);
            });

            swarm.on('connection', (peer) => {
                const pid = peerShortId(peer.remotePublicKey);
                console.log(`[WORKER "${workerName}"] Connected to: ${pid}`);

                peer.on('error', (err) => {
                    if (err.code === 'ETIMEDOUT' || err.code === 'ECONNRESET') return;
                    console.error(`[WORKER] Peer ${pid} error: ${err.message}`);
                });

                // ── FIX 2 (worker side): wait for MASTER_HELLO before registering.
                //    If a non-master peer connects (shouldn't happen with pure-server
                //    topology, but defensive), we simply ignore it.
                let masterConfirmed = false;

                const parse = makeNDJSONParser(async (msg) => {

                    if (msg.type === 'MASTER_HELLO' && !masterConfirmed) {
                        masterConfirmed = true;
                        console.log(`[WORKER "${workerName}"] ✅ Master confirmed (${pid}). Announcing capabilities...`);
                        writeJSON(peer, {
                            type:       'NODE_CAPABILITIES',
                            workerName,
                            vram:       4,
                        });
                        return;
                    }

                    if (msg.type !== 'ASSIGN_SHARD') return;
                    if (!masterConfirmed) {
                        console.warn(`[WORKER] Received ASSIGN_SHARD before MASTER_HELLO — ignoring.`);
                        return;
                    }

                    // Verify task integrity
                    if (!verifyTask(msg.subtaskId, msg.signature)) {
                        console.warn(`⚠️  Rejected ${msg.subtaskId}: invalid signature.`);
                        return;
                    }

                    console.log(`\n[WORKER "${workerName}"] ▶ "${msg.prompt}"`);

                    const chatPrompt =
                        `<|im_start|>user\n${msg.prompt}<|im_end|>\n<|im_start|>assistant\n`;

                    try {
                        const output = await generator(chatPrompt, {
                            max_new_tokens: 80,
                            temperature:    0.7,
                            do_sample:      true,
                        });

                        const fullText = output[0].generated_text;
                        const result   = fullText.split('<|im_start|>assistant\n')[1] ?? fullText;

                        writeJSON(peer, {
                            type:       'EXECUTION_COMPLETE',
                            subtaskId:  msg.subtaskId,
                            workerName,
                            result:     result.trim(),
                            signature:  signTask(msg.subtaskId),
                        });
                        console.log(`[WORKER "${workerName}"] ✅ Done.`);

                    } catch (inferenceErr) {
                        console.error(`[WORKER "${workerName}"] ❌ Inference error: ${inferenceErr.message}`);
                        writeJSON(peer, {
                            type:       'EXECUTION_FAILED',
                            subtaskId:  msg.subtaskId,
                            workerName,
                            error:      inferenceErr.message,
                        });
                    }
                });

                peer.on('data', parse);

                peer.on('close', () => {
                    // Hyperswarm auto-reconnects; 'connection' re-fires and
                    // MASTER_HELLO exchange repeats automatically.
                    console.log(`[WORKER "${workerName}"] Disconnected from ${pid}. Waiting for reconnect...`);
                });
            });

        } catch (err) {
            console.error(`❌ Failed to load model: ${err.message}`);
            process.exit(1);
        }
    })();
}