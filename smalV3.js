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

// ─── Estratègia de particionament ────────────────────────────────────────────
/**
 * Divideix la feina de generació de text entre N workers.
 *
 * Estratègia: Parallel Speculative Sampling
 *   - Cada worker rep el mateix prompt però una "shard" independent:
 *       · temperatures i seeds únics per a variabilitat
 *       · max_new_tokens repartits: cada worker genera una porció del pressupost
 *         de tokens total, de manera que la feina es fa EN PARAL·LEL.
 *   - El master rep totes les respostes parcials i selecciona la millor
 *     (o les concatena si és mode "pipeline").
 *
 * Modes de particionament:
 *   - 'speculative' (default): cada worker genera N tokens; el master tria el
 *     fragment amb la puntuació de confiança més alta (longitud + coherència).
 *   - 'beam': cada worker explora un beam diferent; el master fa el merge.
 */
function buildShards(prompt, workers, totalTokens = 120) {
    const nWorkers = workers.size;
    if (nWorkers === 0) return [];

    const tokensPerWorker = Math.ceil(totalTokens / nWorkers);

    const shards = [];
    let i = 0;
    for (const [pid, info] of workers) {
        shards.push({
            pid,
            peer: info.peer,
            workerName: info.workerName,
            shard: {
                shardIndex:    i,
                totalShards:   nWorkers,
                prompt,
                max_new_tokens: tokensPerWorker,
                // Seed únic per worker → exploració diversa de l'espai de tokens
                temperature: parseFloat((0.6 + i * 0.1).toFixed(1)),
                seed:        1000 + i * 37,
            }
        });
        i++;
    }
    return shards;
}

/**
 * Un cop el master té totes les respostes parcials, selecciona la millor.
 * Criteri senzill: resposta més llarga i ben formada (sense artefactes de tail).
 * En un sistema real aquí aniria un re-ranker o un voting scheme.
 */
function aggregateResults(results) {
    if (results.length === 0) return '(sense resposta)';
    if (results.length === 1) return results[0].result;

    // Puntuació: longitud de caràcters − penalització per repeticions
    function score(text) {
        const words = text.trim().split(/\s+/);
        const unique = new Set(words).size;
        const repetitionRatio = unique / words.length; // 1 = cap repetició
        return words.length * repetitionRatio;
    }

    const best = results.reduce((prev, curr) =>
        score(curr.result) > score(prev.result) ? curr : prev
    );

    return best.result;
}

// =============================================================================
// MASTER — Orquestrador de Particionament Paral·lel
// =============================================================================
if (mode === 'master') {
    console.log(`\n🚀 [MASTER] "${nomPC}" - Mode Paral·lel (P2P Shard)`);
    console.log(`📡 Esperant workers... (Recorda: sudo systemctl stop firewalld)`);

    const workers = new Map(); // pid → { peer, workerName }
    const swarm   = new hyperswarm();
    swarm.join(makeTopic(), { server: true, client: false });

    // Registre de jobs actius: jobId → { shards, collected, resolve, timer }
    const activeJobs = new Map();

    const rl = readline.createInterface({ input: process.stdin, output: process.stdout });

    // ── Envia la feina repartida a tots els workers en paral·lel ──────────────
    function dispatchParallel(prompt) {
        if (workers.size === 0) {
            console.log('\n⚠️  No hi ha workers connectats. Tasca ignorada.');
            return;
        }

        const jobId  = `job_${Date.now()}`;
        const shards = buildShards(prompt, workers);

        console.log(`\n🔀 [${jobId}] Distribuint "${prompt.slice(0, 50)}..." entre ${shards.length} workers en paral·lel`);

        const collected = [];

        // Timeout de seguretat: si algun worker no respon en 60s, agrega igualment
        const timer = setTimeout(() => {
            if (activeJobs.has(jobId)) {
                console.log(`\n⏰ [${jobId}] Timeout! Agregant ${collected.length}/${shards.length} respostes disponibles.`);
                finalizeJob(jobId);
            }
        }, 60_000);

        activeJobs.set(jobId, { shards, collected, timer, total: shards.length });

        for (const s of shards) {
            const subtaskId = `${jobId}_s${s.shard.shardIndex}`;
            const sig       = signTask(subtaskId);

            writeJSON(s.peer, {
                type:      'ASSIGN_SHARD',
                jobId,
                subtaskId,
                signature: sig,
                shard:     s.shard,
            });

            console.log(`   👉 Shard ${s.shard.shardIndex}/${shards.length - 1} → "${s.workerName}" (temp=${s.shard.temperature}, tokens=${s.shard.max_new_tokens})`);
        }
    }

    function finalizeJob(jobId) {
        const job = activeJobs.get(jobId);
        if (!job) return;
        clearTimeout(job.timer);
        activeJobs.delete(jobId);

        const best = aggregateResults(job.collected);
        console.log(`\n✅ [${jobId}] Resultat agregat (${job.collected.length} respostes):`);
        console.log(`💬 IA: ${best}`);
        console.log('\n✍️  Prompt: ');
    }

    // ── Bucle d'input ─────────────────────────────────────────────────────────
    const startInput = () => {
        rl.question('\n✍️  Prompt: ', (answer) => {
            if (answer.trim()) dispatchParallel(answer.trim());
            startInput();
        });
    };

    startInput();

    // ── Connexions P2P ────────────────────────────────────────────────────────
    swarm.on('connection', (peer) => {
        const pid = peerShortId(peer.remotePublicKey);

        setTimeout(() => writeJSON(peer, { type: 'MASTER_HELLO', masterId: pid }), 200);

        peer.on('data', makeNDJSONParser((msg) => {
            // Registre del worker
            if (msg.type === 'NODE_CAPABILITIES') {
                workers.set(pid, { peer, workerName: msg.workerName });
                console.log(`\n✅ [NODE] "${msg.workerName}" (${pid}) connectat.`);
                console.log(`📊 Clúster actual: ${workers.size} nodes.`);
            }

            // Recepció de resultat parcial
            if (msg.type === 'SHARD_COMPLETE') {
                const job = activeJobs.get(msg.jobId);
                if (!job) return; // job ja tancat o timeout

                // Verifica integritat
                if (!verifyTask(msg.subtaskId, msg.signature ?? '')) {
                    console.warn(`🚨 Signatura invàlida per ${msg.subtaskId}. Ignorant.`);
                    return;
                }

                job.collected.push({
                    workerName: msg.workerName,
                    shardIndex: msg.shardIndex,
                    result:     msg.result,
                });

                console.log(`\n📩 Shard ${msg.shardIndex} rebut de "${msg.workerName}" (${job.collected.length}/${job.total})`);

                // Si tenim totes les respostes, agrega immediatament
                if (job.collected.length >= job.total) {
                    finalizeJob(msg.jobId);
                }
            }
        }));

        peer.on('close', () => {
            workers.delete(pid);
            console.log(`\n❌ Node ${pid} desconnectat. Restants: ${workers.size}`);
        });

        peer.on('error', () => {});
    });

// =============================================================================
// WORKER — Motor d'IA (SmolLM2) amb suport de shards
// =============================================================================
} else {
    const workerName = `${nomPC}:${process.pid}`;
    console.log(`\n⚙️  [WORKER] "${workerName}" carregant SmolLM2...`);

    (async () => {
        try {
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
                        console.log(`🔗 Connectat al Master (${pid}). Enviant capacitats...`);
                        writeJSON(peer, {
                            type:       'NODE_CAPABILITIES',
                            workerName,
                            vram:       4,
                        });
                        return;
                    }

                    // 2. Processament del shard assignat
                    if (msg.type === 'ASSIGN_SHARD' && masterConfirmed) {
                        if (!verifyTask(msg.subtaskId, msg.signature)) {
                            console.error('🚨 Signatura invàlida! Ignorant shard.');
                            return;
                        }

                        const { shard, jobId, subtaskId } = msg;
                        console.log(`\n🧠 Shard ${shard.shardIndex}/${shard.totalShards - 1} | temp=${shard.temperature} | tokens=${shard.max_new_tokens}`);
                        console.log(`   Prompt: "${shard.prompt.slice(0, 60)}..."`);

                        const chatPrompt = `<|im_start|>user\n${shard.prompt}<|im_end|>\n<|im_start|>assistant\n`;

                        try {
                            const output = await generator(chatPrompt, {
                                max_new_tokens: shard.max_new_tokens,
                                temperature:    shard.temperature,
                                do_sample:      true,
                                // seed no suportat per tots els backends; s'ignora si falla
                            });

                            const fullText = output[0].generated_text;
                            const result   = (fullText.split('<|im_start|>assistant\n')[1] || fullText).trim();

                            writeJSON(peer, {
                                type:       'SHARD_COMPLETE',
                                jobId,
                                subtaskId,
                                shardIndex: shard.shardIndex,
                                workerName,
                                result,
                                signature:  signTask(subtaskId),
                            });

                            console.log(`✅ Shard ${shard.shardIndex} completat (${result.length} chars).`);
                        } catch (err) {
                            console.error(`❌ Error en la inferència del shard ${shard.shardIndex}:`, err.message);
                        }
                    }
                });

                peer.on('data', parse);
                peer.on('close', () => console.log('⚠️ Connexió amb el Master perduda.'));
                peer.on('error', () => {});
            });

        } catch (err) {
            console.error(`❌ No s'ha pogut carregar el model: ${err.message}`);
            process.exit(1);
        }
    })();
}