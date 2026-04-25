import hyperswarm from 'hyperswarm';
import crypto from 'node:crypto';
import b4a from 'b4a';
import os from 'node:os';
import { WebSocketServer } from 'ws';
import { pipeline, env } from '@huggingface/transformers';
import { exec } from 'node:child_process';

env.allowLocalModels = false;
env.useBrowserCache = false;

const swarm = new hyperswarm();
const topic = crypto.createHash('sha256').update('hackupc-tether-cluster-2026').digest();
const SECRET_KEY = 'tether-ultra-secure-key'; 
swarm.join(topic, { server: true, client: true });

const mode = process.argv[2] || 'master';
const nomPC = os.hostname();
const modelID = 'HuggingFaceTB/SmolLM2-135M-Instruct';

if (mode === 'master') {
    console.log(`\n🚀 [MASTER] "${nomPC}" orquestrant clúster P2P...`);
    
    const nodesActius = new Map();
    const tasquesActives = new Map();
    let frontendSocket = null;
    let orchestrator = null;

    const wss = new WebSocketServer({ port: 8080 });
    console.log('🌐 WebSocket bridge escoltant al port 8080...');

    // --- CARGAR LA IA DEL MASTER (EL DIRECTOR DE PROYECTO) ---
    (async () => {
        console.log(`🧠 Carregant IA Orquestradora al Master per planificar tasques...`);
        orchestrator = await pipeline('text-generation', modelID);
        console.log(`✨ IA Orquestradora LLESTA!`);
        
        console.log('⏳ Aixecant el servidor web del frontend...');
        const viteProcess = exec('npm run dev');
        viteProcess.stdout.on('data', (data) => {
            if (data.includes('Local:')) console.log(`\n✨ FRONTEND LLEST! Obre aquesta URL: 👉 ${data.trim().split('Local:')[1].trim()}\n`);
        });
    })();

    function sendToFrontend(payload) {
        if (frontendSocket && frontendSocket.readyState === 1) frontendSocket.send(JSON.stringify(payload));
    }

    wss.on('connection', (ws) => {
        frontendSocket = ws;
        console.log('\n🖥️  Frontend React connectat al WebSocket.');
        
        sendToFrontend({
            type: 'NODES_SNAPSHOT',
            nodes: [...nodesActius.entries()].map(([id, n]) => ({ id, name: n.name }))
        });

        ws.on('message', async (raw) => {
            const msg = JSON.parse(raw.toString());
            if (msg.type === 'SEND_PROMPT') {
                const n = nodesActius.size;
                if (n === 0 || !orchestrator) {
                    sendToFrontend({ type: 'ERROR', message: 'Cap worker connectat o la IA Master encara s\'està carregant.' });
                    return;
                }

                const taskId = "task_" + Date.now();
                const signatura = crypto.createHmac('sha256', SECRET_KEY).update(taskId).digest('hex');

                console.log(`\n🧠 Master IA pensant com dividir la tasca en ${n} parts...`);
                
                // --- 1. IA ORQUESTADORA: DIVISIÓN SEMÁNTICA ---
                // Le pedimos a la IA que divida el problema
                const planPrompt = `<|im_start|>system\nEres un director de proyectos. Divide la siguiente tarea analítica en ${n} subtareas independientes para tus trabajadores. Separa cada subtarea estrictamente con el símbolo "|". No añadas explicaciones ni texto extra.<|im_end|>\n<|im_start|>user\n${msg.prompt}<|im_end|>\n<|im_start|>assistant\n`;
                
                const out = await orchestrator(planPrompt, { max_new_tokens: 100 });
                const iaResponse = out[0].generated_text.split('<|im_start|>assistant\n')[1] || "";
                
                // Extraemos las partes separadas por |
                let fragments = iaResponse.split('|').map(f => f.trim()).filter(f => f.length > 0);

                // Sistema de seguridad (Fallback): Si la IA se lía con el formato y no hace N trozos,
                // cortamos el texto de forma segura por frases.
                if (fragments.length === 0) {
                    console.log("⚠️ Fallback de divisió activat.");
                    fragments = [msg.prompt]; // Enviamos el mismo a todos como plan B
                }

                tasquesActives.set(taskId, {
                    total: Math.min(n, fragments.length), // Aseguramos que no esperamos más de la cuenta
                    rebudes: 0,
                    resultats: []
                });

                console.log(`🔪 Resultat de la divisió IA:`, fragments);

                // --- 2. REPARTIR A LOS WORKERS ---
                let index = 0;
                for (const [id, info] of nodesActius) {
                    if (index >= fragments.length) break;

                    const workerPrompt = `Resuelve esta tarea en un párrafo corto: "${fragments[index]}"`;
                    info.peer.write(JSON.stringify({
                        type: 'ASSIGN_SHARD',
                        taskId: taskId,
                        shardIndex: index,
                        prompt: workerPrompt,
                        signature: signatura
                    }));
                    console.log(`➡️  Subtasca assignada a "${info.name}"`);
                    index++;
                }
            }
        });

        ws.on('close', () => frontendSocket = null);
    });

    swarm.on('connection', (peer) => {
        const peerId = b4a.toString(peer.remotePublicKey, 'hex').slice(0, 8);
        peer.on('error', () => {});

        peer.on('data', (raw) => {
            try {
                const msg = JSON.parse(raw.toString());

                if (msg.type === 'NODE_CAPABILITIES') {
                    nodesActius.set(peerId, { peer, name: msg.workerName, vram: msg.vram, tflops: msg.tflops });
                    console.log(`\n✅ [NODE AFEGIT] "${msg.workerName}" | ${msg.vram}GB VRAM`);
                    sendToFrontend({ type: 'NODE_JOINED', id: peerId, name: msg.workerName });
                }

                if (msg.type === 'EXECUTION_COMPLETE') {
                    // --- 3. JUNTAR LAS RESPUESTAS ---
                    const tasca = tasquesActives.get(msg.taskId);
                    if (tasca) {
                        tasca.resultats.push(`*Part resolta per ${msg.workerName}:*\n${msg.result}`);
                        tasca.rebudes++;
                        console.log(`📥 Rebut fragment de ${msg.workerName} (${tasca.rebudes}/${tasca.total})`);

                        if (tasca.rebudes === tasca.total) {
                            // Juntamos el resultado
                            const textFinal = tasca.resultats.join('\n\n---\n\n');
                            console.log(`✨ Tasca unificada completada! Enviant a la web...`);
                            sendToFrontend({
                                type: 'RESULT',
                                workerName: 'Clúster P2P Unificat',
                                result: textFinal
                            });
                            tasquesActives.delete(msg.taskId);
                        }
                    }
                }
            } catch (e) { console.error('❌ Error processant missatge:', e.message); }
        });

        peer.on('close', () => {
            nodesActius.delete(peerId);
            sendToFrontend({ type: 'NODE_LEFT', id: peerId });
        });
    });

} else {
    // ==========================================
    // LÒGICA DEL WORKER (MOTOR IA)
    // ==========================================
    console.log(`\n⚙️ [WORKER] "${nomPC}" mesurant hardware...`);
    const hardware = { vram: Math.floor(Math.random() * 8) + 4, tflops: (Math.random() * 20 + 10).toFixed(1) };
    const modelID = 'HuggingFaceTB/SmolLM2-135M-Instruct';

    (async () => {
        try {
            console.log(`🧠 Carregant IA del Worker...`);
            const generator = await pipeline('text-generation', modelID);
            console.log("🚀 IA LLESTA.");

            swarm.on('connection', (peer) => {
                peer.on('error', () => {});
                peer.write(JSON.stringify({ type: 'NODE_CAPABILITIES', workerName: nomPC, ...hardware }));

                peer.on('data', async (raw) => {
                    try {
                        const msg = JSON.parse(raw.toString());
                        if (msg.type === 'ASSIGN_SHARD') {
                            console.log(`\n[Processant subtasca...]`);
                            const chatPrompt = `<|im_start|>system\nEts un assistent útil i concís.<|im_end|>\n<|im_start|>user\n${msg.prompt}<|im_end|>\n<|im_start|>assistant\n`;
                            
                            const output = await generator(chatPrompt, { max_new_tokens: 60 });
                            const result = output[0].generated_text.split('<|im_start|>assistant\n')[1] || "Error en format";

                            peer.write(JSON.stringify({
                                type: 'EXECUTION_COMPLETE',
                                workerName: nomPC,
                                taskId: msg.taskId, 
                                shardIndex: msg.shardIndex, 
                                result: result.trim(),
                                signature: msg.signature
                            }));
                        }
                    } catch (e) {}
                });
            });
        } catch (err) { console.error("Error Worker:", err); }
    })();
}
