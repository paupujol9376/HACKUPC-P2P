import hyperswarm from 'hyperswarm';
import crypto from 'node:crypto';
import b4a from 'b4a';
import os from 'node:os';
import { WebSocketServer } from 'ws';
import { pipeline, env } from '@huggingface/transformers';
import { exec } from 'node:child_process'; // <-- 1. NUEVA IMPORTACIÓN

env.allowLocalModels = false;
env.useBrowserCache = false;

const swarm = new hyperswarm();
const topic = crypto.createHash('sha256').update('hackupc-tether-cluster-2026').digest();
const SECRET_KEY = 'tether-ultra-secure-key'; 
swarm.join(topic, { server: true, client: true });

const mode = process.argv[2] || 'master';
const nomPC = os.hostname();

if (mode === 'master') {
    console.log(`\n🚀 [MASTER] "${nomPC}" orquestrant clúster P2P...`);
    
    const nodesActius = new Map(); // peerId -> dades del node
    let frontendSocket = null;

    // Levantamos el WebSocket para que el Front-end de React se pueda conectar
    const wss = new WebSocketServer({ port: 8080 });
    console.log('🌐 WebSocket bridge escoltant al port 8080...');

    // --- 2. NUEVA LÓGICA: ARRANCAR VITE AUTOMÁTICAMENTE ---
    console.log('⏳ Aixecant el servidor web del frontend...');
    const viteProcess = exec('npm run dev');

    viteProcess.stdout.on('data', (data) => {
        // Filtramos para mostrar solo la URL de Vite y no ensuciar mucho la consola
        if (data.includes('Local:')) {
            console.log(`\n✨ FRONTEND LLEST! Obre aquesta URL al navegador:\n   👉 ${data.trim().split('Local:')[1].trim()}\n`);
        }
    });

    viteProcess.stderr.on('data', (data) => {
        // Ocultamos warnings de Vite para mantener la consola limpia de la IA
        if (!data.includes('warning')) {
            console.error(`\n⚠️ Error del Frontend: ${data}`);
        }
    });
    // -------------------------------------------------------

    function sendToFrontend(payload) {
        if (frontendSocket && frontendSocket.readyState === 1) {
            frontendSocket.send(JSON.stringify(payload));
        }
    }

    // 1. GESTIÓ DEL FRONTEND (React)
    wss.on('connection', (ws) => {
        frontendSocket = ws;
        console.log('\n🖥️  Frontend React connectat al WebSocket.');
        
        // Enviamos los workers que ya estuvieran conectados antes de abrir el React
        sendToFrontend({
            type: 'NODES_SNAPSHOT',
            nodes: [...nodesActius.entries()].map(([id, n]) => ({ id, name: n.name }))
        });

        ws.on('message', (raw) => {
            const msg = JSON.parse(raw.toString());
            if (msg.type === 'SEND_PROMPT') {
                if (nodesActius.size === 0) {
                    sendToFrontend({ type: 'ERROR', message: 'Cap worker connectat a la xarxa P2P.' });
                    return;
                }

                // --- MATRIU DE DECISIÓ ---
                // Buscamos el nodo con más VRAM para asignarle la tarea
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

                // Enviamos el prompt por P2P al worker elegido
                seleccionat.peer.write(JSON.stringify({
                    type: 'ASSIGN_SHARD',
                    subtaskId: taskId,
                    prompt: msg.prompt,
                    signature: signatura
                }));
                console.log(`➡️  Prompt enviat a "${seleccionat.name}" (${seleccionat.vram}GB VRAM)`);
            }
        });

        ws.on('close', () => {
            console.log('\n🖥️  Frontend desconnectat.');
            frontendSocket = null;
        });
    });

    // 2. GESTIÓ DE CONNEXIONS P2P (Workers)
    swarm.on('connection', (peer) => {
        const peerId = b4a.toString(peer.remotePublicKey, 'hex').slice(0, 8);
        peer.on('error', () => {});

        peer.on('data', (raw) => {
            try {
                const msg = JSON.parse(raw.toString());

                if (msg.type === 'NODE_CAPABILITIES') {
                    nodesActius.set(peerId, {
                        peer: peer,
                        name: msg.workerName,
                        vram: msg.vram,
                        tflops: msg.tflops
                    });
                    console.log(`\n✅ [NODE AFEGIT] "${msg.workerName}" | ${msg.vram}GB VRAM`);
                    sendToFrontend({ type: 'NODE_JOINED', id: peerId, name: msg.workerName });
                }

                if (msg.type === 'EXECUTION_COMPLETE') {
                    console.log(`\n📩 [RESULTAT REBUT] de ${msg.workerName}`);
                    sendToFrontend({
                        type: 'RESULT',
                        workerName: msg.workerName,
                        result: msg.result
                    });
                }
            } catch (e) {
                console.error('❌ Error processant missatge P2P:', e.message);
            }
        });

        peer.on('close', () => {
            const node = nodesActius.get(peerId);
            if (node) console.log(`\n❌ Node "${node.name}" desconnectat.`);
            nodesActius.delete(peerId);
            sendToFrontend({ type: 'NODE_LEFT', id: peerId });
        });
    });

} else {
    // ==========================================
    // LÒGICA DEL WORKER (MOTOR IA)
    // ==========================================
    console.log(`\n⚙️ [WORKER] "${nomPC}" mesurant hardware...`);
    
    const hardware = {
        vram: Math.floor(Math.random() * 8) + 4,
        tflops: (Math.random() * 20 + 10).toFixed(1)
    };

    const modelID = 'HuggingFaceTB/SmolLM2-135M-Instruct';

    (async () => {
        try {
            console.log(`🧠 Carregant ${modelID}... (Això pot trigar una mica la primera vegada)`);
            const generator = await pipeline('text-generation', modelID);
            console.log("🚀 IA LLESTA. Connectant a la xarxa...");

            swarm.on('connection', (peer) => {
                peer.on('error', () => {});
                
                peer.write(JSON.stringify({
                    type: 'NODE_CAPABILITIES',
                    workerName: nomPC,
                    ...hardware
                }));

                peer.on('data', async (raw) => {
                    try {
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
                    } catch (e) {
                        console.error("Error executant la inferència:", e);
                    }
                });
            });
        } catch (err) { console.error("Error Worker:", err); }
    })();
}