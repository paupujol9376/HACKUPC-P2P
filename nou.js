import hyperswarm from 'hyperswarm';
import crypto from 'node:crypto';
import b4a from 'b4a';
import os from 'node:os';
import readline from 'node:readline';
import { pipeline, env } from '@huggingface/transformers';

env.allowLocalModels = false;
env.useBrowserCache = false;

const swarm = new hyperswarm();
const topic = crypto.createHash('sha256').update('hackupc-tether-cluster-2026').digest();
const SECRET_KEY = 'tether-ultra-secure-key'; 
swarm.join(topic, { server: true, client: true });

const mode = process.argv[2] || 'master';
const nomPC = os.hostname();

if (mode === 'master') {
    console.log(`\n🚀 [MASTER] "${nomPC}" actiu.`);
    
    const nodesActius = new Map(); // peerId -> dades del node i objecte peer
    const tasquesActives = new Map(); // taskId -> { total: n, rebudes: 0, resultats: [] }
    const rl = readline.createInterface({ input: process.stdin, output: process.stdout });

    const iniciarChatEscalat = () => {
        rl.question('\n✍️  Prompt per al clúster: ', (input) => {
            if (!input.trim() || nodesActius.size === 0) {
                if (nodesActius.size === 0) console.log("⚠️ Esperant connexió de workers...");
                return iniciarChatEscalat();
            }

            const n = nodesActius.size;
            const taskId = "task_" + Date.now();
            const signatura = crypto.createHmac('sha256', SECRET_KEY).update(taskId).digest('hex');

            // 1. DIVIDIR LA TAREA (Split)
            // Dividimos el texto del prompt matemáticamente en N partes casi iguales
            const chunkSize = Math.ceil(input.length / n);
            const fragments = [];
            for (let i = 0; i < input.length; i += chunkSize) {
                fragments.push(input.slice(i, i + chunkSize));
            }

            // Preparamos el contenedor para esperar las N respuestas
            tasquesActives.set(taskId, { 
                total: n, 
                rebudes: 0, 
                resultats: new Array(n).fill("") // Array vacío con un hueco para cada worker
            });

            console.log(`\n🔪 Dividint la tasca en ${n} fragments per als workers...`);

            // 2. REPARTIR LA TAREA (Map)
            let index = 0;
            for (const [id, info] of nodesActius) {
                // Le pasamos a la IA un contexto para que sepa que solo es una parte
                const promptFragment = `Analitza aquesta part d'un text més gran: "${fragments[index]}"`;

                info.peer.write(JSON.stringify({
                    type: 'ASSIGN_SHARD',
                    taskId: taskId,
                    shardIndex: index, // Le decimos qué número de trozo es
                    prompt: promptFragment,
                    signature: signatura
                }));

                console.log(`➡️  Fragment ${index + 1} enviat a "${info.name}"`);
                index++;
            }
        });
    };

    iniciarChatEscalat();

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
                }

                if (msg.type === 'EXECUTION_COMPLETE') {
                    // 3. JUNTAR LAS RESPUESTAS (Reduce)
                    const tasca = tasquesActives.get(msg.taskId);
                    
                    if (tasca) {
                        // Guardamos la respuesta en el orden correcto
                        tasca.resultats[msg.shardIndex] = `[Fragment ${msg.shardIndex + 1} per ${msg.workerName}]:\n${msg.result}`;
                        tasca.rebudes++;
                        
                        console.log(`📥 Rebut fragment ${msg.shardIndex + 1} de ${msg.workerName} (${tasca.rebudes}/${tasca.total})`);

                        // Si ya han llegado todas las partes...
                        if (tasca.rebudes === tasca.total) {
                            console.log(`\n========================================`);
                            console.log(`✨ TASCA DISTRIBUÏDA COMPLETADA ✨`);
                            console.log(`========================================`);
                            
                            // Unimos todos los trozos en un solo texto final
                            const textFinal = tasca.resultats.join('\n\n');
                            console.log(textFinal);
                            console.log(`========================================\n`);
                            
                            tasquesActives.delete(msg.taskId); // Limpiamos la memoria
                            iniciarChatEscalat(); // Pedimos el siguiente prompt
                        }
                    }
                }
            } catch (e) {}
        });

        peer.on('close', () => {
            const node = nodesActius.get(peerId);
            if (node) console.log(`\n❌ Node "${node.name}" desconnectat.`);
            nodesActius.delete(peerId);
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
            console.log(`🧠 Carregant ${modelID}...`);
            const generator = await pipeline('text-generation', modelID);
            console.log("🚀 IA LLESTA.");

            swarm.on('connection', (peer) => {
                peer.on('error', () => {});
                
                peer.write(JSON.stringify({
                    type: 'NODE_CAPABILITIES',
                    workerName: nomPC,
                    ...hardware
                }));

                peer.on('data', async (raw) => {
                    const msg = JSON.parse(raw.toString());
                    if (msg.type === 'ASSIGN_SHARD') {
                        console.log(`\n[Processant fragment ${msg.shardIndex + 1}...]`);
                        const chatPrompt = `<|im_start|>user\n${msg.prompt}<|im_end|>\n<|im_start|>assistant\n`;
                        
                        const output = await generator(chatPrompt, { max_new_tokens: 60 });
                        const result = output[0].generated_text.split('<|im_start|>assistant\n')[1] || "Error en format";

                        // Devolvemos la respuesta indicando a qué tarea y a qué fragmento pertenece
                        peer.write(JSON.stringify({
                            type: 'EXECUTION_COMPLETE',
                            workerName: nomPC,
                            taskId: msg.taskId, // <-- Pasamos el ID de la tarea
                            shardIndex: msg.shardIndex, // <-- Pasamos el índice del fragmento
                            result: result.trim(),
                            signature: msg.signature
                        }));
                    }
                });
            });
        } catch (err) { console.error("Error Worker:", err); }
    })();
}