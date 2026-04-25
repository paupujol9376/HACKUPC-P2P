swarm.on('connection', (conn, info) => {
  sendToUI('log', `🔗 Evento connection disparado!`); // ← ¿aparece esto?
const Hyperswarm = require('hyperswarm');
const crypto = require('crypto');
const b4a = require('b4a');

const { IPC } = Bare;
const swarm = new Hyperswarm();
swarm.on('error', (err) => {
  sendToUI('log', `❌ Error crítico en el enjambre: ${err.message}`);
});

swarm.on('update', () => {
  sendToUI('log', '🔄 La red DHT se ha actualizado (intentando rutas nuevas).');
});
const connections = [];

// Generamos un ID de red único para tu equipo. 
// Todos los que usen este mismo "topic" se verán entre sí.
const topic = crypto.createHash('sha256').update('hackupc-ai-team-p2p-test').digest();
const discovery = swarm.join(topic, { server: true, client: true });

function sendToUI(type, msg) {
  IPC.write(JSON.stringify({ type, msg }));
}

// Al inicio, buscamos pares en la DHTnpm
discovery.flushed().then(() => {
  sendToUI('log', 'Conectado a la red DHT de Pear. Buscando otros PCs...');
});

swarm.on('connection', (conn, info) => {
  const id = b4a.toString(info.publicKey, 'hex').substring(0, 6);
  sendToUI('log', `¡Nuevo compañero encontrado! (ID: ${id})`);
  sendToUI('status', `${swarm.connections.size} ordenadores conectados`);

  connections.push(conn);

  // Escuchar si este compañero nos envía una tarea
  conn.on('data', (raw) => {
    try {
      conn.on('error', (err) => {
      sendToUI('log', `⚠️ Error con el compañero ${id}: ${err.message}`);
      });
      const data = JSON.parse(raw.toString());
      if (data.type === 'task') {
        sendToUI('log', `RECIBIDO de Peer [${id}]: Tarea -> ${data.content}`);
      }
    } catch (e) {}
  });

  conn.on('close', () => {
    connections.splice(connections.indexOf(conn), 1);
    sendToUI('log', `Compañero ${id} desconectado.`);
    sendToUI('status', `${swarm.connections.size} ordenadores conectados`);
  });
});

// Recibir órdenes del Frontend (app.js)
IPC.on('data', (raw) => {
  try {
    const data = JSON.parse(raw.toString());
    if (data.type === 'send-task') {
      // Mandamos la tarea a todos los ordenadores conectados
      for (const conn of connections) {
        conn.write(JSON.stringify({ type: 'task', content: data.task }));
      }
      sendToUI('log', `Tasca enviada a ${connections.length} compañeros.`);
    }
  } catch (e) {}
});