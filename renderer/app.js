const testBtn = document.getElementById('testBtn');
const logDiv = document.getElementById('logs');
const statusText = document.getElementById('status');

function addLog(msg) {
  logDiv.innerHTML += `<br>> ${msg}`;
  logDiv.scrollTop = logDiv.scrollHeight;
}

// 1. Escuchamos los mensajes que vienen del P2P (Worker)
Pear.IPC.messages.on('message', (data) => {
  const msg = JSON.parse(data);
  if (msg.type === 'log') addLog(msg.msg);
  if (msg.type === 'status') statusText.innerText = msg.msg;
});

// 2. Al pulsar el botón, le pedimos al Worker que mande una tarea
testBtn.addEventListener('click', () => {
  addLog('Enviando tasca de prueba por P2P...');
  Pear.IPC.messages.send(JSON.stringify({ 
    type: 'send-task', 
    task: 'IA_PROCESS_CHUNK_001' 
  }));
});