import { useState, useEffect, useRef, useCallback } from "react";

const WS_URL = "ws://localhost:8080";

const STATUS = {
  CONNECTING: "connecting",
  CONNECTED: "connected",
  DISCONNECTED: "disconnected",
};

// --- ESTILO APPLE: COLORES Y VARIABLES ---
const theme = {
  bg: "#F5F5F7", // El gris clarito típico de fondo de Apple
  glass: "rgba(255, 255, 255, 0.75)",
  border: "rgba(0, 0, 0, 0.08)",
  textMain: "#1D1D1F",
  textSub: "#86868B",
  blue: "#007AFF", // iMessage Blue
  grayMsg: "#E9E9EB",
  font: "-apple-system, BlinkMacSystemFont, 'SF Pro Text', 'Segoe UI', Roboto, Helvetica, Arial, sans-serif"
};

function PearAvatar({ size = 32 }) {
  return (
    <div style={{
      width: size,
      height: size,
      background: "linear-gradient(135deg, #dcfce7 0%, #bbf7d0 100%)",
      borderRadius: "50%",
      display: "flex",
      alignItems: "center",
      justifyContent: "center",
      fontSize: size * 0.55,
      boxShadow: "0 2px 5px rgba(0,0,0,0.06)",
      border: "1px solid rgba(255,255,255,0.5)"
    }}>
      🍐
    </div>
  );
}

function NodeBadge({ name, active }) {
  return (
    <div style={{
      display: "flex",
      alignItems: "center",
      gap: 6,
      padding: "4px 10px",
      borderRadius: "12px",
      background: active ? "rgba(52, 199, 89, 0.1)" : "rgba(142, 142, 147, 0.1)",
      border: `0.5px solid ${active ? "rgba(52, 199, 89, 0.2)" : "rgba(142, 142, 147, 0.2)"}`,
      fontSize: "11px",
      fontWeight: "500",
      color: active ? "#248A3D" : theme.textSub,
      letterSpacing: "0.2px"
    }}>
      <div style={{ 
        width: 6, height: 6, borderRadius: "50%", 
        background: active ? "#34C759" : "#8E8E93",
        boxShadow: active ? "0 0 4px rgba(52,199,89,0.5)" : "none"
      }} />
      {name}
    </div>
  );
}

function Message({ msg }) {
  const isUser = msg.type === "user";
  const isSystem = msg.type === "system";

  if (isSystem) {
    return (
      <div style={{ textAlign: "center", margin: "16px 0", color: theme.textSub, fontSize: "11px", fontWeight: "500", textTransform: "uppercase", letterSpacing: "0.5px" }}>
        {msg.text}
      </div>
    );
  }

  return (
    <div style={{
      display: "flex",
      flexDirection: isUser ? "row-reverse" : "row",
      gap: 8,
      marginBottom: 16,
      alignItems: "flex-end"
    }}>
      {!isUser && <PearAvatar size={28} />}
      
      <div style={{ display: "flex", flexDirection: "column", alignItems: isUser ? "flex-end" : "flex-start", maxWidth: "75%" }}>
        {!isUser && <span style={{ fontSize: "11px", color: theme.textSub, marginBottom: 4, paddingLeft: 4 }}>Pera AI</span>}
        <div style={{
          padding: "10px 16px",
          borderRadius: isUser ? "18px 18px 4px 18px" : "18px 18px 18px 4px",
          background: isUser ? theme.blue : theme.grayMsg,
          color: isUser ? "#FFFFFF" : theme.textMain,
          fontSize: "15px",
          lineHeight: "1.4",
          boxShadow: "0 1px 2px rgba(0,0,0,0.04)"
        }}>
          {msg.text}
        </div>
      </div>
    </div>
  );
}

export default function App() {
  const [status, setStatus] = useState(STATUS.DISCONNECTED);
  const [nodes, setNodes] = useState([]);
  const [messages, setMessages] = useState([]);
  const [prompt, setPrompt] = useState("");
  const [isWaiting, setIsWaiting] = useState(false);
  const wsRef = useRef(null);
  const bottomRef = useRef(null);

  const addMsg = useCallback((msg) => {
    setMessages((prev) => [...prev, { ...msg, id: Date.now(), time: new Date().toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' }) }]);
  }, []);

  useEffect(() => {
    const ws = new WebSocket(WS_URL);
    wsRef.current = ws;
    ws.onopen = () => setStatus(STATUS.CONNECTED);
    ws.onclose = () => setStatus(STATUS.DISCONNECTED);
    ws.onmessage = (e) => {
      const msg = JSON.parse(e.data);
      if (msg.type === "NODES_SNAPSHOT") setNodes(msg.nodes);
      if (msg.type === "NODE_JOINED") setNodes(prev => [...prev, { id: msg.id, name: msg.name }]);
      if (msg.type === "NODE_LEFT") setNodes(prev => prev.filter(n => n.id !== msg.id));
      if (msg.type === "RESULT") {
        setIsWaiting(false);
        addMsg({ type: "result", workerName: msg.workerName, text: msg.result });
      }
    };
    return () => ws.close();
  }, [addMsg]);

  useEffect(() => {
    bottomRef.current?.scrollIntoView({ behavior: "smooth" });
  }, [messages]);

  const send = () => {
    if (!prompt.trim() || isWaiting) return;
    addMsg({ type: "user", text: prompt });
    wsRef.current.send(JSON.stringify({ type: "SEND_PROMPT", prompt }));
    setPrompt("");
    setIsWaiting(true);
  };

  return (
    <div style={{ height: "100vh", display: "flex", flexDirection: "column", background: theme.bg, fontFamily: theme.font }}>
      
      {/* HEADER: Efecto Cristal (Glassmorphism) */}
      <header style={{ 
        padding: "16px 24px", 
        background: theme.glass, 
        backdropFilter: "blur(20px)",
        WebkitBackdropFilter: "blur(20px)",
        borderBottom: `0.5px solid ${theme.border}`, 
        display: "flex", 
        justifyContent: "space-between", 
        alignItems: "center",
        position: "sticky", top: 0, zIndex: 10
      }}>
        <div style={{ display: "flex", alignItems: "center", gap: 12 }}>
          <PearAvatar size={42} />
          <div>
            <h1 style={{ margin: 0, fontSize: "19px", fontWeight: "600", color: theme.textMain, letterSpacing: "-0.5px" }}>Tether AI</h1>
            <div style={{ display: "flex", gap: 6, marginTop: 4 }}>
              {nodes.map(n => <NodeBadge key={n.id} name={n.name} active />)}
              {nodes.length === 0 && <span style={{ fontSize: "12px", color: theme.textSub }}>Esperando workers...</span>}
            </div>
          </div>
        </div>
        <div style={{ textAlign: "right", fontSize: "12px", fontWeight: "500", color: status === STATUS.CONNECTED ? "#34C759" : theme.textSub }}>
          {status === STATUS.CONNECTED ? "Conectado" : "Desconectado"}
        </div>
      </header>

      {/* CHAT AREA */}
      <div style={{ flex: 1, overflowY: "auto", padding: "24px", display: "flex", flexDirection: "column" }}>
        <div style={{ maxWidth: "760px", margin: "0 auto", width: "100%" }}>
          {messages.map(m => <Message key={m.id} msg={m} />)}
          {isWaiting && (
            <div style={{ display: "flex", gap: 8, alignItems: "center", marginTop: 8 }}>
              <PearAvatar size={28} />
              <div style={{ padding: "10px 16px", borderRadius: "18px 18px 18px 4px", background: theme.grayMsg, color: theme.textSub, fontSize: "14px" }}>
                Procesando...
              </div>
            </div>
          )}
          <div ref={bottomRef} style={{ height: "20px" }} />
        </div>
      </div>

      {/* INPUT AREA: Flotante y limpio */}
      <footer style={{ 
        padding: "0 24px 24px", 
        background: "linear-gradient(to bottom, rgba(245,245,247,0) 0%, rgba(245,245,247,1) 30%)",
        position: "sticky", bottom: 0 
      }}>
        <div style={{ maxWidth: "760px", margin: "0 auto" }}>
          <div style={{ 
            display: "flex", alignItems: "center", gap: 12, 
            background: "#FFFFFF", 
            padding: "6px 6px 6px 16px", 
            borderRadius: "24px", 
            boxShadow: "0 4px 14px rgba(0,0,0,0.08)",
            border: `0.5px solid ${theme.border}`
          }}>
            <button style={{ background: "none", border: "none", fontSize: "20px", color: theme.textSub, cursor: "pointer", padding: 0 }}>
              <svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round"><path d="M21.44 11.05l-9.19 9.19a6 6 0 0 1-8.49-8.49l9.19-9.19a4 4 0 0 1 5.66 5.66l-9.2 9.19a2 2 0 0 1-2.83-2.83l8.49-8.48"></path></svg>
            </button>
            
            <input
              value={prompt}
              onChange={e => setPrompt(e.target.value)}
              onKeyDown={e => e.key === "Enter" && send()}
              placeholder="Mensaje de iMessage..."
              style={{ flex: 1, background: "none", border: "none", outline: "none", fontSize: "15px", color: theme.textMain, padding: "8px 0" }}
            />
            
            <button 
              onClick={send}
              disabled={!prompt.trim() || isWaiting}
              style={{ 
                background: prompt.trim() && !isWaiting ? theme.blue : "#E5E5EA", 
                color: "white", border: "none", width: "32px", height: "32px", 
                borderRadius: "16px", cursor: prompt.trim() && !isWaiting ? "pointer" : "default", 
                display: "flex", alignItems: "center", justifyContent: "center",
                transition: "background 0.2s"
              }}
            >
              <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="3" strokeLinecap="round" strokeLinejoin="round"><line x1="12" y1="19" x2="12" y2="5"></line><polyline points="5 12 12 5 19 12"></polyline></svg>
            </button>
          </div>
          <div style={{ textAlign: "center", marginTop: 8, fontSize: "11px", color: theme.textSub }}>
            Los prompts son distribuidos mediante el clúster P2P local.
          </div>
        </div>
      </footer>
    </div>
  );
}