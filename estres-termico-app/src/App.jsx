import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import "./index.css";

const MQTT_WS_URL = "ws://3.217.244.39:9001";
const BASE_TOPIC = "estres_termico";

const UMBRALES = {
  temperatura: { aviso: 29, peligro: 32 },
  humedad: { aviso: 70, peligro: 85 },
  bpm: { aviso: 110, peligro: 140 },
};

const WORKERS = [
  { id: "trabajador001", topicId: "trabajador_001", name: "Trabajador 001", zone: "Zona exterior" },
  { id: "trabajador002", topicId: "trabajador_002", name: "Trabajador 002", zone: "Zona exterior" },
  { id: "trabajador003", topicId: "trabajador_003", name: "Trabajador 003", zone: "Zona exterior" },
];

function encodeString(value) {
  const bytes = new TextEncoder().encode(value);
  return [bytes.length >> 8, bytes.length & 255, ...bytes];
}

function makeConnectPacket(clientId) {
  const payload = encodeString(clientId);
  const variableHeader = [0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, 0x04, 0x02, 0x00, 0x3c];
  return new Uint8Array([0x10, variableHeader.length + payload.length, ...variableHeader, ...payload]);
}

function makeSubscribePacket(topic) {
  const topicBytes = encodeString(topic);
  return new Uint8Array([0x82, topicBytes.length + 3, 0x00, 0x01, ...topicBytes, 0x00]);
}

function parsePublishPacket(bytes) {
  let offset = 1;
  let multiplier = 1;
  let remainingLength = 0;
  let encodedByte;

  do {
    encodedByte = bytes[offset++];
    remainingLength += (encodedByte & 127) * multiplier;
    multiplier *= 128;
  } while ((encodedByte & 128) !== 0);

  const topicLength = (bytes[offset] << 8) | bytes[offset + 1];
  offset += 2;
  const topic = new TextDecoder().decode(bytes.slice(offset, offset + topicLength));
  offset += topicLength;
  const payload = new TextDecoder().decode(bytes.slice(offset, offset + remainingLength - topicLength - 2));

  return { topic, payload };
}

function useMQTT(topic) {
  const [connected, setConnected] = useState(false);
  const [latest, setLatest] = useState(null);
  const [history, setHistory] = useState([]);
  const [latestByWorker, setLatestByWorker] = useState({});
  const socketRef = useRef(null);
  const reconnectRef = useRef(null);

  const connect = useCallback(() => {
    const ws = new WebSocket(MQTT_WS_URL, "mqtt");
    ws.binaryType = "arraybuffer";
    socketRef.current = ws;

    ws.onopen = () => {
      const clientId = `pwa-${Math.random().toString(36).slice(2, 10)}`;
      ws.send(makeConnectPacket(clientId));
    };

    ws.onmessage = (event) => {
      const bytes = new Uint8Array(event.data);
      const packetType = bytes[0] >> 4;

      if (packetType === 2) {
        setConnected(true);
        ws.send(makeSubscribePacket(topic));
      }

      if (packetType === 3) {
        try {
          const { topic: messageTopic, payload } = parsePublishPacket(bytes);
          const parsed = JSON.parse(payload);
          const workerId = messageTopic.split("/").pop()?.replace("_", "") || "trabajador001";
          const value = { ...parsed, _topic: messageTopic, _ts: Date.now() };

          setLatest(value);
          setHistory((prev) => [...prev.slice(-59), value]);
          setLatestByWorker((prev) => ({ ...prev, [workerId]: value }));
        } catch (error) {
          console.error("No se pudo leer el mensaje MQTT", error);
        }
      }
    };

    ws.onclose = () => {
      setConnected(false);
      reconnectRef.current = setTimeout(connect, 3000);
    };

    ws.onerror = () => ws.close();

    const pingInterval = setInterval(() => {
      if (ws.readyState === WebSocket.OPEN) ws.send(new Uint8Array([0xc0, 0x00]));
    }, 30000);

    ws.addEventListener("close", () => clearInterval(pingInterval));
  }, [topic]);

  useEffect(() => {
    connect();
    return () => {
      if (socketRef.current) socketRef.current.close();
      if (reconnectRef.current) clearTimeout(reconnectRef.current);
    };
  }, [connect]);

  return { connected, latest, history, latestByWorker };
}

function getNivel(data) {
  if (!data) return "sin-datos";
  if (data.temperatura >= UMBRALES.temperatura.peligro || data.bpm >= UMBRALES.bpm.peligro || data.humedad >= UMBRALES.humedad.peligro) return "peligro";
  if (data.temperatura >= UMBRALES.temperatura.aviso || data.bpm >= UMBRALES.bpm.aviso || data.humedad >= UMBRALES.humedad.aviso) return "aviso";
  return "normal";
}

function formatTime(ts) {
  if (!ts) return "Sin lectura";
  return new Intl.DateTimeFormat("es-ES", { hour: "2-digit", minute: "2-digit", second: "2-digit" }).format(ts);
}

function MetricCard({ label, value, unit, type }) {
  return (
    <section className={`metric-card ${type || ""}`}>
      <p>{label}</p>
      <strong>{value ?? "—"}</strong>
      <span>{unit}</span>
    </section>
  );
}

function StatusPill({ connected }) {
  return <span className={`status-pill ${connected ? "ok" : "off"}`}>{connected ? "En directo" : "Sin conexión"}</span>;
}

function RiskPanel({ data }) {
  const level = getNivel(data);
  const text = {
    normal: ["Riesgo bajo", "Condiciones dentro de rango. Mantener hidratación y vigilancia periódica."],
    aviso: ["Riesgo moderado", "Aumentar descansos, hidratarse y reducir exposición directa al calor."],
    peligro: ["Riesgo alto", "Detener actividad, ir a una zona fresca y avisar al encargado."],
    "sin-datos": ["Esperando datos", "Todavía no se ha recibido ninguna lectura del trabajador."],
  }[level];

  return (
    <section className={`risk-panel ${level}`}>
      <span>Nivel actual</span>
      <h2>{text[0]}</h2>
      <p>{text[1]}</p>
    </section>
  );
}

function MiniChart({ history, field }) {
  const values = history.map((item) => item[field]).filter((value) => value != null);
  if (values.length < 2) return <div className="empty-chart">Histórico pendiente de datos</div>;

  const min = Math.min(...values);
  const max = Math.max(...values);
  const range = max - min || 1;
  const width = 320;
  const height = 72;
  const points = values
    .map((value, index) => {
      const x = (index / (values.length - 1)) * width;
      const y = height - ((value - min) / range) * (height - 12) - 6;
      return `${x},${y}`;
    })
    .join(" ");

  return (
    <svg className="mini-chart" viewBox={`0 0 ${width} ${height}`} aria-hidden="true">
      <polyline points={points} />
    </svg>
  );
}

function AppShell({ children, title, subtitle, connected }) {
  return (
    <main className="app-shell">
      <header className="app-header">
        <div>
          <h1>{title}</h1>
          <span>{subtitle}</span>
        </div>
        <StatusPill connected={connected} />
      </header>
      {children}
    </main>
  );
}

function WorkerView({ worker }) {
  const topic = `${BASE_TOPIC}/${worker.topicId}`;
  const { connected, latest, history } = useMQTT(topic);

  return (
    <AppShell title={worker.name} subtitle="Monitorización individual" connected={connected}>
      <RiskPanel data={latest} />

      <div className="metric-grid">
        <MetricCard label="Temperatura" value={latest?.temperatura} unit="°C" type="temperature" />
        <MetricCard label="Humedad" value={latest?.humedad} unit="%" />
        <MetricCard label="Pulso" value={latest?.bpm} unit="BPM" />
      </div>

      <section className="card contact-card">
        <div>
          <p>Sensor biométrico</p>
          <strong>{latest?.dedo ? "Contacto detectado" : "Sin contacto"}</strong>
        </div>
        <span>Última lectura: {formatTime(latest?._ts)}</span>
      </section>

      <section className="protocol-card">
        <h2>Protocolo básico</h2>
        <p><b>Normal:</b> continuar actividad con hidratación.</p>
        <p><b>Aviso:</b> aumentar descansos y vigilancia.</p>
        <p><b>Peligro:</b> parar actividad y avisar al encargado.</p>
      </section>
    </AppShell>
  );
}

function WorkerRow({ worker, data }) {
  const level = getNivel(data);
  return (
    <a className={`worker-row ${level}`} href={`/${worker.id}`}>
      <div>
        <strong>{worker.name}</strong>
        <span>{worker.zone}</span>
      </div>
      <div className="worker-values">
        <span>{data?.temperatura ?? "—"} °C</span>
        <span>{data?.humedad ?? "—"} %</span>
        <span>{data?.bpm ?? "—"} BPM</span>
      </div>
    </a>
  );
}

function SupervisorView() {
  const { connected, latestByWorker } = useMQTT(`${BASE_TOPIC}/#`);
  const activeWorkers = WORKERS.map((worker) => ({ worker, data: latestByWorker[worker.id] || latestByWorker[worker.topicId] }));
  const alerts = activeWorkers.filter(({ data }) => ["aviso", "peligro"].includes(getNivel(data))).length;

  return (
    <AppShell title="Panel encargado" subtitle="Seguimiento de trabajadores" connected={connected}>
      <div className="summary-grid">
        <section className="summary-card">
          <span>Trabajadores</span>
          <strong>{WORKERS.length}</strong>
        </section>
        <section className="summary-card">
          <span>Alertas</span>
          <strong>{alerts}</strong>
        </section>
        <section className="summary-card">
          <span>Broker</span>
          <strong>{connected ? "OK" : "OFF"}</strong>
        </section>
      </div>

      <section className="card">
        <div className="section-title">
          <h2>Estado general</h2>
          <span>Datos en tiempo real vía MQTT</span>
        </div>
        <div className="worker-list">
          {activeWorkers.map(({ worker, data }) => (
            <WorkerRow key={worker.id} worker={worker} data={data} />
          ))}
        </div>
      </section>
    </AppShell>
  );
}

function Home() {
  return (
    <AppShell title="Monitor de estrés térmico" subtitle="Selecciona una vista" connected={false}>
      <section className="landing-card">
        <a href="/trabajador001">Vista trabajador 001</a>
        <a href="/encargado">Vista encargado</a>
      </section>
    </AppShell>
  );
}

export default function App() {
  const path = window.location.pathname.replace(/^\//, "") || "inicio";

  if (path === "encargado" || path === "supervisor") return <SupervisorView />;

  const worker = WORKERS.find((item) => item.id === path || item.topicId === path) || WORKERS[0];
  if (path.startsWith("trabajador")) return <WorkerView worker={worker} />;

  return <Home />;
}
