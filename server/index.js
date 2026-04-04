const { WebSocketServer } = require("ws");
const http = require("http");
const fs = require("fs");
const path = require("path");

const PORT = process.env.PORT || 8080;

const httpServer = http.createServer((req, res) => {
  const filePath = path.join(__dirname, "public", "index.html");
  fs.readFile(filePath, (err, data) => {
    if (err) { res.writeHead(404); res.end("Not found"); return; }
    res.writeHead(200, { "Content-Type": "text/html" });
    res.end(data);
  });
});

const wss = new WebSocketServer({ server: httpServer });
httpServer.listen(PORT, () => console.log(`✅ SK Joiner Server en puerto ${PORT}`));

// Almacena los servidores reportados
// { jobId: { jobId, placeId, players: [{name, gen, animals}], totalGen, lastSeen } }
const servers = new Map();

// Limpiar servidores que no se han actualizado en 2 minutos
setInterval(() => {
  const now = Date.now();
  for (const [jobId, data] of servers.entries()) {
    if (now - data.lastSeen > 120000) {
      servers.delete(jobId);
      console.log(`[CLEAN] Servidor removido: ${jobId}`);
    }
  }
}, 30000);

function broadcast(msg, excludeWs) {
  const str = JSON.stringify(msg);
  for (const client of wss.clients) {
    if (client.readyState === 1 && client !== excludeWs) {
      client.send(str);
    }
  }
}

function getServerList() {
  const list = [];
  for (const data of servers.values()) {
    list.push({
      jobId: data.jobId,
      placeId: data.placeId,
      totalGen: data.totalGen,
      players: data.players,
      lastSeen: data.lastSeen
    });
  }
  // ordenar por totalGen descendente
  list.sort((a, b) => b.totalGen - a.totalGen);
  return list;
}

wss.on("connection", (ws) => {
  console.log(`[CONNECT] Clientes: ${wss.clients.size}`);

  // enviar lista actual al nuevo cliente
  ws.send(JSON.stringify({
    type: "server_list",
    servers: getServerList()
  }));

  ws.on("message", (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    // ping/pong
    if (msg.type === "ping") {
      ws.send(JSON.stringify({ type: "pong" }));
      return;
    }

    // reporte de servidor
    if (msg.type === "report") {
      const { jobId, placeId, players, totalGen, playerCount } = msg;
      if (!jobId || !placeId || !Array.isArray(players)) return;

      servers.set(jobId, {
        jobId,
        placeId,
        players,
        totalGen: totalGen || 0,
        playerCount: playerCount || 0,
        lastSeen: Date.now()
      });

      // broadcast a todos los demás
      broadcast({
        type: "server_update",
        jobId,
        placeId,
        players,
        totalGen: totalGen || 0,
        playerCount: playerCount || 0
      }, ws);

      console.log(`[REPORT] ${jobId} | gen: ${totalGen} | jugadores: ${playerCount}`);
    }
  });

  ws.on("close", () => {
    console.log(`[DISCONNECT] Clientes: ${wss.clients.size}`);
  });

  ws.on("error", () => {});
});
