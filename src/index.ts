import express from 'express';
import { createServer } from 'http';
import { WebSocketServer, WebSocket } from 'ws';
import path from 'path';
import { IncomingMessage } from 'http';

const app = express();
app.use(express.static(path.join(__dirname, 'public')));

const httpServer = createServer(app);
const wss = new WebSocketServer({ server: httpServer, path: '/ws' });

interface Room {
  agent: WebSocket | null;
  browsers: Set<WebSocket>;
  lastScreenInfo: string | null;
}

const rooms = new Map<string, Room>();

function getOrCreateRoom(roomId: string): Room {
  if (!rooms.has(roomId)) {
    rooms.set(roomId, { agent: null, browsers: new Set(), lastScreenInfo: null });
  }
  return rooms.get(roomId)!;
}

function parseQuery(req: IncomingMessage): Record<string, string> {
  const url = new URL(req.url ?? '/', `http://localhost`);
  const params: Record<string, string> = {};
  url.searchParams.forEach((v, k) => { params[k] = v; });
  return params;
}

wss.on('connection', (ws: WebSocket, req: IncomingMessage) => {
  const { role, room: roomId } = parseQuery(req);

  if (!role || !roomId) {
    ws.close(1008, 'Missing role or room');
    return;
  }

  const room = getOrCreateRoom(roomId);

  if (role === 'agent') {
    if (room.agent) room.agent.close(1000, 'Replaced by new agent');
    room.agent = ws;
    console.log(`[Agent] connected to room: ${roomId}`);

    // Notify all waiting browsers
    room.browsers.forEach(b => {
      b.send(JSON.stringify({ type: 'agent-connected' }));
    });

    ws.on('message', (data: Buffer, isBinary: boolean) => {
      if (isBinary) {
        room.browsers.forEach(b => {
          if (b.readyState === WebSocket.OPEN) b.send(data, { binary: true });
        });
      } else {
        const text = data.toString();
        // Cache screen-info so late-joining browsers receive it
        try {
          const msg = JSON.parse(text);
          if (msg.type === 'screen-info') room.lastScreenInfo = text;
        } catch {}
        room.browsers.forEach(b => {
          if (b.readyState === WebSocket.OPEN) b.send(text);
        });
      }
    });

    ws.on('close', () => {
      room.agent = null;
      room.browsers.forEach(b => b.send(JSON.stringify({ type: 'agent-disconnected' })));
      console.log(`[Agent] disconnected from room: ${roomId}`);
      if (room.browsers.size === 0) rooms.delete(roomId);
    });

  } else if (role === 'browser') {
    room.browsers.add(ws);
    console.log(`[Browser] connected to room: ${roomId} (total: ${room.browsers.size})`);

    if (room.agent?.readyState === WebSocket.OPEN) {
      ws.send(JSON.stringify({ type: 'agent-connected' }));
      // Send cached screen dimensions immediately
      if (room.lastScreenInfo) ws.send(room.lastScreenInfo);
    }

    ws.on('message', (data: Buffer) => {
      // Input commands from browser → forward to agent
      if (room.agent?.readyState === WebSocket.OPEN) {
        room.agent.send(data.toString());
      }
    });

    ws.on('close', () => {
      room.browsers.delete(ws);
      console.log(`[Browser] disconnected from room: ${roomId}`);
      if (!room.agent && room.browsers.size === 0) rooms.delete(roomId);
    });
  }
});

app.get('/health', (_req, res) => res.json({ status: 'ok', rooms: rooms.size }));

const PORT = process.env.PORT || 3000;
httpServer.listen(PORT, () => console.log(`Server running on http://localhost:${PORT}`));
