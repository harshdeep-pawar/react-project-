import express from 'express';
import { WebSocketServer } from 'ws';
import http from 'http';

const PORT = 5000;
const EVENTS_PER_SECOND = 200;

const CATEGORIES = ['INFO', 'ERROR', 'WARNING', 'DEBUG'];
const MESSAGES = {
  INFO: ['Connection established', 'Request processed', 'Data loaded', 'Cache updated', 'User logged in'],
  ERROR: ['Connection failed', 'Database error', 'Timeout exceeded', 'Invalid token', 'Resource not found'],
  WARNING: ['High memory usage', 'Deprecated API', 'Rate limit approaching', 'Retry attempt', 'Slow response'],
  DEBUG: ['Cache hit', 'Query executed', 'Validation passed', 'Token refreshed', 'Metrics collected'],
};

let eventIdCounter = 0;

function generateEvent() {
  const category = CATEGORIES[Math.floor(Math.random() * CATEGORIES.length)];
  const messages = MESSAGES[category];
  const message = messages[Math.floor(Math.random() * messages.length)];

  return {
    id: ++eventIdCounter,
    category,
    message,
    timestamp: new Date().toISOString(),
  };
}

const app = express();
const server = http.createServer(app);

const wss = new WebSocketServer({ server, path: '/' });

const clients = new Set();
let intervalId = null;

function broadcastEvent(event) {
  const payload = JSON.stringify(event);
  clients.forEach((client) => {
    if (client.readyState === 1) {
      try {
        client.send(payload);
      } catch (err) {
        console.error('Send error:', err.message);
      }
    }
  });
}

function startEventStream() {
  if (intervalId) return;

  const intervalMs = 1000 / EVENTS_PER_SECOND;
  intervalId = setInterval(() => {
    if (clients.size === 0) return;
    const event = generateEvent();
    broadcastEvent(event);
  }, intervalMs);
}

function stopEventStream() {
  if (intervalId && clients.size === 0) {
    clearInterval(intervalId);
    intervalId = null;
  }
}

wss.on('connection', (ws) => {
  clients.add(ws);
  startEventStream();

  ws.on('close', () => {
    clients.delete(ws);
    stopEventStream();
  });

  ws.on('error', (err) => {
    console.error('WebSocket error:', err.message);
    clients.delete(ws);
    stopEventStream();
  });
});

wss.on('error', (err) => {
  console.error('WebSocket server error:', err.message);
});

server.listen(PORT, () => {
  console.log(`WebSocket server running on ws://localhost:${PORT}`);
});
