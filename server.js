const express = require('express');
const http = require('http');
const path = require('path');
const { Server } = require('socket.io');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: false }
});

// Strict security headers (allows Tailwind CDN & Google Fonts used in index.html)
app.use((req, res, next) => {
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('Referrer-Policy', 'no-referrer');
  res.setHeader('Permissions-Policy', 'camera=(self), microphone=(self), geolocation=()');
  next();
});

// Serve static frontend from /public
app.use(express.static(path.join(__dirname, 'public')));

// Ephemeral in-memory queues (separate queues for video vs voice)
const queues = { video: null, voice: null };
const rateMap = new Map();

function broadcastOnline() {
  io.emit('online-count', io.engine.clientsCount);
}

io.on('connection', (socket) => {
  broadcastOnline();

  socket.on('find-partner', ({ mode } = {}) => {
    const now = Date.now();
    const last = rateMap.get(socket.id) || 0;
    if (now - last < 800) return; // Basic anti-spam throttle
    rateMap.set(socket.id, now);

    const q = mode === 'voice' ? 'voice' : 'video';
    const waiting = queues[q];

    if (waiting && waiting.id !== socket.id && io.sockets.sockets.has(waiting.id)) {
      queues[q] = null;
      socket.partnerId = waiting.id;
      waiting.partnerId = socket.id;

      socket.emit('matched', { initiator: true, mode: q });
      waiting.emit('matched', { initiator: false, mode: q });
    } else {
      queues[q] = socket;
    }
  });

  // Relay WebRTC SDP offers/answers and ICE candidates
  socket.on('signal', (data) => {
    if (socket.partnerId) {
      io.to(socket.partnerId).emit('signal', data);
    }
  });

  // Relay live chat messages (client-side sanitizes & redacts URLs/XSS)
  socket.on('chat-message', (payload) => {
    if (socket.partnerId && payload && typeof payload.text === 'string') {
      io.to(socket.partnerId).emit('chat-message', { text: payload.text.slice(0, 500) });
    }
  });

  const wipePartner = () => {
    ['video', 'voice'].forEach((m) => {
      if (queues[m]?.id === socket.id) queues[m] = null;
    });
    if (socket.partnerId) {
      io.to(socket.partnerId).emit('partner-left');
      const partner = io.sockets.sockets.get(socket.partnerId);
      if (partner) partner.partnerId = null;
      socket.partnerId = null;
    }
  };

  socket.on('next', wipePartner);

  socket.on('disconnect', () => {
    wipePartner();
    rateMap.delete(socket.id);
    broadcastOnline();
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`Two Voices live server running on http://localhost:${PORT}`);
});