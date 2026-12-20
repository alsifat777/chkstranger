const express = require('express');
const http = require('http');
const { Server } = require('socket.io');

const app = express();
const server = http.createServer(app);
const io = new Server(server, { maxHttpBufferSize: 4000 });

app.use(express.static(__dirname + '/public'));

const waiting = [];          // sockets waiting for a partner
const partners = new Map();  // socket id -> partner id
const blocked = new Map();   // socket id -> Set of ids they reported

function block(a, b) {
  if (!blocked.has(a)) blocked.set(a, new Set());
  blocked.get(a).add(b);
}

function leaveChat(socket) {
  const i = waiting.indexOf(socket.id);
  if (i !== -1) waiting.splice(i, 1);
  const pid = partners.get(socket.id);
  if (pid) {
    partners.delete(socket.id);
    partners.delete(pid);
    io.to(pid).emit('partner-left');
  }
}

function findPartner(socket) {
  leaveChat(socket);
  const mine = blocked.get(socket.id) || new Set();
  const idx = waiting.findIndex((id) => {
    const other = io.sockets.sockets.get(id);
    const theirs = blocked.get(id) || new Set();
    return other && id !== socket.id && !mine.has(id) && !theirs.has(socket.id);
  });
  if (idx === -1) {
    waiting.push(socket.id);
    socket.emit('waiting');
    return;
  }
  const otherId = waiting.splice(idx, 1)[0];
  partners.set(socket.id, otherId);
  partners.set(otherId, socket.id);
  socket.emit('matched');
  io.to(otherId).emit('matched');
}

io.on('connection', (socket) => {
  io.emit('online', io.engine.clientsCount);
  let lastMsg = 0;
  let lastFind = 0;

  socket.on('find', () => {
    const now = Date.now();
    if (now - lastFind < 500) return;
    lastFind = now;
    findPartner(socket);
  });

  socket.on('message', (text) => {
    const pid = partners.get(socket.id);
    if (!pid || typeof text !== 'string') return;
    const now = Date.now();
    if (now - lastMsg < 400) return;
    lastMsg = now;
    const clean = text.trim().slice(0, 500);
    if (clean) io.to(pid).emit('message', clean);
  });

  socket.on('typing', () => {
    const pid = partners.get(socket.id);
    if (pid) io.to(pid).emit('typing');
  });

  socket.on('report', () => {
    const pid = partners.get(socket.id);
    if (pid) {
      block(socket.id, pid);
      console.log(new Date().toISOString(), 'REPORT:', socket.id, 'reported', pid);
    }
    leaveChat(socket);
  });

  socket.on('disconnect', () => {
    leaveChat(socket);
    blocked.delete(socket.id);
    io.emit('online', io.engine.clientsCount);
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log('Server running on port ' + PORT));
