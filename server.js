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

// ---------- Rules: phone numbers, social links, bad words ----------
const MAX_STRIKES = 3;
const BAN_MS = 24 * 60 * 60 * 1000; // 24 hours
const strikes = new Map();  // deviceId -> warning count
const bans = new Map();     // deviceId -> ban end time
const bn = (n) => Number(n).toLocaleString('bn-BD');

const BN_DIGITS = '০১২৩৪৫৬৭৮৯';
function normalize(text) {
  return text.toLowerCase().replace(/[\u200b-\u200d\u2060\ufeff]/g, '').replace(/[০-৯]/g, (d) => String(BN_DIGITS.indexOf(d)));
}
const PHONE_RE = /(?:\d[\s.\-_()]*){8,}/;
const LINK_RE = /(https?:\/\/|www\.|[a-z0-9-]+\.(?:com|net|org|io|me|co|bd|ly|gg|tv|app|link|xyz|info)\b|[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}|(?:^|\s)@[a-z0-9_.]{3,})/;
const SOCIAL_EN = /\b(?:facebook|fb|messenger|insta|instagram|whatsapp|whatsap|telegram|snapchat|tiktok|imo|discord|youtube|twitter|linkedin|skype|viber|wechat)\b/;
const SOCIAL_BN = /ফেসবুক|ফেইসবুক|মেসেঞ্জার|ইনস্টা|ইন্সটা|হোয়াটসঅ্যাপ|হোয়াটসএপ|টেলিগ্রাম|স্ন্যাপচ্যাট|টিকটক|ডিসকর্ড|ইউটিউব|(?<![\u0980-\u09FF])ইমো(?:তে|র)?(?![\u0980-\u09FF])/;
const BAD_EN = /\b(?:fuck(?:er|ing|ed)?|shit|bitch|bastard|asshole|pussy|slut|whore|cunt|dick|motherfucker)\b/;
const BAD_BANGLISH = /\b(?:magi|magir|maagi|khanki|khankir|khankirpola|chudi|chudbo|chudna|chudiye|chuda|chod|chodna|chodbo|bhoda|haramjada|haramzada|harami|bokachoda|bokachuda|gandu|madarchod|bhosdi|kutta|kuttar|kuttarbaccha|shuor|shuorer|beshya|bessha)\b/;
const BAD_BN = /মাগি|মাগী|খানকি|খানকী|চোদ(?!্)|চুদ|হারামি|হারামজাদা|বোকাচোদা|গান্ডু|গাণ্ডু|কুত্তা|শুয়োর|শুওর|বেশ্যা|মাদারচোদ|ভোদা|গাঁড়/;

function checkMessage(text) {
  const t = normalize(text);
  if (PHONE_RE.test(t)) return 'phone';
  if (LINK_RE.test(t) || SOCIAL_EN.test(t) || SOCIAL_BN.test(t)) return 'link';
  if (BAD_EN.test(t) || BAD_BANGLISH.test(t) || BAD_BN.test(t)) return 'badword';
  return null;
}
const WARN = {
  phone: 'ফোন নম্বর শেয়ার করা নিষেধ।',
  link: 'সোশ্যাল মিডিয়া বা লিংক শেয়ার করা নিষেধ।',
  badword: 'গালাগালি বা খারাপ ভাষা ব্যবহার করা নিষেধ।',
};
// -------------------------------------------------------------------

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
  const deviceId = String((socket.handshake.auth && socket.handshake.auth.deviceId) || socket.id).slice(0, 64);

  const until = bans.get(deviceId);
  if (until && until > Date.now()) {
    const hours = Math.ceil((until - Date.now()) / 3600000);
    socket.emit('banned', 'আপনি ব্যান আছেন। প্রায় ' + bn(hours) + ' ঘণ্টা পর আবার চেষ্টা করুন।');
    socket.on('disconnect', () => io.emit('online', io.engine.clientsCount));
    setTimeout(() => socket.disconnect(true), 500);
    return;
  }
  if (until) bans.delete(deviceId);

  io.emit('online', io.engine.clientsCount);
  let lastMsg = 0;
  let lastFind = 0;

  socket.on('find', () => {
    const now = Date.now();
    if (now - lastFind < 500) return;
    lastFind = now;
    findPartner(socket);
  });

  socket.on('message', (text, ack) => {
    const reply = typeof ack === 'function' ? ack : () => {};
    const pid = partners.get(socket.id);
    if (!pid || typeof text !== 'string') return reply({ ok: false });
    const now = Date.now();
    if (now - lastMsg < 400) return reply({ ok: false });
    lastMsg = now;
    const clean = text.trim().slice(0, 500);
    if (!clean) return reply({ ok: false });

    const reason = checkMessage(clean);
    if (reason) {
      const count = (strikes.get(deviceId) || 0) + 1;
      console.log(new Date().toISOString(), 'RULE BREAK:', reason, deviceId.slice(0, 8), count + '/' + MAX_STRIKES);
      if (count >= MAX_STRIKES) {
        strikes.delete(deviceId);
        bans.set(deviceId, Date.now() + BAN_MS);
        leaveChat(socket);
        socket.emit('banned', 'বারবার নিয়ম ভাঙার জন্য আপনাকে ২৪ ঘণ্টার জন্য ব্যান করা হয়েছে।');
        reply({ ok: false });
        setTimeout(() => socket.disconnect(true), 500);
        return;
      }
      strikes.set(deviceId, count);
      return reply({
        ok: false,
        warning: WARN[reason] + ' সতর্কতা ' + bn(count) + '/' + bn(MAX_STRIKES) + '। আবার করলে ২৪ ঘণ্টার জন্য ব্যান করা হবে।',
      });
    }

    io.to(pid).emit('message', clean);
    reply({ ok: true });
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
