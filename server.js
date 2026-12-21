const express = require('express');
const http = require('http');
const { Server } = require('socket.io');

const app = express();
const server = http.createServer(app);
const io = new Server(server, { maxHttpBufferSize: 4000 });

app.use(express.static(__dirname + '/public'));

const waiting = [];          // sockets waiting for a partner
const partners = new Map();  // socket id -> partner id
const devices = new Map();   // socket id -> deviceId
const blocked = new Map();   // deviceId -> Set of deviceIds they blocked
let seq = 0;

// ---------- Rules ----------
const MAX_STRIKES = 3;
const BAN_MS = 24 * 60 * 60 * 1000; // 24 hours
const strikes = new Map();  // deviceId -> warning count
const bans = new Map();     // deviceId -> ban end time

const BN_DIGITS = '০১২৩৪৫৬৭৮৯';
function normalize(text) {
  return text.toLowerCase().replace(/[\u200b-\u200d\u2060\ufeff]/g, '').replace(/[০-৯]/g, (d) => String(BN_DIGITS.indexOf(d)));
}
const PHONE_RE = /(?:\d[\s.\-_()]*){8,}/;
const LINK_RE = /(https?:\/\/|www\.|[a-z0-9-]+\.(?:com|net|org|io|me|co|bd|ly|gg|tv|app|link|xyz|info)\b|[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}|(?:^|\s)@[a-z0-9_.]{3,})/;
const SOCIAL_EN = /\b(?:facebook|fb|messenger|insta|instagram|whatsapp|whatsap|telegram|snapchat|snap|tiktok|imo|discord|youtube|twitter|linkedin|skype|viber|wechat|gmail|email|e-mail|inbox|dm)\b/;
const SOCIAL_BN = /ফেসবুক|ফেইসবুক|মেসেঞ্জার|ইনস্টা|ইন্সটা|হোয়াটসঅ্যাপ|হোয়াটসএপ|টেলিগ্রাম|স্ন্যাপচ্যাট|টিকটক|ডিসকর্ড|ইউটিউব|(?<![\u0980-\u09FF])ইমো(?:তে|র)?(?![\u0980-\u09FF])/;
const ASK_EN = /\b(?:num|number|nmbr|nambar|nombor|contact|phone|mobile|cell|id)(?:\s+(?:ta|ti))?\s+(?:den|dao|dew|de|dibi|dibe|diba|dite|chai|lagbe|plz|pls|please|bolo|pathao)\b|\b(?:your|ur)\s+(?:num|number|nmbr|id|contact|phone|mobile)\b/;
const CONTACT_BN = /নাম্বার|নম্বর|নাম্বর|আইডি|কন্টাক্ট|ইনবক্স|জিমেইল|ইমেইল/;
const MONEY_EN = /\b(?:taka|tk|bdt|bkash|bikash|nagad|rocket|upay|payment|lenden|transaction|recharge|loan|money|dollar|usd|paypal|cashout)\b|cash\s?out|send\s+money|৳/;
const MONEY_BN = /টাকা|বিকাশ|নগদ|লেনদেন|ট্রানজেকশন|পেমেন্ট|রিচার্জ|ডলার/;
const BAD_EN = /\b(?:fuck(?:er|ing|ed)?|shit|bitch|bastard|asshole|pussy|slut|whore|cunt|dick|motherfucker)\b/;
const BAD_BANGLISH = /\b(?:magi|magir|maagi|khanki|khankir|khankirpola|chudi|chudbo|chudna|chudiye|chuda|chod|chodna|chodbo|bhoda|haramjada|haramzada|harami|bokachoda|bokachuda|gandu|madarchod|bhosdi|kutta|kuttar|kuttarbaccha|shuor|shuorer|beshya|bessha)\b/;
const BAD_BN = /মাগি|মাগী|খানকি|খানকী|চোদ(?!্)|চুদ|হারামি|হারামজাদা|বোকাচোদা|গান্ডু|গাণ্ডু|কুত্তা|শুয়োর|শুওর|বেশ্যা|মাদারচোদ|ভোদা|গাঁড়/;

function checkMessage(text) {
  const t = normalize(text);
  if (PHONE_RE.test(t)) return 'phone';
  if (LINK_RE.test(t) || SOCIAL_EN.test(t) || SOCIAL_BN.test(t) || ASK_EN.test(t) || CONTACT_BN.test(t)) return 'link';
  if (MONEY_EN.test(t) || MONEY_BN.test(t)) return 'money';
  if (BAD_EN.test(t) || BAD_BANGLISH.test(t) || BAD_BN.test(t)) return 'badword';
  return null;
}
const WARN = {
  phone: 'Sharing or asking for phone numbers is not allowed.',
  link: 'Sharing or asking for social media, contact details or links is not allowed.',
  money: 'Talking about money, payments or transactions is not allowed.',
  badword: 'Abusive or bad language is not allowed.',
};
// ---------------------------

function block(sa, sb) {
  const a = devices.get(sa);
  const b = devices.get(sb);
  if (!a || !b) return;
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
  const me = devices.get(socket.id);
  const mine = blocked.get(me) || new Set();
  const idx = waiting.findIndex((id) => {
    const other = io.sockets.sockets.get(id);
    const od = devices.get(id);
    const theirs = blocked.get(od) || new Set();
    return other && id !== socket.id && !mine.has(od) && !theirs.has(me);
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
    socket.emit('banned', 'You are banned. Please try again in about ' + hours + (hours === 1 ? ' hour.' : ' hours.'));
    socket.on('disconnect', () => io.emit('online', io.engine.clientsCount));
    setTimeout(() => socket.disconnect(true), 500);
    return;
  }
  if (until) bans.delete(deviceId);

  devices.set(socket.id, deviceId);
  io.emit('online', io.engine.clientsCount);
  let lastMsg = 0;
  let lastFind = 0;
  const digitLog = [];

  // Catches a number split across several messages (e.g. "01971" then "336287")
  function splitNumber(t) {
    const whole = /^[\d\s.\-_()+]+$/.test(t);
    const n = (t.match(/\d(?:[\s.\-_()]*\d)*/g) || [])
      .map((r) => r.replace(/\D/g, ''))
      .filter((r) => r.length >= 3 || whole)
      .join('').length;
    if (!n) return false;
    const now = Date.now();
    digitLog.push({ t: now, n });
    while (digitLog.length > 6 || (digitLog.length && now - digitLog[0].t > 180000)) digitLog.shift();
    return digitLog.reduce((s, x) => s + x.n, 0) >= 9;
  }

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
    const clean = text.trim().slice(0, 150);
    if (!clean) return reply({ ok: false });

    let reason = checkMessage(clean);
    if (!reason && splitNumber(normalize(clean))) reason = 'phone';
    if (reason) {
      digitLog.length = 0;
      const count = (strikes.get(deviceId) || 0) + 1;
      console.log(new Date().toISOString(), 'RULE BREAK:', reason, deviceId.slice(0, 8), count + '/' + MAX_STRIKES);
      if (count >= MAX_STRIKES) {
        strikes.delete(deviceId);
        bans.set(deviceId, Date.now() + BAN_MS);
        leaveChat(socket);
        socket.emit('banned', 'You have been banned for 24 hours for repeatedly breaking the rules.');
        reply({ ok: false });
        setTimeout(() => socket.disconnect(true), 500);
        return;
      }
      strikes.set(deviceId, count);
      return reply({
        ok: false,
        warning: WARN[reason] + ' Warning ' + count + '/' + MAX_STRIKES + '. If you do it again you will be banned for 24 hours.',
      });
    }

    const id = String(++seq);
    io.to(pid).emit('message', { id, text: clean });
    reply({ ok: true, id });
  });

  socket.on('status', (d) => {
    const pid = partners.get(socket.id);
    if (pid && d && typeof d.id === 'string' && (d.state === 'delivered' || d.state === 'seen')) {
      io.to(pid).emit('status', { id: d.id.slice(0, 12), state: d.state });
    }
  });

  socket.on('typing', () => {
    const pid = partners.get(socket.id);
    if (pid) io.to(pid).emit('typing');
  });

  socket.on('leave', () => leaveChat(socket));

  socket.on('block', () => {
    const pid = partners.get(socket.id);
    if (pid) block(socket.id, pid);
    leaveChat(socket);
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
    devices.delete(socket.id);
    io.emit('online', io.engine.clientsCount);
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log('Server running on port ' + PORT));
