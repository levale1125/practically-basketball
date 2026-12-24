import express from 'express';
import http from 'http';
import path from 'path';
import crypto from 'crypto';
import { fileURLToPath } from 'url';
import { WebSocketServer } from 'ws';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const app = express();
const PORT = Number(process.env.PORT) || 3000;
const HOST = '0.0.0.0';

app.set('trust proxy', 1);
app.use(express.json({ limit: '32kb' }));

app.use((req, res, next) => {
  const blocked = ['/server.js', '/package.json', '/package-lock.json', '/metadata.json', '/vercel.json'];
  if (blocked.includes(req.path) || req.path.startsWith('/node_modules')) {
    return res.status(404).end();
  }
  next();
});

app.use(express.static(__dirname));

app.get('/', (_req, res) => {
  res.sendFile(path.join(__dirname, 'index.html'));
});

// ==========================================
// UNIFIED REAL-TIME MULTIPLAYER ENGINE
// Supports BOTH Same-Origin WebSocket (/ws) AND School-Wi-Fi-Safe HTTPS Long-Polling (/api/rt/*)
// Covers: Parties, 1v1 Online (Queue & Private Rooms), 2v2 Online (4P Queue & Rooms), 2v2 Co-op vs AI
// ==========================================
const clients = new Map();   // clientId -> ClientRecord
const parties = new Map();   // partyCode -> { code, leaderId, members: [clientId, ...] }
const rooms1v1 = new Map();  // roomCode -> { code, hostId, guestId, started }
const queue1v1 = [];         // [clientId, ...]
const rooms2v2 = new Map();  // roomCode -> { code, hostId, started, mode, slots: { b1, b2, r1, r2 } }
const queue2v2 = [];         // [{ id, partyCode, memberIds: [clientId, ...], joinedAt }]

const SLOT_ORDER = ['b1', 'b2', 'r1', 'r2'];
const MAX_OUTBOX = 140;
const HTTP_POLL_TIMEOUT_MS = 6000;
const HTTP_IDLE_SWEEP_MS = 24000;

function makeCode(prefix) {
  const chars = '23456789ABCDEFGHJKLMNPQRSTUVWXYZ';
  let out = prefix;
  for (let i = 0; i < 4; i++) {
    out += chars[Math.floor(Math.random() * chars.length)];
  }
  return out;
}

function sanitizeClientId(raw) {
  const clean = String(raw || '').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 32);
  return clean || `rt_${crypto.randomBytes(5).toString('hex')}`;
}

function sanitizeProfile(raw, fallbackId) {
  const p = raw && typeof raw === 'object' ? raw : {};
  const skin = (p.mascotSkin === 'santa' || p.mascotSkin === 'elf') ? p.mascotSkin : 'none';
  return {
    clientId: sanitizeClientId(p.clientId || fallbackId),
    username: String(p.username || 'Player').replace(/[^a-zA-Z0-9 _-]/g, '').trim().slice(0, 16) || 'Player',
    playerId: String(p.playerId || '').replace(/[^a-zA-Z0-9#_-]/g, '').slice(0, 20),
    heightIn: Math.max(68, Math.min(86, Number(p.heightIn) || 76)),
    jerseyColor: typeof p.jerseyColor === 'string' && /^#[0-9a-fA-F]{6}$/.test(p.jerseyColor) ? p.jerseyColor : '#2563eb',
    shortsColor: typeof p.shortsColor === 'string' && /^#[0-9a-fA-F]{6}$/.test(p.shortsColor) ? p.shortsColor : '#1e3a8a',
    mascotSkin: skin
  };
}

// High-frequency volatile packet types that can be coalesced in HTTP polling outboxes
function getCoalesceKey(obj) {
  if (!obj || typeof obj !== 'object') return null;
  if (obj.type === 'match1v1:msg' && obj.payload && (obj.payload.type === 'state' || obj.payload.type === 'ball_sync')) {
    return `1v1:${obj.payload.type}`;
  }
  if (obj.type === 'match2v2:msg' && obj.payload) {
    const pt = obj.payload.type;
    if (pt === 'slot_state') return `2v2:slot:${obj.payload.slot || ''}`;
    if (pt === 'ai_sync' || pt === 'ball2v2') return `2v2:${pt}`;
  }
  return null;
}

function flushHttpWaiter(client) {
  if (!client || !client.pollWaiter || client.outbox.length === 0) return;
  const waiter = client.pollWaiter;
  client.pollWaiter = null;
  clearTimeout(waiter.timer);
  const batch = client.outbox.splice(0, client.outbox.length);
  try {
    waiter.res.json({ ok: true, messages: batch });
  } catch (_err) {}
}

function sendToClient(client, obj) {
  if (!client || !obj) return;
  if (client.transport === 'ws') {
    if (!client.ws || client.ws.readyState !== 1) return;
    try {
      client.ws.send(JSON.stringify(obj));
    } catch (_err) {}
    return;
  }

  // Same-origin HTTPS long-poll delivery
  const cKey = getCoalesceKey(obj);
  if (cKey && client.outbox.length > 0) {
    for (let i = client.outbox.length - 1; i >= 0; i--) {
      if (getCoalesceKey(client.outbox[i]) === cKey) {
        client.outbox[i] = obj;
        flushHttpWaiter(client);
        return;
      }
    }
  }
  if (client.outbox.length >= MAX_OUTBOX) {
    client.outbox.shift();
  }
  client.outbox.push(obj);
  flushHttpWaiter(client);
}

// ==========================================
// PARTY HELPERS
// ==========================================
function serializeParty(party) {
  if (!party) return null;
  return {
    code: party.code,
    leaderId: party.leaderId,
    members: party.members
      .map((id) => clients.get(id))
      .filter(Boolean)
      .map((c) => ({ ...c.profile, isLeader: c.clientId === party.leaderId }))
  };
}

function broadcastParty(party) {
  if (!party) return;
  const payload = { type: 'party:update', party: serializeParty(party) };
  for (const id of party.members) {
    const c = clients.get(id);
    if (c) sendToClient(c, payload);
  }
}

function leaveParty(client) {
  if (!client || !client.partyCode) return;
  const party = parties.get(client.partyCode);
  client.partyCode = null;
  if (!party) {
    sendToClient(client, { type: 'party:update', party: null });
    return;
  }
  removeFromQueue2v2ByClient(client.clientId);
  party.members = party.members.filter((id) => id !== client.clientId);
  sendToClient(client, { type: 'party:update', party: null });

  if (party.members.length === 0) {
    parties.delete(party.code);
  } else {
    if (party.leaderId === client.clientId) {
      party.leaderId = party.members[0];
    }
    broadcastParty(party);
  }
}

// ==========================================
// 1v1 ONLINE HELPERS (QUEUE + PRIVATE ROOMS)
// ==========================================
function removeFromQueue1v1(clientId) {
  const idx = queue1v1.indexOf(clientId);
  if (idx === -1) return false;
  queue1v1.splice(idx, 1);
  const c = clients.get(clientId);
  if (c) {
    c.inQueue1v1 = false;
    sendToClient(c, { type: 'queue1v1:left' });
  }
  return true;
}

function tryMatchmake1v1() {
  for (let i = queue1v1.length - 1; i >= 0; i--) {
    if (!clients.has(queue1v1[i])) queue1v1.splice(i, 1);
  }
  while (queue1v1.length >= 2) {
    const hostId = queue1v1.shift();
    const guestId = queue1v1.shift();
    const host = clients.get(hostId);
    const guest = clients.get(guestId);
    if (!host || !guest) {
      if (host) queue1v1.unshift(hostId);
      if (guest) queue1v1.unshift(guestId);
      break;
    }

    if (host.room1v1Code) leaveRoom1v1(host, false);
    if (guest.room1v1Code) leaveRoom1v1(guest, false);
    if (host.roomCode) leaveRoom2v2(host, true);
    if (guest.roomCode) leaveRoom2v2(guest, true);
    host.inQueue1v1 = false;
    guest.inQueue1v1 = false;

    let code = makeCode('S');
    while (rooms1v1.has(code)) code = makeCode('S');

    const room = { code, hostId: host.clientId, guestId: guest.clientId, started: true };
    rooms1v1.set(code, room);
    host.room1v1Code = code;
    guest.room1v1Code = code;

    sendToClient(host, {
      type: 'match1v1:start',
      roomCode: code,
      isHost: true,
      opponent: guest.profile
    });
    sendToClient(guest, {
      type: 'match1v1:start',
      roomCode: code,
      isHost: false,
      opponent: host.profile
    });
  }
}

function leaveRoom1v1(client, notifyPeer = true) {
  if (!client || !client.room1v1Code) return;
  const code = client.room1v1Code;
  client.room1v1Code = null;
  const room = rooms1v1.get(code);
  if (!room) return;

  const peerId = room.hostId === client.clientId ? room.guestId : room.hostId;
  const peer = peerId ? clients.get(peerId) : null;
  rooms1v1.delete(code);

  if (peer) {
    if (peer.room1v1Code === code) peer.room1v1Code = null;
    if (notifyPeer && room.started) {
      sendToClient(peer, {
        type: 'match1v1:peer_left',
        leftUsername: client.profile.username
      });
    }
  }
}

// ==========================================
// 2v2 ONLINE HELPERS (QUEUE + PRIVATE ROOMS + CO-OP)
// ==========================================
function serializeRoom2v2(room) {
  if (!room) return null;
  const slotsOut = {};
  for (const s of SLOT_ORDER) {
    const entry = room.slots[s];
    if (!entry) {
      slotsOut[s] = null;
    } else if (entry.isAi) {
      slotsOut[s] = { isAi: true, ...entry.profile };
    } else {
      const c = clients.get(entry.clientId);
      slotsOut[s] = c
        ? { isAi: false, ...c.profile }
        : { isAi: false, ...entry.profile };
    }
  }
  return {
    code: room.code,
    hostId: room.hostId,
    started: room.started,
    mode: room.mode,
    slots: slotsOut
  };
}

function getRoom2v2ClientIds(room) {
  if (!room) return [];
  const ids = [];
  for (const s of SLOT_ORDER) {
    const e = room.slots[s];
    if (e && !e.isAi && e.clientId) ids.push(e.clientId);
  }
  return ids;
}

function broadcastRoom2v2(room, obj, excludeClientId = null) {
  if (!room) return;
  const ids = getRoom2v2ClientIds(room);
  for (const id of ids) {
    if (excludeClientId && id === excludeClientId) continue;
    const c = clients.get(id);
    if (c) sendToClient(c, obj);
  }
}

function broadcastQueue2v2Status() {
  let totalQueued = 0;
  for (const entry of queue2v2) {
    totalQueued += entry.memberIds.length;
  }
  for (const entry of queue2v2) {
    for (const id of entry.memberIds) {
      const c = clients.get(id);
      if (c) {
        sendToClient(c, {
          type: 'queue2v2:status',
          queuedCount: Math.min(4, totalQueued),
          totalOnlineQueue: totalQueued,
          needed: 4
        });
      }
    }
  }
}

function removeFromQueue2v2ByClient(clientId) {
  const idx = queue2v2.findIndex((entry) => entry.memberIds.includes(clientId));
  if (idx === -1) return false;
  const [removed] = queue2v2.splice(idx, 1);
  for (const id of removed.memberIds) {
    const c = clients.get(id);
    if (c) {
      c.queueGroupId = null;
      sendToClient(c, { type: 'queue2v2:left' });
    }
  }
  broadcastQueue2v2Status();
  return true;
}

function tryMatchmake2v2() {
  for (let i = queue2v2.length - 1; i >= 0; i--) {
    const entry = queue2v2[i];
    entry.memberIds = entry.memberIds.filter((id) => clients.has(id));
    if (entry.memberIds.length === 0) queue2v2.splice(i, 1);
  }

  let matched = true;
  while (matched) {
    matched = false;
    const duos = queue2v2.filter((e) => e.memberIds.length === 2);
    const solos = queue2v2.filter((e) => e.memberIds.length === 1);

    let blueIds = null;
    let redIds = null;
    let usedGroups = [];

    if (duos.length >= 2) {
      blueIds = [...duos[0].memberIds];
      redIds = [...duos[1].memberIds];
      usedGroups = [duos[0], duos[1]];
    } else if (duos.length >= 1 && solos.length >= 2) {
      blueIds = [...duos[0].memberIds];
      redIds = [solos[0].memberIds[0], solos[1].memberIds[0]];
      usedGroups = [duos[0], solos[0], solos[1]];
    } else if (solos.length >= 4) {
      blueIds = [solos[0].memberIds[0], solos[1].memberIds[0]];
      redIds = [solos[2].memberIds[0], solos[3].memberIds[0]];
      usedGroups = [solos[0], solos[1], solos[2], solos[3]];
    }

    if (blueIds && redIds) {
      matched = true;
      for (const g of usedGroups) {
        const gIdx = queue2v2.indexOf(g);
        if (gIdx !== -1) queue2v2.splice(gIdx, 1);
      }

      let code = makeCode('Q');
      while (rooms2v2.has(code)) code = makeCode('Q');
      const allIds = [...blueIds, ...redIds];
      const hostId = blueIds[0];
      const room = {
        code,
        hostId,
        started: true,
        mode: 'online_4p',
        slots: {
          b1: { isAi: false, clientId: blueIds[0], profile: clients.get(blueIds[0])?.profile },
          b2: { isAi: false, clientId: blueIds[1], profile: clients.get(blueIds[1])?.profile },
          r1: { isAi: false, clientId: redIds[0], profile: clients.get(redIds[0])?.profile },
          r2: { isAi: false, clientId: redIds[1], profile: clients.get(redIds[1])?.profile }
        }
      };
      rooms2v2.set(code, room);

      for (const id of allIds) {
        const c = clients.get(id);
        if (c) {
          if (c.room1v1Code) leaveRoom1v1(c, true);
          if (c.roomCode) leaveRoom2v2(c);
          c.queueGroupId = null;
          c.roomCode = code;
        }
      }

      const serialized = serializeRoom2v2(room);
      for (const slot of SLOT_ORDER) {
        const entry = room.slots[slot];
        const c = clients.get(entry.clientId);
        if (c) {
          sendToClient(c, {
            type: 'match2v2:start',
            room: serialized,
            mySlot: slot,
            networkMode: 'online_4p'
          });
        }
      }
    }
  }

  broadcastQueue2v2Status();
}

function leaveRoom2v2(client, notifyPeers = true) {
  if (!client || !client.roomCode) return;
  const room = rooms2v2.get(client.roomCode);
  client.roomCode = null;
  if (!room) return;

  let leftSlot = null;
  for (const s of SLOT_ORDER) {
    if (room.slots[s] && !room.slots[s].isAi && room.slots[s].clientId === client.clientId) {
      leftSlot = s;
      if (room.started) {
        room.slots[s] = {
          isAi: true,
          profile: {
            username: `${room.slots[s].profile?.username || 'Player'} (AI)`,
            heightIn: room.slots[s].profile?.heightIn || 78,
            jerseyColor: s.startsWith('b') ? '#0ea5e9' : '#dc2626',
            shortsColor: s.startsWith('b') ? '#0c4a6e' : '#7f1d1d'
          }
        };
      } else {
        room.slots[s] = null;
      }
    }
  }

  const remainingIds = getRoom2v2ClientIds(room);
  if (remainingIds.length === 0) {
    rooms2v2.delete(room.code);
    return;
  }

  if (room.hostId === client.clientId) {
    room.hostId = remainingIds[0];
  }

  if (notifyPeers) {
    broadcastRoom2v2(room, {
      type: room.started ? 'match2v2:peer_left' : 'room2v2:update',
      leftSlot,
      leftUsername: client.profile.username,
      newHostId: room.hostId,
      room: serializeRoom2v2(room)
    });
  }
}

function cleanupClient(client) {
  if (!client) return;
  if (client.pollWaiter) {
    clearTimeout(client.pollWaiter.timer);
    try { client.pollWaiter.res.json({ ok: true, messages: [] }); } catch (_err) {}
    client.pollWaiter = null;
  }
  removeFromQueue1v1(client.clientId);
  removeFromQueue2v2ByClient(client.clientId);
  leaveRoom1v1(client, true);
  leaveRoom2v2(client, true);
  leaveParty(client);
  if (clients.get(client.clientId) === client) {
    clients.delete(client.clientId);
  }
}

// ==========================================
// UNIFIED MESSAGE HANDLER (WS & HTTPS POLL)
// ==========================================
function handleClientMessage(currentClient, msg) {
  if (!currentClient || !msg || typeof msg.type !== 'string') return;
  currentClient.lastSeen = Date.now();

  if (msg.type === 'ping') {
    sendToClient(currentClient, { type: 'pong', ts: Date.now() });
    return;
  }

  if (msg.type === 'profile:update') {
    currentClient.profile = sanitizeProfile(msg.profile, currentClient.clientId);
    if (currentClient.partyCode) {
      const party = parties.get(currentClient.partyCode);
      if (party) broadcastParty(party);
    }
    if (currentClient.roomCode) {
      const room = rooms2v2.get(currentClient.roomCode);
      if (room && !room.started) {
        broadcastRoom2v2(room, { type: 'room2v2:update', room: serializeRoom2v2(room) });
      }
    }
    return;
  }

  // --- 1v1 ONLINE HANDLERS ---
  if (msg.type === 'queue1v1:join') {
    removeFromQueue2v2ByClient(currentClient.clientId);
    if (currentClient.room1v1Code) leaveRoom1v1(currentClient, false);
    if (!queue1v1.includes(currentClient.clientId)) {
      queue1v1.push(currentClient.clientId);
    }
    currentClient.inQueue1v1 = true;
    sendToClient(currentClient, { type: 'queue1v1:joined', queuedCount: queue1v1.length });
    tryMatchmake1v1();
    return;
  }

  if (msg.type === 'queue1v1:leave') {
    removeFromQueue1v1(currentClient.clientId);
    return;
  }

  if (msg.type === 'room1v1:create') {
    removeFromQueue1v1(currentClient.clientId);
    removeFromQueue2v2ByClient(currentClient.clientId);
    if (currentClient.room1v1Code) leaveRoom1v1(currentClient, false);
    let code = makeCode('S');
    while (rooms1v1.has(code)) code = makeCode('S');
    const room = { code, hostId: currentClient.clientId, guestId: null, started: false };
    rooms1v1.set(code, room);
    currentClient.room1v1Code = code;
    sendToClient(currentClient, { type: 'room1v1:created', roomCode: code });
    return;
  }

  if (msg.type === 'room1v1:join') {
    let code = String(msg.code || '').toUpperCase().replace(/[^A-Z0-9]/g, '').trim();
    if (/^[0-9A-Z]{4}$/.test(code)) code = 'S' + code;
    const room = rooms1v1.get(code);
    if (!room) {
      sendToClient(currentClient, { type: 'room1v1:error', message: `Room ${code} not found. Check the code and make sure the host created it.` });
      return;
    }
    if (room.started || room.guestId) {
      sendToClient(currentClient, { type: 'room1v1:error', message: `Room ${code} is already full.` });
      return;
    }
    if (room.hostId === currentClient.clientId) {
      sendToClient(currentClient, { type: 'room1v1:error', message: 'You are already hosting this room.' });
      return;
    }
    const host = clients.get(room.hostId);
    if (!host) {
      rooms1v1.delete(code);
      sendToClient(currentClient, { type: 'room1v1:error', message: `Host left Room ${code}.` });
      return;
    }

    removeFromQueue1v1(currentClient.clientId);
    if (currentClient.room1v1Code) leaveRoom1v1(currentClient, false);
    if (currentClient.roomCode) leaveRoom2v2(currentClient, true);
    if (host.roomCode) leaveRoom2v2(host, true);

    room.guestId = currentClient.clientId;
    room.started = true;
    currentClient.room1v1Code = code;

    sendToClient(host, {
      type: 'match1v1:start',
      roomCode: code,
      isHost: true,
      opponent: currentClient.profile
    });
    sendToClient(currentClient, {
      type: 'match1v1:start',
      roomCode: code,
      isHost: false,
      opponent: host.profile
    });
    return;
  }

  if (msg.type === 'room1v1:leave' || msg.type === 'match1v1:leave') {
    leaveRoom1v1(currentClient, true);
    return;
  }

  if (msg.type === 'match1v1:msg') {
    const room = currentClient.room1v1Code ? rooms1v1.get(currentClient.room1v1Code) : null;
    if (!room) return;
    const peerId = room.hostId === currentClient.clientId ? room.guestId : room.hostId;
    const peer = peerId ? clients.get(peerId) : null;
    if (peer) {
      sendToClient(peer, {
        type: 'match1v1:msg',
        fromClientId: currentClient.clientId,
        payload: msg.payload
      });
    }
    return;
  }

  // --- PARTY HANDLERS ---
  if (msg.type === 'party:create') {
    if (currentClient.partyCode) leaveParty(currentClient);
    let code = makeCode('P');
    while (parties.has(code)) code = makeCode('P');
    const party = { code, leaderId: currentClient.clientId, members: [currentClient.clientId] };
    parties.set(code, party);
    currentClient.partyCode = code;
    broadcastParty(party);
    return;
  }

  if (msg.type === 'party:join') {
    const code = String(msg.code || '').toUpperCase().replace(/[^A-Z0-9]/g, '').trim();
    const party = parties.get(code);
    if (!party) {
      sendToClient(currentClient, { type: 'party:error', message: `Party ${code} not found.` });
      return;
    }
    if (party.members.includes(currentClient.clientId)) {
      broadcastParty(party);
      return;
    }
    if (party.members.length >= 2) {
      sendToClient(currentClient, { type: 'party:error', message: `Party ${code} is already full (2/2).` });
      return;
    }
    if (currentClient.partyCode) leaveParty(currentClient);
    party.members.push(currentClient.clientId);
    currentClient.partyCode = code;
    broadcastParty(party);
    return;
  }

  if (msg.type === 'party:leave') {
    leaveParty(currentClient);
    return;
  }

  if (msg.type === 'party:launch_coop') {
    const party = currentClient.partyCode ? parties.get(currentClient.partyCode) : null;
    if (!party || party.leaderId !== currentClient.clientId) {
      sendToClient(currentClient, { type: 'party:error', message: 'Only the Party Leader can start a Party Co-op match.' });
      return;
    }
    if (party.members.length < 2) {
      sendToClient(currentClient, { type: 'party:error', message: 'Invite a friend to your party first, or play Solo vs AI.' });
      return;
    }
    const p1 = clients.get(party.members[0]);
    const p2 = clients.get(party.members[1]);
    if (!p1 || !p2) return;

    removeFromQueue1v1(p1.clientId);
    removeFromQueue1v1(p2.clientId);
    removeFromQueue2v2ByClient(p1.clientId);
    if (p1.room1v1Code) leaveRoom1v1(p1, true);
    if (p2.room1v1Code) leaveRoom1v1(p2, true);
    if (p1.roomCode) leaveRoom2v2(p1);
    if (p2.roomCode) leaveRoom2v2(p2);

    let code = makeCode('C');
    while (rooms2v2.has(code)) code = makeCode('C');
    const oppDuoKey = typeof msg.oppDuoKey === 'string' ? msg.oppDuoKey.slice(0, 16) : 'pro';
    const aiDifficulty = typeof msg.aiDifficulty === 'string' ? msg.aiDifficulty.slice(0, 16) : 'allstar';
    const room = {
      code,
      hostId: p1.clientId,
      started: true,
      mode: 'coop_ai',
      oppDuoKey,
      aiDifficulty,
      slots: {
        b1: { isAi: false, clientId: p1.clientId, profile: p1.profile },
        b2: { isAi: false, clientId: p2.clientId, profile: p2.profile },
        r1: { isAi: true, profile: { username: 'AI Red 1', heightIn: 80, jerseyColor: '#dc2626', shortsColor: '#7f1d1d' } },
        r2: { isAi: true, profile: { username: 'AI Red 2', heightIn: 82, jerseyColor: '#b91c1c', shortsColor: '#450a0a' } }
      }
    };
    rooms2v2.set(code, room);
    p1.roomCode = code;
    p2.roomCode = code;

    const serialized = serializeRoom2v2(room);
    sendToClient(p1, {
      type: 'match2v2:start',
      room: serialized,
      mySlot: 'b1',
      networkMode: 'coop_ai',
      oppDuoKey,
      aiDifficulty
    });
    sendToClient(p2, {
      type: 'match2v2:start',
      room: serialized,
      mySlot: 'b2',
      networkMode: 'coop_ai',
      oppDuoKey,
      aiDifficulty
    });
    return;
  }

  // --- 2v2 ONLINE MATCHMAKING QUEUE (4 REAL PLAYERS) ---
  if (msg.type === 'queue2v2:join') {
    removeFromQueue1v1(currentClient.clientId);
    removeFromQueue2v2ByClient(currentClient.clientId);
    let memberIds = [currentClient.clientId];
    if (currentClient.partyCode) {
      const party = parties.get(currentClient.partyCode);
      if (party) {
        if (party.leaderId !== currentClient.clientId) {
          sendToClient(currentClient, { type: 'queue2v2:error', message: 'Only the Party Leader can start matchmaking.' });
          return;
        }
        memberIds = [...party.members].filter((id) => clients.has(id));
      }
    }
    const groupId = `qg_${Date.now()}_${Math.random().toString(36).slice(2, 6)}`;
    for (const id of memberIds) {
      const c = clients.get(id);
      if (c) {
        removeFromQueue1v1(id);
        removeFromQueue2v2ByClient(id);
        c.queueGroupId = groupId;
        sendToClient(c, { type: 'queue2v2:joined', partySize: memberIds.length });
      }
    }
    queue2v2.push({ id: groupId, partyCode: currentClient.partyCode, memberIds, joinedAt: Date.now() });
    tryMatchmake2v2();
    return;
  }

  if (msg.type === 'queue2v2:leave') {
    removeFromQueue2v2ByClient(currentClient.clientId);
    return;
  }

  // --- 2v2 PRIVATE ROOMS (UP TO 4 REAL PLAYERS) ---
  if (msg.type === 'room2v2:create') {
    removeFromQueue1v1(currentClient.clientId);
    removeFromQueue2v2ByClient(currentClient.clientId);
    if (currentClient.roomCode) leaveRoom2v2(currentClient);
    let code = makeCode('M');
    while (rooms2v2.has(code)) code = makeCode('M');
    const room = {
      code,
      hostId: currentClient.clientId,
      started: false,
      mode: 'online_4p',
      slots: {
        b1: { isAi: false, clientId: currentClient.clientId, profile: currentClient.profile },
        b2: null,
        r1: null,
        r2: null
      }
    };
    currentClient.roomCode = code;

    if (currentClient.partyCode) {
      const party = parties.get(currentClient.partyCode);
      if (party) {
        const partnerId = party.members.find((id) => id !== currentClient.clientId);
        const partner = partnerId ? clients.get(partnerId) : null;
        if (partner) {
          if (partner.roomCode) leaveRoom2v2(partner);
          partner.roomCode = code;
          room.slots.b2 = { isAi: false, clientId: partner.clientId, profile: partner.profile };
        }
      }
    }

    rooms2v2.set(code, room);
    broadcastRoom2v2(room, { type: 'room2v2:update', room: serializeRoom2v2(room) });
    return;
  }

  if (msg.type === 'room2v2:join') {
    const code = String(msg.code || '').toUpperCase().replace(/[^A-Z0-9]/g, '').trim();
    const room = rooms2v2.get(code);
    if (!room) {
      sendToClient(currentClient, { type: 'room2v2:error', message: `2v2 Room ${code} not found.` });
      return;
    }
    if (room.started) {
      sendToClient(currentClient, { type: 'room2v2:error', message: `Room ${code} already tipped off.` });
      return;
    }
    const joinIds = [currentClient.clientId];
    if (currentClient.partyCode) {
      const party = parties.get(currentClient.partyCode);
      if (party && party.leaderId === currentClient.clientId) {
        const partnerId = party.members.find((id) => id !== currentClient.clientId);
        if (partnerId && clients.has(partnerId)) joinIds.push(partnerId);
      }
    }

    const openSlots = SLOT_ORDER.filter((s) => !room.slots[s]);
    if (openSlots.length < joinIds.length) {
      sendToClient(currentClient, { type: 'room2v2:error', message: `Not enough open spots in Room ${code}.` });
      return;
    }

    let targetSlots = openSlots.slice(0, joinIds.length);
    if (joinIds.length === 2 && !room.slots.r1 && !room.slots.r2) {
      targetSlots = ['r1', 'r2'];
    } else if (joinIds.length === 2 && !room.slots.b1 && !room.slots.b2) {
      targetSlots = ['b1', 'b2'];
    }

    for (let i = 0; i < joinIds.length; i++) {
      const c = clients.get(joinIds[i]);
      if (!c) continue;
      removeFromQueue1v1(c.clientId);
      removeFromQueue2v2ByClient(c.clientId);
      if (c.roomCode) leaveRoom2v2(c);
      c.roomCode = code;
      room.slots[targetSlots[i]] = { isAi: false, clientId: c.clientId, profile: c.profile };
    }

    broadcastRoom2v2(room, { type: 'room2v2:update', room: serializeRoom2v2(room) });
    return;
  }

  if (msg.type === 'room2v2:leave') {
    leaveRoom2v2(currentClient);
    sendToClient(currentClient, { type: 'room2v2:update', room: null });
    return;
  }

  if (msg.type === 'room2v2:switch_slot') {
    const room = currentClient.roomCode ? rooms2v2.get(currentClient.roomCode) : null;
    const targetSlot = msg.slot;
    if (!room || room.started || !SLOT_ORDER.includes(targetSlot) || room.slots[targetSlot]) return;
    let oldSlot = null;
    for (const s of SLOT_ORDER) {
      if (room.slots[s] && !room.slots[s].isAi && room.slots[s].clientId === currentClient.clientId) {
        oldSlot = s;
      }
    }
    if (!oldSlot) return;
    room.slots[targetSlot] = room.slots[oldSlot];
    room.slots[oldSlot] = null;
    broadcastRoom2v2(room, { type: 'room2v2:update', room: serializeRoom2v2(room) });
    return;
  }

  if (msg.type === 'room2v2:start') {
    const room = currentClient.roomCode ? rooms2v2.get(currentClient.roomCode) : null;
    if (!room || room.hostId !== currentClient.clientId || room.started) return;
    const aiDefaults = {
      b1: { username: 'AI Blue 1', heightIn: 77, jerseyColor: '#2563eb', shortsColor: '#1e3a8a' },
      b2: { username: 'AI Blue 2', heightIn: 79, jerseyColor: '#0ea5e9', shortsColor: '#0c4a6e' },
      r1: { username: 'AI Red 1', heightIn: 80, jerseyColor: '#dc2626', shortsColor: '#7f1d1d' },
      r2: { username: 'AI Red 2', heightIn: 82, jerseyColor: '#b91c1c', shortsColor: '#450a0a' }
    };
    let humanCount = 0;
    let hasRedHuman = false;
    for (const s of SLOT_ORDER) {
      if (!room.slots[s]) {
        room.slots[s] = { isAi: true, profile: aiDefaults[s] };
      } else if (!room.slots[s].isAi) {
        humanCount++;
        if (s.startsWith('r')) hasRedHuman = true;
      }
    }
    room.started = true;
    room.mode = hasRedHuman ? 'online_4p' : (humanCount >= 2 ? 'coop_ai' : 'local');
    const serialized = serializeRoom2v2(room);
    for (const s of SLOT_ORDER) {
      const entry = room.slots[s];
      if (entry && !entry.isAi) {
        const c = clients.get(entry.clientId);
        if (c) {
          sendToClient(c, {
            type: 'match2v2:start',
            room: serialized,
            mySlot: s,
            networkMode: room.mode,
            oppDuoKey: typeof msg.oppDuoKey === 'string' ? msg.oppDuoKey.slice(0, 16) : 'pro',
            aiDifficulty: typeof msg.aiDifficulty === 'string' ? msg.aiDifficulty.slice(0, 16) : 'allstar'
          });
        }
      }
    }
    return;
  }

  // --- LIVE 2v2 GAMEPLAY MESSAGE RELAY ---
  if (msg.type === 'match2v2:msg') {
    const room = currentClient.roomCode ? rooms2v2.get(currentClient.roomCode) : null;
    if (!room) return;
    broadcastRoom2v2(room, {
      type: 'match2v2:msg',
      fromClientId: currentClient.clientId,
      payload: msg.payload
    }, currentClient.clientId);
    return;
  }

  if (msg.type === 'match2v2:leave') {
    leaveRoom2v2(currentClient, true);
    return;
  }
}

// ==========================================
// SCHOOL-WI-FI-SAFE HTTPS LONG-POLL ROUTES (/api/rt/*)
// Works over plain HTTPS Port 443 even if a school firewall blocks WebSockets, WebRTC, and third-party domains!
// ==========================================
function setNoCacheHeaders(res) {
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.setHeader('Pragma', 'no-cache');
  res.setHeader('Expires', '0');
  res.setHeader('X-Accel-Buffering', 'no');
}

function getAuthenticatedHttpClient(req) {
  const clientId = sanitizeClientId(req.query.clientId || req.body?.clientId);
  const token = String(req.get('x-rt-token') || req.body?.token || '').trim();
  if (!clientId || !token) return null;
  const client = clients.get(clientId);
  if (!client || client.transport !== 'http' || !client.sessionToken) return null;
  const a = Buffer.from(token);
  const b = Buffer.from(client.sessionToken);
  if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) return null;
  return client;
}

app.get('/api/rt/health', (_req, res) => {
  setNoCacheHeaders(res);
  res.json({ ok: true, ws: true, httpPoll: true });
});

app.post('/api/rt/connect', (req, res) => {
  setNoCacheHeaders(res);
  const body = req.body && typeof req.body === 'object' ? req.body : {};
  let clientId = sanitizeClientId(body.clientId);
  const prev = clients.get(clientId);
  if (prev) {
    const isStale = (Date.now() - prev.lastSeen) > 10000;
    const tokenMatches = prev.sessionToken && typeof body.token === 'string' && body.token === prev.sessionToken;
    if (prev.transport === 'ws' || isStale || tokenMatches) {
      if (prev.transport === 'ws' && prev.ws) {
        try { prev.ws.close(); } catch (_err) {}
      }
      cleanupClient(prev);
    } else {
      clientId = `rt_${crypto.randomBytes(6).toString('hex')}`;
    }
  }
  const profile = sanitizeProfile(body.profile, clientId);

  const sessionToken = crypto.randomBytes(16).toString('hex');
  const client = {
    transport: 'http',
    ws: null,
    clientId,
    sessionToken,
    profile,
    partyCode: null,
    room1v1Code: null,
    inQueue1v1: false,
    roomCode: null,
    queueGroupId: null,
    outbox: [],
    pollWaiter: null,
    lastSeen: Date.now()
  };
  clients.set(clientId, client);

  res.json({
    ok: true,
    clientId,
    sessionToken,
    onlineCount: clients.size
  });
});

app.get('/api/rt/poll', (req, res) => {
  setNoCacheHeaders(res);
  const client = getAuthenticatedHttpClient(req);
  if (!client) {
    return res.status(401).json({ ok: false, error: 'Session expired' });
  }
  client.lastSeen = Date.now();

  if (client.outbox.length > 0) {
    const batch = client.outbox.splice(0, client.outbox.length);
    return res.json({ ok: true, messages: batch });
  }

  // Release any previous hanging poll for this client before registering the new one
  if (client.pollWaiter) {
    clearTimeout(client.pollWaiter.timer);
    try { client.pollWaiter.res.json({ ok: true, messages: [] }); } catch (_err) {}
    client.pollWaiter = null;
  }

  const timer = setTimeout(() => {
    if (client.pollWaiter && client.pollWaiter.res === res) {
      client.pollWaiter = null;
      try { res.json({ ok: true, messages: [] }); } catch (_err) {}
    }
  }, HTTP_POLL_TIMEOUT_MS);

  client.pollWaiter = { res, timer };
  req.on('close', () => {
    if (client.pollWaiter && client.pollWaiter.res === res) {
      clearTimeout(client.pollWaiter.timer);
      client.pollWaiter = null;
    }
  });
});

app.post('/api/rt/send', (req, res) => {
  setNoCacheHeaders(res);
  const client = getAuthenticatedHttpClient(req);
  if (!client) {
    return res.status(401).json({ ok: false, error: 'Session expired' });
  }
  client.lastSeen = Date.now();
  const body = req.body && typeof req.body === 'object' ? req.body : {};
  const list = Array.isArray(body.msgs) ? body.msgs.slice(0, 24) : (body.msg ? [body.msg] : []);
  for (const m of list) {
    if (m && typeof m === 'object') {
      handleClientMessage(client, m);
    }
  }
  // Piggyback any immediately ready replies to cut round-trip latency in half!
  const immediate = client.outbox.splice(0, client.outbox.length);
  res.json({ ok: true, messages: immediate });
});

app.post('/api/rt/disconnect', (req, res) => {
  setNoCacheHeaders(res);
  const client = getAuthenticatedHttpClient(req);
  if (client) {
    cleanupClient(client);
  }
  res.json({ ok: true });
});

// ==========================================
// SAME-ORIGIN WEBSOCKET SERVER (/ws)
// ==========================================
const server = http.createServer(app);
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 32 * 1024 });

wss.on('connection', (ws) => {
  let currentClient = null;
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch (_err) {
      return;
    }
    if (!msg || typeof msg.type !== 'string') return;

    if (msg.type === 'hello') {
      const clientId = sanitizeClientId(msg.clientId);
      const profile = sanitizeProfile(msg.profile, clientId);
      const prev = clients.get(clientId);
      if (prev && prev !== currentClient) {
        cleanupClient(prev);
      }
      currentClient = {
        transport: 'ws',
        ws,
        clientId,
        sessionToken: null,
        profile,
        partyCode: null,
        room1v1Code: null,
        inQueue1v1: false,
        roomCode: null,
        queueGroupId: null,
        outbox: [],
        pollWaiter: null,
        lastSeen: Date.now()
      };
      clients.set(clientId, currentClient);
      sendToClient(currentClient, { type: 'hello:ack', clientId, onlineCount: clients.size });
      return;
    }

    if (!currentClient) return;
    handleClientMessage(currentClient, msg);
  });

  ws.on('close', () => {
    if (!currentClient) return;
    cleanupClient(currentClient);
  });
});

// Periodic keepalive & stale client sweeper (keeps school proxies from killing idle WS, cleans up dropped HTTP pollers)
setInterval(() => {
  const now = Date.now();
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) {
      try { ws.terminate(); } catch (_err) {}
      return;
    }
    ws.isAlive = false;
    try { ws.ping(); } catch (_err) {}
  });

  for (const client of clients.values()) {
    if (client.transport === 'http' && (now - client.lastSeen) > HTTP_IDLE_SWEEP_MS) {
      cleanupClient(client);
    }
  }
}, 15000);

server.listen(PORT, HOST, () => {
  console.log(`Practically Basketball server (WS + School-Safe HTTPS Poll) running at http://${HOST}:${PORT}`);
});
