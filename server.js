const express = require('express');
const http = require('http');
const { Server } = require('socket.io');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: '*', methods: ['GET', 'POST'] },
  transports: ['websocket', 'polling']
});
const PORT = process.env.PORT || 3000;
app.use(express.static(__dirname));
app.get('/health', (_req, res) => res.json({ ok: true, service: 'stars-end-multiplayer' }));
app.get('/api/status', (_req, res) => res.json({ ok: true, online: io.engine.clientsCount }));

const players = new Map();
// 개인별 퀘스트/가방/장비/스탯/골드는 공유하지 않는다.
const sharedMobStates = new Map();   // area -> Map(monster key -> {hp,maxHp})
const sharedGroundDrops = new Map(); // area -> Map(drop id -> drop)

function safeArea(v) { return String(v || 'forest').slice(0, 48).replace(/[^a-zA-Z0-9_-]/g, ''); }
function cleanPlayer(p, id) {
  return {
    id, name: String(p.name || '모험가').slice(0, 16),
    job: String(p.job || '무직').slice(0, 12),
    lv: Math.max(1, Math.min(999, Number(p.lv) || 1)),
    gender: p.gender === 'girl' ? 'girl' : 'boy',
    hairStyle: String(p.hairStyle || 'short').slice(0, 20),
    hairColor: /^#[0-9a-f]{6}$/i.test(p.hairColor || '') ? p.hairColor : '#5c3a21',
    x: Math.max(0, Math.min(1000, Number(p.x) || 0)),
    y: Math.max(0, Math.min(1000, Number(p.y) || 0)),
    dir: ['up', 'down', 'left', 'right'].includes(p.dir) ? p.dir : 'down',
    area: safeArea(p.area), updatedAt: Date.now()
  };
}
function getAreaMap(root, area) { if (!root.has(area)) root.set(area, new Map()); return root.get(area); }
function listDrops(area) { return [...(sharedGroundDrops.get(area) || new Map()).values()]; }
function listMobs(area) {
  return [...(sharedMobStates.get(area) || new Map()).entries()]
    .map(([key, v]) => ({ key, hp: v.hp, maxHp: v.maxHp }));
}

io.on('connection', socket => {
  socket.on('joinWorld', data => {
    const p = cleanPlayer(data || {}, socket.id);
    players.set(socket.id, p);
    socket.join(p.area);
    socket.emit('worldPeers', [...players.values()].filter(x => x.id !== socket.id && x.area === p.area));
    socket.to(p.area).emit('peerUpdate', p);
    socket.emit('sharedMobs', { area: p.area, mobs: listMobs(p.area) });
    socket.emit('sharedDrops', { area: p.area, drops: listDrops(p.area) });
  });

  socket.on('playerUpdate', data => {
    const old = players.get(socket.id);
    if (!old) return;
    const next = cleanPlayer(data || {}, socket.id);
    if (old.area !== next.area) {
      socket.leave(old.area);
      socket.to(old.area).emit('peerLeft', socket.id);
      socket.join(next.area);
      socket.emit('sharedMobs', { area: next.area, mobs: listMobs(next.area) });
      socket.emit('sharedDrops', { area: next.area, drops: listDrops(next.area) });
    }
    players.set(socket.id, next);
    socket.to(next.area).emit('peerUpdate', next);
  });

  socket.on('mobUpdate', data => {
    const p = players.get(socket.id);
    if (!p || !data || safeArea(data.area) !== p.area || !Array.isArray(data.mobs)) return;
    const state = getAreaMap(sharedMobStates, p.area);
    let changed = false;
    for (const mob of data.mobs.slice(0, 500)) {
      if (!mob || typeof mob.key !== 'string' || mob.key.length > 100) continue;
      const hp = Math.max(0, Math.min(10000000, Number(mob.hp) || 0));
      const maxHp = Math.max(1, Math.min(10000000, Number(mob.maxHp) || 1));
      const old = state.get(mob.key);
      if (!old || (old.hp <= 0 && hp >= maxHp) || hp < old.hp) {
        state.set(mob.key, { hp, maxHp, at: Date.now() });
        changed = true;
      }
    }
    if (changed) io.to(p.area).emit('sharedMobs', { area: p.area, mobs: listMobs(p.area) });
  });

  socket.on('dropSpawn', data => {
    const p = players.get(socket.id);
    if (!p || !data || safeArea(data.area) !== p.area) return;
    const id = String(data.id || '').slice(0, 100);
    const itemId = String(data.itemId || '').slice(0, 60);
    const x = Number(data.x), y = Number(data.y);
    const qty = Math.max(1, Math.min(99, Math.floor(Number(data.qty) || 1)));
    if (!id || !/^[a-zA-Z0-9:_-]+$/.test(id) || !itemId ||
        !Number.isFinite(x) || !Number.isFinite(y) || x < 0 || y < 0 || x > 1000 || y > 1000) return;
    const drops = getAreaMap(sharedGroundDrops, p.area);
    if (drops.has(id)) return;
    const drop = { id, area: p.area, x, y, itemId, qty, createdAt: Date.now() };
    drops.set(id, drop);
    socket.to(p.area).emit('groundDropSpawned', drop);
  });

  socket.on('claimDrop', data => {
    const p = players.get(socket.id);
    if (!p || !data || safeArea(data.area) !== p.area) return;
    const id = String(data.id || '').slice(0, 100);
    const drops = sharedGroundDrops.get(p.area);
    const drop = drops && drops.get(id);
    if (!drop) { socket.emit('dropClaimResult', { id, ok: false }); return; }
    // 한 번 삭제된 드롭은 다른 플레이어가 다시 습득할 수 없다.
    drops.delete(id);
    io.to(p.area).emit('groundDropRemoved', { id });
    socket.emit('dropClaimResult', {
      id, ok: true, drop: { id: drop.id, area: drop.area, itemId: drop.itemId, qty: drop.qty }
    });
  });

  socket.on('disconnect', () => {
    const p = players.get(socket.id);
    players.delete(socket.id);
    if (p) socket.to(p.area).emit('peerLeft', socket.id);
  });
});

setInterval(() => {
  const cutoff = Date.now() - 45000;
  for (const [id, p] of players) {
    if (p.updatedAt < cutoff) { players.delete(id); io.to(p.area).emit('peerLeft', id); }
  }
  const dropCutoff = Date.now() - 10 * 60 * 1000;
  for (const [area, drops] of sharedGroundDrops) {
    for (const [id, drop] of drops) if (drop.createdAt < dropCutoff) drops.delete(id);
    if (!drops.size) sharedGroundDrops.delete(area);
  }
}, 15000).unref();

server.listen(PORT, '0.0.0.0', () => console.log(`Stars End server listening on ${PORT}`));
