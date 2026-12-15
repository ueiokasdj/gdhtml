// Globed room server for the GD web port (ueiokasdj/gdhtml geo.html).
//
// The page's Globed normally runs its server inside one player's browser
// and connects over WebRTC (PeerJS), which school networks often block and
// which can't go through a web proxy. This server runs the same rooms in one
// place, and players reach it with plain web requests:
//   - WebSocket  wss://<host>/ws          (fastest, when allowed)
//   - polling    POST https://<host>/poll (works through any HTTP proxy,
//                including the GD relay: <relay>/?url=https://<host>/poll)
// Room logic is the same as the page's built-in server (protocol 2).
//
// Run: npm install && node server.js   (PORT from the environment, default 3000)
// Check: https://<host>/?test=1

const http = require("http");
const crypto = require("crypto");
const { WebSocketServer } = require("ws");

const PROTOCOL = 2,
  ROOM_PAGE_SIZE = 50,
  CLIENT_SILENCE_MS = 20000,
  MAX_QUEUE = 400,
  MAX_BODY = 256 * 1024;

function defaultSettings() {
  return {
    playerLimit: 0,
    hidden: false,
    privateInvites: false,
    teams: false,
    manualPinning: false,
    isFollower: false,
    collision: false,
    twoPlayerMode: false,
    deathlink: false,
    switcheroo: false,
    lockedTeams: false,
  };
}
function sanitizeSettings(input) {
  const out = defaultSettings();
  if (input && typeof input === "object") {
    for (const key of Object.keys(out)) {
      if (key === "playerLimit") out.playerLimit = Math.max(0, Math.min(9999, Number(input.playerLimit) | 0));
      else out[key] = !!input[key];
    }
  }
  return out;
}

const sessions = new Map(), // public id -> session
  bySecret = new Map(), // polling secret -> session
  rooms = new Map();
rooms.set(0, { id: 0, name: "Global Room", owner: "", passcode: 0, settings: defaultSettings(), members: new Set(), invites: new Map() });
const newId = () => crypto.randomBytes(9).toString("base64url");

  function roomOf(session) {
    return rooms.get(session.roomId) || rooms.get(0);
  }
  function playerInfo(session) {
    const profile = session.profile || {},
      room = rooms.get(session.roomId);
    return {
      team: room && room.teamOf ? room.teamOf.get(session.id) ?? -1 : -1,
      id: session.id,
      name: profile.name || "Player",
      accountId: profile.accountId || 0,
      icons: profile.icons || {},
      color1: profile.color1,
      color2: profile.color2,
      glow: profile.glow,
      level: session.level || "",
      percent: session.percent || 0,
    };
  }
  function roomStateFor(room, session) {
    const members = [...room.members].map((id) => sessions.get(id)).filter(Boolean),
      owner = sessions.get(room.owner);
    return {
      t: "roomState",
      id: room.id,
      name: room.name,
      owner: room.owner,
      ownerName: owner ? playerInfo(owner).name : room.ownerName || "",
      settings: room.settings,
      passcode: session.id === room.owner ? room.passcode : 0,
      pinned: room.pinned || "",
      teams: room.settings.teams ? room.teams || [] : [],
      players: members.slice(0, 250).map(playerInfo),
      playerCount: members.length,
    };
  }
  const dirtyRooms = new Set();
  let flushQueued = false;
  // Room state goes out at most a few times a second per room.
  function markDirty(room) {
    dirtyRooms.add(room.id);
    if (flushQueued) return;
    flushQueued = true;
    setTimeout(() => {
      flushQueued = false;
      for (const id of dirtyRooms) {
        const room = rooms.get(id);
        if (!room) continue;
        for (const memberId of room.members) {
          const session = sessions.get(memberId);
          if (session) session.send(roomStateFor(room, session));
        }
      }
      dirtyRooms.clear();
    }, 150);
  }
  function moveTo(session, room) {
    const old = rooms.get(session.roomId);
    if (old) {
      old.members.delete(session.id);
      if (old.id !== 0 && !old.members.size) rooms.delete(old.id);
      else if (old.id !== 0 && old.owner === session.id) {
        // Globed hands the room to another player when the owner leaves.
        old.owner = old.members.values().next().value;
        markDirty(old);
      } else markDirty(old);
    }
    session.roomId = room.id;
    room.members.add(session.id);
    session.send(roomStateFor(room, session));
    markDirty(room);
  }
  function removeSession(session) {
    sessions.delete(session.id);
    const room = rooms.get(session.roomId);
    if (room) {
      room.members.delete(session.id);
      // A room keeps its owner while they're away (they may be
      // reconnecting); empty rooms are deleted.
      if (room.id !== 0 && !room.members.size) rooms.delete(room.id);
      else markDirty(room);
    }
  }
  function newRoomId() {
    for (;;) {
      const id = 100000 + Math.floor(Math.random() * 900000);
      if (!rooms.has(id)) return id;
    }
  }
  function forwardToLevel(session, msg, includeSelf = false) {
    const room = roomOf(session);
    for (const memberId of room.members) {
      if (memberId === session.id && !includeSelf) continue;
      const other = sessions.get(memberId);
      if (other && other.level && other.level === session.level) other.send(msg);
    }
  }

  function receive(session, msg) {
    switch (msg.t) {
      case "hello": {
        if (msg.v !== PROTOCOL) {
          session.send({ t: "error", message: "Your Globed is out of date. Reload the page." });
          return;
        }
        const existing = sessions.get(session.id);
        if (existing && existing !== session) removeSession(existing);
        session.profile = msg.profile;
        session.level = String(msg.level || "");
        sessions.set(session.id, session);
        session.send({ t: "welcome", id: session.id });
        let room = rooms.get(0);
        if (msg.room && msg.room.id) {
          room = rooms.get(msg.room.id);
          if (!room) {
            // Rebuild a room after the server changed hands.
            room = {
              id: Number(msg.room.id),
              name: String(msg.room.name || "Room").slice(0, 32),
              owner: String(msg.room.owner || session.id),
              passcode: Number(msg.room.passcode) || 0,
              settings: sanitizeSettings(msg.room.settings),
              members: new Set(),
              invites: new Map(),
            };
            rooms.set(room.id, room);
          } else if (room.owner === session.id && msg.room.passcode) {
            room.passcode = Number(msg.room.passcode) || room.passcode;
          }
        }
        session.roomId = -1;
        moveTo(session, room);
        break;
      }
      case "profile":
        session.profile = msg.profile;
        markDirty(roomOf(session));
        break;
      case "ping":
        session.send({ t: "pong", ts: msg.ts });
        break;
      case "requestRoomState":
        session.send(roomStateFor(roomOf(session), session));
        break;
      case "createRoom": {
        let name = String(msg.name || "").trim().slice(0, 32);
        if (!name) name = ((session.profile && session.profile.name) || "Player") + "'s room";
        const passcode = Number(msg.passcode) || 0;
        if (passcode < 0 || passcode > 0xffffffff) {
          session.send({ t: "roomCreateFailed", reason: "Invalid passcode" });
          return;
        }
        const room = {
          id: newRoomId(),
          name,
          owner: session.id,
          passcode,
          settings: sanitizeSettings(msg.settings),
          members: new Set(),
          invites: new Map(),
        };
        rooms.set(room.id, room);
        moveTo(session, room);
        break;
      }
      case "joinRoom": {
        const room = rooms.get(Number(msg.id));
        if (!room || room.id === 0) {
          session.send({ t: "roomJoinFailed", reason: "notFound" });
          return;
        }
        const invited = msg.invite && room.invites.get(msg.invite) > Date.now();
        if (room.passcode && Number(msg.passcode) !== room.passcode && !invited) {
          session.send({ t: "roomJoinFailed", reason: "invalidPasscode" });
          return;
        }
        if (room.settings.playerLimit && room.members.size >= room.settings.playerLimit && !invited) {
          session.send({ t: "roomJoinFailed", reason: "full" });
          return;
        }
        if (room.id !== session.roomId) moveTo(session, room);
        break;
      }
      case "leaveRoom":
        if (session.roomId !== 0) moveTo(session, rooms.get(0));
        break;
      case "closeRoom": {
        const room = roomOf(session);
        if (room.id === 0 || room.owner !== session.id) return;
        for (const memberId of [...room.members]) {
          const member = sessions.get(memberId);
          if (!member) continue;
          if (member !== session) member.send({ t: "roomClosed", name: room.name });
          moveTo(member, rooms.get(0));
        }
        rooms.delete(room.id);
        break;
      }
      case "kick": {
        const room = roomOf(session),
          target = sessions.get(msg.id);
        if (room.id === 0 || room.owner !== session.id || !target || target.roomId !== room.id || target === session) return;
        target.send({ t: "kicked", name: room.name });
        moveTo(target, rooms.get(0));
        break;
      }
      case "roomSettings": {
        const room = roomOf(session);
        if (room.id === 0 || room.owner !== session.id) return;
        room.settings = sanitizeSettings(msg.settings);
        for (const memberId of room.members) {
          const member = sessions.get(memberId);
          if (member) member.send({ t: "roomSettings", settings: room.settings });
        }
        markDirty(room);
        break;
      }
      case "requestRoomList": {
        const filter = String(msg.filter || "").toLowerCase(),
          list = [...rooms.values()]
            .filter((room) => room.id !== 0 && !room.settings.hidden && (!filter || room.name.toLowerCase().includes(filter)))
            .sort((a, b) => b.members.size - a.members.size),
          page = Math.max(0, Number(msg.page) | 0);
        session.send({
          t: "roomList",
          page,
          total: list.length,
          rooms: list.slice(page * ROOM_PAGE_SIZE, (page + 1) * ROOM_PAGE_SIZE).map((room) => {
            const owner = sessions.get(room.owner);
            return {
              id: room.id,
              name: room.name,
              owner: owner ? playerInfo(owner) : { id: room.owner, name: "Player", icons: {} },
              playerCount: room.members.size,
              hasPassword: !!room.passcode,
              settings: room.settings,
            };
          }),
        });
        break;
      }
      case "invite": {
        const room = roomOf(session),
          target = sessions.get(msg.to);
        if (room.id === 0 || !target || target === session) return;
        if (room.settings.privateInvites && room.owner !== session.id) return;
        const token = Math.random().toString(36).slice(2);
        room.invites.set(token, Date.now() + 5 * 60 * 1000);
        target.send({ t: "invite", from: playerInfo(session), roomId: room.id, roomName: room.name, token });
        break;
      }
      case "state": {
        const level = String(msg.level || "");
        if (level !== session.level) {
          session.level = level;
          const room = roomOf(session);
          if (room.id && room.owner === session.id && level) {
            // Auto-pinning and follower rooms follow the owner's level.
            if (!room.settings.manualPinning) room.pinned = level;
            if (room.settings.isFollower) {
              for (const memberId of room.members) {
                const member = sessions.get(memberId);
                if (member && member !== session && member.level !== level) member.send({ t: "follow", level, name: playerInfo(session).name });
              }
            }
          }
          markDirty(room);
        }
        session.percent = Number(msg.percent) || 0;
        if (level) forwardToLevel(session, Object.assign({}, msg, { id: session.id, st: Date.now() }));
        break;
      }
      case "aps":
        // Switcheroo events go to everyone in the level, including the sender.
        if (session.level) forwardToLevel(session, Object.assign({}, msg, { id: session.id }), true);
        break;
      case "direct": {
        // A message for one player in the same room (2-player links).
        const target = sessions.get(msg.to);
        if (target && target.roomId === session.roomId && target !== session) target.send({ t: "direct", from: session.id, data: msg.data });
        break;
      }
      case "death":
      case "emote":
        if (session.level) forwardToLevel(session, Object.assign({}, msg, { id: session.id }));
        break;
      case "createTeam":
      case "deleteTeam":
      case "updateTeam":
      case "assignTeam": {
        const room = roomOf(session);
        if (room.id === 0 || !room.settings.teams) return;
        room.teams = room.teams || [];
        room.teamOf = room.teamOf || new Map();
        const owner = room.owner === session.id;
        if (msg.t === "createTeam" && owner && room.teams.length < 100) room.teams.push({ color: (msg.color || [255, 255, 255]).slice(0, 3) });
        if (msg.t === "deleteTeam" && owner && room.teams[msg.id]) {
          room.teams.splice(msg.id, 1);
          for (const [id, team] of room.teamOf) {
            if (team === msg.id) room.teamOf.delete(id);
            else if (team > msg.id) room.teamOf.set(id, team - 1);
          }
        }
        if (msg.t === "updateTeam" && owner && room.teams[msg.id]) room.teams[msg.id].color = (msg.color || [255, 255, 255]).slice(0, 3);
        if (msg.t === "assignTeam" && room.teams[msg.team]) {
          const target = msg.player || session.id;
          if (target !== session.id && !owner) return;
          if (target === session.id && room.settings.lockedTeams && !owner) return;
          room.teamOf.set(target, msg.team);
        }
        markDirty(room);
        break;
      }
      case "requestPlayers": {
        const room = roomOf(session),
          players = [...sessions.values()].filter((other) => other !== session && other.roomId !== room.id).slice(0, 200).map(playerInfo);
        session.send({ t: "players", players });
        break;
      }
      case "requestLevelCounts": {
        const room = roomOf(session),
          counts = {};
        for (const memberId of room.members) {
          const member = sessions.get(memberId);
          if (member && member.level) counts[member.level] = (counts[member.level] || 0) + 1;
        }
        session.send({ t: "levelCounts", counts });
        break;
      }
    }
  }


// ------------------------------------------------------------ sweeping
setInterval(() => {
  const now = Date.now();
  for (const session of [...sessions.values()]) {
    if (now - (session.lastSeen || now) < CLIENT_SILENCE_MS) continue;
    dropSession(session);
  }
  // An owner who hasn't come back hands the room on, like Globed.
  for (const room of rooms.values()) {
    if (!room.id || sessions.has(room.owner) || !room.members.size) {
      room.ownerAwaySince = 0;
      continue;
    }
    if (!room.ownerAwaySince) room.ownerAwaySince = now;
    else if (now - room.ownerAwaySince > 30000) {
      room.owner = room.members.values().next().value;
      room.ownerAwaySince = 0;
      markDirty(room);
    }
  }
  // Polling sessions that never said hello.
  for (const [secret, session] of bySecret) if (now - session.lastSeen > CLIENT_SILENCE_MS) bySecret.delete(secret);
}, 4000);

function dropSession(session) {
  if (sessions.get(session.id) === session) removeSession(session);
  if (session.secret) bySecret.delete(session.secret);
  if (session.ws) {
    try {
      session.ws.close();
    } catch (closeError) {}
  }
}

// ------------------------------------------------------------------ http
const CORS = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
  "Access-Control-Allow-Headers": "*",
  "Access-Control-Max-Age": "86400",
};
function reply(res, status, body, type = "application/json") {
  res.writeHead(status, Object.assign({ "Content-Type": type, "Cache-Control": "no-store" }, CORS));
  res.end(typeof body === "string" ? body : JSON.stringify(body));
}
function readBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on("data", (c) => {
      size += c.length;
      if (size > MAX_BODY) {
        reject(new Error("too big"));
        req.destroy();
      } else chunks.push(c);
    });
    req.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
    req.on("error", reject);
  });
}

// One poll: the client's messages in, everything queued for it out.
function poll(body) {
  let input;
  try {
    input = JSON.parse(body || "{}");
  } catch (parseError) {
    return { status: 400, body: { error: "bad json" } };
  }
  const msgs = Array.isArray(input.msgs) ? input.msgs.slice(0, 100) : [];
  let session = input.sid ? bySecret.get(String(input.sid)) : null;
  if (!session) {
    // New (or forgotten) session: it has to start with hello.
    if (!msgs.length || !msgs[0] || msgs[0].t !== "hello") return { status: 200, body: { error: "expired", msgs: [] } };
    const secret = crypto.randomBytes(18).toString("base64url");
    session = { id: newId(), secret, queue: [], lastSeen: Date.now() };
    session.send = (out) => {
      session.queue.push(out);
      if (session.queue.length > MAX_QUEUE) session.queue.splice(0, session.queue.length - MAX_QUEUE);
    };
    bySecret.set(secret, session);
  }
  session.lastSeen = Date.now();
  for (const msg of msgs) {
    if (!msg || typeof msg !== "object") continue;
    if (msg.t !== "hello" && !sessions.has(session.id)) continue;
    receive(session, msg);
  }
  const out = session.queue;
  session.queue = [];
  return { status: 200, body: { sid: session.secret, msgs: out } };
}

const server = http.createServer(async (req, res) => {
  if (req.method === "OPTIONS") return reply(res, 204, "");
  const url = new URL(req.url, "http://x");
  if (url.pathname === "/poll" && req.method === "POST") {
    let body;
    try {
      body = await readBody(req);
    } catch (readError) {
      return reply(res, 413, { error: "too big" });
    }
    const result = poll(body);
    return reply(res, result.status, result.body);
  }
  if (url.searchParams.has("test")) {
    return reply(res, 200, { ok: true, server: "globed-room-server", protocol: PROTOCOL, players: sessions.size, rooms: rooms.size - 1 });
  }
  reply(res, 200, "Globed room server for the GD web port is running. " + sessions.size + " players online. Add ?test=1 to check it.", "text/plain; charset=utf-8");
});

// ------------------------------------------------------------- websocket
const wss = new WebSocketServer({ server, path: "/ws", maxPayload: MAX_BODY });
wss.on("connection", (ws) => {
  const session = { id: newId(), ws, lastSeen: Date.now() };
  session.send = (out) => {
    if (ws.readyState === 1) ws.send(JSON.stringify(out));
  };
  ws.on("message", (data) => {
    let msg;
    try {
      msg = JSON.parse(String(data));
    } catch (parseError) {
      return;
    }
    if (!msg || typeof msg !== "object") return;
    session.lastSeen = Date.now();
    if (msg.t !== "hello" && !sessions.has(session.id)) return;
    receive(session, msg);
  });
  ws.on("close", () => {
    if (sessions.get(session.id) === session) removeSession(session);
  });
  ws.on("error", () => {});
});

const PORT = Number(process.env.PORT) || 3000;
server.listen(PORT, () => console.log("Globed room server on port " + PORT));
module.exports = { server, poll, sessions, rooms };
