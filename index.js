// server.js
import http from "http";
import { v4 as uuidv4 } from "uuid";
import { WebSocketServer } from "ws";

const server = http.createServer();
const wss = new WebSocketServer({ server });

const DEFAULT_ROOM = "lobby";
const MAX_NAME_LEN = 32;
const MAX_MSG_BYTES = 1024;

// --- helpers: names ---
function normalizeName(name) {
    return String(name || "").trim().replace(/\s+/g, " ").slice(0, MAX_NAME_LEN);
}
function makeUniqueName(desired) {
    const base = normalizeName(desired) || "anon";
    const existing = new Set();
    for (const c of wss.clients) if (c.username) existing.add(c.username.toLowerCase());
    if (!existing.has(base.toLowerCase())) return base;
    let i = 1;
    while (existing.has(`${base}${i}`.toLowerCase())) i++;
    return `${base}${i}`;
}

// --- room management: Map<room, Set<ws>> ---
const rooms = new Map();
function ensureRoom(room) {
    if (!rooms.has(room)) rooms.set(room, new Set());
    return rooms.get(room);
}
function addClientToRoom(ws, room) {
    const set = ensureRoom(room);
    set.add(ws);
    ws.rooms.add(room);
}
function removeClientFromRoom(ws, room) {
    const set = rooms.get(room);
    if (!set) return;
    set.delete(ws);
    ws.rooms.delete(room);
    if (set.size === 0) rooms.delete(room);
}
function listRoomUsers(room) {
    const set = rooms.get(room);
    if (!set) return [];
    return Array.from(set).map((c) => c.username);
}

// --- broadcasting ---
function broadcastToRoom(room, envelope) {
    const set = rooms.get(room);
    if (!set) return;
    const raw = JSON.stringify(envelope);
    for (const client of set) {
        if (client.readyState === client.OPEN) client.send(raw);
    }
}
function broadcastSystemToRoom(room, text) {
    broadcastToRoom(room, { type: "system", text, ts: Date.now() });
}
function broadcastSystemAll(text) {
    const payload = JSON.stringify({ type: "system", text, ts: Date.now() });
    for (const client of wss.clients) if (client.readyState === client.OPEN) client.send(payload);
}

// --- message handling ---
function handleSetName(ws, desired) {
    const newName = makeUniqueName(desired);
    const old = ws.username;
    ws.username = newName;
    ws.send(JSON.stringify({ type: "system", text: `Your name is now "${newName}"`, ts: Date.now() }));
    // announce change in rooms user is present in
    for (const r of ws.rooms) {
        broadcastSystemToRoom(r, `User "${old}" is now known as "${newName}"`);
    }
}

function handleJoin(ws, room) {
    if (!room) { ws.send(JSON.stringify({ type: "system", text: "join: missing room" })); return; }
    room = String(room).trim();
    if (ws.rooms.has(room)) { ws.send(JSON.stringify({ type: "system", text: `Already in "${room}"` })); return; }
    addClientToRoom(ws, room);
    ws.send(JSON.stringify({ type: "system", text: `Joined "${room}"` }));
    broadcastSystemToRoom(room, `User "${ws.username}" joined "${room}"`);
}

function handleLeave(ws, room) {
    if (!room) { ws.send(JSON.stringify({ type: "system", text: "leave: missing room" })); return; }
    room = String(room).trim();
    if (!ws.rooms.has(room)) { ws.send(JSON.stringify({ type: "system", text: `Not in "${room}"` })); return; }
    removeClientFromRoom(ws, room);
    ws.send(JSON.stringify({ type: "system", text: `Left "${room}"` }));
    broadcastSystemToRoom(room, `User "${ws.username}" left "${room}"`);
}

function handleMessage(ws, room, text) {
    if (!room) { ws.send(JSON.stringify({ type: "system", text: "message: missing room" })); return; }
    if (!ws.rooms.has(room)) { ws.send(JSON.stringify({ type: "system", text: `You are not in room "${room}"` })); return; }
    if (Buffer.byteLength(String(text || ""), "utf8") > MAX_MSG_BYTES) {
        ws.send(JSON.stringify({ type: "system", text: "Message too long" }));
        return;
    }
    const envelope = {
        type: "chat",
        id: uuidv4(),
        from: ws.username,
        room,
        text,
        ts: Date.now()
    };
    broadcastToRoom(room, envelope);
}

// --- incoming packet parser: support both slash and JSON ---
function handleIncoming(ws, raw) {
    const text = raw.toString();
    // try JSON first
    if (text[0] === "{" || text[0] === "[") {
        try {
            const obj = JSON.parse(text);
            const t = obj.type;
            switch (t) {
                case "setName": return handleSetName(ws, obj.name);
                case "join": return handleJoin(ws, obj.room);
                case "leave": return handleLeave(ws, obj.room);
                case "message": return handleMessage(ws, obj.room, obj.text);
                case "listRooms": {
                    const allRooms = Array.from(rooms.keys());
                    ws.send(JSON.stringify({ type: "rooms", rooms: allRooms }));
                    return;
                }
                case "who": {
                    const list = listRoomUsers(obj.room || DEFAULT_ROOM);
                    ws.send(JSON.stringify({ type: "who", room: obj.room || DEFAULT_ROOM, users: list }));
                    return;
                }
                default:
                    ws.send(JSON.stringify({ type: "system", text: "unknown json command" }));
            }
            return;
        } catch (e) {
            // fall through to slash handling
        }
    }

    // slash commands (text)
    if (text.startsWith("/")) {
        const parts = text.trim().split(/\s+/);
        const cmd = parts[0].toLowerCase();
        switch (cmd) {
            case "/name":
                return handleSetName(ws, parts.slice(1).join(" "));
            case "/join":
                return handleJoin(ws, parts[1]);
            case "/leave":
                return handleLeave(ws, parts[1]);
            case "/rooms": {
                const allRooms = Array.from(rooms.keys());
                ws.send(JSON.stringify({ type: "rooms", rooms: allRooms }));
                return;
            }
            case "/who": {
                const room = parts[1] || DEFAULT_ROOM;
                const list = listRoomUsers(room);
                ws.send(JSON.stringify({ type: "who", room, users: list }));
                return;
            }
            default:
                ws.send(JSON.stringify({ type: "system", text: `Unknown command: ${cmd}` }));
                return;
        }
    }

    // plain text -> send to default room (or require room?)
    // We'll treat plain text as sending to DEFAULT_ROOM if client is in it, else reject and tell client to specify room
    if (ws.rooms.has(DEFAULT_ROOM)) {
        handleMessage(ws, DEFAULT_ROOM, text);
    } else {
        ws.send(JSON.stringify({ type: "system", text: `Send messages as JSON with {"type":"message","room":"<room>","text":"..."} or join ${DEFAULT_ROOM}` }));
    }
}

// --- on connection ---
wss.on("connection", (ws) => {
    // initialize
    ws.username = makeUniqueName("anon");
    ws.rooms = new Set();

    // auto-join default room
    addClientToRoom(ws, DEFAULT_ROOM);

    // greet
    ws.send(JSON.stringify({ type: "system", text: `Welcome "${ws.username}". You have been joined to "${DEFAULT_ROOM}". Set your name: /name <name> or JSON {"type":"setName","name":"..."} ` }));
    broadcastSystemToRoom(DEFAULT_ROOM, `User "${ws.username}" joined ${DEFAULT_ROOM}`);

    ws.on("message", (raw) => {
        try { handleIncoming(ws, raw); }
        catch (e) {
            console.error("handleIncoming error", e);
            ws.send(JSON.stringify({ type: "system", text: "server error handling message" }));
        }
    });

    ws.on("close", () => {
        // remove from all rooms and announce
        for (const r of Array.from(ws.rooms)) {
            removeClientFromRoom(ws, r);
            broadcastSystemToRoom(r, `User "${ws.username}" disconnected from "${r}"`);
        }
    });
});

// optional: expose a simple HTTP health endpoint
server.on("request", (req, res) => {
    if (req.url === "/health") { res.writeHead(200); res.end("ok"); return; }
    res.writeHead(200); res.end("ws rooms server\n");
});

server.listen(8080, () => console.log("Server listening on :8080"));
