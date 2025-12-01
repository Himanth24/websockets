// server.js
import bodyParser from "body-parser";
import cookie from "cookie";
import express from "express";
import http from "http";
import jwt from "jsonwebtoken";
import { v4 as uuidv4 } from "uuid";
import { WebSocketServer } from "ws";
import { TokenBucket } from "./rate-limiter.js";

const DEFAULT_ROOM = "lobby";
const MAX_NAME_LEN = 32;
const MAX_MSG_BYTES = 1024;
const JWT_SECRET = process.env.JWT_SECRET;
const PONG_TIMEOUT_MS = process.env.PONG_TIMEOUT_MS;
const HEARTBEAT_INTERVAL_MS = process.env.HEARTBEAT_INTERVAL_MS;
const DEFAULT_CAPACITY = 20;
const DEFAULT_REFILL_TOKENS_PER_SEC = 2;

const metrics = {
    messagesReceived: 0,
    messagesDropped: 0,
    rateLimitExceeded: 0,
};

const app = express();
app.use(bodyParser.json())

app.post("/login", (req, res) => {
    const { username, password } = req.body;
    if (username !== "test" || password !== "password123") {
        return res.status(401).json({ error: "Invalid credentials" });
    }
    const token = jwt.sign(
        { sub: "user-001", name: "test", roles: ["user"] },
        JWT_SECRET,
        { expiresIn: "15m" }
    );

    res.cookie("session", token, {
        httpOnly: true,
        secure: false,
        sameSite: "strict",
        maxAge: 15 * 60 * 1000,
        path: "/",
    });

    res.json({ message: "Logged in" });
});

const server = http.createServer(app);
const wss = new WebSocketServer({ noServer: true });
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


server.on("upgrade", (req, socket, hand) => {
    try {
        // const origin = req.headers.origin;
        // if (!ALLOWED_ORIGINS.has(origin)) {
        //     socket.write("HTTP/1.1 403 Forbidden\r\n\r\n");
        //     socket.destroy();
        //     return;
        // }
        const cookies = cookie.parse(req.headers.cookie || "");
        const token = cookies.session;

        if (!token) {
            socket.write("HTTP/1.1 401 Unauthorized\r\n\r\n");
            socket.destroy();
            return;
        }

        let payload;
        try {
            payload = jwt.verify(token, JWT_SECRET);
        } catch (err) {
            socket.write("HTTP/1.1 401 Unauthorized\r\n\r\n");
            socket.destroy();
            return;
        }

        wss.handleUpgrade(req, socket, hand, (ws) => {
            ws.user = {
                id: payload.sub,
                name: payload.name,
                roles: payload.roles,
            };
            wss.emit("connection", ws, req)
        })
    } catch (err) {
        console.error("Upgrade error", err);
        socket.destroy();

    }
})
// --- on connection ---
wss.on("connection", (ws) => {
    if (!ws.user) {
        // should not happen; as a safety fallback, close
        ws.close(1008, "unauthorized");
        return;
    }
    // initialize
    ws.username = makeUniqueName(ws.user.name || "anon");
    ws.rooms = new Set();
    ws._lastPong = Date.now();
    ws.rateBucket = new TokenBucket(DEFAULT_CAPACITY, DEFAULT_REFILL_TOKENS_PER_SEC);

    // auto-join default room
    addClientToRoom(ws, DEFAULT_ROOM);

    ws.on("pong", () => {
        ws._lastPong = Date.now();
    });

    // greet
    ws.send(JSON.stringify({ type: "system", text: `Welcome "${ws.username}". You have been joined to "${DEFAULT_ROOM}". Set your name: /name <name> or JSON {"type":"setName","name":"..."} ` }));
    broadcastSystemToRoom(DEFAULT_ROOM, `User "${ws.username}" joined ${DEFAULT_ROOM}`);

    ws.on("message", (raw) => {
        metrics.messagesReceived++;
        const { ok, remaining } = ws.rateBucket.consume(1);
        if (!ok) {
            metrics.rateLimitExceeded++;
            metrics.messagesDropped++;
            const retryMs = ws.rateBucket.timeUntil(1);
            try {
                ws.close(4008, `rate limit exceeded; retry in ${retryMs}ms`);
            } catch (e) {
                ws.terminate();
            }
            return;
        }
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

const heartbeatInterval = setInterval(() => {
    for (const ws of wss.clients) {
        if (ws.readyState !== ws.OPEN) continue;
        if (Date.now() - (ws._lastPong || 0) > PONG_TIMEOUT_MS) {
            console.warn("terminating stale connection for", ws.username || ws.user?.id);
            try { ws.terminate(); } catch (e) { }
            continue;
        }
        try { ws.ping(); } catch (e) { }
    }
}, HEARTBEAT_INTERVAL_MS)

app.get("/health", (req, res) => res.status(200).send("ok"));
app.get("/", (req, res) => res.status(200).send("ws rooms server\n"));

server.listen(8080, () => console.log("Server listening on :8080"));
