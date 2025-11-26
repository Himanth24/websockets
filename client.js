// client.js
import readline from "readline";
import WebSocket from "ws";

const URL = process.env.WS_URL || "ws://localhost:8080";
const ws = new WebSocket(URL, { handshakeTimeout: 5000 });

const rl = readline.createInterface({ input: process.stdin, output: process.stdout });
rl.setPrompt("You: ");

ws.on("open", () => {
    console.log("Connected to", URL);
    rl.prompt();
});

ws.on("message", (data) => {
    // server always sends JSON envelopes; but support plain text fallback
    let obj;
    try { obj = JSON.parse(data.toString()); } catch { console.log("\nServer:", data.toString()); rl.prompt(); return; }

    switch (obj.type) {
        case "system":
            console.log(`\n[system] ${obj.text}`);
            break;
        case "chat":
            console.log(`\n[${obj.room}] ${obj.from}: ${obj.text}`);
            break;
        case "rooms":
            console.log(`\n[system] rooms: ${obj.rooms.join(", ") || "(none)"}`);
            break;
        case "who":
            console.log(`\n[system] users in ${obj.room}: ${obj.users.join(", ") || "(none)"}`);
            break;
        default:
            console.log("\n[unknown]", obj);
    }
    rl.prompt();
});

ws.on("close", () => {
    console.log("\nDisconnected");
    process.exit(0);
});
ws.on("error", (err) => console.error("WebSocket error:", err));

rl.on("line", (line) => {
    const trimmed = line.trim();
    if (!trimmed) { rl.prompt(); return; }
    if (trimmed.toLowerCase() === "exit") { ws.close(); rl.close(); return; }

    // Shortcuts:
    // If user types "/join room" or "/leave room" or "/name name" this is raw slash command
    // If user types "@room message", we'll convert to a JSON message for that room
    if (trimmed.startsWith("@")) {
        // @room message
        const m = trimmed.slice(1).split(/\s+/);
        const room = m.shift();
        const text = m.join(" ");
        const obj = { type: "message", room, text };
        ws.send(JSON.stringify(obj));
        rl.prompt();
        return;
    }

    // Otherwise send raw line (server will treat plain text as message to lobby if joined)
    ws.send(trimmed);
    rl.prompt();
});
