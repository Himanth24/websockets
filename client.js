// client.js
import fetch from "node-fetch";
import readline from "readline";
import WebSocket from "ws";

const LOGIN_URL = process.env.LOGIN_URL || "http://localhost:8080/login";
const WS_URL = process.env.WS_URL || "ws://localhost:8080";

// -------- Step 1: LOGIN and get cookie --------
async function login() {
    const res = await fetch(LOGIN_URL, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
            username: "test",
            password: "password123"
        })
    });

    if (!res.ok) {
        console.error("Login failed:", await res.text());
        process.exit(1);
    }

    const setCookie = res.headers.get("set-cookie");
    if (!setCookie) {
        console.error("No cookie returned from login");
        process.exit(1);
    }

    // Extract only the cookie key=value part (ignore HttpOnly, Path, etc.)
    const sessionCookie = setCookie.split(";")[0];
    return sessionCookie;
}

// -------- Step 2: Connect WS with the cookie --------
async function start() {
    const sessionCookie = await login();
    console.log("Received session cookie:", sessionCookie);

    const ws = new WebSocket(WS_URL, {
        headers: {
            Cookie: sessionCookie
        },
        handshakeTimeout: 5000
    });

    const rl = readline.createInterface({ input: process.stdin, output: process.stdout });
    rl.setPrompt("You: ");

    ws.on("open", () => {
        console.log("Connected to", WS_URL);
        rl.prompt();
    });

    ws.on("message", (data) => {
        let obj;
        try { obj = JSON.parse(data.toString()); }
        catch { console.log("\nServer:", data.toString()); rl.prompt(); return; }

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
        console.log("Disconnected");
        process.exit(0);
    });
    ws.on("error", (err) => console.error("WebSocket error:", err));

    rl.on("line", (line) => {
        const trimmed = line.trim();
        if (!trimmed) { rl.prompt(); return; }
        if (trimmed.toLowerCase() === "exit") { ws.close(); rl.close(); return; }

        // @room message
        if (trimmed.startsWith("@")) {
            const m = trimmed.slice(1).split(/\s+/);
            const room = m.shift();
            const text = m.join(" ");
            const obj = { type: "message", room, text };
            ws.send(JSON.stringify(obj));
            rl.prompt();
            return;
        }

        // otherwise plain text → lobby
        ws.send(trimmed);
        rl.prompt();
    });
}

start();
