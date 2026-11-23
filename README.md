# Aira PvP 1v1 RelayServer

Lightweight Node.js WebSocket relay server for **Project Aira 2.0** Online PvP (6-digit room codes, up to 2 players per room, automatic room cleanup and heartbeat ping/pong).

## 1. Run Locally

```bash
cd RelayServer
npm install
npm start
```

Default URL: `ws://127.0.0.1:8090` (or `ws://<LAN_IP>:8090` for devices on the same Wi-Fi).

Health check HTTP endpoint: `GET http://127.0.0.1:8090/`

## 2. Test Over the Internet with ngrok

```bash
ngrok http 8090
```

Copy the forwarding domain shown by ngrok (e.g. `https://abcd-1234.ngrok-free.app`) and replace `https://` with `wss://`:
`wss://abcd-1234.ngrok-free.app`

Paste that URL directly into the **Relay Server URL** input field in Tab 2 (`ONLINE MÃ PHÒNG 6 SỐ`) inside the game (saved automatically in `PlayerPrefs`).

*(Alternative: `ngrok tcp 8090` -> `ws://<host>:<port>`)*

## 3. One-Click Cloud Deploy (Render / Railway)

### Render.com
1. Push `RelayServer/` to GitHub (or connect your repo with Root Directory = `RelayServer`).
2. Create a **New Web Service**:
   - **Build Command:** `npm install`
   - **Start Command:** `npm start`
3. Once deployed, use your service URL with `wss://` (e.g. `wss://aira-relay.onrender.com`).

### Railway.app
1. Create a **New Project** -> **Deploy from GitHub repo** (set Root Directory to `RelayServer`).
2. Railway automatically detects `package.json` and runs `npm start` on `process.env.PORT`.
3. Enable a public domain and connect from the game using `wss://<your-railway-domain>`.
