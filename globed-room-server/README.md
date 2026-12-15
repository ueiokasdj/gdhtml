# Globed room server for the GD web port

Runs Globed's rooms (Global Room, created rooms, passcodes, teams, Death Link,
emotes...) on one server instead of inside a player's browser. Players connect
with a WebSocket, or with plain HTTP polling, which also works through the GD
relay (gd-webport-server1.vercel.app v2.5+) when a school network blocks it.

## Deploy on Render (free)
1. render.com > New > Web Service > connect GitHub and pick `ueiokasdj/gdhtml`.
   Set **Root Directory** to `globed-room-server`.
2. Settings:
   - Name: `aligd-globed` (the relay allows `aligd-globed*.onrender.com`)
   - Runtime: Node, Build: `npm install`, Start: `node server.js`, Plan: Free
3. When it's live, open `https://aligd-globed.onrender.com/?test=1`.
   It should say `"ok": true`.
4. In the game: Geode > Globed > settings > **Room server**:
   `https://aligd-globed.onrender.com` (or add
   `?globed-host=https://aligd-globed.onrender.com` to the page link).

Free Render servers sleep after 15 minutes with nobody on them and take up to
a minute to wake: Globed shows "Can't reach the room server, still trying"
meanwhile and connects by itself.

Other hosts work too (Railway, Fly.io, Glitch, a home PC): any place that runs
`node server.js` with the PORT environment variable. If the address isn't
`aligd-globed*.onrender.com`, add it to the relay with GD_PROXY_EXTRA_HOST.

## How players connect
1. WebSocket `wss://<host>/ws` (fastest)
2. Polling `POST https://<host>/poll` (if WebSockets are blocked)
3. Polling through the relay `https://gd-webport-server1.vercel.app/?url=https://<host>/poll`
   (if the server itself is blocked). Each poll is one relay request, about
   10 a second per player while in a level.
