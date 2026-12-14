/**
 * Live Interactive Distributed Computing Dashboard & Backend (Node.js stdlib only)
 * Mirrors the Python prototype (src/) so you can run & visually demonstrate
 * the entire Spotify Distributed System in a browser with zero dependencies.
 *
 * Run: node web/server.js
 * Open: http://localhost:8080
 */

const http = require("http");
const fs = require("fs");
const path = require("path");
const crypto = require("crypto");

const PORT = Number(process.env.PORT || 8080);
const JWT_SECRET = "spotify-distributed-demo-key-2026";
const PII_SALT = "gdpr-ccpa-salted-pseudonym-v1";
const ENC_KEY = crypto.createHash("sha256").update("spotify-aes256-master-key").digest();

// --- Catalog ---
const CATALOG = [
  { track_id: "trk_001", title: "Midnight Pulse", artist: "Nova Synth", genre: "electronic", bpm: 124, energy: 0.85, valence: 0.72 },
  { track_id: "trk_002", title: "Velvet Horizon", artist: "Luna Echo", genre: "indie", bpm: 98, energy: 0.55, valence: 0.64 },
  { track_id: "trk_003", title: "Neon Drift", artist: "Nova Synth", genre: "electronic", bpm: 128, energy: 0.90, valence: 0.78 },
  { track_id: "trk_004", title: "Golden Hour Rain", artist: "Sora & The Pines", genre: "acoustic", bpm: 84, energy: 0.35, valence: 0.58 },
  { track_id: "trk_005", title: "Bassline Orbit", artist: "Kairo Beats", genre: "hiphop", bpm: 95, energy: 0.82, valence: 0.61 },
  { track_id: "trk_006", title: "Starlight Cinema", artist: "Luna Echo", genre: "indie", bpm: 102, energy: 0.60, valence: 0.70 },
  { track_id: "trk_007", title: "Solar Flare", artist: "Vektor", genre: "electronic", bpm: 132, energy: 0.94, valence: 0.80 },
  { track_id: "trk_008", title: "Quiet Espresso", artist: "Miles & Co", genre: "jazz", bpm: 76, energy: 0.28, valence: 0.52 },
  { track_id: "trk_009", title: "Urban Mirage", artist: "Kairo Beats", genre: "hiphop", bpm: 92, energy: 0.79, valence: 0.55 },
  { track_id: "trk_010", title: "Blue Velvet Night", artist: "Miles & Co", genre: "jazz", bpm: 80, energy: 0.32, valence: 0.48 },
];

// --- Security Helpers ---
function b64url(buf) {
  return Buffer.from(buf).toString("base64").replace(/=/g, "").replace(/\+/g, "-").replace(/\//g, "_");
}

function encryptAES256GCM(plaintext, aad) {
  const iv = crypto.randomBytes(12);
  const cipher = crypto.createCipheriv("aes-256-gcm", ENC_KEY, iv);
  cipher.setAAD(Buffer.from(aad));
  const ct = Buffer.concat([cipher.update(plaintext, "utf8"), cipher.final()]);
  const tag = cipher.getAuthTag();
  return `aes256gcm:${b64url(iv)}:${b64url(ct)}:${b64url(tag)}`;
}

function decryptAES256GCM(encoded, aad) {
  const [, ivB64, ctB64, tagB64] = encoded.split(":");
  const decipher = crypto.createDecipheriv("aes-256-gcm", ENC_KEY, Buffer.from(ivB64, "base64url"));
  decipher.setAAD(Buffer.from(aad));
  decipher.setAuthTag(Buffer.from(tagB64, "base64url"));
  return Buffer.concat([decipher.update(Buffer.from(ctB64, "base64url")), decipher.final()]).toString("utf8");
}

function pseudonymize(userId) {
  return "usr_" + crypto.createHmac("sha256", PII_SALT).update(userId).digest("hex").slice(0, 16);
}

function issueJWT(userId, role, pid) {
  const now = Math.floor(Date.now() / 1000);
  const header = b64url(JSON.stringify({ alg: "HS256", typ: "JWT" }));
  const payload = b64url(JSON.stringify({ sub: userId, role, pid, iat: now, exp: now + 3600, jti: crypto.randomBytes(8).toString("hex") }));
  const sig = b64url(crypto.createHmac("sha256", JWT_SECRET).update(`${header}.${payload}`).digest());
  return `${header}.${payload}.${sig}`;
}

function verifyJWT(token) {
  const parts = (token || "").split(".");
  if (parts.length !== 3) throw new Error("Invalid JWT format");
  const [h, p, s] = parts;
  const expected = b64url(crypto.createHmac("sha256", JWT_SECRET).update(`${h}.${p}`).digest());
  if (s !== expected) throw new Error("Invalid JWT signature");
  const claims = JSON.parse(Buffer.from(p, "base64url").toString("utf8"));
  if (state.revokedJtis.has(claims.jti)) throw new Error("Token revoked (GDPR erased / logged out)");
  return claims;
}

// --- Distributed System State ---
const state = {
  users: new Map(),
  revokedJtis: new Set(),
  pods: [
    { id: "stream-pod-1", healthy: true, requests: 0 },
    { id: "stream-pod-2", healthy: true, requests: 0 },
    { id: "stream-pod-3", healthy: true, requests: 0 },
  ],
  rrIndex: 0,
  storageNodes: [
    { id: "node-1", healthy: true, reads: 0, objects: 10 },
    { id: "node-2", healthy: true, reads: 0, objects: 10 },
    { id: "node-3", healthy: true, reads: 0, objects: 10 },
    { id: "node-4", healthy: true, reads: 0, objects: 10 },
  ],
  partitions: Array.from({ length: 8 }, (_, i) => ({ id: i, count: 0 })),
  recentEvents: [],
  trackPlays: Object.fromEntries(CATALOG.map((t) => [t.track_id, 0])),
  userGenreAffinity: new Map(),
  userTrackAffinity: new Map(),
  recCache: new Map(),
  metrics: {
    totalRequests: 0,
    failoverRoutes: 0,
    storageFailovers: 0,
    cacheHits: 0,
    cacheMisses: 0,
    datalakeBatches: 0,
    latenciesMs: [],
  },
};

// Seed default demo user
function seedDemoUser() {
  const userId = "u_000001";
  const pid = pseudonymize(userId);
  state.users.set("alex_listener", {
    userId,
    username: "alex_listener",
    role: "listener",
    pid,
    encryptedEmail: encryptAES256GCM("alex.rivera@example.com", userId),
    encryptedCountry: encryptAES256GCM("US", userId),
    deleted: false,
  });
}
seedDemoUser();

function selectHealthyPod() {
  for (let i = 0; i < state.pods.length; i++) {
    const idx = (state.rrIndex + i) % state.pods.length;
    if (state.pods[idx].healthy) {
      state.rrIndex = (idx + 1) % state.pods.length;
      if (i > 0) state.metrics.failoverRoutes++;
      return state.pods[idx];
    }
  }
  throw new Error("503 Service Unavailable: All streaming pods are down!");
}

function readFromReplicatedStorage(trackId) {
  const hash = crypto.createHash("md5").update(trackId).digest().readUInt32BE(0);
  const primaryIdx = hash % state.storageNodes.length;
  const replicaIdx = (primaryIdx + 1) % state.storageNodes.length;
  const candidates = [state.storageNodes[primaryIdx], state.storageNodes[replicaIdx]];
  for (let i = 0; i < candidates.length; i++) {
    if (candidates[i].healthy) {
      candidates[i].reads++;
      if (i > 0) state.metrics.storageFailovers++;
      return { nodeId: candidates[i].id, failover: i > 0 };
    }
  }
  throw new Error("500 Storage Unavailable: Both primary and replica nodes are down!");
}

function processPlayback(pid, track, action, region) {
  const partIdx = crypto.createHash("md5").update(pid).digest().readUInt32BE(0) % state.partitions.length;
  state.partitions[partIdx].count++;
  const offset = state.partitions[partIdx].count;

  const weight = action === "like" ? 3 : action === "skip" ? -0.5 : 1;
  if (!state.userGenreAffinity.has(pid)) state.userGenreAffinity.set(pid, {});
  if (!state.userTrackAffinity.has(pid)) state.userTrackAffinity.set(pid, {});
  const gMap = state.userGenreAffinity.get(pid);
  const tMap = state.userTrackAffinity.get(pid);
  gMap[track.genre] = (gMap[track.genre] || 0) + weight;
  tMap[track.track_id] = (tMap[track.track_id] || 0) + weight;

  if (action !== "skip") {
    state.trackPlays[track.track_id] = (state.trackPlays[track.track_id] || 0) + 1;
  }

  const totalEvents = state.partitions.reduce((s, p) => s + p.count, 0);
  if (totalEvents % 10 === 0) state.metrics.datalakeBatches++;

  const ev = {
    ts: new Date().toLocaleTimeString(),
    pid,
    track_id: track.track_id,
    title: track.title,
    genre: track.genre,
    action,
    region,
    partition: partIdx,
    offset,
  };
  state.recentEvents.unshift(ev);
  if (state.recentEvents.length > 25) state.recentEvents.pop();
  return { partition: partIdx, offset };
}

function getRecommendations(pid) {
  const now = Date.now();
  const cached = state.recCache.get(pid);
  if (cached && now - cached.ts < 8000) {
    state.metrics.cacheHits++;
    return { source: "redis-cache (HIT)", items: cached.items };
  }
  state.metrics.cacheMisses++;
  const gMap = state.userGenreAffinity.get(pid) || {};
  const scored = CATALOG.map((t) => {
    const genreScore = (gMap[t.genre] || 0) * 0.5;
    const trendScore = Math.log1p(state.trackPlays[t.track_id] || 0) * 0.4;
    const score = +(genreScore + trendScore + t.energy * 0.3).toFixed(2);
    return {
      ...t,
      score,
      reason: genreScore > 0 ? `Matches your ${t.genre} affinity` : "Trending globally",
    };
  }).sort((a, b) => b.score - a.score).slice(0, 5);

  state.recCache.set(pid, { ts: now, items: scored });
  return { source: "realtime-engine (MISS)", items: scored };
}

function readBody(req) {
  return new Promise((resolve) => {
    let data = "";
    req.on("data", (c) => (data += c));
    req.on("end", () => {
      try { resolve(data ? JSON.parse(data) : {}); } catch { resolve({}); }
    });
  });
}

function sendJSON(res, code, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(code, {
    "Content-Type": "application/json",
    "X-Content-Type-Options": "nosniff",
  });
  res.end(body);
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, `http://localhost:${PORT}`);
  const p = url.pathname;

  if (req.method === "GET" && p === "/") {
    const html = fs.readFileSync(path.join(__dirname, "index.html"), "utf8");
    res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
    return res.end(html);
  }

  try {
    if (req.method === "GET" && p === "/api/state") {
      const sortedLat = [...state.metrics.latenciesMs].sort((a, b) => a - b);
      const p50 = sortedLat.length ? sortedLat[Math.floor(sortedLat.length * 0.5)] : 0;
      const p95 = sortedLat.length ? sortedLat[Math.floor(sortedLat.length * 0.95)] : 0;
      const trending = CATALOG.map((t) => ({ ...t, plays: state.trackPlays[t.track_id] || 0 }))
        .sort((a, b) => b.plays - a.plays)
        .slice(0, 5);
      return sendJSON(res, 200, {
        catalog: CATALOG,
        pods: state.pods,
        storageNodes: state.storageNodes,
        partitions: state.partitions,
        recentEvents: state.recentEvents,
        trending,
        metrics: {
          ...state.metrics,
          p50_ms: +p50.toFixed(2),
          p95_ms: +p95.toFixed(2),
          latenciesMs: undefined,
        },
      });
    }

    if (req.method === "POST" && p === "/api/login") {
      const { username = "alex_listener" } = await readBody(req);
      let user = state.users.get(username);
      if (!user || user.deleted) {
        const userId = `u_${String(state.users.size + 1).padStart(6, "0")}`;
        user = {
          userId,
          username,
          role: "listener",
          pid: pseudonymize(userId),
          encryptedEmail: encryptAES256GCM(`${username}@example.com`, userId),
          encryptedCountry: encryptAES256GCM("US", userId),
          deleted: false,
        };
        state.users.set(username, user);
      }
      const token = issueJWT(user.userId, user.role, user.pid);
      return sendJSON(res, 200, {
        token,
        username: user.username,
        role: user.role,
        pseudonym_id: user.pid,
        encrypted_email_sample: user.encryptedEmail.slice(0, 48) + "...",
      });
    }

    if (req.method === "POST" && p === "/api/stream") {
      const t0 = performance.now();
      const claims = verifyJWT((req.headers.authorization || "").replace("Bearer ", ""));
      const { track_id, action = "play", region = "us-east" } = await readBody(req);
      const track = CATALOG.find((t) => t.track_id === track_id) || CATALOG[0];
      const pod = selectHealthyPod();
      pod.requests++;
      const storage = readFromReplicatedStorage(track.track_id);
      const broker = processPlayback(claims.pid, track, action, region);
      state.recCache.delete(claims.pid);
      const lat = performance.now() - t0;
      state.metrics.totalRequests++;
      state.metrics.latenciesMs.push(lat);
      if (state.metrics.latenciesMs.length > 500) state.metrics.latenciesMs.shift();
      return sendJSON(res, 200, {
        track: track.title,
        action,
        pod: pod.id,
        storageNode: storage.nodeId,
        storageFailover: storage.failover,
        partition: broker.partition,
        offset: broker.offset,
        latencyMs: +lat.toFixed(2),
      });
    }

    if (req.method === "GET" && p === "/api/recommendations") {
      const claims = verifyJWT((req.headers.authorization || "").replace("Bearer ", ""));
      return sendJSON(res, 200, getRecommendations(claims.pid));
    }

    if (req.method === "POST" && p === "/api/chaos/pod") {
      const { id } = await readBody(req);
      const pod = state.pods.find((x) => x.id === id);
      if (pod) pod.healthy = !pod.healthy;
      return sendJSON(res, 200, { pods: state.pods });
    }

    if (req.method === "POST" && p === "/api/chaos/storage") {
      const { id } = await readBody(req);
      const node = state.storageNodes.find((x) => x.id === id);
      if (node) node.healthy = !node.healthy;
      return sendJSON(res, 200, { storageNodes: state.storageNodes });
    }

    if (req.method === "POST" && p === "/api/scale") {
      const { delta = 1 } = await readBody(req);
      if (delta > 0 && state.pods.length < 8) {
        state.pods.push({ id: `stream-pod-${state.pods.length + 1}`, healthy: true, requests: 0 });
      } else if (delta < 0 && state.pods.length > 1) {
        state.pods.pop();
      }
      return sendJSON(res, 200, { pods: state.pods });
    }

    if (req.method === "POST" && p === "/api/load-burst") {
      const claims = verifyJWT((req.headers.authorization || "").replace("Bearer ", ""));
      const regions = ["us-east", "eu-central", "ap-south", "us-west"];
      const t0 = performance.now();
      let ok = 0;
      for (let i = 0; i < 150; i++) {
        const track = CATALOG[i % CATALOG.length];
        const pod = selectHealthyPod();
        pod.requests++;
        readFromReplicatedStorage(track.track_id);
        processPlayback(claims.pid, track, i % 4 === 0 ? "like" : "play", regions[i % regions.length]);
        state.metrics.totalRequests++;
        ok++;
      }
      const elapsed = Math.max(0.1, performance.now() - t0);
      state.metrics.latenciesMs.push(elapsed / 150);
      return sendJSON(res, 200, {
        requests: ok,
        elapsedMs: +elapsed.toFixed(2),
        throughputRps: Math.round((ok / elapsed) * 1000),
      });
    }

    if (req.method === "GET" && p === "/api/gdpr/export") {
      const claims = verifyJWT((req.headers.authorization || "").replace("Bearer ", ""));
      const user = [...state.users.values()].find((u) => u.userId === claims.sub);
      if (!user || user.deleted) throw new Error("User already erased");
      return sendJSON(res, 200, {
        compliance: "GDPR Article 15 / CCPA Right to Know",
        user_id: user.userId,
        username: user.username,
        decrypted_email: decryptAES256GCM(user.encryptedEmail, user.userId),
        decrypted_country: decryptAES256GCM(user.encryptedCountry, user.userId),
        pseudonym_id: user.pid,
        realtime_genre_affinity: state.userGenreAffinity.get(user.pid) || {},
      });
    }

    if (req.method === "DELETE" && p === "/api/gdpr/erase") {
      const claims = verifyJWT((req.headers.authorization || "").replace("Bearer ", ""));
      const user = [...state.users.values()].find((u) => u.userId === claims.sub);
      if (user) {
        user.deleted = true;
        user.encryptedEmail = "[ERASED]";
        user.encryptedCountry = "[ERASED]";
      }
      state.userGenreAffinity.delete(claims.pid);
      state.userTrackAffinity.delete(claims.pid);
      state.recCache.delete(claims.pid);
      state.revokedJtis.add(claims.jti);
      return sendJSON(res, 200, { status: "erased", compliance: "GDPR Article 17", token_revoked: true });
    }

    sendJSON(res, 404, { error: "Not found" });
  } catch (err) {
    sendJSON(res, 400, { error: err.message });
  }
});

server.listen(PORT, "127.0.0.1", () => {
  console.log(`Spotify Distributed Live Dashboard running at http://localhost:${PORT}`);
});
