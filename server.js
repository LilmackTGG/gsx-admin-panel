const express    = require('express');
const cors       = require('cors');
const path       = require('path');
const { Rcon }   = require('rcon-client');

const app  = express();
const PORT = process.env.PORT || 3000;

// ── ENV ─────────────────────────────────────────────────────────────────────
const ADMIN_KEY    = process.env.ADMIN_KEY    || '';
const API_KEY      = process.env.API_KEY      || '';
const RCON_HOST    = process.env.RCON_HOST    || '';
const RCON_PORT    = parseInt(process.env.RCON_PORT || '28016');
const RCON_PASS    = process.env.RCON_PASSWORD || '';

app.use(cors());
app.use(express.json({ limit: '10mb' }));
app.use(express.static(path.join(__dirname, 'public')));

// ── STATE ────────────────────────────────────────────────────────────────────
const snapshots = {};   // serverKey -> latest data snapshot
const sseClients = {};  // serverKey -> Set of SSE response objects

function getClients(key) {
    if (!sseClients[key]) sseClients[key] = new Set();
    return sseClients[key];
}

function broadcast(key, data) {
    const payload = `data: ${JSON.stringify(data)}\n\n`;
    getClients(key).forEach(c => { try { c.write(payload); } catch(_){} });
}

// ── RCON ─────────────────────────────────────────────────────────────────────
let rcon = null;
let rconReady = false;

async function connectRcon() {
    if (!RCON_HOST || !RCON_PASS) {
        console.log('[RCON] No RCON credentials set — admin commands disabled.');
        return;
    }
    try {
        rcon = new Rcon({ host: RCON_HOST, port: RCON_PORT, password: RCON_PASS });
        await rcon.connect();
        rconReady = true;
        console.log(`[RCON] Connected to ${RCON_HOST}:${RCON_PORT}`);
        rcon.on('end', () => {
            rconReady = false;
            console.log('[RCON] Disconnected. Reconnecting in 10s…');
            setTimeout(connectRcon, 10000);
        });
    } catch(e) {
        console.error('[RCON] Connection failed:', e.message);
        setTimeout(connectRcon, 15000);
    }
}

async function sendRcon(cmd) {
    if (!rconReady || !rcon) return { ok: false, error: 'RCON not connected' };
    try {
        const result = await rcon.send(cmd);
        return { ok: true, result };
    } catch(e) {
        return { ok: false, error: e.message };
    }
}

connectRcon();

// ── MIDDLEWARE ───────────────────────────────────────────────────────────────
function requireApiKey(req, res, next) {
    if (!API_KEY) return next();
    if (req.headers['x-api-key'] === API_KEY) return next();
    return res.status(401).json({ error: 'Invalid API key' });
}

function requireAdminKey(req, res, next) {
    if (!ADMIN_KEY) return next();
    const key = req.headers['x-admin-key'] || req.query.adminKey;
    if (key === ADMIN_KEY) return next();
    return res.status(401).json({ error: 'Unauthorized' });
}

// ── DATA INGESTION (from plugin) ─────────────────────────────────────────────
app.post('/data', requireApiKey, (req, res) => {
    const key  = req.headers['x-server-key'] || 'default';
    const data = req.body;
    if (!data?.serverName) return res.status(400).json({ error: 'Invalid payload' });
    snapshots[key] = data;
    broadcast(key, data);
    res.json({ ok: true });
});

// Legacy heatmap route (backwards compat with LivingNPC)
app.post('/heatmap', requireApiKey, (req, res) => {
    const key = req.headers['x-server-key'] || req.headers['x-api-key'] || 'default';
    if (req.body) { snapshots[key] = { ...snapshots[key], ...req.body }; broadcast(key, snapshots[key]); }
    res.json({ ok: true });
});

// ── SSE STREAM ───────────────────────────────────────────────────────────────
app.get('/stream', (req, res) => {
    const key = req.query.key || 'default';
    res.set({ 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive' });
    res.flushHeaders();
    if (snapshots[key]) res.write(`data: ${JSON.stringify(snapshots[key])}\n\n`);
    getClients(key).add(res);
    req.on('close', () => getClients(key).delete(res));
});

// ── SERVER LIST ───────────────────────────────────────────────────────────────
app.get('/servers', (req, res) => {
    res.json(Object.keys(snapshots).map(key => ({
        key,
        serverName  : snapshots[key].serverName,
        playerCount : snapshots[key].playerCount ?? 0,
        maxPlayers  : snapshots[key].maxPlayers  ?? 0,
        fps         : snapshots[key].fps         ?? 0,
        updatedAt   : snapshots[key].timestamp
    })));
});

app.get('/snapshot', (req, res) => {
    const key = req.query.key || 'default';
    if (!snapshots[key]) return res.status(404).json({ error: 'No data' });
    res.json(snapshots[key]);
});

// ── RCON STATUS ───────────────────────────────────────────────────────────────
app.get('/rcon/status', requireAdminKey, (req, res) => {
    res.json({ connected: rconReady, host: RCON_HOST, port: RCON_PORT });
});

// ── ADMIN ACTIONS ─────────────────────────────────────────────────────────────

app.post('/admin/kick', requireAdminKey, async (req, res) => {
    const { steamId, name, reason = 'Kicked by admin' } = req.body;
    const target = steamId || name;
    if (!target) return res.status(400).json({ error: 'steamId or name required' });
    const r = await sendRcon(`kick ${target} ${reason}`);
    res.json(r);
});

app.post('/admin/ban', requireAdminKey, async (req, res) => {
    const { steamId, name, duration = '0', reason = 'Banned by admin' } = req.body;
    const target = steamId || name;
    if (!target) return res.status(400).json({ error: 'steamId or name required' });
    // duration '0' = permanent in Rust
    const r = await sendRcon(`ban ${target} ${duration} ${reason}`);
    res.json(r);
});

app.post('/admin/teleport', requireAdminKey, async (req, res) => {
    const { name, x, y, z } = req.body;
    if (!name) return res.status(400).json({ error: 'name required' });
    const cmd = (x !== undefined) ? `teleport ${name} ${x} ${y} ${z}` : `teleport ${name}`;
    const r = await sendRcon(cmd);
    res.json(r);
});

app.post('/admin/give', requireAdminKey, async (req, res) => {
    const { name, item, amount = 1 } = req.body;
    if (!name || !item) return res.status(400).json({ error: 'name and item required' });
    const r = await sendRcon(`inventory.give ${name} ${item} ${amount}`);
    res.json(r);
});

app.post('/admin/spectate', requireAdminKey, async (req, res) => {
    const { adminName, targetName } = req.body;
    if (!targetName) return res.status(400).json({ error: 'targetName required' });
    const r = await sendRcon(`spectate ${targetName}`);
    res.json(r);
});

app.post('/admin/say', requireAdminKey, async (req, res) => {
    const { message } = req.body;
    if (!message) return res.status(400).json({ error: 'message required' });
    const r = await sendRcon(`say ${message}`);
    res.json(r);
});

app.post('/admin/rcon', requireAdminKey, async (req, res) => {
    const { command } = req.body;
    if (!command) return res.status(400).json({ error: 'command required' });
    const r = await sendRcon(command);
    res.json(r);
});

// ── START ─────────────────────────────────────────────────────────────────────
app.listen(PORT, () => {
    console.log(`[GSX Admin Panel] Running at http://localhost:${PORT}`);
    console.log(`[GSX Admin Panel] Admin actions: ${ADMIN_KEY ? 'PROTECTED' : 'UNPROTECTED (set ADMIN_KEY!)'}`);
    console.log(`[GSX Admin Panel] RCON: ${RCON_HOST ? `${RCON_HOST}:${RCON_PORT}` : 'NOT CONFIGURED'}`);
});
