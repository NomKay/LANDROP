// In-memory radar registry (TANPA DATABASE) untuk warm instance Vercel
const TTL_MS = 20 * 1000;
const networks = new Map(); // networkIp -> Map<peerId, deviceInfo>

function normalizeIp(rawIp) {
  if (!rawIp) return 'unknown';
  let ip = String(rawIp).trim();
  if (ip.includes(',')) ip = ip.split(',')[0].trim();
  if (ip.startsWith('::ffff:')) ip = ip.slice(7);
  if (ip === '::1') ip = '127.0.0.1';
  return ip;
}

function getNetworkIp(req) {
  return normalizeIp(
    req.headers['cf-connecting-ip'] ||
    req.headers['x-forwarded-for'] ||
    req.headers['x-real-ip'] ||
    (req.socket && req.socket.remoteAddress) ||
    ''
  );
}

function pruneNetwork(netIp) {
  const map = networks.get(netIp);
  if (!map) return new Map();
  const now = Date.now();
  for (const [id, entry] of map.entries()) {
    if (now - entry.lastSeen > TTL_MS) {
      map.delete(id);
    }
  }
  if (map.size === 0) {
    networks.delete(netIp);
    return new Map();
  }
  return map;
}

function readJsonBody(req) {
  return new Promise((resolve) => {
    if (req.body && typeof req.body === 'object') {
      resolve(req.body);
      return;
    }
    let raw = '';
    req.on('data', (chunk) => {
      raw += chunk;
      if (raw.length > 64 * 1024) req.destroy();
    });
    req.on('end', () => {
      if (!raw) {
        resolve({});
        return;
      }
      try {
        resolve(JSON.parse(raw));
      } catch {
        resolve({});
      }
    });
    req.on('error', () => resolve({}));
  });
}

function buildList(map, excludeId) {
  const list = [];
  for (const entry of map.values()) {
    if (entry.id === excludeId) continue;
    if (!entry.radarVisible) continue;
    list.push({
      id: entry.id,
      code: entry.code,
      ip: entry.ip,
      device: entry.device,
      deviceType: entry.deviceType,
      busy: Boolean(entry.busy),
      lastSeen: entry.lastSeen
    });
  }
  return list;
}

module.exports = async (req, res) => {
  res.setHeader('Content-Type', 'application/json; charset=utf-8');
  res.setHeader('Cache-Control', 'no-store');
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET,POST,DELETE,OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');

  if (req.method === 'OPTIONS') {
    res.statusCode = 204;
    res.end();
    return;
  }

  const netIp = getNetworkIp(req);
  const url = new URL(req.url || '/api/radar', 'http://localhost');

  if (req.method === 'GET') {
    const excludeId = url.searchParams.get('id') || '';
    const map = pruneNetwork(netIp);
    res.statusCode = 200;
    res.end(JSON.stringify({
      ok: true,
      networkIp: netIp,
      devices: buildList(map, excludeId),
      timestamp: Date.now()
    }));
    return;
  }

  const body = await readJsonBody(req);
  const id = String(body.id || url.searchParams.get('id') || '').trim();

  if (req.method === 'DELETE') {
    const map = networks.get(netIp);
    if (map && id) {
      map.delete(id);
      if (map.size === 0) networks.delete(netIp);
    }
    res.statusCode = 200;
    res.end(JSON.stringify({ ok: true }));
    return;
  }

  if (req.method === 'POST') {
    if (!id) {
      res.statusCode = 400;
      res.end(JSON.stringify({ ok: false, message: 'ID perangkat wajib diisi.' }));
      return;
    }

    if (body.action === 'leave') {
      const map = networks.get(netIp);
      if (map) {
        map.delete(id);
        if (map.size === 0) networks.delete(netIp);
      }
      res.statusCode = 200;
      res.end(JSON.stringify({ ok: true, devices: [] }));
      return;
    }

    let map = pruneNetwork(netIp);
    if (!networks.has(netIp)) {
      map = new Map();
      networks.set(netIp, map);
    }

    const entry = {
      id: id.slice(0, 80),
      code: String(body.code || '').replace(/\D/g, '').slice(0, 4) || '0000',
      ip: String(body.ip || '').trim().slice(0, 64) || String(body.code || '').slice(0, 4),
      device: String(body.device || 'Perangkat Jaringan').trim().slice(0, 32),
      deviceType: ['mobile', 'tablet', 'laptop', 'desktop'].includes(body.deviceType)
        ? body.deviceType
        : 'desktop',
      radarVisible: body.radarVisible !== false,
      busy: Boolean(body.busy),
      lastSeen: Date.now()
    };

    map.set(entry.id, entry);

    res.statusCode = 200;
    res.end(JSON.stringify({
      ok: true,
      networkIp: netIp,
      devices: buildList(map, entry.id),
      timestamp: Date.now()
    }));
    return;
  }

  res.statusCode = 405;
  res.end(JSON.stringify({ ok: false, message: 'Method tidak didukung.' }));
};
