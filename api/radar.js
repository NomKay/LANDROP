// In-memory radar registry (tanpa database)
// Catatan: pada lingkungan serverless (Vercel), memori bertahan selama instance warm.
const radarNetworks = new Map(); // netKey -> Map<deviceId, entry>
const TTL_MS = 25000;

function normalizeIp(rawIp) {
  if (!rawIp) return 'unknown';
  let ip = String(rawIp).trim();
  if (ip.includes(',')) ip = ip.split(',')[0].trim();
  if (ip.startsWith('::ffff:')) ip = ip.slice(7);
  if (ip === '::1') ip = '127.0.0.1';
  return ip;
}

function getNetKey(req) {
  return normalizeIp(
    req.headers['cf-connecting-ip'] ||
    req.headers['x-forwarded-for'] ||
    req.headers['x-real-ip'] ||
    (req.socket && req.socket.remoteAddress) ||
    ''
  );
}

function pruneNetwork(netKey) {
  const peers = radarNetworks.get(netKey);
  if (!peers) return [];
  const now = Date.now();
  for (const [id, entry] of peers.entries()) {
    if (now - entry.lastSeen > TTL_MS) {
      peers.delete(id);
    }
  }
  if (peers.size === 0) {
    radarNetworks.delete(netKey);
    return [];
  }
  return Array.from(peers.values());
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
      if (raw.length > 16384) raw = '';
    });
    req.on('end', () => {
      try {
        resolve(raw ? JSON.parse(raw) : {});
      } catch {
        resolve({});
      }
    });
    req.on('error', () => resolve({}));
  });
}

module.exports = async (req, res) => {
  res.setHeader('Content-Type', 'application/json; charset=utf-8');
  res.setHeader('Cache-Control', 'no-store');
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');

  if (req.method === 'OPTIONS') {
    res.statusCode = 204;
    res.end();
    return;
  }

  const netKey = getNetKey(req);
  const url = new URL(req.url || '/api/radar', 'http://localhost');
  const selfId = String(url.searchParams.get('id') || '').trim();

  if (req.method === 'POST') {
    const body = await readJsonBody(req);
    const id = String(body.id || '').trim().slice(0, 64);

    if (id) {
      if (!radarNetworks.has(netKey)) {
        radarNetworks.set(netKey, new Map());
      }
      const peers = radarNetworks.get(netKey);

      if (body.action === 'leave' || body.radarVisible === false) {
        peers.delete(id);
      } else {
        peers.set(id, {
          id,
          code: String(body.code || id.slice(0, 4)).trim().toUpperCase().slice(0, 8),
          ip: String(body.localIp || body.code || id.slice(0, 4)).trim().slice(0, 48),
          device: String(body.device || 'Perangkat Jaringan').trim().slice(0, 32),
          deviceType: String(body.deviceType || 'desktop').trim().slice(0, 16),
          busy: Boolean(body.busy),
          lastSeen: Date.now()
        });
      }
    }

    const list = pruneNetwork(netKey).filter((item) => item.id !== (id || selfId));
    res.statusCode = 200;
    res.end(JSON.stringify({ netKey, devices: list, count: list.length }));
    return;
  }

  const list = pruneNetwork(netKey).filter((item) => item.id !== selfId);
  res.statusCode = 200;
  res.end(JSON.stringify({ netKey, devices: list, count: list.length }));
};
