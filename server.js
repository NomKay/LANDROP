const http = require('http');
const fs = require('fs');
const path = require('path');
const os = require('os');
const crypto = require('crypto');
const { WebSocketServer, WebSocket } = require('ws');

// Pterodactyl otomatis menginjeksi SERVER_PORT; hosting lain biasanya memakai PORT
const PORT = Number(process.env.SERVER_PORT || process.env.PORT) || 3000;
const HOST = '0.0.0.0';
const PUBLIC_DIR = path.join(__dirname, 'public');

// ============================================================
// IN-MEMORY STATE (TANPA DATABASE)
// ============================================================
const clients = new Map();         // clientId -> { id, publicIp, localIp, code, device, ws, peerId, isAlive }
const pendingRequests = new Map(); // requestId -> { fromId, toId, createdAt }

// ============================================================
// HELPER UTILITIES
// ============================================================
function normalizeIp(rawIp) {
  if (!rawIp) return 'unknown';
  let ip = String(rawIp).trim();
  if (ip.includes(',')) ip = ip.split(',')[0].trim();
  if (ip.startsWith('::ffff:')) ip = ip.slice(7);
  if (ip === '::1') ip = '127.0.0.1';
  return ip;
}

function normalizeTarget(val) {
  return String(val || '').trim().toLowerCase();
}

function getRequestIp(req) {
  return normalizeIp(
    req.headers['cf-connecting-ip'] ||
    req.headers['x-forwarded-for'] ||
    req.headers['x-real-ip'] ||
    (req.socket && req.socket.remoteAddress) ||
    ''
  );
}

function getLocalLanIps() {
  const interfaces = os.networkInterfaces();
  const ips = [];
  for (const name of Object.keys(interfaces)) {
    for (const iface of interfaces[name] || []) {
      if (iface.family === 'IPv4' && !iface.internal) {
        ips.push(iface.address);
      }
    }
  }
  return ips;
}

function sendJson(ws, payload) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(payload));
  }
}

function getDeviceName(userAgent) {
  const ua = String(userAgent || '');
  if (/android/i.test(ua)) return 'Perangkat Android';
  if (/iphone/i.test(ua)) return 'iPhone';
  if (/ipad/i.test(ua)) return 'iPad';
  if (/windows/i.test(ua)) return 'PC Windows';
  if (/macintosh|mac os/i.test(ua)) return 'Mac';
  if (/linux/i.test(ua)) return 'PC Linux';
  return 'Perangkat Jaringan';
}

function generateShortCode() {
  let code = '';
  do {
    code = String(crypto.randomInt(1000, 9999));
  } while (Array.from(clients.values()).some((c) => c.code === code));
  return code;
}

function cleanupPendingForClient(clientId) {
  for (const [reqId, req] of pendingRequests.entries()) {
    if (req.fromId === clientId || req.toId === clientId) {
      pendingRequests.delete(reqId);
    }
  }
}

function detachPeer(client, notifyReason) {
  if (!client || !client.peerId) return;
  const peer = clients.get(client.peerId);
  client.peerId = null;
  if (peer && peer.peerId === client.id) {
    peer.peerId = null;
    sendJson(peer.ws, {
      type: 'peer_disconnected',
      reason: notifyReason || 'Koneksi diputus oleh perangkat lawan.',
      peerIp: getDisplayAddress(client)
    });
  }
  broadcastRadar(client.publicIp);
}

// Kirim daftar radar ke semua perangkat dalam 1 jaringan (IP publik sama)
function broadcastRadar(netKey) {
  const group = Array.from(clients.values()).filter((c) => c.publicIp === netKey);
  for (const me of group) {
    sendJson(me.ws, {
      type: 'radar_list',
      devices: group
        .filter((c) => c !== me && c.radarVisible)
        .map((c) => ({ id: c.id, code: c.code, ip: getDisplayAddress(c), device: c.device, busy: Boolean(c.peerId) }))
    });
  }
}

function getDisplayAddress(client) {
  return client.localIp || client.code;
}

function findTargetCandidates(sender, rawTarget) {
  const target = normalizeTarget(rawTarget);
  const allOthers = Array.from(clients.values()).filter((c) => c.id !== sender.id);

  // 1) Cocokkan berdasarkan IP Lokal / Kode Perangkat (prioritaskan 1 jaringan IP publik yang sama)
  const exactSameNetwork = allOthers.filter(
    (c) =>
      c.publicIp === sender.publicIp &&
      (normalizeTarget(c.localIp) === target ||
        normalizeTarget(c.code) === target ||
        normalizeTarget(c.id) === target)
  );
  if (exactSameNetwork.length > 0) return { list: exactSameNetwork, crossNetwork: false };

  // 2) Cocokkan jika user mengisi IP Publik jaringan yang sama
  if (target === normalizeTarget(sender.publicIp)) {
    const samePublic = allOthers.filter((c) => c.publicIp === sender.publicIp);
    if (samePublic.length > 0) return { list: samePublic, crossNetwork: false };
  }

  // 3) Cek apakah target ada tapi berbeda jaringan IP publik
  const otherNetwork = allOthers.filter(
    (c) =>
      normalizeTarget(c.localIp) === target ||
      normalizeTarget(c.code) === target ||
      normalizeTarget(c.publicIp) === target ||
      normalizeTarget(c.id) === target
  );
  if (otherNetwork.length > 0) return { list: otherNetwork, crossNetwork: true };

  return { list: [], crossNetwork: false };
}

// ============================================================
// HTTP SERVER (STATIC FILES + INFO API)
// ============================================================
const MIME_TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.ico': 'image/x-icon'
};

const server = http.createServer((req, res) => {
  const urlPath = (req.url || '/').split('?')[0];

  if ((urlPath === '/api/info' || urlPath === '/api/ip') && req.method === 'GET') {
    const clientIp = getRequestIp(req);
    res.writeHead(200, {
      'Content-Type': 'application/json; charset=utf-8',
      'Cache-Control': 'no-store'
    });
    res.end(
      JSON.stringify({
        mode: 'node',
        wsSupported: true,
        clientIp,
        serverIps: getLocalLanIps(),
        port: PORT,
        onlineCount: clients.size
      })
    );
    return;
  }

  const filePath = path.join(PUBLIC_DIR, urlPath === '/' ? 'index.html' : urlPath);
  const resolved = path.resolve(filePath);

  if (!resolved.startsWith(path.resolve(PUBLIC_DIR))) {
    res.writeHead(403, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('Akses ditolak');
    return;
  }

  fs.readFile(resolved, (err, data) => {
    if (err) {
      res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end('Halaman tidak ditemukan');
      return;
    }
    const ext = path.extname(resolved).toLowerCase();
    res.writeHead(200, {
      'Content-Type': MIME_TYPES[ext] || 'application/octet-stream',
      'Cache-Control': 'no-store'
    });
    res.end(data);
  });
});

// ============================================================
// WEBSOCKET SERVER (SIGNALING & REAL-TIME FILE RELAY)
// ============================================================
const wss = new WebSocketServer({
  server,
  maxPayload: 64 * 1024 * 1024
});

// Keep-alive agar koneksi WebSocket tidak diputus proxy Cloudflare/Nginx/Pterodactyl
const heartbeat = setInterval(() => {
  for (const client of clients.values()) {
    if (!client.isAlive) {
      client.ws.terminate();
      continue;
    }
    client.isAlive = false;
    try {
      client.ws.ping();
    } catch {}
  }
}, 10000); // deteksi perangkat hilang maks. ~20 detik

wss.on('close', () => clearInterval(heartbeat));

wss.on('connection', (ws, req) => {
  const clientId = crypto.randomBytes(4).toString('hex').toUpperCase();
  const publicIp = getRequestIp(req);
  const code = generateShortCode();
  const device = getDeviceName(req.headers['user-agent']);

  const client = {
    id: clientId,
    publicIp,
    localIp: '',
    code,
    device,
    radarVisible: false, // aktif setelah browser mengirim preferensinya
    ws,
    peerId: null,
    isAlive: true
  };
  clients.set(clientId, client);

  ws.on('pong', () => {
    client.isAlive = true;
  });

  sendJson(ws, {
    type: 'welcome',
    id: clientId,
    publicIp,
    code,
    device,
    port: PORT
  });

  ws.on('message', (data, isBinary) => {
    if (isBinary) {
      if (!client.peerId) return;
      const peer = clients.get(client.peerId);
      if (peer && peer.ws.readyState === WebSocket.OPEN) {
        peer.ws.send(data, { binary: true });
      }
      return;
    }

    let msg;
    try {
      msg = JSON.parse(data.toString('utf8'));
    } catch {
      sendJson(ws, { type: 'error', message: 'Format pesan tidak valid.' });
      return;
    }

    switch (msg.type) {
      case 'update_name': {
        const cleanName = String(msg.name || '').trim().slice(0, 32);
        if (cleanName) client.device = cleanName;
        broadcastRadar(client.publicIp);
        break;
      }

      case 'register_local_ip': {
        const rawIp = normalizeIp(msg.localIp);
        if (/^(25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)(\.(25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)){3}$/.test(rawIp)) {
          client.localIp = rawIp;
          broadcastRadar(client.publicIp);
        }
        break;
      }

      case 'radar_toggle':
        client.radarVisible = Boolean(msg.visible);
        broadcastRadar(client.publicIp);
        break;

      case 'radar_scan':
        broadcastRadar(client.publicIp);
        break;

      case 'connect_request': {
        const rawTarget = String(msg.targetIp || '').trim();
        if (!rawTarget) {
          sendJson(ws, { type: 'connect_error', message: 'Masukkan IP atau kode perangkat penerima.' });
          return;
        }

        if (client.peerId) {
          sendJson(ws, {
            type: 'connect_error',
            message: 'Putus koneksi aktif terlebih dahulu sebelum menghubungkan perangkat baru.'
          });
          return;
        }

        const { list: candidates, crossNetwork } = findTargetCandidates(client, rawTarget);

        if (candidates.length === 0) {
          sendJson(ws, {
            type: 'connect_error',
            message: `Perangkat "${rawTarget}" tidak ditemukan atau belum membuka KilatLAN di jaringan yang sama.`
          });
          return;
        }

        if (crossNetwork) {
          sendJson(ws, {
            type: 'connect_error',
            message: `Perangkat "${rawTarget}" terdeteksi berbeda jaringan Wi-Fi/LAN. Pastikan kedua perangkat terhubung ke 1 jaringan yang sama.`
          });
          return;
        }

        const target = candidates.find((c) => !c.peerId) || null;
        if (!target) {
          sendJson(ws, {
            type: 'connect_error',
            message: `Perangkat "${rawTarget}" sedang terhubung dengan sesi lain.`
          });
          return;
        }

        const requestId = crypto.randomBytes(6).toString('hex');
        pendingRequests.set(requestId, {
          fromId: client.id,
          toId: target.id,
          createdAt: Date.now()
        });

        sendJson(target.ws, {
          type: 'incoming_request',
          requestId,
          fromId: client.id,
          fromIp: getDisplayAddress(client),
          fromPublicIp: client.publicIp,
          fromDevice: client.device
        });

        sendJson(ws, {
          type: 'connect_pending',
          targetIp: getDisplayAddress(target),
          targetDevice: target.device,
          requestId
        });
        break;
      }

      case 'cancel_request': {
        const reqData = pendingRequests.get(msg.requestId);
        if (!reqData || reqData.fromId !== client.id) return;
        pendingRequests.delete(msg.requestId);
        const target = clients.get(reqData.toId);
        if (target) {
          sendJson(target.ws, {
            type: 'request_cancelled',
            requestId: msg.requestId,
            fromIp: getDisplayAddress(client)
          });
        }
        break;
      }

      case 'connect_response': {
        const reqData = pendingRequests.get(msg.requestId);
        if (!reqData || reqData.toId !== client.id) return;
        pendingRequests.delete(msg.requestId);

        const sender = clients.get(reqData.fromId);
        if (!sender) {
          sendJson(ws, {
            type: 'connect_error',
            message: 'Perangkat pengirim sudah terputus dari jaringan.'
          });
          return;
        }

        if (!msg.accepted) {
          sendJson(sender.ws, {
            type: 'connect_rejected',
            targetIp: getDisplayAddress(client),
            targetDevice: client.device
          });
          return;
        }

        if (sender.peerId || client.peerId) {
          sendJson(ws, {
            type: 'connect_error',
            message: 'Salah satu perangkat sudah terhubung dengan sesi lain.'
          });
          return;
        }

        sender.peerId = client.id;
        client.peerId = sender.id;

        sendJson(sender.ws, {
          type: 'connected',
          peerId: client.id,
          peerIp: getDisplayAddress(client),
          peerDevice: client.device,
          role: 'sender'
        });

        sendJson(client.ws, {
          type: 'connected',
          peerId: sender.id,
          peerIp: getDisplayAddress(sender),
          peerDevice: sender.device,
          role: 'receiver'
        });
        broadcastRadar(client.publicIp);
        break;
      }

      case 'disconnect_peer': {
        detachPeer(client, `Koneksi diputus oleh ${client.device} (${getDisplayAddress(client)}).`);
        sendJson(ws, { type: 'disconnected_ok' });
        break;
      }

      case 'file_start':
      case 'file_end':
      case 'file_abort': {
        if (!client.peerId) return;
        const peer = clients.get(client.peerId);
        if (peer && peer.ws.readyState === WebSocket.OPEN) {
          sendJson(peer.ws, msg);
        }
        break;
      }

      default:
        break;
    }
  });

  ws.on('close', () => {
    cleanupPendingForClient(clientId);
    detachPeer(
      client,
      `Perangkat ${client.device} (${getDisplayAddress(client)}) menutup halaman atau keluar dari jaringan.`
    );
    clients.delete(clientId);
    broadcastRadar(client.publicIp);
  });

  ws.on('error', () => {});
});

server.listen(PORT, HOST, () => {
  console.log('\n=====================================================');
  console.log('  KilatLAN - Ready for Pterodactyl & VPS Hosting');
  console.log('=====================================================');
  console.log(`  Port Aktif : ${PORT}`);
  console.log('  Mode       : WebSocket Relay (Tanpa Database)');
  console.log('  Heartbeat  : Aktif (10 detik)');
  console.log('=====================================================\n');
});
