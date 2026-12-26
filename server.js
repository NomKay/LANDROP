const http = require('http');
const fs = require('fs');
const path = require('path');
const os = require('os');
const crypto = require('crypto');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.SERVER_PORT || process.env.PORT) || 3000;
const PUBLIC_DIR = path.join(__dirname, 'public');
const HEARTBEAT_INTERVAL_MS = 10000;

// ============================================================
// IN-MEMORY STATE (TANPA DATABASE)
// ============================================================
const clients = new Map();         // clientId -> { id, code, ip, netKey, device, deviceType, radarVisible, ws, peerId, isAlive }
const netToClients = new Map();    // netKey -> Set<clientId>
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

function getClientIp(req) {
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

function addClientToNet(netKey, clientId) {
  if (!netToClients.has(netKey)) {
    netToClients.set(netKey, new Set());
  }
  netToClients.get(netKey).add(clientId);
}

function removeClientFromNet(netKey, clientId) {
  const set = netToClients.get(netKey);
  if (!set) return;
  set.delete(clientId);
  if (set.size === 0) {
    netToClients.delete(netKey);
  }
}

function detectDeviceInfo(userAgent) {
  const ua = String(userAgent || '');
  if (/ipad/i.test(ua)) return { name: 'iPad', type: 'tablet' };
  if (/android/i.test(ua) && !/mobile/i.test(ua)) return { name: 'Tablet Android', type: 'tablet' };
  if (/iphone/i.test(ua)) return { name: 'iPhone', type: 'mobile' };
  if (/android/i.test(ua)) return { name: 'HP Android', type: 'mobile' };
  if (/macintosh|mac os/i.test(ua)) return { name: 'MacBook / Mac', type: 'laptop' };
  if (/windows/i.test(ua)) return { name: 'PC Windows', type: 'desktop' };
  if (/linux/i.test(ua)) return { name: 'PC Linux', type: 'desktop' };
  return { name: 'Perangkat Jaringan', type: 'desktop' };
}

function getRadarDevicesFor(netKey, excludeId) {
  const set = netToClients.get(netKey);
  if (!set) return [];
  const list = [];
  for (const id of set) {
    if (id === excludeId) continue;
    const c = clients.get(id);
    if (!c || !c.radarVisible) continue;
    list.push({
      id: c.id,
      code: c.code,
      ip: c.ip,
      device: c.device,
      deviceType: c.deviceType,
      busy: Boolean(c.peerId)
    });
  }
  return list;
}

function sendRadarToClient(client) {
  if (!client || client.ws.readyState !== WebSocket.OPEN) return;
  const devices = getRadarDevicesFor(client.netKey, client.id);
  sendJson(client.ws, {
    type: 'radar_list',
    netKey: client.netKey,
    devices,
    count: devices.length,
    timestamp: Date.now()
  });
}

function broadcastRadar(netKey) {
  const set = netToClients.get(netKey);
  if (!set) return;
  for (const id of set) {
    const c = clients.get(id);
    if (c) sendRadarToClient(c);
  }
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
      peerIp: client.ip
    });
  }
  broadcastRadar(client.netKey);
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
  const parsedUrl = new URL(req.url || '/', `http://localhost:${PORT}`);
  const urlPath = parsedUrl.pathname;

  // Di Vercel pakai WebRTC: WebSocket antar instance tidak saling terhubung
  if (process.env.VERCEL && urlPath.startsWith('/api/')) {
    const handler = urlPath === '/api/radar' ? require('./api/radar.js') : require('./api/ip.js');
    return handler(req, res);
  }

  if ((urlPath === '/api/info' || urlPath === '/api/ip') && req.method === 'GET') {
    const clientIp = getClientIp(req);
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

  if (urlPath === '/api/radar' && req.method === 'GET') {
    const netKey = getClientIp(req);
    const selfId = parsedUrl.searchParams.get('id') || '';
    const devices = getRadarDevicesFor(netKey, selfId);
    res.writeHead(200, {
      'Content-Type': 'application/json; charset=utf-8',
      'Cache-Control': 'no-store'
    });
    res.end(JSON.stringify({ netKey, devices, count: devices.length }));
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
// WEBSOCKET SERVER (SIGNALING, RADAR & REAL-TIME FILE RELAY)
// ============================================================
const wss = new WebSocketServer({
  server,
  maxPayload: 64 * 1024 * 1024
});

// Heartbeat untuk mencegah proxy/Cloudflare memutus koneksi WebSocket idle
const heartbeatTimer = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) {
      return ws.terminate();
    }
    ws.isAlive = false;
    ws.ping();
  });
}, HEARTBEAT_INTERVAL_MS);

wss.on('close', () => clearInterval(heartbeatTimer));

wss.on('connection', (ws, req) => {
  ws.isAlive = true;
  ws.on('pong', () => {
    ws.isAlive = true;
  });

  const clientId = crypto.randomBytes(4).toString('hex').toUpperCase();
  let code;
  do {
    code = String(crypto.randomInt(1000, 10000));
  } while (Array.from(clients.values()).some((c) => c.code === code));
  const netKey = getClientIp(req);
  const detected = detectDeviceInfo(req.headers['user-agent']);

  const client = {
    id: clientId,
    code,
    ip: netKey,
    netKey,
    device: detected.name,
    deviceType: detected.type,
    radarVisible: true,
    ws,
    peerId: null
  };

  clients.set(clientId, client);
  addClientToNet(netKey, clientId);

  sendJson(ws, {
    type: 'welcome',
    id: clientId,
    code,
    ip: client.ip,
    netKey,
    device: client.device,
    deviceType: client.deviceType,
    radarVisible: client.radarVisible,
    serverIps: getLocalLanIps(),
    port: PORT
  });

  // Broadcast radar ke semua perangkat di jaringan yang sama
  broadcastRadar(netKey);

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
        if (cleanName) {
          client.device = cleanName;
          broadcastRadar(client.netKey);
        }
        break;
      }

      case 'register_local_ip': {
        const ip = normalizeIp(msg.localIp);
        if (/^(\d{1,3}\.){3}\d{1,3}$/.test(ip)) {
          client.ip = ip;
          broadcastRadar(client.netKey);
        }
        break;
      }

      case 'radar_toggle': {
        client.radarVisible = Boolean(msg.visible);
        sendJson(ws, {
          type: 'radar_toggle_ok',
          visible: client.radarVisible
        });
        broadcastRadar(client.netKey);
        break;
      }

      case 'radar_scan': {
        sendRadarToClient(client);
        break;
      }

      case 'connect_request': {
        if (client.peerId) {
          sendJson(ws, {
            type: 'connect_error',
            message: 'Putus koneksi aktif terlebih dahulu sebelum menghubungkan perangkat baru.'
          });
          return;
        }

        const rawTarget = String(msg.targetId || msg.targetIp || '').trim();
        const normalizedTargetIp = normalizeIp(rawTarget);
        const upperTarget = rawTarget.toUpperCase();

        const sameNetIds = Array.from(netToClients.get(client.netKey) || []).filter(
          (id) => id !== client.id
        );

        let candidateIds = [];
        if (msg.targetId) {
          const direct = clients.get(String(msg.targetId).toUpperCase());
          if (direct && direct.netKey === client.netKey && direct.id !== client.id) {
            candidateIds = [direct.id];
          }
        } else {
          candidateIds = sameNetIds.filter((id) => {
            const c = clients.get(id);
            if (!c) return false;
            return (
              c.id === upperTarget ||
              c.code === upperTarget ||
              c.ip === normalizedTargetIp
            );
          });
        }

        // Cek apakah target ada di jaringan berbeda (cross-network block)
        if (candidateIds.length === 0) {
          const existsOtherNet = Array.from(clients.values()).some((c) => {
            if (c.id === client.id || c.netKey === client.netKey) return false;
            return (
              c.id === upperTarget ||
              c.code === upperTarget ||
              c.ip === normalizedTargetIp
            );
          });

          if (existsOtherNet) {
            sendJson(ws, {
              type: 'connect_error',
              message: `Perangkat ${rawTarget} terdeteksi di jaringan yang berbeda. Pastikan kedua perangkat terhubung ke Wi-Fi / LAN yang sama.`
            });
            return;
          }

          sendJson(ws, {
            type: 'connect_error',
            message: `Perangkat "${rawTarget}" tidak ditemukan di jaringan Anda. Pastikan perangkat penerima sudah membuka halaman ini.`
          });
          return;
        }

        const targetId =
          candidateIds.find((id) => {
            const c = clients.get(id);
            return c && !c.peerId;
          }) || null;

        if (!targetId) {
          sendJson(ws, {
            type: 'connect_error',
            message: `Perangkat ${rawTarget} sedang sibuk terhubung dengan perangkat lain.`
          });
          return;
        }

        const target = clients.get(targetId);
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
          fromCode: client.code,
          fromIp: client.ip,
          fromDevice: client.device
        });

        sendJson(ws, {
          type: 'connect_pending',
          targetId: target.id,
          targetIp: target.ip,
          targetCode: target.code,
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
            fromIp: client.ip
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
            targetIp: client.ip,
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
          peerCode: client.code,
          peerIp: client.ip,
          peerDevice: client.device,
          role: 'sender'
        });

        sendJson(client.ws, {
          type: 'connected',
          peerId: sender.id,
          peerCode: sender.code,
          peerIp: sender.ip,
          peerDevice: sender.device,
          role: 'receiver'
        });

        broadcastRadar(client.netKey);
        break;
      }

      case 'disconnect_peer': {
        detachPeer(client, `Koneksi diputus oleh ${client.device} (${client.ip}).`);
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
    detachPeer(client, `Perangkat ${client.device} (${client.ip}) menutup halaman atau keluar dari jaringan.`);
    removeClientFromNet(client.netKey, clientId);
    clients.delete(clientId);
    broadcastRadar(client.netKey);
  });

  ws.on('error', () => {});
});

server.listen(PORT, '0.0.0.0', () => {
  const lanIps = getLocalLanIps();
  console.log('\n=====================================================');
  console.log('  KilatLAN v2.1 - Radar & Transfer File 1 Jaringan');
  console.log('=====================================================');
  console.log(`  Port  : ${PORT}`);
  console.log(`  Lokal : http://localhost:${PORT}`);
  if (lanIps.length > 0) {
    lanIps.forEach((ip) => {
      console.log(`  LAN   : http://${ip}:${PORT}`);
    });
  }
  console.log('  Mode  : Pterodactyl / Node.js WebSocket (Tanpa DB)');
  console.log('=====================================================\n');
});
