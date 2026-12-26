const http = require('http');
const fs = require('fs');
const path = require('path');
const os = require('os');
const crypto = require('crypto');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.SERVER_PORT || process.env.PORT) || 3000;
const PUBLIC_DIR = path.join(__dirname, 'public');
const HEARTBEAT_MS = 30 * 1000;

// ============================================================
// IN-MEMORY STATE (TANPA DATABASE)
// ============================================================
const clients = new Map();         // clientId -> { id, code, ip, localIp, networkIp, device, deviceType, radarVisible, ws, peerId, isAlive }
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

function getClientIpFromReq(req) {
  return normalizeIp(
    req.headers['cf-connecting-ip'] ||
    req.headers['x-forwarded-for'] ||
    req.headers['x-real-ip'] ||
    (req.socket && req.socket.remoteAddress) ||
    ''
  );
}

function isPrivateOrLocalIp(ip) {
  return (
    ip === '127.0.0.1' ||
    ip === 'localhost' ||
    /^10\./.test(ip) ||
    /^192\.168\./.test(ip) ||
    /^172\.(1[6-9]|2\d|3[0-1])\./.test(ip)
  );
}

function isSameNetwork(a, b) {
  if (!a || !b) return false;
  if (a.networkIp === b.networkIp) return true;
  if (isPrivateOrLocalIp(a.networkIp) && isPrivateOrLocalIp(b.networkIp)) return true;
  return false;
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

function generateUniqueCode() {
  const used = new Set();
  for (const c of clients.values()) used.add(c.code);
  for (let i = 0; i < 100; i++) {
    const code = String(Math.floor(1000 + Math.random() * 9000));
    if (!used.has(code)) return code;
  }
  return String(Math.floor(1000 + Math.random() * 9000));
}

function detectDeviceInfo(userAgent) {
  const ua = String(userAgent || '');
  if (/ipad|tablet/i.test(ua)) return { device: 'Tablet', deviceType: 'tablet' };
  if (/android/i.test(ua)) return { device: 'Perangkat Android', deviceType: 'mobile' };
  if (/iphone/i.test(ua)) return { device: 'iPhone', deviceType: 'mobile' };
  if (/windows/i.test(ua)) return { device: 'PC Windows', deviceType: 'desktop' };
  if (/macintosh|mac os/i.test(ua)) return { device: 'Mac', deviceType: 'laptop' };
  if (/linux/i.test(ua)) return { device: 'PC Linux', deviceType: 'desktop' };
  return { device: 'Perangkat Jaringan', deviceType: 'desktop' };
}

function sendJson(ws, payload) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(payload));
  }
}

function buildRadarListFor(viewer) {
  const devices = [];
  for (const c of clients.values()) {
    if (c.id === viewer.id) continue;
    if (!c.radarVisible) continue;
    if (!isSameNetwork(viewer, c)) continue;
    devices.push({
      id: c.id,
      code: c.code,
      ip: c.localIp || c.ip,
      device: c.device,
      deviceType: c.deviceType,
      busy: Boolean(c.peerId)
    });
  }
  return devices;
}

function sendRadarToClient(client) {
  if (!client || client.ws.readyState !== WebSocket.OPEN) return;
  sendJson(client.ws, {
    type: 'radar_list',
    devices: buildRadarListFor(client),
    timestamp: Date.now()
  });
}

function broadcastRadarForNetwork(anchorClient) {
  if (!anchorClient) return;
  for (const c of clients.values()) {
    if (isSameNetwork(anchorClient, c)) {
      sendRadarToClient(c);
    }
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
      peerIp: client.localIp || client.ip
    });
  }
  broadcastRadarForNetwork(client);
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
    const clientIp = getClientIpFromReq(req);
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
        onlineCount: clients.size,
        timestamp: Date.now()
      })
    );
    return;
  }

  let filePath = path.join(PUBLIC_DIR, urlPath === '/' ? 'index.html' : urlPath);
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
// WEBSOCKET SERVER (SIGNALING, RADAR REAL-TIME & FILE RELAY)
// ============================================================
const wss = new WebSocketServer({
  server,
  maxPayload: 64 * 1024 * 1024
});

// Heartbeat 30 detik agar koneksi tidak diputus proxy / Pterodactyl / Cloudflare
const heartbeatInterval = setInterval(() => {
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
}, HEARTBEAT_MS);

wss.on('close', () => {
  clearInterval(heartbeatInterval);
});

wss.on('connection', (ws, req) => {
  const clientId = crypto.randomBytes(4).toString('hex').toUpperCase();
  const code = generateUniqueCode();
  const networkIp = getClientIpFromReq(req);
  const detected = detectDeviceInfo(req.headers['user-agent']);

  const client = {
    id: clientId,
    code,
    ip: networkIp,
    localIp: isPrivateOrLocalIp(networkIp) ? networkIp : '',
    networkIp,
    device: detected.device,
    deviceType: detected.deviceType,
    radarVisible: true,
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
    code,
    ip: client.localIp || code,
    networkIp,
    device: client.device,
    deviceType: client.deviceType,
    serverIps: getLocalLanIps(),
    port: PORT
  });

  broadcastRadarForNetwork(client);

  ws.on('message', (data, isBinary) => {
    client.isAlive = true;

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
      case 'ping': {
        sendJson(ws, { type: 'pong', ts: Date.now() });
        break;
      }

      case 'update_profile':
      case 'update_name': {
        let changed = false;
        const cleanName = String(msg.name || msg.device || '').trim().slice(0, 32);
        if (cleanName && cleanName !== client.device) {
          client.device = cleanName;
          changed = true;
        }
        if (['mobile', 'tablet', 'laptop', 'desktop'].includes(msg.deviceType) && msg.deviceType !== client.deviceType) {
          client.deviceType = msg.deviceType;
          changed = true;
        }
        if (typeof msg.localIp === 'string') {
          const cleanLocal = normalizeIp(msg.localIp);
          if (cleanLocal && cleanLocal !== 'unknown' && cleanLocal !== client.localIp) {
            client.localIp = cleanLocal;
            changed = true;
          }
        }
        if (typeof msg.radarVisible === 'boolean' && msg.radarVisible !== client.radarVisible) {
          client.radarVisible = msg.radarVisible;
          changed = true;
        }
        if (changed) broadcastRadarForNetwork(client);
        break;
      }

      case 'radar_toggle': {
        client.radarVisible = Boolean(msg.visible);
        sendJson(ws, { type: 'radar_toggle_ok', visible: client.radarVisible });
        broadcastRadarForNetwork(client);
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

        let target = null;

        if (msg.targetId) {
          const candidate = clients.get(String(msg.targetId));
          if (candidate && candidate.id !== client.id) {
            if (!isSameNetwork(client, candidate)) {
              sendJson(ws, {
                type: 'connect_error',
                message: 'Perangkat tujuan tidak berada di jaringan yang sama.'
              });
              return;
            }
            target = candidate;
          }
        } else {
          const query = normalizeIp(msg.targetIp || msg.targetCode);
          const candidates = [];
          for (const c of clients.values()) {
            if (c.id === client.id) continue;
            if (!isSameNetwork(client, c)) continue;
            if (
              c.code === query ||
              c.id.toUpperCase() === query.toUpperCase() ||
              c.localIp === query ||
              c.ip === query
            ) {
              candidates.push(c);
            }
          }

          if (candidates.length === 0) {
            // Cek apakah ada di jaringan lain agar pesan lebih jelas
            let existsOtherNetwork = false;
            for (const c of clients.values()) {
              if (c.id === client.id) continue;
              if (c.code === query || c.localIp === query || c.ip === query) {
                existsOtherNetwork = true;
                break;
              }
            }

            if (existsOtherNetwork) {
              sendJson(ws, {
                type: 'connect_error',
                message: 'Perangkat ditemukan, tetapi berbeda jaringan Wi-Fi / IP publik.'
              });
              return;
            }

            const sameAsSelf = query === client.localIp || query === client.ip || query === client.code;
            sendJson(ws, {
              type: 'connect_error',
              message: sameAsSelf
                ? `Tidak ada perangkat lain dengan IP/Kode ${query}. Buka halaman ini di perangkat penerima terlebih dahulu.`
                : `Perangkat dengan IP/Kode ${query} tidak ditemukan di jaringan yang sama.`
            });
            return;
          }

          target = candidates.find((c) => !c.peerId) || candidates[0];
        }

        if (!target) {
          sendJson(ws, {
            type: 'connect_error',
            message: 'Perangkat tujuan sudah keluar atau tidak ditemukan.'
          });
          return;
        }

        if (target.peerId) {
          sendJson(ws, {
            type: 'connect_error',
            message: `${target.device} (${target.localIp || target.code}) sedang terhubung dengan perangkat lain.`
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
          fromIp: client.localIp || client.code,
          fromCode: client.code,
          fromDevice: client.device
        });

        sendJson(ws, {
          type: 'connect_pending',
          targetId: target.id,
          targetIp: target.localIp || target.code,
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
            fromIp: client.localIp || client.code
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
            targetIp: client.localIp || client.code,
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
          peerIp: client.localIp || client.code,
          peerDevice: client.device,
          role: 'sender'
        });

        sendJson(client.ws, {
          type: 'connected',
          peerId: sender.id,
          peerIp: sender.localIp || sender.code,
          peerDevice: sender.device,
          role: 'receiver'
        });

        broadcastRadarForNetwork(client);
        break;
      }

      case 'disconnect_peer': {
        detachPeer(client, `Koneksi diputus oleh ${client.device} (${client.localIp || client.code}).`);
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
    detachPeer(client, `Perangkat ${client.device} (${client.localIp || client.code}) menutup halaman atau keluar dari jaringan.`);
    clients.delete(clientId);
    broadcastRadarForNetwork(client);
  });

  ws.on('error', () => {});
});

server.listen(PORT, '0.0.0.0', () => {
  const lanIps = getLocalLanIps();
  console.log('\n=====================================================');
  console.log('  KilatLAN v2.2 - Transfer File & Radar 1 Jaringan');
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
