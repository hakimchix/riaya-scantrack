const snap7 = require('node-snap7');
const sql = require('mssql');
const fs = require('fs');
const http = require('http');
const express = require('express');
const socketIo = require('socket.io');
const session = require('express-session');

const app = express();
const server = http.createServer(app);
const io = socketIo(server);

app.use(session({
  secret: '1234',
  resave: false,
  saveUninitialized: false
}));

app.use((req, res, next) => {
  if (!req.session.user && !req.path.startsWith('/api/login') && !req.path.startsWith('/public/login')) {
    if (req.path === '/login.html' || req.path.startsWith('/socket.io')) return next();
    return res.redirect('/login.html');
  }
  next();
});

app.use(express.static('public'));
app.use(express.json());

// Load config
let config = JSON.parse(fs.readFileSync('config.json'));
let { plcs, plcSettings, mssql, pollIntervalMs } = config;
let activePLCs = {};
const previousStates = {};
const plcConnections = {};
const lastInserted = {};

fs.watchFile('config.json', async () => {
  try {
    console.log('🔄 config.json changed. Reloading...');
    const newConfig = JSON.parse(fs.readFileSync('config.json'));
    const oldIPs = new Set(plcs.map(p => p.ip));
    const newIPs = new Set(newConfig.plcs.map(p => p.ip));

    const plcsChanged = plcs.length !== newConfig.plcs.length ||
      [...oldIPs].some(ip => !newIPs.has(ip));

    config = newConfig;
    plcSettings = config.plcSettings;
    mssql = config.mssql;
    pollIntervalMs = config.pollIntervalMs;

    if (plcsChanged) {
      console.log('🔁 PLC list changed. Restarting watchers...');
      for (const ip in activePLCs) {
        const { client, intervalIds } = activePLCs[ip];
        intervalIds.forEach(clearInterval);
        client.Disconnect();
        delete activePLCs[ip];
      }

      const db = await connectToDB();
      plcs = config.plcs;
      plcs.forEach(plcInfo => watchPLC(plcInfo, db));
    } else {
      console.log('✅ Config reloaded (PLC list unchanged)');
    }
  } catch (err) {
    console.error('❌ Failed to reload config:', err.message);
  }
});

async function connectToDB() {
  return sql.connect({
    user: mssql.user,
    password: mssql.password,
    server: mssql.server,
    database: mssql.database,
    options: { instanceName: mssql.instanceName, trustServerCertificate: true }
  });
}

function parseDTL(buffer, offset) {
  const year = buffer.readUInt16BE(offset);
  const month = buffer[offset + 2];
  const day = buffer[offset + 3];
  const hour = buffer[offset + 5];
  const min = buffer[offset + 6];
  const sec = buffer[offset + 7];
  return new Date(year, month - 1, day, hour, min, sec);
}

function cleanString(str) {
  return str
    .replace(/[\u0000-\u001F\u007F-\u009F]/g, '')
    .replace(/^R(?=[A-Z0-9])/, '')
    .trim();
}

function parseStruct(buffer) {
  return {
    sscc: cleanString(buffer.toString('utf8', 0, 82)),
    batch: cleanString(buffer.toString('utf8', 84, 166)),
    material: cleanString(buffer.toString('utf8', 168, 250)),
    quantity: buffer.readInt16BE(296),
    startTime: parseDTL(buffer, 266),
    finishTime: parseDTL(buffer, 278)
  };
}

async function insertToSQL(db, plcIP, plcName, lane, data) {
  const request = db.request();
  request.input('plc_ip', sql.NVarChar, plcIP);
  request.input('plc_name', sql.NVarChar, plcName);
  request.input('source_lane', sql.NVarChar, lane);
  request.input('sscc', sql.NVarChar, data.sscc);
  request.input('batch', sql.NVarChar, data.batch);
  request.input('material', sql.NVarChar, data.material);
  request.input('quantity', sql.Int, data.quantity);
  request.input('pallet_start', sql.DateTime, data.startTime);
  request.input('pallet_finish', sql.DateTime, data.finishTime);

  try {
    await request.query(`
      INSERT INTO plc_data 
      (plc_ip, plc_name, source_lane, sscc, batch, material, quantity, pallet_start, pallet_finish, timestamp)
      VALUES 
      (@plc_ip, @plc_name, @source_lane, @sscc, @batch, @material, @quantity, @pallet_start, @pallet_finish, GETDATE())
    `);
  } catch (err) {
    // ❗ Gracefully catch duplicate inserts
    if (err.code === 'EREQUEST' && err.originalError?.message?.includes('UNIQUE KEY')) {
      console.log(`⚠️ Duplicate skipped: (${data.sscc}, ${plcName}, ${lane}, ${data.startTime.toISOString()})`);
    } else {
      throw err;
    }
  }
}


function watchPLC(plcInfo, db) {
  const plc = new snap7.S7Client();
  const intervalIds = [];

  plc.ConnectTo(plcInfo.ip, plcSettings.rack, plcSettings.slot, err => {
    const isConnected = !err;
    plcConnections[plcInfo.name] = isConnected;
    io.emit('plcStatusUpdate', plcConnections);

    if (!isConnected) return;

    console.log(`✅ Connected to ${plcInfo.name} (${plcInfo.ip})`);

    const interval = setInterval(() => {
      ['l1Offset', 'l2Offset'].forEach(async laneKey => {
        const offset = plcSettings[laneKey];
        const laneName = laneKey === 'l1Offset' ? 'L1' : 'L2';
        const stateKey = `${plcInfo.ip}_${laneName}`;

        plc.DBRead(plcSettings.dbNumber, offset + 290, 1, async (err, res) => {
          if (err) return;

          const current = !!(res[0] & 1);
          const prev = previousStates[stateKey] || false;

          if (current && !prev) {
            plc.DBRead(plcSettings.dbNumber, offset, plcSettings.structSize, async (err, buf) => {
              if (err) return;
              const parsed = parseStruct(buf);

              const lastKey = `${plcInfo.ip}_${laneName}`;
              const now = Date.now();
              const last = lastInserted[lastKey];
              if (last && last.sscc === parsed.sscc && (now - last.timestamp < 10000)) {
                return;
              }

              const plcData = {
                ...parsed,
                plc_ip: plcInfo.ip,
                plc_name: plcInfo.name,
                source_lane: laneName,
                timestamp: new Date().toISOString()
              };

              await insertToSQL(db, plcInfo.ip, plcInfo.name, laneName, parsed);
              io.emit('plcData', plcData);
              lastInserted[lastKey] = { sscc: parsed.sscc, timestamp: now };
            });
          }

          previousStates[stateKey] = current;
        });
      });
    }, pollIntervalMs);

    intervalIds.push(interval);
    activePLCs[plcInfo.ip] = { client: plc, intervalIds };
  });
}

// Socket.IO setup
io.on('connection', socket => {
  console.log('🧩 Client connected:', socket.id);
  socket.emit('plcStatusUpdate', plcConnections);

  socket.on('refreshStatus', () => {
    socket.emit('plcStatusUpdate', plcConnections);
  });

  socket.on('disconnect', () => {
    console.log('❌ Client disconnected:', socket.id);
  });
});

// API routes
app.get('/api/live-data', async (req, res) => {
  const responses = {};
  await Promise.all(plcs.map(plcInfo => new Promise(resolve => {
    const plc = new snap7.S7Client();

    plc.ConnectTo(plcInfo.ip, plcSettings.rack, plcSettings.slot, err => {
      if (err) {
        responses[plcInfo.name] = { error: 'Connection failed' };
        return resolve();
      }

      const readLane = (offset) => new Promise(r =>
        plc.DBRead(plcSettings.dbNumber, offset, plcSettings.structSize, (err, buf) => {
          if (err) return r({ error: 'Read failed' });
          return r(parseStruct(buf));
        })
      );

      Promise.all([
        readLane(plcSettings.l1Offset),
        readLane(plcSettings.l2Offset)
      ]).then(([l1, l2]) => {
        responses[plcInfo.name] = { L1: l1, L2: l2 };
        plc.Disconnect();
        resolve();
      });
    });
  })));
  res.json(responses);
});

app.get('/api/history', async (req, res) => {
  const { plc, batch, material, from, to } = req.query;
  let query = `SELECT TOP 1000 * FROM plc_data WHERE 1=1`;
  const inputs = [];

  if (plc) {
    query += ` AND plc_name = @plc`;
    inputs.push({ name: 'plc', value: plc });
  }
  if (batch) {
    query += ` AND batch = @batch`;
    inputs.push({ name: 'batch', value: batch });
  }
  if (material) {
    query += ` AND material = @material`;
    inputs.push({ name: 'material', value: material });
  }
  if (from) {
    query += ` AND timestamp >= @from`;
    inputs.push({ name: 'from', value: from });
  }
  if (to) {
    query += ` AND timestamp <= @to`;
    inputs.push({ name: 'to', value: to + ' 23:59:59' });
  }

  query += ` ORDER BY timestamp DESC`;

  try {
    const request = new sql.Request();
    inputs.forEach(i => request.input(i.name, sql.NVarChar, i.value));
    const result = await request.query(query);
    res.json(result.recordset);
  } catch (err) {
    console.error('❌ /api/history error:', err);
    res.status(500).send('Database error');
  }
});

app.post('/api/login', (req, res) => {
  const { username, password } = req.body;
  if (username === 'admin' && password === '1234') {
    req.session.user = username;
    res.sendStatus(200);
  } else {
    res.sendStatus(401);
  }
});

app.get('/api/logout', (req, res) => {
  req.session.destroy(() => {
    res.redirect('/login.html');
  });
});

app.get('/api/user', (req, res) => {
  if (req.session.user) {
    res.json({ username: req.session.user });
  } else {
    res.status(401).json({ error: 'Not logged in' });
  }
});

app.post('/api/restart-plcs', async (req, res) => {
  try {
    for (const ip in activePLCs) {
      const { client, intervalIds } = activePLCs[ip];
      intervalIds.forEach(clearInterval);
      client.Disconnect();
      delete activePLCs[ip];
    }
    const db = await connectToDB();
    plcs.forEach(plcInfo => watchPLC(plcInfo, db));
    res.send({ success: true, message: 'PLC watchers restarted.' });
  } catch (err) {
    res.status(500).send({ success: false, error: err.message });
  }
});

async function main() {
  const db = await connectToDB();
  plcs.forEach(plcInfo => watchPLC(plcInfo, db));
}

main().catch(console.error);
server.listen(3000, () => console.log('🌐 Listening on http://localhost:3000'));