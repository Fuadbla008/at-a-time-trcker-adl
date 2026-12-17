const express = require('express');
const axios = require('axios');
const https = require('https');                    // ⬅️ নতুন
const path = require('path');

const app = express();
const PORT = 3000;

// ===== SSL: bypass incomplete certificate chain =====
const httpsAgent = new https.Agent({
  rejectUnauthorized: false
});

// সব axios call-এর জন্য default agent সেট করুন
axios.defaults.httpsAgent = httpsAgent;

// ===== CONFIG =====
const API_BASE = 'https://vts.adlmotoviewer.com';
const ACCOUNT  = 'SteadFastCourier';
const PASSWORD = 'SFCd@12345';

const MAX_CONCURRENCY = 10;
const RATE_LIMIT_PER_MIN = 900;
const DELAY_BETWEEN_BATCHES = 50; // ms

// ===== RATE LIMITER =====
const rateLimiter = {
  timestamps: [],
  async wait() {
    while (true) {
      const now = Date.now();
      this.timestamps = this.timestamps.filter(t => now - t < 60000);
      if (this.timestamps.length < RATE_LIMIT_PER_MIN) {
        this.timestamps.push(now);
        return;
      }
      const oldest = this.timestamps[0];
      const waitMs = 60000 - (now - oldest) + 100;
      await new Promise(r => setTimeout(r, waitMs));
    }
  }
};

// ===== HELPERS =====
const pad = n => String(n).padStart(2, '0');

function formatTime(d) {
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ` +
         `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}

function parseTime(str) {
  const [datePart, timePart = '00:00:00'] = str.trim().split(' ');
  const [y, m, d] = datePart.split('-').map(Number);
  const [hh, mm, ss] = timePart.split(':').map(Number);
  return new Date(y, m - 1, d, hh || 0, mm || 0, ss || 0);
}

async function processInBatches(items, concurrency, fn, onProgress) {
  const results = [];
  for (let i = 0; i < items.length; i += concurrency) {
    const batch = items.slice(i, i + concurrency);
    const batchResults = await Promise.all(batch.map(fn));
    results.push(...batchResults);
    if (onProgress) onProgress(Math.min(i + batch.length, items.length), items.length);
    if (i + concurrency < items.length) {
      await new Promise(r => setTimeout(r, DELAY_BETWEEN_BATCHES));
    }
  }
  return results;
}

// ===== VTS API CALLS =====
async function login() {
  const res = await axios.get(`${API_BASE}/StandardApiAction_login.action`, {
    params: { account: ACCOUNT, password: PASSWORD },
    timeout: 30000
  });
  if (res.data.result !== 0 || !res.data.jsession) {
    throw new Error('Login failed: ' + JSON.stringify(res.data));
  }
  return res.data.jsession;
}

async function getDeviceId(jsession, vehiIdno) {
  try {
    const res = await axios.get(`${API_BASE}/StandardApiAction_getDeviceByVehicle.action`, {
      params: { jsession, vehiIdno },
      timeout: 30000
    });
    if (res.data.result !== 0) {
      return { deviceId: null, error: `API result ${res.data.result}` };
    }
    const devices = res.data.devices || [];
    if (devices.length === 0) return { deviceId: null, error: 'No device found' };
    const gps = devices.find(d => d.type === 0);
    return { deviceId: (gps || devices[0]).did, error: null };
  } catch (e) {
    return { deviceId: null, error: e.message };
  }
}

async function queryTrack(jsession, devIdno, begintime, endtime) {
  try {
    const res = await axios.get(`${API_BASE}/StandardApiAction_queryTrackDetail.action`, {
      params: {
        jsession,
        devIdno,
        begintime,
        endtime,
        distance: 0,
        parkTime: 0,
        currentPage: 1,
        pageRecords: 100,
        toMap: 1
      },
      timeout: 30000
    });
    if (res.data.result !== 0) {
      return { tracks: [], error: `API result ${res.data.result}` };
    }
    return { tracks: res.data.tracks || [], error: null };
  } catch (e) {
    return { tracks: [], error: e.message };
  }
}

function pickClosest(tracks, targetMs) {
  let best = null, bestDiff = Infinity;
  for (const t of tracks) {
    if (!t.gt) continue;
    const ms = parseTime(t.gt.substring(0, 19)).getTime();
    const diff = Math.abs(ms - targetMs);
    if (diff < bestDiff) { bestDiff = diff; best = t; }
  }
  return best;
}

function extractCoords(track) {
  if (!track) return null;
  let lat, lng;
  if (track.mlat != null && track.mlng != null && track.mlat !== '' && track.mlng !== '') {
    lat = parseFloat(track.mlat);
    lng = parseFloat(track.mlng);
  } else if (track.lat != null && track.lng != null) {
    lat = track.lat / 1e6;
    lng = track.lng / 1e6;
  }
  if (!isFinite(lat) || !isFinite(lng) || (lat === 0 && lng === 0)) return null;
  return { lat, lng };
}

// ===== MIDDLEWARE (MUST be before routes) =====
app.use(express.json({ limit: '5mb' }));
app.use(express.static(path.join(__dirname, 'public')));

// ===== MAIN SSE ENDPOINT =====
app.post('/api/track-stream', async (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.setHeader('X-Accel-Buffering', 'no');

  const send = (data) => res.write(`data: ${JSON.stringify(data)}\n\n`);

  try {
    const { vehicles, time } = req.body || {};

    if (!Array.isArray(vehicles) || vehicles.length === 0) {
      throw new Error('No vehicles provided');
    }
    if (!time) throw new Error('No time provided');

    const vehicleList = vehicles.map(v => String(v).trim()).filter(Boolean);
    const targetDate = parseTime(time);
    if (isNaN(targetDate.getTime())) throw new Error('Invalid time format');
    const targetMs = targetDate.getTime();
    const total = vehicleList.length;

    send({ type: 'progress', stage: 'login', message: '🔐 Logging in...' });
    const jsession = await login();

    // ---- Step 1: Get Device IDs ----
    send({ type: 'progress', stage: 'devices', current: 0, total });
    const deviceResults = await processInBatches(
      vehicleList, MAX_CONCURRENCY,
      async (vehiIdno) => {
        await rateLimiter.wait();
        const r = await getDeviceId(jsession, vehiIdno);
        return { vehicle: vehiIdno, deviceId: r.deviceId, deviceError: r.error };
      },
      (done) => send({ type: 'progress', stage: 'devices', current: done, total })
    );

    // ---- Step 2: Get Track Points ----
    send({ type: 'progress', stage: 'tracks', current: 0, total });
    const trackResults = await processInBatches(
      deviceResults, MAX_CONCURRENCY,
      async (d) => {
        if (!d.deviceId) return { ...d, track: null, trackError: d.deviceError || 'No device' };

        await rateLimiter.wait();
        const before1 = new Date(targetMs - 5 * 60000);
        const after1  = new Date(targetMs + 5 * 60000);
        let r = await queryTrack(jsession, d.deviceId, formatTime(before1), formatTime(after1));
        let tracks = r.tracks;

        if (tracks.length === 0) {
          await rateLimiter.wait();
          const before2 = new Date(targetMs - 12 * 3600000);
          const after2  = new Date(targetMs + 60000);
          r = await queryTrack(jsession, d.deviceId, formatTime(before2), formatTime(after2));
          tracks = r.tracks;
        }

        if (tracks.length === 0) {
          return { ...d, track: null, trackError: 'No data at this time' };
        }
        const closest = pickClosest(tracks, targetMs);
        return { ...d, track: closest, trackError: null };
      },
      (done) => send({ type: 'progress', stage: 'tracks', current: done, total })
    );

    // ---- Step 3: Build Results ----
    const results = trackResults.map(r => {
      const coords = extractCoords(r.track);
      const speed = r.track ? (r.track.sp ?? 0) : null;
      let status = 'unknown';
      if (coords && r.track) {
        status = (speed > 0) ? 'running' : 'parked';
      }
      return {
        vehicle: r.vehicle,
        deviceId: r.deviceId,
        found: !!(coords && r.track),
        lat: coords?.lat ?? null,
        lng: coords?.lng ?? null,
        gpsTime: r.track?.gt ?? null,
        speed: speed,
        status,
        error: r.deviceError || r.trackError
      };
    });

    send({
      type: 'complete',
      data: {
        time,
        targetTime: formatTime(targetDate),
        results,
        summary: {
          total: vehicleList.length,
          found: results.filter(r => r.found).length,
          notFound: results.filter(r => !r.found).length,
          running: results.filter(r => r.status === 'running').length,
          parked: results.filter(r => r.status === 'parked').length
        }
      }
    });
  } catch (e) {
    console.error('❌ Error:', e);
    send({ type: 'error', message: e.message });
  } finally {
    res.end();
  }
});

// ===== START SERVER =====
app.listen(PORT, () => {
  console.log(`\n✅ Server running: http://localhost:${PORT}\n`);
  console.log(`   Account: ${ACCOUNT}`);
  console.log(`   API:     ${API_BASE}\n`);
});