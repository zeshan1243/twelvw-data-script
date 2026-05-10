const express = require('express');
const { exec } = require('child_process');
const path = require('path');

const app = express();
const PORT = 3000;
const SCRIPT_NAME = 'twelve-data';

app.use(express.static(__dirname));
app.use(express.json());

function pm2(cmd) {
  return new Promise((resolve, reject) => {
    exec(`pm2 ${cmd}`, { maxBuffer: 1024 * 1024 }, (err, stdout, stderr) => {
      if (err) reject(stderr || err.message);
      else resolve(stdout);
    });
  });
}

app.get('/api/status', async (req, res) => {
  try {
    const out = await pm2('jlist');
    const list = JSON.parse(out);
    const proc = list.find(p => p.name === SCRIPT_NAME);
    if (!proc) return res.json({ status: 'not_found' });
    res.json({
      status: proc.pm2_env.status,
      uptime: proc.pm2_env.pm_uptime,
      restarts: proc.pm2_env.restart_time,
      cpu: proc.monit?.cpu ?? 0,
      memory: proc.monit?.memory ?? 0
    });
  } catch (e) {
    res.status(500).json({ error: String(e) });
  }
});

app.post('/api/start', async (req, res) => {
  try {
    await pm2(`start ${SCRIPT_NAME}`);
    res.json({ ok: true });
  } catch (e) {
    res.status(500).json({ error: String(e) });
  }
});

app.post('/api/stop', async (req, res) => {
  try {
    await pm2(`stop ${SCRIPT_NAME}`);
    res.json({ ok: true });
  } catch (e) {
    res.status(500).json({ error: String(e) });
  }
});

app.post('/api/restart', async (req, res) => {
  try {
    await pm2(`restart ${SCRIPT_NAME}`);
    res.json({ ok: true });
  } catch (e) {
    res.status(500).json({ error: String(e) });
  }
});

app.listen(PORT, () => {
  console.log(`Server running at http://localhost:${PORT}`);
  console.log(`Open http://localhost:${PORT}/calendar.html`);
});
