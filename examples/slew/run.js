// Slew control across three regions. Uses the adapters from ../three-regions
// (ports 8081-8083) and the real EdgeWorker handlers, with two clients:
//
//   steady: the ramp from the slew diagram, 100 -> 200 -> 400 -> 400 TPS
//   spike:  idle at 50 TPS, then jumps to 1,000 TPS
//
// Every request goes through a different region in turn, so no region sees
// more than a third of a client's traffic. Intervals are shortened to
// INTERVAL seconds (default 10) so the run takes about a minute; production
// would use 60.
//
//   node run.js            INTERVAL=60 node run.js

import { createHandlers } from '../../edgeworker/src/handlers.js';

const REGIONS = { us: 8081, eu: 8082, ap: 8083 };
const TOKEN = 'local-example-token';
const INTERVAL = Number(process.env.INTERVAL || 10);
const STEP = 100;
const PLAN = {
  steady: [100, 200, 400, 400, 400],
  spike: [50, 1000, 1000, 1000, 1000],
};

const b64 = (o) => Buffer.from(JSON.stringify(o)).toString('base64url');
const jwtFor = (client) => `${b64({ alg: 'none' })}.${b64({ client_id: client })}.sig`;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function httpRequest(url, opts) {
  const r = await fetch(url, { ...opts, signal: AbortSignal.timeout(opts.timeout || 1000) });
  return { status: r.status, json: () => r.json() };
}

const policy = { id: 'payments-slew', type: 'slew', match: { paths: ['/v1/payments'] }, key: ['jwt:client_id'],
  step: STEP, floor: STEP, interval: INTERVAL, bucketMs: 1000, mode: 'enforce' };
const edges = Object.fromEntries(Object.entries(REGIONS).map(([region, port]) => [region, createHandlers({
  adapter: { url: `http://127.0.0.1:${port}/v1/rl/hit`, token: TOKEN, timeoutMs: 500 },
  jwt: { header: 'Authorization', scheme: 'Bearer', verify: false },
  policies: [policy],
}, { httpRequest, subtle: crypto.subtle, logger: console, now: Date.now })]));

const regions = Object.keys(REGIONS);
let rr = 0;
async function send(client, tally) {
  const region = regions[rr++ % regions.length];
  let status = 200;
  let ceiling;
  await edges[region].onClientRequest({
    host: 'api.example.com', path: '/v1/payments', method: 'POST', url: '/v1/payments',
    getHeader: (n) => (n.toLowerCase() === 'authorization' ? ['Bearer ' + jwtFor(client)] : undefined),
    getVariable: () => undefined,
    setVariable: (_, v) => { const m = /ceil=([\d.]+)/.exec(v); if (m) ceiling = Number(m[1]); },
    respondWith: (s) => { status = s; },
  });
  tally.sent++;
  if (status === 429) tally.refused++;
  else if (status === 200) tally.admitted++;
  if (ceiling !== undefined) tally.ceiling = ceiling;
}

// Start on an interval boundary, like the adapters' clocks.
const ms = INTERVAL * 1000;
const wait = ms - (Date.now() % ms);
console.log(`slew: +${STEP} TPS per ${INTERVAL} s interval, floor ${STEP} TPS; traffic rotates through ${regions.join(', ')}`);
console.log(`starting at the next interval boundary in ${(wait / 1000).toFixed(1)} s\n`);
await sleep(wait);

const rows = [];
const phases = PLAN.steady.length;
for (let p = 0; p < phases; p++) {
  const tallies = Object.fromEntries(Object.keys(PLAN).map((c) => [c, { sent: 0, admitted: 0, refused: 0, ceiling: 0 }]));
  const end = (Math.floor(Date.now() / ms) + 1) * ms;
  const inflight = [];
  // Every 50 ms, send each client's share of its TPS for this phase.
  for (let tick = 0; Date.now() < end - 25; tick++) {
    const next = Date.now() + 50;
    for (const [client, plan] of Object.entries(PLAN)) {
      const per = plan[p] / 20;
      const n = Math.floor(per * (tick + 1)) - Math.floor(per * tick);
      for (let i = 0; i < n; i++) inflight.push(send(client, tallies[client]));
    }
    await sleep(Math.max(0, next - Date.now()));
  }
  await Promise.all(inflight);
  await sleep(Math.max(0, end - Date.now()));
  for (const [client, t] of Object.entries(tallies)) {
    rows.push({ interval: p, client, offered: PLAN[client][p], ...t });
  }
}

const pad = (v, n) => String(v).padStart(n);
console.log('interval  client   offered TPS  ceiling TPS  admitted/s  429/s');
for (const r of rows) {
  console.log(`${pad('t' + r.interval, 8)}  ${r.client.padEnd(7)}  ${pad(r.offered, 11)}  ${pad(r.ceiling, 11)}  ` +
    `${pad(Math.round(r.admitted / INTERVAL), 10)}  ${pad(Math.round(r.refused / INTERVAL), 5)}`);
}
console.log(`\nsteady never exceeds its ceiling until t2, when it jumps 200 TPS in one step; spike's ceiling climbs ${STEP} TPS per interval.`);
