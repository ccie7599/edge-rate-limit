// Example rate-limit policies, compiled into the bundle. Replace the hosts,
// paths and limits with your own.
//
// Every policy here starts in shadow mode: counted and reported in the debug
// header, never blocked. Set mode: 'enforce' per policy once the counts look right.
//
// key parts (combinable, joined then SHA-256'd at the edge):
//   ip              client IP (PMUSER variable, else header)
//   header:<name>   first value of a request header
//   query:<name>    query-string parameter
//   jwt:<claim>     claim from the bearer JWT (dot path); set jwt.verify for anti-spoofing
//   body:<field>    JSON (dot path) or form field; responseProvider bundle only
//   const:<value>   literal, for a single shared bucket
//
// type: 'slew' policies cap how fast a key's traffic may grow rather than how
// much it may send. In each interval the key may send up to its admitted rate
// in the previous interval plus `step` TPS (at least `floor`), measured in
// `bucketMs` buckets. Over that: 429 with X-Slew-Ceiling and X-Slew-Next-Step.

export default {
  adapter: {
    // Must be an Akamai-delivered hostname (EdgeWorkers sub-requests go through a property),
    // fronting the rl-adapter GTM property.
    url: 'https://rl-adapter.example.com/v1/rl/hit',
    tokenVar: 'PMUSER_RL_TOKEN',
    timeoutMs: 150,
  },
  clientIp: { variable: 'PMUSER_RL_CLIENT_IP', header: 'True-Client-IP' },
  jwt: {
    header: 'Authorization',
    scheme: 'Bearer',
    verify: false, // set true and supply keys (JWKs) before enforcing on jwt:* alone
    keys: [],
    issuer: undefined,
    audience: undefined,
  },
  origin: { bypassHeader: 'X-RL-Bypass', bypassVar: 'PMUSER_RL_BYPASS' },
  debugHeader: 'X-RL-Result',
  blockStatus: 429,

  policies: [
    {
      // Slew control for a payments API: each client may add 100 TPS per minute.
      id: 'payments-slew',
      type: 'slew',
      match: { hosts: ['api.example.com'], paths: ['/v1/payments*'], methods: ['POST'] },
      key: ['jwt:client_id'],
      step: 100, // TPS the ceiling may rise per interval
      floor: 100, // ceiling for a client with no recent traffic
      interval: 60, // seconds; ceilings change on minute boundaries
      bucketMs: 1000, // rate measured per second
      hold: 1, // intervals of history; raise it so a short lull doesn't reset the ceiling
      reference: 'peak', // 'peak' (busiest second last interval) or 'mean'
      mode: 'shadow',
    },
    {
      // Credential stuffing: logins per client IP.
      id: 'login-ip',
      match: { hosts: ['api.example.com'], paths: ['/oauth2/token'], methods: ['POST'] },
      key: ['ip'],
      limit: 60,
      window: 600,
      mode: 'shadow',
    },
    {
      // Per-user quota from a JWT claim, split by tenant header.
      id: 'api-user',
      match: { hosts: ['api.example.com'], paths: ['/v1/*'] },
      key: ['jwt:sub', 'header:X-Tenant-ID'],
      limit: 3000,
      window: 600,
      mode: 'shadow',
    },
    {
      // Catches callers who drop the token: a policy with a missing key part is skipped.
      id: 'api-ip',
      match: { hosts: ['api.example.com'], paths: ['/v1/*'] },
      key: ['ip'],
      limit: 20000,
      window: 600,
      mode: 'shadow',
    },
    {
      // The same search repeated by one user. Needs the responseProvider bundle.
      id: 'search-repeat',
      match: { hosts: ['api.example.com'], paths: ['/v1/search'], methods: ['POST'] },
      key: ['jwt:sub', 'body:query'],
      limit: 300,
      window: 600,
      mode: 'shadow',
    },
  ],
};
