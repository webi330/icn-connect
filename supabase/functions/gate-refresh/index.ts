const fields = {
  "flight": [
    [
      "flightId",
      "flightid",
      "flightNo"
    ],
    []
  ],
  "gate": [
    [
      "gateNumber",
      "gatenumber",
      "gate"
    ],
    []
  ],
  "stand": [
    [
      "fstandPosition",
      "standPosition",
      "stand"
    ],
    []
  ],
  "terminal": [
    [
      "terminalId",
      "terminalid",
      "terminal"
    ],
    []
  ],
  "apt_code": [
    [
      "airportCode",
      "airportcode"
    ],
    []
  ],
  "apt_name": [
    [
      "airport",
      "airportName"
    ],
    []
  ],
  "sched": [
    [
      "scheduleDatetime",
      "scheduleDateTime",
      "scheduledatetime"
    ],
    [
      "schedule"
    ]
  ],
  "est": [
    [
      "estimatedDatetime",
      "estimatedDateTime",
      "estimateddatetime"
    ],
    [
      "estimated",
      "changed"
    ]
  ],
  "actual": [
    [
      "actualDatetime",
      "actualDateTime"
    ],
    [
      "actual"
    ]
  ],
  "reg": [
    [
      "acReg",
      "registrationNo",
      "regNo",
      "aircraftRegNo",
      "acRegNo",
      "aircraftRegistration"
    ],
    [
      "reg"
    ]
  ],
  "type": [
    [
      "acType",
      "aircraftSubtype",
      "aircraftSubType",
      "acSubType",
      "subtype"
    ],
    [
      "subtype",
      "actype",
      "aircrafttype"
    ]
  ],
  "remark": [
    [
      "remark",
      "status"
    ],
    [
      "remark"
    ]
  ],
  "master": [
    [
      "masterflightid",
      "masterFlightId"
    ],
    [
      "master"
    ]
  ]
};
const base = "https://apis.data.go.kr/B551177/statusOfPaxFltDeOdpT2";
const directions = { ARR: "getPaxFltArrivalsDeOdpT2", DEP: "getPaxFltDeparturesDeOdpT2" };
const formatKst = (date) => new Date(date.getTime() + 9 * 3600000).toISOString().slice(0, 16);

function normalize(rows, dir) {
  const flights = new Map();
  for (const row of rows) {
    const values = Object.fromEntries(Object.entries(row).map(([k,v]) => [k.toLowerCase(), String(v ?? "").trim()]));
    const get = (field) => {
      const [aliases, fragments] = fields[field];
      return aliases.map(name => values[name.toLowerCase()]).find(Boolean)
        ?? Object.entries(values).find(([key,val]) => val && fragments.some(fragment => key.includes(fragment)))?.[1] ?? "";
    };
    const time = (field) => {
      const m = get(field).replace(/\D/g, "").match(/^(\d{4})(\d\d)(\d\d)(\d\d)(\d\d)/);
      if (!m) return null;
      const value = `${m[1]}-${m[2]}-${m[3]}T${m[4]}:${m[5]}`;
      const date = new Date(value + "Z");
      return Number.isFinite(date.getTime()) && date.toISOString().startsWith(value) ? value : null;
    };
    const sched = time("sched");
    if (!sched) continue;
    const flight = get("flight"), reg = get("reg"), apt = get("apt_code");
    const gate = get("gate").replace(/\D/g, "") || get("stand").replace(/\D/g, "");
    const est = time("est");
    const done = (dir === "ARR" ? ["도착", "착륙"] : ["출발"]).includes(get("remark"));
    const actual = time("actual") ?? (done ? est || sched : null);
    const master = !get("master") || get("master") === flight;
    const id = JSON.stringify([reg || gate + "|" + apt, sched]);
    if (!flights.has(id) || (master && !flights.get(id).master)) {
      flights.set(id, {master, flight: {dir, flight, reg, gate, apt, sched, est: est === sched ? null : est, actual, type: get("type"), aptName: get("apt_name")}});
    }
  }
  return [...flights.values()].map(record => record.flight);
}

async function fetchFlights(dir, date, key, signal) {
  const rows = [];
  for (let page = 1; page <= 20; page++) {
    const query = new URLSearchParams({serviceKey: key, type: "json", pageNo: String(page), numOfRows: "1000", searchdtCode: "E", searchDate: date.replaceAll("-", ""), searchFrom: "0000", searchTo: "2400"});
    const res = await fetch(`${base}/${directions[dir]}?${query}`, {signal, headers: {Accept: "application/json"}});
    if (!res.ok) throw new Error("Airport API unavailable");
    const {response} = await res.json();
    const code = String(response?.header?.resultCode ?? "");
    const body = response?.body;
    if (!body || !["00", "0"].includes(code)) throw new Error("Airport API rejected the request");
    const items = Array.isArray(body.items) ? body.items : body.items?.item;
    const batch = Array.isArray(items) ? items : items ? [items] : [];
    rows.push(...batch);
    const total = Number(body.totalCount ?? rows.length);
    if (rows.length >= total) return normalize(rows, dir);
    if (!batch.length) break;
  }
  throw new Error("Airport API returned incomplete data");
}

async function fetchWeather() {
  const response = await fetch("https://aviationweather.gov/api/data/metar?ids=RKSI&format=json", {signal: AbortSignal.timeout(8000)});
  if (!response.ok) return null;
  const [w] = await response.json();
  if (!w?.rawOb || !w.obsTime) return null;
  const obs = formatKst(new Date(w.obsTime * 1000));
  const clouds = (w.clouds ?? []).filter(c => ["BKN", "OVC", "VV"].includes(c.cover) && Number.isFinite(c.base));
  const metricVis = w.rawOb.split(" ").slice(2).find(v => /^\d{4}$/.test(v));
  const visM = metricVis ? Number(metricVis) : w.rawOb.includes("CAVOK") ? 9999 : typeof w.visib === "number" ? Math.round(w.visib * 1609) : null;
  return {raw: w.rawOb, obs, wx: (w.wxString ?? "").split(/\s+/).filter(Boolean), wspd: w.wspd ?? null, wgst: w.wgst ?? null, visM, cigFt: clouds.length ? Math.min(...clouds.map(c => c.base)) : null};
}

Deno.serve(async (req) => {
  const origin = req.headers.get("Origin");
  const allowed = ["https://webi330.github.io", "https://icn-t2-gateboard.noblefinch65.chatgpt.site"];
  const headers = {"Access-Control-Allow-Origin": origin && allowed.includes(origin) ? origin : allowed[0], "Access-Control-Allow-Headers": "authorization, apikey, content-type, x-client-info", "Access-Control-Allow-Methods": "POST, OPTIONS", "Cache-Control": "no-store", "Vary": "Origin"};
  const json = (body, status) => Response.json(body, {status, headers});
  if (req.method === "OPTIONS") return new Response(null, {status: 204, headers});
  if (req.method !== "POST") return json({error: "Method not allowed."}, 405);
  if (req.headers.get("apikey") !== "sb_publishable_2R6MPdfc4RPO6okj-my4Bg_sOGkxZqK" || (origin && !allowed.includes(origin))) {
    return json({error: "Unauthorized."}, 401);
  }
  const rawKey = Deno.env.get("ICN_SERVICE_KEY")?.trim();
  if (!rawKey) return json({error: "Airport API key is not configured."}, 503);
  try {
    const serviceKey = Deno.env.get("SUPABASE_SERVICE_ROLE_KEY");
    const slot = await fetch(Deno.env.get("SUPABASE_URL") + "/rest/v1/rpc/claim_gate_refresh", {
      method: "POST", headers: {apikey: serviceKey, Authorization: "Bearer " + serviceKey, "Content-Type": "application/json"},
      body: "{}", signal: AbortSignal.timeout(5000)
    });
    if (!slot.ok) return json({error: "Refresh service unavailable."}, 503);
    if (await slot.json() !== true) return json({error: "Another update recently started. Try again in a minute."}, 429);
    const key = decodeURIComponent(rawKey);
    const now = new Date();
    const dates = [-1,0,1].map(offset => formatKst(new Date(now.getTime() + offset * 86400000)).slice(0, 10));
    const stamp = formatKst(now);
    const signal = AbortSignal.timeout(50000);
    const weather = fetchWeather().catch(() => null);
    const flights = [];
    for (const date of [dates[1], dates[0], dates[2]]) {
      for (const dir of ["ARR", "DEP"]) flights.push(...await fetchFlights(dir, date, key, signal));
    }
    if (!flights.length) return json({error: "Airport API returned no flights."}, 502);
    const seen = new Map(flights.map(f => [JSON.stringify([f.dir, f.flight, f.sched, f.gate]), f]));
    return json({generatedAt: stamp, intervalMin: 3, range: {from: dates[0], to: dates[2]}, terminal: "T2", flights: [...seen.values()], sources: {arr: stamp, dep: stamp}, weather: await weather}, 200);
  } catch {
    return json({error: "Airport data could not be updated. Try again."}, 502);
  }
});