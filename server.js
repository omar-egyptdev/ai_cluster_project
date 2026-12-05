import http from "http";
import fs from "fs";
import path from "path";
import crypto from "crypto";
import { fileURLToPath } from "url";
import "dotenv/config";
import pg from "pg";

const { Pool } = pg;

const PORT = process.env.PORT ? Number(process.env.PORT) : 4712;
const HOST = "0.0.0.0";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

if (!process.env.DATABASE_URL && !process.env.VERCEL) {
  console.error("DATABASE_URL is not set. Add it to your .env file before starting Atlas.");
}

const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  ssl: { rejectUnauthorized: false },
  max: 5,
  idleTimeoutMillis: 30000,
  connectionTimeoutMillis: 10000
});

pool.on("error", (err) => {
  console.error("Postgres pool error:", err.message);
});

const BOOT_TIME = Date.now();
const POWER_RATE_PER_KWH = 12000;
let activeBillingUserId = null;
let fleetPowered = true;
let billingPromise = null;

/* ---------- SSE clients ---------- */
const sseClients = new Set();

async function sseBroadcast(event, data) {
  const payload = "event: " + event + "\ndata: " + JSON.stringify(data) + "\n\n";
  for (const res of sseClients) {
    try { res.write(payload); } catch (e) { sseClients.delete(res); }
  }

  const realtimeUrl = process.env.ATLAS_REALTIME_URL;
  const publishSecret = process.env.ATLAS_INTERNAL_PUBLISH_SECRET;
  if (realtimeUrl && publishSecret) {
    try {
      const response = await fetch(realtimeUrl.replace(/\/$/, "") + "/internal/publish", {
        method: "POST",
        headers: { "Content-Type": "application/json", "Authorization": "Bearer " + publishSecret },
        body: JSON.stringify({ event, data })
      });
      if (!response.ok) console.error("Realtime publish failed:", response.status);
    } catch (error) {
      console.error("Realtime publish failed:", error.message);
    }
  }
}

/* Detect balance edits made directly in PostgreSQL/Neon.
   The API's own writes already broadcast immediately; this poll also
   catches changes made outside this Node.js process. */
let bankBalanceSnapshot = null;
let bankBalancePollInFlight = false;

async function pollBankBalanceChanges() {
  if (bankBalancePollInFlight) return;
  bankBalancePollInFlight = true;
  try {
    const { rows } = await pool.query(
      "SELECT id, balance::text AS balance FROM users ORDER BY id ASC"
    );
    const snapshot = JSON.stringify(rows.map(row => [row.id, row.balance]));
    if (bankBalanceSnapshot === null) {
      bankBalanceSnapshot = snapshot;
      return;
    }
    if (snapshot !== bankBalanceSnapshot) {
      bankBalanceSnapshot = snapshot;
      await sseBroadcast("bank", { type: "balances_updated", source: "database" });
    }
  } catch (e) {
    console.error("Bank balance monitor failed:", e.message);
  } finally {
    bankBalancePollInFlight = false;
  }
}

const POWER_SCALE_DIGITS = 6;
const POWER_SCALE = 10n ** BigInt(POWER_SCALE_DIGITS);

function decimalToScaledBigInt(value, scaleDigits = POWER_SCALE_DIGITS) {
  const match = String(value).trim().match(/^([+-]?)(?:(\d+)(?:\.(\d*))?|\.(\d+))(?:e([+-]?\d+))?$/i);
  if (!match) throw new Error(`Invalid numeric power value: ${value}`);
  const sign = match[1] === "-" ? -1n : 1n;
  const whole = match[2] || "0";
  const fraction = match[3] ?? match[4] ?? "";
  const exponent = Number(match[5] || 0);
  if (!Number.isSafeInteger(exponent) || Math.abs(exponent) > 1100) {
    throw new RangeError("Power exponent is outside the supported precision range.");
  }
  const digits = BigInt((whole + fraction).replace(/^0+(?=\d)/, "") || "0");
  const shift = exponent - fraction.length + scaleDigits;
  if (Math.abs(shift) > 1100) throw new RangeError("Power value is outside the supported precision range.");
  if (shift >= 0) return sign * digits * (10n ** BigInt(shift));
  const divisor = 10n ** BigInt(-shift);
  const quotient = digits / divisor;
  const remainder = digits % divisor;
  return sign * (quotient + (remainder * 2n >= divisor ? 1n : 0n));
}

function formatScaledBigInt(value, scaleDigits = POWER_SCALE_DIGITS) {
  const negative = value < 0n;
  const absolute = negative ? -value : value;
  const scale = 10n ** BigInt(scaleDigits);
  const whole = absolute / scale;
  const fraction = (absolute % scale).toString().padStart(scaleDigits, "0");
  return `${negative ? "-" : ""}${whole}.${fraction}`;
}

function parsePowerKWScaled(value) {
  const match = String(value || "").replace(/,/g, "").match(/([+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]?\d+)?)\s*(MW|GW|KW)/i);
  if (!match) return 0n;
  const amount = decimalToScaledBigInt(match[1]);
  const unit = match[2].toUpperCase();
  const multiplier = unit === "GW" ? 1_000_000n : unit === "MW" ? 1_000n : 1n;
  return amount * multiplier;
}

async function runBillingTick({ strict = false } = {}) {
  if (billingPromise) {
    try {
      return await billingPromise;
    } catch (error) {
      if (strict) throw error;
      return null;
    }
  }

  const operation = (async () => {
    const { rows } = await pool.query("SELECT atlas_process_billing_tick() AS result");
    let result = rows[0]?.result;
    if (typeof result === "string") result = JSON.parse(result);
    if (!result || typeof result.powered !== "boolean") {
      throw new Error("Billing routine returned an invalid result");
    }

    fleetPowered = result.powered;
    if (result.balanceChanged) {
      await sseBroadcast("bank", {
        type: "balances_updated",
        source: "database",
        balanceHash: result.balanceHash
      });
    }
    if (Array.isArray(result.affectedBalances) && result.affectedBalances.length) {
      await sseBroadcast("bank", {
        type: "balances",
        balances: result.affectedBalances,
        source: "billing"
      });
    }
    if (result.processed) {
      await sseBroadcast("billing", {
        powered: fleetPowered,
        totalKW: result.totalKW,
        chargePerSecond: result.chargePerSecond,
        chargeTotal: result.chargeTotal,
        systemBalance: result.systemBalance,
        elapsedSeconds: result.elapsedSeconds,
        requestedElapsedSeconds: result.requestedElapsedSeconds,
        settledAt: result.settledAt
      });
    }
    return result;
  })();

  billingPromise = operation;
  try {
    return await operation;
  } catch (error) {
    console.error("Billing tick failed:", error?.message || String(error));
    if (strict) throw error;
    return null;
  } finally {
    if (billingPromise === operation) billingPromise = null;
  }
}

/* ---------- schema ---------- */
async function ensureSchema() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS users (
      id SERIAL PRIMARY KEY,
      username TEXT UNIQUE NOT NULL,
      password TEXT NOT NULL,
      created_at TIMESTAMPTZ DEFAULT NOW()
    );
  `);

  await pool.query(`
    ALTER TABLE users
    ADD COLUMN IF NOT EXISTS balance NUMERIC(30,2) NOT NULL DEFAULT 0
  `);

  await pool.query(`
    ALTER TABLE users
    ALTER COLUMN balance TYPE NUMERIC(1000,2)
  `);

  // Persist fractional-cent billing carry so tiny proportional shares accumulate
  // fairly across ticks instead of repeatedly favoring the same account IDs.
  await pool.query(`
    ALTER TABLE users
    ADD COLUMN IF NOT EXISTS billing_remainder NUMERIC(1000,100) NOT NULL DEFAULT 0
  `);

  await pool.query(`
    ALTER TABLE users
    ALTER COLUMN billing_remainder TYPE NUMERIC(1000,100)
  `);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS sessions (
      token TEXT PRIMARY KEY,
      user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
      created_at TIMESTAMPTZ DEFAULT NOW(),
      expires_at TIMESTAMPTZ NOT NULL
    );
  `);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS transactions (
      id SERIAL PRIMARY KEY,
      from_user INTEGER REFERENCES users(id) ON DELETE SET NULL,
      to_user INTEGER REFERENCES users(id) ON DELETE SET NULL,
      amount NUMERIC(1000,2) NOT NULL,
      kind TEXT NOT NULL,
      description TEXT,
      created_at TIMESTAMPTZ DEFAULT NOW()
    );
  `);

  await pool.query(`
    ALTER TABLE transactions
    ALTER COLUMN amount TYPE NUMERIC(1000,2)
  `);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS clusters (
      id TEXT PRIMARY KEY,
      name TEXT NOT NULL,
      ram TEXT NOT NULL,
      cpu TEXT NOT NULL,
      gpu TEXT NOT NULL,
      storage TEXT,
      net TEXT,
      power TEXT,
      uptime INTEGER DEFAULT 0,
      load INTEGER DEFAULT 30,
      temp INTEGER DEFAULT 45,
      description TEXT,
      strength INTEGER DEFAULT 1,
      created_at TIMESTAMPTZ DEFAULT NOW(),
      updated_at TIMESTAMPTZ DEFAULT NOW()
    );
  `);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS vms (
      id TEXT PRIMARY KEY,
      name TEXT NOT NULL,
      os TEXT NOT NULL,
      cpu_model TEXT NOT NULL DEFAULT 'Custom CPU',
      cpu_count INTEGER NOT NULL DEFAULT 1,
      ram NUMERIC NOT NULL,
      ram_unit TEXT NOT NULL DEFAULT 'GB',
      storage JSONB NOT NULL DEFAULT '{}'::jsonb,
      description TEXT,
      running BOOLEAN NOT NULL DEFAULT TRUE,
      uptime INTEGER DEFAULT 0,
      load INTEGER DEFAULT 15,
      ram_use INTEGER DEFAULT 25,
      created_at TIMESTAMPTZ DEFAULT NOW(),
      updated_at TIMESTAMPTZ DEFAULT NOW()
    );
  `);

  // Add new VM fields without deleting legacy VM rows or tables.
  await pool.query(`
    ALTER TABLE vms
      ADD COLUMN IF NOT EXISTS cpu_model TEXT NOT NULL DEFAULT 'Custom CPU',
      ADD COLUMN IF NOT EXISTS cpu_count INTEGER NOT NULL DEFAULT 1,
      ADD COLUMN IF NOT EXISTS ram_unit TEXT NOT NULL DEFAULT 'GB',
      ADD COLUMN IF NOT EXISTS storage JSONB NOT NULL DEFAULT '{}'::jsonb,
      ADD COLUMN IF NOT EXISTS description TEXT,
      ADD COLUMN IF NOT EXISTS running BOOLEAN NOT NULL DEFAULT TRUE,
      ADD COLUMN IF NOT EXISTS uptime INTEGER DEFAULT 0,
      ADD COLUMN IF NOT EXISTS load INTEGER DEFAULT 15,
      ADD COLUMN IF NOT EXISTS ram_use INTEGER DEFAULT 25,
      ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ DEFAULT NOW(),
      ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ DEFAULT NOW()
  `);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS nas_servers (
      id TEXT PRIMARY KEY,
      name TEXT NOT NULL,
      cap NUMERIC NOT NULL,
      unit TEXT NOT NULL DEFAULT 'TB',
      icon TEXT DEFAULT '💾',
      description TEXT,
      uptime INTEGER DEFAULT 0,
      load INTEGER DEFAULT 25,
      iops INTEGER DEFAULT 100,
      created_at TIMESTAMPTZ DEFAULT NOW(),
      updated_at TIMESTAMPTZ DEFAULT NOW()
    );
  `);
  await applyMigrations();
}

async function applyMigrations() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS atlas_schema_migrations (
      name TEXT PRIMARY KEY,
      applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);

  const directory = path.join(__dirname, "database", "migrations");
  if (!fs.existsSync(directory)) return;

  const migrations = fs.readdirSync(directory)
    .filter((name) => name.endsWith(".sql"))
    .sort();

  for (const name of migrations) {
    const client = await pool.connect();
    try {
      await client.query("BEGIN");
      await client.query("SELECT pg_advisory_xact_lock(hashtext('atlas_schema_migrations'))");
      const existing = await client.query(
        "SELECT 1 FROM atlas_schema_migrations WHERE name = $1",
        [name]
      );
      if (!existing.rowCount) {
        const sql = fs.readFileSync(path.join(directory, name), "utf8");
        await client.query(sql);
        await client.query("INSERT INTO atlas_schema_migrations (name) VALUES ($1)", [name]);
      }
      await client.query("COMMIT");
    } catch (error) {
      await client.query("ROLLBACK").catch(() => {});
      throw error;
    } finally {
      client.release();
    }
  }
}

async function getFleetPowered() {
  const { rows } = await pool.query(
    "SELECT fleet_powered FROM atlas_runtime_state WHERE id = 1"
  );
  if (!rows.length) return fleetPowered;
  fleetPowered = rows[0].fleet_powered !== false;
  return fleetPowered;
}

async function seedIfEmpty() {
  const { rows } = await pool.query("SELECT COUNT(*)::int AS n FROM clusters");
  if (rows[0].n > 0) return;
  console.log("Seeding default fleet into Postgres…");

  const baseClusters = [
    {name:"Astra-01", id:"ATL-A01", ram:"12 TB", cpu:"2× AMD EPYC 9975", gpu:"96× AMD Instinct MI300X", storage:"80 PB Micron 2100 ION NVMe Gen5", net:"2× 800 Gb/s InfiniBand", power:"42 kW", uptime:187, load:38, temp:48, desc:"Entry compute fabric with high-density GPU acceleration, redundant storage controllers and dual fabric uplinks.", strength:1},
    {name:"Helios-02", id:"ATL-H02", ram:"24 TB", cpu:"4× AMD EPYC 9975", gpu:"256× AMD Instinct MI300X", storage:"120 PB Micron Gen5 NVMe", net:"4× 800 Gb/s InfiniBand", power:"91 kW", uptime:329, load:46, temp:51, desc:"Balanced training cluster designed for large parallel workloads and distributed model serving.", strength:2},
    {name:"Orion-03", id:"ATL-O03", ram:"48 TB", cpu:"8× AMD EPYC 9975", gpu:"768× AMD Instinct MI300X", storage:"180 PB Micron Gen5 NVMe", net:"8× 800 Gb/s InfiniBand", power:"180 kW", uptime:611, load:52, temp:53, desc:"High-throughput GPU fabric with expanded memory bandwidth and dedicated storage lanes.", strength:3},
    {name:"Titan-04", id:"ATL-T04", ram:"96 TB", cpu:"16× AMD EPYC 9975", gpu:"1,536× AMD Instinct MI300X", storage:"240 PB Micron Gen5 NVMe", net:"16× 800 Gb/s InfiniBand", power:"360 kW", uptime:844, load:61, temp:56, desc:"Large-scale accelerator cluster with redundant control planes and multi-rail GPU interconnect.", strength:4},
    {name:"Nova-05", id:"ATL-N05", ram:"192 TB", cpu:"32× AMD EPYC 9975", gpu:"3,072× AMD Instinct MI300X", storage:"300 PB Micron Gen5 NVMe", net:"32× 800 Gb/s InfiniBand", power:"710 kW", uptime:1207, load:58, temp:55, desc:"Dense AI compute environment with enormous shared memory and distributed NVMe capacity.", strength:5},
    {name:"Hyperion-06", id:"ATL-Y06", ram:"384 TB", cpu:"64× AMD EPYC 9975", gpu:"6,144× AMD Instinct MI300X", storage:"360 PB Micron Gen5 NVMe", net:"64× 800 Gb/s InfiniBand", power:"1.4 MW", uptime:1592, load:67, temp:58, desc:"Hyperscale accelerator fabric with independent power domains and redundant storage metadata nodes.", strength:6},
    {name:"Eclipse-07", id:"ATL-E07", ram:"512 TB", cpu:"128× AMD EPYC 9975", gpu:"12,776× AMD Instinct MI300X", storage:"420 PB Micron Gen5 NVMe", net:"128× 800 Gb/s InfiniBand", power:"2.9 MW", uptime:2214, load:72, temp:59, desc:"Massive distributed compute platform built around extreme GPU parallelism and multi-petabyte NVMe tiers.", strength:7},
    {name:"Zenith-08", id:"ATL-Z08", ram:"768 TB", cpu:"192× AMD EPYC 9975", gpu:"89,000× AMD Instinct MI300X", storage:"500 PB Micron Gen5 NVMe", net:"256× 800 Gb/s InfiniBand", power:"18.6 MW", uptime:4381, load:79, temp:61, desc:"Maximum-scale accelerator fabric with enormous memory, storage and network capacity.", strength:8}
  ];

  const prefixes = ["Apex","Vortex","Pulse","Quantum","Nebula","Spectra","Pulsar","Quasar","Chrono","Aether","Sol","Lynx","Cygnus","Pegasus","Phoenix","Hydra","Vanguard","Sentinel","Krypton","Obsidian","Atlas","Valhalla"];
  const gpus = ["AMD Instinct MI300X","NVIDIA H100 SXM5","NVIDIA H200 NVL","NVIDIA B200 HGX","AMD Instinct MI325X"];
  const cpus = ["AMD EPYC 9975","AMD EPYC 9654","Intel Xeon Platinum 8592+"];

  const generated = [];
  for (let i = 9; i <= 208; i++) {
    const prefix = prefixes[(i - 9) % prefixes.length];
    const tier = Math.min(10, Math.floor(i / 20) + 1);
    const gpuCount = (i * 256) % 95000 + 128;
    const cpuCount = Math.pow(2, (i % 6) + 2);
    const ramGB = Math.pow(2, (i % 8) + 4);
    const ramStr = ramGB >= 1024 ? (ramGB / 1024) + " PB" : ramGB + " TB";
    const pwr = Math.round(40 + (i * 85));
    const pwrStr = pwr >= 1000 ? (pwr / 1000).toFixed(1) + " MW" : pwr + " kW";
    const idNum = String(i).padStart(3, "0");

    generated.push({
      name: `${prefix}-${idNum}`,
      id: `ATL-${prefix.slice(0,3).toUpperCase()}${idNum}`,
      ram: ramStr,
      cpu: `${cpuCount}× ${cpus[i % cpus.length]}`,
      gpu: `${gpuCount.toLocaleString("en-US")}× ${gpus[i % gpus.length]}`,
      storage: `${(i * 15 % 800) + 50} PB Micron Gen5 NVMe`,
      net: `${Math.pow(2, (i % 6) + 1)}× 800 Gb/s InfiniBand`,
      power: pwrStr,
      uptime: Math.floor(100 + Math.random() * 5000),
      load: 30 + Math.floor(Math.random() * 55),
      temp: 45 + Math.floor(Math.random() * 20),
      desc: `Hyperscale compute cluster Tier ${tier} provisioned for large distributed training and AI inference routing.`,
      strength: tier
    });
  }

  const all = [...baseClusters, ...generated];

  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    for (const c of all) {
      await client.query(
        `INSERT INTO clusters (id,name,ram,cpu,gpu,storage,net,power,uptime,load,temp,description,strength)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
         ON CONFLICT (id) DO NOTHING`,
        [c.id, c.name, c.ram, c.cpu, c.gpu, c.storage, c.net, c.power, c.uptime, c.load, c.temp, c.desc, c.strength]
      );
    }

    const nasDefaults = [
      {id:"NAS-VAULT1", name:"Vault-NAS-01", cap:500, unit:"TB", icon:"💾", desc:"Primary high-throughput flash storage pool", load:42, iops:180, uptime:1200},
      {id:"NAS-ARCHV2", name:"Archive-NAS-02", cap:1.2, unit:"PB", icon:"🗄️", desc:"Long-term cold dataset archive tier", load:28, iops:95, uptime:3400},
      {id:"NAS-GLCR03", name:"Glacier-NAS-03", cap:2.5, unit:"PB", icon:"☁️", desc:"Cloud-replicated deep backup vault", load:15, iops:45, uptime:5100},
      {id:"NAS-OMEG04", name:"Omega-NAS-04", cap:800, unit:"TB", icon:"🛡️", desc:"Encrypted mission-critical model checkpoint storage", load:61, iops:230, uptime:890},
      {id:"NAS-HYPER5", name:"Hyper-NAS-05", cap:600, unit:"TB", icon:"🌀", desc:"Ultra-low-latency NVMe-oF scratch pool", load:78, iops:380, uptime:450},
      {id:"NAS-DEEP06", name:"DeepData-NAS-06", cap:4, unit:"PB", icon:"📦", desc:"Massive training dataset repository", load:54, iops:310, uptime:2800},
      {id:"NAS-CTDL07", name:"Citadel-NAS-07", cap:1.5, unit:"PB", icon:"🧱", desc:"Redundant block storage for active fleet control", load:33, iops:140, uptime:6200}
    ];
    for (const n of nasDefaults) {
      await client.query(
        `INSERT INTO nas_servers (id,name,cap,unit,icon,description,load,iops,uptime)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
         ON CONFLICT (id) DO NOTHING`,
        [n.id, n.name, n.cap, n.unit, n.icon, n.desc, n.load, n.iops, n.uptime]
      );
    }

    const vmDefaults = [
      {id:"VM-BUILD01", name:"build-runner-01", os:"Ubuntu 24.04 LTS",
       cpuModel:"AMD EPYC 9975", cpuCount:16, ram:64, ramUnit:"GB",
       storage:{type:"NVMe", size:1, unit:"TB", gen:"Gen4"}, desc:"CI build runner for nightly pipelines",
       load:34, ramUse:52, uptime:420, running:true},
      {id:"VM-WIN02", name:"win-license-02", os:"Windows Server 2022",
       cpuModel:"Intel Xeon Platinum 8592+", cpuCount:8, ram:32, ramUnit:"GB",
       storage:{type:"SATA SSD", size:500, unit:"GB", formFactor:'2.5"'}, desc:"License server and internal tooling host",
       load:21, ramUse:44, uptime:1890, running:true},
      {id:"VM-ARCH03", name:"archive-box-03", os:"Debian 12",
       cpuModel:"AMD EPYC 9654", cpuCount:4, ram:16, ramUnit:"GB",
       storage:{type:"SATA HDD", size:8, unit:"TB", formFactor:'3.5"'}, desc:"Bulk archive and dataset staging",
       load:11, ramUse:28, uptime:7300, running:true},
      {id:"VM-EDGE04", name:"edge-cache-04", os:"Alpine Linux 3.20",
       cpuModel:"AMD EPYC 9975", cpuCount:2, ram:8, ramUnit:"GB",
       storage:{type:"NVMe", size:256, unit:"GB", gen:"Gen5"}, desc:"Edge cache and DNS resolver",
       load:47, ramUse:61, uptime:260, running:true}
    ];
    for (const v of vmDefaults) {
      await client.query(
        `INSERT INTO vms (id,name,os,cpu_model,cpu_count,ram,ram_unit,storage,description,running,load,ram_use,uptime)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
         ON CONFLICT (id) DO NOTHING`,
        [v.id, v.name, v.os, v.cpuModel, v.cpuCount, v.ram, v.ramUnit,
         JSON.stringify(v.storage), v.desc, v.running, v.load, v.ramUse, v.uptime]
      );
    }

    await client.query("COMMIT");
    console.log(`Seeded ${all.length} clusters, ${nasDefaults.length} NAS, ${vmDefaults.length} VMs.`);
  } catch (e) {
    await client.query("ROLLBACK");
    console.error("Seed failed:", e.message);
    throw e;
  } finally {
    client.release();
  }
}

/* ---------- row mappers ---------- */
function mapCluster(r) {
  return {
    id: r.id, name: r.name, ram: r.ram, cpu: r.cpu, gpu: r.gpu,
    storage: r.storage, net: r.net, power: r.power,
    uptime: r.uptime, load: r.load, temp: r.temp,
    desc: r.description, strength: r.strength
  };
}
function mapVm(r) {
  return {
    id: r.id, name: r.name, os: r.os,
    cpuModel: r.cpu_model, cpuCount: r.cpu_count,
    ram: Number(r.ram), ramUnit: r.ram_unit,
    storage: r.storage || {}, desc: r.description,
    running: r.running, uptime: r.uptime, load: r.load, ramUse: r.ram_use
  };
}
function mapNas(r) {
  return {
    id: r.id, name: r.name, cap: Number(r.cap), unit: r.unit,
    icon: r.icon, desc: r.description,
    uptime: r.uptime, load: r.load, iops: r.iops
  };
}
function mapUser(r) {
  return {
    id: r.id,
    username: r.username,
    balance: String(r.balance ?? "0")
  };
}
function mapTransaction(r) {
  return {
    id: r.id,
    fromUser: r.from_user,
    toUser: r.to_user,
    fromName: r.from_name || null,
    toName: r.to_name || null,
    amount: Number(r.amount),
    kind: r.kind,
    description: r.description,
    createdAt: r.created_at
  };
}

/* ---------- helpers ---------- */
function sendJson(res, status, obj, extraHeaders) {
  const body = JSON.stringify(obj);
  const headers = {
    "Content-Type": "application/json; charset=utf-8",
    "Content-Length": Buffer.byteLength(body),
    ...(extraHeaders || {})
  };
  res.writeHead(status, headers);
  res.end(body);
}

/* Prefetch hints per file. Sent as Link headers so the browser starts
   downloading the next page in the background. */
const PREFETCH_HINTS = {
  "index.html": "</bank.html>; rel=prefetch",
  "bank.html":  "</>; rel=prefetch",
  "login.html": "</>; rel=prefetch"
};

/* Serve an HTML file with ETag + 304 + prefetch hint. */
function sendFileCached(req, res, filePath, contentType) {
  fs.readFile(filePath, (err, data) => {
    if (err) {
      console.error("Failed to load file:", filePath, err.message);
      res.writeHead(500, { "Content-Type": "text/plain; charset=utf-8" });
      res.end("500 - Failed to load file");
      return;
    }

    const etag = '"' + crypto.createHash("md5").update(data).digest("hex") + '"';

    // If the browser already has this version cached, don't resend it.
    const ifNoneMatch = req.headers["if-none-match"];
    if (ifNoneMatch && ifNoneMatch === etag) {
      res.writeHead(304, {
        "ETag": etag,
        "Cache-Control": "no-cache, must-revalidate"
      });
      res.end();
      return;
    }

    const headers = {
      "Content-Type": contentType,
      "Content-Length": data.length,
      "ETag": etag,
      "Cache-Control": "no-cache, must-revalidate"
    };

    const filename = path.basename(filePath);
    if (PREFETCH_HINTS[filename]) {
      headers["Link"] = PREFETCH_HINTS[filename];
    }

    res.writeHead(200, headers);
    res.end(data);
  });
}

function readJsonBody(req) {
  return new Promise((resolve, reject) => {
    let raw = "";
    let tooBig = false;
    req.on("data", (chunk) => {
      raw += chunk;
      if (raw.length > 1_000_000) { tooBig = true; req.destroy(); }
    });
    req.on("end", () => {
      if (tooBig) return reject(new Error("Body too large"));
      if (!raw) return resolve({});
      try { resolve(JSON.parse(raw)); }
      catch (e) { reject(new Error("Invalid JSON")); }
    });
    req.on("error", reject);
  });
}

function parseCookies(req) {
  const header = req.headers.cookie || "";
  const out = {};
  header.split(";").forEach(p => {
    const idx = p.indexOf("=");
    if (idx === -1) return;
    const k = p.slice(0, idx).trim();
    const v = p.slice(idx + 1).trim();
    if (k) out[k] = decodeURIComponent(v);
  });
  return out;
}

function setCookie(res, name, value, opts) {
  const parts = [`${name}=${encodeURIComponent(value)}`];
  if (opts) {
    if (opts.maxAge != null) parts.push(`Max-Age=${opts.maxAge}`);
    if (opts.path) parts.push(`Path=${opts.path}`);
    if (opts.httpOnly) parts.push("HttpOnly");
    if (opts.sameSite) parts.push(`SameSite=${opts.sameSite}`);
  }
  const existing = res.getHeader("Set-Cookie");
  const cookieStr = parts.join("; ");
  res.setHeader("Set-Cookie", existing ? [].concat(existing, cookieStr) : cookieStr);
}

const SESSION_COOKIE = "atlas_session";
const SESSION_TTL_MS = 7 * 24 * 60 * 60 * 1000;

function newSessionToken() {
  return crypto.randomBytes(32).toString("hex");
}

async function createSession(userId) {
  const token = newSessionToken();
  const expiresAt = new Date(Date.now() + SESSION_TTL_MS);
  await pool.query(
    `INSERT INTO sessions (token, user_id, expires_at) VALUES ($1, $2, $3)`,
    [token, userId, expiresAt]
  );
  return { token, expiresAt };
}

async function getSessionUser(req) {
  const authorization = String(req.headers?.authorization || "");
  const bearerToken = authorization.startsWith("Bearer ") ? authorization.slice(7).trim() : "";
  const cookies = parseCookies(req);
  const token = bearerToken || cookies[SESSION_COOKIE];
  if (!token) return null;
  const { rows } = await pool.query(
    `SELECT u.id, u.username, u.balance, s.expires_at
     FROM sessions s JOIN users u ON u.id = s.user_id
     WHERE s.token = $1`,
    [token]
  );
  if (!rows.length) return null;
  const row = rows[0];
  if (new Date(row.expires_at).getTime() < Date.now()) {
    await pool.query(`DELETE FROM sessions WHERE token = $1`, [token]);
    return null;
  }
  activeBillingUserId = row.id;
  return { id: row.id, username: row.username, balance: String(row.balance ?? "0") };
}

async function deleteSession(req) {
  const authorization = String(req.headers?.authorization || "");
  const bearerToken = authorization.startsWith("Bearer ") ? authorization.slice(7).trim() : "";
  const cookies = parseCookies(req);
  const token = bearerToken || cookies[SESSION_COOKIE];
  if (token) {
    await pool.query(`DELETE FROM sessions WHERE token = $1`, [token]);
  }
}

/* ---------- auth endpoints ---------- */
async function handleAuth(req, res, url) {
  const parts = url.pathname.split("/").filter(Boolean);
  const action = parts[2];
  const method = req.method;

  if (action === "login" && method === "POST") {
    const body = await readJsonBody(req);
    const username = String(body.username || "").trim();
    const password = String(body.password || "");

    if (!username || !password) return sendJson(res, 400, { error: "Invalid login" });

    const { rows } = await pool.query(
      `SELECT id, username, password, balance FROM users WHERE username = $1`,
      [username]
    );

    if (!rows.length) return sendJson(res, 401, { error: "Invalid login" });
    if (rows[0].password !== password) return sendJson(res, 401, { error: "Invalid password" });

    const { token, expiresAt } = await createSession(rows[0].id);
    setCookie(res, SESSION_COOKIE, token, {
      maxAge: Math.floor(SESSION_TTL_MS / 1000),
      path: "/",
      httpOnly: true,
      sameSite: "Lax"
    });
    return sendJson(res, 200, {
      ok: true,
      sessionToken: token,
      user: {
        id: rows[0].id,
        username: rows[0].username,
        balance: String(rows[0].balance ?? "0")
      },
      expiresAt: expiresAt.toISOString()
    });
  }

  if (action === "logout" && method === "POST") {
    await deleteSession(req);
    setCookie(res, SESSION_COOKIE, "", {
      maxAge: 0, path: "/", httpOnly: true, sameSite: "Lax"
    });
    return sendJson(res, 200, { ok: true });
  }

  if (action === "me" && method === "GET") {
    const user = await getSessionUser(req);
    if (!user) return sendJson(res, 401, { error: "not authenticated" });
    return sendJson(res, 200, { user });
  }

  return sendJson(res, 404, { error: "unknown auth route" });
}

/* ---------- bank endpoints ---------- */
async function handleBank(req, res, url) {
  const parts = url.pathname.split("/").filter(Boolean);
  const action = parts[2];
  const method = req.method;

  const me = await getSessionUser(req);
  if (!me) return sendJson(res, 401, { error: "not authenticated" });

  if (!action && method === "GET") {
    // Settle any elapsed interval on page load, then return its current rate.
    const billing = await runBillingTick({ strict: true });
    const responseMe = await getSessionUser(req) || me;
    const accounts = await pool.query(
      `SELECT id, username, balance FROM users ORDER BY username ASC`
    );
    const tx = await pool.query(
      `SELECT t.id, t.from_user, t.to_user, t.amount, t.kind, t.description, t.created_at,
              fu.username AS from_name, tu.username AS to_name
       FROM transactions t
       LEFT JOIN users fu ON fu.id = t.from_user
       LEFT JOIN users tu ON tu.id = t.to_user
       ORDER BY t.id DESC
       LIMIT 50`
    );
    return sendJson(res, 200, {
      me: responseMe,
      accounts: accounts.rows.map(mapUser),
      transactions: tx.rows.map(mapTransaction),
      billing: billing ? {
        powered: billing.powered !== false,
        chargePerSecond: String(billing.chargePerSecond ?? "0"),
        systemBalance: String(billing.systemBalance ?? "0"),
        settledAt: billing.settledAt ?? billing.lastBilledAt ?? null
      } : null
    });
  }

  if (action === "deposit" && method === "POST") {
    const body = await readJsonBody(req);
    const amount = Number(body.amount);
    if (!isFinite(amount) || amount <= 0) {
      return sendJson(res, 400, { error: "Invalid amount" });
    }

    // Settle all accrued operating costs before newly deposited funds enter the pool.
    await runBillingTick({ strict: true });
    const updated = await pool.query(
      `UPDATE users SET balance = balance + $1 WHERE id = $2
       RETURNING id, username, balance`,
      [amount, me.id]
    );
    await pool.query(
      `INSERT INTO transactions (from_user, to_user, amount, kind, description)
       VALUES (NULL, $1, $2, 'deposit', $3)`,
      [me.id, amount, `Deposit of $${amount.toLocaleString("en-US")}`]
    );
    const user = mapUser(updated.rows[0]);
    await sseBroadcast("bank", { type: "updated", user });
    return sendJson(res, 200, { ok: true, user });
  }

  if (action === "transfer" && method === "POST") {
    const body = await readJsonBody(req);
    const toUsername = String(body.to || "").trim();
    const amount = Number(body.amount);

    if (!toUsername) return sendJson(res, 400, { error: "Recipient required" });
    if (!isFinite(amount) || amount <= 0) return sendJson(res, 400, { error: "Invalid amount" });
    if (toUsername.toLowerCase() === me.username.toLowerCase()) {
      return sendJson(res, 400, { error: "Cannot send to yourself" });
    }

    const recipient = await pool.query(
      `SELECT id, username, balance FROM users WHERE username = $1`,
      [toUsername]
    );
    if (!recipient.rows.length) return sendJson(res, 404, { error: "Recipient not found" });

    // Settle first, so the sender's funds check includes the latest electricity cost.
    await runBillingTick({ strict: true });
    const client = await pool.connect();
    try {
      await client.query("BEGIN");

      const sender = await client.query(
        `SELECT id, username, balance FROM users WHERE id = $1 FOR UPDATE`,
        [me.id]
      );
      if (Number(sender.rows[0].balance) < amount) {
        await client.query("ROLLBACK");
        return sendJson(res, 400, { error: "Insufficient funds" });
      }

      await client.query(
        `UPDATE users SET balance = balance - $1 WHERE id = $2`,
        [amount, me.id]
      );
      const recv = await client.query(
        `UPDATE users SET balance = balance + $1 WHERE id = $2
         RETURNING id, username, balance`,
        [amount, recipient.rows[0].id]
      );
      await client.query(
        `INSERT INTO transactions (from_user, to_user, amount, kind, description)
         VALUES ($1, $2, $3, 'transfer', $4)`,
        [me.id, recipient.rows[0].id, amount,
         `Transfer of $${amount.toLocaleString("en-US")} from ${me.username} to ${toUsername}`]
      );
      const updatedSender = await client.query(
        `SELECT id, username, balance FROM users WHERE id = $1`,
        [me.id]
      );
      await client.query("COMMIT");

      await sseBroadcast("bank", {
        type: "transfer",
        from: mapUser(updatedSender.rows[0]),
        to: mapUser(recv.rows[0])
      });

      return sendJson(res, 200, {
        ok: true,
        from: mapUser(updatedSender.rows[0]),
        to: mapUser(recv.rows[0])
      });
    } catch (e) {
      await client.query("ROLLBACK");
      console.error("Transfer failed:", e.message);
      return sendJson(res, 500, { error: "Transfer failed" });
    } finally {
      client.release();
    }
  }

  return sendJson(res, 404, { error: "unknown bank route" });
}

/* ---------- data API ---------- */
async function handleApi(req, res, url) {
  const parts = url.pathname.split("/").filter(Boolean);
  const resource = parts[1];
  const id = parts[2] ? decodeURIComponent(parts[2]) : null;
  const method = req.method;

  const currentFleetPowered = await getFleetPowered();
  if (!currentFleetPowered && ["clusters", "vms", "nas"].includes(resource) && method !== "GET") {
    return sendJson(res, 503, { error: "Fleet power is suspended until the balance is restored" });
  }

  if (resource === "realtime" && parts[2] === "ticket" && method === "GET") {
    const user = await getSessionUser(req);
    if (!user) return sendJson(res, 401, { error: "not authenticated" });
    const secret = process.env.ATLAS_REALTIME_SECRET;
    if (!secret) return sendJson(res, 503, { error: "realtime is not configured" });

    const payload = {
      uid: String(user.id),
      exp: Math.floor(Date.now() / 1000) + 60,
      nonce: crypto.randomBytes(12).toString("hex")
    };
    const encoded = Buffer.from(JSON.stringify(payload)).toString("base64url");
    const signature = crypto.createHmac("sha256", secret).update(encoded).digest("base64url");
    return sendJson(res, 200, { ticket: encoded + "." + signature });
  }

  if (resource === "health" && method === "GET") {
    try {
      await pool.query("SELECT 1");
      return sendJson(res, 200, { ok: true, db: "connected", boot: BOOT_TIME });
    } catch (e) {
      return sendJson(res, 500, { ok: false, db: "error", error: e.message });
    }
  }

  if (resource === "state" && method === "GET") {
    const [c, v, n] = await Promise.all([
      pool.query("SELECT * FROM clusters ORDER BY strength DESC, name ASC"),
      pool.query("SELECT * FROM vms ORDER BY name ASC"),
      pool.query("SELECT * FROM nas_servers ORDER BY name ASC")
    ]);
    const me = await getSessionUser(req);
    return sendJson(res, 200, {
      clusters: c.rows.map(mapCluster),
      vms: v.rows.map(mapVm),
      nas: n.rows.map(mapNas),
      bootTime: BOOT_TIME,
      me: me,
      fleetPowered: await getFleetPowered()
    });
  }

  if (resource === "clusters") {
    if (["POST", "PUT", "DELETE"].includes(method)) {
      // Charge the preceding period using the old cluster power/load configuration.
      await runBillingTick({ strict: true });
    }
    if (method === "GET" && !id) {
      const { rows } = await pool.query("SELECT * FROM clusters ORDER BY strength DESC, name ASC");
      return sendJson(res, 200, rows.map(mapCluster));
    }
    if (method === "POST") {
      const b = await readJsonBody(req);
      if (!b.id || !b.name) return sendJson(res, 400, { error: "id and name required" });
      await pool.query(
        `INSERT INTO clusters (id,name,ram,cpu,gpu,storage,net,power,uptime,load,temp,description,strength)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`,
        [b.id, b.name, b.ram || "—", b.cpu || "—", b.gpu || "—", b.storage || "", b.net || "", b.power || "",
         b.uptime ?? 0, b.load ?? 30, b.temp ?? 45, b.desc || "", b.strength ?? 1]
      );
      const { rows } = await pool.query("SELECT * FROM clusters WHERE id=$1", [b.id]);
      const created = mapCluster(rows[0]);
      await sseBroadcast("clusters", { type: "created", item: created });
      return sendJson(res, 201, created);
    }
    if (method === "PUT" && id) {
      const b = await readJsonBody(req);
      const { rows: existing } = await pool.query("SELECT * FROM clusters WHERE id=$1", [id]);
      if (!existing.length) return sendJson(res, 404, { error: "not found" });
      const e = existing[0];
      await pool.query(
        `UPDATE clusters SET name=$1, ram=$2, cpu=$3, gpu=$4, storage=$5, net=$6, power=$7,
           uptime=$8, load=$9, temp=$10, description=$11, strength=$12, updated_at=NOW()
         WHERE id=$13`,
        [b.name ?? e.name, b.ram ?? e.ram, b.cpu ?? e.cpu, b.gpu ?? e.gpu, b.storage ?? e.storage,
         b.net ?? e.net, b.power ?? e.power, b.uptime ?? e.uptime, b.load ?? e.load, b.temp ?? e.temp,
         b.desc ?? e.description, b.strength ?? e.strength, id]
      );
      const { rows } = await pool.query("SELECT * FROM clusters WHERE id=$1", [id]);
      const updated = mapCluster(rows[0]);
      await sseBroadcast("clusters", { type: "updated", item: updated });
      return sendJson(res, 200, updated);
    }
    if (method === "DELETE" && id) {
      const result = await pool.query("DELETE FROM clusters WHERE id=$1", [id]);
      if (result.rowCount === 0) return sendJson(res, 404, { error: "not found" });
      await sseBroadcast("clusters", { type: "deleted", id });
      return sendJson(res, 200, { ok: true, id });
    }
    return sendJson(res, 405, { error: "method not allowed" });
  }

  if (resource === "vms") {
    if (method === "GET" && !id) {
      const { rows } = await pool.query("SELECT * FROM vms ORDER BY name ASC");
      return sendJson(res, 200, rows.map(mapVm));
    }
    if (method === "POST") {
      const b = await readJsonBody(req);
      if (!b.id || !b.name || !b.os) return sendJson(res, 400, { error: "id, name, os required" });
      await pool.query(
        `INSERT INTO vms (id,name,os,cpu_model,cpu_count,ram,ram_unit,storage,description,running,load,ram_use,uptime)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`,
        [b.id, b.name, b.os, b.cpuModel || "Custom CPU", b.cpuCount || 1,
         b.ram || 1, b.ramUnit || "GB",
         JSON.stringify(b.storage || {}), b.desc || "",
         b.running !== false, b.load ?? 15, b.ramUse ?? 25, b.uptime ?? 0]
      );
      const { rows } = await pool.query("SELECT * FROM vms WHERE id=$1", [b.id]);
      const created = mapVm(rows[0]);
      await sseBroadcast("vms", { type: "created", item: created });
      return sendJson(res, 201, created);
    }
    if (method === "PUT" && id) {
      const b = await readJsonBody(req);
      const { rows: existing } = await pool.query("SELECT * FROM vms WHERE id=$1", [id]);
      if (!existing.length) return sendJson(res, 404, { error: "not found" });
      const e = existing[0];
      await pool.query(
        `UPDATE vms SET name=$1, os=$2, cpu_model=$3, cpu_count=$4, ram=$5, ram_unit=$6, storage=$7,
           description=$8, running=$9, load=$10, ram_use=$11, uptime=$12, updated_at=NOW()
         WHERE id=$13`,
        [b.name ?? e.name, b.os ?? e.os, b.cpuModel ?? e.cpu_model, b.cpuCount ?? e.cpu_count,
         b.ram ?? e.ram, b.ramUnit ?? e.ram_unit,
         JSON.stringify(b.storage ?? e.storage), b.desc ?? e.description,
         b.running ?? e.running, b.load ?? e.load, b.ramUse ?? e.ram_use, b.uptime ?? e.uptime, id]
      );
      const { rows } = await pool.query("SELECT * FROM vms WHERE id=$1", [id]);
      const updated = mapVm(rows[0]);
      await sseBroadcast("vms", { type: "updated", item: updated });
      return sendJson(res, 200, updated);
    }
    if (method === "DELETE" && id) {
      const result = await pool.query("DELETE FROM vms WHERE id=$1", [id]);
      if (result.rowCount === 0) return sendJson(res, 404, { error: "not found" });
      await sseBroadcast("vms", { type: "deleted", id });
      return sendJson(res, 200, { ok: true, id });
    }
    return sendJson(res, 405, { error: "method not allowed" });
  }

  if (resource === "nas") {
    if (method === "GET" && !id) {
      const { rows } = await pool.query("SELECT * FROM nas_servers ORDER BY name ASC");
      return sendJson(res, 200, rows.map(mapNas));
    }
    if (method === "POST") {
      const b = await readJsonBody(req);
      if (!b.id || !b.name) return sendJson(res, 400, { error: "id, name required" });
      await pool.query(
        `INSERT INTO nas_servers (id,name,cap,unit,icon,description,load,iops,uptime)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
        [b.id, b.name, b.cap || 1, b.unit || "TB", b.icon || "💾", b.desc || "",
         b.load ?? 25, b.iops ?? 100, b.uptime ?? 0]
      );
      const { rows } = await pool.query("SELECT * FROM nas_servers WHERE id=$1", [b.id]);
      const created = mapNas(rows[0]);
      await sseBroadcast("nas", { type: "created", item: created });
      return sendJson(res, 201, created);
    }
    if (method === "PUT" && id) {
      const b = await readJsonBody(req);
      const { rows: existing } = await pool.query("SELECT * FROM nas_servers WHERE id=$1", [id]);
      if (!existing.length) return sendJson(res, 404, { error: "not found" });
      const e = existing[0];
      await pool.query(
        `UPDATE nas_servers SET name=$1, cap=$2, unit=$3, icon=$4, description=$5,
           load=$6, iops=$7, uptime=$8, updated_at=NOW()
         WHERE id=$9`,
        [b.name ?? e.name, b.cap ?? e.cap, b.unit ?? e.unit, b.icon ?? e.icon,
         b.desc ?? e.description, b.load ?? e.load, b.iops ?? e.iops, b.uptime ?? e.uptime, id]
      );
      const { rows } = await pool.query("SELECT * FROM nas_servers WHERE id=$1", [id]);
      const updated = mapNas(rows[0]);
      await sseBroadcast("nas", { type: "updated", item: updated });
      return sendJson(res, 200, updated);
    }
    if (method === "DELETE" && id) {
      const result = await pool.query("DELETE FROM nas_servers WHERE id=$1", [id]);
      if (result.rowCount === 0) return sendJson(res, 404, { error: "not found" });
      await sseBroadcast("nas", { type: "deleted", id });
      return sendJson(res, 200, { ok: true, id });
    }
    return sendJson(res, 405, { error: "method not allowed" });
  }

  if (resource === "stream" && method === "GET") {
    res.writeHead(200, {
      "Content-Type": "text/event-stream",
      "Cache-Control": "no-cache",
      "Connection": "keep-alive",
      "X-Accel-Buffering": "no"
    });
    res.write(`event: hello\ndata: ${JSON.stringify({ ok: true, bootTime: BOOT_TIME })}\n\n`);
    sseClients.add(res);

    const keepalive = setInterval(() => {
      try { res.write(": ping\n\n"); } catch (e) {}
    }, 25000);

    req.on("close", () => {
      clearInterval(keepalive);
      sseClients.delete(res);
    });
    return;
  }

  return sendJson(res, 404, { error: "unknown api route" });
}

/* ---------- server ---------- */
async function requestHandler(req, res) {
  const url = new URL(req.url, `http://${req.headers.host}`);

  /* ---------- authenticated Cloudflare billing scheduler ---------- */
  if (url.pathname === "/api/internal/billing/tick") {
    if (req.method !== "POST") return sendJson(res, 405, { error: "method not allowed" });
    const secret = process.env.ATLAS_BILLING_CRON_SECRET;
    const supplied = String(req.headers.authorization || "");
    const expected = secret ? "Bearer " + secret : "";
    const suppliedBuffer = Buffer.from(supplied);
    const expectedBuffer = Buffer.from(expected);
    const authorized = !!secret &&
      suppliedBuffer.length === expectedBuffer.length &&
      crypto.timingSafeEqual(suppliedBuffer, expectedBuffer);
    if (!authorized) return sendJson(res, 401, { error: "unauthorized" });

    try {
      const result = await runBillingTick({ strict: true });
      return sendJson(res, 200, {
        ok: true,
        processed: !!result?.processed,
        powered: result?.powered ?? fleetPowered,
        elapsedSeconds: result?.elapsedSeconds ?? 0,
        settledAt: result?.settledAt ?? null
      });
    } catch (error) {
      console.error("Scheduled billing settlement failed:", error?.message || String(error));
      return sendJson(res, 503, { error: "billing settlement failed; elapsed time will be retried" });
    }
  }

  /* ---------- auth routes ---------- */
  if (url.pathname.startsWith("/api/auth/")) {
    try {
      await handleAuth(req, res, url);
    } catch (e) {
      console.error("Auth error:", e.message);
      if (!res.headersSent) sendJson(res, 500, { error: e.message });
    }
    return;
  }

  /* ---------- bank routes ---------- */
  if (url.pathname === "/api/bank" || url.pathname.startsWith("/api/bank/")) {
    try {
      await handleBank(req, res, url);
    } catch (e) {
      console.error("Bank error:", e.message);
      if (!res.headersSent) sendJson(res, 500, { error: e.message });
    }
    return;
  }

  /* ---------- health ---------- */
  if (url.pathname === "/api/health") {
    try {
      await pool.query("SELECT 1");
      return sendJson(res, 200, { ok: true, db: "connected", boot: BOOT_TIME });
    } catch (e) {
      return sendJson(res, 500, { ok: false, db: "error", error: e.message });
    }
  }

  /* ---------- cloud frontend configuration ---------- */
  if (url.pathname === "/atlas-config.js") {
    return sendFileCached(req, res, path.join(__dirname, "atlas-config.js"), "application/javascript; charset=utf-8");
  }

  /* ---------- login ---------- */
  if (url.pathname === "/login" || url.pathname === "/login.html") {
    const user = await getSessionUser(req).catch(() => null);
    if (user) { res.writeHead(302, { Location: "/" }); return res.end(); }
    return sendFileCached(req, res, path.join(__dirname, "login.html"), "text/html; charset=utf-8");
  }

  /* ---------- bank.html ---------- */
  if (url.pathname === "/bank" || url.pathname === "/bank.html") {
    const user = await getSessionUser(req).catch(() => null);
    if (!user) { res.writeHead(302, { Location: "/login.html" }); return res.end(); }
    return sendFileCached(req, res, path.join(__dirname, "bank.html"), "text/html; charset=utf-8");
  }

  /* ---------- protected data API ---------- */
  if (url.pathname.startsWith("/api/")) {
    const user = await getSessionUser(req).catch(() => null);
    if (!user) return sendJson(res, 401, { error: "not authenticated" });
    try {
      await handleApi(req, res, url);
    } catch (e) {
      console.error("API error:", e.message);
      if (!res.headersSent) sendJson(res, 500, { error: e.message });
    }
    return;
  }

  /* ---------- SPA fallback ---------- */
  const user = await getSessionUser(req).catch(() => null);
  if (!user) {
    res.writeHead(302, { Location: "/login.html" });
    return res.end();
  }
  return sendFileCached(req, res, path.join(__dirname, "index.html"), "text/html; charset=utf-8");
}

async function purgeExpiredSessions() {
  try {
    await pool.query(`DELETE FROM sessions WHERE expires_at < NOW()`);
  } catch (e) {
    console.error("Session purge failed:", e.message);
  }
}

let initializationPromise = null;
let localIntervalsStarted = false;

async function ensureInitialized() {
  if (!process.env.DATABASE_URL) throw new Error("DATABASE_URL is not configured");
  if (!initializationPromise) {
    initializationPromise = (async () => {
      if (process.env.VERCEL) {
        await applyMigrations();
      } else {
        await ensureSchema();
        await seedIfEmpty();
        await purgeExpiredSessions();
        await pollBankBalanceChanges();
      }
    })();
  }
  try {
    await initializationPromise;
  } catch (error) {
    initializationPromise = null;
    throw error;
  }
}

export async function handleRequest(req, res) {
  const origin = req.headers?.origin;
  const allowedOrigin = process.env.ATLAS_FRONTEND_ORIGIN;
  if (origin && allowedOrigin && origin === allowedOrigin) {
    res.setHeader("Access-Control-Allow-Origin", allowedOrigin);
    res.setHeader("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS");
    res.setHeader("Access-Control-Allow-Headers", "Content-Type, Authorization");
    res.setHeader("Access-Control-Max-Age", "86400");
    res.setHeader("Vary", "Origin");
  }

  if (req.method === "OPTIONS") {
    res.writeHead(!origin || origin === allowedOrigin ? 204 : 403);
    return res.end();
  }

  const requestPath = new URL(req.url || "/", "https://atlas.internal").pathname;
  if (process.env.VERCEL && req.method === "GET" &&
      (requestPath === "/" || requestPath === "/api/status")) {
    return sendJson(res, 200, {
      text: "This is the backend server of Atlas Cluster Control.",
      service: "Atlas Cluster Control API",
      status: "online",
      frontend: "GitHub Pages"
    });
  }

  try {
    await ensureInitialized();
    if (process.env.VERCEL && !String(req.url || "").startsWith("/api/")) {
      return sendJson(res, 200, {
        service: "Atlas Cluster Control API",
        status: "online",
        frontend: "GitHub Pages"
      });
    }
    return await requestHandler(req, res);
  } catch (error) {
    console.error("Atlas request failed:", error.message);
    if (!res.headersSent) return sendJson(res, 503, { error: "Atlas backend is unavailable" });
    if (!res.writableEnded) res.end();
  }
}

async function startLocalServer() {
  await ensureInitialized();
  await runBillingTick();

  if (!localIntervalsStarted) {
    localIntervalsStarted = true;
    setInterval(runBillingTick, 1000);
    setInterval(pollBankBalanceChanges, 1500);
    setInterval(purgeExpiredSessions, 60 * 60 * 1000);
  }

  const server = http.createServer(handleRequest);
  server.listen(PORT, HOST, () => {
    console.log("");
    console.log("========================================");
    console.log("   Atlas Cluster Control");
    console.log("========================================");
    console.log("   Server: http://localhost:" + PORT);
    console.log("   Network: http://0.0.0.0:" + PORT);
    console.log("========================================");
    console.log("   Database: connected & ready");
    console.log("   Cloud mode: local Node.js server");
    console.log("");
  });
}

if (!process.env.VERCEL && process.argv[1] && path.resolve(process.argv[1]) === __filename) {
  startLocalServer().catch((error) => {
    console.error("Atlas startup failed:", error.message);
    process.exitCode = 1;
  });
}
