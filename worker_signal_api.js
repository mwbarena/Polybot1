/**
 * worker_signal_api.js
 * ---------------------
 * Add these routes to your existing magicworldbot.uk Cloudflare Worker.
 * Copy the D1 schema below into a migration, then wire the two route
 * handlers into your existing fetch() router (or add this as its own
 * Worker if you'd rather keep it isolated from the scanner backend).
 *
 * D1 SCHEMA — run once via wrangler:
 *   wrangler d1 execute magicworldbot-db --file=./schema_signal.sql
 *
 * schema_signal.sql:
 * -------------------------------------------------
 * CREATE TABLE IF NOT EXISTS signals (
 *   id INTEGER PRIMARY KEY AUTOINCREMENT,
 *   ts TEXT NOT NULL,
 *   market_slug TEXT,
 *   btc_price REAL,
 *   up_cents REAL,
 *   down_cents REAL,
 *   direction TEXT,
 *   f_star REAL,
 *   spotter REAL,
 *   prior REAL,
 *   edge REAL,
 *   kelly REAL,
 *   taker REAL,
 *   closer REAL,
 *   all_match INTEGER
 * );
 * CREATE INDEX IF NOT EXISTS idx_signals_ts ON signals (ts DESC);
 * -------------------------------------------------
 *
 * Worker env bindings needed (wrangler.toml):
 *   [[d1_databases]]
 *   binding = "DB"
 *   database_name = "magicworldbot-db"
 *   database_id = "<your-d1-id>"
 *
 *   [vars]
 *   SIGNAL_SECRET = "<shared secret, must match Termux SIGNAL_SECRET>"
 */

export async function handleSignalPush(request, env) {
  const secret = request.headers.get("X-Signal-Secret");
  if (secret !== env.SIGNAL_SECRET) {
    return new Response(JSON.stringify({ error: "unauthorized" }), {
      status: 401,
      headers: { "Content-Type": "application/json" },
    });
  }

  let body;
  try {
    body = await request.json();
  } catch {
    return new Response(JSON.stringify({ error: "bad json" }), { status: 400 });
  }

  const s = body.scores || {};
  await env.DB.prepare(
    `INSERT INTO signals
      (ts, market_slug, btc_price, up_cents, down_cents, direction, f_star,
       spotter, prior, edge, kelly, taker, closer, all_match)
     VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)`
  )
    .bind(
      body.ts ?? new Date().toISOString(),
      body.market_slug ?? null,
      body.btc_price ?? null,
      body.up_cents ?? null,
      body.down_cents ?? null,
      body.direction ?? null,
      body.f_star ?? null,
      s.spotter ?? 0,
      s.prior ?? 0,
      s.edge ?? 0,
      s.kelly ?? 0,
      s.taker ?? 0,
      s.closer ?? 0,
      body.all_match ? 1 : 0
    )
    .run();

  return new Response(JSON.stringify({ ok: true }), {
    status: 200,
    headers: { "Content-Type": "application/json" },
  });
}

export async function handleSignalLatest(request, env) {
  const row = await env.DB.prepare(
    `SELECT * FROM signals ORDER BY ts DESC LIMIT 1`
  ).first();

  return new Response(JSON.stringify(row ?? {}), {
    status: 200,
    headers: {
      "Content-Type": "application/json",
      "Cache-Control": "no-store",
    },
  });
}

/**
 * In your main fetch handler, route like:
 *
 * export default {
 *   async fetch(request, env, ctx) {
 *     const url = new URL(request.url);
 *     if (url.pathname === "/api/signal" && request.method === "POST") {
 *       return handleSignalPush(request, env);
 *     }
 *     if (url.pathname === "/api/signal/latest" && request.method === "GET") {
 *       return handleSignalLatest(request, env);
 *     }
 *     // ...rest of your existing routes (scanner, D1 pairs, cron, etc.)
 *   }
 * }
 */
