/**
 * Chuglii Thumbnail Edge-Warmer
 *
 * Cold /api/media misses pay a slow origin hop to the image host (measured
 * ~2-3 s TTFB from a Cloudflare PoP to img3.pixhost.to). New recordings land
 * every few minutes, so the FIRST visitor of every new thumbnail always ate
 * that latency. This worker runs on a 15-minute cron, reads the newest
 * catalog thumbnails from Supabase, and requests each one through the exact
 * same URL the browser requests (`/api/media?url=…&w=640&fmt=webp&_mv=3`),
 * which populates the Cloudflare edge cache so the first human hit is a HIT.
 *
 * Free-plan budget: 50 subrequests per invocation → keeps to 24 fetches at
 * concurrency 4, well under the cap. 96 runs/day ≈ 2.3k subrequests/day,
 * far below the 100k/day request allowance.
 */

const SITE_BASE = "https://chuglii.in";
const DEFAULT_SUPABASE_URL = "https://supabase.chuglii.in";
// Same public anon key the Pages worker already embeds as its fallback —
// recordings are publicly readable, no service-role needed here.
const FALLBACK_ANON_KEY =
  "eyJhbGciOiAiSFMyNTYiLCAidHlwIjogIkpXVCJ9.eyJyb2xlIjogImFub24iLCAiaXNzIjogInN1cGFiYXNlIiwgImlhdCI6IDE3MDAwMDAwMDAsICJleHAiOiAyMDE1MzYwMDAwfQ.4g28Tn0HaOrh_NzJF86xZNCccgBnFonpGVRPRiJnK94";

const WARM_LIMIT = 24; // fetches per run (subrequest budget: 50)
const CONCURRENCY = 4;

export default {
  async scheduled(event, env, ctx) {
    ctx.waitUntil(warmNewestThumbnails(env));
  },

  // Manual trigger for testing: GET /  warms immediately.
  async fetch(request, env, ctx) {
    if (ctx) ctx.waitUntil(warmNewestThumbnails(env));
    return new Response(JSON.stringify({ ok: true, warmed: WARM_LIMIT, at: new Date().toISOString() }), {
      status: 200,
      headers: { "Content-Type": "application/json", "Access-Control-Allow-Origin": "*" },
    });
  },
};

async function warmNewestThumbnails(env) {
  try {
    const supabaseUrl = env.SUPABASE_URL || DEFAULT_SUPABASE_URL;
    const supabaseKey = env.SUPABASE_ANON_KEY || FALLBACK_ANON_KEY;
    const headers = { apikey: supabaseKey, Authorization: `Bearer ${supabaseKey}` };

    const res = await fetch(
      `${supabaseUrl}/rest/v1/recordings?select=id,thumbnail_url` +
        `&thumbnail_url=neq.&order=created_at.desc&limit=${WARM_LIMIT}`,
      { headers },
    );
    if (!res.ok) return;
    const rows = await res.json().catch(() => []);

    const targets = [];
    for (const row of rows || []) {
      const thumb = String(row?.thumbnail_url || "").trim();
      if (!/^https?:\/\//i.test(thumb)) continue;
      targets.push(`${SITE_BASE}/api/media?url=${encodeURIComponent(thumb)}&w=640&fmt=webp&_mv=3`);
    }

    let i = 0;
    const worker = async () => {
      while (i < targets.length) {
        const target = targets[i++];
        try {
          // Plain fetch: the /api/media response carries an immutable
          // Cache-Control, so Cloudflare's normal edge caching stores it under
          // the exact URL browsers later request. Do NOT set cacheTtl: 0 here.
          await fetch(target, {
            headers: { "User-Agent": "Mozilla/5.0 (compatible; chuglii-thumb-warmer/1)" },
          }).catch(() => {});
        } catch {
          // best-effort by design
        }
      }
    };
    await Promise.all(Array.from({ length: CONCURRENCY }, worker));
  } catch {
    // prewarm is best-effort and must never alert
  }
}
