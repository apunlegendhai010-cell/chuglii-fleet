// =============================================================================
// 🔎 Performer existence check — served at /functions/v1/performer-lookup
// =============================================================================
// Why this exists: the Cloudflare worker answers every /api/* request on the
// site, and Chaturbate 403s all Cloudflare egress, so the edge can only prove
// that a room is LIVE (via the affiliate online-rooms feed). Rooms that exist
// but are offline can only be checked from somewhere else — this runner's
// egress, which is the same network the scraper uses to record Chaturbate.
//
//   POST /functions/v1/performer-lookup   { "platform": "chaturbate", "username": "x" }
//   GET  /functions/v1/performer-lookup?platform=chaturbate&username=x
//
// Auth: an `apikey` header (or ?apikey=) equal to the anon or service_role key.
// The worker calls this server-to-server; browsers never do.
//
// Responses — all HTTP 200 unless the request itself is invalid:
//   { "exists": true,  "is_online": bool, "display_name", "avatar_url",
//     "room_title", "viewer_count", "follower_count", "room_status" }
//   { "exists": false }                 ← the platform positively said the room does not exist
//   { "unknown": true, "reason": "..." } ← inconclusive (blocked/challenged/timeout); the
//                                          caller must fall back to manual review
//
// Deploy: this directory is mounted into the edge-runtime container
// (supabase/volumes/functions); the self-hosted host picks it up on its next
// start. See ../migrate and ../cache for the same layout.
// =============================================================================

const CORS = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
  "Access-Control-Allow-Headers": "authorization, x-client-info, apikey, content-type",
};

const BROWSER_UA =
  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36";
const CB_BOT_UA = "Googlebot/2.1 (+http://www.google.com/bot.html)";
// Chaturbate is reached as cb.xxx: chaturbate.com is unreachable from
// datacenter IPs.
const CB_HOST = "https://www.cb.xxx";
const KNOWN_CB_STATUSES = new Set([
  "public", "private", "group_show", "away", "offline", "password protected",
]);
const USERNAME_RE = /^[a-zA-Z0-9_.-]{1,100}$/;

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: {
      ...CORS,
      "Content-Type": "application/json",
      // A "not found" must not be cached anywhere; a live answer is short-lived.
      "Cache-Control": status === 200 && body && (body as any).exists ? "public, max-age=30" : "no-store",
    },
  });
}

function authorized(req: Request, url: URL): boolean {
  const allowed = [
    Deno.env.get("SUPABASE_ANON_KEY"),
    Deno.env.get("SUPABASE_SERVICE_ROLE_KEY"),
  ].filter(Boolean) as string[];
  const key =
    req.headers.get("apikey") ||
    url.searchParams.get("apikey") ||
    (req.headers.get("authorization") || "").replace(/^Bearer\s+/i, "");
  return !!key && allowed.includes(key);
}

// ─── Chaturbate ─────────────────────────────────────────────────────────────
interface Probe {
  exists: boolean;
  is_online?: boolean;
  display_name?: string;
  avatar_url?: string;
  room_title?: string;
  viewer_count?: number;
  follower_count?: number;
  room_status?: string;
}

async function checkChaturbate(username: string): Promise<{ result: Probe | null; reason?: string }> {
  const slug = encodeURIComponent(username);
  const headers = {
    "User-Agent": BROWSER_UA,
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": `${CB_HOST}/${slug}/`,
  };
  const notes: string[] = [];

  const [chat, bio] = await Promise.allSettled([
    fetch(`${CB_HOST}/api/chatvideocontext/${slug}/`, { headers, signal: AbortSignal.timeout(6000) }),
    fetch(`${CB_HOST}/api/biocontext/${slug}/`, { headers, signal: AbortSignal.timeout(6000) }),
  ]);

  let chatData: any = null;
  let bioData: any = null;

  if (chat.status === "fulfilled") {
    const res = chat.value;
    notes.push(`chatvideocontext:${res.status}`);
    if (res.status === 403) {
      // Geoblocked / gender-restricted performer: the room exists.
      try {
        const body = await res.json();
        if (body?.code === "access-denied" || body?.ts_context?.roomName) {
          return {
            result: {
              exists: true,
              is_online: false,
              display_name: username,
              avatar_url: `https://thumb.live.mmcdn.com/ri/${slug}.jpg`,
            },
          };
        }
      } catch { /* not JSON */ }
    }
    if (res.ok) {
      try { chatData = await res.json(); } catch { notes.push("chatvideocontext:html"); }
    }
  } else {
    notes.push(`chatvideocontext:${chat.reason}`);
  }

  if (bio.status === "fulfilled" && bio.value.ok) {
    try { bioData = await bio.value.json(); } catch { /* ignore */ }
  }

  if (chatData) {
    const roomStatus = String(chatData.room_status ?? "").toLowerCase().trim();
    const isOnline = ["public", "private", "group_show", "away"].includes(roomStatus);
    return {
      result: {
        exists: true,
        is_online: isOnline,
        display_name: String(bioData?.real_name ?? "").trim() || chatData.broadcaster_username || username,
        avatar_url: (typeof chatData.summary_card_image === "string" && chatData.summary_card_image.trim()) ||
          bioData?.photo_sets?.[0]?.cover_url ||
          `https://thumb.live.mmcdn.com/ri/${slug}.jpg`,
        room_title: String(chatData.room_title ?? "").trim() || undefined,
        viewer_count: isOnline && typeof chatData.num_viewers === "number" ? chatData.num_viewers : undefined,
        follower_count: typeof bioData?.follower_count === "number" ? bioData.follower_count : undefined,
        room_status: roomStatus,
      },
    };
  }

  // Existence probe (what yt-dlp uses). `success` is about the ROOM, not the
  // stream: success:false + "offline" is how cb.xxx reports an unknown room,
  // and any other known status proves the room exists.
  try {
    const ajax = await fetch(`${CB_HOST}/get_edge_hls_url_ajax/`, {
      method: "POST",
      headers: {
        "User-Agent": CB_BOT_UA,
        "X-Requested-With": "XMLHttpRequest",
        "Accept": "application/json",
        "Content-Type": "application/x-www-form-urlencoded",
        "Referer": `${CB_HOST}/${slug}/`,
      },
      body: `room_slug=${slug}`,
      signal: AbortSignal.timeout(6000),
    });
    notes.push(`get_edge_hls_url_ajax:${ajax.status}`);
    if (ajax.ok) {
      const data = await ajax.json();
      const roomStatus = String(data?.room_status ?? "").toLowerCase().trim();
      const exists = data?.success === true ||
        (KNOWN_CB_STATUSES.has(roomStatus) && roomStatus !== "offline");
      if (!exists) return { result: { exists: false } };
      return {
        result: {
          exists: true,
          is_online: ["public", "group_show", "private"].includes(roomStatus),
          display_name: username,
          avatar_url: `https://thumb.live.mmcdn.com/ri/${slug}.jpg`,
          room_status: roomStatus,
        },
      };
    }
  } catch (err) {
    notes.push(`get_edge_hls_url_ajax:${String(err).slice(0, 80)}`);
  }

  return { result: null, reason: notes.join(", ") };
}

// ─── Stripchat ──────────────────────────────────────────────────────────────
async function checkStripchat(username: string): Promise<{ result: Probe | null; reason?: string }> {
  const notes: string[] = [];
  try {
    const idRes = await fetch(
      `https://hu.stripchat.com/api/front/users/user-ids/${encodeURIComponent(username)}`,
      { headers: { "User-Agent": BROWSER_UA, Accept: "application/json" }, signal: AbortSignal.timeout(6000) },
    );
    notes.push(`user-ids:${idRes.status}`);
    if (idRes.status === 404) return { result: { exists: false } };
    if (!idRes.ok) return { result: null, reason: notes.join(", ") };

    const idData = await idRes.json();
    const modelId = idData?.id;
    if (!modelId) return { result: null, reason: `${notes.join(", ")}, no id` };

    const camRes = await fetch(
      `https://stripchat.com/api/front/v2/models/${modelId}/cam?uniq=${crypto.randomUUID().slice(0, 12)}`,
      {
        headers: {
          "User-Agent": BROWSER_UA,
          Accept: "application/json, text/plain, */*",
          "X-Requested-With": "XMLHttpRequest",
          Origin: "https://stripchat.com",
          Referer: "https://stripchat.com/",
        },
        signal: AbortSignal.timeout(6000),
      },
    );
    if (camRes.ok) {
      const cam = await camRes.json();
      if (cam?.error?.code === "NOT_FOUND") return { result: { exists: false } };
      const model = cam?.user?.user;
      return {
        result: {
          exists: true,
          is_online: !!(model?.isOnline || model?.isLive),
          display_name: model?.username || username,
          avatar_url: model?.previewUrlThumbBig || undefined,
        },
      };
    }
    return { result: { exists: true } };
  } catch (err) {
    return { result: null, reason: String(err).slice(0, 120) };
  }
}

Deno.serve(async (req: Request) => {
  if (req.method === "OPTIONS") return new Response(null, { status: 204, headers: CORS });

  const url = new URL(req.url);
  if (!authorized(req, url)) return json({ error: "unauthorized" }, 401);

  let platform = (url.searchParams.get("platform") || "").toLowerCase().trim();
  let username = (url.searchParams.get("username") || "").toLowerCase().trim();

  if (req.method === "POST") {
    try {
      const body = await req.json();
      platform = String(body?.platform ?? platform).toLowerCase().trim();
      username = String(body?.username ?? username).toLowerCase().trim();
    } catch { /* fall back to the query string */ }
  }

  if (!platform || !username) return json({ error: "platform and username are required" }, 400);
  if (!["chaturbate", "stripchat"].includes(platform)) {
    return json({ error: 'platform must be "chaturbate" or "stripchat"' }, 400);
  }
  if (!USERNAME_RE.test(username)) {
    return json({
      error: "username must be 1-100 characters of letters, numbers, underscores, periods or hyphens",
    }, 400);
  }

  const { result, reason } = platform === "chaturbate"
    ? await checkChaturbate(username)
    : await checkStripchat(username);

  if (!result) return json({ unknown: true, platform, username, reason: reason ?? "inconclusive" });
  return json({ ...result, platform, username });
});
