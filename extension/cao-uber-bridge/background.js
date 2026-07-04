// Restaurant Uber Bridge — background service worker.
//
// Zero-config bridge: the operator installs the extension and uses it. No
// URL to paste, no token to mint, no options screen. The extension reads
// the operator's existing Restaurant session cookie (because they're already
// signed into the Restaurant dashboard via Google OAuth) and uses it to
// authenticate the cookie-upload request.
//
// Flow:
//   1. chrome.cookies.getAll for *.uber.com / *.ubereats.com → reshape to
//      Playwright storageState JSON.
//   2. chrome.cookies.get the Restaurant session cookie (connect.sid) from the
//      hardcoded server URL.
//   3. POST to Restaurant with Authorization: Bearer <session cookie value>.
//      Server middleware accepts either a mint-token or a signed session
//      cookie value; in the cookie case it unsigns + looks up the session
//      in Mongo and proceeds as if the cookie had been sent normally.
//
// If the Restaurant session is missing/expired, we open the dashboard in a new
// tab so the operator can sign in, and surface a clear status in the
// popup. No silent failures.

const SERVER_URL = 'https://cao-agent-platform-we53kffunq-uk.a.run.app';

const COOKIE_DOMAINS = [
  '.uber.com',
  '.ubereats.com',
  'auth.uber.com',
  'merchants.ubereats.com',
];

// Express-session default cookie name. (No `name:` override in our server.ts
// session config, so this is the default.)
const CAO_SESSION_COOKIE = 'connect.sid';

const SAME_SITE_MAP = {
  'no_restriction': 'None',
  'lax':            'Lax',
  'strict':         'Strict',
  'unspecified':    'Lax',
};

async function collectUberCookies() {
  const seen = new Map();
  for (const domain of COOKIE_DOMAINS) {
    const batch = await chrome.cookies.getAll({ domain });
    for (const c of batch) {
      const key = `${c.name} ${c.domain} ${c.path}`;
      if (!seen.has(key)) seen.set(key, c);
    }
  }
  return [...seen.values()];
}

function toPlaywrightCookie(chromeCookie) {
  return {
    name:     chromeCookie.name,
    value:    chromeCookie.value,
    domain:   chromeCookie.domain,
    path:     chromeCookie.path,
    expires:  chromeCookie.session ? -1 : Math.floor(chromeCookie.expirationDate ?? -1),
    httpOnly: !!chromeCookie.httpOnly,
    secure:   !!chromeCookie.secure,
    sameSite: SAME_SITE_MAP[chromeCookie.sameSite] || 'Lax',
  };
}

async function getCaoSessionCookie() {
  // chrome.cookies.get returns the cookie regardless of HttpOnly — that's
  // the extension privilege. Webpages can't see this; we can.
  const cookie = await chrome.cookies.get({ url: SERVER_URL, name: CAO_SESSION_COOKIE });
  return cookie ? cookie.value : null;
}

async function setLastSync(status) {
  await chrome.storage.local.set({ lastSync: status });
}

async function syncNow() {
  const sessionValue = await getCaoSessionCookie();
  if (!sessionValue) {
    const status = {
      ok: false,
      at: Date.now(),
      reason: 'You need to be signed into the Restaurant dashboard first. Open the dashboard, sign in, then click Sync again.',
      needsCaoLogin: true,
    };
    await setLastSync(status);
    return status;
  }

  let cookies;
  try {
    cookies = await collectUberCookies();
  } catch (err) {
    const status = { ok: false, at: Date.now(), reason: `Reading Uber cookies failed: ${err?.message ?? err}` };
    await setLastSync(status);
    return status;
  }

  if (cookies.length === 0) {
    const status = {
      ok: false,
      at: Date.now(),
      reason: 'No Uber cookies in this browser. Sign into merchants.ubereats.com first, then click Sync again.',
      needsUberLogin: true,
    };
    await setLastSync(status);
    return status;
  }

  const storageState = {
    cookies: cookies.map(toPlaywrightCookie),
    origins: [],
  };

  const url = SERVER_URL + '/api/uber-reconciliation/storage-state/upload';
  let response, body;
  try {
    response = await fetch(url, {
      method:  'POST',
      headers: {
        'Content-Type':  'application/json',
        // Pass the Restaurant session cookie value via Authorization. Server
        // unsigns it + looks up the session, attaches to req.session.
        // This sidesteps SameSite=Lax which would block the actual cookie
        // from being sent on a cross-origin POST from extension context.
        'Authorization': `Bearer ${sessionValue}`,
      },
      body: JSON.stringify({ json: storageState }),
    });
    body = await response.json().catch(() => ({}));
  } catch (err) {
    const status = { ok: false, at: Date.now(), reason: `Upload failed: ${err?.message ?? err}` };
    await setLastSync(status);
    return status;
  }

  if (response.status === 401) {
    // Restaurant session expired.
    const status = {
      ok: false,
      at: Date.now(),
      reason: 'Restaurant session expired. Sign back in to the dashboard, then click Sync.',
      needsCaoLogin: true,
    };
    await setLastSync(status);
    return status;
  }
  if (!response.ok) {
    const status = { ok: false, at: Date.now(), reason: body.error || `Upload rejected (HTTP ${response.status})`, reasonCode: body.reasonCode };
    await setLastSync(status);
    return status;
  }

  const status = {
    ok:          true,
    at:          Date.now(),
    cookieCount: body.status?.cookieCount ?? cookies.length,
    populate:    body.populate ?? null,
    savedAt:     body.status?.savedAt ?? null,
  };
  await setLastSync(status);
  return status;
}

chrome.runtime.onMessage.addListener((msg, _sender, sendResponse) => {
  if (msg?.type === 'sync-now') {
    syncNow().then(sendResponse);
    return true;
  }
  if (msg?.type === 'get-server-url') {
    sendResponse(SERVER_URL);
    return false;
  }
});
