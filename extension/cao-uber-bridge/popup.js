// Popup behavior. Zero-config — no server URL or token to enter.

const els = {
  status:        document.getElementById('status'),
  sync:          document.getElementById('sync-btn'),
  openUem:       document.getElementById('open-uem'),
  openDashboard: document.getElementById('open-dashboard'),
};

let serverUrl = '';

function fmtAgo(at) {
  const sec = Math.max(0, Math.floor((Date.now() - at) / 1000));
  if (sec < 60)    return `${sec}s ago`;
  if (sec < 3600)  return `${Math.floor(sec / 60)}m ago`;
  if (sec < 86400) return `${Math.floor(sec / 3600)}h ago`;
  return `${Math.floor(sec / 86400)}d ago`;
}

async function init() {
  serverUrl = await chrome.runtime.sendMessage({ type: 'get-server-url' });
  await paintStatus();
}

async function paintStatus() {
  const { lastSync } = await chrome.storage.local.get(['lastSync']);
  if (!lastSync) {
    els.status.className = 'status muted';
    els.status.innerHTML = `Sign in to the Restaurant dashboard and to <b>merchants.ubereats.com</b> in this Chrome, then click <b>Sync to Restaurant</b>.`;
    return;
  }
  if (lastSync.ok) {
    els.status.className = 'status ok';
    const pop = lastSync.populate
      ? ` · ledger: ${lastSync.populate.rowsEnsured} ensured, ${lastSync.populate.rowsPromoted} promoted`
      : '';
    els.status.innerHTML = `<b>Connected</b> ${fmtAgo(lastSync.at)} · ${lastSync.cookieCount ?? 0} cookies${pop}`;
  } else {
    els.status.className = 'status err';
    const code = lastSync.reasonCode ? ` <code>[${lastSync.reasonCode}]</code>` : '';
    let action = '';
    if (lastSync.needsCaoLogin) {
      action = `<br><a href="#" id="login-cao">Open Restaurant dashboard to sign in →</a>`;
    } else if (lastSync.needsUberLogin) {
      action = `<br><a href="#" id="login-uem">Open Uber Eats Manager to sign in →</a>`;
    }
    els.status.innerHTML = `<b>${lastSync.reason ?? 'Failed'}</b>${code}${action}`;
    document.getElementById('login-cao')?.addEventListener('click', (e) => { e.preventDefault(); openDashboard(); });
    document.getElementById('login-uem')?.addEventListener('click', (e) => { e.preventDefault(); openUem(); });
  }
}

async function syncNow() {
  els.sync.disabled = true;
  els.sync.textContent = 'Syncing…';
  els.status.className = 'status muted';
  els.status.textContent = 'Reading Uber cookies + uploading to Restaurant…';
  try {
    await chrome.runtime.sendMessage({ type: 'sync-now' });
  } catch (err) {
    console.error(err);
  }
  await paintStatus();
  els.sync.disabled = false;
  els.sync.textContent = 'Sync to Restaurant';
}

function openUem() {
  chrome.tabs.create({ url: 'https://merchants.ubereats.com/manager/' });
}
function openDashboard() {
  if (!serverUrl) return;
  chrome.tabs.create({ url: serverUrl.replace(/\/+$/, '') + '/dashboard.html' });
}

els.sync.addEventListener('click', syncNow);
els.openUem.addEventListener('click', openUem);
els.openDashboard.addEventListener('click', openDashboard);

init();
