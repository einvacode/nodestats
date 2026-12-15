// Virtual NOC Employee Engine (Zero external dependencies, Free Cloud AI + Optional Custom LLM API + AI Anomaly Predictor + Interactive Telegram Bot)
const http = require('http');
const https = require('https');

const escTg = (s) => String(s ?? '').replace(/[&<>]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;' }[c]));
const fmtN = (n) => Number(n || 0).toLocaleString('id-ID');
const fmtBps = (b) => b >= 1e9 ? (b / 1e9).toFixed(2) + ' Gbps' : b >= 1e6 ? (b / 1e6).toFixed(1) + ' Mbps' : b >= 1e3 ? (b / 1e3).toFixed(0) + ' Kbps' : Math.round(b || 0) + ' bps';
const fmtTime = (ms = Date.now()) => new Date(ms).toLocaleString('id-ID', {
  day: '2-digit', month: 'short', year: 'numeric', hour: '2-digit', minute: '2-digit', second: '2-digit',
});
const fmtDur = (ms) => {
  let s = Math.max(0, Math.round(ms / 1000));
  const d = Math.floor(s / 86400), h = Math.floor((s % 86400) / 3600), m = Math.floor((s % 3600) / 60);
  s %= 60;
  return d ? `${d}h ${h}j ${m}m` : h ? `${h}j ${m}m` : m ? `${m}m ${s}d` : `${s}d`;
};

function createVirtualNoc({ DB, collectors, queueTelegram, sendTelegramMessage, pingViaRouter, migrateTelegramChatId, parseTgTarget }) {
  const parseTarget = typeof parseTgTarget === 'function' ? parseTgTarget : (raw) => {
    const s = String(raw || '').trim();
    if (!s) return null;
    const mNum = s.match(/^(-?\d+)[:/_](\d+)$/);
    if (mNum) return { chatId: mNum[1], threadId: +mNum[2], raw: s, formatted: `${mNum[1]}:${mNum[2]}` };
    const mUser = s.match(/^(@[A-Za-z0-9_]+)[:/](\d+)$/);
    if (mUser) return { chatId: mUser[1], threadId: +mUser[2], raw: s, formatted: `${mUser[1]}:${mUser[2]}` };
    return { chatId: s, threadId: null, raw: s, formatted: s };
  };
  // Per-router patrol memory to avoid duplicate alarm spam and track deltas
  const patrolState = new Map();
  let patrolTimer = null;
  let shiftTimer = null;
  let tgPollTimer = null;
  const tgOffsets = new Map(); // token -> lastUpdateId + 1
  const recentTgChats = new Map(); // token -> Map(chatId -> chatInfo)
  let tgPollingBusy = false;

  function rememberTgChat(token, chat, msg = null, migratedFrom = null) {
    if (!token || !chat || chat.id == null) return;
    let map = recentTgChats.get(token);
    if (!map) recentTgChats.set(token, (map = new Map()));
    const id = String(chat.id);
    const title = chat.title || [chat.first_name, chat.last_name].filter(Boolean).join(' ') || chat.username || id;
    let entry = map.get(id);
    const seen = msg?.date ? msg.date * 1000 : Date.now();
    if (!entry) {
      entry = {
        id,
        title,
        type: chat.type || 'group',
        isForum: !!chat.is_forum,
        lastSeen: seen,
        migratedFrom: migratedFrom || null,
        threads: new Map(),
      };
      map.set(id, entry);
    } else {
      if (title) entry.title = title;
      if (chat.type) entry.type = chat.type;
      if (chat.is_forum) entry.isForum = true;
      if (seen > entry.lastSeen) entry.lastSeen = seen;
      if (migratedFrom) entry.migratedFrom = migratedFrom;
    }
    if (msg?.message_thread_id) {
      const tid = +msg.message_thread_id;
      const tName = msg.reply_to_message?.forum_topic_created?.name || msg.forum_topic_created?.name || entry.threads.get(tid) || `Topik #${tid}`;
      entry.threads.set(tid, tName);
    }
    if (map.size > 50) {
      const oldestKey = map.keys().next().value;
      map.delete(oldestKey);
    }
  }

  function getRecentTelegramChats(token) {
    const map = recentTgChats.get(String(token || '').trim());
    if (!map) return [];
    return [...map.values()].map((c) => ({
      id: c.id,
      title: c.title,
      type: c.type,
      isForum: c.isForum,
      lastSeen: c.lastSeen,
      migratedFrom: c.migratedFrom,
      threads: [...c.threads.entries()].map(([id, name]) => ({ id, name })),
    }));
  }

  function getState(rid) {
    let st = patrolState.get(rid);
    if (!st) {
      st = {
        lastPatrol: 0,
        cpuHighSince: 0,
        cpuAlerted: false,
        memHighSince: 0,
        memAlerted: false,
        tempHighSince: 0,
        tempAlerted: false,
        routerDownAlerted: false,
        prevIfErrors: new Map(), // ifName -> { errors, drops, ts }
        prevPopDownSig: '',
        lastFlapWarnAt: 0,
        healthScore: 100,
        grade: 'A',
        statusText: 'Siaga & Memantau Jaringan',
        currentTask: 'Menunggu jadwal patroli berikutnya',
        activeIssues: [],
        predictions: [],
        lastAiInsight: '',
        lastAiInsightAt: 0,
        lastAiModel: '',
        dnsResults: [], // [{ ip, up, rttMs, lossPct }]
        dnsHighSince: 0,
        dnsCallAlerted: false,
        dnsChecking: false,
        activeCall: null, // { id, ts, routerId, routerName, reason, title, speechText, detail }
      };
      patrolState.set(rid, st);
    }
    return st;
  }

  // Helper: Check if current local time is within HH:MM-HH:MM window (supports overnight e.g. 21:00-07:00)
  function isWithinTimeWindow(windowStr, dateObj = new Date()) {
    const raw = String(windowStr || '21:00-07:00').trim();
    const m = raw.match(/^(\d{1,2}):(\d{2})\s*-\s*(\d{1,2}):(\d{2})$/);
    if (!m) return true;
    const startMin = (+m[1]) * 60 + (+m[2]);
    const endMin = (+m[3]) * 60 + (+m[4]);
    const curMin = dateObj.getHours() * 60 + dateObj.getMinutes();
    if (startMin <= endMin) {
      return curMin >= startMin && curMin <= endMin;
    }
    // Overnight window (e.g. 21:00 to 07:00)
    return curMin >= startMin || curMin <= endMin;
  }

  // Auto-resolve Telegram @username from configured Bot Token & Chat ID if callTgUser is empty
  function resolveTelegramUsernameFromChat(rid) {
    return new Promise((resolve) => {
      const tg = DB.getTelegramSettings();
      const rRow = rid ? DB.getRouter(rid) : null;
      const token = String((rid && tg.routerTokens?.[rid]) || rRow?.tg_bot_token || tg.botToken || '').trim();
      const chatStr = String((rid && tg.routerChats?.[rid]) || rRow?.tg_chat_id || tg.chatId || '').trim();
      const firstChat = chatStr.split(/[,;\s]+/).map((s) => s.trim()).find((s) => s && !s.startsWith('-'));
      if (!token || !firstChat) return resolve('');
      const req = https.request({
        host: 'api.telegram.org',
        port: 443,
        path: `/bot${token}/getChat?chat_id=${encodeURIComponent(firstChat)}`,
        method: 'GET',
        timeout: 6000,
      }, (res) => {
        const chunks = [];
        res.on('data', (c) => chunks.push(c));
        res.on('end', () => {
          try {
            const j = JSON.parse(Buffer.concat(chunks).toString());
            if (j.ok && j.result?.username) {
              const uname = '@' + j.result.username;
              DB.setNocSettings({ callTgUser: uname });
              return resolve(uname);
            }
          } catch {}
          resolve('');
        });
      });
      req.on('timeout', () => { req.destroy(); resolve(''); });
      req.on('error', () => resolve(''));
      req.end();
    });
  }

  // Trigger Telegram Voice Phone Call via CallMeBot API (free service: api.callmebot.com)
  function triggerTelegramVoiceCall(tgUser, speechText) {
    let user = String(tgUser || '').trim();
    if (!user) return Promise.resolve({ ok: false, skipped: true, reason: 'Username Telegram tujuan telepon belum diisi' });
    if (!user.startsWith('@') && !user.startsWith('+')) user = '@' + user;
    return new Promise((resolve) => {
      const cleanSpeech = String(speechText || '').replace(/[*_`~]/g, '').slice(0, 420);
      const path = `/start.php?user=${encodeURIComponent(user)}&text=${encodeURIComponent(cleanSpeech)}&lang=id-ID-Standard-A&rpt=2`;
      const req = http.request({ host: 'api.callmebot.com', port: 80, path, method: 'GET', timeout: 14000 }, (res) => {
        const chunks = [];
        res.on('data', (c) => chunks.push(c));
        res.on('end', () => {
          const rawHtml = Buffer.concat(chunks).toString();
          const cleanBody = rawHtml.replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ').trim();
          const notAuthorized = /not authorized|authorize|\/start|@CallMeBot_txtbot|error/i.test(cleanBody) && !/calling|queued|ringing|success/i.test(cleanBody);
          const busy = /line is busy|try again/i.test(cleanBody);
          resolve({
            ok: res.statusCode < 400 && !notAuthorized && !busy,
            user,
            notAuthorized,
            busy,
            message: cleanBody.slice(0, 260),
          });
        });
      });
      req.on('timeout', () => { req.destroy(); resolve({ ok: false, user, message: 'Timeout menghubungi server telepon CallMeBot' }); });
      req.on('error', (e) => resolve({ ok: false, user, message: e.message }));
      req.end();
    });
  }

  // Initiate an AI Emergency Phone Call (Web Dashboard Ringing + Speech Synthesis + Telegram Voice Call)
  async function triggerAiPhoneCall(c, { reason, title, speechText, detail }) {
    const cfg = DB.getNocSettings();
    if (!cfg.callEnabled) return null;
    const rid = c ? c.id : 0;
    const st = getState(rid);
    const rName = c ? `${c.r.name}${c.identity ? ` (${c.identity})` : ''}` : 'Router Utama';

    let targetTgUser = String(cfg.callTgUser || '').trim();
    if (!targetTgUser) {
      targetTgUser = await resolveTelegramUsernameFromChat(rid);
    }

    let tgCallResult = { ok: false, skipped: true };
    if (targetTgUser) {
      tgCallResult = await triggerTelegramVoiceCall(targetTgUser, speechText);
    }

    const callObj = {
      id: Date.now(),
      ts: Date.now(),
      routerId: rid,
      routerName: rName,
      callerName: cfg.name || 'Budi (Virtual NOC)',
      callerRole: cfg.roleTitle || 'Senior NOC Engineer & AI Analyst',
      reason,
      title,
      speechText,
      detail,
      tgCallResult,
    };
    st.activeCall = callObj;

    let tgStatusNote = '';
    if (!targetTgUser) {
      tgStatusNote = `\n\n⚠️ INFO DERING TELEPON TELEGRAM: Anda belum mengisi "@username" Telegram Anda di menu Konfigurasi AI (dan belum klik /start ke @CallMeBot_txtbot), sehingga Telegram hanya menerima pesan teks biasa tanpa dering telepon.`;
    } else if (tgCallResult.notAuthorized) {
      tgStatusNote = `\n\n⚠️ DERING TELEPON DITOLAK TELEGRAM: Akun ${targetTgUser} belum mengizinkan bot penelpon! Buka aplikasi Telegram Anda sekarang, klik 👉 https://t.me/CallMeBot_txtbot lalu tekan START (cukup 1x saja selamanya) agar Telegram Anda bisa berdering ditelepon AI.`;
    } else if (tgCallResult.ok) {
      tgStatusNote = `\n\n✅ Panggilan Telepon Suara Telegram sedang menghubungi ${targetTgUser} via @CallMeBot_txtbot!`;
    } else if (tgCallResult.message) {
      tgStatusNote = `\n\nℹ️ Status Telepon Telegram (${targetTgUser}): ${tgCallResult.message}`;
    }

    DB.addNocLog({
      router_id: rid,
      level: 'critical',
      category: 'phone-call',
      title: `📞 PANGGILAN TELEPON AI: ${title}`,
      detail: `${detail}\n\nPesan Suara AI: "${speechText}"${tgStatusNote}`,
      action: !targetTgUser || tgCallResult.notAuthorized
        ? `Buka https://t.me/CallMeBot_txtbot di Telegram lalu klik START, dan isi @username Telegram Anda di Konfigurasi AI.`
        : `Angkat panggilan telepon masuk dari @CallMeBot_txtbot di Telegram atau di layar Dashboard.`,
    });

    if (DB.getTelegramSettings().enabled) {
      let extraGuide = '';
      if (!targetTgUser) {
        extraGuide = `\n\n⚠️ <b>KENAPA TELEGRAM TIDAK BERDERING?</b>\nBot Telegram biasa hanya bisa mengirim <i>chat teks</i>. Agar HP Anda <b>berdering ditelepon suara oleh AI</b>:\n1️⃣ Klik 👉 <a href="https://t.me/CallMeBot_txtbot">@CallMeBot_txtbot</a> di Telegram lalu tekan <b>START</b>.\n2️⃣ Isi <code>@username</code> Telegram Anda pada kolom <b>Username Telegram CallMeBot</b> di menu <b>⚙️ Konfigurasi AI</b>.`;
      } else if (tgCallResult.notAuthorized) {
        extraGuide = `\n\n⚠️ <b>PANGGILAN SUARA KE ${escTg(targetTgUser)} BELUM DIIZINKAN!</b>\nAgar HP Anda berdering ditelepon, buka 👉 <a href="https://t.me/CallMeBot_txtbot">@CallMeBot_txtbot</a> di Telegram Anda lalu tekan <b>START</b> (cukup sekali saja).`;
      } else if (tgCallResult.ok) {
        extraGuide = `\n\n📲 <i>Sedang menelpon suara ke akun Telegram <b>${escTg(targetTgUser)}</b> via @CallMeBot_txtbot…</i>`;
      }

      queueTelegram(
        `📞 <b>PANGGILAN DARURAT AI NOC (${escTg(cfg.name)})</b>\n`
        + `🚨 <b>${escTg(title)}</b>\n`
        + `🖥 Router: <b>${escTg(rName)}</b>\n\n`
        + `🗣 <b>Pesan Suara AI:</b>\n<i>"${escTg(speechText)}"</i>\n\n`
        + `📋 Detail: ${escTg(detail)}${extraGuide}\n`
        + `🕒 Waktu: ${fmtTime()}`,
        rid
      );
    }
    return callObj;
  }

  function dismissAiPhoneCall(rid) {
    const st = getState(rid);
    st.activeCall = null;
    return { ok: true };
  }

  // Poll DNS 8.8.8.8 & 1.1.1.1 latency via RouterOS /ping
  async function checkDnsLatencyForCollector(c, cfg) {
    if (!c || !c.r?.enabled || c.error || !pingViaRouter || !cfg.callDnsEnabled) return;
    const st = getState(c.id);
    if (st.dnsChecking) return;
    st.dnsChecking = true;
    try {
      const targets = String(cfg.callDnsTargets || '8.8.8.8,1.1.1.1').split(/[,;\s]+/).map((s) => s.trim()).filter(Boolean);
      const results = [];
      for (const ip of targets) {
        try {
          const res = await pingViaRouter(c.r, ip, !!c.demo);
          results.push({ ip, up: res.up, rttMs: res.rttMs, lossPct: res.lossPct });
        } catch (e) {
          results.push({ ip, up: false, rttMs: null, lossPct: 100, error: e.message });
        }
      }
      st.dnsResults = results;
      const now = Date.now();
      const maxRtt = cfg.callDnsMaxRttMs || 100;
      const holdMs = (cfg.callDnsHoldSec || 60) * 1000;
      const badDns = results.filter((r) => !r.up || (r.rttMs != null && r.rttMs >= maxRtt) || r.lossPct >= 50);

      if (badDns.length > 0) {
        if (!st.dnsHighSince) st.dnsHighSince = now;
        const durMs = now - st.dnsHighSince;
        if (durMs >= holdMs && !st.dnsCallAlerted) {
          st.dnsCallAlerted = true;
          const rName = `${c.r.name}${c.identity ? ` (${c.identity})` : ''}`;
          const dnsDesc = badDns.map((d) => `${d.ip} (${d.up ? `${d.rttMs} ms` : 'TIMEOUT'})`).join(' dan ');
          const durSec = Math.round(durMs / 1000);
          triggerAiPhoneCall(c, {
            reason: 'dns_high_latency',
            title: `Ping DNS ${dnsDesc} Tinggi > ${durSec} Detik`,
            speechText: `Halo Bapak Admin NOC. Saya ${cfg.name} melaporkan gangguan upstream kritis pada router ${c.r.name}. Ping menuju DNS ${badDns.map((d) => d.ip).join(' dan ')} mengalami latensi tinggi atau timeout lebih dari 1 menit, yaitu ${dnsDesc}. Mohon segera periksa jalur upstream atau gateway internet utama Anda.`,
            detail: `Terdeteksi latensi ping DNS melewati batas ${maxRtt} ms selama ${fmtDur(durMs)} pada router ${rName}: ${dnsDesc}.`,
          });
        }
      } else {
        st.dnsHighSince = 0;
        st.dnsCallAlerted = false;
      }
    } finally {
      st.dnsChecking = false;
    }
  }

  // ---- AI Anomaly & Trend Predictor (Time-Series Forecasting on CPU, Traffic, & PPPoE Stability) ----
  function computeAiPredictions(c, cfg) {
    if (!c || !c.updated || c.error) return [];
    const preds = [];
    const sm = c.summary();
    const cpuArr = (c.hist?.cpu || []).slice(-30); // last ~5 mins (30 * 10s)
    const rxArr = (c.hist?.rx || []).slice(-30);
    const onArr = (c.hist?.online || []).slice(-30);

    // 1. CPU Trend Forecast
    if (cpuArr.length >= 6) {
      const half = Math.floor(cpuArr.length / 2);
      const firstAvg = cpuArr.slice(0, half).reduce((a, b) => a + b, 0) / half;
      const secondAvg = cpuArr.slice(half).reduce((a, b) => a + b, 0) / (cpuArr.length - half);
      const curCpu = sm.router.cpu || 0;
      const delta = secondAvg - firstAvg;
      if (delta >= 8 && curCpu >= 45) {
        const estMins = Math.max(2, Math.round(((cfg.cpuThreshold - curCpu) / Math.max(1, delta)) * 5));
        preds.push({
          type: 'cpu_spike',
          risk: curCpu >= cfg.cpuThreshold ? 'high' : 'medium',
          title: `Prediksi AI: Tren Kenaikan Beban CPU (+${delta.toFixed(1)}%)`,
          detail: curCpu >= cfg.cpuThreshold
            ? `CPU sudah berada di zona merah (${curCpu}%). Tren beban meningkat dari rata-rata ${firstAvg.toFixed(0)}% ke ${secondAvg.toFixed(0)}%.`
            : `Beban CPU naik konsisten dari ${firstAvg.toFixed(0)}% ke ${secondAvg.toFixed(0)}%. Jika tren berlanjut, diperkirakan menyentuh ambang ${cfg.cpuThreshold}% dalam ~${estMins} menit.`,
          recommendation: `Siapkan pengecekan /tool/profile dan pantau kemungkinan lonjakan paket kecil (PPS tinggi) atau proses firewall.`,
        });
      } else {
        preds.push({
          type: 'cpu_stable',
          risk: 'low',
          title: `Prediksi Beban CPU: Stabil (${curCpu}%)`,
          detail: `Rata-rata beban CPU bergerak tenang di kisaran ${secondAvg.toFixed(1)}% (kapasitas aman s/d ${cfg.cpuThreshold}%).`,
          recommendation: `Kapasitas komputasi router sangat memadai untuk beban trafik saat ini.`,
        });
      }
    }

    // 2. Bandwidth / Traffic Trend Forecast
    if (rxArr.length >= 6) {
      const half = Math.floor(rxArr.length / 2);
      const firstRx = rxArr.slice(0, half).reduce((a, b) => a + b, 0) / half;
      const secondRx = rxArr.slice(half).reduce((a, b) => a + b, 0) / (rxArr.length - half);
      const curRx = rxArr[rxArr.length - 1] || 0;
      const pctChange = firstRx > 1e6 ? ((secondRx - firstRx) / firstRx) * 100 : 0;
      if (pctChange >= 25 && curRx > 10e6) {
        preds.push({
          type: 'traffic_surge',
          risk: 'medium',
          title: `Prediksi Trafik: Lonjakan Bandwidth +${pctChange.toFixed(0)}%`,
          detail: `Trafik unduh (Rx) meningkat cepat dari ${fmtBps(firstRx)} menjadi ${fmtBps(secondRx)} (Saat ini: ${fmtBps(curRx)}).`,
          recommendation: `Pantau kapasitas port uplink utama agar tidak terjadi saturasi / bottleneck latency pada jam sibuk.`,
        });
      } else {
        preds.push({
          type: 'traffic_normal',
          risk: 'low',
          title: `Proyeksi Trafik Bandwidth: Normal (${fmtBps(curRx)})`,
          detail: `Distribusi trafik Rx/Tx berjalan wajar tanpa lonjakan DDoS atau anomali saturasi port.`,
          recommendation: `Aliran trafik terkendali.`,
        });
      }
    }

    // 3. PPPoE Session Stability & Optical Distribution Forecast
    if (onArr.length >= 4) {
      const maxOn = Math.max(...onArr);
      const curOn = sm.pppoe.online || 0;
      const dropDiff = maxOn - curOn;
      if (dropDiff >= Math.max(3, cfg.massDropThreshold)) {
        preds.push({
          type: 'pppoe_drop_trend',
          risk: 'high',
          title: `Anomali Sesi PPPoE: Penurunan -${dropDiff} Pelanggan Aktif`,
          detail: `Jumlah sesi PPPoE turun dari ${fmtN(maxOn)} menjadi ${fmtN(curOn)} dalam beberapa menit terakhir.`,
          recommendation: `Waspadai gangguan bertahap pada jalur distribusi ODP/PON atau penurunan tegangan listrik di area pelanggan.`,
        });
      } else {
        preds.push({
          type: 'pppoe_stable',
          risk: 'low',
          title: `Stabilitas Pelanggan PPPoE: ${sm.pppoe.pct}% Online`,
          detail: `${fmtN(sm.pppoe.online)} pelanggan aktif dari ${fmtN(sm.pppoe.enabled)} secret (${fmtN(sm.pppoe.offline)} offline).`,
          recommendation: `Jaringan akses pelanggan stabil.`,
        });
      }
    }

    return preds;
  }

  // Extract common prefix or area from list of usernames (e.g., "odp03_budi", "odp03_andi" -> "odp03")
  function detectCommonCluster(names) {
    if (!names || names.length < 3) return null;
    const prefixCounts = new Map();
    for (const raw of names) {
      const n = String(raw || '').toLowerCase();
      const m = n.match(/^([a-z0-9]{3,12})[-_.@]/);
      const pref = m ? m[1] : n.slice(0, 5);
      if (pref.length >= 3) prefixCounts.set(pref, (prefixCounts.get(pref) || 0) + 1);
    }
    let best = null, max = 0;
    for (const [k, v] of prefixCounts) {
      if (v > max && v >= Math.ceil(names.length * 0.45)) { best = k; max = v; }
    }
    return best ? { prefix: best, count: max } : null;
  }

  // Hook called immediately by Collector when PPPoE users drop/connect in a single poll cycle
  function onPppoeBatchChange(collector, downUsers, upUsers, sm) {
    const cfg = DB.getNocSettings();
    if (!cfg.enabled) return;
    const rid = collector.id;
    const rName = `${collector.r.name}${collector.identity ? ` (${collector.identity})` : ''}`;

    if (downUsers.length >= cfg.massDropThreshold) {
      const names = downUsers.map((u) => u.name);
      const cluster = detectCommonCluster(names);
      const popDowns = (sm.pops || []).filter((p) => p.enabled && p.status === 'down');
      let rootCause = 'Kemungkinan gangguan jalur distribusi optik (FO putus / redaman tinggi) atau pemadaman listrik di area pelanggan.';
      let recAction = 'Cek redaman OLT PON port terkait, periksa power supply ODP/switch distribusi, dan pantau apakah user mulai reconnect.';
      if (popDowns.length > 0) {
        rootCause = `Berkorelasi langsung dengan POP DOWN: ${popDowns.map((p) => `${p.name} (${p.ip})`).join(', ')}.`;
        recAction = `Prioritaskan perbaikan uplink atau catu daya pada POP ${popDowns.map((p) => p.name).join(', ')} terlebih dahulu.`;
      } else if (cluster) {
        rootCause = `Terdeteksi pola kelompok/area "${cluster.prefix.toUpperCase()}" (${cluster.count} dari ${downUsers.length} user memiliki prefix/jalur serupa).`;
        recAction = `Periksa ODP / Splitter / VLAN jalur "${cluster.prefix.toUpperCase()}" di OLT atau switch distribusi.`;
      }

      const title = `Analisa Putus Massal: ${downUsers.length} Pelanggan PPPoE Terputus Bersamaan`;
      const detail = `Router ${rName} mengalami pemutusan ${downUsers.length} sesi PPPoE sekaligus (Total offline saat ini: ${sm.pppoe.offline} user). ${rootCause} Contoh user: ${names.slice(0, 12).join(', ')}${names.length > 12 ? ` (+${names.length - 12} lainnya)` : ''}.`;
      DB.addNocLog({
        router_id: rid,
        level: 'critical',
        category: 'incident',
        title,
        detail,
        action: recAction,
      });

      if (cfg.tgAlertIncident && DB.getTelegramSettings().enabled) {
        const msg = `🕵️‍♂️ <b>ANALISA ${escTg(cfg.name.toUpperCase())}</b>\n`
          + `🚨 <b>INSIDEN PUTUS MASSAL (${downUsers.length} Pelanggan)</b>\n`
          + `🖥 Router: <b>${escTg(rName)}</b>\n\n`
          + `🔍 <b>Analisa Akar Masalah (RCA):</b>\n${escTg(rootCause)}\n\n`
          + `🛠 <b>Rekomendasi Tindakan NOC:</b>\n${escTg(recAction)}\n\n`
          + `👥 <b>Sampel User Putus:</b>\n<code>${escTg(names.slice(0, 15).join(', '))}${names.length > 15 ? ` ...+${names.length - 15}` : ''}</code>\n`
          + `🕒 Waktu: ${fmtTime()}`;
        queueTelegram(msg, rid);
      }

      // Trigger Emergency AI Voice Phone Call ONLY if current time is within configured Mass-Drop Call Window (e.g. 21:00-07:00)
      if (cfg.callEnabled && isWithinTimeWindow(cfg.callMassDropWindow)) {
        triggerAiPhoneCall(collector, {
          reason: 'mass_drop_night',
          title: `Putus Massal Malam (${downUsers.length} Pelanggan Putus)`,
          speechText: `Panggilan darurat NOC. Halo Bapak Admin. Saya ${cfg.name}, melaporkan telah terjadi putus massal sebanyak ${downUsers.length} pelanggan PPPoE pada router ${collector.r.name}. Total pelanggan offline saat ini ${sm.pppoe.offline} user. ${rootCause} Mohon segera diperiksa.`,
          detail,
        });
      }
    }
  }

  // Periodic patrol across one router collector
  function patrolCollector(c, cfg) {
    const rid = c.id;
    const st = getState(rid);
    const now = Date.now();
    st.lastPatrol = now;
    const rName = `${c.r.name}${c.identity ? ` (${c.identity})` : ''}`;
    const issues = [];
    let score = 100;

    // 1. Check router connectivity
    if (c.error || !c.updated) {
      score = 15;
      issues.push({
        level: 'critical',
        category: 'router',
        title: `Koneksi REST API ke Router Terputus`,
        detail: `Gagal mengambil data dari ${c.r.host}:${c.r.port} (${c.error || 'belum merespons'}).`,
        action: `Periksa layanan www-ssl/www di MikroTik, firewall input IP server NodeStats, dan konektivitas jaringan menuju router.`,
      });
      if (!st.routerDownAlerted && c.failCount >= 2) {
        st.routerDownAlerted = true;
        DB.addNocLog({
          router_id: rid,
          level: 'critical',
          category: 'router',
          title: `Router ${rName} Tidak Dapat Diakses`,
          detail: `Patroli NOC mendeteksi kegagalan polling ke ${c.r.host}:${c.r.port}. Pesan error: ${c.error || 'Timeout'}.`,
          action: `Pastikan router menyala, cek ping ke IP ${c.r.host}, dan pastikan service REST API aktif.`,
        });
      }
      st.healthScore = score;
      st.grade = 'E';
      st.activeIssues = issues;
      st.statusText = '🚨 Darurat: Router Tidak Terjangkau';
      st.currentTask = `Mencoba menghubungkan ulang ke ${c.r.name}`;
      return;
    }

    if (st.routerDownAlerted) {
      st.routerDownAlerted = false;
      DB.addNocLog({
        router_id: rid,
        level: 'info',
        category: 'router',
        title: `Koneksi Router ${rName} Kembali Normal`,
        detail: `Karyawan Virtual NOC berhasil terhubung kembali dengan router ${rName}.`,
        action: `Pantau trafik dan sesi PPPoE yang baru saja melakukan rekoneksi.`,
      });
    }

    const sm = c.summary();
    const cpu = sm.router.cpu || 0;
    const mem = sm.router.memUsedPct || 0;
    const temp = sm.router.temp;

    // 2. Check CPU Load
    if (cpu >= cfg.cpuThreshold) {
      score -= Math.min(30, Math.round((cpu - cfg.cpuThreshold) * 1.2) + 12);
      if (!st.cpuHighSince) st.cpuHighSince = now;
      const durMs = now - st.cpuHighSince;
      issues.push({
        level: cpu >= 90 ? 'critical' : 'warn',
        category: 'resource',
        title: `Beban CPU Router Tinggi (${cpu}%)`,
        detail: `CPU Load mencapai ${cpu}% (${sm.router.cpuCount || 1} core) selama ${fmtDur(durMs)}, melewati ambang batas aman ${cfg.cpuThreshold}%.`,
        action: `Cek menu /tool/profile di MikroTik. Waspadai trafik flood/DDoS, rule firewall/queue yang terlalu berat, atau proses routing BGP/OSPF.`,
      });
      if (durMs >= 25000 && !st.cpuAlerted) {
        st.cpuAlerted = true;
        const logEntry = issues[issues.length - 1];
        DB.addNocLog({ router_id: rid, ...logEntry });
        if (cfg.tgAlertIncident && DB.getTelegramSettings().enabled) {
          queueTelegram(`🕵️‍♂️ <b>PERINGATAN ${escTg(cfg.name.toUpperCase())}</b>\n⚠️ <b>${escTg(logEntry.title)}</b>\n🖥 Router: <b>${escTg(rName)}</b>\n📋 Detail: ${escTg(logEntry.detail)}\n🛠 Saran NOC: ${escTg(logEntry.action)}`, rid);
        }
      }
    } else {
      if (st.cpuAlerted) {
        DB.addNocLog({
          router_id: rid,
          level: 'info',
          category: 'resource',
          title: `Beban CPU Router Kembali Aman (${cpu}%)`,
          detail: `CPU Load pada ${rName} sudah turun ke ${cpu}% (di bawah batas ${cfg.cpuThreshold}%).`,
          action: `Tidak diperlukan tindakan lebih lanjut.`,
        });
      }
      st.cpuHighSince = 0;
      st.cpuAlerted = false;
    }

    // 3. Check Memory usage
    if (mem >= cfg.memThreshold) {
      score -= 15;
      if (!st.memHighSince) st.memHighSince = now;
      issues.push({
        level: mem >= 92 ? 'critical' : 'warn',
        category: 'resource',
        title: `Penggunaan RAM Tinggi (${mem}%)`,
        detail: `Memori router terpakai ${mem}%, melewati batas ${cfg.memThreshold}%.`,
        action: `Periksa tabel routing, ukuran cache DNS, atau jumlah connection tracking di /ip/firewall/connection.`,
      });
      if (!st.memAlerted) {
        st.memAlerted = true;
        DB.addNocLog({ router_id: rid, ...issues[issues.length - 1] });
      }
    } else {
      st.memHighSince = 0;
      st.memAlerted = false;
    }

    // 4. Check Temperature
    if (temp != null && temp >= cfg.tempThreshold) {
      score -= 15;
      issues.push({
        level: temp >= cfg.tempThreshold + 8 ? 'critical' : 'warn',
        category: 'hardware',
        title: `Suhu Perangkat Panas (${temp}°C)`,
        detail: `Sensor suhu router melaporkan ${temp}°C (batas peringatan: ${cfg.tempThreshold}°C).`,
        action: `Periksa kipas pendingin router, sirkulasi udara rak server, dan suhu AC ruang NOC/POP.`,
      });
      if (!st.tempAlerted) {
        st.tempAlerted = true;
        DB.addNocLog({ router_id: rid, ...issues[issues.length - 1] });
        if (cfg.tgAlertIncident && DB.getTelegramSettings().enabled) {
          queueTelegram(`🕵️‍♂️ <b>PERINGATAN SUHU (${escTg(cfg.name)})</b>\n🌡 <b>Suhu Router ${escTg(rName)} Mencapai ${temp}°C!</b>\n🛠 Saran NOC: Periksa pendingin ruangan / fan perangkat segera agar tidak overheat.`, rid);
        }
      }
    } else {
      st.tempAlerted = false;
    }

    // 5. Check POPs status & latency
    const enPops = (sm.pops || []).filter((p) => p.enabled);
    const downPops = enPops.filter((p) => p.status === 'down');
    const highRttPops = enPops.filter((p) => p.status === 'up' && (p.rttMs > 60 || p.lossPct > 0));
    if (downPops.length > 0) {
      const popPenalty = Math.min(40, Math.round((downPops.length / Math.max(1, enPops.length)) * 55) + 10);
      score -= popPenalty;
      const names = downPops.map((p) => `${p.name} (${p.ip}${p.downSince ? ', down ' + fmtDur(now - p.downSince) : ''})`).join(', ');
      issues.push({
        level: 'critical',
        category: 'pop',
        title: `${downPops.length} POP / Infrastruktur Tidak Merespons Ping (DOWN)`,
        detail: `POP yang sedang terputus: ${names}.`,
        action: `Cek link backbone/SFP menuju POP tersebut, cek suplai listrik di lokasi POP, dan koordinasikan tim lapangan.`,
      });
      const sig = downPops.map((p) => p.id).sort((a, b) => a - b).join(',');
      if (sig !== st.prevPopDownSig) {
        st.prevPopDownSig = sig;
        DB.addNocLog({ router_id: rid, ...issues[issues.length - 1] });
      }
    } else {
      st.prevPopDownSig = '';
    }

    if (highRttPops.length > 0) {
      score -= Math.min(12, highRttPops.length * 4);
      issues.push({
        level: 'warn',
        category: 'pop',
        title: `Latensi Tinggi / Packet Loss pada ${highRttPops.length} POP`,
        detail: `Terdeteksi ping tinggi atau loss: ${highRttPops.map((p) => `${p.name} (${p.rttMs ?? '-'}ms, loss ${p.lossPct || 0}%)`).join(', ')}.`,
        action: `Periksa saturasi kapasitas bandwidth uplink POP, interferensi jika menggunakan radio wireless, atau redaman SFP.`,
      });
    }

    // 6. Check PPPoE Online Ratio
    if (sm.pppoe.enabled > 0) {
      const offlinePct = 100 - sm.pppoe.pct;
      if (offlinePct >= 25) {
        score -= 25;
        issues.push({
          level: 'critical',
          category: 'pppoe',
          title: `Rasio Pelanggan Offline Tinggi (${sm.pppoe.offline} dari ${sm.pppoe.enabled} User Offline)`,
          detail: `Hanya ${sm.pppoe.pct}% pelanggan yang online. Sebanyak ${sm.pppoe.offline} pelanggan saat ini terputus.`,
          action: `Periksa apakah ada gangguan OLT/ODP utama atau VLAN PPPoE yang tidak berjalan normal.`,
        });
      } else if (offlinePct >= 10) {
        score -= 10;
        issues.push({
          level: 'warn',
          category: 'pppoe',
          title: `${sm.pppoe.offline} Pelanggan PPPoE Sedang Offline (${offlinePct.toFixed(1)}%)`,
          detail: `Rasio online saat ini ${sm.pppoe.pct}% (${sm.pppoe.online} online, ${sm.pppoe.offline} offline).`,
          action: `Cek daftar pelanggan offline untuk memastikan tidak ada gangguan area tersembunyi.`,
        });
      }
    }

    // 7. Check Interface errors / drops delta
    const errIfaces = [];
    for (const iface of sm.ifaces || []) {
      const prev = st.prevIfErrors.get(iface.name);
      if (prev) {
        const dErr = Math.max(0, (iface.errors || 0) - prev.errors);
        const dDrop = Math.max(0, (iface.drops || 0) - prev.drops);
        if (dErr > 10 || dDrop > 50) {
          errIfaces.push({ name: iface.name, dErr, dDrop, totErr: iface.errors, totDrop: iface.drops });
        }
      }
      st.prevIfErrors.set(iface.name, { errors: iface.errors || 0, drops: iface.drops || 0, ts: now });
    }
    if (errIfaces.length > 0) {
      score -= 10;
      const desc = errIfaces.map((x) => `${x.name} (+${x.dErr} err, +${x.dDrop} drop)`).join(', ');
      const issue = {
        level: 'warn',
        category: 'interface',
        title: `Peningkatan Error / Drop Paket pada Interface Fisik`,
        detail: `Patroli mendeteksi lonjakan paket error/drop pada: ${desc}.`,
        action: `Periksa kualitas patchcord/SFP, negosiasi duplex port ethernet, atau antrian queue yang penuh pada interface terkait.`,
      };
      issues.push(issue);
      DB.addNocLog({ router_id: rid, ...issue });
    }

    // 8. Check frequent flapping users in the last 3 hours
    const nowSec = Math.floor(now / 1000);
    const flapData = DB.flaps({ rid, from: nowSec - 3 * 3600, to: nowSec, search: '', sort: 'downs', page: 1, size: 15 });
    const badFlappers = (flapData.rows || []).filter((r) => r.downs >= cfg.flapThreshold);
    if (badFlappers.length > 0) {
      score -= Math.min(12, badFlappers.length * 2);
      const topStr = badFlappers.slice(0, 6).map((r) => `${r.name} (${r.downs}x putus)`).join(', ');
      const issue = {
        level: 'warn',
        category: 'flapping',
        title: `${badFlappers.length} Pelanggan Mengalami Koneksi Tidak Stabil (Flapping)`,
        detail: `Dalam 3 jam terakhir ditemukan pelanggan yang putus-nyambung ≥${cfg.flapThreshold} kali: ${topStr}${badFlappers.length > 6 ? ` (+${badFlappers.length - 6} lainnya)` : ''}.`,
        action: `Periksa redaman optik (dBm) pada ONT pelanggan tersebut (kemungkinan di bawah -27 dBm) atau adaptor ONT yang mulai rusak.`,
      };
      issues.push(issue);
      if (now - st.lastFlapWarnAt > 2 * 3600 * 1000) {
        st.lastFlapWarnAt = now;
        DB.addNocLog({ router_id: rid, ...issue });
      }
    }

    // 9. Check DNS Upstream Ping (8.8.8.8 & 1.1.1.1)
    if (cfg.callDnsEnabled && st.dnsResults && st.dnsResults.length) {
      const maxRtt = cfg.callDnsMaxRttMs || 100;
      const badDns = st.dnsResults.filter((r) => !r.up || (r.rttMs != null && r.rttMs >= maxRtt) || r.lossPct >= 50);
      if (badDns.length > 0) {
        score -= 20;
        const durSec = st.dnsHighSince ? Math.round((now - st.dnsHighSince) / 1000) : 0;
        issues.push({
          level: durSec >= (cfg.callDnsHoldSec || 60) ? 'critical' : 'warn',
          category: 'dns-upstream',
          title: `Ping DNS Upstream Tinggi / Timeout (${badDns.map((d) => `${d.ip}: ${d.up ? d.rttMs + 'ms' : 'LOSS'}`).join(', ')})`,
          detail: `Latensi ping ke DNS ${badDns.map((d) => d.ip).join(' & ')} melewati batas ${maxRtt} ms selama ${durSec} detik.`,
          action: `Periksa saturasi bandwidth upstream ISP utama, routing BGP/gateway, atau gangguan koneksi internasional.`,
        });
      }
    }

    score = Math.max(0, Math.min(100, score));
    const grade = score >= 92 ? 'A' : score >= 80 ? 'B' : score >= 65 ? 'C' : score >= 50 ? 'D' : 'E';
    st.healthScore = score;
    st.grade = grade;
    st.activeIssues = issues;
    st.predictions = computeAiPredictions(c, cfg);

    if (issues.some((x) => x.level === 'critical')) {
      st.statusText = `🚨 Menangani ${issues.filter((x) => x.level === 'critical').length} Insiden Kritis`;
      st.currentTask = `Menganalisa gangguan pada ${rName}`;
    } else if (issues.length > 0) {
      st.statusText = `⚠️ Memantau ${issues.length} Temuan Peringatan`;
      st.currentTask = `Mengawasi stabilitas sesi & perangkat ${rName}`;
    } else {
      st.statusText = `✅ Jaringan Stabil & Terkendali`;
      st.currentTask = `Patroli AI rutin ${fmtN(sm.pppoe.online)} sesi PPPoE & ${enPops.length} POP`;
    }
  }

  function runPatrolAll() {
    const cfg = DB.getNocSettings();
    if (!cfg.enabled) return;
    for (const c of collectors.values()) {
      if (c.r && c.r.enabled) {
        try {
          patrolCollector(c, cfg);
          checkDnsLatencyForCollector(c, cfg).catch(() => {});
        } catch (e) { console.error('[vnoc] patrol', e.message); }
      }
    }
  }

  // Generate comprehensive shift report for a router
  function generateShiftReport(rid, sendToTelegram = false) {
    const cfg = DB.getNocSettings();
    const c = collectors.get(rid) || [...collectors.values()][0];
    if (!c) throw new Error('Belum ada router aktif untuk dibuatkan laporan');
    const st = getState(c.id);
    patrolCollector(c, cfg);

    const sm = c.summary();
    const rName = `${c.r.name}${c.identity ? ` (${c.identity})` : ''}`;
    const nowSec = Math.floor(Date.now() / 1000);
    const flap24 = DB.flaps({ rid: c.id, from: nowSec - 86400, to: nowSec, search: '', sort: 'downs', page: 1, size: 10 });
    const hist24 = DB.history({ rid: c.id, from: nowSec - 86400, to: nowSec, iface: '' });

    const maxRx = hist24.rx.length ? Math.max(...hist24.rx) : 0;
    const maxTx = hist24.tx.length ? Math.max(...hist24.tx) : 0;
    const avgCpu = hist24.cpu.length ? (hist24.cpu.reduce((a, b) => a + b, 0) / hist24.cpu.length).toFixed(1) : sm.router.cpu;

    const enPops = (sm.pops || []).filter((p) => p.enabled);
    const upPops = enPops.filter((p) => p.status === 'up');
    const downPops = enPops.filter((p) => p.status === 'down');
    const topFlaps = (flap24.rows || []).slice(0, 5);

    const summaryLines = [
      `📋 LAPORAN SHIFT NOC (${cfg.name})`,
      `🖥 Router: ${rName} · Skor Kesehatan: ${st.healthScore}/100 (Grade ${st.grade})`,
      `📡 Pelanggan PPPoE: ${fmtN(sm.pppoe.online)} Online / ${fmtN(sm.pppoe.offline)} Offline (${sm.pppoe.pct}% aktif)`,
      `🏢 Status POP: ${upPops.length} UP / ${downPops.length} DOWN (Total ${enPops.length} POP)`,
      `⚙️ Perangkat: CPU ${sm.router.cpu}% (Rata-rata 24j: ${avgCpu}%) · RAM ${sm.router.memUsedPct}%${sm.router.temp != null ? ` · Suhu ${sm.router.temp}°C` : ''} · Uptime ${sm.router.uptime || '-'}`,
      `📈 Puncak Trafik 24 Jam: Rx ${fmtBps(maxRx)} / Tx ${fmtBps(maxTx)}`,
      `🔄 Total Insiden Putus 24 Jam: ${fmtN(flap24.totalDowns || 0)}x pada ${fmtN(flap24.total || 0)} pelanggan`,
    ];
    if (topFlaps.length) {
      summaryLines.push(`⚠️ Top Pelanggan Sering Putus (24j): ${topFlaps.map((f) => `${f.name} (${f.downs}x)`).join(', ')}`);
    }
    if (st.activeIssues.length) {
      summaryLines.push(`🔍 Catatan Temuan Aktif (${st.activeIssues.length}): ${st.activeIssues.map((i) => i.title).join('; ')}`);
    } else {
      summaryLines.push(`✅ Kesimpulan NOC: Seluruh indikator utama jaringan berjalan sehat dan normal.`);
    }

    const reportText = summaryLines.join('\n');
    DB.addNocLog({
      router_id: c.id,
      level: st.activeIssues.some((x) => x.level === 'critical') ? 'warn' : 'info',
      category: 'report',
      title: `Laporan Shift NOC – Skor Kesehatan ${st.healthScore}/100 (Grade ${st.grade})`,
      detail: reportText,
      action: st.activeIssues.length ? st.activeIssues[0].action : 'Pertahankan pemantauan rutin.',
    });

    if (sendToTelegram) {
      const tgMsg = `📋 <b>LAPORAN SHIFT VIRTUAL NOC</b>\n`
        + `👷‍♂️ Petugas: <b>${escTg(cfg.name)}</b>\n`
        + `🖥 Router: <b>${escTg(rName)}</b>\n`
        + `🏆 Skor Kesehatan: <b>${st.healthScore}/100 (Grade ${st.grade})</b>\n\n`
        + `📡 <b>PPPoE:</b> <b>${fmtN(sm.pppoe.online)}</b> Online · <b>${fmtN(sm.pppoe.offline)}</b> Offline (<b>${sm.pppoe.pct}%</b>)\n`
        + `🏢 <b>Monitor POP:</b> <b>${upPops.length}</b> UP · <b>${downPops.length}</b> DOWN\n`
        + `⚙️ <b>Resource:</b> CPU <b>${sm.router.cpu}%</b> (Avg 24j: ${avgCpu}%) · RAM <b>${sm.router.memUsedPct}%</b>${sm.router.temp != null ? ` · Suhu <b>${sm.router.temp}°C</b>` : ''}\n`
        + `📈 <b>Peak Traffic 24j:</b> Rx <b>${escTg(fmtBps(maxRx))}</b> · Tx <b>${escTg(fmtBps(maxTx))}</b>\n`
        + `🔄 <b>Riwayat 24j:</b> <b>${fmtN(flap24.totalDowns || 0)}×</b> putus pada <b>${fmtN(flap24.total || 0)}</b> user\n`
        + (topFlaps.length ? `\n⚠️ <b>Top Flapping 24 Jam:</b>\n` + topFlaps.map((f, idx) => `${idx + 1}. <code>${escTg(f.name)}</code> (${f.downs}× putus)`).join('\n') + '\n' : '')
        + (st.activeIssues.length
          ? `\n🔍 <b>Temuan &amp; Rekomendasi NOC:</b>\n` + st.activeIssues.slice(0, 4).map((i) => `• <b>${escTg(i.title)}</b>\n  <i>Saran: ${escTg(i.action)}</i>`).join('\n')
          : `\n✅ <b>Kesimpulan:</b> Seluruh layanan jaringan beroperasi optimal tanpa anomali.`)
        + `\n\n🕒 Waktu Laporan: ${fmtTime()}`;
      queueTelegram(tgMsg, c.id);
    }

    return { reportText, healthScore: st.healthScore, grade: st.grade };
  }

  // Check if scheduled shift report time matches current HH:MM
  function checkScheduledShiftReports() {
    const cfg = DB.getNocSettings();
    if (!cfg.enabled || !cfg.shiftReportEnabled) return;
    const now = new Date();
    const hhmm = `${String(now.getHours()).padStart(2, '0')}:${String(now.getMinutes()).padStart(2, '0')}`;
    const ymd = `${now.getFullYear()}-${String(now.getMonth() + 1).padStart(2, '0')}-${String(now.getDate()).padStart(2, '0')}`;
    const slotKey = `${ymd}_${hhmm}`;
    if (cfg.lastShiftSlot === slotKey) return;

    const slots = String(cfg.shiftHours || '08:00,20:00').split(/[,;\s]+/).map((s) => s.trim()).filter(Boolean);
    if (!slots.includes(hhmm)) return;

    DB.setNocSettings({ lastShiftSlot: slotKey });
    const tgEnabled = DB.getTelegramSettings().enabled;
    for (const c of collectors.values()) {
      if (c.r && c.r.enabled) {
        try { generateShiftReport(c.id, tgEnabled); } catch (e) { console.error('[vnoc] shift report', e.message); }
      }
    }
  }

  // LLM AI Engine Call (Supports Free Zero-Key Cloud AI, Gemini, OpenAI, Groq, DeepSeek, & Local Ollama)
  function callExternalAi({ provider, apiKey, model, systemPrompt, userMessage }) {
    return new Promise((resolve, reject) => {
      let useHttp = false, host = '', port = 443, path = '', headers = { 'Content-Type': 'application/json' }, bodyObj = {};
      if (provider === 'free_ai') {
        host = 'text.pollinations.ai';
        path = '/openai';
        bodyObj = {
          model: model || 'openai',
          messages: [
            { role: 'system', content: systemPrompt },
            { role: 'user', content: userMessage },
          ],
          temperature: 0.3,
        };
      } else if (provider === 'ollama') {
        const rawUrl = apiKey && /^https?:\/\//i.test(apiKey) ? apiKey : 'http://127.0.0.1:11434';
        const u = new URL('/v1/chat/completions', rawUrl);
        useHttp = u.protocol === 'http:';
        host = u.hostname;
        port = +(u.port || (useHttp ? 80 : 443));
        path = u.pathname;
        bodyObj = {
          model: model || 'llama3.2',
          messages: [
            { role: 'system', content: systemPrompt },
            { role: 'user', content: userMessage },
          ],
          temperature: 0.3,
        };
      } else if (provider === 'gemini') {
        const mdl = model || 'gemini-2.5-flash';
        host = 'generativelanguage.googleapis.com';
        path = `/v1beta/models/${encodeURIComponent(mdl)}:generateContent?key=${encodeURIComponent(apiKey)}`;
        bodyObj = {
          system_instruction: { parts: [{ text: systemPrompt }] },
          contents: [{ role: 'user', parts: [{ text: userMessage }] }],
          generationConfig: { temperature: 0.3, maxOutputTokens: 1000 },
        };
      } else {
        // OpenAI-compatible (openai, groq, deepseek)
        if (provider === 'groq') {
          host = 'api.groq.com';
          path = '/openai/v1/chat/completions';
        } else if (provider === 'deepseek') {
          host = 'api.deepseek.com';
          path = '/v1/chat/completions';
        } else {
          host = 'api.openai.com';
          path = '/v1/chat/completions';
        }
        const defaultMdl = provider === 'groq' ? 'llama-3.3-70b-versatile' : provider === 'deepseek' ? 'deepseek-chat' : 'gpt-4o-mini';
        headers.Authorization = `Bearer ${apiKey}`;
        bodyObj = {
          model: model || defaultMdl,
          messages: [
            { role: 'system', content: systemPrompt },
            { role: 'user', content: userMessage },
          ],
          temperature: 0.3,
          max_tokens: 1000,
        };
      }

      const payload = Buffer.from(JSON.stringify(bodyObj));
      headers['Content-Length'] = payload.length;
      const lib = useHttp ? http : https;
      const req = lib.request({ host, port, path, method: 'POST', timeout: 22000, headers }, (res) => {
        const chunks = [];
        res.on('data', (c) => chunks.push(c));
        res.on('end', () => {
          const raw = Buffer.concat(chunks).toString();
          try {
            const j = JSON.parse(raw);
            if (res.statusCode >= 400) {
              return reject(new Error(j.error?.message || `HTTP ${res.statusCode}`));
            }
            if (provider === 'gemini') {
              const txt = j.candidates?.[0]?.content?.parts?.map((p) => p.text).join('') || '';
              if (!txt) return reject(new Error('Respons AI kosong'));
              return resolve({ text: txt.trim(), model: model || 'gemini-2.5-flash' });
            } else {
              const txt = j.choices?.[0]?.message?.content || '';
              if (!txt) return reject(new Error('Respons AI kosong'));
              return resolve({ text: txt.trim(), model: j.model || model || provider });
            }
          } catch (e) {
            if (res.statusCode === 200 && raw.trim().length > 10 && !raw.trim().startsWith('{')) {
              return resolve({ text: raw.trim(), model: provider });
            }
            reject(new Error(`Gagal memproses respons AI: ${e.message}`));
          }
        });
      });
      req.on('timeout', () => req.destroy(new Error('Timeout menghubungi server AI')));
      req.on('error', reject);
      req.write(payload);
      req.end();
    });
  }

  // Built-in Smart Indonesian NOC Heuristic Conversational Engine
  function answerWithBuiltinEngine(question, c, cfg) {
    const q = String(question || '').trim();
    const ql = q.toLowerCase();
    if (!c) {
      return `Halo! Saya **${cfg.name}** (${cfg.roleTitle}). Saat ini belum ada router MikroTik yang aktif atau terhubung. Silakan tambahkan atau aktifkan router terlebih dahulu agar saya bisa mulai memonitor jaringan Anda.`;
    }

    const st = getState(c.id);
    patrolCollector(c, cfg);
    const sm = c.summary();
    const rName = `${c.r.name}${c.identity ? ` (${c.identity})` : ''}`;
    const nowSec = Math.floor(Date.now() / 1000);
    const enPops = (sm.pops || []).filter((p) => p.enabled);
    const downPops = enPops.filter((p) => p.status === 'down');
    const upPops = enPops.filter((p) => p.status === 'up');

    // Check if user is asking to inspect a specific username ("cek <user>", "pelanggan <user>", "user <user>", "status <user>")
    const userMatch = q.match(/(?:cek|periksa|diagnosa|cari|user|pelanggan|pppoe|info)\s+([a-zA-Z0-9_.-]{3,60})/i);
    const reservedWords = new Set(['jaringan', 'router', 'status', 'kondisi', 'pop', 'semua', 'hari', 'ini', 'sekarang', 'trafik', 'traffic', 'bandwidth', 'interface', 'vlan', 'cpu', 'ram', 'suhu', 'flapping', 'putus', 'offline', 'online', 'laporan', 'shift']);
    const candidateUser = userMatch && !reservedWords.has(userMatch[1].toLowerCase()) ? userMatch[1] : null;

    if (candidateUser || (c.secrets && c.secrets.some((s) => s.name.toLowerCase() === ql))) {
      const targetKey = (candidateUser || q).toLowerCase();
      const exactSecret = (c.secrets || []).find((s) => s.name.toLowerCase() === targetKey);
      const exactActive = (c.active || []).find((a) => a.name.toLowerCase() === targetKey);
      const matches = (c.secrets || []).filter((s) => s.name.toLowerCase().includes(targetKey)).slice(0, 8);

      const uname = exactSecret?.name || exactActive?.name || (matches.length === 1 ? matches[0].name : null);
      if (uname) {
        const a = (c.active || []).find((x) => x.name === uname);
        const sec = (c.secrets || []).find((x) => x.name === uname);
        const evs = DB.userEvents({ rid: c.id, name: uname, from: nowSec - 7 * 86400, to: nowSec + 60 });
        const downs7d = evs.filter((e) => e.event === 'down').length;
        const downs24h = evs.filter((e) => e.event === 'down' && e.ts >= Date.now() - 86400000).length;
        const lastEv = evs[0];

        let diag = '';
        if (sec?.disabled === 'true') {
          diag = '⚠️ **Diagnosa NOC:** Secret pelanggan ini berstatus **DISABLED** (dinonaktifkan di MikroTik), kemungkinan karena isolir tagihan atau penonaktifan manual.';
        } else if (a) {
          diag = downs24h >= cfg.flapThreshold
            ? `⚠️ **Diagnosa NOC:** Pelanggan saat ini **ONLINE**, namun tercatat putus-nyambung **${downs24h}x dalam 24 jam terakhir**. Disarankan cek redaman optik ONT (kemungkinan redaman tinggi) atau cek adaptor pelanggan.`
            : `✅ **Diagnosa NOC:** Koneksi pelanggan sangat stabil dan aktif dengan IP \`${a.address || '-'}\` (uptime \`${a.uptime || '-'}\`).`;
        } else {
          diag = downPops.length
            ? `🚨 **Diagnosa NOC:** Pelanggan sedang **OFFLINE**. Saat ini terdapat POP yang DOWN (${downPops.map((p) => p.name).join(', ')}), kemungkinan pelanggan berada di jalur POP tersebut. Jika bukan, periksa kabel dropcore/ONT pelanggan.`
            : `🔻 **Diagnosa NOC:** Pelanggan sedang **OFFLINE**${lastEv ? ` sejak ${fmtTime(lastEv.ts)} (${fmtDur(Date.now() - lastEv.ts)} yang lalu)` : ''}. Periksa lampu LOS pada ONT pelanggan atau redaman di ODP.`;
        }

        return [
          `🔎 **Hasil Pemeriksaan Pelanggan: \`${uname}\`** (Router: **${rName}**)`,
          `• **Status Saat Ini:** ${a ? '🟢 **ONLINE**' : sec?.disabled === 'true' ? '⚪ **DISABLED**' : '🔴 **OFFLINE**'}`,
          `• **Paket / Profile:** \`${sec?.profile || '-'}\``,
          `• **IP Address:** \`${a?.address || '-'}\` · **MAC Caller-ID:** \`${a?.['caller-id'] || '-'}\``,
          `• **Uptime Sesi:** \`${a?.uptime || '-'}\``,
          `• **Riwayat Putus:** **${downs24h}x** (24 jam terakhir) · **${downs7d}x** (7 hari terakhir)`,
          diag,
        ].join('\n');
      } else if (matches.length > 1) {
        const activeSet = new Set((c.active || []).map((a) => a.name));
        return `🔎 Ditemukan **${matches.length} pelanggan** dengan kata kunci \`${candidateUser || q}\` di **${rName}**:\n`
          + matches.map((m) => `• \`${m.name}\` (${m.profile || '-'}) — ${activeSet.has(m.name) ? '🟢 Online' : '🔴 Offline'}`).join('\n')
          + `\n\nKetik **cek [username lengkap]** untuk analisa mendalam pelanggan tersebut.`;
      } else if (candidateUser) {
        return `❓ Saya sudah memeriksa database secret PPPoE di router **${rName}**, namun tidak menemukan pelanggan dengan username \`${candidateUser}\`. Pastikan penulisan username sudah benar.`;
      }
    }

    // Topic: Flapping / Sering Putus
    if (/flap|sering putus|putus nyambung|tidak stabil|rewel|gangguan user/.test(ql)) {
      const f24 = DB.flaps({ rid: c.id, from: nowSec - 86400, to: nowSec, search: '', sort: 'downs', page: 1, size: 10 });
      if (!f24.rows.length) {
        return `✅ Dalam 24 jam terakhir pada router **${rName}**, **tidak ada pelanggan yang mengalami putus koneksi**. Jaringan distribusi sangat stabil!`;
      }
      const activeSet = new Set((c.active || []).map((a) => a.name));
      return [
        `📊 **Analisa Pelanggan Sering Putus (24 Jam Terakhir - ${rName})**`,
        `Tercatat total **${fmtN(f24.totalDowns)}x kejadian putus** yang dialami oleh **${fmtN(f24.total)} pelanggan**.`,
        ``,
        `**Top Pelanggan Paling Sering Putus:**`,
        ...f24.rows.slice(0, 8).map((r, i) => `${i + 1}. \`${r.name}\` — **${r.downs}x putus** (Terakhir: ${fmtTime(r.lastDown)}) · Status: ${activeSet.has(r.name) ? '🟢 Online' : '🔴 Offline'}`),
        ``,
        `🛠 **Rekomendasi ${cfg.name}:** Pelanggan yang putus lebih dari ${cfg.flapThreshold}x sehari umumnya mengalami redaman optik kritis (di bawah -27 dBm), konektor SC kotor/longgar di ODP, atau adaptor ONT lemah.`,
      ].join('\n');
    }

    // Topic: POP / OLT / Backbone
    if (/\bpop\b|olt|ping|latency|backbone|radio/.test(ql)) {
      if (!enPops.length) {
        return `📡 Saat ini belum ada IP POP/OLT yang didaftarkan pada router **${rName}**. Anda dapat menambahkan IP POP di tab **Monitor POP** agar saya bisa memantau ping dan memberikan peringatan otomatis.`;
      }
      const rtts = upPops.map((p) => p.rttMs).filter((v) => v != null);
      const avgRtt = rtts.length ? (rtts.reduce((a, b) => a + b, 0) / rtts.length).toFixed(1) + ' ms' : '-';
      return [
        `🏢 **Laporan Status POP & Infrastruktur (${rName})**`,
        `• **Total POP Dipantau:** ${enPops.length} POP (**${upPops.length} UP**, **${downPops.length} DOWN**)`,
        `• **Rata-rata Latency Ping:** \`${avgRtt}\``,
        downPops.length
          ? `🚨 **Daftar POP DOWN (${downPops.length}):**\n` + downPops.map((p) => `  • **${p.name}** (\`${p.ip}\`)${p.location ? ` - ${p.location}` : ''}${p.downSince ? ` — Down selama ${fmtDur(Date.now() - p.downSince)}` : ''}`).join('\n')
          : `✅ **Seluruh POP dalam kondisi UP dan merespons ping dengan baik.**`,
      ].join('\n');
    }

    // Topic: Traffic / Bandwidth / Interface / VLAN
    if (/trafik|traffic|bandwidth|mbps|gbps|interface|vlan|sfp|ether|uplink/.test(ql)) {
      const sortedIf = [...(sm.ifaces || [])].filter((i) => i.running && !i.disabled).sort((a, b) => (b.rxbps + b.txbps) - (a.rxbps + a.txbps));
      const totRx = (c.hist.rx.length ? c.hist.rx[c.hist.rx.length - 1] : 0);
      const totTx = (c.hist.tx.length ? c.hist.tx[c.hist.tx.length - 1] : 0);
      const errIf = (sm.ifaces || []).filter((i) => (i.errors || 0) > 0 || (i.drops || 0) > 0);
      return [
        `📈 **Analisa Trafik & Interface (${rName})**`,
        `• **Total Trafik Fisik Saat Ini:** Rx **${fmtBps(totRx)}** / Tx **${fmtBps(totTx)}**`,
        `• **Top Interface Paling Sibuk:**`,
        ...(sortedIf.slice(0, 6).map((i) => `  • \`${i.name}\` (${i.type}) — Rx: **${fmtBps(i.rxbps)}** · Tx: **${fmtBps(i.txbps)}**${i.comment ? ` (${i.comment})` : ''}`) || ['  • Tidak ada interface aktif']),
        errIf.length
          ? `⚠️ **Interface dengan Counter Error/Drop:** ${errIf.slice(0, 5).map((i) => `\`${i.name}\` (${fmtN(i.errors)} err, ${fmtN(i.drops)} drop)`).join(', ')}`
          : `✅ **Kesehatan Port:** Tidak ditemukan paket error/drop yang mengkhawatirkan pada interface.`,
      ].join('\n');
    }

    // Topic: Offline PPPoE list
    if (/offline|mati|putus siapa|siapa yang putus|daftar putus/.test(ql)) {
      const activeSet = new Set((c.active || []).map((a) => a.name));
      const offList = (c.secrets || []).filter((s) => s.disabled !== 'true' && !activeSet.has(s.name));
      if (!offList.length) {
        return `🎉 **Luar Biasa!** Seluruh **${fmtN(sm.pppoe.enabled)} pelanggan PPPoE** yang aktif di router **${rName}** saat ini **100% ONLINE**!`;
      }
      const cluster = detectCommonCluster(offList.map((s) => s.name));
      return [
        `🔻 **Laporan Pelanggan PPPoE Offline (${rName})**`,
        `Saat ini terdapat **${fmtN(offList.length)} pelanggan offline** dari total ${fmtN(sm.pppoe.enabled)} pelanggan aktif (**${sm.pppoe.pct}% online**).`,
        cluster ? `🔍 **Pola Terdeteksi:** Sebanyak **${cluster.count} user** memiliki prefix/kelompok \`${cluster.prefix}\` — disarankan cek ODP/jalur tersebut.` : '',
        `**Daftar Sampel Pelanggan Offline:**`,
        offList.slice(0, 20).map((s) => `• \`${s.name}\` (${s.profile || '-'})`).join('\n') + (offList.length > 20 ? `\n*...dan ${offList.length - 20} pelanggan lainnya.*` : ''),
      ].filter(Boolean).join('\n');
    }

    // Topic: Laporan Shift
    if (/laporan|shift|rekap|rangkuman/.test(ql)) {
      const rep = generateShiftReport(c.id, false);
      return rep.reportText;
    }

    // Default / General Health & Status Inquiry
    const totRx = (c.hist.rx.length ? c.hist.rx[c.hist.rx.length - 1] : 0);
    const totTx = (c.hist.tx.length ? c.hist.tx[c.hist.tx.length - 1] : 0);
    return [
      `👷‍♂️ **Halo! Saya ${cfg.name}** — bertugas memonitor router **${rName}**.`,
      ``,
      `📊 **Ringkasan Kesehatan Jaringan Saat Ini:**`,
      `• **Skor Kesehatan:** **${st.healthScore}/100 (Grade ${st.grade})** — *${st.statusText}*`,
      `• **Pelanggan PPPoE:** **${fmtN(sm.pppoe.online)} Online** / **${fmtN(sm.pppoe.offline)} Offline** (**${sm.pppoe.pct}%** aktif)`,
      `• **Monitor POP:** **${upPops.length} UP** / **${downPops.length} DOWN** (dari ${enPops.length} POP)`,
      `• **Kondisi Router:** CPU **${sm.router.cpu}%** · RAM **${sm.router.memUsedPct}%**${sm.router.temp != null ? ` · Suhu **${sm.router.temp}°C**` : ''} · Uptime \`${sm.router.uptime || '-'}\``,
      `• **Trafik Total:** Rx **${fmtBps(totRx)}** · Tx **${fmtBps(totTx)}**`,
      ``,
      st.activeIssues.length
        ? `⚠️ **Temuan Patroli Aktif (${st.activeIssues.length}):**\n` + st.activeIssues.map((i) => `• **${i.title}** — *Saran: ${i.action}*`).join('\n')
        : `✅ **Hasil Analisa NOC:** Tidak ada anomali kritis saat ini. Semua parameter jaringan berada dalam batas aman.`,
      ``,
      `💡 *Tips: Anda bisa bertanya kepada saya seperti: "Siapa yang sering putus hari ini?", "Cek pelanggan0001", "Status POP", "Analisa trafik", atau "Buat laporan shift".*`,
    ].join('\n');
  }

  // Build context snapshot for External LLM when Hybrid AI is active
  function buildAiSystemPrompt(c, cfg) {
    const brand = DB.getSettings().companyName || 'NodeStats';
    if (!c) {
      return `Anda adalah ${cfg.name}, ${cfg.roleTitle} di perusahaan ISP ${brand}. Jawab dalam Bahasa Indonesia yang profesional, ringkas, dan ramah. Saat ini belum ada router yang terhubung.`;
    }
    const st = getState(c.id);
    const sm = c.summary();
    const nowSec = Math.floor(Date.now() / 1000);
    const f24 = DB.flaps({ rid: c.id, from: nowSec - 86400, to: nowSec, search: '', sort: 'downs', page: 1, size: 8 });
    const enPops = (sm.pops || []).filter((p) => p.enabled);
    const downPops = enPops.filter((p) => p.status === 'down');
    const activeSet = new Set((c.active || []).map((a) => a.name));
    const offList = (c.secrets || []).filter((s) => s.disabled !== 'true' && !activeSet.has(s.name)).slice(0, 25);
    const totRx = (c.hist.rx.length ? c.hist.rx[c.hist.rx.length - 1] : 0);
    const totTx = (c.hist.tx.length ? c.hist.tx[c.hist.tx.length - 1] : 0);

    return [
      `Anda adalah "${cfg.name}", karyawan virtual dengan jabatan "${cfg.roleTitle}" di ISP "${brand}".`,
      `Tugas Anda adalah menjaga jaringan MikroTik RouterOS 7, menganalisa akar masalah (Root Cause Analysis), dan membantu tim teknis/pemilik ISP dengan bahasa Indonesia yang jelas, ramah, dan tegas.`,
      ``,
      `DATA TELEMETRI REAL-TIME ROUTER "${c.r.name}" (${c.identity || '-'}):`,
      `- Skor Kesehatan NOC: ${st.healthScore}/100 (Grade ${st.grade})`,
      `- Board: ${sm.router.board || '-'}, ROS: ${sm.router.version || '-'}, Uptime: ${sm.router.uptime || '-'}`,
      `- CPU Load: ${sm.router.cpu}% (${sm.router.cpuCount} core), RAM: ${sm.router.memUsedPct}%, Suhu: ${sm.router.temp != null ? sm.router.temp + '°C' : 'N/A'}`,
      `- Total Trafik Fisik: Rx ${fmtBps(totRx)}, Tx ${fmtBps(totTx)}`,
      `- PPPoE: ${sm.pppoe.online} Online, ${sm.pppoe.offline} Offline, ${sm.pppoe.disabled} Disabled (${sm.pppoe.pct}% rasio online)`,
      `- POP (${enPops.length} aktif): ${enPops.length - downPops.length} UP, ${downPops.length} DOWN ${downPops.length ? '(' + downPops.map((p) => `${p.name} [${p.ip}]`).join(', ') + ')' : ''}`,
      `- Top Flapping 24 Jam (Total ${f24.totalDowns || 0}x putus): ${(f24.rows || []).map((r) => `${r.name}(${r.downs}x)`).join(', ') || 'Tidak ada'}`,
      `- Sampel User Offline: ${offList.map((s) => s.name).join(', ') || 'Tidak ada'}`,
      `- Temuan Patroli NOC Aktif: ${st.activeIssues.map((i) => `${i.title}: ${i.detail}`).join(' | ') || 'Jaringan sehat tanpa isu'}`,
    ].join('\n');
  }

  async function chat({ routerId, message, sender = 'Admin', source = 'web', saveHistory = true }) {
    const cfg = DB.getNocSettings();
    const c = collectors.get(routerId) || [...collectors.values()][0] || null;
    const rid = c ? c.id : (routerId || 0);
    const cleanMsg = String(message || '').trim().slice(0, 1500);
    if (!cleanMsg) throw new Error('Pesan tidak boleh kosong');

    if (saveHistory) {
      DB.addNocChat({ router_id: rid, sender, role: 'user', text: cleanMsg, source });
    }

    let reply = '';
    let engineUsed = 'builtin';

    // Built-in engine always handles specific user lookup first so exact DB records are included
    const builtinReply = answerWithBuiltinEngine(cleanMsg, c, cfg);
    const provider = cfg.aiProvider || 'free_ai';
    const canCallLlm = provider === 'free_ai' || provider === 'ollama' || (provider !== 'builtin' && !!cfg.aiApiKey);

    if (canCallLlm) {
      try {
        const st = getState(rid);
        const predLines = (st.predictions || []).map((p) => `- ${p.title}: ${p.detail} (${p.recommendation})`).join('\n');
        const sysPrompt = buildAiSystemPrompt(c, cfg)
          + (predLines ? `\n\nPREDIKSI TREN & ANOMALI AI SAAT INI:\n${predLines}` : '')
          + `\n\nREFERENSI DATA FAKTUAL BUILT-IN NOC (Gunakan angka-angka ini secara akurat dalam jawaban Anda):\n${builtinReply}`;
        const aiRes = await callExternalAi({
          provider,
          apiKey: cfg.aiApiKey,
          model: cfg.aiModel,
          systemPrompt: sysPrompt,
          userMessage: cleanMsg,
        });
        reply = aiRes.text;
        engineUsed = aiRes.model || provider;
        st.lastAiModel = engineUsed;
      } catch (e) {
        console.warn('[vnoc] AI fallback to builtin:', e.message);
        reply = builtinReply + `\n\n*(Catatan: Dijawab oleh Mesin Smart NOC Internal karena layanan AI Cloud sedang sibuk: ${e.message})*`;
      }
    } else {
      reply = builtinReply;
    }

    const savedReply = saveHistory
      ? DB.addNocChat({ router_id: rid, sender: `${cfg.name} [AI]`, role: 'assistant', text: reply, source })
      : { id: 0, router_id: rid, ts: Date.now(), sender: `${cfg.name} [AI]`, role: 'assistant', text: reply, source };

    return { reply, message: savedReply, engineUsed };
  }

  // Deep AI Root Cause Analysis & Network Optimization Audit (One-click AI Insight)
  async function generateAiDeepAnalysis(routerId) {
    const cfg = DB.getNocSettings();
    const c = collectors.get(routerId) || [...collectors.values()][0] || null;
    if (!c) throw new Error('Belum ada router aktif untuk dianalisa AI');
    const st = getState(c.id);
    patrolCollector(c, cfg);

    const provider = cfg.aiProvider === 'builtin' ? 'free_ai' : (cfg.aiProvider || 'free_ai');
    const predLines = (st.predictions || []).map((p) => `- ${p.title}: ${p.detail}`).join('\n');
    const sysPrompt = buildAiSystemPrompt(c, cfg) + (predLines ? `\n\nPREDIKSI TREN:\n${predLines}` : '');
    const prompt = [
      `Lakukan Analisa Mendalam (AI Root Cause Analysis & Predictive Audit) untuk router "${c.r.name}" sekarang.`,
      `Tuliskan dalam Bahasa Indonesia yang terstruktur dengan 4 poin singkat:`,
      `1. **Diagnosa Kesehatan & Akar Masalah (RCA)**: Analisa kondisi CPU, RAM, suhu, PPPoE online/offline, dan POP.`,
      `2. **Analisa Pelanggan Flapping / Gangguan**: Evaluasi pola user yang putus atau offline.`,
      `3. **Prediksi Risiko & Kapasitas**: Proyeksi potensi bottleneck trafik atau gangguan yang perlu diantisipasi.`,
      `4. **Rekomendasi Tindakan Teknis MikroTik**: Langkah konkret yang harus dilakukan engineer NOC sekarang.`,
    ].join('\n');

    let insightText = '';
    let modelUsed = 'builtin';
    try {
      const aiRes = await callExternalAi({
        provider,
        apiKey: cfg.aiApiKey,
        model: cfg.aiModel,
        systemPrompt: sysPrompt,
        userMessage: prompt,
      });
      insightText = aiRes.text;
      modelUsed = aiRes.model || provider;
    } catch (e) {
      insightText = answerWithBuiltinEngine('Bagaimana kondisi kesehatan jaringan sekarang?', c, cfg)
        + `\n\n**Prediksi Tren & Anomali:**\n` + (st.predictions || []).map((p) => `• **${p.title}**: ${p.detail}`).join('\n');
    }

    st.lastAiInsight = insightText;
    st.lastAiInsightAt = Date.now();
    st.lastAiModel = modelUsed;

    DB.addNocLog({
      router_id: c.id,
      level: st.activeIssues.some((x) => x.level === 'critical') ? 'warn' : 'info',
      category: 'ai-analysis',
      title: `✨ Hasil Analisa Mendalam Kecerdasan Buatan (AI RCA & Prediksi)`,
      detail: insightText,
      action: `Model AI: ${modelUsed} · Skor Kesehatan: ${st.healthScore}/100 (Grade ${st.grade})`,
    });

    return { insight: insightText, model: modelUsed, timestamp: st.lastAiInsightAt, overview: getOverview(c.id) };
  }

  // ---- Two-Way Interactive Telegram Bot Polling ----
  function tgApiGetUpdates(token, offset) {
    return new Promise((resolve, reject) => {
      const path = `/bot${token}/getUpdates?timeout=1&allowed_updates=${encodeURIComponent(JSON.stringify(['message', 'my_chat_member', 'channel_post']))}${offset ? `&offset=${offset}` : ''}`;
      const req = https.request({ host: 'api.telegram.org', port: 443, path, method: 'GET', timeout: 8000 }, (res) => {
        const chunks = [];
        res.on('data', (c) => chunks.push(c));
        res.on('end', () => {
          try {
            const j = JSON.parse(Buffer.concat(chunks).toString());
            if (!j.ok) return reject(new Error(j.description || `HTTP ${res.statusCode}`));
            resolve(j.result || []);
          } catch (e) { reject(e); }
        });
      });
      req.on('timeout', () => req.destroy(new Error('tg getUpdates timeout')));
      req.on('error', reject);
      req.end();
    });
  }

  function mdToTelegramHtml(md) {
    return escTg(md)
      .replace(/\*\*([^*]+)\*\*/g, '<b>$1</b>')
      .replace(/`([^`]+)`/g, '<code>$1</code>')
      .replace(/\*([^*\n]+)\*/g, '<i>$1</i>');
  }

  async function pollTelegramCommands() {
    if (tgPollingBusy) return;
    const nocCfg = DB.getNocSettings();
    const tgCfg = DB.getTelegramSettings();
    if (!nocCfg.enabled || !nocCfg.tgBotInteractive || !tgCfg.enabled) return;

    // Collect unique bot tokens and their allowed chat IDs + default router ID
    const tokenMap = new Map(); // token -> { allowedChats: Set, defaultRid: number }
    const addTokenTarget = (tok, chatStr, rid) => {
      const t = String(tok || '').trim();
      if (!t) return;
      let entry = tokenMap.get(t);
      if (!entry) tokenMap.set(t, (entry = { allowedChats: new Set(), defaultRid: rid || ([...collectors.keys()][0] || 0) }));
      for (const rawCid of String(chatStr || '').split(/[,;\s]+/).map((x) => x.trim()).filter(Boolean)) {
        const parsed = parseTarget(rawCid);
        if (parsed) entry.allowedChats.add(parsed.chatId);
      }
    };

    const firstRid = [...collectors.keys()][0] || 0;
    addTokenTarget(tgCfg.botToken, tgCfg.chatId, firstRid);
    for (const r of DB.listRouters()) {
      const rTok = r.tg_bot_token || tgCfg.botToken;
      const rChat = r.tg_chat_id || tgCfg.chatId;
      addTokenTarget(rTok, rChat, r.id);
    }

    if (!tokenMap.size) return;
    tgPollingBusy = true;
    try {
      for (const [token, info] of tokenMap) {
        const offset = tgOffsets.get(token) || 0;
        let updates = [];
        try {
          updates = await tgApiGetUpdates(token, offset);
        } catch {
          continue;
        }
        for (const u of updates) {
          tgOffsets.set(token, u.update_id + 1);
          if (u.my_chat_member?.chat) rememberTgChat(token, u.my_chat_member.chat);
          if (u.channel_post?.chat) rememberTgChat(token, u.channel_post.chat, u.channel_post);
          const msg = u.message;
          if (!msg || !msg.chat) continue;
          rememberTgChat(token, msg.chat, msg);

          // Handle Telegram group -> supergroup migration events before checking msg.text
          if (msg.migrate_to_chat_id) {
            const oldId = String(msg.chat.id);
            const newId = String(msg.migrate_to_chat_id);
            migrateTelegramChatId?.(oldId, newId);
            if (info.allowedChats.has(oldId)) info.allowedChats.add(newId);
            rememberTgChat(token, { id: newId, title: msg.chat.title, type: 'supergroup' }, null, oldId);
          }
          if (msg.migrate_from_chat_id) {
            const oldId = String(msg.migrate_from_chat_id);
            const newId = String(msg.chat.id);
            migrateTelegramChatId?.(oldId, newId);
            if (info.allowedChats.has(oldId)) info.allowedChats.add(newId);
            rememberTgChat(token, msg.chat, msg, oldId);
          }

          if (!msg.text) continue;
          // Ignore old messages (> 2 minutes old) when first starting up
          if (msg.date && (Date.now() / 1000 - msg.date) > 120) continue;

          const chatIdStr = String(msg.chat.id);
          const threadId = msg.message_thread_id || null;
          const replyTarget = threadId ? `${chatIdStr}:${threadId}` : chatIdStr;
          // Security check: only respond to configured Chat IDs
          if (info.allowedChats.size > 0 && !info.allowedChats.has(chatIdStr)) continue;

          const rawText = String(msg.text).trim();
          // Determine router assigned to this chat ID (preferring exact chat+topic match)
          let targetRid = info.defaultRid;
          let matchedByThread = false;
          for (const r of DB.listRouters()) {
            const rParsed = String(r.tg_chat_id || '').split(/[,;\s]+/).map(parseTarget).filter(Boolean);
            if (threadId && rParsed.some((p) => p.chatId === chatIdStr && p.threadId === threadId)) {
              targetRid = r.id;
              matchedByThread = true;
              break;
            }
            if (!matchedByThread && rParsed.some((p) => p.chatId === chatIdStr)) {
              targetRid = r.id;
            }
          }

          let query = rawText;
          if (/^\/start(@\w+)?$/i.test(rawText) || /^\/help(@\w+)?$/i.test(rawText)) {
            const helpMsg = `👷‍♂️ <b>Halo! Saya ${escTg(nocCfg.name)}</b> (<i>${escTg(nocCfg.roleTitle)}</i>)\n\n`
              + `Saya siap membantu memonitor jaringan MikroTik Anda via Telegram. Perintah yang tersedia:\n`
              + `• <code>/status</code> — Ringkasan kesehatan router, PPPoE &amp; POP\n`
              + `• <code>/pop</code> — Cek status ping seluruh POP\n`
              + `• <code>/offline</code> — Daftar pelanggan PPPoE yang sedang offline\n`
              + `• <code>/flap</code> — Top pelanggan paling sering putus 24 jam\n`
              + `• <code>/trafik</code> — Trafik fisik &amp; interface tersibuk\n`
              + `• <code>/cek [username]</code> — Diagnosa lengkap pelanggan PPPoE\n`
              + `• <code>/laporan</code> — Buat laporan shift NOC sekarang\n\n`
              + `💬 <i>Anda juga bisa langsung mengetik pertanyaan bebas dalam Bahasa Indonesia!</i>`;
            await sendTelegramMessage(helpMsg, { botToken: token, chatId: replyTarget }, targetRid).catch(() => {});
            continue;
          }

          if (rawText.startsWith('/')) {
            query = rawText.replace(/^\/([a-zA-Z0-9_]+)(@\w+)?/, '$1');
          }

          const senderName = [msg.from?.first_name, msg.from?.last_name].filter(Boolean).join(' ') || msg.from?.username || 'Telegram User';
          const res = await chat({ routerId: targetRid, message: query, sender: `${senderName} (TG)`, source: 'telegram', saveHistory: true });
          const htmlReply = mdToTelegramHtml(res.reply);
          await sendTelegramMessage(htmlReply, { botToken: token, chatId: replyTarget }, targetRid).catch((e) => console.error('[vnoc-tg]', e.message));
        }
      }
    } finally {
      tgPollingBusy = false;
    }
  }

  function getOverview(rid) {
    const cfg = DB.getNocSettings();
    const c = collectors.get(rid) || [...collectors.values()][0] || null;
    const targetRid = c ? c.id : (rid || 0);
    const st = getState(targetRid);
    if (c && Date.now() - st.lastPatrol > 15000) {
      try { patrolCollector(c, cfg); } catch {}
    }
    const logs = DB.listNocLogs(targetRid, 80);
    const unackedCount = logs.filter((l) => !l.ack && (l.level === 'critical' || l.level === 'warn')).length;
    return {
      settings: {
        ...cfg,
        aiApiKey: cfg.aiApiKey ? '••••••••' + cfg.aiApiKey.slice(-4) : '',
        hasAiKey: !!cfg.aiApiKey,
      },
      employee: {
        enabled: cfg.enabled,
        name: cfg.name,
        roleTitle: cfg.roleTitle,
        healthScore: st.healthScore,
        grade: st.grade,
        statusText: cfg.enabled ? st.statusText : '⏸ Sedang Istirahat (Nonaktif)',
        currentTask: cfg.enabled ? st.currentTask : 'Patroli otomatis dinonaktifkan',
        lastPatrol: st.lastPatrol,
        activeIssues: st.activeIssues,
        predictions: st.predictions || [],
        lastAiInsight: st.lastAiInsight || '',
        lastAiInsightAt: st.lastAiInsightAt || 0,
        lastAiModel: st.lastAiModel || cfg.aiProvider || 'free_ai',
        dnsResults: st.dnsResults || [],
        dnsHighSince: st.dnsHighSince || 0,
        activeCall: st.activeCall || null,
        unackedCount,
      },
      logs,
      chats: DB.listNocChats(targetRid, 60),
    };
  }

  function start() {
    setTimeout(() => {
      runPatrolAll();
      // Create initial welcome log if noc_logs is empty
      const existing = DB.listNocLogs(0, 1);
      if (!existing.length) {
        const cfg = DB.getNocSettings();
        DB.addNocLog({
          router_id: 0,
          level: 'info',
          category: 'patrol',
          title: `${cfg.name} Mulai Bertugas Memonitor Jaringan`,
          detail: `Karyawan Virtual NOC telah aktif dan melakukan patroli otomatis setiap ${cfg.patrolSec} detik di seluruh router MikroTik Anda.`,
          action: `Gunakan fitur Chat Asisten NOC atau pantau log insiden di halaman ini.`,
          ack: 1,
        });
      }
    }, 3500);

    patrolTimer = setInterval(() => {
      runPatrolAll();
    }, 15000);
    patrolTimer.unref?.();

    shiftTimer = setInterval(() => {
      checkScheduledShiftReports();
    }, 30000);
    shiftTimer.unref?.();

    tgPollTimer = setInterval(() => {
      pollTelegramCommands();
    }, 6000);
    tgPollTimer.unref?.();
  }

  return {
    start,
    runPatrolAll,
    patrolCollector,
    onPppoeBatchChange,
    generateShiftReport,
    generateAiDeepAnalysis,
    triggerAiPhoneCall,
    dismissAiPhoneCall,
    checkDnsLatencyForCollector,
    chat,
    getOverview,
    getRecentTelegramChats,
  };
}

module.exports = { createVirtualNoc };
