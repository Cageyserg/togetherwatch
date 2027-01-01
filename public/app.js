'use strict';

/* =====================================================================
 * TogetherWatch — клиент watch-party.
 * Vanilla JS + socket.io-client, без сборщиков.
 *
 * Протокол (зафиксирован серверной задачей t1):
 *   HTTP:
 *     POST /api/rooms            -> { roomId, joinUrl, hostToken }
 *     GET  /api/rooms/:id        -> состояние комнаты
 *     POST /api/rooms/:id/video  -> multipart (file + hostToken), прогресс через XHR
 *     GET  /v/:roomId            -> видео с поддержкой HTTP Range
 *   socket.io:
 *     -> 'room:join' {roomId, name, hostToken?} — hostToken передаёт только создатель
 *        комнаты (если известен): сервер назначает хоста с реальным socket.id
 *        только при совпадении токена. Зрители поле не передают.
 *     -> 'control:play' {positionMs, rate} | 'control:pause' {positionMs}
 *     -> 'control:seek' {positionMs} | 'control:rate' {rate}
 *     -> 'control:transfer' {participantId} | 'control:admin' {participantId, grant}
 *     -> 'sync:request'
 *     <- 'room:joined' {participantId, isHost, ...}
 *     <- 'room:state'  снапшот {state, positionMs, rate, serverTs, host, participants, ...}
 *     <- 'room:event'  {type:'join'|'leave'|'video:ready'|'control-transfer'|'queue:added'|'queue:removed', ...}
 *     <- 'chat:message' {id, name, text, ts} — сообщение чата комнаты
 *     <- 'control:denied'
 *
 * Модель прав: контролы play/pause/seek/rate — у хоста ИЛИ назначенных
 * им админов (S.admins из снапшота). Загрузка видео — только хост.
 *
 * СИНХРОНИЗАЦИЯ (авторитет — сервер, его часы в serverTs):
 *   pos = positionMs + (state==='playing' ? (Date.now() - serverTs) * rate : 0)
 *   Если |video.currentTime*1000 - pos| > 400 мс — переставляем video.currentTime.
 *   Снапшот применяется при подключении, на 'video:ready' и на эхо 'room:state'.
 *   Watchdog: каждые 5 секунд 'sync:request' + локальная коррация расхождения.
 * ===================================================================== */

// Все магические числа в одном месте (review-пункт C4): порог коррации,
// таймауты и лимиты. Именованные константы ниже читают из CONFIG.
const CONFIG = {
  syncToleranceMs: 400,       // порог коррации позиции видео, мс
  watchdogIntervalMs: 5000,   // период 'sync:request'
  controlThrottleMs: 180,     // троттлинг оптимистичных control-эмитов
  joinTimeoutMs: 9000,        // сколько ждём 'room:joined' в лобби
  autoConnectTimeoutMs: 8000, // сколько ждём ответ сервера при ?room=CODE
  overlayHideMs: 2500,        // автоскрытие оверлея плеера без движения мыши
  chatHistoryCap: 200,        // клиентский лимит истории чата (зеркалит сервер)
  toastMax: 4,                // максимум одновременных тостов
};

const SYNC_TOLERANCE_MS = CONFIG.syncToleranceMs;       // порог коррации позиции, мс
const WATCHDOG_INTERVAL_MS = CONFIG.watchdogIntervalMs; // период запроса синхронизации
// Полноэкранный режим: поддерживается ли браузером на уровне документа.
// iOS Safari: document.fullscreen недоступен — там fallback на video.webkitEnterFullscreen.
const FS_SUPPORTED = !!(document.documentElement.requestFullscreen ||
  document.documentElement.webkitRequestFullscreen ||
  document.documentElement.mozRequestFullScreen ||
  document.documentElement.msRequestFullscreen);

// ---------------------- Состояние ----------------------

const S = {
  roomId: null,
  hostToken: null,        // есть только у создателя комнаты (нужен для загрузки видео)
  name: '',
  participantId: null,
  isHost: false,
  admins: [], // participantId с правами управления (выдаёт хост через control:admin)
  host: null,             // {id, name} — текущий хост комнаты
  participants: [],       // [{id, name, isHost}]
  hasVideo: false,
  videoInfo: null,        // {name, size, mime}
  hasVideoSeen: false,    // hasVideo получен из сокет-снапшота (иначе — HTTP-фallback)
  hasVideoFetchTried: false, // фallback-загрузка уже выполнена (один раз)
  snap: null,             // последний снапшот {state, positionMs, rate, serverTs}
  socket: null,
  autoConnecting: false,  // идёт автоподключение по ?room=CODE (refresh страницы)
  watchdogTimer: null,
  durationSec: 0,         // реальная длительность видео из метаданных
  videoSrcSet: false,
  seeking: false,         // идёт перетаскивание бегунка: снапшоты не двигают плеер
  queue: [],              // [{filename, name, size, mime}] — видео после текущего
  chat: [],               // [{id, name, text, ts}] — сообщения чата комнаты
  stream: null,           // {kind, title, durationMs, proxyUrl, sourceUrl} — удалённый HLS-поток
  hls: null,              // Hls-инстанс текущего потока (null для загруженного файла)
  mediumKey: null,        // идентификатор текущего носителя: 'v:<файл>' | 's:<proxyUrl>' | null
};

// ---------------------- DOM ----------------------

const $ = (id) => document.getElementById(id);

const lobbyEl = $('lobby');
const roomEl = $('room');
const lobbyNameEl = $('lobby-name');
const joinCodeEl = $('join-code');
const lobbyErrorEl = $('lobby-error');
const lobbyNoteEl = $('lobby-note');
const btnCreate = $('btn-create');
const btnJoin = $('btn-join');

const roomCodeEl = $('room-code');
const connStatusEl = $('conn-status');
const uploadPanelEl = $('upload-panel');
const waitingVideoEl = $('waiting-video');
const playerPanelEl = $('player-panel');
const videoEl = $('video');
const playerWrapEl = $('player-wrap');
const playerOverlayEl = $('player-overlay');
const btnPlay = $('btn-play');
const timeLabelEl = $('time-label');
const seekBarEl = $('seek-bar');
const rateSelectEl = $('rate-select');
const btnMute = $('btn-mute');
const volumeSliderEl = $('volume-slider');
const seekWrapEl = $('seek-wrap');
const seekTooltipEl = $('seek-tooltip');
const hostLabelEl = $('host-label');
const videoFileEl = $('video-file');
const fileBtnEl = $('file-btn');
const bufferingEl = $('buffering');
const fileBtnTextEl = $('file-btn-text');
const fileChipEl = $('file-chip');
const btnFullscreenEl = $('btn-fullscreen');
const btnLeaveRoomEl = $('btn-leave-room');
const uploadProgressEl = $('upload-progress');
const uploadStatusEl = $('upload-status');
const uploadHintEl = $('upload-hint');
const participantListEl = $('participant-list');
const participantsCountEl = $('participants-count');
const roomErrorEl = $('room-error');
const queueCardEl = $('queue-card');
const queueListEl = $('queue-list');
const queueCountEl = $('queue-count');
const btnQueueSkipEl = $('btn-queue-skip');
const chatLogEl = $('chat-log');
const chatFormEl = $('chat-form');
const chatInputEl = $('chat-input');
const toastsEl = $('toasts');
const streamPanelEl = $('stream-panel');
const streamFormEl = $('stream-form');
const streamUrlEl = $('stream-url');
const streamEpisodeEl = $('stream-episode');
const streamDubbingEl = $('stream-dubbing');
const btnStreamSetEl = $('btn-stream-set');
const streamStatusEl = $('stream-status');

// --- Элементы новой разметки комнаты (room v2). Существующие ID не менялись. ---
const videoFormsEl = $('video-forms');
const btnAddVideoEl = $('btn-add-video');
const btnChangeVideoEl = $('btn-change-video');
const btnTheaterEl = $('btn-theater');
const btnBack10El = $('btn-back10');
const btnFwd10El = $('btn-fwd10');
const seekBufferEl = $('seek-buffer');
const videoTitleEl = $('video-title');
const bufferStatusEl = $('buffer-status');
const bufferStatusTextEl = $('buffer-status-text');
const pingValueEl = $('ping-value');
const headCountEl = $('head-count');
const queueAddFormEl = $('queue-add-form');
const queueAddUrlEl = $('queue-add-url');
const queueAddStatusEl = $('queue-add-status');

// ---------------------- Утилиты ----------------------

/** Человекочитаемый размер файла: «12.3 МБ», «820 КБ». */
function fmtSize(bytes) {
  const n = Number(bytes) || 0;
  if (n >= 1024 * 1024 * 1024) return `${(n / (1024 * 1024 * 1024)).toFixed(1)} ГБ`;
  if (n >= 1024 * 1024) return `${(n / (1024 * 1024)).toFixed(1)} МБ`;
  if (n >= 1024) return `${Math.round(n / 1024)} КБ`;
  return `${n} Б`;
}

/** Сброс зоны загрузки: input очищен, чип скрыт, подпись восстановлена. */
function resetFilePicker() {
  videoFileEl.value = '';
  fileChipEl.hidden = true;
  fileChipEl.textContent = '';
  fileBtnTextEl.textContent = 'Перетащите видео сюда или нажмите, чтобы выбрать';
}

function showLobbyError(msg) {
  lobbyErrorEl.textContent = msg;
  lobbyErrorEl.hidden = !msg;
}

function showRoomError(msg) {
  roomErrorEl.textContent = msg;
  roomErrorEl.hidden = !msg;
}

function fmtTime(sec) {
  if (!isFinite(sec) || sec < 0) sec = 0;
  const m = Math.floor(sec / 60);
  const s = Math.floor(sec % 60);
  return `${m}:${String(s).padStart(2, '0')}`;
}

function roomUrl() {
  return `${location.origin}${location.pathname}?room=${encodeURIComponent(S.roomId)}`;
}

async function copyLink() {
  const url = roomUrl();
  try {
    await navigator.clipboard.writeText(url);
  } catch {
    // Фallback для http/старых браузеров: временный textarea + execCommand
    const ta = document.createElement('textarea');
    ta.value = url;
    document.body.appendChild(ta);
    ta.select();
    document.execCommand('copy');
    ta.remove();
  }
  const btn = document.activeElement;
  if (btn && btn.tagName === 'BUTTON') {
    const old = btn.textContent;
    btn.textContent = 'Скопировано!';
    setTimeout(() => { btn.textContent = old; }, 1500);
  }
}

// ---------------------- Сессия: имя участника (sessionStorage) ----------------------
// Имя запоминается per-комнату + общий fallback на последнее, чтобы refresh
// страницы не выкидывал из комнаты: при ?room=CODE с известным именем клиент
// подключается автоматически, без показа лобби.

const LAST_NAME_KEY = 'tw_lastName';
const nameKey = (roomId) => `tw_name_${roomId}`;

function rememberName(roomId, name) {
  try {
    sessionStorage.setItem(LAST_NAME_KEY, name);
    if (roomId) sessionStorage.setItem(nameKey(roomId), name);
  } catch { /* приватный режим: sessionStorage недоступен */ }
}

function knownName(roomId) {
  try {
    return sessionStorage.getItem(nameKey(roomId)) || sessionStorage.getItem(LAST_NAME_KEY) || '';
  } catch { return ''; }
}

// =====================================================================
//  СИНХРОНИЗАЦИЯ
// =====================================================================

/**
 * Ожидаемая позиция (мс) из снапшота сервера.
 * Формула из протокола: pos = positionMs + (playing ? (now - serverTs) * rate : 0).
 * Дата берётся локальная: сервер и клиент на одной машине/сети, а расхождение
 * всё равно корригируется watchdog'ом (порог 400 мс).
 */
function expectedPositionMs(snap) {
  if (!snap) return 0;
  let pos = snap.positionMs || 0;
  if (snap.state === 'playing') {
    pos += (Date.now() - (snap.serverTs || Date.now())) * (snap.rate || 1);
  }
  return clampPosMs(pos);
}

/** Учитываем реальную длительность видео из метаданных (clamp позиции). */
function clampPosMs(posMs) {
  const durMs = S.durationSec > 0 ? S.durationSec * 1000 : Infinity;
  return Math.max(0, Math.min(posMs, durMs));
}

/**
 * Применить снапшот к плееру: корригировать позицию только если
 * расхождение больше SYNC_TOLERANCE_MS (иначе не дёргаем картинку).
 */
function applySnapshotToPlayer(snap) {
  if (!snap) return;
  S.snap = snap;

  const posMs = expectedPositionMs(snap);
  const curMs = videoEl.currentTime * 1000;
  const atEnd = S.durationSec > 0 && posMs >= S.durationSec * 1000 - 60;

  // Во время перетаскивания бегунка снапшоты не двигают плеер — иначе
  // watchdog/эхо «дёргает» картинку против воли пользователя.
  if (!S.seeking && Math.abs(curMs - posMs) > SYNC_TOLERANCE_MS) {
    videoEl.currentTime = posMs / 1000;
  }
  if (snap.state === 'playing') {
    // Не автозапускаем, если видео уже доиграло до конца.
    if (!atEnd && videoEl.paused) {
      videoEl.play().catch(() => {});
    }
  } else if (!videoEl.paused) {
    videoEl.pause();
  }
  // rate применяем только при изменении — повторная установка не дёргает плеер.
  const rate = snap.rate || 1;
  if (videoEl.playbackRate !== rate) videoEl.playbackRate = rate;
  if (parseFloat(rateSelectEl.value) !== rate) {
    rateSelectEl.value = String(rate);
  }
  updatePlayIcon();
}

/**
 * Действие с правами (хост/админ): применить локально сразу (optimistic)
 * + отправить на сервер с троттлингом. Быстрые повторные действия того же
 * типа не спаммят сокет: последнее значение уходит через CONTROL_THROTTLE_MS
 * (trailing), оптимистичный UI при этом мгновенный. Серверный 'room:state' —
 * источник истины и уточняет позицию.
 */
const CONTROL_THROTTLE_MS = CONFIG.controlThrottleMs;
const controlTimers = new Map();

function hostAction(event, payload, optimisticSnap) {
  if (!canControl() || !S.socket) return;
  applySnapshotToPlayer(optimisticSnap);
  const sock = S.socket;
  if (controlTimers.has(event)) clearTimeout(controlTimers.get(event));
  controlTimers.set(event, setTimeout(() => {
    controlTimers.delete(event);
    if (S.socket === sock) sock.emit(event, payload);
  }, CONTROL_THROTTLE_MS));
}

/** Сбросить отложенные control-события (выход из комнаты / not-found). */
function flushControlTimers() {
  controlTimers.forEach((t) => clearTimeout(t));
  controlTimers.clear();
}

function hostPlay() {
  const positionMs = Math.round(videoEl.currentTime * 1000);
  const rate = parseFloat(rateSelectEl.value) || 1;
  hostAction('control:play', { positionMs, rate },
    { state: 'playing', positionMs, rate, serverTs: Date.now() });
}

function hostPause() {
  const positionMs = Math.round(videoEl.currentTime * 1000);
  hostAction('control:pause', { positionMs },
    { state: 'paused', positionMs, rate: parseFloat(rateSelectEl.value) || 1, serverTs: Date.now() });
}

function hostSeek(positionMs) {
  const playing = !videoEl.ended && (S.snap ? S.snap.state === 'playing' : !videoEl.paused);
  hostAction('control:seek', { positionMs },
    { state: playing ? 'playing' : 'paused', positionMs, rate: parseFloat(rateSelectEl.value) || 1, serverTs: Date.now() });
}

function hostRate(rate) {
  const positionMs = Math.round(videoEl.currentTime * 1000);
  const playing = S.snap ? S.snap.state === 'playing' : !videoEl.paused;
  hostAction('control:rate', { rate },
    { state: playing ? 'playing' : 'paused', positionMs, rate, serverTs: Date.now() });
}

/** Снапшот из комнаты: обновить данные + контролы + применить к плееру. */
function onSnapshot(snap) {
  if (!snap) return;

  if (typeof snap.state === 'string') {
    applySnapshotToPlayer(snap);
  }
  if (snap.host) {
    S.host = snap.host;
    // Хост-логика: контролы активны только если participantId совпадает с host.id
    S.isHost = !!(S.participantId && snap.host.id === S.participantId);
  }
  if (Array.isArray(snap.participants)) {
    S.participants = snap.participants;
  }
  if (Array.isArray(snap.admins)) {
    S.admins = snap.admins;
  }
  if (Array.isArray(snap.queue)) { S.queue = snap.queue; renderQueue(); }
  if (Array.isArray(snap.chat)) { S.chat = snap.chat; renderChat(); }
  if (typeof snap.hasVideo === 'boolean') {
    S.hasVideoSeen = true;
    setHasVideo(snap.hasVideo, snap.video || null, snap.stream || null);
  } else if (!S.hasVideoFetchTried) {
    // Снапшот без hasVideo (старый сервер): один раз догружаем состояние по HTTP.
    S.hasVideoFetchTried = true;
    fetchRoomState();
  }
  renderHostLabel();
  renderControls();
  renderParticipants();
}

/** Watchdog: каждые 5 сек запрашиваем состояние у сервера и коррируем расхождение. */
function startWatchdog() {
  stopWatchdog();
  S.watchdogTimer = setInterval(() => {
    if (!S.socket || !S.socket.connected) return;
    S.socket.emit('sync:request');            // сервер ответит 'room:state'
    if (S.snap) applySnapshotToPlayer(S.snap); // локальная коррация > 400 мс
  }, WATCHDOG_INTERVAL_MS);
}

function stopWatchdog() {
  if (S.watchdogTimer) { clearInterval(S.watchdogTimer); S.watchdogTimer = null; }
}

// =====================================================================
//  МОДЕЛЬ ПРАВ (рендер контролов и списка участников)
// =====================================================================

/** Права на управление воспроизведением: хост или назначенный админ. */
function canControl() {
  return !!(S.isHost || (S.participantId && S.admins.includes(S.participantId)));
}

/**
 * Контролы плеера активны у хоста и у назначенных им админов (canControl()).
 * У остальных контролы disabled + подпись 'Управление только у хоста/админов'.
 */
function renderControls() {
  const can = canControl();
  btnPlay.disabled = !can;
  seekBarEl.disabled = !can;
  rateSelectEl.disabled = !can;
  btnPlay.title = can ? 'Воспроизвести/пауза (Space)' : 'Управление только у хоста/админов';
  seekBarEl.title = can ? 'Перемотка (←/→ ±5 с, ↑/↓ ±10 с)' : 'Управление только у хоста/админов';
  rateSelectEl.title = can ? 'Скорость воспроизведения' : 'Управление только у хоста/админов';
  // Панель «видео по ссылке» — хосту и админам (сервер controlGuard те же роли).
  streamPanelEl.hidden = !can;
  btnStreamSetEl.disabled = !can;
  // Room v2: быстрые ±10 с видны всем, но активны только управляющим.
  btnBack10El.disabled = !can;
  btnFwd10El.disabled = !can;
  btnBack10El.title = can ? 'Перемотать на 10 с назад' : 'Управление только у хоста/админов';
  btnFwd10El.title = can ? 'Перемотать на 10 вперёд' : 'Управление только у хоста/админов';
  // Кнопки header «＋ Видео» / «Сменить видео» — только когда видео играет.
  const playingNow = !!(S.hasVideo || (S.stream && S.stream.proxyUrl));
  const canSource = can && playingNow;
  btnAddVideoEl.hidden = !canSource;
  btnChangeVideoEl.hidden = !canSource;
  // Быстрое добавление ссылки во вкладке «Очередь» — управляющим.
  queueAddFormEl.hidden = !can;
  if (!can) {
    queueAddStatusEl.hidden = true;
    queueAddStatusEl.textContent = '';
  }
}

function renderHostLabel() {
  if (!S.hasVideo) { hostLabelEl.textContent = ''; return; }
  if (S.isHost) {
    hostLabelEl.textContent = 'Вы управляете воспроизведением (вы — хост).';
  } else if (canControl()) {
    hostLabelEl.textContent = 'Вы управляете воспроизведением (вы — админ).';
  } else if (S.host && S.host.name) {
    hostLabelEl.textContent = `Управляет: ${S.host.name}`;
  } else {
    hostLabelEl.textContent = 'Управление не назначено.';
  }
}

// C2: подпись состояния списка участников — перерисовываем только при изменении,
// иначе каждый снапшот ломает hover/focus внутри списка (review-пункт C2).
let lastParticipantsSig = null;
function participantsSignature() {
  return JSON.stringify({
    ps: S.participants.map((p) => [p.id, p.name]),
    host: S.host && S.host.id,
    me: S.participantId,
    admins: S.admins,
  });
}

function renderParticipants() {
  const sig = participantsSignature();
  if (sig === lastParticipantsSig) return;
  lastParticipantsSig = sig;
  participantListEl.innerHTML = '';
  participantsCountEl.textContent = S.participants.length ? `(${S.participants.length})` : '';
  // Счётчик «сейчас смотрят» в header комнаты.
  headCountEl.textContent = String(S.participants.length);

  for (const p of S.participants) {
    const li = document.createElement('li');

    // Аватарка-инициал: первая буква имени в градиентном круге (оттенок — от имени).
    const pName = p.name || 'Без имени';
    const avatar = document.createElement('span');
    avatar.className = 'avatar';
    let h = 0;
    for (const ch of pName) h = (h * 31 + ch.codePointAt(0)) % 360;
    avatar.style.background = `linear-gradient(135deg, hsl(${h} 75% 55%), hsl(${(h + 45) % 360} 75% 42%))`;
    avatar.textContent = pName.charAt(0).toUpperCase();
    li.appendChild(avatar);

    const name = document.createElement('span');
    name.className = 'p-name';
    name.textContent = pName;
    li.appendChild(name);

    if (p.isHost || (S.host && p.id === S.host.id)) {
      const badge = document.createElement('span');
      badge.className = 'badge host';
      badge.textContent = 'хост';
      li.appendChild(badge);
    } else if (S.admins.includes(p.id)) {
      const badge = document.createElement('span');
      badge.className = 'badge admin';
      badge.textContent = 'админ';
      li.appendChild(badge);
    }
    if (p.id === S.participantId) {
      const you = document.createElement('span');
      you.className = 'badge you';
      you.textContent = 'вы';
      li.appendChild(you);
    }

    // Управление правами вид только текущему хосту — возле других участников.
    if (S.isHost && p.id !== S.participantId) {
      // Выдача/снятие прав админа: control:admin {participantId, grant} — принимает только хост.
      const isAdmin = S.admins.includes(p.id);
      const adminBtn = document.createElement('button');
      adminBtn.className = 'admin-btn';
      adminBtn.textContent = isAdmin ? 'Снять админа' : 'Сделать админом';
      adminBtn.addEventListener('click', () => {
        S.socket.emit('control:admin', { participantId: p.id, grant: !isAdmin });
      });
      li.appendChild(adminBtn);

      const btn = document.createElement('button');
      btn.className = 'transfer-btn';
      btn.textContent = 'Передать управление';
      btn.addEventListener('click', () => {
        // control:transfer — только от текущего хоста; сервер примет, если participantId верный
        S.socket.emit('control:transfer', { participantId: p.id });
      });
      li.appendChild(btn);
    }

    participantListEl.appendChild(li);
  }
}

// =====================================================================
//  ОЧЕРЕДЬ ВИДЕО И ЧАТ КОМНАТЫ
// =====================================================================

/** Очередью управляют хост и админы (решение пользователя, m00046). */
function canManageQueue() {
  return S.isHost || S.admins.includes(S.participantId);
}

// C2: подпись очереди — аналогично участникам, перерисовка только при изменении.
let lastQueueSig = null;
function queueSignature() {
  return JSON.stringify({
    q: S.queue.map((it) => [it.filename, it.name, it.size]),
    manage: canManageQueue(),
  });
}

function renderQueue() {
  const sig = queueSignature();
  if (sig === lastQueueSig) return;
  lastQueueSig = sig;
  queueCountEl.textContent = S.queue.length ? `(${S.queue.length})` : '';
  // Карточка очереди видна хосту/админу ВСЕГДА (иначе непонятно, куда встают новые
  // видео), и всем — как только в очереди что-то есть.
  queueCardEl.hidden = S.queue.length === 0 && !canManageQueue();
  queueListEl.innerHTML = '';
  // Кнопку «Пропустить» показываем только управляющим И когда очередь не пуста
  // (review-пункт V4: раньше она висела пустой кнопкой без единого ролика).
  btnQueueSkipEl.hidden = !canManageQueue() || S.queue.length === 0;
  if (S.queue.length === 0) {
    const empty = document.createElement('li');
    empty.className = 'queue-empty muted';
    empty.textContent = 'Очередь пуста. Загрузите видео — оно встанет сюда в алфавитном порядке.';
    queueListEl.appendChild(empty);
  }
  for (const item of S.queue) {
    const li = document.createElement('li');
    li.className = 'queue-item';

    const name = document.createElement('span');
    name.className = 'q-name';
    name.textContent = item.name || item.filename || 'Видео';
    name.title = name.textContent;
    li.appendChild(name);

    const meta = document.createElement('span');
    meta.className = 'q-meta muted';
    meta.textContent = item.size ? fmtSize(item.size) : '';
    li.appendChild(meta);

    if (canManageQueue()) {
      const del = document.createElement('button');
      del.className = 'q-del';
      del.textContent = '✕';
      del.title = 'Убрать из очереди';
      del.setAttribute('aria-label', `Убрать «${name.textContent}» из очереди`);
      del.addEventListener('click', () => {
        if (S.socket) S.socket.emit('control:queue-remove', { filename: item.filename });
      });
      li.appendChild(del);
    }
    queueListEl.appendChild(li);
  }
}

btnQueueSkipEl.addEventListener('click', () => {
  if (S.socket) S.socket.emit('control:skip');
});

// ---------------------- Очередь: быстрое добавление ссылки (вкладка «Очередь») ----------------------

queueAddFormEl.addEventListener('submit', (e) => {
  e.preventDefault();
  const url = queueAddUrlEl.value.trim();
  if (!url || !queueAddStatusEl) return;
  if (!canManageQueue()) {
    queueAddStatusEl.textContent = 'Добавлять в очередь может только хост.';
    return;
  }
  // Серверного API «в очередь» нет — ссылка уходит как control:stream:set
  // (хост сразу включает её). Честная подпись формы: «Включить сразу».
  if (S.socket) S.socket.emit('control:stream:set', { url });
  queueAddStatusEl.textContent = 'Добавлено — включается…';
  queueAddUrlEl.value = '';
});

// ---------------------- Перемотка ±10с, режим кинотеатра, формы под кнопкой header ----------------------

btnBack10El.addEventListener('click', () => {
  if (!canControl() || !S.durationSec) return;
  hostSeek(Math.max(0, (videoEl.currentTime - 10) * 1000));
});
btnFwd10El.addEventListener('click', () => {
  if (!canControl() || !S.durationSec) return;
  hostSeek(Math.min(S.durationSec * 1000, (videoEl.currentTime + 10) * 1000));
});

btnTheaterEl.addEventListener('click', () => {
  const on = document.body.classList.toggle('theater');
  btnTheaterEl.setAttribute('aria-pressed', String(on));
});

function toggleVideoForms(forceOpen) {
  if (!videoFormsEl) return;
  const collapsed = videoFormsEl.classList.contains('collapsed');
  const open = forceOpen !== undefined ? forceOpen : collapsed;
  videoFormsEl.classList.toggle('collapsed', !open);
  // Открытая форма — фокус на поле ссылки, чтобы сразу можно было вставить URL.
  if (open) streamUrlEl.focus();
}

btnAddVideoEl.addEventListener('click', () => toggleVideoForms());
btnChangeVideoEl.addEventListener('click', () => toggleVideoForms());

// ---------------------- Вкладки сайдбара: Чат / Очередь / Участники ----------------------

const roomTabEls = Array.from(document.querySelectorAll('.room-side .tabs .tab'));
const sidePanelEls = Array.from(document.querySelectorAll('.room-side .side-panel'));

roomTabEls.forEach(tab => {
  tab.addEventListener('click', () => {
    const panelId = tab.getAttribute('data-panel');
    roomTabEls.forEach(t => {
      const active = t === tab;
      t.classList.toggle('active', active);
      t.setAttribute('aria-selected', String(active));
    });
    sidePanelEls.forEach(p => { p.hidden = p.id !== panelId; });
  });
});

// ---------------------- Пинг-метрика (RTT в шапке комнаты) ----------------------
// Аддитивный клиентский ping/pong: сервер отвечает socket.emit('client:pong', sentAt).
// Никакой существующей логике не мешает — отдельная пара событий.

let pingTimer = null;

function startPingMeter(socket) {
  stopPingMeter();
  const onPong = (sentAt) => {
    if (typeof sentAt !== 'number' || !pingValueEl) return;
    const rtt = Math.max(0, Math.round(Date.now() - sentAt));
    pingValueEl.textContent = `${rtt} мс`;
    pingValueEl.hidden = false;
  };
  socket.on('client:pong', onPong);
  pingTimer = setInterval(() => {
    if (socket && socket.connected) socket.emit('client:ping', Date.now());
  }, 5000);
  S.pingOff = () => socket.off('client:pong', onPong);
}

function stopPingMeter() {
  if (pingTimer) { clearInterval(pingTimer); pingTimer = null; }
  if (S.pingOff) { S.pingOff(); S.pingOff = null; }
  if (pingValueEl) pingValueEl.hidden = true;
}

// ---------------------- Чат ----------------------

function fmtChatTime(ts) {
  const d = new Date(ts);
  return isNaN(d.getTime()) ? '' : d.toLocaleTimeString('ru-RU', { hour: '2-digit', minute: '2-digit' });
}

function appendChatMessage(msg) {
  const div = document.createElement('div');
  div.className = 'chat-msg';
  // Свое сообщение помечаем по participantId, а не по имени: имена могут
  // совпадать у разных участников (review-пункт C3). Сервер кладёт from: p.id.
  if (msg.from && msg.from === S.participantId) div.classList.add('me');

  const head = document.createElement('div');
  head.className = 'c-head';
  const nm = document.createElement('span');
  nm.className = 'c-name';
  nm.textContent = msg.name || 'Гость';
  head.appendChild(nm);
  const tm = document.createElement('span');
  tm.className = 'c-time muted';
  tm.textContent = fmtChatTime(msg.ts);
  head.appendChild(tm);
  div.appendChild(head);

  const body = document.createElement('div');
  body.className = 'c-text';
  body.textContent = msg.text;
  div.appendChild(body);

  // Автоскролл вниз, только если пользователь не подскроллил лог вверх.
  const nearBottom = chatLogEl.scrollHeight - chatLogEl.scrollTop - chatLogEl.clientHeight < 80;
  chatLogEl.appendChild(div);
  if (nearBottom) chatLogEl.scrollTop = chatLogEl.scrollHeight;
}

function renderChat() {
  chatLogEl.innerHTML = '';
  for (const msg of S.chat) appendChatMessage(msg);
  chatLogEl.scrollTop = chatLogEl.scrollHeight;
}

/** Системная плашка в ленте чата (вход/выход/пауза/видео). Локальная — на сервер не пишется. */
function sysNote(text) {
  if (!chatLogEl || !text) return;
  const div = document.createElement('div');
  div.className = 'sys-note';
  div.textContent = text;
  const nearBottom = chatLogEl.scrollHeight - chatLogEl.scrollTop - chatLogEl.clientHeight < 80;
  chatLogEl.appendChild(div);
  if (nearBottom) chatLogEl.scrollTop = chatLogEl.scrollHeight;
}

chatFormEl.addEventListener('submit', (e) => {
  e.preventDefault();
  const text = (chatInputEl.value || '').trim();
  if (!text || !S.socket) return;
  S.socket.emit('chat:message', { text });
  chatInputEl.value = '';
});

// ---------------------- Тосты (заход/уход участников) ----------------------

function showToast(text, kind) {
  if (!toastsEl) return;
  const t = document.createElement('div');
  t.className = 'toast' + (kind ? ` ${kind}` : '');
  t.textContent = text;
  toastsEl.appendChild(t);
  while (toastsEl.children.length > CONFIG.toastMax) toastsEl.removeChild(toastsEl.firstChild);
  setTimeout(() => {
    t.classList.add('leaving');
    setTimeout(() => t.remove(), 400);
  }, 4000);
}

// =====================================================================
//  ВИДЕО: загрузка и переключение панелей
// =====================================================================

function setHasVideo(hasVideo, videoInfo, stream) {
  S.hasVideo = hasVideo;
  if (videoInfo) S.videoInfo = videoInfo;

  // Панель загрузки видна хосту ВСЕГДА: пока видео нет — грузит первое,
  // когда видео уже играет — каждое следующее становится очередью.
  uploadPanelEl.hidden = !S.hostToken;
  const hasStream = !!(stream && stream.proxyUrl);
  waitingVideoEl.hidden = !(hasVideo === false && !hasStream && !S.hostToken);
  if (uploadHintEl) {
    uploadHintEl.textContent = (hasVideo || hasStream)
      ? 'Новое видео встанет в очередь и включится автоматически.'
      : 'Видео в комнате ещё нет. Загрузить его может только создатель комнаты.';
  }
  playerPanelEl.hidden = !(hasVideo || hasStream);

  // Room v2: формы сворачиваются в раскрывающуюся панель под кнопкой header,
  // пока видео уже играет; название видео — под плеером.
  const playingNow = !!(hasVideo || hasStream);
  if (videoFormsEl) videoFormsEl.classList.toggle('collapsed', playingNow);
  const canSource = canControl() && playingNow;
  if (btnAddVideoEl) btnAddVideoEl.hidden = !canSource;
  if (btnChangeVideoEl) btnChangeVideoEl.hidden = !canSource;
  if (videoTitleEl) {
    const t = hasStream
      ? ((stream && stream.title) || '')
      : ((videoInfo && (videoInfo.name || videoInfo.filename)) || '');
    videoTitleEl.textContent = t;
    videoTitleEl.hidden = !t;
  }

  // Переключение носителя (файл ↔ удалённый поток): меняем источник video
  // только когда media по сути сменилась — повторные снапшоты не перезапускают.

  const key = hasStream
    ? `s:${stream.proxyUrl}`
    : hasVideo ? `v:${(videoInfo && videoInfo.filename) || S.roomId || ''}` : null;
  if (key !== S.mediumKey) {
    S.mediumKey = key;
    stopHlsStream();
    S.stream = null;
    if (hasStream) {
      startHlsStream(stream);
      showOverlayTemporarily();
    } else if (hasVideo) {
      // Раздача видео через HTTP Range на /v/:roomId
      videoEl.src = `/v/${encodeURIComponent(S.roomId)}`;
      S.videoSrcSet = true;
      videoEl.load();
      // Оверлей с контролами показываем один раз — когда видео впервые появляется.
      // НЕ на каждом снапшоте: watchdog шлёт room:state каждые несколько секунд, и
      // из-за этого контролы/курсор сами выскакивали во время просмотра (баг m00926).
      showOverlayTemporarily();
    } else {
      videoEl.removeAttribute('src');
      videoEl.load();
      S.videoSrcSet = false;
    }
  }
  renderStreamStatus(hasStream ? stream : null);
  renderHostLabel();
}

/** Dual YouTube stream: InnerTube отдаёт video-only и audio-only URL отдельно —
 *  скрытый <audio>-элемент синхронизируется с <video> (play/pause/seek/volume
 *  + коррекция дрейфа по timeupdate). */
function stopDualAudio() {
  const d = S.dual;
  if (!d) return;
  for (const [el, type, fn] of d.handlers) el.removeEventListener(type, fn);
  try { d.audio.pause(); } catch { /* элемент уже мёртв */ }
  d.audio.removeAttribute('src');
  try { d.audio.load(); } catch { /* noop */ }
  S.dual = null;
}

function startDualAudio(stream) {
  stopDualAudio();
  const audio = document.createElement('audio');
  audio.src = stream.audioProxyUrl;
  audio.preload = 'auto';
  const handlers = [];
  const on = (el, type, fn) => { el.addEventListener(type, fn); handlers.push([el, type, fn]); };
  on(videoEl, 'play', () => { audio.play().catch(() => {}); });
  on(videoEl, 'pause', () => audio.pause());
  on(videoEl, 'seeking', () => { try { audio.currentTime = videoEl.currentTime; } catch { /* noop */ } });
  on(videoEl, 'ratechange', () => { audio.playbackRate = videoEl.playbackRate; });
  on(videoEl, 'volumechange', () => { audio.volume = videoEl.volume; audio.muted = videoEl.muted; });
  on(videoEl, 'timeupdate', () => {
    const drift = audio.currentTime - videoEl.currentTime;
    if (Math.abs(drift) > 0.5) { try { audio.currentTime = videoEl.currentTime; } catch { /* noop */ } }
  });
  S.dual = { audio, handlers };
}

/** Подключить удалённый поток (YouTube/yummyani через серверный прокси /api/hls). */
function startHlsStream(stream) {
  S.stream = stream;
  S.videoSrcSet = false;
  // Старый src (файл/предыдущий поток) снимаем, чтобы MSE не спорил с ним.
  videoEl.removeAttribute('src');
  stopDualAudio();
  const isMp4 = stream.format === 'mp4' || /\.mp4(?:$|\?)/.test(stream.proxyUrl || '');
  if (stream.format === 'dual' && stream.videoProxyUrl && stream.audioProxyUrl) {
    // YouTube dual: видео через <video>, звук через синхронизированный <audio>.
    videoEl.src = stream.videoProxyUrl;
    startDualAudio(stream);
  } else if (isMp4) {
    // Прямой MP4 через same-origin прокси (Piped fallback): нативный <video>.
    videoEl.src = stream.proxyUrl;
  } else if (window.Hls && Hls.isSupported()) {
    const hls = new Hls({ lowLatencyMode: false, enableWorker: true });
    hls.on(Hls.Events.ERROR, (_evt, data) => {
      if (data && data.fatal) {
        showRoomError('Ошибка воспроизведения потока. Хост может попробовать включить снова.');
      }
    });
    hls.loadSource(stream.proxyUrl);
    hls.attachMedia(videoEl);
    S.hls = hls;
  } else if (videoEl.canPlayType('application/vnd.apple.mpegurl')) {
    // Safari без MSE-поддержки hls.js — нативный HLS; прокси same-origin, CSP позволяет.
    videoEl.src = stream.proxyUrl;
  } else {
    showRoomError('Браузер не поддерживает потоковое видео (HLS).');
  }
  // Длительность из мета сервера (0 = неизвестна, пока не придут метаданные).
  S.durationSec = stream.durationMs > 0 ? stream.durationMs / 1000 : 0;
}

/** Остановить текущий HLS-поток (при смене носителя или выходе из комнаты). */
function stopHlsStream() {
  if (S.hls) {
    try { S.hls.destroy(); } catch { /* инстанс уже мёртв */ }
    S.hls = null;
  }
  stopDualAudio();
  S.stream = null;
  S.durationSec = 0;
}

/** Загрузка видео создателем комнаты: POST /api/rooms/:id/video (file + hostToken), прогресс через XHR.
 *  onDone — успех (очередь файлов пойдёт дальше), onFail — ошибка (очередь прерывается). */
function uploadVideo(file, onDone, onFail) {
  const fd = new FormData();
  fd.append('file', file);
  fd.append('hostToken', S.hostToken);

  uploadProgressEl.hidden = false;
  uploadProgressEl.value = 0;
  uploadStatusEl.textContent = 'Загрузка…';

  const xhr = new XMLHttpRequest();
  xhr.open('POST', `/api/rooms/${encodeURIComponent(S.roomId)}/video`);

  xhr.upload.onprogress = (e) => {
    if (e.lengthComputable) {
      uploadProgressEl.value = Math.round((e.loaded / e.total) * 100);
      uploadStatusEl.textContent = `Загрузка… ${uploadProgressEl.value}%`;
    }
  };
  xhr.onload = () => {
    if (xhr.status >= 200 && xhr.status < 300) {
      let queued = false;
      try { queued = !!(JSON.parse(xhr.responseText) || {}).queued; } catch {}
      uploadStatusEl.textContent = queued ? 'Видео добавлено в очередь!' : 'Видео загружено!';
      if (onDone) { onDone(); return; } // мультизагрузка: следующий файл запустит uploadFiles
      resetFilePicker();
      // Сервер разошлёт 'video:ready' всем; применём снапшот локально на всякий случай.
      S.socket && S.socket.emit('sync:request');
    } else {
      let msg = `Ошибка загрузки (HTTP ${xhr.status})`;
      try { msg = (JSON.parse(xhr.responseText).error) || msg; } catch {}
      uploadStatusEl.textContent = msg;
      showRoomError(msg);
      if (onFail) onFail();
    }
  };
  xhr.onerror = () => {
    uploadStatusEl.textContent = 'Сетевая ошибка при загрузке.';
    showRoomError('Сетевая ошибка при загрузке видео.');
    if (onFail) onFail();
  };
  xhr.send(fd);
}

// =====================================================================
//  SOCKET.IO: подключение и события
// =====================================================================

// t14: страховка от stuck-состояния лобби. Если 'room:joined' не пришёл за
// JOIN_TIMEOUT_MS (сокет не-connectился, сервер молчит), возвращаемся в лобби
// с понятной ошибкой и разблокированными кнопками — повторить попытку можно.
const JOIN_TIMEOUT_MS = CONFIG.joinTimeoutMs;
let joinWatchdogTimer = null;

function stopJoinWatchdog() {
  if (joinWatchdogTimer) { clearTimeout(joinWatchdogTimer); joinWatchdogTimer = null; }
}

function startJoinWatchdog() {
  stopJoinWatchdog();
  joinWatchdogTimer = setTimeout(() => {
    joinWatchdogTimer = null;
    if (S.participantId) return; // уже внутри — не мешаем
    failJoinAttempt('Не удалось подключиться к комнате. Проверьте соединение и попробуйте ещё раз.');
  }, JOIN_TIMEOUT_MS);
}

/** Прервать попытку входа: сокет закрываем, лобби видно, кнопки разблокированы. */
function failJoinAttempt(msg) {
  stopJoinWatchdog();
  stopWatchdog();
  flushControlTimers();
  if (S.socket) { S.socket.disconnect(); S.socket = null; }
  S.autoConnecting = false;
  connStatusEl.textContent = '';
  connStatusEl.className = 'muted';
  if (S.roomId) joinCodeEl.value = S.roomId;
  // Убираем ?room= из URL, чтобы refresh не пытался войти заново.
  history.replaceState(null, '', location.pathname);
  roomEl.hidden = true;
  lobbyEl.hidden = false;
  btnCreate.disabled = false;
  btnJoin.disabled = false;
  showLobbyError(msg);
}

function connectSocket(roomId, name) {
  S.roomId = roomId;
  S.name = name;

  const socket = io();
  S.socket = socket;
  startJoinWatchdog(); // t14: без room:joined за JOIN_TIMEOUT_MS — ошибка+разблокировка

  socket.on('connect', () => {
    connStatusEl.textContent = 'Подключено';
    connStatusEl.className = 'online';
    // RTT-индикатор в шапке: измерение задержки через клиентский ping/pong.
    startPingMeter(socket);
    // (Пере)подключаемся к комнате — сервер привяжет нового participantId к socket.id.
    // Хост-логика: если hostToken известен (создатель комнаты, в т.ч. после
    // перезагрузки страницы — токен восстанавливается из sessionStorage),
    // передаём его при join: сервер назначает хоста с реальным socket.id
    // только при совпадении токена. Зрители без токена поле не передают.
    const joinPayload = { roomId, name };
    const token = S.hostToken || sessionStorage.getItem(`tw_hostToken_${roomId}`);
    if (token) joinPayload.hostToken = token;
    socket.emit('room:join', joinPayload);
  });

  // t14: ошибка соединения ДО входа в комнату — сразу ошибка+разблокировка кнопок,
  // не ждём таймаут. Внутри комнаты (participantId задан) сокет.io сам
  // переподключается — сюда не заходим.
  socket.on('connect_error', () => {
    if (!S.participantId && roomEl.hidden) {
      failJoinAttempt('Не удалось подключиться к комнате. Проверьте соединение и попробуйте ещё раз.');
    }
  });

  socket.on('disconnect', () => {
    if (!S.socket) return; // отключились намеренно (например, ошибка входа) — статус уже сброшен
    connStatusEl.textContent = 'Переподключение…';
    connStatusEl.className = 'reconnecting';
    stopPingMeter();
  });

  // 'room:joined' возвращает participantId и isHost (а также начальный снапшот)
  socket.on('room:joined', (data) => {
    S.autoConnecting = false;
    stopJoinWatchdog();
    S.participantId = data.participantId;
    S.isHost = !!data.isHost;
    if (data.host) S.host = data.host;
    if (Array.isArray(data.participants)) S.participants = data.participants;
    if (Array.isArray(data.admins)) S.admins = data.admins;
    if (Array.isArray(data.queue)) { S.queue = data.queue; renderQueue(); }
    if (Array.isArray(data.chat)) { S.chat = data.chat; renderChat(); }
    // Начальный снапшот из room:joined применяем сразу — контролы
    // активируются по isHost/админам, плеер встаёт на позицию сервера.
    if (typeof data.state === 'string') applySnapshotToPlayer(data);

    showRoomScreen();
    // Снапшот с позицией придёт и в 'room:state' — запрашиваем дополнительно,
    // чтобы поздний подключившийся попал на ту же позицию.
    socket.emit('sync:request');
    fetchRoomState(); // HTTP-фallback для hasVideo/участников
  });

  // Эхо состояния: применяется ВСЕГДА (и после чужих control-действий, и по sync:request)
  socket.on('room:state', (snap) => onSnapshot(snap));

  // Ошибки включения потока приходят отдельным событием (см. control:stream:set
  // на сервере) — не room:event, поэтому слушаем напрямую.
  socket.on('stream:error', (ev) => {
    streamStatusEl.textContent = '';
    showRoomError((ev && ev.message) || 'Не удалось включить видео по ссылке.');
    if (S.socket) S.socket.emit('sync:request');
  });

  // Чат: сервер — источник истины, своё сообщение вернётся эхом.
  socket.on('chat:message', (msg) => {
    if (!msg || typeof msg.text !== 'string') return;
    S.chat.push(msg);
    if (S.chat.length > CONFIG.chatHistoryCap) S.chat.splice(0, S.chat.length - CONFIG.chatHistoryCap);
    appendChatMessage(msg);
  });

  socket.on('room:event', (ev) => {
    if (!ev || !ev.type) return;
    switch (ev.type) {
      case 'join':
        if (ev.participant && !S.participants.some(p => p.id === ev.participant.id)) {
          S.participants.push(ev.participant);
          renderParticipants();
          showToast(`Новый участник: ${ev.participant.name || 'Гость'}`, 'join');
          sysNote(`${ev.participant.name || 'Гость'} присоединился к комнате`);
        }
        break;
      case 'leave': {
        // Ушедший исчезает из списка и из админов (сервер тоже чистит admins).
        const goneId = ev.participantId || (ev.participant && ev.participant.id);
        S.participants = S.participants.filter(p => p.id !== goneId);
        S.admins = S.admins.filter(id => id !== goneId);
        renderParticipants();
        const goneName = (ev.participant && ev.participant.name) || 'Гость';
        showToast(`Участник вышел: ${goneName}`, 'leave');
        sysNote(`${goneName} покинул комнату`);
        break;
      }
      case 'video:ready':
        // Видео загрузили все — начинаем синхронно: применяем свежий снапшот.
        setHasVideo(true, ev.video || null, ev.stream || null);
        if (ev.skipped) showToast('Сейчас играет следующее видео из очереди', 'info');
        sysNote(ev.skipped ? 'Хост пропустил очередь — включено следующее видео' : 'Включено новое видео');
        socket.emit('sync:request');
        break;
      case 'stream:ready':
        // Хост включил удалённый поток (YouTube/yummyani): сервер разрешил ссылку
        // и проксирует HLS через /api/hls. Свежий снапшот подтянем sync-запросом.
        if (ev.stream) {
          setHasVideo(false, null, ev.stream);
          showToast(`Включено видео: ${ev.stream.title || 'поток'}`, 'info');
          sysNote(`Хост включил видео: ${ev.stream.title || 'поток'}`);
        }
        socket.emit('sync:request');
        break;
      // 'stream:error' обрабатывается отдельным socket.on выше (сервер шлёт его
      // как самостоятельное событие, а не внутри room:event).
      case 'queue:added':
        // Кто-то загрузил видео поверх текущего — оно в очереди (не текущее).
        if (ev.item && !S.queue.some(q => q.filename === ev.item.filename)) {
          S.queue.push(ev.item);
          renderQueue();
          showToast(`В очереди: ${ev.item.name || 'видео'}`, 'info');
        }
        break;
      case 'queue:removed':
        S.queue = S.queue.filter(q => q.filename !== ev.filename);
        renderQueue();
        break;
      case 'control-transfer':
        // Хост-логика: обновить host/isHost и включить/выключить контролы у всех клиентов.
        if (ev.newHost) {
          S.host = ev.newHost;
          S.isHost = !!(S.participantId && ev.newHost.id === S.participantId);
          // Отметить хоста в списке участников
          S.participants = S.participants.map(p => ({ ...p, isHost: p.id === S.host.id }));
          renderHostLabel();
          renderControls();
          renderParticipants();
        }
        break;
    }
  });

  // Ошибка входа в комнату (например, комната удалена — t12): возвращаемся
  // в лобби и показываем причину — и при автоподключении, и при ручном входе.
  // t14: единая точка выхода — failJoinAttempt разблокирует кнопки.
  socket.on('error:room', (err) => {
    const raw = (err && err.error) || '';
    const notFound = raw === 'Room not found' || raw === 'not-found';
    const msg = notFound
      ? 'Комната не найдена или уже закрыта.'
      : (raw || 'Не удалось подключиться к комнате.');
    failJoinAttempt(msg);
  });

  socket.on('control:denied', (err) => {
    // Мягкий баннер: UI не ломается, контролы просто не сработали.
    const reason = (err && (err.reason || err.error)) || '';
    const msg = reason === 'queue-empty' ? 'Очередь пуста — пропускать нечего.'
      : reason === 'queue-item-not-found' ? 'Этого видео уже нет в очереди.'
      : 'Управлять воспроизведением может только хост или админ.';
    showRoomError(msg);
    // Откат оптимистичного состояния: пересинхронизируемся с сервером.
    if (S.socket) S.socket.emit('sync:request');
  });
}

/** HTTP-фallback: подтянуть состояние комнаты (hasVideo, участники) через GET /api/rooms/:id. */
async function fetchRoomState() {
  try {
    const res = await fetch(`/api/rooms/${encodeURIComponent(S.roomId)}`);
    if (!res.ok) {
      // t12: сервер отдаёт 404 для исчезнувших комнат — мягко уходим в лобби.
      if (res.status === 404) handleRoomNotFound();
      return;
    }
    const data = await res.json();
    if (typeof data.hasVideo === 'boolean' && !S.hasVideoSeen) setHasVideo(data.hasVideo, data.video || null, data.stream || null);
    if (data.host) S.host = data.host;
    if (Array.isArray(data.participants)) S.participants = data.participants;
    if (Array.isArray(data.admins)) S.admins = data.admins;
    if (Array.isArray(data.queue)) { S.queue = data.queue; renderQueue(); }
    if (Array.isArray(data.chat)) { S.chat = data.chat; renderChat(); }
    renderHostLabel();
    renderParticipants();
  } catch { /* сокет-снапшот приоритетнее */ }
}

/** Комната исчезла (t12: автоудаление пустых комнат): мягко возвращаемся в лобби. */
function handleRoomNotFound() {
  failJoinAttempt('Комната не найдена или уже закрыта.');
}

// =====================================================================
//  ЭКРАНЫ
// =====================================================================

function showRoomScreen() {
  lobbyEl.hidden = true;
  roomEl.hidden = false;
  roomCodeEl.textContent = S.roomId;
  history.replaceState(null, '', `/?room=${encodeURIComponent(S.roomId)}`);
  renderControls();
  renderParticipants();
  startWatchdog();
}

// ---------------------- Лобби: создание/вход ----------------------

async function createRoom() {
  const name = lobbyNameEl.value.trim();
  if (!name) { showLobbyError('Введите имя.'); return; }
  showLobbyError('');
  btnCreate.disabled = true;
  btnJoin.disabled = true;
  try {
    const res = await fetch('/api/rooms', { method: 'POST' });
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const data = await res.json(); // { roomId, joinUrl, hostToken }
    // hostToken храним в памяти сессии (sessionStorage) — он нужен для загрузки видео,
    // переживает перезагрузку вкладки, но не остаётся в истории браузера.
    S.hostToken = data.hostToken || null;
    if (S.hostToken) sessionStorage.setItem(`tw_hostToken_${data.roomId}`, S.hostToken);
    rememberName(data.roomId, name);

    connectSocket(data.roomId, name);
  } catch (err) {
    failJoinAttempt('Не удалось создать комнату. Попробуйте ещё раз.');
  }
}

function joinRoom() {
  const name = lobbyNameEl.value.trim();
  const code = joinCodeEl.value.trim().toUpperCase();
  if (!name) { showLobbyError('Введите имя.'); return; }
  if (!code) { showLobbyError('Введите код комнаты.'); return; }
  showLobbyError('');
  btnCreate.disabled = true;
  btnJoin.disabled = true;
  S.hostToken = sessionStorage.getItem(`tw_hostToken_${code}`) || null;
  rememberName(code, name);
  connectSocket(code, name);
}

/** Выход из комнаты: disconnect (сервер чистит участника), сброс состояния, возврат в лобби. */
function leaveRoom() {
  stopJoinWatchdog();
  stopWatchdog();
  flushControlTimers();
  if (S.socket) { S.socket.disconnect(); S.socket = null; }
  // Ключи комнаты удаляем; имя последнего входа (tw_lastName) оставляем.
  if (S.roomId) {
    sessionStorage.removeItem(`tw_hostToken_${S.roomId}`);
    sessionStorage.removeItem(`tw_name_${S.roomId}`);
  }
  history.replaceState(null, '', location.pathname);
  // Плеер: стоп и освобождение источника.
  videoEl.pause();
  videoEl.removeAttribute('src');
  videoEl.load();
  playerOverlayEl.classList.remove('hidden');
  playerWrapEl.classList.remove('idle');
  // Сброс состояния комнаты.
  S.roomId = null; S.participantId = null; S.isHost = false; S.hostToken = null;
  S.host = null; S.participants = []; S.admins = [];
  S.hasVideo = false; S.videoInfo = null; S.hasVideoSeen = false; S.hasVideoFetchTried = false;
  S.snap = null; S.durationSec = 0; S.videoSrcSet = false; S.seeking = false;
  S.autoConnecting = false;
  S.queue = []; S.chat = [];
  stopHlsStream(); S.mediumKey = null;
  // UI: лобби вместо комнаты, ошибки/статус/загрузка сброшены.
  roomErrorEl.hidden = true; roomErrorEl.textContent = '';
  showLobbyError('');
  connStatusEl.textContent = '';
  connStatusEl.className = 'muted';
  uploadStatusEl.textContent = '';
  uploadProgressEl.hidden = true;
  resetFilePicker();
  queueListEl.innerHTML = '';
  queueCountEl.textContent = '';
  queueCardEl.hidden = true;
  chatLogEl.innerHTML = '';
  // Room v2: сброс новых индикаторов и вкладок при выходе из комнаты.
  stopPingMeter();
  if (headCountEl) headCountEl.textContent = '0';
  hideBufferStatus();
  if (videoTitleEl) { videoTitleEl.textContent = ''; videoTitleEl.hidden = true; }
  if (videoFormsEl) videoFormsEl.classList.remove('collapsed');
  if (btnTheaterEl) { btnTheaterEl.setAttribute('aria-pressed', 'false'); document.body.classList.remove('theater'); }
  roomTabEls.forEach((t, i) => {
    t.classList.toggle('active', i === 0);
    t.setAttribute('aria-selected', String(i === 0));
  });
  sidePanelEls.forEach(p => { p.hidden = p.id !== 'panel-chat'; });
  if (queueAddStatusEl) { queueAddStatusEl.hidden = true; queueAddStatusEl.textContent = ''; }
  roomEl.hidden = true;
  lobbyEl.hidden = false;
  btnCreate.disabled = false;
  btnJoin.disabled = false;
  lobbyNameEl.focus();
}

// =====================================================================
//  ОБРАБОТЧИКИ СОБЫТИЙ UI
// =====================================================================

btnCreate.addEventListener('click', createRoom);
btnJoin.addEventListener('click', joinRoom);
lobbyNameEl.addEventListener('keydown', (e) => { if (e.key === 'Enter') (joinCodeEl.value.trim() ? joinRoom : createRoom)(); });
joinCodeEl.addEventListener('keydown', (e) => { if (e.key === 'Enter') joinRoom(); });
// Room codes are uppercase: auto-caps typed/pasted input (caret preserved).
joinCodeEl.addEventListener('input', () => {
  const upper = joinCodeEl.value.toUpperCase();
  if (upper !== joinCodeEl.value) {
    const { selectionStart, selectionEnd } = joinCodeEl;
    joinCodeEl.value = upper;
    joinCodeEl.setSelectionRange(selectionStart, selectionEnd);
  }
});

$('btn-copy').addEventListener('click', copyLink);
btnLeaveRoomEl.addEventListener('click', leaveRoom);

// Контролы плеера: работают у хоста и админов (проверка и в renderControls, и здесь)
btnPlay.addEventListener('click', () => {
  if (!canControl()) return;
  const playing = S.snap ? S.snap.state === 'playing' : !videoEl.paused;
  if (playing) hostPause(); else hostPlay();
});

seekBarEl.addEventListener('pointerdown', () => { S.seeking = true; });
seekBarEl.addEventListener('input', () => {
  // Локальный предпросмотр позиции при перетаскивании (хост/админ)
  S.seeking = true; // пока бегунок «занят», снапшоты не двигают плеер
  if (!canControl()) return;
  const posSec = (parseFloat(seekBarEl.value) / 1000) * (S.durationSec || 0);
  timeLabelEl.textContent = `${fmtTime(posSec)} / ${fmtTime(S.durationSec)}`;
});
seekBarEl.addEventListener('change', () => {
  // Отправляем seek только когда хост/админ отпустил бегунок
  S.seeking = false;
  if (!canControl() || !S.durationSec) return;
  hostSeek(Math.round((parseFloat(seekBarEl.value) / 1000) * S.durationSec * 1000));
});

// t14: тултип с временем позиции при наведении на seek-bar (YouTube-style).
seekWrapEl.addEventListener('pointermove', (e) => {
  if (!S.durationSec) return;
  const rect = seekWrapEl.getBoundingClientRect();
  if (!rect || !rect.width) return;
  const ratio = Math.max(0, Math.min(1, (e.clientX - rect.left) / rect.width));
  seekTooltipEl.textContent = fmtTime(ratio * S.durationSec);
  seekTooltipEl.style.left = `${ratio * 100}%`;
  seekTooltipEl.hidden = false;
});
seekWrapEl.addEventListener('pointerleave', () => { seekTooltipEl.hidden = true; });

rateSelectEl.addEventListener('change', () => {
  if (!canControl()) return;
  hostRate(parseFloat(rateSelectEl.value) || 1);
});

// Звук — локальное действие, не влияет на синхронизацию, доступно всем
btnMute.addEventListener('click', () => {
  videoEl.muted = !videoEl.muted;
  btnMute.textContent = videoEl.muted ? '🔇' : '🔊';
});

// t14: слайдер громкости (YouTube-style). Движение вверх снимает mute.
volumeSliderEl.addEventListener('input', () => {
  const v = Math.max(0, Math.min(1, parseFloat(volumeSliderEl.value) / 100));
  videoEl.volume = v;
  if (v === 0) { videoEl.muted = true; btnMute.textContent = '🔇'; }
  else if (videoEl.muted) { videoEl.muted = false; btnMute.textContent = '🔊'; }
});

// ---------------------- Overlay-плеер: автоскрытие, клавиатура, fullscreen ----------------------

const OVERLAY_HIDE_MS = CONFIG.overlayHideMs; // пауза без движения мыши, пока видео играет
let overlayHideTimer = null;

function isEditableTarget(el) {
  if (!el) return false;
  const tag = (el.tagName || '').toUpperCase();
  return tag === 'INPUT' || tag === 'SELECT' || tag === 'TEXTAREA' || el.isContentEditable === true;
}

/** Только текстовый ввод. Кнопки и селекты НЕ блокируют F: после клика по
 *  play фокус на кнопке — F всё равно должен переключать fullscreen. */
function isTextEntryTarget(el) {
  if (!el) return false;
  if (el.isContentEditable === true) return true;
  const tag = (el.tagName || '').toUpperCase();
  if (tag === 'TEXTAREA') return true;
  if (tag === 'INPUT') {
    const type = (el.getAttribute('type') || el.type || 'text').toLowerCase();
    return !['checkbox', 'radio', 'button', 'submit', 'range', 'file', 'color'].includes(type);
  }
  return false;
}

function hideOverlayNow() {
  if (overlayHideTimer) { clearTimeout(overlayHideTimer); overlayHideTimer = null; }
  playerOverlayEl.classList.add('hidden');
  playerWrapEl.classList.add('idle'); // cursor: none над видео
  seekTooltipEl.hidden = true;
}

function scheduleOverlayHide() {
  if (overlayHideTimer) clearTimeout(overlayHideTimer);
  overlayHideTimer = setTimeout(() => {
    overlayHideTimer = null;
    // Скрываем, только если видео играет. Фокус на кнопках контролов НЕ мешает
    // автоскрытию (иначе после клика по «плей» полоска висела вечно — баг из
    // m00046). Не пряжем, пока фокус на ползунке/селекте — с ними работают.
    const ae = document.activeElement;
    const activeIsControl = ae === seekBarEl || ae === volumeSliderEl || ae === rateSelectEl;
    if (!videoEl.paused && !activeIsControl) {
      playerOverlayEl.classList.add('hidden');
      playerWrapEl.classList.add('idle');
    }
  }, OVERLAY_HIDE_MS);
}

function showOverlayTemporarily() {
  if (overlayHideTimer) { clearTimeout(overlayHideTimer); overlayHideTimer = null; }
  playerOverlayEl.classList.remove('hidden');
  playerWrapEl.classList.remove('idle');
  scheduleOverlayHide();
}

// Мышь: движение/наведение показывает overlay; на паузе уход курсора его не прячет.
// На тач-устройствах (hover: none) не вешаем — там работает тап.
if (window.matchMedia && window.matchMedia('(hover: hover)').matches) {
  playerWrapEl.addEventListener('mousemove', showOverlayTemporarily);
  playerWrapEl.addEventListener('mouseleave', () => {
    if (videoEl.paused) showOverlayTemporarily();
  });
}

// t14: клик по видео (вне контролов) = play/pause; двойной клик = fullscreen.
// Одиночный клик откладывается на ~250 мс, чтобы двойной не переключал play дважды.
let lastTouchTs = 0;
let videoClickTimer = null;

// Тап по видео (не по контролам) — показать/скрыть overlay.
playerWrapEl.addEventListener('touchstart', (e) => {
  if (e.target && e.target.closest && e.target.closest('.player-overlay')) return;
  lastTouchTs = Date.now();
  const shown = !playerOverlayEl.classList.contains('hidden');
  if (shown) hideOverlayNow(); else showOverlayTemporarily();
}, { passive: true });

playerWrapEl.addEventListener('click', (e) => {
  if (e.target && e.target.closest && e.target.closest('.player-overlay')) return;
  if (Date.now() - lastTouchTs < 700) return; // тап обработан touchstart
  if (videoClickTimer) return;
  videoClickTimer = setTimeout(() => {
    videoClickTimer = null;
    showOverlayTemporarily();
    if (canControl()) togglePlayByKey();
  }, 250);
});

playerWrapEl.addEventListener('dblclick', (e) => {
  if (e.target && e.target.closest && e.target.closest('.player-overlay')) return;
  if (Date.now() - lastTouchTs < 700) return;
  if (videoClickTimer) { clearTimeout(videoClickTimer); videoClickTimer = null; }
  toggleFullscreen();
});

// События плеера: иконка play/pause + поведение overlay.
videoEl.addEventListener('play', () => { updatePlayIcon(); scheduleOverlayHide(); });
videoEl.addEventListener('pause', () => { updatePlayIcon(); showOverlayTemporarily(); if (S.hasVideo) sysNote('Воспроизведение приостановлено'); });
videoEl.addEventListener('ended', () => { updatePlayIcon(); showOverlayTemporarily(); });

function updatePlayIcon() {
  const playing = S.snap ? S.snap.state === 'playing' : !videoEl.paused;
  btnPlay.textContent = playing ? '❚❚' : '▶';
  btnPlay.setAttribute('aria-label', playing ? 'Пауза' : 'Воспроизвести');
}

/** Aktiv fullscreen element (с вендорными префиксами; iOS document-level нет). */
function fsElement() {
  return document.fullscreenElement || document.webkitFullscreenElement ||
    document.mozFullScreenElement || document.msFullscreenElement || null;
}

function toggleFullscreen() {
  // Ранний выход по FS_SUPPORTED убран: на iOS element-fullscreen нет, но <video>
  // умеет webkitEnterFullscreen — fallback ниже был недостижим (баг).
  if (fsElement()) {
    const exit = document.exitFullscreen || document.webkitExitFullscreen ||
      document.mozCancelFullScreen || document.msExitFullscreen;
    if (exit) {
      const p = exit.call(document);
      if (p && p.catch) p.catch(() => {});
    }
    return;
  }
  const req = playerWrapEl.requestFullscreen || playerWrapEl.webkitRequestFullscreen ||
    playerWrapEl.mozRequestFullScreen || playerWrapEl.msRequestFullscreen;
  if (req) {
    const p = req.call(playerWrapEl);
    if (p && p.catch) p.catch(() => {});
  } else if (videoEl.webkitEnterFullscreen) {
    // iOS Safari: fullscreen только у самого <video> (webkit-playsinline в
    // index.html позволяет инлайн-видео; системный fullscreen — нативный).
    videoEl.webkitEnterFullscreen();
  }
}

// iOS Safari: системный fullscreen у <video> не поднимает document.fullscreenElement
let iosVideoFullscreen = false;
function syncFullscreenIcon() {
  const fs = !!fsElement() || iosVideoFullscreen;
  playerWrapEl.classList.toggle('is-fullscreen', fs);
  if (btnFullscreenEl) {
    const t = fs ? 'Выйти из полноэкранного режима (F)' : 'Полноэкранный режим (F)';
    btnFullscreenEl.title = t;
    btnFullscreenEl.setAttribute('aria-label', t);
  }
}
['fullscreenchange', 'webkitfullscreenchange', 'mozfullscreenchange', 'MSFullscreenChange']
  .forEach((evName) => document.addEventListener(evName, syncFullscreenIcon));
// iOS: трекаем native-fullscreen самого <video>, чтобы иконка переключалась.
videoEl.addEventListener('webkitbeginfullscreen', () => { iosVideoFullscreen = true; syncFullscreenIcon(); });
videoEl.addEventListener('webkitendfullscreen', () => { iosVideoFullscreen = false; syncFullscreenIcon(); });
if (btnFullscreenEl) btnFullscreenEl.addEventListener('click', toggleFullscreen);

/** play/pause: те же hostPlay/hostPause, что и у кнопки (хост/админ). */
function togglePlayByKey() {
  const playing = S.snap ? S.snap.state === 'playing' : !videoEl.paused;
  if (playing) hostPause(); else hostPlay();
}

/** Перемотка на deltaSec (положительная — вперёд), clamp в [0, длительность] (хост/админ). */
function seekBy(deltaSec) {
  if (!canControl() || !S.durationSec) return;
  const cur = videoEl.currentTime || 0;
  const next = Math.max(0, Math.min(S.durationSec, cur + deltaSec));
  hostSeek(Math.round(next * 1000));
}

// КЛАВИАТУРА ГЛОБАЛЬНО: Space — play/pause, ←/→ ±5 с, ↑/↓ ±10 с, F — fullscreen.
// Не мешаем полям ввода и фокусу доступности: Space/Enter на сфокусированной
// кнопке остаётся нативным кликом, стрелки на бегунке — нативной прокруткой.
document.addEventListener('keydown', (e) => {
  if (roomEl.hidden || !S.hasVideo) return;
  if (e.ctrlKey || e.metaKey || e.altKey) return; // системные шорткаты не трогаем

  const key = e.key;
  const onSeekBar = e.target === seekBarEl;

  if (key === ' ' || key === 'Spacebar') {
    if (isEditableTarget(e.target)) return; // ввод в поле — не реагируем
    // Space на сфокусированной кнопке — нативный клик, не play/pause.
    if (e.target && (e.target.tagName === 'BUTTON' || (e.target.closest && e.target.closest('button')))) return;
    e.preventDefault();
    showOverlayTemporarily();
    if (canControl()) togglePlayByKey();
    return;
  }

  if (key === 'ArrowLeft' || key === 'ArrowRight' || key === 'ArrowUp' || key === 'ArrowDown') {
    if (onSeekBar) return; // на бегунке стрелки крутят позицию нативно
    if (isEditableTarget(e.target)) return;
    e.preventDefault();
    showOverlayTemporarily();
    if (!canControl()) return;
    if (key === 'ArrowRight') seekBy(5);
    else if (key === 'ArrowLeft') seekBy(-5);
    else if (key === 'ArrowUp') seekBy(10);
    else seekBy(-10);
    return;
  }

  if (key === 'f' || key === 'F' || key === 'ф' || key === 'Ф') {
    // F блокируем только в текстовых полях; фокус на кнопках НЕ мешает.
    if (isTextEntryTarget(e.target)) return;
    e.preventDefault();
    showOverlayTemporarily();
    toggleFullscreen();
  }
});

// Единая точка входа загрузки (review-пункт V5): клик по зоне ИЛИ перетаскивание.
// Чип показывает файлы, загрузка стартует сразу — отдельной кнопки больше нет.
function handleVideoFiles(fileList) {
  const files = fileList && fileList.length ? Array.prototype.slice.call(fileList) : [];
  if (!files.length) { resetFilePicker(); return; }
  if (!S.hostToken) return; // зона загрузки видна только создателю комнаты
  fileBtnTextEl.textContent = 'Загрузка…';
  if (files.length === 1) {
    fileChipEl.textContent = `🎬 ${files[0].name} · ${fmtSize(files[0].size)}`;
  } else {
    const total = files.reduce((acc, f) => acc + (f.size || 0), 0);
    fileChipEl.textContent = `🎬 Файлов выбрано: ${files.length} · ${fmtSize(total)}`;
  }
  fileChipEl.hidden = false;
  uploadFiles(files);
}

videoFileEl.addEventListener('change', () => handleVideoFiles(videoFileEl.files));

// Drag & drop поверх зоны: файлы перетащили на зону — загружаем те же.
['dragenter', 'dragover'].forEach((ev) => {
  fileBtnEl.addEventListener(ev, (e) => { e.preventDefault(); fileBtnEl.classList.add('drop-active'); });
});
['dragleave', 'drop'].forEach((ev) => {
  fileBtnEl.addEventListener(ev, (e) => { e.preventDefault(); fileBtnEl.classList.remove('drop-active'); });
});
fileBtnEl.addEventListener('drop', (e) => {
  const dt = e.dataTransfer;
  if (!dt || !dt.files || !dt.files.length) return;
  handleVideoFiles(dt.files);
});

// Последовательная загрузка нескольких файлов: следующий стартует после ответа
// на предыдущий (параллельные POST переполняют буфер сервера). Ошибка одного
// файла прерывает очередь — статус уже показан в uploadStatusEl (review-пункт C5).
async function uploadFiles(files) {
  for (const file of files) {
    const ok = await new Promise((resolve) =>
      uploadVideo(file, () => resolve(true), () => resolve(false)));
    if (!ok) return;
  }
  uploadStatusEl.textContent = `Загружено файлов: ${files.length}. Очередь выстроена по алфавиту.`;
  resetFilePicker();
  S.socket && S.socket.emit('sync:request');
}

// ---------------------- События плеера ----------------------

videoEl.addEventListener('loadedmetadata', () => {
  // Реальная длительность из метаданных — ограничивает позицию при коррации
  S.durationSec = videoEl.duration || 0;
  updateTimeLabel();
  if (S.snap) applySnapshotToPlayer(S.snap); // пересчитать с учётом clamp
});

videoEl.addEventListener('timeupdate', updateTimeLabel);
videoEl.addEventListener('durationchange', () => { S.durationSec = videoEl.duration || 0; });

function updateTimeLabel() {
  timeLabelEl.textContent = `${fmtTime(videoEl.currentTime)} / ${fmtTime(S.durationSec)}`;
  // Двигаем бегунок, пока пользователь не перетаскивает его вручную
  if (S.durationSec > 0 && !S.seeking && document.activeElement !== seekBarEl) {
    seekBarEl.value = String(Math.round((videoEl.currentTime / S.durationSec) * 1000));
  }
  // Полоса буферизации на шкале времени (seek-buffer): до какой секунды загружено.
  if (seekBufferEl && S.durationSec > 0) {
    let bufEnd = 0;
    try {
      for (let i = 0; i < videoEl.buffered.length; i++) {
        if (videoEl.buffered.start(i) <= videoEl.currentTime + 1 && videoEl.buffered.end(i) > bufEnd) {
          bufEnd = videoEl.buffered.end(i);
        }
      }
    } catch { /* buffered может быть недоступен */ }
    seekBufferEl.style.width = `${Math.min(100, (bufEnd / S.durationSec) * 100)}%`;
  }
}

// Буферизация (review-пункт V3): спиннер поверх плеера, пока ждём данные.
videoEl.addEventListener('waiting', () => {
  bufferingEl.hidden = false;
  // Статус-полоса в футере плеера: буферизация (ожидание).
  if (bufferStatusEl && bufferStatusTextEl) {
    bufferStatusTextEl.textContent = 'Буферизация…';
    bufferStatusEl.classList.remove('ok', 'err');
    bufferStatusEl.classList.add('warn');
    bufferStatusEl.hidden = false;
  }
});
videoEl.addEventListener('playing', () => { bufferingEl.hidden = true; hideBufferStatus(); });
videoEl.addEventListener('canplay', () => { bufferingEl.hidden = true; hideBufferStatus(); });

/** Скрыть статус-полосу буферизации в футере плеера (воспроизведение/ошибка). */
function hideBufferStatus() {
  if (!bufferStatusEl) return;
  bufferStatusEl.hidden = true;
  bufferStatusEl.classList.remove('warn', 'ok', 'err');
}

/** Показывать статус-полосу с текстом (ожидание/ошибка). */
function showBufferStatus(text, cls) {
  if (!bufferStatusEl || !bufferStatusTextEl) return;
  bufferStatusTextEl.textContent = text;
  bufferStatusEl.classList.remove('warn', 'ok', 'err');
  if (cls) bufferStatusEl.classList.add(cls);
  bufferStatusEl.hidden = false;
}

// Ошибки видео (review-пункт V3): сообщение по коду MediaError вместо одной фразы.
videoEl.addEventListener('error', () => {
  bufferingEl.hidden = true;
  if (S.hls) return; // hls.js репортит фатальные ошибки потока сам (Hls.Events.ERROR)
  if (!S.hasVideo) return;
  showBufferStatus('Ошибка воспроизведения', 'err');
  const code = videoEl.error ? videoEl.error.code : 0;
  const hint = {
    1: 'Воспроизведение прервано.',
    2: 'Сетевая ошибка при загрузке видео.',
    3: 'Кодек не поддерживается или файл повреждён.',
    4: 'Формат видео не поддерживается браузером.',
  }[code] || 'Не удалось загрузить видеофайл.';
  showRoomError(hint);
});

// =====================================================================
//  ВИДЕО ПО ССЫЛКЕ (YouTube / yummyani): хост/админ включает удалённый
//  поток, сервер резолвит его в HLS и проксирует через /api/hls.
// =====================================================================

// ---------------------------------------------------------------------
// Мета ссылки (эпизоды/озвучки yummyani): подтягиваем каталог при вводе
// ссылки, чтобы хост мог выбрать серию и озвучку до включения потока.
// ---------------------------------------------------------------------

let streamMetaReqId = 0;
let streamMetaTimer = null;

/** Заполнить select опциями [{value,label}] + пункт «Авто» (значение ''). */
function fillStreamSelect(selectEl, options, autoLabel) {
  selectEl.textContent = '';
  const auto = document.createElement('option');
  auto.value = '';
  auto.textContent = autoLabel;
  selectEl.appendChild(auto);
  for (const o of options) {
    const opt = document.createElement('option');
    opt.value = o.value;
    opt.textContent = o.label;
    selectEl.appendChild(opt);
  }
}

/** Запросить /api/media/meta для ссылки и показать селекты серии/озвучки. */
async function loadStreamMeta(url) {
  const reqId = ++streamMetaReqId;
  try {
    const res = await fetch(`/api/media/meta?url=${encodeURIComponent(url)}`);
    const meta = await res.json();
    if (reqId !== streamMetaReqId) return; // пришёл устаревший ответ
    if (!res.ok || !meta || !Array.isArray(meta.episodes) || !meta.episodes.length) {
      streamEpisodeEl.hidden = true;
      streamDubbingEl.hidden = true;
      return;
    }
    // Сервер отдаёт episodes как числа, dubs как [{code,label}].
    fillStreamSelect(streamEpisodeEl, meta.episodes.map((n) => ({ value: String(n), label: `Серия ${n}` })), 'Серия: авто');
    streamEpisodeEl.hidden = false;
    const dubs = Array.isArray(meta.dubs) ? meta.dubs : [];
    if (dubs.length > 1) {
      fillStreamSelect(streamDubbingEl, dubs.map((d) => ({ value: d.code, label: d.label })), 'Озвучка: любая');
      streamDubbingEl.hidden = false;
    } else {
      streamDubbingEl.hidden = true;
    }
    const firstEp = String(meta.episodes[0]);
    streamEpisodeEl.value = meta.defaultEpisode ? String(meta.defaultEpisode) : firstEp;
    if (dubs.length === 1) streamDubbingEl.value = dubs[0].code;
  } catch {
    streamEpisodeEl.hidden = true;
    streamDubbingEl.hidden = true;
  }
}

streamUrlEl.addEventListener('input', () => {
  clearTimeout(streamMetaTimer);
  const url = streamUrlEl.value.trim();
  if (!url) {
    streamMetaReqId++;
    streamEpisodeEl.hidden = true;
    streamDubbingEl.hidden = true;
    return;
  }
  streamMetaTimer = setTimeout(() => loadStreamMeta(url), 600);
});

streamFormEl.addEventListener('submit', async (e) => {
  e.preventDefault();
  if (!S.socket || !canControl()) return;
  const url = streamUrlEl.value.trim();
  if (!url) { showRoomError('Введите ссылку на видео YouTube или yummyani.'); return; }
  streamStatusEl.textContent = 'Разбираем ссылку…';
  btnStreamSetEl.disabled = true;
  clearTimeout(streamMetaTimer);
  const payload = { url };
  if (!streamEpisodeEl.hidden && streamEpisodeEl.value) payload.episode = Number(streamEpisodeEl.value);
  if (!streamDubbingEl.hidden && streamDubbingEl.value) payload.dubbingCode = streamDubbingEl.value;
  try {
    S.socket.emit('control:stream:set', payload);
  } catch {
    streamStatusEl.textContent = '';
    btnStreamSetEl.disabled = false;
  }
});

/** Показать результат включения потока: успех/ошибка из снапшота. */
function renderStreamStatus(stream) {
  if (!S.isHost && !canControl()) { streamStatusEl.textContent = ''; return; }
  if (stream && stream.proxyUrl) {
    streamStatusEl.textContent = stream.title ? `Сейчас: ${stream.title}` : 'Поток включён.';
  } else {
    streamStatusEl.textContent = '';
  }
  btnStreamSetEl.disabled = !canControl();
}

// =====================================================================
//  СТАРТ: ссылка /?room=CODE — сразу просим имя и подключаемся
// =====================================================================

(function init() {
  const params = new URLSearchParams(location.search);
  const room = (params.get('room') || '').trim().toUpperCase();
  if (!room) return;

  joinCodeEl.value = room;
  const name = knownName(room);

  if (name) {
    // Refresh страницы с ?room=CODE: имя для комнаты уже известно —
    // автоподключение без показа лобби. hostToken (если мы создатель)
    // connectSocket подхватит из sessionStorage — сервер вернёт isHost=true.
    // Восстанавливаем токен в S.hostToken: от него зависят панели хоста
    // (uploadPanel.visible = !S.hostToken), иначе хост после перезагрузки
    // останется без панели загрузки.
    try { S.hostToken = sessionStorage.getItem(`tw_hostToken_${room}`) || null; } catch { /* приватный режим */ }
    S.autoConnecting = true;
    S.roomId = room;
    roomCodeEl.textContent = room;
    connStatusEl.textContent = 'Подключение…';
    connStatusEl.className = 'connecting';
    lobbyEl.hidden = true;
    roomEl.hidden = false;
    // Комната могла исчезнуть (t12) и сервер не ответит — не висим на пустом
    // экране: через 8 с без room:joined мягко возвращаемся в лобби.
    setTimeout(() => {
      if (S.autoConnecting && !S.participantId) handleRoomNotFound();
    }, 8000);
    connectSocket(room, name);
  } else {
    // Друг открыл ссылку впервые — лобби с префиллом кода.
    lobbyNoteEl.hidden = false;
    lobbyNoteEl.textContent = `Вы открыли ссылку на комнату ${room}. Введите имя, чтобы подключиться.`;
    lobbyNameEl.focus();
  }
})();
// Лендинг-CTA («Начать сейчас» и якорные ссылки #lobby-form): нативный якорь
// плавно скроллит к форме (scroll-behavior: smooth в styles.css), а здесь
// дополнительно ставим фокус в поле «Ваше имя» после завершения скролла.
document.addEventListener('click', (e) => {
  const a = e.target instanceof Element ? e.target.closest('a[href="#lobby-form"]') : null;
  if (!a) return;
  // ~450мс — типичная длительность плавного скролла на длинной странице.
  setTimeout(() => { lobbyNameEl.focus({ preventScroll: true }); }, 450);
});
