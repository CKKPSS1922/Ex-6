/**
 * Врата Судьбы — сервер (v3: сохранения + внешнее хранилище)
 *
 * Что делает:
 *  - раздаёт статику из public/ и держит WebSocket-хаб для синхронизации;
 *  - хранит состояние игры (доска, токены, туман, чат, карточки, музыка);
 *  - сохраняет его в файл (переживает перезапуск процесса) и, если задан ключ Firebase,
 *    в Realtime Database — тогда сейв переживает и редеплой/сон бесплатного инстанса;
 *  - версионирует состояние: клиент со старой копией не может затереть более свежую;
 *  - отдаёт состояние любому подключившемуся клиенту, а не только мастеру;
 *  - НЕ сбрасывает игру сам: обнуление только по команде reset-state от мастера.
 *
 * Хранилище:
 *   файл:      SAVE_FILE (по умолчанию savegame.json рядом с сервером)
 *   Firebase:  FIREBASE_SERVICE_ACCOUNT (JSON сервисного аккаунта одной строкой)
 *              или FIREBASE_SERVICE_ACCOUNT_FILE (путь к JSON)
 *              FIREBASE_DB_URL — URL базы (иначе соберём из project_id и FIREBASE_REGION)
 *              FIREBASE_REGION — регион базы, по умолчанию europe-west1
 *              FIREBASE_PATH — путь в базе, по умолчанию games/vrata-sudby
 */

const fs = require("fs");
const path = require("path");
const http = require("http");
const crypto = require("crypto");
const express = require("express");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 3000;
const SAVE_FILE = process.env.SAVE_FILE || path.join(__dirname, "savegame.json");
const SAVE_DEBOUNCE_MS = Math.max(200, parseInt(process.env.SAVE_DEBOUNCE_MS || "1500", 10));
const SAVE_EVERY_MS = Math.max(5000, parseInt(process.env.SAVE_EVERY_MS || "60000", 10));
const CLOUD_DEBOUNCE_MS = Math.max(2000, parseInt(process.env.CLOUD_DEBOUNCE_MS || "8000", 10));
const CLOUD_MIN_INTERVAL_MS = Math.max(5000, parseInt(process.env.CLOUD_MIN_INTERVAL_MS || "30000", 10));

function log(...args){
  console.log(new Date().toISOString().slice(11, 19), ...args);
}

// ---------- Состояние ----------
let gameState = null;      // весь мир игры
let stateVersion = 0;      // растёт при каждом изменении
let stateUpdatedAt = 0;    // когда состояние менялось (мс)
let lastSavedAt = 0;       // когда последний раз писали в файл
let saveTimer = null;
let pendingSave = false;
// После «Новая сессия» короткое окно, в которое клиентские копии не принимаются:
// иначе подключённые клиенты тут же «воскрешают» стёртую игру своей локальной копией.
let ignoreClientStateUntil = 0;
// ...но САМ инициатор сброса (мастер) своим свежим состоянием исключение —
// без этого его client-state отклонялся бы, и «Новая сессия» не могла начаться.
let resetOriginWs = null;

// ---------- Учётные записи (пароли) ----------
// Хранятся ОТДЕЛЬНО от gameState: не синхронизируются клиентам, не попадают в
// /api/save и в облако. Первый пароль персонажа равен его имени (как договорились),
// затем игрок меняет пароль сам. Пароли — только хеши (scrypt + соль).
const DEFAULT_MASTER_PASSWORD = "Ничтожество";
let accountsStore = {};      // charId → { salt, hash, updatedAt }
let masterAuth = null;       // { salt, hash } | null (null = пароль по умолчанию)
let authTokens = new Map();  // token → { authId, ts } (сессии, живут до перезапуска)

function makeSalt(){ return crypto.randomBytes(16).toString("hex"); }
function hashPassword(pw, salt){ return crypto.scryptSync(String(pw), salt, 32).toString("hex"); }
function verifyPassword(pw, salt, hash){
  try{
    return crypto.timingSafeEqual(Buffer.from(hashPassword(pw, salt), "hex"), Buffer.from(hash, "hex"));
  }catch(e){ return false; }
}
function checkMasterPassword(pw){
  if(!masterAuth) return String(pw) === DEFAULT_MASTER_PASSWORD;
  return verifyPassword(pw, masterAuth.salt, masterAuth.hash);
}
function characterName(charId){
  const c = gameState && gameState.characters && gameState.characters[charId];
  return (c && (c.name || (c.charSheet && c.charSheet.name))) || "";
}
function issueToken(authId){
  const token = crypto.randomBytes(24).toString("hex");
  authTokens.set(token, { authId, ts: Date.now() });
  if(authTokens.size > 500){   // не даём карте раздуться
    for(const k of authTokens.keys()){
      if(authTokens.size <= 400) break;
      authTokens.delete(k);
    }
  }
  return token;
}
function authOk(ws, authId){
  ws.authId = authId;
  if(authId === "master"){ ws.role = "master"; ws.playerId = "master"; }
  else { ws.playerId = authId; }
}

// ---------- Предзапись героев (seed-accounts.json) ----------
// Файл в корне репо со списком имён: каждый герой получает учётную запись
// с паролем = имени и появляется в списке входа. Применяется при старте
// идемпотентно: уже существующие герои не дублируются.
const SEED_FILE = process.env.SEED_ACCOUNTS_FILE || path.join(__dirname, "seed-accounts.json");
const HERO_COLORS = ["#7b9fe0", "#f0a86a", "#9d7bd8", "#67c9a3", "#e07a7a", "#d8c25e"];
function heroCode(){
  const abc = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
  let s = "";
  for(let i = 0; i < 6; i++) s += abc[crypto.randomInt(abc.length)];
  return s;
}
/** Создать героя + учётную запись (пароль = имя героя). charId или null, если герой уже есть. */
function createHeroAccount(name, color){
  name = String(name || "").trim().slice(0, 60);
  if(!name) return null;
  if(!gameState) gameState = {};
  if(!gameState.characters) gameState.characters = {};
  const exists = Object.values(gameState.characters).some(c => c && (c.name === name || (c.charSheet && c.charSheet.name === name)));
  if(exists) return null;
  const id = "h_" + Date.now().toString(36) + crypto.randomBytes(3).toString("hex");
  const salt = makeSalt();
  accountsStore[id] = { name, salt, hash: hashPassword(name, salt), updatedAt: Date.now() };
  gameState.characters[id] = {
    id, code: heroCode(), name,
    color: color || HERO_COLORS[Object.keys(gameState.characters).length % HERO_COLORS.length],
    owner: name, seenAt: Date.now()
  };
  return id;
}
function seedAccounts(){
  try{
    if(!fs.existsSync(SEED_FILE)) return;
    const list = JSON.parse(fs.readFileSync(SEED_FILE, "utf8"));
    if(!Array.isArray(list)) return;
    let added = 0;
    for(const item of list){
      const name = typeof item === "string" ? item : (item && item.name);
      if(createHeroAccount(name)) added++;
    }
    if(added){
      saveNow(true);
      markDirty(["characters"]);
      log(`🌱 Из ${path.basename(SEED_FILE)} создано героев: ${added}`);
    }
  }catch(e){ log("⚠ Не удалось прочитать seed-accounts.json:", e.message); }
}

function loadSave(){
  try{
    if(!fs.existsSync(SAVE_FILE)){
      log("💾 Файл сохранения не найден — стартуем с пустой доской");
      return false;
    }
    const raw = fs.readFileSync(SAVE_FILE, "utf8");
    const data = JSON.parse(raw);
    gameState = (data && data.state) ? data.state : null;
    stateVersion = parseInt(data && data.version) || 0;
    stateUpdatedAt = parseInt(data && data.updatedAt) || 0;
    accountsStore = (data && data.accounts && typeof data.accounts === "object") ? data.accounts : {};
    masterAuth = (data && data.masterAuth) || null;
    lastSavedAt = Date.now();
    if(gameState){
      log(`💾 Из файла: версия ${stateVersion}, ${(raw.length / 1048576).toFixed(2)} МБ, ` +
          `изменено ${new Date(stateUpdatedAt).toLocaleString()}`);
    } else {
      log("💾 В файле пусто (доска обнулена мастером)");
    }
    return !!gameState;
  }catch(e){
    log("⚠ Не удалось прочитать файл сохранения:", e.message);
    return false;
  }
}

function saveNow(force){
  if(!force && !pendingSave && stateUpdatedAt <= lastSavedAt) return;
  try{
    const payload = JSON.stringify({
      version: stateVersion, updatedAt: stateUpdatedAt, state: gameState,
      accounts: accountsStore, masterAuth   // пароли живут рядом с состоянием, но не внутри него
    });
    const tmp = SAVE_FILE + ".tmp";
    fs.writeFileSync(tmp, payload);
    fs.renameSync(tmp, SAVE_FILE);   // атомарная замена, чтобы не поймать обрезанный файл
    lastSavedAt = Date.now();
    pendingSave = false;
    log(`💾 В файл: версия ${stateVersion}, ${(payload.length / 1048576).toFixed(2)} МБ`);
  }catch(e){
    log("⚠ Ошибка записи файла сохранения:", e.message);
  }
}

function scheduleSave(){
  pendingSave = true;
  if(saveTimer) return;
  saveTimer = setTimeout(()=>{ saveTimer = null; saveNow(); }, SAVE_DEBOUNCE_MS);
}

// ---------- Внешнее хранилище (Firebase Realtime Database) ----------
let fbRef = null;
let fbReady = false;
let fbError = null;
let cloudTimer = null;
let lastCloudWriteAt = 0;
let dirtyKeys = new Set();

function markDirty(keys){
  (keys || []).forEach(k=> dirtyKeys.add(k));
  scheduleCloudSave();
}

function scheduleCloudSave(){
  if(!fbReady) return;
  if(cloudTimer) return;
  cloudTimer = setTimeout(()=>{ cloudTimer = null; flushCloud(); }, CLOUD_DEBOUNCE_MS);
}

/**
 * Разобрать JSON сервисного аккаунта.
 * Частая беда: значение переменной окружения обрезается при вставке — не хватает
 * закрывающих скобок в конце. Тогда аккуратно дописываем их и пробуем снова.
 */
function missingClosers(text){
  let brace = 0, bracket = 0, inStr = false, esc = false;
  for(const ch of text){
    if(inStr){
      if(esc) esc = false;
      else if(ch === "\\") esc = true;
      else if(ch === '"') inStr = false;
      continue;
    }
    if(ch === '"'){ inStr = true; continue; }
    if(ch === "{") brace++;
    else if(ch === "}") brace--;
    else if(ch === "[") bracket++;
    else if(ch === "]") bracket--;
  }
  let out = inStr ? '"' : "";
  out += "]".repeat(Math.max(0, bracket));
  out += "}".repeat(Math.max(0, brace));
  return out;
}

function looksLikeServiceAccount(obj){
  return !!obj && typeof obj === "object" && !Array.isArray(obj)
    && typeof obj.private_key === "string" && obj.private_key.length > 100
    && typeof obj.client_email === "string" && obj.client_email.indexOf("@") > 0;
}

function parseServiceAccount(raw){
  const text = String(raw || "").replace(/^\uFEFF/, "").trim();
  let obj = null, firstError = null;
  try{
    obj = JSON.parse(text);
  }catch(e1){
    firstError = e1;
    const closers = missingClosers(text);
    if(closers){
      try{
        const repaired = JSON.parse(text + closers);
        if(looksLikeServiceAccount(repaired)){
          log(`☁ Ключ Firebase был обрезан — дописал «${closers}» автоматически`);
          obj = repaired;
        }
      }catch(e2){ /* отдадим первую ошибку */ }
    }
  }
  if(!obj){
    throw new Error("не разобрать JSON сервисного аккаунта (" + ((firstError && firstError.message) || "нет данных") + ")");
  }
  if(!looksLikeServiceAccount(obj)){
    throw new Error("JSON разобран, но это не похоже на ключ сервисного аккаунта (нет private_key/client_email)");
  }
  return obj;
}

/**
 * Получить нужный API firebase-admin.
 * В версии 13+ старый («namespaced») API удалён: admin.credential / admin.apps /
 * admin.database больше не существуют, нужен модульный импорт по подпутям.
 */
function loadFirebaseApi(){
  try{
    const appMod = require("firebase-admin/app");
    const dbMod = require("firebase-admin/database");
    if(appMod && appMod.initializeApp && appMod.cert && dbMod && dbMod.getDatabase){
      return {
        modular: true,
        initializeApp: appMod.initializeApp,
        cert: appMod.cert,
        getApps: appMod.getApps || (()=> []),
        getDatabase: dbMod.getDatabase
      };
    }
  }catch(e){ /* попробуем старый API ниже */ }
  const admin = require("firebase-admin");
  return {
    modular: false,
    initializeApp: admin.initializeApp,
    cert: (admin.credential && admin.credential.cert) || null,
    getApps: ()=> admin.apps || [],
    getDatabase: admin.database
  };
}

function initFirebase(){
  const inline = process.env.FIREBASE_SERVICE_ACCOUNT;
  const file = process.env.FIREBASE_SERVICE_ACCOUNT_FILE;
  if(!inline && !file){
    log("☁ Firebase не настроен — работаю только с файлом и клиентами");
    return false;
  }
  try{
    const cred = inline ? parseServiceAccount(inline) : parseServiceAccount(fs.readFileSync(file, "utf8"));
    const fb = loadFirebaseApi();
    if(!fb.cert || !fb.initializeApp || !fb.getDatabase){
      throw new Error("firebase-admin не предоставил нужный API (нет cert/initializeApp/getDatabase)");
    }
    const region = process.env.FIREBASE_REGION || "europe-west1";
    const dbUrl = process.env.FIREBASE_DB_URL ||
      (region === "us-central1"
        ? `https://${cred.project_id}-default-rtdb.firebaseio.com`
        : `https://${cred.project_id}-default-rtdb.${region}.firebasedatabase.app`);
    if(fb.getApps().length === 0){
      fb.initializeApp({ credential: fb.cert(cred), databaseURL: dbUrl });
    }
    const fbPath = process.env.FIREBASE_PATH || "games/vrata-sudby";
    fbRef = fb.getDatabase().ref(fbPath);
    fbReady = true;
    fbError = null;
    log(`☁ Firebase подключён (${fb.modular ? "модульный" : "старый"} API): ${dbUrl} / ${fbPath}`);
    return true;
  }catch(e){
    fbError = String((e && e.message) || e);
    log("⚠ Firebase не подключился:", fbError);
    fbReady = false;
    fbRef = null;
    return false;
  }
}

/** Записать в облако только изменившиеся ключи (экономим трафик бесплатного тарифа). */
async function flushCloud(){
  if(!fbReady || !fbRef) return;
  if(!dirtyKeys.size) return;
  const since = Date.now() - lastCloudWriteAt;
  if(since < CLOUD_MIN_INTERVAL_MS){
    scheduleCloudSave();
    return;
  }
  const keys = Array.from(dirtyKeys);
  dirtyKeys.clear();
  // «__reset» = мастер стёр игру: пишем через set(), а не update(), чтобы в облаке
  // гарантированно исчезли ключи прошлой сессии (tokens, fog, chat и т.д.)
  const isWipe = keys.indexOf("__reset") >= 0;
  try{
    if(!gameState || isWipe){
      const payload = gameState
        ? Object.assign({ _meta: { version: stateVersion, updatedAt: stateUpdatedAt } }, gameState)
        : null;
      await fbRef.set(payload);
      lastCloudWriteAt = Date.now();
      log(isWipe ? "☁ В облаке перезаписано после новой сессии" : "☁ В облаке очищено (новая сессия)");
      return;
    }
    const patch = { _meta: { version: stateVersion, updatedAt: stateUpdatedAt } };
    let bytes = 0;
    keys.forEach(k=>{
      const v = (k in gameState) ? gameState[k] : null;
      patch[k] = (v === undefined) ? null : v;
      try{ bytes += JSON.stringify(patch[k]).length; }catch(e){}
    });
    await fbRef.update(patch);
    lastCloudWriteAt = Date.now();
    log(`☁ В облако: ${keys.join(", ")} (${(bytes / 1048576).toFixed(2)} МБ)`);
  }catch(e){
    log("⚠ Ошибка записи в облако:", e.message);
    keys.forEach(k=> dirtyKeys.add(k));   // повторим позже
  }
}

/** Прочитать состояние из облака при старте. Возвращает true, если облако оказалось свежее файла. */
async function loadFromCloud(){
  if(!fbReady || !fbRef) return false;
  try{
    const snap = await fbRef.once("value");
    const val = snap.val();
    if(!val){
      if(gameState){
        log("☁ В облаке пусто, а в файле есть игра — заливаю её в облако");
        markDirty(Object.keys(gameState));
      }
      return false;
    }
    const meta = val._meta || {};
    delete val._meta;
    const cloudUpdatedAt = parseInt(meta.updatedAt) || 0;
    if(gameState && cloudUpdatedAt < stateUpdatedAt){
      log(`☁ В облаке старее (${new Date(cloudUpdatedAt).toLocaleString()}), чем в файле — оставляю файл`);
      markDirty(Object.keys(gameState));
      return false;
    }
    gameState = val;
    stateVersion = parseInt(meta.version) || 0;
    stateUpdatedAt = cloudUpdatedAt;
    log(`☁ Из облака: версия ${stateVersion}, изменено ${cloudUpdatedAt ? new Date(cloudUpdatedAt).toLocaleString() : "—"}`);
    return true;
  }catch(e){
    log("⚠ Не удалось прочитать облако:", e.message);
    return false;
  }
}

// ---------- Изменения состояния ----------
/** Отметить изменение состояния (версия ++, запись в файл и облако). */
function touchState(saveOnly){
  if(!saveOnly){
    stateVersion++;
    stateUpdatedAt = Date.now();
  }
  scheduleSave();
}

/** Свежее ли клиентское состояние, чем то, что у сервера. */
function isClientStateNewer(clientVersion, clientUpdatedAt){
  const cv = parseInt(clientVersion) || 0;
  const ct = parseInt(clientUpdatedAt) || 0;
  if(!gameState) return true;
  if(cv > stateVersion) return true;
  if(cv === stateVersion && ct > stateUpdatedAt) return true;
  return false;
}

function adoptClientState(state, version, updatedAt, source, allowDuringReset){
  if(!state || typeof state !== "object") return false;
  if(!allowDuringReset && Date.now() < ignoreClientStateUntil){
    log("↻ Состояние отклонено: недавно была новая сессия (защита от воскрешения старой игры)");
    return false;
  }
  if(!isClientStateNewer(version, updatedAt)) return false;
  gameState = state;
  stateVersion = Math.max(stateVersion + 1, parseInt(version) || 0);
  stateUpdatedAt = Math.max(Date.now(), parseInt(updatedAt) || 0);
  scheduleSave();
  markDirty(Object.keys(gameState));
  log(`↻ Принято состояние от ${source}: версия ${stateVersion}`);
  return true;
}

// music специально НЕ входит в REPLACE_KEYS: патчи play/stop приходят без tracks,
// и полная замена стирала бы треки. Музыка мержится поверхностно (Object.assign ниже).
const REPLACE_KEYS = new Set(["tokens","players","fog","drawings","board","settings","chat","characters"]);

function applyPatchToState(patch){
  if(!patch || typeof patch !== "object") return;
  if(!gameState) gameState = {};
  for(const k of Object.keys(patch)){
    if(patch[k] === null) delete gameState[k];
    else if(REPLACE_KEYS.has(k)) gameState[k] = patch[k];
    else if(Array.isArray(patch[k])) gameState[k] = patch[k];
    else if(typeof patch[k] === "object" && gameState[k] && typeof gameState[k] === "object" && !Array.isArray(gameState[k])){
      gameState[k] = Object.assign({}, gameState[k], patch[k]);
    } else gameState[k] = patch[k];
  }
}

// ---------- HTTP ----------
const app = express();
app.use(express.static(path.join(__dirname, "public"), {
  maxAge: "1h",
  setHeaders(res, p){ if(p.endsWith(".html")) res.setHeader("Cache-Control", "no-cache"); }
}));

// Health-check для Render
app.get("/healthz", (_, res)=> res.status(200).send("ok"));

// Состояние сохранения (только для чтения) — удобно для бэкапа и диагностики
app.get("/api/save", (_, res)=>{
  if(!gameState) return res.status(204).end();
  res.setHeader("Content-Type", "application/json; charset=utf-8");
  res.setHeader("Content-Disposition", `attachment; filename="vrata-save-v${stateVersion}.json"`);
  res.send(JSON.stringify({ version: stateVersion, updatedAt: stateUpdatedAt, state: gameState }));
});

// Информация о хранилищах (без секретов)
app.get("/api/storage", (_, res)=>{
  res.json({
    file: path.basename(SAVE_FILE),
    fileBytes: fs.existsSync(SAVE_FILE) ? fs.statSync(SAVE_FILE).size : 0,
    cloud: fbReady ? (process.env.FIREBASE_PATH || "games/vrata-sudby") : null,
    cloudError: fbReady ? null : fbError,
    cloudConfigured: !!(process.env.FIREBASE_SERVICE_ACCOUNT || process.env.FIREBASE_SERVICE_ACCOUNT_FILE),
    version: stateVersion,
    updatedAt: stateUpdatedAt,
    hasState: !!gameState
  });
});

// SPA fallback
app.get("*", (_, res)=> res.sendFile(path.join(__dirname, "public", "index.html")));

const server = http.createServer(app);
const wss = new WebSocketServer({ server, path: "/ws", maxPayload: 50 * 1024 * 1024 });

// ---------- WebSocket ----------
/**
 * Чат для конкретного подключения:
 *  - приватные сообщения (pm) видит только мастер и сам отправитель;
 *  - броски мастера видит только мастер (игроки — все броски друг друга).
 */
function chatFor(ws){
  const chat = (gameState && Array.isArray(gameState.chat)) ? gameState.chat : [];
  if(ws && ws.role === "master") return chat;
  const pid = ws && ws.playerId;
  return chat.filter(m=>{
    if(!m) return true;
    if(pid && m.fromId === pid) return true;                       // свои — всё    if(m.type === "pm") return false;                              // чужие приватные — нет
    if(m.type === "roll" && m.fromId === "master") return false;   // броски мастера — нет
    return true;
  });
}
function stateMessage(ws){
  const st = gameState ? Object.assign({}, gameState, { chat: chatFor(ws) }) : null;
  return { type: "server-state", state: st, version: stateVersion, updatedAt: stateUpdatedAt };
}
function send(ws, obj){ try{ ws.send(JSON.stringify(obj)); }catch(e){} }
function sendState(ws){ send(ws, stateMessage(ws)); }
function broadcast(data, exceptWs){
  const msg = typeof data === "string" ? data : JSON.stringify(data);
  wss.clients.forEach(client=>{
    if(client !== exceptWs && client.readyState === 1){
      try{ client.send(msg); }catch(e){}
    }
  });
}
function broadcastState(exceptWs){
  wss.clients.forEach(client=>{
    if(client !== exceptWs && client.readyState === 1) sendState(client);
  });
}

function activeClients(){
  let n = 0;
  wss.clients.forEach(c=>{ if(c.readyState === 1) n++; });
  return n;
}

function heartbeat(){ this.isAlive = true; }
setInterval(()=>{
  wss.clients.forEach(ws=>{
    if(ws.isAlive === false){ try{ ws.terminate(); }catch(e){} return; }
    ws.isAlive = false;
    try{ ws.ping(); }catch(e){}
  });
}, 15000);

// Страховка: раз в минуту досохраняем, если были изменения
setInterval(()=>{ saveNow(); scheduleCloudSave(); }, SAVE_EVERY_MS);

wss.on("connection", async (ws)=>{
  ws.isAlive = true;
  ws.role = null;       // "master" — только после входа (auth login-master)
  ws.playerId = null;
  ws.authId = null;     // id учётной записи, если вход выполнен
  ws.on("pong", heartbeat);
  try{ await bootPromise; }catch(e){}

  // Новый клиент сразу получает актуальное состояние (мастер для этого не нужен)
  sendState(ws);
  log(`⚡ Клиент подключился (всего ${activeClients()}), версия ${stateVersion}`);

  ws.on("message", (raw)=>{
    let m;
    try{ m = JSON.parse(raw.toString()); }catch(e){ return; }
    if(!m || !m.type) return;

    // Запись в игру (чат, броски, состояние, карточки) — только после входа в
    // учётную запись. Чтение состояния открыто: экран входа показывает список героев.
    if(m.type !== "auth" && m.type !== "hello" && !ws.authId) return;

    switch(m.type){
      case "hello":
        sendState(ws);
        return;

      // ---------- Учётные записи ----------
      case "auth": {
        const reply = (obj)=> send(ws, Object.assign({ type:"auth" }, obj));
        const op = m.op;
        if(op === "login-master"){
          if(checkMasterPassword(m.password)){
            authOk(ws, "master");
            reply({ ok:true, master:true, token: issueToken("master") });
          } else reply({ ok:false, error:"Неверный пароль мастера" });
          return;
        }
        if(op === "register"){
          const charId = String(m.charId || "").slice(0, 64);
          const name = String(m.name || "").trim().slice(0, 60);
          if(!charId || !name) return reply({ ok:false, error:"Нет имени героя" });
          if(accountsStore[charId]) return reply({ ok:false, exists:true, error:"Для этого героя уже есть учётная запись — введите пароль" });
          if(gameState && gameState.characters && gameState.characters[charId]) return reply({ ok:false, exists:true, error:"Герой уже существует — войдите по паролю" });
          // Пароль при создании = имя персонажа (как договорились)
          const salt = makeSalt();
          accountsStore[charId] = { name, salt, hash: hashPassword(name, salt), updatedAt: Date.now() };
          saveNow(true);
          authOk(ws, charId);
          reply({ ok:true, charId, token: issueToken(charId) });
          return;
        }
        if(op === "login"){
          const charId = String(m.charId || "").slice(0, 64);
          const acc = accountsStore[charId];
          if(acc){
            if(verifyPassword(m.password, acc.salt, acc.hash)){
              authOk(ws, charId);
              reply({ ok:true, charId, token: issueToken(charId) });
            } else reply({ ok:false, error:"Неверный пароль" });
            return;
          }
          // Миграция: учётки ещё нет — первый пароль равен имени персонажа
          const name = characterName(charId);
          if(name && String(m.password) === name){
            const salt = makeSalt();
            accountsStore[charId] = { name, salt, hash: hashPassword(name, salt), updatedAt: Date.now() };
            saveNow(true);
            authOk(ws, charId);
            reply({ ok:true, charId, token: issueToken(charId) });
          } else reply({ ok:false, error:"Неверный пароль" });
          return;
        }
        if(op === "resume"){
          const rec = authTokens.get(String(m.token || ""));
          if(rec){
            rec.ts = Date.now();
            authOk(ws, rec.authId);
            reply({ ok:true, charId: rec.authId, token: m.token });
          } else reply({ ok:false, expired:true, error:"Сессия истекла — войдите по паролю" });
          return;
        }
        if(op === "set-password"){
          if(!ws.authId) return reply({ ok:false, error:"Вы не вошли в учётную запись" });
          const pw = String(m.password || "");
          if(pw.length < 3) return reply({ ok:false, error:"Слишком короткий пароль (минимум 3 символа)" });
          const salt = makeSalt();
          if(ws.authId === "master"){
            masterAuth = { salt, hash: hashPassword(pw, salt) };
          } else {
            const prevAcc = accountsStore[ws.authId];
            if(!prevAcc) return reply({ ok:false, error:"Учётная запись не найдена" });
            accountsStore[ws.authId] = Object.assign({}, prevAcc, { salt, hash: hashPassword(pw, salt), updatedAt: Date.now() });
          }
          saveNow(true);
          log(`🔑 Пароль изменён: ${ws.authId}`);
          reply({ ok:true });
          return;
        }
        if(op === "account-create"){
          // Мастер заводит героя заранее: пароль = имя героя
          if(ws.authId !== "master") return reply({ ok:false, error:"Только мастер может создавать учётные записи" });
          const id = createHeroAccount(m.name);
          if(!id) return reply({ ok:false, error:"Герой с таким именем уже есть (или имя пустое)" });
          saveNow(true);
          markDirty(["characters"]);
          log(`🔑 Мастер создал героя «${String(m.name).trim()}» (пароль = имя героя)`);
          reply({ ok:true, charId:id, name:String(m.name).trim() });
          return;
        }
        if(op === "account-reset"){
          // Мастер сбрасывает забытый пароль обратно на имя героя
          if(ws.authId !== "master") return reply({ ok:false, error:"Только мастер может сбрасывать пароли" });
          const charId = String(m.charId || "").slice(0, 64);
          const acc = accountsStore[charId];
          const name = (acc && acc.name) || characterName(charId);
          if(!name) return reply({ ok:false, error:"Герой не найден" });
          const salt = makeSalt();
          accountsStore[charId] = Object.assign({}, acc || {}, { name, salt, hash: hashPassword(name, salt), updatedAt: Date.now() });
          saveNow(true);
          log(`🔑 Мастер сбросил пароль героя «${name}» (= имени героя)`);
          reply({ ok:true, charId, name });
          return;
        }
        reply({ ok:false, error:"Неизвестная операция" });
        return;
      }

      // Новый протокол: клиент предлагает своё состояние
      case "client-state": {
        const adopted = adoptClientState(m.state, m.version, m.updatedAt, "клиентом", ws === resetOriginWs);
        if(adopted) broadcastState(ws);
        else if(Date.now() < ignoreClientStateUntil){
          // Идёт новая сессия: отвечаем state-reset, чтобы клиент не «воскрешал» игру
          send(ws, { type:"state-reset", version: stateVersion, updatedAt: stateUpdatedAt });
        }
        else sendState(ws);   // у сервера свежее — отдаём его
        return;
      }

      // Старый протокол: full-state от мастера (принимаем как предложение состояния)
      case "full-state": {
        const adopted = adoptClientState(m.state, m.version, m.updatedAt, "full-state", ws === resetOriginWs);
        if(adopted) broadcastState(ws);
        return;
      }

      case "state-patch":
        if(m.patch){
          applyPatchToState(m.patch);
          touchState();
          markDirty(Object.keys(m.patch));
          broadcast(raw.toString(), ws);
        }
        return;

      case "chat":
        if(m.msg){
          // Нельзя писать от чужого имени
          if(ws.authId !== "master" && m.msg.fromId && m.msg.fromId !== ws.authId) return;
          if(!gameState) gameState = {};
          if(!Array.isArray(gameState.chat)) gameState.chat = [];
          gameState.chat.push(m.msg);
          if(gameState.chat.length > 200) gameState.chat = gameState.chat.slice(-200);
          touchState();
          markDirty(["chat"]);
          if(m.msg.type === "pm" || (m.msg.type === "roll" && (ws.role === "master" || m.msg.fromId === "master"))){
            // Приватное (pm) или бросок мастера: ретранслируем только мастеру (и на другие
            // устройства отправителя). Остальные клиенты этого не получают.
            const rawMsg = raw.toString();
            wss.clients.forEach(c=>{
              if(c === ws || c.readyState !== 1) return;
              if(c.role === "master" || (c.playerId && c.playerId === m.msg.fromId)){
                try{ c.send(rawMsg); }catch(e){}
              }
            });
          } else {
            broadcast(raw.toString(), ws);
          }
        }
        return;

      case "roll-event": {
        // Эфемерный бросок кубика: только ретрансляция, без записи в состояние.
        // Броски мастера получает только мастер (и другие устройства отправителя).
        if(!m.msg || !m.msg.rollDetails) return;
        if(ws.authId !== "master" && m.msg.fromId && m.msg.fromId !== ws.authId) return;
        const restricted = (ws.role === "master" || m.msg.fromId === "master");
        const rawMsg = raw.toString();
        wss.clients.forEach(c=>{
          if(c === ws || c.readyState !== 1) return;
          if(!restricted || c.role === "master" || (c.playerId && c.playerId === m.msg.fromId)){
            try{ c.send(rawMsg); }catch(e){}
          }
        });
        return;
      }

      case "presence":
        if(m.player && m.player.id){
          // Идентичность привязана к входу: чужую учётку не подставить
          if(ws.authId && ws.authId !== "master" && ws.authId !== m.player.id) return;
          const pid = ws.authId && ws.authId !== "master" ? ws.authId : m.player.id;
          const isMaster = ws.authId === "master";
          if(isMaster){ ws.role = "master"; ws.playerId = pid; }
          else if(!ws.playerId){ ws.playerId = pid; }
          if(!gameState) gameState = {};
          if(!gameState.players) gameState.players = {};
          gameState.players[pid] = Object.assign(gameState.players[pid] || {}, m.player, {
            id: pid, role: isMaster ? "master" : "player"
          });
          // ВАЖНО: presence — это лишь «пинг» жизни, он НЕ поднимает версию состояния.
          // Иначе версия сервера уползает вперёд (каждые 10с на клиента) и client-state
          // от мастера (загрузка музыки/карты) начинает отклоняться как «устаревший».
          markDirty(["players"]);
          broadcast(raw.toString(), ws);
        }
        return;

      case "character":
        // Карточка персонажа: живёт в реестре и переживает перезагрузки
        if(m.character && m.character.id){
          // Редактировать можно только своего героя (или мастер — любого)
          if(ws.authId !== "master" && m.character.id !== ws.authId) return;
          if(!gameState) gameState = {};
          if(!gameState.characters) gameState.characters = {};
          const prev = gameState.characters[m.character.id] || {};
          gameState.characters[m.character.id] = Object.assign({}, prev, m.character, { updatedAt: Date.now() });
          touchState();
          markDirty(["characters"]);
          broadcast(raw.toString(), ws);
        }
        return;

      case "token-move":
        if(m.id && gameState && gameState.tokens && gameState.tokens[m.id]){
          gameState.tokens[m.id].x = m.x;
          gameState.tokens[m.id].y = m.y;
          touchState(true);   // позиции не меняют версию, но попадают в сохранение
          markDirty(["tokens"]);
        }
        broadcast(raw.toString(), ws);
        return;

      case "reset-state":
        // Новую сессию начинает только мастер
        if(ws.authId !== "master") return;
        // Мастер начал новую сессию — обнуляем и в памяти, и в файле, и в облаке
        gameState = null;
        stateVersion++;
        stateUpdatedAt = Date.now();
        ignoreClientStateUntil = Date.now() + 5000;   // не даём клиентам воскресить старую игру
        resetOriginWs = ws;                            // но сам мастер может тут же выложить чистое состояние
        scheduleSave();
        markDirty(["__reset"]);
        log(`🧹 Состояние сброшено мастером, версия ${stateVersion}`);
        // Клиентам говорим явно: игра стёрта, локальные копии НЕ отдавать
        broadcast({ type:"state-reset", version: stateVersion, updatedAt: stateUpdatedAt }, ws);
        return;

      default:
        // Всё остальное (music-cmd, npc-*, kick и т.п.) просто ретранслируем
        broadcast(raw.toString(), ws);
        return;
    }
  });

  ws.on("close", ()=>{
    log(`👋 Клиент отключился (осталось ${activeClients()})`);
  });
  ws.on("error", ()=>{});
});

// ---------- Старт ----------
if(require.main === module){
  server.listen(PORT, ()=>{
    log(`⚔  Врата Судьбы: слушаю порт ${PORT}, файл сохранения: ${SAVE_FILE}`);
  });
}

// Загрузка сохранений до первого клиента: сначала файл, потом облако (если оно свежее)
const bootPromise = (async ()=>{
  loadSave();
  initFirebase();
  if(fbReady) await loadFromCloud();
  seedAccounts();   // герои из seed-accounts.json (идемпотентно)
  return true;
})();

function shutdown(signal){
  log(`⏹ Получен ${signal} — сохраняю и выключаюсь`);
  try{ saveNow(true); }catch(e){}
  Promise.resolve(fbReady && fbRef ? flushCloud() : null).finally(()=>{
    try{ server.close(()=>process.exit(0)); }catch(e){ process.exit(0); }
    setTimeout(()=>process.exit(0), 3000);
  });
}
process.on("SIGTERM", ()=>shutdown("SIGTERM"));
process.on("SIGINT", ()=>shutdown("SIGINT"));

// Для автотестов
module.exports = {
  app, server, wss, bootPromise,
  __test: {
    loadSave, saveNow, scheduleSave, flushCloud, loadFromCloud, initFirebase, markDirty,
    parseServiceAccount, missingClosers, loadFirebaseApi,
    getCloudRef: ()=> fbRef,
    getCloudError: ()=> fbError,
    getDirtyKeys: ()=> Array.from(dirtyKeys),
    clearDirty: ()=> dirtyKeys.clear(),
    setCloudRef: (ref)=>{ fbRef = ref; fbReady = !!ref; },
    resetCloudThrottle: ()=>{ lastCloudWriteAt = 0; },
    isCloudReady: ()=> fbReady,
    getState: ()=> gameState,
    setState: (s)=>{ gameState = s; },
    getVersion: ()=> stateVersion,
    setVersion: (v)=>{ stateVersion = v; },
    setUpdatedAt: (v)=>{ stateUpdatedAt = v; },
    resetMemory: ()=>{ gameState = null; stateVersion = 0; stateUpdatedAt = 0; lastSavedAt = 0; },
    isClientStateNewer, adoptClientState, applyPatchToState
  }
};
