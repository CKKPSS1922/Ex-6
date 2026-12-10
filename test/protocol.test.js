/**
 * Смоук-тесты WS-протокола «Врата Судьбы».
 * Запуск: npm test (поднимает сервер на тестовом порту с временным сейвом).
 *
 * Покрыто:
 *  - приватные сообщения (pm) не уходят посторонним;
 *  - броски игрока видят все, броски мастера — только мастер (релей и история);
 *  - новая сессия: свежее состояние мастера принимается, «воскрешение» чужими копиями блокируется;
 *  - presence-heartbeats НЕ двигают версию состояния (иначе client-state у мастера отклоняется);
 *  - музыка доезжает через state-patch независимо от версий;
 *  - slim-патч музыки (play/stop) не стирает треки;
 *  - учётные записи: первый пароль = имя героя, смена пароля, защита от чужих id и карточек;
 *  - мастер создаёт учётки и сбрасывает пароли; герои из seed-файла при старте.
 */
const { spawn } = require("child_process");
const path = require("path");
const fs = require("fs");
const os = require("os");
const http = require("http");
const WebSocket = require("ws");

const PORT = 3911;
const BASE = `http://127.0.0.1:${PORT}`;
const URL = `ws://127.0.0.1:${PORT}/ws`;
const SAVE = path.join(os.tmpdir(), "vrata-test-save-" + process.pid + ".json");
const SEED = path.join(os.tmpdir(), "vrata-test-seed-" + process.pid + ".json");

let passes = 0, failures = 0;
function check(name, cond, extra){
  if(cond){ passes++; console.log("  ✔ " + name); }
  else { failures++; console.log("  ✘ " + name + (extra ? " — " + extra : "")); }
}
const sleep = ms => new Promise(r => setTimeout(r, ms));

function get(pathname){
  return new Promise((res, rej)=>{
    http.get(BASE + pathname, r=>{
      let body = "";
      r.on("data", c => body += c);
      r.on("end", ()=> res({ status: r.statusCode, body }));
    }).on("error", rej);
  });
}

function client(){
  const ws = new WebSocket(URL);
  const inbox = [];
  ws.on("message", d => { try{ inbox.push(JSON.parse(d.toString())); }catch(e){} });
  const api = {
    ws, inbox,
    send: o => ws.send(JSON.stringify(o)),
    ofType: t => inbox.filter(m => m.type === t),
    last: t => { const a = api.ofType(t); return a[a.length - 1]; },
    async open(){ while(ws.readyState !== 1) await sleep(20); }
  };
  return api;
}

async function main(){
  try{ fs.unlinkSync(SAVE); }catch(e){}
  fs.writeFileSync(SEED, JSON.stringify([{ name:"Тестум" }]));

  const server = spawn(process.execPath, ["server.js"], {
    cwd: path.join(__dirname, ".."),
    env: Object.assign({}, process.env, { PORT: String(PORT), SAVE_FILE: SAVE, SEED_ACCOUNTS_FILE: SEED }),
    stdio: "ignore"
  });

  // ждём health
  let up = false;
  for(let i = 0; i < 100 && !up; i++){
    try{ up = (await get("/healthz")).status === 200; }catch(e){ await sleep(100); }
  }
  if(!up){ console.error("сервер не поднялся"); server.kill(); process.exit(1); }

  const M = client(), B = client(), C = client();
  await M.open(); await B.open(); await C.open();
  // Вход в учётные записи: мастер — по паролю, игроки — регистрация (пароль = имя героя)
  M.send({ type:"auth", op:"login-master", password:"Ничтожество" });
  B.send({ type:"auth", op:"register", charId:"b1", name:"Борис" });
  C.send({ type:"auth", op:"register", charId:"c1", name:"Вита" });
  await sleep(300);
  check("мастер вошёл по паролю", (M.last("auth") || {}).ok === true);
  check("игроки зарегистрированы (первый пароль = имя героя)",
    (B.last("auth") || {}).ok === true && (C.last("auth") || {}).ok === true);
  const seedSave = JSON.parse((await get("/api/save")).body || "{}");
  check("герой из seed-файла создан при старте (пароль = имя)",
    !!Object.values((seedSave.state || {}).characters || {}).find(c => c && c.name === "Тестум"));
  M.send({ type:"presence", player:{ id:"master", name:"Мастер", role:"master", online:Date.now() } });
  B.send({ type:"presence", player:{ id:"b1", name:"Борис", role:"player", online:Date.now() } });
  C.send({ type:"presence", player:{ id:"c1", name:"Вита", role:"player", online:Date.now() } });
  await sleep(300);

  // ---------- T1: приватные сообщения ----------
  console.log("T1: приватные сообщения");
  B.send({ type:"chat", msg:{ id:"m_pub", type:"chat", from:"Борис", fromId:"b1", text:"всем привет", ts:1 } });
  B.send({ type:"chat", msg:{ id:"m_pm", type:"pm", from:"Борис", fromId:"b1", text:"секрет", to:"master", ts:2 } });
  await sleep(400);
  check("мастер получил и публичное, и pm",
    M.ofType("chat").map(x => x.msg.id).includes("m_pub") && M.ofType("chat").map(x => x.msg.id).includes("m_pm"));
  const cChatIds = C.ofType("chat").map(x => x.msg.id);
  check("посторонний не получил pm", !cChatIds.includes("m_pm"), "pm утёк: " + cChatIds.join(","));

  // ---------- T2: новая сессия принимает свежее состояние мастера ----------
  console.log("T2: новая сессия (reset-state → свежее состояние мастера)");
  M.send({ type:"reset-state" });
  await sleep(300);
  check("игроки получили state-reset", C.ofType("state-reset").length > 0);
  check("мастер НЕ получил state-reset (он инициатор)", M.ofType("state-reset").length === 0);
  // мастер тут же выкладывает чистое состояние (как это делает newSession) — с НИЗКОЙ версией
  M.send({ type:"client-state", state:{ board:{ w:800, h:600, gridSize:50 }, tokens:{},
    players:{ master:{ id:"master", name:"Мастер", role:"master" } }, chat:[], music:{ tracks:[] },
    characters:{ legacy1:{ id:"legacy1", name:"Леший" } } }, version:5, updatedAt:Date.now() });
  await sleep(400);
  const afterReset = C.last("server-state");
  check("свежее состояние мастера ПРИНЯТО после сброса",
    !!(afterReset && afterReset.state && afterReset.state.board && afterReset.state.board.w === 800),
    "получено: " + JSON.stringify(afterReset && afterReset.state));

  // ---------- T3: воскрешение чужой копией блокируется ----------
  console.log("T3: блокировка воскрешения");
  const cInboxLen = C.inbox.length;
  C.send({ type:"client-state", state:{ board:{ w:777, h:777 }, tokens:{}, players:{}, chat:[] }, version:999, updatedAt:Date.now() });
  await sleep(400);
  const revived = C.inbox.slice(cInboxLen).find(m => m.type === "server-state" && m.state && m.state.board && m.state.board.w === 777);
  check("чужая копия не воскресила игру", !revived);

  // ---------- T4: presence не двигает версию ----------
  console.log("T4: стабильность версии при presence");
  await sleep(5200); // ждём конец окна новой сессии
  let st = (await get("/api/storage")).body;
  const vBefore = JSON.parse(st).version;
  for(let i = 0; i < 10; i++){
    B.send({ type:"presence", player:{ id:"b1", name:"Борис", role:"player", online:Date.now() } });
    await sleep(60);
  }
  await sleep(300);
  st = (await get("/api/storage")).body;
  const vAfter = JSON.parse(st).version;
  check("presence-heartbeat не меняет версию (" + vBefore + " → " + vAfter + ")", vBefore === vAfter);

  // ---------- T5: музыка через state-patch (без привязки к версиям) ----------
  console.log("T5: музыка через state-patch");
  for(let i = 0; i < 5; i++){ B.send({ type:"chat", msg:{ id:"ch" + i, type:"chat", from:"Борис", fromId:"b1", text:"болтовня " + i, ts:10 + i } }); }
  await sleep(300);
  const tracks = [{ id:"t1", name:"epic.mp3", data:"data:audio/mp3;base64,AAAA" }];
  M.send({ type:"state-patch", patch:{ music:{ tracks, playing:true, playingId:"t1", startedAt:Date.now(), volume:0.5 } } });
  await sleep(500);
  const musicPatch = C.ofType("state-patch").find(m => m.patch && m.patch.music && m.patch.music.tracks);
  check("игрок получил треки по state-patch", !!(musicPatch && musicPatch.patch.music.tracks.length === 1));
  const save = JSON.parse((await get("/api/save")).body || "{}");
  check("сервер сохранил треки", !!(save.state && save.state.music && save.state.music.tracks && save.state.music.tracks.length === 1));

  // ---------- T6: slim-патч play/stop не стирает треки ----------
  console.log("T6: slim-патч музыки");
  M.send({ type:"state-patch", patch:{ music:{ playing:false } } });
  await sleep(500);
  const save2 = JSON.parse((await get("/api/save")).body || "{}");
  check("треки пережили патч play/stop",
    !!(save2.state && save2.state.music && save2.state.music.tracks && save2.state.music.tracks.length === 1),
    "tracks=" + JSON.stringify(save2.state && save2.state.music && save2.state.music.tracks));

  // ---------- T7: броски — видимость (эфемерные roll-event) ----------
  console.log("T7: броски (приватность мастера, без следа в состоянии)");
  const chatLenBefore = (JSON.parse((await get("/api/save")).body || "{}").state || {chat:[]}).chat.length;
  M.send({ type:"roll-event", msg:{ id:"r_master", type:"roll", from:"Мастер", fromId:"master", ts:20,
    rollDetails:{ expr:"1d20", total:20, detail:"d20[20]", dice:[{ sign:1, faces:20, rolls:[20] }] } } });
  B.send({ type:"roll-event", msg:{ id:"r_player", type:"roll", from:"Борис", fromId:"b1", ts:21,
    rollDetails:{ expr:"2d6", total:7, detail:"2d6[3,4]", dice:[{ sign:1, faces:6, rolls:[3,4] }] } } });
  await sleep(400);
  const cRolls = C.ofType("roll-event").map(x => x.msg.id);
  check("игрок НЕ получил бросок мастера", !cRolls.includes("r_master"), "получено: " + cRolls.join(","));
  check("игрок получил бросок игрока", cRolls.includes("r_player"));
  await sleep(1700);
  const chatLenAfter = (JSON.parse((await get("/api/save")).body || "{}").state || {chat:[]}).chat.length;
  check("броски не пишутся в состояние (" + chatLenBefore + " → " + chatLenAfter + ")", chatLenBefore === chatLenAfter);

  // ---------- T8: учётные записи (пароль = имя героя, смена пароля) ----------
  console.log("T8: учётные записи и пароли");
  const D = client(); await D.open();
  D.send({ type:"auth", op:"login", charId:"b1", password:"мимо" });
  await sleep(250);
  check("неверный пароль отклонён", (D.last("auth") || {}).ok === false);
  // Миграция: у legacy1 учётки нет — первый пароль равен имени героя
  D.send({ type:"auth", op:"login", charId:"legacy1", password:"Леший" });
  await sleep(250);
  check("первый вход по имени героя принят", (D.last("auth") || {}).ok === true);
  D.send({ type:"auth", op:"set-password", password:"НовыйПароль7" });
  await sleep(250);
  check("пароль сменён", (D.last("auth") || {}).ok === true);
  const D2 = client(); await D2.open();
  D2.send({ type:"auth", op:"login", charId:"legacy1", password:"Леший" });
  await sleep(250);
  check("старое имя-пароль больше не работает", (D2.last("auth") || {}).ok === false);
  D2.send({ type:"auth", op:"login", charId:"legacy1", password:"НовыйПароль7" });
  await sleep(250);
  check("новый пароль работает", (D2.last("auth") || {}).ok === true);
  D2.send({ type:"auth", op:"register", charId:"b1", name:"Грабитель" });
  await sleep(250);
  check("чужой id занять нельзя", (D2.last("auth") || {}).ok === false);
  // Чужую карточку не изменить (и без входа — тоже)
  const D3 = client(); await D3.open();
  D3.send({ type:"character", character:{ id:"b1", name:"Взломан" } });
  await sleep(300);
  const saveB = JSON.parse((await get("/api/save")).body || "{}");
  check("чужая карточка не изменилась",
    !((saveB.state || {}).characters && (saveB.state.characters["b1"] || {}).name === "Взломан"));
  // Мастер: неверный пароль отклонён, верный принят
  const D4 = client(); await D4.open();
  D4.send({ type:"auth", op:"login-master", password:"мимо" });
  await sleep(250);
  check("неверный пароль мастера отклонён", (D4.last("auth") || {}).ok === false);
  D4.send({ type:"auth", op:"login-master", password:"Ничтожество" });
  await sleep(250);
  check("мастер входит по паролю (можно сменить в игре)", (D4.last("auth") || {}).ok === true);

  // ---------- T9: мастер заводит учётки и сбрасывает пароли ----------
  console.log("T9: управление учётными записями (мастер)");
  M.send({ type:"auth", op:"account-create", name:"Новик" });
  await sleep(250);
  const created = M.last("auth") || {};
  check("мастер создал учётную запись героя", created.ok === true);
  const D5 = client(); await D5.open();
  D5.send({ type:"auth", op:"login", charId: created.charId || "", password:"Новик" });
  await sleep(250);
  check("новый герой входит паролем = имени", (D5.last("auth") || {}).ok === true);
  D2.send({ type:"auth", op:"account-create", name:"Грабитель2" });
  await sleep(250);
  check("игрок не может создавать учётки", (D2.last("auth") || {}).ok === false);
  B.send({ type:"auth", op:"set-password", password:"Секрет228" });
  await sleep(250);
  check("игрок сменил пароль", (B.last("auth") || {}).ok === true);
  M.send({ type:"auth", op:"account-reset", charId:"b1" });
  await sleep(250);
  check("мастер сбросил пароль к имени героя", (M.last("auth") || {}).ok === true);
  const D6 = client(); await D6.open();
  D6.send({ type:"auth", op:"login", charId:"b1", password:"Борис" });
  await sleep(250);
  check("после сброса пароль снова = имя героя", (D6.last("auth") || {}).ok === true);
  D2.send({ type:"auth", op:"account-reset", charId:"b1" });
  await sleep(250);
  check("игрок не может сбрасывать пароли", (D2.last("auth") || {}).ok === false);

  D.ws.close(); D2.ws.close(); D3.ws.close(); D4.ws.close(); D5.ws.close(); D6.ws.close();
  M.ws.close(); B.ws.close(); C.ws.close();
  server.kill();

  console.log("\nИтог: " + passes + " ✔ / " + failures + " ✘");
  process.exit(failures ? 1 : 0);
}

main().catch(e => { console.error(e); process.exit(1); });
