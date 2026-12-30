"use strict";
// The bot's panel. Everything that comes from the bot, the exchanges or
// our server goes into the page as text (textContent), never as HTML.

const T = {
  ru: {
    title: "Автоарбитраж", bot: "бот",
    "phase.setup": "Настройка", "phase.locked": "Заблокирован", "phase.stopped": "Остановлен",
    "phase.starting": "Запускается", "phase.running": "Торгует", "phase.paused": "На паузе",
    "link.up": "Сервер: связь есть", "link.down": "Сервер: нет связи", "link.rtt": "{0} мс",
    logout: "Выйти",
    "tab.overview": "Обзор", "tab.keys": "Биржи и ключи", "tab.limits": "Лимиты", "tab.security": "Безопасность", "tab.journal": "Журнал",
    "gate.title": "Бот исполняет сделки на ваших счетах. Ключи бирж остаются здесь.",
    "gate.text": "Решения о сделках принимает наш сервер. Бот только исполняет их: в рамках ваших лимитов, со стопами на биржах. Ключи шифруются и никуда не уходят.",
    "gate.p1": "Ключи бирж — только с правом торговли. Ключ с правом вывода бот не примет.",
    "gate.p2": "Все сделки — в пределах лимитов, которые вы задаёте здесь.",
    "gate.p3": "Пауза и «Закрыть всё» работают и без нашего сервера.",
    "setup.h": "Первый запуск",
    "setup.code": "Код настройки", "setup.code.hint": "Напечатан в журнале бота при запуске: docker logs autoarb",
    "setup.pw": "Пароль панели", "setup.pw.hint": "Не меньше {0} символов. Им шифруются ключи бирж",
    "setup.pw2": "Пароль ещё раз",
    "setup.mode": "Как бот открывает ключи после перезапуска",
    "mode.auto": "Сам, файлом-ключом", "mode.auto.d": "Бот поднимается после перезагрузки сервера и продолжает следить за позициями. Файл-ключ лежит отдельно от данных (Docker secret).",
    "mode.auto.off": "Нужен файл-ключ AUTOARB_MASTER_FILE: смотрите инструкцию по установке.",
    "mode.manual": "Вручную, паролем", "mode.manual.d": "Ключи открываются только паролем в этой панели. После каждого перезапуска бот ждёт вас: не торгует и не следит за позициями, защищают только стопы на биржах.",
    "setup.go": "Создать и войти", "setup.mismatch": "Пароли не совпадают",
    "login.h": "Вход", "login.locked.h": "Бот заблокирован",
    "login.locked.d": "Ключи откроются вашим паролем. Пока бот заблокирован, он не торгует и не следит за позициями: защищают только стопы на биржах.",
    "login.pw": "Пароль панели", "login.go": "Войти", "login.unlock": "Открыть ключи",
    "ov.capital": "Капитал", "ov.upnl": "Нереализованный P&L", "ov.positions": "Позиции", "ov.exposure": "В сделках",
    "ov.pause": "Пауза", "ov.resume": "Продолжить", "ov.closeall": "Закрыть всё",
    "ov.closeall.q": "Закрыть все позиции по рынку?", "ov.closeall.d": "Бот встанет на паузу и закроет все ноги всех позиций рыночными ордерами, затем снимет стопы. Это работает без нашего сервера.",
    "ov.closeall.ok": "Закрыть всё",
    "ov.halted": "Сервер остановил новые входы: {0}",
    "ov.paused.d": "Пауза: новых сделок нет, открытые позиции остаются со стопами на биржах.",
    "ov.legs": "Позиции", "ov.venues": "Биржи", "ov.recent": "Последние события", "ov.all": "Весь журнал",
    "ov.nopos": "Открытых позиций нет. Бот ждёт сигналов сервера.",
    "ov.busy": "идёт план", "ov.stale": "не ответила",
    "ov.starting": "Подключаюсь к биржам и проверяю ключи…",
    "ov.todo": "Что осталось до запуска", "ov.todo.api": "Ключ нашего API", "ov.todo.ex": "Хотя бы одна биржа для торговли",
    "ov.todo.key": "Ключ биржи {0}", "ov.start": "Запустить торговлю", "ov.fix": "Открыть",
    "ov.error": "Последний запуск не удался — бот повторит через минуту:",
    "leg.qty": "Объём", "leg.entry": "Вход", "leg.mark": "Цена", "leg.pnl": "P&L", "leg.liq": "Ликв.",
    "leg.spot": "спот", "leg.nostop": "Спот без стопа: его защищает стоп ноги-фьючерса",
    "leg.stop": "стоп", "leg.entrytick": "вход",
    "v.equity": "Капитал", "v.available": "Свободно", "v.spot": "Спотовый кошелёк", "v.upnl": "P&L",
    "pending": "Изменения сохранены. Чтобы бот работал с ними, примените их: торговля перезапустится между сделками.",
    "pending.go": "Применить",
    "keys.api.h": "Наш сервер", "keys.api.d": "Ключ API из личного кабинета: по нему наш сервер узнаёт ваш аккаунт.",
    "keys.api": "Ключ API", "keys.set": "сохранён", "keys.unset": "не задан",
    "keys.server": "Адрес сервера", "keys.advanced": "Дополнительно",
    "keys.trade": "Торговать", "keys.nokey": "нет ключа", "keys.key": "ключ {0}",
    "keys.edit": "Задать ключ", "keys.change": "Заменить ключ",
    "keys.k": "API key", "keys.s": "Secret", "keys.p": "Passphrase",
    "keys.check": "Проверить", "keys.save": "Сохранить", "keys.del": "Удалить ключ",
    "keys.checking": "Проверяю на бирже…", "keys.saved": "Ключ сохранён",
    "keys.ok": "Ключ подходит", "keys.refused": "Бот не будет работать с этим ключом",
    "perm.trade": "фьючерсы", "perm.spot": "спот", "perm.nowithdraw": "без вывода", "perm.withdraw": "есть вывод!", "perm.ip": "привязан к IP", "perm.noip": "без привязки к IP",
    "keys.common": "Права: торговля, без вывода. Привяжите ключ к IP этого сервера.",
    "how.bybit": "Bybit → API → «Создать ключ» → системный. Права: Контракты — ордера и позиции, Единый торговый аккаунт — торговля, Спот — торговля. Аккаунт должен быть единым торговым (UTA).",
    "how.okx": "OKX → API → «Создать ключ V5». Права: «Чтение» и «Торговля», без «Вывода». Запомните passphrase. Режим счёта: «Фьючерсы» или выше.",
    "how.kucoin": "KuCoin → API Management. Права: General, Spot Trading, Futures Trading; без Transfer и Withdrawal. USDT нужен и на спотовом, и на фьючерсном счёте.",
    "how.mexc": "MEXC → API Management. Права: спот — торговля, фьючерсы — ордера и позиции; без вывода. USDT нужен на обоих счетах.",
    "how.gate": "Gate → API Keys. Права: Spot Trade и Perpetual Futures — чтение и запись; Wallet — только чтение; Withdrawal выключен. USDT нужен на обоих счетах.",
    "how.bingx": "BingX → API Management. Права: Spot Trading и Perpetual Futures Trading; без Withdraw. USDT нужен на обоих счетах.",
    "lim.h": "Ваши лимиты", "lim.d": "Бот отклонит любую команду сервера сверх них. Новые лимиты действуют после «Применить».",
    "lim.leg": "Одна нога, USDT", "lim.leg.d": "Наибольший объём одной ноги сделки",
    "lim.total": "Все позиции, USDT", "lim.total.d": "Сумма открытых ног вместе",
    "lim.pos": "Позиций одновременно", "lim.lev": "Плечо, не больше", "lim.lev.d": "Для фьючерсных ног; спот покупается на свои USDT",
    "lim.day": "Дневной убыток, USDT", "lim.day.d": "Просадка капитала с 00:00 UTC, после которой новые входы останавливаются до следующего дня; 0 — выключено",
    "lim.save": "Сохранить", "saved": "Сохранено",
    "sec.mode.h": "Открытие ключей после перезапуска", "sec.mode.change": "Сменить",
    "sec.mode.auto": "Сейчас: сам, файлом-ключом", "sec.mode.manual": "Сейчас: вручную, паролем",
    "sec.pw.h": "Пароль панели", "sec.pw.cur": "Текущий пароль", "sec.pw.new": "Новый пароль", "sec.pw.go": "Сменить пароль",
    "sec.pw.done": "Пароль изменён. Другие сессии закрыты.",
    "sec.remote.h": "Доступ с другого компьютера", "sec.remote.d": "Панель слушает только этот сервер. Откройте туннель и зайдите на http://127.0.0.1:8787:",
    "sec.store.h": "Как хранятся ключи",
    "sec.store.d": "Ключи бирж и ключ API зашифрованы (ChaCha20-Poly1305) случайным ключом данных. Сам ключ данных хранится только в зашифрованном виде: паролем панели (Argon2id) и, в автоматическом режиме, файлом-ключом. Папка данных без пароля или файла-ключа бесполезна. В браузер ключи не возвращаются — видны только первые символы.",
    "sec.confirm": "Подтвердите паролем",
    "j.empty": "Событий пока нет",
    "ev.accepted": "План {0} принят", "ev.rejected": "План {0} отклонён: {1}", "ev.done": "План {0}: {1}",
    "ev.order": "{0} {1} {2} {3} из {4} по {5}", "ev.leg_lost": "Позиция {0}: нога {1} пропала на бирже — бот закрывает вторую",
    "k.plan": "план", "k.order": "ордер", "k.alert": "событие", "k.leg_lost": "нога", "k.snapshot": "снимок",
    "o.opened": "открыта", "o.not_filled": "не исполнилась", "o.unwound": "откатана", "o.unbalanced": "ноги не равны", "o.closed": "закрыта", "o.partial": "закрыта частично", "o.ran": "выполнен", "o.failed": "ошибка",
    "r.expired": "опоздал", "r.paused": "пауза", "r.limit": "сверх лимита", "r.exchange": "биржа", "r.duplicate": "повтор", "r.busy": "позиция занята", "r.unknown": "нет позиции", "r.invalid": "неверная команда",
    "s.filled": "исполнен", "s.partial": "частично", "s.cancelled": "отменён", "s.rejected": "отклонён", "s.unknown": "неизвестно",
    "side.buy": "покупка", "side.sell": "продажа",
    cancel: "Отмена", ok: "OK", confirm: "Подтвердить",
    "err.net": "Нет связи с ботом",
  },
  en: {
    title: "Auto-arbitrage", bot: "bot",
    "phase.setup": "Setup", "phase.locked": "Locked", "phase.stopped": "Stopped",
    "phase.starting": "Starting", "phase.running": "Trading", "phase.paused": "Paused",
    "link.up": "Server: connected", "link.down": "Server: no link", "link.rtt": "{0} ms",
    logout: "Log out",
    "tab.overview": "Overview", "tab.keys": "Exchanges & keys", "tab.limits": "Limits", "tab.security": "Security", "tab.journal": "Journal",
    "gate.title": "The bot trades on your accounts. Your exchange keys stay here.",
    "gate.text": "Our server decides the trades; the bot only carries them out, within your limits, with stops on the exchanges. The keys are encrypted and never leave this machine.",
    "gate.p1": "Exchange keys with trading rights only. The bot refuses a key that may withdraw.",
    "gate.p2": "Every trade stays within the limits you set here.",
    "gate.p3": "Pause and Close all work without our server.",
    "setup.h": "First start",
    "setup.code": "Setup code", "setup.code.hint": "Printed in the bot's log at start: docker logs autoarb",
    "setup.pw": "Panel password", "setup.pw.hint": "At least {0} characters. It encrypts your exchange keys",
    "setup.pw2": "Password again",
    "setup.mode": "How the bot opens the keys after a restart",
    "mode.auto": "By itself, with a key file", "mode.auto.d": "The bot comes back after a server reboot and keeps watching its positions. The key file lives apart from the data (a Docker secret).",
    "mode.auto.off": "Needs the key file AUTOARB_MASTER_FILE: see the install guide.",
    "mode.manual": "By hand, with the password", "mode.manual.d": "Only your password in this panel opens the keys. After each restart the bot waits for you: no trading and no watching the positions; only the stops on the exchanges protect them.",
    "setup.go": "Create and log in", "setup.mismatch": "The passwords differ",
    "login.h": "Log in", "login.locked.h": "The bot is locked",
    "login.locked.d": "Your password opens the keys. While the bot is locked it neither trades nor watches its positions: only the stops on the exchanges protect them.",
    "login.pw": "Panel password", "login.go": "Log in", "login.unlock": "Open the keys",
    "ov.capital": "Capital", "ov.upnl": "Unrealized P&L", "ov.positions": "Positions", "ov.exposure": "In trades",
    "ov.pause": "Pause", "ov.resume": "Resume", "ov.closeall": "Close all",
    "ov.closeall.q": "Close every position at market?", "ov.closeall.d": "The bot pauses, closes every leg of every position with market orders and removes the stops. This works without our server.",
    "ov.closeall.ok": "Close all",
    "ov.halted": "The server stopped new entries: {0}",
    "ov.paused.d": "Paused: no new trades; open positions keep their stops on the exchanges.",
    "ov.legs": "Positions", "ov.venues": "Exchanges", "ov.recent": "Recent events", "ov.all": "Whole journal",
    "ov.nopos": "No open positions. The bot waits for the server's signals.",
    "ov.busy": "plan running", "ov.stale": "did not answer",
    "ov.starting": "Connecting to the exchanges and checking the keys…",
    "ov.todo": "What is left before trading", "ov.todo.api": "Our API key", "ov.todo.ex": "At least one exchange to trade",
    "ov.todo.key": "The {0} key", "ov.start": "Start trading", "ov.fix": "Open",
    "ov.error": "The last start failed — the bot tries again in a minute:",
    "leg.qty": "Size", "leg.entry": "Entry", "leg.mark": "Price", "leg.pnl": "P&L", "leg.liq": "Liq.",
    "leg.spot": "spot", "leg.nostop": "Spot has no stop: the futures leg's stop protects it",
    "leg.stop": "stop", "leg.entrytick": "entry",
    "v.equity": "Capital", "v.available": "Free", "v.spot": "Spot wallet", "v.upnl": "P&L",
    "pending": "Changes saved. Apply them for the bot to use them: trading restarts between trades.",
    "pending.go": "Apply",
    "keys.api.h": "Our server", "keys.api.d": "The API key from your account: our server knows you by it.",
    "keys.api": "API key", "keys.set": "saved", "keys.unset": "not set",
    "keys.server": "Server address", "keys.advanced": "Advanced",
    "keys.trade": "Trade", "keys.nokey": "no key", "keys.key": "key {0}",
    "keys.edit": "Set key", "keys.change": "Replace key",
    "keys.k": "API key", "keys.s": "Secret", "keys.p": "Passphrase",
    "keys.check": "Check", "keys.save": "Save", "keys.del": "Remove key",
    "keys.checking": "Checking on the exchange…", "keys.saved": "Key saved",
    "keys.ok": "The key works", "keys.refused": "The bot will not run with this key",
    "perm.trade": "futures", "perm.spot": "spot", "perm.nowithdraw": "no withdrawal", "perm.withdraw": "may withdraw!", "perm.ip": "IP-bound", "perm.noip": "not IP-bound",
    "keys.common": "Rights: trading, no withdrawal. Bind the key to this server's IP.",
    "how.bybit": "Bybit → API → Create key → system-generated. Rights: Contracts — orders and positions, Unified trading — trade, Spot — trade. The account must be a Unified Trading Account.",
    "how.okx": "OKX → API → Create V5 key. Rights: Read and Trade, no Withdraw. Keep the passphrase. Account mode: Futures or above.",
    "how.kucoin": "KuCoin → API Management. Rights: General, Spot Trading, Futures Trading; no Transfer or Withdrawal. Put USDT in both the spot and the futures account.",
    "how.mexc": "MEXC → API Management. Rights: spot trading, futures orders and positions; no withdrawal. USDT in both accounts.",
    "how.gate": "Gate → API Keys. Rights: Spot Trade and Perpetual Futures read/write; Wallet read-only; Withdrawal off. USDT in both accounts.",
    "how.bingx": "BingX → API Management. Rights: Spot Trading and Perpetual Futures Trading; no Withdraw. USDT in both accounts.",
    "lim.h": "Your limits", "lim.d": "The bot refuses any command of the server past them. New limits work after Apply.",
    "lim.leg": "One leg, USDT", "lim.leg.d": "The largest size of one leg of a trade",
    "lim.total": "All positions, USDT", "lim.total.d": "All open legs together",
    "lim.pos": "Positions at once", "lim.lev": "Leverage, at most", "lim.lev.d": "For futures legs; spot is paid in full",
    "lim.day": "Daily loss, USDT", "lim.day.d": "Equity lost since 00:00 UTC that stops new entries until the next day; 0 = off",
    "lim.save": "Save", "saved": "Saved",
    "sec.mode.h": "Opening the keys after a restart", "sec.mode.change": "Change",
    "sec.mode.auto": "Now: by itself, with a key file", "sec.mode.manual": "Now: by hand, with the password",
    "sec.pw.h": "Panel password", "sec.pw.cur": "Current password", "sec.pw.new": "New password", "sec.pw.go": "Change password",
    "sec.pw.done": "Password changed. Other sessions ended.",
    "sec.remote.h": "Access from another computer", "sec.remote.d": "The panel listens on this server only. Open a tunnel, then go to http://127.0.0.1:8787:",
    "sec.store.h": "How the keys are kept",
    "sec.store.d": "Exchange keys and the API key are encrypted (ChaCha20-Poly1305) with a random data key. The data key itself is only kept encrypted: by the panel password (Argon2id) and, in the auto mode, by the key file. The data folder alone opens nothing. Keys never come back to the browser — only their first characters show.",
    "sec.confirm": "Confirm with the password",
    "j.empty": "No events yet",
    "ev.accepted": "Plan {0} accepted", "ev.rejected": "Plan {0} refused: {1}", "ev.done": "Plan {0}: {1}",
    "ev.order": "{0} {1} {2} {3} of {4} at {5}", "ev.leg_lost": "Position {0}: leg {1} vanished on the exchange — the bot closes the other",
    "k.plan": "plan", "k.order": "order", "k.alert": "event", "k.leg_lost": "leg", "k.snapshot": "snapshot",
    "o.opened": "opened", "o.not_filled": "not filled", "o.unwound": "unwound", "o.unbalanced": "legs unequal", "o.closed": "closed", "o.partial": "partly closed", "o.ran": "done", "o.failed": "failed",
    "r.expired": "too late", "r.paused": "paused", "r.limit": "past a limit", "r.exchange": "exchange", "r.duplicate": "repeated", "r.busy": "position busy", "r.unknown": "no such position", "r.invalid": "invalid command",
    "s.filled": "filled", "s.partial": "partial", "s.cancelled": "cancelled", "s.rejected": "rejected", "s.unknown": "unknown",
    "side.buy": "buy", "side.sell": "sell",
    cancel: "Cancel", ok: "OK", confirm: "Confirm",
    "err.net": "No connection to the bot",
  },
};

let lang = localStorage.getItem("lang") || ((navigator.language || "").toLowerCase().startsWith("ru") ? "ru" : "en");
function t(k, ...a) {
  let s = (T[lang] && T[lang][k]) ?? T.en[k] ?? k;
  a.forEach((v, i) => { s = s.split("{" + i + "}").join(String(v)); });
  return s;
}

// ------------------------------------------------------------------ DOM

function el(tag, attrs, ...kids) {
  const e = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v === undefined || v === null || v === false) continue;
    if (k === "class") e.className = v;
    else if (k === "text") e.textContent = v;
    else if (k.startsWith("on")) e.addEventListener(k.slice(2), v);
    else if (k === "value") e.value = v;
    else if (k === "checked") e.checked = !!v;
    else e.setAttribute(k, v === true ? "" : v);
  }
  for (const c of kids.flat()) {
    if (c === null || c === undefined || c === false) continue;
    e.append(c instanceof Node ? c : document.createTextNode(String(c)));
  }
  return e;
}

function markSvg() {
  const ns = "http://www.w3.org/2000/svg";
  const s = document.createElementNS(ns, "svg");
  s.setAttribute("width", "18"); s.setAttribute("height", "18"); s.setAttribute("viewBox", "0 0 18 18");
  for (const d of ["M5 14V4M5 4L2 7M5 4l3 3", "M13 4v10M13 14l-3-3M13 14l3-3"]) {
    const p = document.createElementNS(ns, "path");
    p.setAttribute("d", d); p.setAttribute("stroke", "#fff"); p.setAttribute("stroke-width", "1.8");
    p.setAttribute("fill", "none"); p.setAttribute("stroke-linecap", "round"); p.setAttribute("stroke-linejoin", "round");
    s.append(p);
  }
  return s;
}

const LOGO_RIM = new Set(["bybit", "okx"]);
function logo(x) {
  return el("img", { class: "logo" + (LOGO_RIM.has(x) ? " rim" : ""), src: "/logos/" + x + ".png", alt: x });
}
const NAMES = { bybit: "Bybit", okx: "OKX", kucoin: "KuCoin", mexc: "MEXC", gate: "Gate", bingx: "BingX" };
const exName = (x) => NAMES[x] || x;

function nf(n, d = 2) {
  if (n === null || n === undefined || !isFinite(n)) return "—";
  return Number(n).toLocaleString(lang === "ru" ? "ru-RU" : "en-US", { minimumFractionDigits: d, maximumFractionDigits: d });
}
function px(n) {
  if (!n) return "—";
  const a = Math.abs(n);
  return nf(n, a >= 1000 ? 1 : a >= 1 ? 4 : 6).replace(/0+$/, "").replace(/[.,]$/, "");
}
function qty(n) {
  if (n === null || n === undefined || !isFinite(n)) return "—";
  return Number(n).toLocaleString(lang === "ru" ? "ru-RU" : "en-US", { maximumFractionDigits: 6 });
}
function signed(n, d = 2) {
  if (n === null || n === undefined || !isFinite(n)) return "—";
  return (n > 0 ? "+" : n < 0 ? "−" : "") + nf(Math.abs(n), d);
}
function pnlClass(n) { return n > 0 ? "gain" : n < 0 ? "loss" : ""; }
function hhmmss(ms) {
  return new Date(ms).toLocaleTimeString(lang === "ru" ? "ru-RU" : "en-US", { hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false });
}

// ------------------------------------------------------------------ API

async function api(method, path, body) {
  let r;
  try {
    r = await fetch(path, {
      method,
      headers: Object.assign({ "X-Autoarb": "1" }, body !== undefined ? { "Content-Type": "application/json" } : {}),
      body: body !== undefined ? JSON.stringify(body) : undefined,
      credentials: "same-origin",
      cache: "no-store",
    });
  } catch (e) {
    const err = new Error(t("err.net")); err.code = "net"; throw err;
  }
  let j = null;
  try { j = await r.json(); } catch (_) { /* empty */ }
  if (!r.ok) {
    const err = new Error((j && j.message) || r.statusText);
    err.code = j && j.error; err.status = r.status;
    throw err;
  }
  return j;
}

function toast(text, isErr) {
  const old = document.querySelector(".toast");
  if (old) old.remove();
  const n = el("div", { class: "toast" + (isErr ? " err" : ""), role: "status", text });
  document.body.append(n);
  setTimeout(() => n.remove(), 3800);
}

function dialog({ title, text, ok, danger, password }) {
  return new Promise((resolve) => {
    const input = password ? el("input", { type: "password", autocomplete: "current-password" }) : null;
    const okBtn = el("button", { class: "btn " + (danger ? "danger confirm" : "primary"), type: "submit", text: ok || t("ok") });
    const d = el("dialog", {},
      el("form", { method: "dialog" },
        el("h3", { text: title }),
        text ? el("p", { class: "muted", text }) : null,
        input ? el("label", { class: "field" }, t("login.pw"), input) : null,
        el("div", { class: "row" },
          el("button", { class: "btn", type: "button", text: t("cancel"), onclick: () => { d.close(); resolve(null); } }),
          okBtn)));
    d.addEventListener("submit", (e) => { e.preventDefault(); d.close(); resolve(input ? input.value : true); });
    d.addEventListener("cancel", () => resolve(null));
    d.addEventListener("close", () => d.remove());
    document.body.append(d);
    d.showModal();
    (input || okBtn).focus();
  });
}

// ------------------------------------------------------------------ state

const S = { st: null, ov: null, set: null, tab: location.hash.slice(1) || "overview", checks: {}, open: {} };
const root = document.getElementById("app");

async function refresh() {
  try {
    S.st = await api("GET", "/api/state");
    if (S.st.authed && S.st.phase !== "setup") {
      S.ov = await api("GET", "/api/overview");
      if (!S.set) S.set = await api("GET", "/api/settings");
    }
  } catch (e) {
    if (e.status === 401) { S.st = Object.assign({}, S.st || {}, { authed: false }); }
  }
}

let shellBuilt = false;
async function tick() {
  await refresh();
  const gate = !S.st || S.st.phase === "setup" || !S.st.authed;
  if (gate) { shellBuilt = false; renderGate(); return; }
  if (!shellBuilt) { renderShell(); shellBuilt = true; return; }
  renderTop();
  if (S.tab === "overview" || S.tab === "journal") renderMain();
}

function go(tab) {
  S.tab = tab;
  history.replaceState(null, "", "#" + tab);
  renderShell();
}

// ------------------------------------------------------------------ gate

function gateSide() {
  return el("div", { class: "side" },
    el("div", {}, el("div", { class: "brand" }, el("span", { class: "mark" }, markSvg()), t("title"), el("small", { text: t("bot") }))),
    el("div", {},
      el("h1", { text: t("gate.title") }),
      el("p", { text: t("gate.text") }),
      el("div", { class: "points" },
        ...["gate.p1", "gate.p2", "gate.p3"].map((k, i) => el("div", {}, el("span", { class: "num", text: String(i + 1) }), el("span", { text: t(k) }))))),
    langSwitch());
}

function renderGate() {
  root.replaceChildren();
  root.className = "";
  const st = S.st || { phase: "locked" };
  const form = st.phase === "setup" ? setupForm(st) : loginForm(st.phase === "locked");
  root.append(el("div", { class: "gate" }, gateSide(), form));
  const first = root.querySelector("input");
  if (first) first.focus();
}

function setupForm(st) {
  const min = 10;
  const code = el("input", { type: "text", autocomplete: "off", spellcheck: "false", placeholder: "XXXX-XXXX" });
  const pw = el("input", { type: "password", autocomplete: "new-password" });
  const pw2 = el("input", { type: "password", autocomplete: "new-password" });
  const auto = el("input", { type: "radio", name: "mode", value: "auto", checked: st.auto_available, disabled: !st.auto_available });
  const manual = el("input", { type: "radio", name: "mode", value: "manual", checked: !st.auto_available });
  const out = el("div");
  const submit = async (e) => {
    e.preventDefault();
    out.replaceChildren();
    if (pw.value !== pw2.value) { out.append(el("div", { class: "msg err", text: t("setup.mismatch") })); return; }
    btn.disabled = true;
    try {
      await api("POST", "/api/setup", { code: code.value, password: pw.value, auto: auto.checked });
      S.set = null; S.tab = "keys"; history.replaceState(null, "", "#keys");
      await tick();
    } catch (err) {
      out.append(el("div", { class: "msg err", text: err.message }));
    } finally { btn.disabled = false; }
  };
  const btn = el("button", { class: "btn primary", type: "submit", text: t("setup.go") });
  return el("form", { class: "form", onsubmit: submit },
    el("h2", { text: t("setup.h") }),
    el("label", { class: "field" }, t("setup.code"), code, el("span", { class: "hint", text: t("setup.code.hint") })),
    el("label", { class: "field" }, t("setup.pw"), pw, el("span", { class: "hint", text: t("setup.pw.hint", min) })),
    el("label", { class: "field" }, t("setup.pw2"), pw2),
    el("div", { class: "field" }, el("b", { text: t("setup.mode") })),
    el("div", { class: "mode" },
      el("label", { class: st.auto_available ? "" : "off" }, auto, el("span", {}, el("b", { text: t("mode.auto") }), el("small", { text: st.auto_available ? t("mode.auto.d") : t("mode.auto.off") }))),
      el("label", {}, manual, el("span", {}, el("b", { text: t("mode.manual") }), el("small", { text: t("mode.manual.d") })))),
    out, btn);
}

function loginForm(locked) {
  const pw = el("input", { type: "password", autocomplete: "current-password" });
  const out = el("div");
  const btn = el("button", { class: "btn primary", type: "submit", text: locked ? t("login.unlock") : t("login.go") });
  const submit = async (e) => {
    e.preventDefault();
    out.replaceChildren();
    btn.disabled = true;
    try {
      await api("POST", "/api/login", { password: pw.value });
      S.set = null;
      await tick();
    } catch (err) {
      out.append(el("div", { class: "msg err", text: err.message }));
      pw.select();
    } finally { btn.disabled = false; }
  };
  return el("form", { class: "form", onsubmit: submit },
    el("h2", { text: locked ? t("login.locked.h") : t("login.h") }),
    locked ? el("div", { class: "msg warn", text: t("login.locked.d") }) : null,
    el("label", { class: "field" }, t("login.pw"), pw),
    out, btn);
}

function langSwitch() {
  return el("div", { class: "lang" },
    ...["ru", "en"].map((l) => el("button", { type: "button", class: l === lang ? "on" : "", text: l.toUpperCase(),
      onclick: () => { lang = l; localStorage.setItem("lang", l); document.documentElement.lang = l; shellBuilt = false; tick(); } })));
}

// ------------------------------------------------------------------ shell

function phaseOf() {
  const ov = S.ov || {};
  const snap = ov.snapshot && ov.snapshot.data;
  if (ov.phase === "running" && snap && snap.paused) return "paused";
  return ov.phase || (S.st && S.st.phase) || "stopped";
}

function topBar() {
  const ov = S.ov || {};
  const ph = phaseOf();
  const link = ov.link || {};
  return el("header", { class: "top", id: "top" },
    el("div", { class: "brand" }, el("span", { class: "mark" }, markSvg()), t("title"), el("small", { text: t("bot") })),
    el("span", { class: "pill " + ph }, el("span", { class: "dot" }), t("phase." + ph)),
    ov.phase === "running"
      ? el("span", { class: "link" + (link.up ? "" : " down") }, el("b", { text: link.up ? t("link.up") : t("link.down") }), link.up && link.rtt_ms ? " · " + t("link.rtt", link.rtt_ms) : "")
      : null,
    el("span", { class: "grow" }),
    langSwitch(),
    el("button", { class: "btn small", type: "button", text: t("logout"), onclick: async () => { await api("POST", "/api/logout", {}); S.set = null; tick(); } }));
}

function renderTop() {
  const old = document.getElementById("top");
  if (old) old.replaceWith(topBar());
  const p = document.getElementById("pending");
  const want = pendingBar();
  if (p) p.replaceWith(want); else document.getElementById("tabs").after(want);
}

function pendingBar() {
  const ov = S.ov || {};
  if (!ov.pending) return el("div", { id: "pending" });
  return el("div", { id: "pending", class: "pending" }, el("span", { text: t("pending") }), applyButton(t("pending.go")));
}

function applyButton(label) {
  return el("button", { class: "btn", type: "button", text: label, onclick: async (e) => {
    e.target.disabled = true;
    try { await api("POST", "/api/apply", {}); toast(t("saved")); }
    catch (err) { toast(err.message, true); }
    finally { e.target.disabled = false; setTimeout(tick, 600); }
  } });
}

function renderShell() {
  root.className = "";
  const tabs = ["overview", "keys", "limits", "security", "journal"];
  root.replaceChildren(
    topBar(),
    el("nav", { class: "tabs", id: "tabs" }, ...tabs.map((x) => el("button", { type: "button", class: x === S.tab ? "on" : "", text: t("tab." + x), onclick: () => go(x) }))),
    pendingBar(),
    el("main", { id: "main" }));
  renderMain();
}

function renderMain() {
  const m = document.getElementById("main");
  if (!m) return;
  const view = { overview, keys: keysView, limits: limitsView, security: securityView, journal: journalView }[S.tab] || overview;
  m.replaceChildren(...[].concat(view()));
}

// ------------------------------------------------------------------ overview

function venuePos(snap, exchange, symbol) {
  return (snap.venue_positions || []).find((v) => v.exchange === exchange && v.symbol === symbol);
}

function overview() {
  const ov = S.ov || {};
  if (ov.phase === "starting") return [el("div", { class: "empty", text: t("ov.starting") })];
  if (ov.phase !== "running") return stoppedView(ov);
  const snap = (ov.snapshot && ov.snapshot.data) || { balances: [], venue_positions: [], positions: [], paused: false };
  const lim = S.set && S.set.settings.limits;
  // The venues' balances count only USDT (spot USDT included): the coins
  // the bot holds for its legs come at the bid the bot wrote into their
  // venue positions; a coin without one leaves the capital unknown.
  let capital = snap.balances.reduce((a, b) => a + (b.equity || 0), 0);
  let upnl = snap.balances.reduce((a, b) => a + (b.upnl || 0), 0);
  const spotSeen = new Set();
  for (const p of snap.positions) for (const l of p.legs) {
    if (!l.symbol.startsWith("spot:") || !(l.held > 0)) continue;
    const v = venuePos(snap, l.exchange, l.symbol);
    if (!v || !v.mark_px) { capital = NaN; continue; }
    capital += l.held * v.mark_px;
    const key = l.exchange + " " + l.symbol;
    if (!spotSeen.has(key)) { spotSeen.add(key); upnl += v.upnl || 0; }
  }
  let exposure = 0;
  for (const p of snap.positions) for (const l of p.legs) {
    const v = venuePos(snap, l.exchange, l.symbol);
    if (v && v.mark_px) exposure += Math.abs(l.held * v.mark_px);
  }
  const out = [];
  out.push(el("div", { class: "hero" },
    el("div", { class: "figures" },
      el("div", { class: "figure big" }, el("div", { class: "k", text: t("ov.capital") }), el("div", { class: "v" }, isFinite(capital) ? nf(capital) : "—", el("small", { text: "USDT" }))),
      el("div", { class: "figure" }, el("div", { class: "k", text: t("ov.upnl") }), el("div", { class: "v " + pnlClass(upnl), text: signed(upnl) })),
      el("div", { class: "figure" }, el("div", { class: "k", text: t("ov.positions") }),
        el("div", { class: "v" }, String(snap.positions.length), lim ? el("small", { text: "/ " + lim.max_positions }) : null),
        lim ? meter(snap.positions.length / lim.max_positions) : null),
      el("div", { class: "figure" }, el("div", { class: "k", text: t("ov.exposure") }),
        el("div", { class: "v" }, nf(exposure, 0), lim ? el("small", { text: "/ " + nf(lim.max_total_usdt, 0) }) : null),
        lim ? meter(exposure / lim.max_total_usdt) : null)),
    el("div", { class: "actions" },
      snap.paused
        ? el("button", { class: "btn primary", type: "button", text: t("ov.resume"), onclick: () => control("resume") })
        : el("button", { class: "btn", type: "button", text: t("ov.pause"), onclick: () => control("pause") }),
      el("button", { class: "btn danger", type: "button", text: t("ov.closeall"), onclick: closeAll }))));
  if (snap.halted) out.push(el("div", { class: "msg warn", text: t("ov.halted", snap.halted) }), spacer());
  if (snap.paused) out.push(el("div", { class: "msg", text: t("ov.paused.d") }), spacer());
  if (ov.warnings && ov.warnings.length) out.push(el("div", { class: "msg warn" }, el("ul", {}, ...ov.warnings.map((w) => el("li", { text: w })))), spacer());

  out.push(el("section", {},
    el("h2", {}, t("ov.legs"), el("span", { class: "count", text: String(snap.positions.length) })),
    snap.positions.length
      ? el("div", { class: "positions" }, ...snap.positions.map((p) => positionCard(p, snap)))
      : el("div", { class: "empty", text: t("ov.nopos") })));

  out.push(el("section", {},
    el("h2", {}, t("ov.venues")),
    el("div", { class: "venues" }, ...[...snap.balances].sort((a, b) => a.exchange.localeCompare(b.exchange)).map((b) => venueCard(b, snap)))));

  out.push(el("section", {},
    el("h2", {}, t("ov.recent"), el("span", { class: "grow" }), el("button", { class: "btn small", type: "button", text: t("ov.all"), onclick: () => go("journal") })),
    eventsList((ov.events || []).filter((e) => e.type !== "snapshot").slice(0, 10))));
  return out;
}

function spacer() { return el("div", { class: "sp" }); }

function meter(f) {
  const i = el("i");
  i.style.width = Math.max(0, Math.min(1, f || 0)) * 100 + "%";
  return el("div", { class: "meter" }, i);
}

function positionCard(p, snap) {
  const legs = p.legs.map((l) => ({ l, v: venuePos(snap, l.exchange, l.symbol) }));
  const pnl = legs.reduce((a, x) => a + ((x.v && x.v.upnl) || 0), 0);
  return el("article", { class: "pos" },
    el("div", { class: "pos-head" },
      el("span", { class: "id", text: "#" + p.pos }),
      p.strategy ? el("span", { class: "strategy", text: p.strategy }) : null,
      p.busy ? el("span", { class: "chip", text: t("ov.busy") }) : null,
      el("span", { class: "grow" }),
      el("span", { class: "pnl " + pnlClass(pnl), text: signed(pnl) + " USDT" })),
    el("div", { class: "legs" }, ...legs.map(({ l, v }) => legView(l, v))));
}

function legView(l, v) {
  const spot = l.symbol.startsWith("spot:");
  const sym = spot ? l.symbol.slice(5) : l.symbol;
  const side = l.side === "buy" ? "long" : "short";
  const entry = v && v.entry_px, mark = v && v.mark_px;
  return el("div", { class: "leg" },
    el("div", { class: "leg-top" }, logo(l.exchange),
      el("div", {}, el("div", { class: "sym", text: sym }), el("div", { class: "ex", text: exName(l.exchange) + (spot ? " · " + t("leg.spot") : "") })),
      el("span", { class: "grow" }),
      el("span", { class: "dir " + side, text: side.toUpperCase() })),
    el("div", { class: "leg-figs" },
      fig(t("leg.qty"), qty(l.held)),
      fig(t("leg.entry"), px(entry)),
      fig(t("leg.mark"), px(mark)),
      // A spot leg's P&L comes from its cost: unknown without it.
      fig(t("leg.pnl"), v && (!spot || entry) ? signed(v.upnl) : "—", v && (!spot || entry) ? pnlClass(v.upnl) : "")),
    l.stop ? bracket(l.stop, entry, mark) : el("div", { class: "nostop", text: spot ? t("leg.nostop") : "—" }));
}

function fig(k, v, cls) {
  return el("div", {}, el("div", { class: "k", text: k }), el("div", { class: "v " + (cls || ""), text: v }));
}

// The exchange's stop bracket around the price: where the stops sit, where
// the entry was, where the price is now.
function bracket(stop, entry, mark) {
  const pts = [stop.down, stop.up, entry, mark].filter((x) => x > 0);
  let lo = Math.min(...pts), hi = Math.max(...pts);
  const pad = (hi - lo) * 0.06 || hi * 0.01;
  lo -= pad; hi += pad;
  const at = (x) => ((x - lo) / (hi - lo)) * 100;
  const b = el("div", { class: "bracket", title: t("leg.stop") + " " + px(stop.down) + " … " + px(stop.up) });
  b.append(el("div", { class: "rail" }));
  const safe = el("div", { class: "safe" });
  safe.style.left = at(stop.down) + "%"; safe.style.width = (at(stop.up) - at(stop.down)) + "%";
  b.append(safe);
  for (const s of [stop.down, stop.up]) { const k = el("div", { class: "tick" }); k.style.left = at(s) + "%"; b.append(k); }
  if (entry > 0) { const k = el("div", { class: "tick" }); k.style.left = at(entry) + "%"; k.style.background = "var(--ink-2)"; b.append(k); }
  if (mark > 0) { const m = el("div", { class: "mark" }); m.style.left = at(mark) + "%"; b.append(m); }
  const l1 = el("div", { class: "lbl l", text: t("leg.stop") + " " + px(stop.down) }); l1.style.left = at(stop.down) + "%";
  const l2 = el("div", { class: "lbl r", text: px(stop.up) }); l2.style.left = at(stop.up) + "%";
  b.append(l1, l2);
  return b;
}

function venueCard(b, snap) {
  const stale = (snap.stale || []).includes(b.exchange);
  const st = ((S.ov && S.ov.states) || []).find((s) => s.exchange === b.exchange);
  return el("div", { class: "venue" + (stale ? " stale" : "") },
    el("div", { class: "head" }, logo(b.exchange), el("span", { class: "name", text: exName(b.exchange) }), stale ? el("span", { class: "chip no", text: t("ov.stale") }) : null),
    el("div", { class: "eq", text: nf(b.equity) }),
    el("div", { class: "kv" }, t("v.available"), el("b", { text: nf(b.available) })),
    b.spot_free !== undefined && b.spot_free !== null ? el("div", { class: "kv" }, t("v.spot"), el("b", { text: nf(b.spot_free) })) : null,
    el("div", { class: "kv" }, t("v.upnl"), el("b", { class: pnlClass(b.upnl), text: signed(b.upnl) })),
    st ? permChips(st.perms) : null);
}

function permChips(p) {
  if (!p) return null;
  return el("div", { class: "chips" },
    el("span", { class: "chip " + (p.trade ? "yes" : "bad"), text: t("perm.trade") }),
    el("span", { class: "chip " + (p.spot ? "yes" : "no"), text: t("perm.spot") }),
    el("span", { class: "chip " + (p.withdraw ? "bad" : "yes"), text: p.withdraw ? t("perm.withdraw") : t("perm.nowithdraw") }),
    el("span", { class: "chip " + (p.ip_bound ? "yes" : "no"), text: p.ip_bound ? t("perm.ip") : t("perm.noip") }));
}

async function control(cmd) {
  try { const r = await api("POST", "/api/control", { cmd }); toast(r.text); }
  catch (e) { toast(e.message, true); }
  setTimeout(tick, 400);
}

async function closeAll() {
  const yes = await dialog({ title: t("ov.closeall.q"), text: t("ov.closeall.d"), ok: t("ov.closeall.ok"), danger: true });
  if (yes) control("close-all");
}

function stoppedView(ov) {
  const missing = ov.missing || [];
  const items = [["api_key", t("ov.todo.api"), "keys"], ["exchanges", t("ov.todo.ex"), "keys"]];
  for (const x of (S.set && S.set.settings.exchanges) || []) items.push(["key:" + x, t("ov.todo.key", exName(x)), "keys"]);
  for (const m of missing) if (!items.some((i) => i[0] === m)) items.push([m, m, "keys"]);
  const out = [el("h1", { text: t("ov.todo") }), el("div", { class: "sp" })];
  if (ov.error) out.push(el("div", { class: "msg err" }, el("b", { text: t("ov.error") }), " ", ov.error), el("div", { class: "sp" }));
  out.push(el("div", { class: "todo" },
    ...items.map(([k, label, tab]) => {
      const done = !missing.includes(k);
      return el("div", { class: "item" + (done ? " done" : "") }, el("span", { class: "tick" }), el("span", { class: "grow", text: label }),
        done ? null : el("button", { class: "btn small", type: "button", text: t("ov.fix"), onclick: () => go(tab) }));
    }),
    el("div", { class: "row" }, (() => { const b = applyButton(t("ov.start")); b.className = "btn primary"; b.disabled = missing.length > 0; return b; })())));
  return out;
}

// ------------------------------------------------------------------ journal

function eventText(e) {
  switch (e.type) {
    case "accepted": return t("ev.accepted", e.plan);
    case "rejected": return t("ev.rejected", e.plan, [t("r." + e.reason), e.detail].filter(Boolean).join(" — "));
    case "done": return t("ev.done", e.plan, [t("o." + e.outcome), e.detail].filter(Boolean).join(" — "));
    case "order": return t("ev.order", exName(e.exchange), e.symbol, t("side." + e.side), qty(e.filled), qty(e.qty), px(e.avg_px)) + " · " + t("s." + e.status) + (e.error ? " · " + e.error : "");
    case "leg_lost": return t("ev.leg_lost", e.pos, e.leg);
    case "alert": return (e.code ? e.code + ": " : "") + e.text;
    default: return e.type;
  }
}

function eventsList(list) {
  if (!list.length) return el("div", { class: "empty", text: t("j.empty") });
  return el("div", { class: "events" }, ...list.map((e) => {
    const lvl = e.type === "alert" ? e.level : e.type === "leg_lost" ? "critical" : e.type === "rejected" ? "warn" : "";
    const kind = { accepted: "plan", rejected: "plan", done: "plan", order: "order", alert: "alert", leg_lost: "leg_lost" }[e.type] || e.type;
    return el("div", { class: "event " + (lvl || "") },
      el("span", { class: "t", text: hhmmss(e.ts_ms) }),
      el("span", { class: "kind", text: t("k." + kind) }),
      el("span", { class: "text", text: eventText(e) }));
  }));
}

function journalView() {
  const ev = ((S.ov && S.ov.events) || []).filter((e) => e.type !== "snapshot");
  return [el("h2", {}, t("tab.journal"), el("span", { class: "count", text: String(ev.length) })), eventsList(ev)];
}

// ------------------------------------------------------------------ keys

async function reloadSettings() { S.set = await api("GET", "/api/settings"); }

async function saveSettings(patch) {
  const s = Object.assign({}, S.set.settings, patch);
  await api("PUT", "/api/settings", { server_url: s.server_url, limits: s.limits, exchanges: s.exchanges });
  await reloadSettings();
}

function keysView() {
  if (!S.set) return [];
  const st = S.set;
  const apiInput = el("input", { type: "password", autocomplete: "off", placeholder: st.keys && st.keys.api_key ? "••••••••" : "" });
  const server = el("input", { type: "text", value: st.settings.server_url, spellcheck: "false" });
  const out = [];
  out.push(el("section", {}, el("div", { class: "card" },
    el("h3", { text: t("keys.api.h") }),
    el("div", { class: "muted", text: t("keys.api.d") }),
    el("label", { class: "field" }, el("span", {}, t("keys.api"), " · ", el("span", { class: "hint", text: st.keys && st.keys.api_key ? t("keys.set") : t("keys.unset") })), apiInput),
    el("details", {}, el("summary", { class: "muted", text: t("keys.advanced") }), el("div", { class: "sp" }), el("label", { class: "field" }, t("keys.server"), server)),
    el("div", { class: "row" }, el("button", { class: "btn primary", type: "button", text: t("keys.save"), onclick: async () => {
      try {
        if (apiInput.value.trim()) await api("PUT", "/api/keys/api", { key: apiInput.value });
        if (server.value.trim() !== st.settings.server_url) await saveSettings({ server_url: server.value.trim() });
        await reloadSettings(); toast(t("saved")); renderMain(); tick();
      } catch (e) { toast(e.message, true); }
    } })))));
  out.push(el("section", {}, el("h2", {}, t("ov.venues")), el("div", { class: "keys" }, ...st.all_exchanges.map((x) => keyCard(x)))));
  return out;
}

function keyCard(x) {
  const st = S.set;
  const hint = st.keys && st.keys.exchanges[x];
  const traded = st.settings.exchanges.includes(x);
  const pass = st.passphrase.includes(x);
  const box = el("input", { type: "checkbox", checked: traded, disabled: !hint && !traded });
  box.addEventListener("change", async () => {
    const list = st.settings.exchanges.filter((e) => e !== x);
    if (box.checked) list.push(x);
    try { await saveSettings({ exchanges: list }); toast(t("saved")); tick(); } catch (e) { toast(e.message, true); box.checked = !box.checked; }
    renderMain();
  });
  const open = !!S.open[x];
  const head = el("div", { class: "key-head" }, logo(x),
    el("div", {}, el("div", { class: "name", text: exName(x) }), el("div", { class: "state", text: hint ? t("keys.key", hint) : t("keys.nokey") })),
    el("span", { class: "grow" }),
    el("label", { class: "toggle" }, box, el("span", { class: "sw" }), t("keys.trade")),
    el("button", { class: "btn small", type: "button", text: hint ? t("keys.change") : t("keys.edit"), onclick: () => { S.open[x] = !open; renderMain(); } }));
  if (!open) return el("div", { class: "key" }, head, checkResult(x));
  const k = el("input", { type: "text", autocomplete: "off", spellcheck: "false" });
  const s = el("input", { type: "password", autocomplete: "off" });
  const p = pass ? el("input", { type: "password", autocomplete: "off" }) : null;
  const fields = () => ({ key: k.value, secret: s.value, passphrase: p ? p.value : "" });
  const body = el("div", { class: "key-body" },
    el("div", { class: "how" }, t("how." + x), " ", t("keys.common")),
    el("div", { class: pass ? "grid3" : "grid2" },
      el("label", { class: "field" }, t("keys.k"), k),
      el("label", { class: "field" }, t("keys.s"), s),
      p ? el("label", { class: "field" }, t("keys.p"), p) : null),
    el("div", { class: "row" },
      el("button", { class: "btn", type: "button", text: t("keys.check"), onclick: () => runCheck(x, k.value.trim() ? fields() : undefined) }),
      el("button", { class: "btn primary", type: "button", text: t("keys.save"), onclick: async () => {
        try {
          await api("PUT", "/api/keys/" + x, fields());
          k.value = s.value = ""; if (p) p.value = "";
          await reloadSettings(); S.open[x] = false; toast(t("keys.saved")); renderMain(); runCheck(x); tick();
        } catch (e) { toast(e.message, true); }
      } }),
      hint && !traded ? el("button", { class: "btn danger", type: "button", text: t("keys.del"), onclick: async () => {
        try { await api("DELETE", "/api/keys/" + x, {}); await reloadSettings(); renderMain(); } catch (e) { toast(e.message, true); }
      } }) : null),
    checkResult(x));
  return el("div", { class: "key" }, head, body);
}

async function runCheck(x, given) {
  S.checks[x] = { pending: true };
  renderMain();
  try { S.checks[x] = await api("POST", "/api/check/" + x, given); }
  catch (e) { S.checks[x] = { error: e.message }; }
  if (S.tab === "keys") renderMain();
}

function checkResult(x) {
  const c = S.checks[x];
  if (!c) return null;
  const wrap = (...k) => el("div", { class: "key-body" }, ...k);
  if (c.pending) return wrap(el("div", { class: "muted", text: t("keys.checking") }));
  return wrap(
    c.ok ? el("div", { class: "msg ok", text: t("keys.ok") }) : el("div", { class: "msg err" }, el("b", { text: t("keys.refused") }), el("div", { text: c.error })),
    c.perms ? permChips(c.perms) : null,
    c.available !== undefined && c.available !== null
      ? el("div", { class: "row muted" }, t("v.equity") + " " + nf(c.equity), " · ", t("v.available") + " " + nf(c.available), c.spot_free !== null && c.spot_free !== undefined ? " · " + t("v.spot") + " " + nf(c.spot_free) : "")
      : null,
    c.warnings && c.warnings.length ? el("div", { class: "msg warn" }, el("ul", {}, ...c.warnings.map((w) => el("li", { text: w })))) : null);
}

// ------------------------------------------------------------------ limits

function limitsView() {
  if (!S.set) return [];
  const l = S.set.settings.limits;
  const inp = (v, step) => el("input", { type: "number", value: String(v), step: step || "any", min: "0" });
  const f = {
    max_leg_usdt: inp(l.max_leg_usdt), max_total_usdt: inp(l.max_total_usdt), max_positions: inp(l.max_positions, "1"),
    max_leverage: inp(l.max_leverage, "0.5"), daily_loss_usdt: inp(l.daily_loss_usdt),
  };
  const row = (key, label, hint) => el("label", { class: "field" }, label, f[key], hint ? el("span", { class: "hint", text: hint }) : null);
  return [el("div", { class: "limits" },
    el("div", {}, el("h1", { text: t("lim.h") }), el("p", { class: "sub", text: t("lim.d") })),
    el("div", { class: "card" },
      el("div", { class: "grid2" }, row("max_leg_usdt", t("lim.leg"), t("lim.leg.d")), row("max_total_usdt", t("lim.total"), t("lim.total.d"))),
      el("div", { class: "grid2" }, row("max_positions", t("lim.pos")), row("max_leverage", t("lim.lev"), t("lim.lev.d"))),
      row("daily_loss_usdt", t("lim.day"), t("lim.day.d")),
      el("div", { class: "row" }, el("button", { class: "btn primary", type: "button", text: t("lim.save"), onclick: async () => {
        const limits = {
          max_leg_usdt: Number(f.max_leg_usdt.value), max_total_usdt: Number(f.max_total_usdt.value),
          max_positions: Math.round(Number(f.max_positions.value)), max_leverage: Number(f.max_leverage.value),
          daily_loss_usdt: Number(f.daily_loss_usdt.value),
        };
        try { await saveSettings({ limits }); toast(t("saved")); tick(); } catch (e) { toast(e.message, true); }
      } }))))];
}

// ------------------------------------------------------------------ security

function securityView() {
  if (!S.set) return [];
  const st = S.set;
  const cur = el("input", { type: "password", autocomplete: "current-password" });
  const nw = el("input", { type: "password", autocomplete: "new-password" });
  const nw2 = el("input", { type: "password", autocomplete: "new-password" });
  const auto = !!st.auto;
  return [
    el("section", {}, el("div", { class: "card" },
      el("h3", { text: t("sec.mode.h") }),
      el("div", { class: "msg", text: auto ? t("sec.mode.auto") : t("sec.mode.manual") }),
      el("div", { class: "mode" },
        el("div", {}, el("b", { text: t("mode.auto") }), el("div", { class: "muted", text: st.auto_available ? t("mode.auto.d") : t("mode.auto.off") })),
        el("div", {}, el("b", { text: t("mode.manual") }), el("div", { class: "muted", text: t("mode.manual.d") }))),
      el("div", { class: "row" }, el("button", { class: "btn", type: "button", disabled: !auto && !st.auto_available, text: t("sec.mode.change") + ": " + (auto ? t("mode.manual") : t("mode.auto")), onclick: async () => {
        const pw = await dialog({ title: t("sec.confirm"), password: true, ok: t("confirm") });
        if (pw === null) return;
        try { await api("POST", "/api/mode", { auto: !auto, password: pw }); await reloadSettings(); toast(t("saved")); renderMain(); } catch (e) { toast(e.message, true); }
      } })))),
    el("section", {}, el("div", { class: "card" },
      el("h3", { text: t("sec.pw.h") }),
      el("div", { class: "grid3" }, el("label", { class: "field" }, t("sec.pw.cur"), cur), el("label", { class: "field" }, t("sec.pw.new"), nw), el("label", { class: "field" }, t("setup.pw2"), nw2)),
      el("div", { class: "muted", text: t("setup.pw.hint", st.min_password) }),
      el("div", { class: "row" }, el("button", { class: "btn primary", type: "button", text: t("sec.pw.go"), onclick: async () => {
        if (nw.value !== nw2.value) { toast(t("setup.mismatch"), true); return; }
        try { await api("POST", "/api/password", { current: cur.value, new: nw.value }); cur.value = nw.value = nw2.value = ""; toast(t("sec.pw.done")); } catch (e) { toast(e.message, true); }
      } })))),
    el("section", {}, el("div", { class: "card" },
      el("h3", { text: t("sec.remote.h") }),
      el("div", { class: "muted", text: t("sec.remote.d") }),
      el("pre", { class: "code", text: "ssh -N -L 8787:127.0.0.1:8787 user@your-server" }))),
    el("section", {}, el("div", { class: "card" },
      el("h3", { text: t("sec.store.h") }),
      el("div", { class: "muted", text: t("sec.store.d") }))),
  ];
}

// ------------------------------------------------------------------ start

document.documentElement.lang = lang;
tick();
setInterval(tick, 2000);
