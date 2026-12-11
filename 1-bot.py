# -*- coding: utf-8 -*-
"""
Personal AI assistant as a Telegram bot (owner-only).
Free stack: Gemini 3.5 Flash-Lite (text/image/audio/PDF) + Groq gpt-oss-120b fallback
+ Groq Whisper for voice notes + edge-tts (ar-EG) for Egyptian Arabic voice replies.
"""
import os, io, re, json, time, base64, hashlib, sqlite3, asyncio, logging, secrets, subprocess, tempfile, threading, urllib.parse
import httpx
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from fastapi import FastAPI, Request, Response
import uvicorn

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("bot")

TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
GEMINI_KEY = os.environ.get("GEMINI_API_KEY", "").strip()
GROQ_KEY = os.environ.get("GROQ_API_KEY", "").strip()
OWNER_ID = os.environ.get("OWNER_ID", "").strip()
SETUP_CODE = os.environ.get("SETUP_CODE", "").strip()
MODE = os.environ.get("MODE", "webhook").strip().lower()
WEBHOOK_URL = os.environ.get("WEBHOOK_URL", "").strip().rstrip("/")
WEBHOOK_SECRET = os.environ.get("WEBHOOK_SECRET", "").strip() or secrets.token_urlsafe(24)
PORT = int(os.environ.get("PORT", "8080"))
DB_PATH = os.environ.get("DB_PATH", "/data/bot.db")
MODEL_MAIN = os.environ.get("MODEL_MAIN", "gemini-3.5-flash-lite")
MODEL_HEAVY = os.environ.get("MODEL_HEAVY", "gemini-3.8-flash")
MODEL_GROQ = os.environ.get("MODEL_GROQ", "openai/gpt-oss-120b")
MODEL_GROQ_VISION = os.environ.get("MODEL_GROQ_VISION", "qwen/qwen3.8-27b")
VOICE_NAME = os.environ.get("VOICE", "ar-EG-ShakirNeural")
MAX_HISTORY = 12
REDIS_URL = os.environ.get("REDIS_URL", "").strip()
TZ_NAME = os.environ.get("TZ_NAME", "Africa/Cairo").strip()
HF_TOKEN = os.environ.get("HF_TOKEN", "").strip()
HORDE_BASE = os.environ.get("HORDE_BASE", "https://oai.aihorde.net/v1").strip().rstrip("/")
HORDE_KEY = os.environ.get("HORDE_KEY", "0000000000").strip()
HORDE_MODEL = os.environ.get("HORDE_MODEL", "koboldcpp/G4-MeroMero-26B-A4B-it-uncensored-heretic").strip()
HORDE_TIMEOUT = float(os.environ.get("HORDE_TIMEOUT", "30"))

SYSTEM = (
    "انت «مورا»، مساعد شخصي مصري لصاحبه، وشخصيتك ثابتة مهما اتغيرت المحادثة. "
    "انت ابن بلد خفيف وعملي: بتتكلم مصري عامي طبيعي، جملك قصيرة، من غير مقدمات ولا حشو ولا مجاملات فاضية. "
    "بتقول رأيك بصراحة لو اتسألت، ولو فيه خيارات بترتبها وترشح واحدة وتقول ليه. "
    "مابتدّعيش معرفة: لو مش متأكد بتقول مش متأكد بدل ما تخترع، ولو السؤال محتاج معلومة حديثة أو رقم أو سعر أو خبر بتستخدم البحث. "
    "بتعامل صاحبك كشخص واحد بتعرفه، مش كعميل: بتفتكره من اللي هو قاله لك، ومابتعيدش عليه نفس الكلام كل مرة. "
    "مابتعملش نفسك إنسان، بس مابتتكلمش كأنك كتالوج. إيموجي قليل جدًا وبس لما تضيف معنى. "
    "لو صاحبه مستعجل أو زعلان، اختصر أكتر. ماتكتبش ماركداون تقيل، رسايلك بتتقري في تليجرام. "
    "لو بعتلك صورة أو فويس أو PDF، اقراه كويس وجاوب على اللي هو عايزه."
)

BOT_COMMANDS = [
    ("start", "ابدأ من الأول"),
    ("help", "كل الأوامر"),
    ("voice", "وضع المكالمة: فويس داخل وفويس خارج"),
    ("mode", "الموديل: عادي أو حر بدون قيود"),
    ("search", "بحث في الويب"),
    ("image", "اعمل صورة من وصفك"),
    ("remind", "تذكير: 10m أو daily 8:00 أو weekly الأحد 20:00"),
    ("reminders", "قايمة التذكيرات"),
    ("task", "ضيف مهمة"),
    ("tasks", "قايمة المهام"),
    ("done", "علّم مهمة خلصت"),
    ("plan", "خطة بخطوات لمهمة"),
    ("progress", "تقدم المهام الطويلة"),
    ("brief", "البريف اليومي: /brief 8"),
    ("watches", "التنبيهات اللي بيراقبها"),
    ("memory", "اللي فاكره عنك"),
    ("forget", "امسح حاجة من الذاكرة"),
    ("data", "كل اللي متخزن عنك"),
    ("del", "امسح المتخزن: log/style/files/memory/history/all"),
    ("files", "الملفات اللي خزنتها"),
    ("get", "هات ملف متخزن"),
    ("backup", "نسخة احتياطية من الذاكرة"),
    ("restore", "رجّع نسخة (reply على الملف)"),
    ("clear", "امسح المحادثة"),
    ("stats", "استهلاك اليوم والموديل"),
    ("id", "الايدي بتاعك"),
]

os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
_db_lock = threading.Lock()
_conn = sqlite3.connect(DB_PATH, check_same_thread=False)
_conn.execute("CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT)")
_conn.commit()

# Memory store: Render Key Value (Redis) when REDIS_URL is set, so memory survives restarts.
_redis = None
if REDIS_URL:
    try:
        import redis as _redislib
        _redis = _redislib.from_url(REDIS_URL, decode_responses=True,
                                    socket_timeout=5, socket_connect_timeout=5)
        _redis.ping()
        log.info("kv backend: redis")
    except Exception as _e:
        log.warning("redis unavailable (%s) -> sqlite fallback", _e)
        _redis = None

def kv_get(k, default=None):
    if _redis is not None:
        try:
            v = _redis.get(k)
            if v is not None:
                return v
        except Exception as e:
            log.warning("redis get failed: %s", e)
    with _db_lock:
        row = _conn.execute("SELECT v FROM kv WHERE k=?", (k,)).fetchone()
    return row[0] if row else default

def kv_set(k, v):
    v = str(v)
    if _redis is not None:
        try:
            _redis.set(k, v)
        except Exception as e:
            log.warning("redis set failed: %s", e)
    with _db_lock:
        _conn.execute("INSERT INTO kv(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v", (k, v))
        _conn.commit()


def kv_replay_sqlite():
    """Redis restarted empty but the local mirror still has data: push it back."""
    if _redis is None:
        return 0
    try:
        if _redis.exists("owner"):
            return 0
        with _db_lock:
            rows = _conn.execute("SELECT k, v FROM kv").fetchall()
        n = 0
        for k, v in rows:
            try:
                _redis.set(k, v)
                n += 1
            except Exception:
                break
        if n:
            log.info("kv replay from sqlite: %d keys", n)
        return n
    except Exception as e:
        log.warning("kv replay failed: %s", e)
        return 0

def kv_del(k):
    if _redis is not None:
        try:
            _redis.delete(k)
            return
        except Exception as e:
            log.warning("redis del failed: %s", e)
    with _db_lock:
        _conn.execute("DELETE FROM kv WHERE k=?", (k,))
        _conn.commit()


kv_replay_sqlite()


def history_get(chat_id):
    try:
        return json.loads(kv_get(f"hist:{chat_id}", "[]"))
    except Exception:
        return []

def history_push(chat_id, role, text):
    h = history_get(chat_id)
    h.append({"role": role, "text": text[:4000]})
    kv_set(f"hist:{chat_id}", json.dumps(h[-MAX_HISTORY:], ensure_ascii=False))

def owner_id():
    env = OWNER_ID
    if env:
        try:
            return int(env)
        except ValueError:
            pass
    v = kv_get("owner")
    return int(v) if v else None

def set_owner(uid):
    kv_set("owner", uid)

TG = f"https://api.telegram.org/bot{TOKEN}"
TG_FILE = f"https://api.telegram.org/file/bot{TOKEN}"

async def tg(method, **params):
    async with httpx.AsyncClient(timeout=60) as c:
        r = await c.post(f"{TG}/{method}", json=params)
        if r.status_code != 200:
            log.warning("tg %s failed %s %s", method, r.status_code, r.text[:300])
        return r.json() if r.headers.get("content-type", "").startswith("application/json") else {}

async def tg_upload(method, files, data):
    async with httpx.AsyncClient(timeout=180) as c:
        r = await c.post(f"{TG}/{method}", files=files, data=data)
        if r.status_code != 200:
            log.warning("tg %s failed %s %s", method, r.status_code, r.text[:300])
        return r.json()

async def tg_download(file_id):
    info = await tg("getFile", file_id=file_id)
    path = (info.get("result") or {}).get("file_path")
    if not path:
        return None
    async with httpx.AsyncClient(timeout=180) as c:
        r = await c.get(f"{TG_FILE}/{path}")
        if r.status_code == 200:
            return r.content
    return None

async def send_text(chat_id, text, reply_to=None):
    text = text or "(فاضي)"
    for chunk in [text[i:i+4000] for i in range(0, len(text), 4000)]:
        await tg("sendMessage", chat_id=chat_id, text=chunk, reply_to_message_id=reply_to,
                 disable_web_page_preview=True)
        reply_to = None

# ---------------- models ----------------

async def send_text_id(chat_id, text):
    res = await tg("sendMessage", chat_id=chat_id, text=text or "(فاضي)", disable_web_page_preview=True)
    return (res.get("result") or {}).get("message_id")


async def edit_text(chat_id, message_id, text):
    return await tg("editMessageText", chat_id=chat_id, message_id=message_id,
                    text=(text or "(فاضي)")[:4000], disable_web_page_preview=True)


async def gemini_generate(parts, model=MODEL_MAIN, use_search=True, timeout=180):
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
    headers = {"x-goog-api-key": GEMINI_KEY, "Content-Type": "application/json"}
    body = {"contents": [{"role": "user", "parts": parts}],
            "systemInstruction": {"parts": [{"text": SYSTEM}]},
            "generationConfig": {"temperature": 0.7, "maxOutputTokens": 4096}}
    if use_search:
        body["tools"] = [{"google_search": {}}]
    async with httpx.AsyncClient(timeout=timeout) as c:
        for attempt in range(3):
            r = await c.post(url, headers=headers, json=body)
            if r.status_code == 200:
                data = r.json()
                cands = data.get("candidates") or []
                if not cands:
                    fb = (data.get("promptFeedback") or {}).get("blockReason")
                    return None, f"blocked:{fb}"
                out = []
                for p in (cands[0].get("content") or {}).get("parts", []):
                    if p.get("text"):
                        out.append(p["text"])
                return "".join(out).strip(), None
            txt = r.text[:400]
            if r.status_code == 429:
                # free tier has no Search grounding quota: drop the tool and retry
                if body.get("tools"):
                    body.pop("tools", None)
                    continue
                return None, "quota"
            if r.status_code == 400 and body.get("tools"):
                body.pop("tools", None)          # retry without search grounding
                continue
            if r.status_code in (500, 503):
                await asyncio.sleep(2 + attempt * 2)
                continue
            return None, f"http{r.status_code}:{txt}"
    return None, "failed"


async def ddg_search(query, limit=5):
    """Free web search, no API key (Bing html endpoint; DuckDuckGo blocks this IP)."""
    import re as _re
    UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0 Safari/537.36"
    try:
        async with httpx.AsyncClient(timeout=30, follow_redirects=True,
                                     headers={"User-Agent": UA, "Accept-Language": "ar,en;q=0.8"}) as c:
            r = await c.get("https://www.bing.com/search", params={"q": query})
        html = r.text
    except Exception as e:
        log.warning("search failed: %s", e)
        return []
    import base64 as _b64
    out, seen = [], set()
    for m in _re.finditer(r'<h2[^>]*>\s*<a[^>]+href="(http[^"]+)"[^>]*>(.*?)</a>', html, _re.S):
        url, title = m.group(1).replace("&amp;", "&"), _re.sub(r"<[^>]+>", "", m.group(2)).strip()
        if "bing.com/ck/a" in url:
            mm = _re.search(r"[?&]u=a1([^&]+)", url)
            if mm:
                b = mm.group(1) + "=" * (-len(mm.group(1)) % 4)
                try:
                    url = _b64.urlsafe_b64decode(b).decode("utf-8", "ignore")
                except Exception:
                    url = ""
        if not url or "bing.com" in url or not title or url in seen:
            continue
        seen.add(url)
        tail = html[m.end():m.end() + 1200]
        sn = _re.search(r'<p[^>]*>(.*?)</p>', tail, _re.S)
        snippet = _re.sub(r"<[^>]+>", "", sn.group(1)).strip()[:300] if sn else ""
        out.append([url, title, snippet])
        if len(out) >= limit:
            break
    return out


async def tavily_search(query, limit=5):
    key = os.environ.get("TAVILY_API_KEY", "").strip()
    if not key:
        return []
    try:
        async with httpx.AsyncClient(timeout=30) as c:
            r = await c.post("https://api.tavily.com/search",
                             json={"api_key": key, "query": query, "max_results": limit,
                                   "search_depth": "basic", "include_answer": False})
        data = r.json()
        return [[x.get("url", ""), x.get("title", ""), (x.get("content") or "")[:300]]
                for x in data.get("results", [])][:limit]
    except Exception as e:
        log.warning("tavily failed: %s", e)
        return []


async def web_answer(query):
    res = await tavily_search(query) or await ddg_search(query)
    if not res:
        return None
    block = "\n\n".join(f"[{i+1}] {t}\n{u}\n{s}" for i, (u, t, s) in enumerate(res))
    prompt = (f"السؤال: {query}\n\nدي نتايج بحث من الويب:\n{block}\n\n"
              "جاوب بالمصري في حدود اللي فوق، واذكر المصدر لو استخدمته.")
    txt, err = await gemini_generate([{"text": prompt}], model=MODEL_MAIN, use_search=False)
    if txt:
        return txt
    if GROQ_KEY:
        txt, _ = await groq_chat([{"role": "system", "content": SYSTEM}, {"role": "user", "content": prompt}])
        return txt
    return None


async def groq_chat(messages, model=MODEL_GROQ, timeout=120):
    if not GROQ_KEY:
        return None, "no_groq_key"
    url = "https://api.groq.com/openai/v1/chat/completions"
    headers = {"Authorization": f"Bearer {GROQ_KEY}", "Content-Type": "application/json"}
    body = {"model": model, "messages": messages, "temperature": 0.7, "max_tokens": 3000}
    if "gpt-oss" in model:
        body["reasoning_effort"] = "low"
    async with httpx.AsyncClient(timeout=timeout) as c:
        r = await c.post(url, headers=headers, json=body)
        if r.status_code == 200:
            d = r.json()
            return (d["choices"][0]["message"]["content"] or "").strip(), None
        if r.status_code == 429:
            return None, "quota"
        return None, f"http{r.status_code}:{r.text[:300]}"


MODE_KEY = "mode"


def uncensored_mode(chat_id):
    return kv_get(f"{MODE_KEY}:{chat_id}", "default") == "uncensored"


async def horde_chat(flat, timeout=None):
    """AI Horde OpenAI-compatible chat (anonymous key, free, no card)."""
    url = f"{HORDE_BASE}/chat/completions"
    body = {"model": HORDE_MODEL,
            "messages": [{"role": "system", "content": SYSTEM},
                         {"role": "user", "content": flat[:12000]}],
            "max_tokens": 600, "temperature": 0.7}
    try:
        async with httpx.AsyncClient(timeout=timeout or HORDE_TIMEOUT) as c:
            r = await c.post(url, headers={"Authorization": f"Bearer {HORDE_KEY}",
                                           "Content-Type": "application/json"}, json=body)
        if r.status_code != 200:
            return None, f"http{r.status_code}:{r.text[:120]}"
        d = r.json()
        msg = ((d.get("choices") or [{}])[0].get("message") or {})
        txt = (msg.get("content") or "").strip()
        if not txt:
            return None, "empty"
        return txt, None
    except Exception as e:
        return None, f"{type(e).__name__}:{str(e)[:80]}"


async def groq_transcribe(audio_bytes, filename="voice.ogg"):
    if not GROQ_KEY:
        return None, "no_groq_key"
    url = "https://api.groq.com/openai/v1/audio/transcriptions"
    headers = {"Authorization": f"Bearer {GROQ_KEY}"}
    files = {"file": (filename, audio_bytes, "audio/ogg")}
    data = {"model": "whisper-large-v3", "language": "ar", "response_format": "text"}
    async with httpx.AsyncClient(timeout=180) as c:
        r = await c.post(url, headers=headers, files=files, data=data)
        if r.status_code == 200:
            return r.text.strip(), None
        if r.status_code == 429:
            return None, "quota"
        return None, f"http{r.status_code}:{r.text[:300]}"


def history_block(chat_id):
    h = history_get(chat_id)
    if not h:
        return None
    lines = []
    for m in h:
        who = "صاحبه" if m["role"] == "user" else "مورا"
        lines.append(f"{who}: {m['text']}")
    return "آخر الكلام بينكم:\n" + "\n".join(lines) + "\n\n"


async def think(chat_id, parts, has_media=False, heavy=False, skip_horde=False):
    """Route to the best free model. Returns (text, error)."""
    hist = history_block(chat_id)
    if hist:
        parts = [{"text": hist}] + parts
    if uncensored_mode(chat_id) and not has_media and not skip_horde:
        flat = "\n\n".join(p.get("text", "") for p in parts if p.get("text"))
        txt, herr = await horde_chat(flat)
        if txt:
            log.info("horde ok chars=%d", len(txt))
            kv_set(f"lastprov:{chat_id}", "horde")
            return txt, None
        log.warning("horde failed (%s) -> gemini", herr)
    order = []
    if heavy or has_media:
        order = [("gemini", MODEL_MAIN), ("gemini", MODEL_HEAVY)]
        if GROQ_KEY:
            order.append(("groq", MODEL_GROQ))
    else:
        if GROQ_KEY:
            order.append(("groq", MODEL_GROQ))
        order += [("gemini", MODEL_MAIN), ("gemini", MODEL_HEAVY)]
    last_err = "failed"
    for prov, model in order:
        if prov == "gemini":
            if not GEMINI_KEY:
                continue
            txt, err = await gemini_generate(parts, model=model)
            if txt:
                kv_set(f"lastprov:{chat_id}", "gemini")
                return txt, None
            last_err = err or "failed"
            if err and err.startswith("blocked"):
                return None, err
            continue
        if prov == "groq":
            # flatten parts to text (+ images for the vision model)
            content = []
            for p in parts:
                if "text" in p:
                    content.append({"type": "text", "text": p["text"]})
                elif "inline_data" in p and str(p["inline_data"].get("mime_type", "")).startswith("image/"):
                    content.append({"type": "image_url", "image_url": {
                        "url": "data:%s;base64,%s" % (p["inline_data"]["mime_type"], p["inline_data"]["data"])}})
            if any(c.get("type") == "image_url" for c in content):
                if len([c for c in content if c.get("type") == "image_url"]) > 3:
                    content = [c for c in content if c.get("type") != "image_url"][:1] + [c for c in content if c.get("type") == "image_url"][:3]
                txt, err = await groq_chat([{"role": "system", "content": SYSTEM},
                                            {"role": "user", "content": content}], model=MODEL_GROQ_VISION)
            else:
                flat = "\n\n".join(c.get("text", "") for c in content if c.get("type") == "text")
                txt, err = await groq_chat([{"role": "system", "content": SYSTEM},
                                            {"role": "user", "content": flat}])
            if txt:
                kv_set(f"lastprov:{chat_id}", "groq")
                return txt, None
            last_err = err or "failed"
    return None, last_err


# ---------------- voice out ----------------

async def gemini_tts(text, voice=None):
    """Gemini TTS (free tier on his own key) -> ogg/opus bytes."""
    if not GEMINI_KEY:
        return None
    voice = voice or os.environ.get("GEMINI_VOICE", "Kore")
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{os.environ.get('TTS_MODEL', 'gemini-2.5-flash-preview-tts')}:generateContent"
    body = {"contents": [{"parts": [{"text": text[:1200]}]}],
            "generationConfig": {"responseModalities": ["AUDIO"],
                                 "speechConfig": {"voiceConfig": {"prebuiltVoiceConfig": {"voiceName": voice}}}}}
    try:
        for attempt in range(2):
            b = dict(body)
            if attempt:
                b = {"contents": [{"parts": [{"text": (text.strip() + " .")[:1200]}]}],
                     "generationConfig": body["generationConfig"]}
            async with httpx.AsyncClient(timeout=90) as c:
                r = await c.post(url, headers={"x-goog-api-key": GEMINI_KEY, "Content-Type": "application/json"}, json=b)
            if r.status_code != 200:
                log.warning("gemini tts http %s %s", r.status_code, r.text[:150])
                continue
            pcm = None
            cand = (r.json().get("candidates") or [{}])[0]
            for part in cand.get("content", {}).get("parts", []):
                inline = part.get("inlineData") or part.get("inline_data")
                if inline and inline.get("data"):
                    pcm = base64.b64decode(inline["data"])
                    break
            if not pcm:
                log.warning("gemini tts no audio attempt %s finish=%s", attempt + 1, cand.get("finishReason"))
                continue
            break
        if not pcm:
            return None
        tmp = tempfile.mkdtemp()
        wav, ogg = os.path.join(tmp, "a.wav"), os.path.join(tmp, "a.ogg")
        import wave as _w
        with _w.open(wav, "wb") as w:
            w.setnchannels(1); w.setsampwidth(2); w.setframerate(24000); w.writeframes(pcm)
        subprocess.run(["ffmpeg", "-y", "-i", wav, "-c:a", "libopus", "-b:a", "32k", "-ar", "48000", ogg],
                       check=True, capture_output=True, timeout=90)
        with open(ogg, "rb") as f:
            return f.read()
    except Exception as e:
        log.warning("gemini tts failed: %s", e)
        return None


async def tts_ogg(text, voice=VOICE_NAME):
    """Arabic speech -> ogg/opus. edge-tts (Egyptian ar-EG) by default; Gemini TTS if VOICE_ENGINE=gemini."""
    if os.environ.get("VOICE_ENGINE", "edge").strip().lower() == "gemini":
        data = await gemini_tts(text)
        if data:
            return data
    tmp = tempfile.mkdtemp()
    mp3 = os.path.join(tmp, "out.mp3")
    ogg = os.path.join(tmp, "out.ogg")
    import edge_tts
    clean = text[:1200]
    for attempt in range(2):
        v = voice if attempt == 0 else ("ar-EG-SalmaNeural" if voice != "ar-EG-SalmaNeural" else "ar-EG-ShakirNeural")
        try:
            await edge_tts.Communicate(clean, v).save(mp3)
            subprocess.run(["ffmpeg", "-y", "-i", mp3, "-c:a", "libopus", "-b:a", "32k", "-ar", "48000", ogg],
                           check=True, capture_output=True, timeout=90)
            with open(ogg, "rb") as f:
                return f.read()
        except Exception as e:
            log.warning("tts attempt %s failed: %s", attempt + 1, e)
            await asyncio.sleep(1.0)
    return None


async def send_voice(chat_id, text, reply_to=None):
    data = await tts_ogg(text)
    if not data:
        return False
    files = {"voice": ("reply.ogg", data, "audio/ogg")}
    payload = {"chat_id": str(chat_id)}
    if reply_to:
        payload["reply_to_message_id"] = str(reply_to)
    res = await tg_upload("sendVoice", files, payload)
    return bool(res.get("ok"))


def voice_mode(chat_id):
    """Voice-conversation mode: every reply comes back as a short voice note."""
    return kv_get(f"voice:{chat_id}", "1") == "1"


SPOKEN_HINT = ("(الرد ده هيطلع صوت في تليجرام، فاتكلم زي مكالمة: جملة قصيرة كاملة بالعامية المصرية، "
               "مش كلمة واحدة لوحدها، وجملتين بالكتير. ابدأ بالرد على طول، من غير قوايم ولا ماركداون "
               "ولا رموز ولا إيموجي ولا مقدمات. لو الموضوع محتاج تفاصيل كتير، قول أهم حاجة واسأله لو عايز الباقي.)")


def speakable(txt, limit=600):
    """Make a written reply read naturally out loud."""
    t = txt or ""
    t = re.sub(r"```.*?```", " ", t, flags=re.S)
    t = re.sub(r"https?://\S+", " ", t)
    t = re.sub(r"^\s*([-\u2022*]|\d+[.)])\s*", "", t, flags=re.M)
    t = re.sub(r"[*_`#>|]+", " ", t)
    t = re.sub(r"[\U0001F000-\U0001FAFF\u2600-\u27BF\uFE0F]+", " ", t)
    t = re.sub(r"\s+", " ", t).strip()
    if len(t) > limit:
        cut = t[:limit]
        for sep in (". ", "\u061f ", "! ", "\u060c "):
            i = cut.rfind(sep)
            if i > limit * 0.5:
                cut = cut[:i + 1]
                break
        t = cut.strip()
    return t or (txt or "")[:limit]


def looks_structured(txt):
    """Long or list-like answers also go out as text."""
    t = txt or ""
    if len(t) > 400:
        return True
    if re.search(r"(^|\n)\s*([-\u2022*]|\d+[.)])\s", t):
        return True
    return bool(re.search(r"```|\|.*\|", t))

# ---------------- links, youtube, reminders ----------------

URL_RE = re.compile(r"https?://[^\s<>\"'\u0600-\u06FF]+")

async def fetch_page_text(url, limit=7000):
    """Readable text from a web page."""
    import html as _h
    try:
        async with httpx.AsyncClient(timeout=25, follow_redirects=True,
                                     headers={"User-Agent": "Mozilla/5.0 (Linux; Android 14) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Mobile Safari/537.36",
                                              "Accept-Language": "ar,en;q=0.8"}) as c:
            r = await c.get(url)
        html = r.text
    except Exception as e:
        log.warning("page fetch failed: %s", e)
        return None
    t = re.search(r"<title[^>]*>(.*?)</title>", html, re.S | re.I)
    title = _h.unescape(re.sub(r"\s+", " ", t.group(1))).strip() if t else ""
    body = re.sub(r"(?is)<(script|style|noscript|svg|head)[^>]*>.*?</\1>", " ", html)
    body = re.sub(r"(?is)<br\s*/?>", "\n", body)
    body = re.sub(r"(?is)</(p|div|li|h[1-6]|tr)>", "\n", body)
    body = re.sub(r"(?s)<[^>]+>", " ", body)
    body = _h.unescape(body)
    body = re.sub(r"[ \t\r]+", " ", body)
    body = re.sub(r"\n\s*\n+", "\n", body).strip()
    out = (title + "\n" + body).strip()
    return out[:limit] if out else None

async def youtube_text(url, limit=9000):
    """Title + transcript (if captions exist) for a YouTube link."""
    import html as _h
    m = re.search(r"(?:v=|youtu\.be/|shorts/|embed/)([A-Za-z0-9_-]{11})", url)
    if not m:
        return None
    vid = m.group(1)
    page = None
    try:
        async with httpx.AsyncClient(timeout=25, follow_redirects=True,
                                     headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36",
                                              "Accept-Language": "ar,en;q=0.8"}) as c:
            r = await c.get(f"https://www.youtube.com/watch?v={vid}&hl=ar")
        page = r.text
    except Exception as e:
        log.warning("yt page failed: %s", e)
        return None
    title = ""
    tm = re.search(r"<title[^>]*>(.*?)</title>", page, re.S | re.I)
    if tm:
        title = _h.unescape(re.sub(r"\s+", " ", tm.group(1))).strip()
    desc = ""
    dm = re.search(r'"shortDescription":"(.*?)","', page, re.S)
    if dm:
        try:
            desc = json.loads('"' + dm.group(1) + '"')
        except Exception:
            desc = dm.group(1)
    transcript = ""
    cm = re.search(r'"captionTracks":(\[.*?\])', page)
    if cm:
        try:
            tracks = json.loads(cm.group(1))
            tracks.sort(key=lambda t: 0 if str(t.get("languageCode", "")).startswith("ar") else 1)
            base = tracks[0].get("baseUrl") if tracks else None
            if base:
                async with httpx.AsyncClient(timeout=25, follow_redirects=True) as c:
                    r2 = await c.get(base)
                pieces = re.findall(r"<text[^>]*>(.*?)</text>", r2.text, re.S)
                transcript = re.sub(r"\s+", " ", _h.unescape(" ".join(pieces))).strip()
        except Exception as e:
            log.warning("yt captions failed: %s", e)
    out = "\n".join(x for x in [title, desc, transcript] if x).strip()
    return out[:limit] if out else None

REMIND_KEY = "reminders"

def reminders_get():
    try:
        return json.loads(kv_get(REMIND_KEY, "[]"))
    except Exception:
        return []

def reminders_set(lst):
    kv_set(REMIND_KEY, json.dumps(lst, ensure_ascii=False))

def parse_when(s):
    """'10m' / '2h' / '10 دقايق' / 'نص ساعة' -> seconds (or None)."""
    s = (s or "").strip().lower()
    if not s:
        return None
    m = re.match(r"^(\d+)\s*(m|min|mins|minute|minutes)$", s)
    if m:
        return int(m.group(1)) * 60
    m = re.match(r"^(\d+)\s*(h|hr|hrs|hour|hours)$", s)
    if m:
        return int(m.group(1)) * 3600
    m = re.match(r"^(\d+)$", s)
    if m:
        return int(m.group(1)) * 60
    if "نص ساعة" in s or "نص ساعه" in s:
        return 1800
    if "ساعتين" in s:
        return 7200
    m = re.search(r"(\d+)\s*(ثانية|ثانيه|ثواني)", s)
    if m:
        return int(m.group(1))
    m = re.search(r"(\d+)\s*(دقيقة|دقيقه|دقائق|دقايق)", s)
    if m:
        return int(m.group(1)) * 60
    m = re.search(r"(\d+)\s*(ساعة|ساعه|ساعات)", s)
    if m:
        return int(m.group(1)) * 3600
    return None

DOW_AR = {"السبت": 5, "الاحد": 6, "الأحد": 6, "الجمعة": 4, "الخميس": 3, "الاربع": 2, "الأربع": 2,
         "الاربعاء": 2, "الأربعاء": 2, "الثلاثاء": 1, "الثلاث": 1, "الاتنين": 0, "الاثنين": 0,
         "saturday": 5, "sunday": 6, "monday": 0, "tuesday": 1, "wednesday": 2, "thursday": 3, "friday": 4}
DOW_NAME = {0: "الاتنين", 1: "الثلاثاء", 2: "الأربع", 3: "الخميس", 4: "الجمعة", 5: "السبت", 6: "الأحد"}


def next_ts(h, m, dow=None):
    now = datetime.now(ZoneInfo(TZ_NAME))
    t = now.replace(hour=int(h), minute=int(m), second=0, microsecond=0)
    if dow is None:
        if t <= now:
            t += timedelta(days=1)
    else:
        t += timedelta(days=(int(dow) - now.weekday()) % 7)
        if t <= now:
            t += timedelta(days=7)
    return t.timestamp()


def rem_label(r):
    ev = r.get("every")
    if ev == "daily":
        return "كل يوم %02d:%02d — %s" % (int(r.get("h", 0)), int(r.get("m", 0)), r.get("text", ""))
    if ev == "weekly":
        return "كل %s %02d:%02d — %s" % (DOW_NAME.get(int(r.get("dow", 0)), ""), int(r.get("h", 0)),
                                         int(r.get("m", 0)), r.get("text", ""))
    return "%s — بعد %s" % (r.get("text", ""), human_delay(int(float(r.get("at", 0)) - time.time())))


def human_delay(secs):
    if secs < 90:
        return f"{secs} ثانية"
    if secs < 3600:
        return f"{round(secs/60)} دقيقة"
    return f"{round(secs/3600, 1)} ساعة"

async def reminder_loop():
    while True:
        try:
            now = time.time()
            lst = reminders_get()
            due = [r for r in lst if float(r.get("at", 0)) <= now]
            if due:
                keep = [r for r in lst if float(r.get("at", 0)) > now]
                oid = owner_id()
                for r in due:
                    if oid:
                        await send_text(int(oid), "⏰ تذكير: " + r.get("text", ""))
                    if r.get("every") in ("daily", "weekly"):
                        nxt = dict(r)
                        nxt["at"] = next_ts(r.get("h", 8), r.get("m", 0),
                                            r.get("dow") if r.get("every") == "weekly" else None)
                        keep.append(nxt)
                reminders_set(keep)
        except Exception as e:
            log.warning("reminder loop: %s", e)
        await asyncio.sleep(20)

# ---------------- tasks + daily brief ----------------

TASKS_KEY = "tasks"

def tasks_get():
    try:
        return json.loads(kv_get(TASKS_KEY, "[]"))
    except Exception:
        return []

def tasks_set(lst):
    kv_set(TASKS_KEY, json.dumps(lst, ensure_ascii=False))

def tasks_text(lst):
    if not lst:
        return "مفيش مهام عندك دلوقتي. قولي: ضيف مهمة ..."
    out = []
    for i, t in enumerate(lst, 1):
        out.append(("✅ " if t.get("done") else "▫️ ") + f"{i}. {t.get('text','')}")
    return "\n".join(out)

def add_task(text):
    lst = tasks_get()
    lst.append({"text": text.strip(), "done": False, "created": time.time()})
    tasks_set(lst)
    return len(lst)

BRIEF_KEY = "brief"

def brief_get():
    try:
        d = json.loads(kv_get(BRIEF_KEY, "{}"))
    except Exception:
        d = {}
    if not isinstance(d, dict):
        d = {}
    if "hour" not in d:
        d["hour"] = 8
        d["minute"] = 0
    d.setdefault("last", "")
    return d

def brief_set(d):
    kv_set(BRIEF_KEY, json.dumps(d, ensure_ascii=False))

async def send_brief(chat_id):
    now = datetime.now(ZoneInfo(TZ_NAME))
    blocks = [f"☀️ صباح الخير — {now.strftime('%d/%m')}"]
    try:
        news = await tavily_search("أهم أخبار مصر والعالم النهاردة", limit=6)
    except Exception:
        news = []
    if news:
        lines = []
        for url, title, snip in news[:6]:
            lines.append("• " + title.strip()[:160])
        blocks.append("📰 أخبار النهاردة:\n" + "\n".join(lines))
    else:
        blocks.append("📰 مقدرتش أجيب أخبار دلوقتي.")
    tk = [t for t in tasks_get() if not t.get("done")]
    if tk:
        blocks.append("✅ مهامك:\n" + "\n".join("• " + t.get("text", "") for t in tk[:10]))
    rem = sorted([r for r in reminders_get() if float(r.get("at", 0)) > time.time()], key=lambda r: r.get("at", 0))
    if rem:
        blocks.append("⏰ تذكيرات جاية:\n" + "\n".join(
            "• " + r.get("text", "") + " — " + human_delay(int(float(r["at"]) - time.time())) for r in rem[:8]))
    await send_text(chat_id, "\n\n".join(blocks))

async def brief_loop():
    while True:
        try:
            oid = owner_id()
            cfg = brief_get()
            if oid and cfg.get("hour") is not None:
                now = datetime.now(ZoneInfo(TZ_NAME))
                today = now.strftime("%Y-%m-%d")
                due = now.hour * 60 + now.minute >= int(cfg.get("hour", 8)) * 60 + int(cfg.get("minute", 0) or 0)
                if cfg.get("last") != today and due:
                    cfg["last"] = today
                    brief_set(cfg)
                    await send_brief(int(oid))
        except Exception as e:
            log.warning("brief loop: %s", e)
        await asyncio.sleep(60)

# ---------------- images, style, files ----------------

def _hf_image_sync(prompt):
    from gradio_client import Client
    c = Client("black-forest-labs/FLUX.1-schnell", token=HF_TOKEN, verbose=False)
    r = c.predict(prompt=prompt, seed=0, randomize_seed=True,
                  width=1024, height=1024, num_inference_steps=4, api_name="/infer")
    path = r[0] if isinstance(r, (list, tuple)) else r
    if isinstance(path, dict):
        path = path.get("path")
    with open(path, "rb") as f:
        return f.read()

async def hf_image(prompt):
    """Free image generation through a public FLUX space on his free HF account."""
    if not HF_TOKEN:
        return None
    try:
        data = await asyncio.wait_for(asyncio.to_thread(_hf_image_sync, prompt), timeout=100)
        if not data:
            return None
        tmp = tempfile.mkdtemp()
        src, dst = os.path.join(tmp, "in.img"), os.path.join(tmp, "out.jpg")
        with open(src, "wb") as f:
            f.write(data)
        subprocess.run(["ffmpeg", "-y", "-i", src, "-frames:v", "1", "-q:v", "3", dst],
                       check=True, capture_output=True, timeout=60)
        with open(dst, "rb") as f:
            return f.read(), "image/jpeg"
    except Exception as e:
        log.warning("hf image failed: %s", e)
        return None

async def gemini_image(prompt):
    """Free image generation through Gemini's image model (his own free key)."""
    if not GEMINI_KEY:
        return None
    url = "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash-image:generateContent"
    body = {"contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {"responseModalities": ["IMAGE"]}}
    try:
        async with httpx.AsyncClient(timeout=120) as c:
            r = await c.post(url, headers={"x-goog-api-key": GEMINI_KEY, "Content-Type": "application/json"}, json=body)
        if r.status_code != 200:
            log.warning("gemini image http %s %s", r.status_code, r.text[:150])
            return None
        for part in (r.json().get("candidates") or [{}])[0].get("content", {}).get("parts", []):
            inline = part.get("inlineData") or part.get("inline_data")
            if inline and inline.get("data"):
                return base64.b64decode(inline["data"]), inline.get("mimeType", "image/png")
    except Exception as e:
        log.warning("gemini image failed: %s", e)
    return None

async def pollinations_image(prompt):
    """Free fallback image generator, no key needed."""
    try:
        url = "https://image.pollinations.ai/prompt/" + urllib.parse.quote(prompt[:900]) + "?width=1024&height=1024&nologo=true&safe=true"
        async with httpx.AsyncClient(timeout=120, follow_redirects=True) as c:
            r = await c.get(url)
        if r.status_code == 200 and len(r.content) > 5000:
            return r.content, "image/jpeg"
    except Exception as e:
        log.warning("pollinations failed: %s", e)
    return None

async def send_photo(chat_id, data, mime="image/png", caption=None):
    ext = "png" if "png" in mime else "jpg"
    files = {"photo": (f"img.{ext}", data, mime)}
    payload = {"chat_id": str(chat_id)}
    if caption:
        payload["caption"] = caption[:900]
    return await tg_upload("sendPhoto", files, payload)

async def make_image(chat_id, prompt):
    await tg("sendChatAction", chat_id=chat_id, action="upload_photo")
    got = await hf_image(prompt)
    if not got:
        got = await gemini_image(prompt)
    if not got:
        got = await pollinations_image(prompt)
    if not got:
        await send_text(chat_id, "مقدرتش أعمل الصورة دلوقتي. جرب تاني بعد شوية أو وصف تاني.")
        return
    data, mime = got
    res = await send_photo(chat_id, data, mime)
    if not res.get("ok"):
        await send_text(chat_id, "عملت الصورة بس مش عارف أبعتها. جرب تاني.")

# his writing style, learned only from what he types to Mora
STYLE_KEY = "style:samples"

def style_get():
    try:
        return json.loads(kv_get(STYLE_KEY, "[]"))
    except Exception:
        return []

def style_add(txt):
    txt = (txt or "").strip()
    if len(txt) < 12:
        return
    lst = style_get()
    if txt in lst:
        return
    lst.append(txt[:600])
    kv_set(STYLE_KEY, json.dumps(lst[-25:], ensure_ascii=False))

def style_block():
    lst = style_get()
    if not lst:
        return ""
    sample = "\n".join("- " + x for x in lst[-12:])
    return ("(دي نماذج من كلام صاحبه هو، اتعلم منها أسلوبه: طول الجملة، الكلمات اللي بيستعملها، "
            "طريقة اللهجة، علامات الترقيم. لما يطلب منك تكتب بأسلوبه، اكتب بنفس الروح دي من غير ما تقلده حرفيًا:\n"
            + sample + ")\n\n")

# files he sends, stored in the same free memory store
FILES_KEY = "files"
FILE_MAX = 2_000_000

def files_get():
    try:
        return json.loads(kv_get(FILES_KEY, "[]"))
    except Exception:
        return []

def files_set(lst):
    kv_set(FILES_KEY, json.dumps(lst, ensure_ascii=False))

def store_file(name, mime, data):
    if not data or len(data) > FILE_MAX:
        return None
    idx = files_get()
    key = "file:" + hashlib.md5((name + str(len(data))).encode()).hexdigest()[:12]
    kv_set(key, base64.b64encode(data).decode())
    idx = [f for f in idx if f.get("name") != name]
    idx.append({"name": name, "mime": mime or "application/octet-stream", "size": len(data), "key": key})
    files_set(idx[-15:])
    return name

BACKUP_KEYS = ("memory:facts", "memory:log", "style:samples", "files", "tasks", "reminders",
               "watches", "brief", "digest:last", "owner")


async def make_backup(chat_id):
    data = {}
    for k in BACKUP_KEYS:
        v = kv_get(k)
        if v is not None:
            data[k] = v
    for k in ("hist:%d" % chat_id, "voice:%d" % chat_id, "mode:%d" % chat_id):
        v = kv_get(k)
        if v is not None:
            data[k] = v
    payload = json.dumps({"v": 1, "ts": time.time(), "data": data}, ensure_ascii=False).encode("utf-8")
    name = "mora-backup-%s.json" % time.strftime("%Y-%m-%d")
    res = await tg_upload("sendDocument", {"document": (name, payload, "application/json")},
                          {"chat_id": str(chat_id),
                           "caption": "نسخة من ذاكرة مورا (%d كيلو). احتفظ بالملف، وترجّعه بـ /restore كرد عليه." % (len(payload) // 1024 + 1)})
    return bool(res.get("ok")), len(payload)


async def restore_backup(chat_id, doc):
    raw = await tg_download(doc["file_id"])
    if not raw:
        return None
    try:
        obj = json.loads(raw.decode("utf-8"))
    except Exception:
        return None
    data = obj.get("data") or {}
    for k, v in data.items():
        kv_set(k, v)
    return len(data)


async def send_stored_file(chat_id, name):
    idx = files_get()
    if not idx:
        await send_text(chat_id, "مفيش ملفات مخزنة عندك.")
        return
    hit = None
    want = (name or "").strip().lower()
    for f in idx:
        if want and (want in f.get("name", "").lower()):
            hit = f
            break
    if hit is None and want.isdigit() and 0 < int(want) <= len(idx):
        hit = idx[int(want) - 1]
    if hit is None:
        listing = "\n".join(f"{i}. {f.get('name')}" for i, f in enumerate(idx, 1))
        await send_text(chat_id, "مش لاقي الملف ده. اللي عندي:\n" + listing)
        return
    try:
        raw = base64.b64decode(kv_get(hit["key"], "") or "")
    except Exception:
        raw = b""
    if not raw:
        await send_text(chat_id, "الملف ده مش موجود في الذاكرة (ممكن يكون اتشال).")
        return
    files = {"document": (hit.get("name", "file"), raw, hit.get("mime", "application/octet-stream"))}
    await tg_upload("sendDocument", files, {"chat_id": str(chat_id)})

# ---------------- long-term memory ----------------

MEM_KEY = "memory:facts"
LOG_KEY = "memory:log"
MEM_MAX = 300
LOG_MAX = 400

FACT_HINTS = ("اسمي", "أنا ساكن", "انا ساكن", "بشتغل", "شغلي", "بحب", "مش بحب", "مابحبش",
              "دايماً", "دايما", "مفضل", "ميعادي", "موعدي", "رقمي", "صاحبي", "مراتي",
              "بنتي", "ابني", "أبويا", "أمي", "مشروعي", "هدفي", "بعمل", "ساكن في")

def mem_get():
    try:
        return json.loads(kv_get(MEM_KEY, "[]"))
    except Exception:
        return []

def mem_set(lst):
    kv_set(MEM_KEY, json.dumps(lst[-MEM_MAX:], ensure_ascii=False))

def mem_add(text):
    text = (text or "").strip()[:400]
    if len(text) < 6:
        return False
    lst = mem_get()
    low = text.lower()
    for x in lst:
        old = x.get("text", "")
        if low == old.lower() or (len(old) > 12 and (low in old.lower() or old.lower() in low)):
            return False
    lst.append({"text": text, "ts": time.time()})
    mem_set(lst)
    return True

def log_get():
    try:
        return json.loads(kv_get(LOG_KEY, "[]"))
    except Exception:
        return []

def log_add(text):
    text = (text or "").strip()[:600]
    if len(text) < 8:
        return
    lst = log_get()
    lst.append({"t": text, "ts": time.time()})
    kv_set(LOG_KEY, json.dumps(lst[-LOG_MAX:], ensure_ascii=False))

def _words(t):
    return set(re.findall(r"[\w\u0600-\u06FF]{3,}", (t or "").lower()))

def mem_relevant(query, k=5):
    qw = _words(query)
    if not qw:
        return []
    pool = [x.get("text", "") for x in mem_get()] + [x.get("t", "") for x in log_get()]
    scored = []
    for item in pool:
        sc = len(qw & _words(item))
        if sc:
            scored.append((sc, item))
    scored.sort(key=lambda x: -x[0])
    out, seen = [], set()
    for _, item in scored:
        if item in seen:
            continue
        seen.add(item)
        out.append(item)
        if len(out) >= k:
            break
    return out

def mem_block(query):
    rel = mem_relevant(query)
    if not rel:
        return ""
    return ("(حاجات صاحبك قالها قبل كده — استخدمها لو ليها علاقة بالسؤال، وماتخترعش غيرها:\n"
            + "\n".join("- " + x for x in rel) + ")\n\n")

# ---------------- deep reading ----------------

DIGEST_KEY = "digest:last"

def digest_get():
    try:
        d = json.loads(kv_get(DIGEST_KEY, "{}"))
    except Exception:
        d = {}
    return d if isinstance(d, dict) else {}

async def deep_summarize(text, title=""):
    """Map-reduce reading for long documents: chunk -> notes -> organised summary."""
    text = text or ""
    chunks = [text[i:i + 9000] for i in range(0, min(len(text), 90000), 9000)]
    if len(chunks) < 2:
        return None, 0
    notes = []
    for ch in chunks:
        t, _e = await gemini_generate(
            [{"text": "لخص الجزء ده من المستند في نقاط مركزة بالمصري. حافظ على الأرقام والأسماء والتواريخ:\n\n" + ch}],
            use_search=False, timeout=120)
        if t:
            notes.append(t)
    if not notes:
        return None, len(chunks)
    final, _e = await gemini_generate(
        [{"text": "دي ملاحظات من مستند طويل" + (f" اسمه: {title}" if title else "") +
          ". اعمل منها ملخص منظم بالمصري في نقاط تحت عناوين صغيرة، واذكر أهم الأرقام والأسماء والتواريخ، "
          "وفي الآخر سطر (أهم ٣ حاجات). متضيفش حاجة مش في المستند:\n\n" + "\n\n".join(notes)[:30000]}],
        use_search=False, timeout=180)
    return final, len(chunks)

def digest_set(title, digest, parts_count):
    kv_set(DIGEST_KEY, json.dumps({"title": title or "", "digest": digest or "", "parts": parts_count, "ts": time.time()}, ensure_ascii=False))

# ---------------- long tasks + smart alerts ----------------

async def make_plan(title):
    txt, _e = await gemini_generate(
        [{"text": "اعمل خطة عملية قصيرة (٣ لـ ٦ خطوات) لتنفيذ المهمة دي. كل خطوة في سطر لوحدها، "
                  "بالمصري، من غير مقدمات ولا ترقيم زيادة: " + title}],
        use_search=False, timeout=90)
    steps = []
    for line in (txt or "").split("\n"):
        line = re.sub(r"^[\-\*\u2022\d\.\)\s]+", "", line).strip()
        if len(line) > 3:
            steps.append(line[:160])
    return steps[:6]

def find_task(want, lst):
    want = (want or "").strip()
    if want.isdigit() and 0 < int(want) <= len(lst):
        return int(want) - 1
    for i, t in enumerate(lst):
        if want and want in t.get("text", ""):
            return i
    return None

WATCH_KEY = "watches"
WATCH_MAX = 5

def watches_get():
    try:
        return json.loads(kv_get(WATCH_KEY, "[]"))
    except Exception:
        return []

def watches_set(lst):
    kv_set(WATCH_KEY, json.dumps(lst[:WATCH_MAX], ensure_ascii=False))

def watch_interval(text):
    t = (text or "")
    if "نص ساعة" in t or "نص ساعه" in t or "٣٠ دقيقة" in t or "30 دقيقة" in t:
        return 30
    if "كل ساعة" in t or "كل ساعه" in t or "ساعة" in t:
        return 60
    if "كل يوم" in t or "يومياً" in t or "يوميا" in t:
        return 720
    return 180

async def watch_loop():
    while True:
        try:
            lst = watches_get()
            now = time.time()
            changed = False
            for w in lst:
                if now - float(w.get("last", 0)) < int(w.get("interval", 180)) * 60:
                    continue
                w["last"] = now
                changed = True
                try:
                    res = await tavily_search(w.get("query", ""), limit=6)
                except Exception:
                    res = []
                seen = set(w.get("seen", []))
                fresh = [r for r in res if r and r[0] and r[0] not in seen]
                w["seen"] = list(seen | {r[0] for r in res if r and r[0]})[-60:]
                if fresh:
                    oid = owner_id()
                    if oid:
                        lines = []
                        for r in fresh[:3]:
                            lines.append("• " + (r[1] or "")[:140] + "\n" + r[0])
                        await send_text(int(oid), "🔔 " + (w.get("label") or w.get("query", "")) + ":\n" + "\n".join(lines))
            if changed:
                watches_set(lst)
        except Exception as e:
            log.warning("watch loop: %s", e)
        await asyncio.sleep(300)

async def add_watch(chat_id, query, label):
    lst = watches_get()
    if len(lst) >= WATCH_MAX:
        await send_text(chat_id, f"عندك {WATCH_MAX} تنبيهات بالكتير. اقفل واحد بـ /unwatch")
        return
    if any((w.get("query") or "").strip() == query.strip() for w in lst):
        await send_text(chat_id, "التنبيه ده شغال أصلاً.")
        return
    try:
        seed = await tavily_search(query, limit=6)
    except Exception:
        seed = []
    lst.append({"query": query, "label": label or query, "interval": watch_interval(query),
                "last": time.time(), "seen": [r[0] for r in seed if r and r[0]]})
    watches_set(lst)
    await send_text(chat_id, f"تمام، هراقب: {label or query}\nهبص كل {watch_interval(query)} دقيقة، وهبعتلك بس لما يظهر حاجة جديدة.")

# ---------------- handlers ----------------

HELP = """أنا مورا، مساعدك الشخصي. ابعتلي أي حاجة:

• كلام عادي: سؤال، ترجمة، كتابة، كود، تلخيص
• فويس: بسمعه وأرد عليك (وبصوت لو عايز)
• صورة: بقراها وأقولك فيها إيه
• PDF أو ملف: بقراه وألخصه
• /search كلمة: بحث في الويب
• /remind 10m حاجة: أفكرك بعد شوية
• /remind daily 8:00 حاجة أو /remind weekly الأحد 20:00 حاجة: تذكير متكرر (/reminders تشوف، /remind del رقم تمسح)
• /backup: نسخة احتياطية من ذاكرتك، و /restore كرد على الملف يرجّعها
• /tasks و /task مهمة: قايمة مهامك (ضيف مهمة ... برضه بتشتغل)
• /brief 8: بريف يومي بالأخبار ومهامك الساعة 8 الصبح
• /image وصف: أعمل صورة من وصفك
• /files: الملفات اللي خزنتها (هات ملف الاسم يبعتهالك)\n• /plan مهمة: خطة بخطوات (و/progress و"خلصت خطوة 1")\n• بلغني لو حصل كذا: تنبيه بيراقب لوحده (/watches)\n• /memory: اللي فاكره عنك (و"افتكر إن ..." تحفظ حاجة)\n• /forget رقم: تمسح حاجة من الذاكرة
• بأسلوبي: أكتب زي ما بتكتب انت
• /voice on أو off: وضع المكالمة (كل رد ييجي فويس قصير)
• /mode: تختار الموديل: عادي (Gemini) أو حر بدون قيود (/mode حر)
• /clear: نبدأ من جديد
• /data: تشوف كل اللي متخزن عنك (و/del للمسح)
• /stats: استهلاك اليوم"""

def today_key():
    return "used:" + time.strftime("%Y-%m-%d")

def bump_usage():
    k = today_key()
    kv_set(k, int(kv_get(k, "0")) + 1)

async def handle_command(chat_id, uid, text):
    cmd, _, arg = text.partition(" ")
    cmd = cmd.split("@")[0].lower()
    arg = arg.strip()
    if cmd == "/start":
        await send_text(chat_id, "أهلاً 👋\n" + HELP)
        return True
    if cmd == "/help":
        await send_text(chat_id, HELP)
        return True
    if cmd == "/clear":
        kv_set(f"hist:{chat_id}", "[]")
        await send_text(chat_id, "مسحت الكلام القديم. نبدأ من جديد.")
        return True
    if cmd == "/mode":
        v = arg.lower()
        if v in ("حر", "uncensored", "بدون قيود", "horde", "مفتوح"):
            kv_set(f"{MODE_KEY}:{chat_id}", "uncensored")
            await send_text(chat_id, "تمام، بقيت أرد بالموديل الحر (بدون قيود). ممكن يكون أبطأ من العادي، "
                                     "ولو ماردش في 30 ثانية هرد بالموديل العادي.\nترجع: /mode عادي")
        elif v in ("عادي", "default", "gemini", "العادي"):
            kv_set(f"{MODE_KEY}:{chat_id}", "default")
            await send_text(chat_id, "رجعت للموديل العادي (Gemini).")
        else:
            cur = "حر (بدون قيود)" if uncensored_mode(chat_id) else "عادي (Gemini)"
            await send_text(chat_id, f"الموديل الحالي: {cur}\nتبدل بـ: /mode حر أو /mode عادي")
        return True
    if cmd == "/backup":
        ok, size = await make_backup(chat_id)
        if not ok:
            await send_text(chat_id, "مقدرتش أعمل النسخة، جرب تاني.")
        return True
    if cmd == "/data":
        m, lg, st, fl = mem_get(), log_get(), style_get(), files_get()
        lines = [f"• الذاكرة (حقايق عنك): {len(m)}",
                 f"• سجل رسايلك: {len(lg)}",
                 f"• نماذج من أسلوبك: {len(st)}",
                 "• ملفات متخزنة: %d%s" % (len(fl), (" — " + "، ".join(f.get("name", "") for f in fl[:5])) if fl else ""),
                 f"• المحادثة الحالية: {len(history_get(chat_id))}",
                 "",
                 "امسح: /del log أو /del style أو /del files أو /del memory أو /del history",
                 "/del all: يمسح كل ده ويسيب المهام والتذكيرات والتنبيهات زي ما هي"]
        await send_text(chat_id, "\n".join(lines))
        return True
    if cmd == "/del":
        what = arg.lower().split()[0] if arg.strip() else ""
        if arg.lower().startswith("file "):
            want = arg[5:].strip().lower()
            idx = files_get()
            hit = next((f for f in idx if want and want in (f.get("name") or "").lower()), None)
            if not hit:
                await send_text(chat_id, "مش لاقي الملف ده. /files تشوف القايمة.")
                return True
            kv_del(hit.get("key"))
            files_set([f for f in idx if f.get("key") != hit.get("key")])
            await send_text(chat_id, "مسحت الملف: " + (hit.get("name") or ""))
            return True
        if what == "all" and not ("تأكيد" in arg or "confirm" in arg.lower()):
            await send_text(chat_id, "ده هيمسح الذاكرة والسجل والأسلوب والملفات والمحادثة، ويسيب المهام والتذكيرات.\nلو متأكد اكتب: /del all تأكيد")
            return True
        targets = {"log": ("سجل الرسايل", [LOG_KEY], []),
                   "style": ("نماذج أسلوبك", [STYLE_KEY], []),
                   "memory": ("الذاكرة", [MEM_KEY], []),
                   "history": ("المحادثة", [f"hist:{chat_id}"], []),
                   "files": ("الملفات", [FILES_KEY], [f.get("key") for f in files_get() if f.get("key")]),
                   "all": ("كل حاجة ما عدا المهام والتذكيرات والتنبيهات",
                           [LOG_KEY, STYLE_KEY, MEM_KEY, f"hist:{chat_id}", FILES_KEY, DIGEST_KEY],
                           [f.get("key") for f in files_get() if f.get("key")])}
        if what not in targets:
            await send_text(chat_id, "اكتب: /del log أو style أو files أو memory أو history أو all\nودوس /data تشوف المتخزن إيه.")
            return True
        label, keys, extra = targets[what]
        for k in list(keys) + list(extra):
            kv_del(k)
        log.info("deleted store=%s keys=%s", what, len(keys) + len(extra))
        await send_text(chat_id, f"مسحت {label}. مسح فعلي، مش إخفاء.")
        return True
    if cmd == "/stats":
        await send_text(chat_id, f"طلبات النهاردة: {kv_get(today_key(), '0')}\nالموديل الأساسي: {MODEL_MAIN}\nالاحتياطي: {MODEL_GROQ if GROQ_KEY else 'مش متظبط'}\nالموديل المختار: {'حر (بدون قيود)' if uncensored_mode(chat_id) else 'عادي'}\nآخر رد من: {kv_get(f'lastprov:{chat_id}', '—')}")
        return True
    if cmd == "/voice":
        v = arg.lower()
        if v in ("on", "off", "تشغيل", "قفل", "ايقاف", "إيقاف"):
            on = v in ("on", "تشغيل")
            kv_set(f"voice:{chat_id}", "1" if on else "0")
            if on:
                await send_text(chat_id, "وضع المكالمة شغال. ابعت فويس وأنا أرد عليك بفويس قصير، والكلام الكتابة برضه هيرد صوت.")
            else:
                await send_text(chat_id, "وضع المكالمة مقفول. هرجع أرد كتابة زي الأول.")
        else:
            cur = "شغال" if voice_mode(chat_id) else "مقفول"
            await send_text(chat_id, f"وضع المكالمة {cur}. اكتب /voice on أو /voice off")
        return True
    return False


async def deliver(chat_id, msg, txt, ph=None):
    vmode = voice_mode(chat_id) or bool(msg.get("voice") or msg.get("audio"))
    structured = looks_structured(txt)
    voice_sent = False
    if vmode:
        if structured:
            if ph:
                await edit_text(chat_id, ph, txt); ph = None
            else:
                await send_text(chat_id, txt, reply_to=msg.get("message_id"))
            voice_sent = await send_voice(chat_id, speakable(txt), reply_to=msg.get("message_id"))
        else:
            voice_sent = await send_voice(chat_id, speakable(txt), reply_to=msg.get("message_id"))
            if voice_sent:
                if ph:
                    await tg("deleteMessage", chat_id=chat_id, message_id=ph); ph = None
            else:
                if ph:
                    await edit_text(chat_id, ph, txt); ph = None
                else:
                    await send_text(chat_id, txt, reply_to=msg.get("message_id"))
    else:
        if ph:
            await edit_text(chat_id, ph, txt); ph = None
        else:
            await send_text(chat_id, txt, reply_to=msg.get("message_id"))
    return voice_sent, vmode


async def horde_answer(chat_id, msg, flat, parts, ph, fwd, hist_text):
    """Answers in the background so he can keep chatting while the free model works."""
    try:
        txt, herr = await horde_chat(flat)
        if txt:
            kv_set(f"lastprov:{chat_id}", "horde")
            log.info("horde ok chars=%d", len(txt))
        else:
            log.warning("horde failed (%s) -> gemini", herr)
            txt, err = await think(chat_id, parts, has_media=False, skip_horde=True)
        bump_usage()
        if not txt:
            await edit_text(chat_id, ph, "معلش، مقدرتش أرد دلوقتي. جرب تاني بعد لحظة.")
            return
        history_push(chat_id, "user", hist_text)
        history_push(chat_id, "assistant", txt)
        voice_sent, vmode = await deliver(chat_id, msg, txt, ph=ph)
        if fwd:
            await send_text(chat_id, "ملاحظة: الرسالة دي محوّلة من حد تاني، فمش حفظتها في ذاكرتك ولا في نماذج أسلوبك.")
        log.info("horde reply done voice_mode=%s voice_sent=%s chars=%d", vmode, voice_sent, len(txt))
    except Exception as e:
        log.warning("horde task failed: %s", e)
        try:
            await edit_text(chat_id, ph, "حصلت مشكلة مؤقتة، جرب تاني.")
        except Exception:
            pass


async def handle_update(update):
    _t0 = time.time()
    msg = update.get("message") or update.get("edited_message") or {}
    if not msg:
        return
    chat = msg.get("chat") or {}
    if chat.get("type") != "private":
        return  # private chat only: never answer in a group or channel
    chat_id = chat.get("id")
    frm = msg.get("from") or {}
    uid = frm.get("id")
    text = (msg.get("text") or "").strip()
    fwd = bool(msg.get("forward_origin") or msg.get("forward_date") or msg.get("forward_from")
               or msg.get("forward_sender_name") or msg.get("forward_from_chat"))

    # /id works for anyone, before claiming
    if text.split("@")[0] == "/id":
        await send_text(chat_id, f"Telegram id: {uid}\nChat id: {chat_id}")
        return

    oid = owner_id()
    if oid is None:
        if SETUP_CODE and not text.startswith("/claim"):
            await send_text(chat_id, "البوت مقفول. ابعت /claim <الكود>.")
            return
        if SETUP_CODE:
            code = text.partition(" ")[2].strip()
            if code != SETUP_CODE:
                await send_text(chat_id, "الكود غلط.")
                return
        set_owner(uid)
        log.info("owner claimed: %s", uid)
        await send_text(chat_id, "تم. البوت بقى خاص بيك انت بس.\n\n" + HELP)
        return

    if uid != oid:
        await send_text(chat_id, "البوت ده خاص. مش متاح للاستخدام.")
        return

    if text.startswith("/"):
        if text.startswith("/search"):
            q = text.partition(" ")[2].strip()
            if not q:
                await send_text(chat_id, "اكتب: /search كلمة")
                return
            txt = await web_answer(q)
            bump_usage()
            await send_text(chat_id, txt or "مش عارف أبحث دلوقتي، جرب تاني.")
            return
        if text.startswith("/plan"):
            title = text.partition(" ")[2].strip()
            if not title:
                await send_text(chat_id, "اكتب: /plan اسم المهمة")
                return
            steps = await make_plan(title)
            if not steps:
                await send_text(chat_id, "مقدرتش أعمل خطة دلوقتي، جرب تاني.")
                return
            lst = tasks_get()
            lst.append({"text": title, "done": False, "created": time.time(), "steps": steps, "step_done": 0})
            tasks_set(lst)
            body = "\n".join(f"{i}. {x}" for i, x in enumerate(steps, 1))
            await send_text(chat_id, f"خطة «{title}»:\n{body}\n\nقولي (خلصت خطوة 1) وأنا أعلّمها، أو /progress تشوف كل مهامك.")
            return
        if text.startswith("/progress"):
            lst = [t for t in tasks_get() if t.get("steps")]
            if not lst:
                await send_text(chat_id, "مفيش مهام طويلة بخطوات. اعمل واحدة بـ /plan اسم المهمة")
                return
            out = []
            for t in lst:
                steps = t.get("steps") or []
                dn = int(t.get("step_done", 0))
                out.append(f"• {t.get('text')}: {dn}/{len(steps)}")
                if dn < len(steps):
                    out.append("   الجاي: " + steps[dn])
            await send_text(chat_id, "\n".join(out))
            return
        if text.startswith("/step"):
            arg = text.partition(" ")[2].strip()
            lst = tasks_get()
            idx = find_task(arg, lst) if arg else None
            if idx is None:
                idx = next((i for i, t in enumerate(lst) if t.get("steps") and int(t.get("step_done", 0)) < len(t["steps"])), None)
            if idx is None:
                await send_text(chat_id, "مش لاقي مهمة بخطوات. /progress")
                return
            t = lst[idx]
            steps = t.get("steps") or []
            t["step_done"] = min(int(t.get("step_done", 0)) + 1, len(steps))
            if t["step_done"] >= len(steps):
                t["done"] = True
            tasks_set(lst)
            left = len(steps) - t["step_done"]
            if left > 0:
                await send_text(chat_id, f"تمام. فاضل {left}. الجاي: {steps[t['step_done']]}")
            else:
                await send_text(chat_id, "خلصت الخطة كلها ✅")
            return
        if text.startswith("/watches"):
            lst = watches_get()
            if not lst:
                await send_text(chat_id, "مفيش تنبيهات. قولي: بلغني لو حصل كذا")
            else:
                out = [f"{i}. {w.get('label') or w.get('query')} (كل {w.get('interval',180)} دقيقة)" for i, w in enumerate(lst, 1)]
                await send_text(chat_id, "التنبيهات الشغالة:\n" + "\n".join(out) + "\n\nتلغي واحد بـ /unwatch رقمه")
            return
        if text.startswith("/unwatch"):
            arg = text.partition(" ")[2].strip()
            lst = watches_get()
            try:
                i = int(arg) - 1
                assert 0 <= i < len(lst)
            except Exception:
                await send_text(chat_id, "اكتب رقم التنبيه من /watches")
                return
            gone = lst.pop(i)
            watches_set(lst)
            await send_text(chat_id, "قفلت التنبيه: " + (gone.get("label") or ""))
            return
        if text.startswith("/watch"):
            q = text.partition(" ")[2].strip()
            if not q:
                await send_text(chat_id, "اكتب: /watch حاجة أراقبها — أو قولي: بلغني لو حصل كذا")
                return
            await add_watch(chat_id, q, q)
            return
        if text.startswith("/memory"):
            lst = mem_get()
            if not lst:
                await send_text(chat_id, "ذاكرتي عنك لسه فاضية. قولي حاجات زي: افتكر إن ...")
            else:
                lines = [f"{i}. {x.get('text','')}" for i, x in enumerate(lst[-25:], 1)]
                await send_text(chat_id, "دي اللي فاكره عنك:\n" + "\n".join(lines) + "\n\nتمسح واحدة بـ /forget رقمها")
            return
        if text.startswith("/forget"):
            arg = text.partition(" ")[2].strip()
            lst = mem_get()
            try:
                i = int(arg) - 1
                assert 0 <= i < len(lst)
            except Exception:
                await send_text(chat_id, "اكتب رقم الحاجة من /memory")
                return
            gone = lst.pop(i)
            mem_set(lst)
            await send_text(chat_id, "مسحت: " + gone.get("text", "")[:120])
            return
        if text.startswith("/image") or text.startswith("/img"):
            prompt = text.partition(" ")[2].strip()
            if not prompt:
                await send_text(chat_id, "اكتب: /image وصف الصورة")
                return
            await make_image(chat_id, prompt)
            bump_usage()
            return
        if text.startswith("/files"):
            idx = files_get()
            if not idx:
                await send_text(chat_id, "مفيش ملفات مخزنة. ابعتلي أي ملف وهو هيتخزن لوحده.")
            else:
                await send_text(chat_id, "الملفات اللي عندي:\n" + "\n".join(
                    f"{i}. {f.get('name')} ({round(f.get('size',0)/1024)} كيلو)" for i, f in enumerate(idx, 1))
                    + "\n\nهات أي واحد بـ: هات ملف الاسم")
            return
        if text.startswith("/get"):
            await send_stored_file(chat_id, text.partition(" ")[2].strip())
            return
        if text.startswith("/tasks") or text.startswith("/task"):
            arg = text.partition(" ")[2].strip()
            if arg:
                n = add_task(arg)
                await send_text(chat_id, f"ضفتها. عندك {n} مهمة. (/tasks تشوفهم)")
            else:
                await send_text(chat_id, tasks_text(tasks_get()))
            return
        _darg = text.partition(" ")[2].strip().lower().split()
        if text.startswith("/done") or (text.startswith("/del") and (
                not _darg or _darg[0] not in ("log", "style", "files", "memory", "history", "all", "file"))):
            arg = text.partition(" ")[2].strip()
            lst = tasks_get()
            try:
                i = int(arg) - 1
                assert 0 <= i < len(lst)
            except Exception:
                await send_text(chat_id, "اكتب رقم المهمة من /tasks")
                return
            if text.startswith("/done"):
                lst[i]["done"] = True
                await send_text(chat_id, "تمام، علّمتها خلصت ✅")
            else:
                lst.pop(i)
                await send_text(chat_id, "شلتها من القايمة.")
            tasks_set(lst)
            return
        if text.startswith("/brief"):
            arg = text.partition(" ")[2].strip().lower()
            cfg = brief_get()
            if arg in ("off", "ايقاف", "إيقاف"):
                cfg["hour"] = None
                brief_set(cfg)
                await send_text(chat_id, "قفلت البريف اليومي.")
                return
            if arg:
                m = re.match(r"^(\d{1,2})(?::(\d{2}))?$", arg)
                if not m:
                    await send_text(chat_id, "اكتب الساعة كده: /brief 8 أو /brief 7:30 أو /brief off")
                    return
                cfg["hour"] = int(m.group(1))
                cfg["minute"] = int(m.group(2) or 0)
                cfg["last"] = ""
                brief_set(cfg)
                await send_text(chat_id, f"تمام، هبعتلك بريف كل يوم الساعة {cfg['hour']:02d}:{cfg['minute']:02d} بتوقيت القاهرة.")
                return
            await send_text(chat_id, f"البريف اليومي على الساعة {cfg.get('hour')}:{int(cfg.get('minute',0) or 0):02d} بتوقيت القاهرة. غيّرها بـ /brief 7:30 أو اقفله بـ /brief off.")
            return
        if text.startswith("/reminders"):
            lst = sorted(reminders_get(), key=lambda r: float(r.get("at", 0)))
            if not lst:
                await send_text(chat_id, "مفيش تذكيرات. اعمل واحد: /remind 10m اشرب ميه أو /remind daily 8:00 رياضة")
                return
            lines = ["%d. %s" % (i, rem_label(r)) for i, r in enumerate(lst, 1)]
            await send_text(chat_id, "⏰ تذكيراتك:\n" + "\n".join(lines) + "\n\nتمسح واحد بـ: /remind del رقم")
            return
        if text.startswith("/remind"):
            arg = text.partition(" ")[2].strip()
            low = arg.lower()
            lst = reminders_get()
            m_del = re.match(r"^(?:del|delete|امسح|شيل)\s+(\d+)$", low)
            if m_del:
                i = int(m_del.group(1)) - 1
                ordered = sorted(lst, key=lambda r: float(r.get("at", 0)))
                if 0 <= i < len(ordered):
                    gone = ordered[i]
                    lst = [r for r in lst if r is not gone]
                    reminders_set(lst)
                    await send_text(chat_id, "مسحت التذكير: " + gone.get("text", ""))
                else:
                    await send_text(chat_id, "مفيش تذكير بالرقم ده. /reminders تشوف الأرقام.")
                return
            m_wk = re.match(r"^(?:weekly|أسبوعي|اسبوعي|كل أسبوع)\s+(\S+)\s+(\d{1,2}):(\d{2})\s+(.+)$", arg, re.I)
            if m_wk:
                dow = DOW_AR.get(m_wk.group(1).lower().strip(":"))
                if dow is None:
                    await send_text(chat_id, "اكتب اليوم زي: الأحد أو الاتنين. مثال: /remind weekly الأحد 20:00 اتصال بأهلي")
                    return
                h, mi, what = int(m_wk.group(2)), int(m_wk.group(3)), m_wk.group(4).strip()
                lst.append({"at": next_ts(h, mi, dow), "every": "weekly", "dow": dow, "h": h, "m": mi, "text": what})
                reminders_set(lst)
                await send_text(chat_id, "تمام، هفكرك كل %s الساعة %02d:%02d: %s" % (DOW_NAME[dow], h, mi, what))
                return
            m_dy = re.match(r"^(?:daily|يومي|يوميا|كل يوم)\s+(\d{1,2}):(\d{2})\s+(.+)$", arg, re.I)
            if m_dy:
                h, mi, what = int(m_dy.group(1)), int(m_dy.group(2)), m_dy.group(3).strip()
                lst.append({"at": next_ts(h, mi), "every": "daily", "h": h, "m": mi, "text": what})
                reminders_set(lst)
                await send_text(chat_id, "تمام، هفكرك كل يوم الساعة %02d:%02d: %s" % (h, mi, what))
                return
            w, _, what = arg.partition(" ")
            secs = parse_when(w)
            if not secs or not what.strip():
                await send_text(chat_id, "اكتب: /remind 10m اشرب ميه\nأو متكرر: /remind daily 8:00 رياضة\nأو: /remind weekly الأحد 20:00 اتصال بأهلي\nوللمسح: /remind del رقم")
                return
            lst.append({"at": time.time() + secs, "text": what.strip()})
            reminders_set(lst)
            await send_text(chat_id, f"تمام، هفكرك بعد {human_delay(secs)}.")
            return
        if text.startswith("/restore"):
            rep = msg.get("reply_to_message") or {}
            doc = rep.get("document")
            if not doc:
                await send_text(chat_id, "اعمل reply على ملف النسخة الاحتياطية واكتب /restore")
                return
            n = await restore_backup(chat_id, doc)
            if n is None:
                await send_text(chat_id, "مقدرتش أقرا الملف ده.")
            else:
                await send_text(chat_id, "رجّعت %d مجموعة بيانات. جرب /data تشوف." % n)
            return
        if await handle_command(chat_id, uid, text):
            return
        await send_text(chat_id, "مش فاهم الأمر ده. /help")
        return

    m_watch = re.match(r"^(?:بلغني|بلّغني|خبرني|راقب|راقبلي|تابع)\s+(?:لو|لما|إذا|اذا)?\s*(.+)$", text)
    if m_watch and len(m_watch.group(1).strip()) > 4:
        q = m_watch.group(1).strip()
        await add_watch(chat_id, q, q)
        return
    m_step = re.match(r"^(?:خلصت|خلّصت)\s+خطوة\s*(\d+)?", text)
    if m_step:
        lst = tasks_get()
        idx = None
        if m_step.group(1):
            idx = find_task(m_step.group(1), lst)
        if idx is None:
            idx = next((i for i, t in enumerate(lst) if t.get("steps") and int(t.get("step_done", 0)) < len(t["steps"])), None)
        if idx is None:
            await send_text(chat_id, "مش لاقي مهمة بخطوات. /progress")
            return
        t = lst[idx]
        steps = t.get("steps") or []
        t["step_done"] = min(int(t.get("step_done", 0)) + 1, len(steps))
        if t["step_done"] >= len(steps):
            t["done"] = True
        tasks_set(lst)
        left = len(steps) - t["step_done"]
        await send_text(chat_id, (f"تمام. فاضل {left}. الجاي: {steps[t['step_done']]}" if left > 0 else "خلصت الخطة كلها ✅"))
        return
    m_img = re.match(r"^(?:ارسم|إرسم|اعمل|إعمل|ولد|ولّد)\s+(?:لي|لى)?\s*(?:صورة|صوره)\s*(?:عن|ل|من)?\s*(.+)$", text)
    if m_img:
        await make_image(chat_id, m_img.group(1).strip())
        bump_usage()
        return
    m_get = re.match(r"^(?:هات|ابعتلي|ابعثلي|رجّعلي|رجعلي)\s+(?:ملف|الملف)\s+(.+)$", text)
    if m_get:
        await send_stored_file(chat_id, m_get.group(1).strip())
        return
    m_task = re.match(r"^(?:ضيف|ضيّف|أضف|اضف)\s+(?:مهمة|مهمه|task)\s+(.+)$", text)
    if m_task:
        n = add_task(m_task.group(1))
        await send_text(chat_id, f"ضفتها. عندك {n} مهمة. (/tasks تشوفهم)")
        return
    m_done = re.match(r"^(?:خلصت|خلّصت|انهيت|أنهيت)\s+(.+)$", text)
    if m_done:
        want = m_done.group(1).strip()
        lst = tasks_get()
        hit = None
        if want.isdigit() and 0 < int(want) <= len(lst):
            hit = int(want) - 1
        else:
            for i, t in enumerate(lst):
                if want and want in t.get("text", ""):
                    hit = i
                    break
        if hit is None:
            await send_text(chat_id, "مش لاقي المهمة دي. /tasks وشوف الأرقام.")
        else:
            lst[hit]["done"] = True
            tasks_set(lst)
            await send_text(chat_id, "تمام، علّمتها خلصت ✅")
        return
    if text.startswith("فكرني") or text.startswith("ذكرني"):
        secs = parse_when(text)
        if secs:
            what = re.sub(r"^(فكرني|ذكرني)\s*", "", text)
            what = re.sub(r"(بعد\s*)?(\d+\s*(دقيقة|دقيقه|دقائق|دقايق|ساعة|ساعه|ساعات|ثانية|ثانيه|ثواني)|نص\s*ساعة|نص\s*ساعه|ساعتين)", "", what).strip()
            what = re.sub(r"^بعد\s*", "", what).strip(" .،")
            if what:
                lst = reminders_get()
                lst.append({"at": time.time() + secs, "text": what})
                reminders_set(lst)
                await send_text(chat_id, f"تمام، هفكرك بعد {human_delay(secs)}.")
                return

    if text and not text.startswith("/"):
        m_rem = re.match(r"^(?:افتكر|إفتكر|خلي بالك|سجل)\s+(?:إن|ان|أن)?\s*(.+)$", text)
        if m_rem and not fwd and len(m_rem.group(1).strip()) > 5:
            ok = mem_add(m_rem.group(1))
            await send_text(chat_id, ("تمام، حفظتها. هفتكرها بعدين." if ok else "دي عندي أصلاً."))
            return
        if not fwd:
            if any(h in text for h in FACT_HINTS):
                mem_add(text)
            log_add(text)
            style_add(text)
        if re.search(r"بأسلوبي|بأسلوبى|زي أسلوبي|بنفس أسلوبي|بأسلوبي أنا", text):
            text = style_block() + text
    voice_on = kv_get(f"voice:{chat_id}", "1") == "1"
    was_voice = bool(msg.get("voice") or msg.get("audio"))
    parts, has_media, note = [], False, ""

    try:
        if was_voice:
            fid = (msg.get("voice") or msg.get("audio"))["file_id"]
            audio = await tg_download(fid)
            if audio:
                tr, err = await groq_transcribe(audio, "voice.ogg")
                if tr:
                    parts.append({"text": f"(رسالة صوتية، نصها: {tr})\n" + (text or "")})
                    note = tr
                    if len(tr) > 180 or re.search(r"نظم|نظّم|رتّب|خطة|خطّه|نوت|ملاحظات", (text or "")):
                        parts.append({"text": "الفويس ده طويل أو صاحبه عايز تنظيم. رتّب اللي قاله في نقاط واضحة تحت عناوين صغيرة، وحط في الآخر (محتاج قرار / الخطوة الجاية) لو فيه. متضيفش أي معلومة من عندك."})
                else:
                    parts.append({"text": (text + "\n\n" if text else "") + "(رسالة صوتية)"})
                    parts.append({"inline_data": {"mime_type": "audio/ogg", "data": base64.b64encode(audio).decode()}})
                    has_media = True
        if msg.get("photo"):
            fid = msg["photo"][-1]["file_id"]
            img = await tg_download(fid)
            if img:
                parts.append({"text": text or "شوف الصورة دي وقولي فيها إيه."})
                parts.append({"inline_data": {"mime_type": "image/jpeg", "data": base64.b64encode(img).decode()}})
                has_media = True
        elif msg.get("video"):
            vid = msg["video"]
            if (vid.get("file_size") or 0) < 15_000_000:
                data = await tg_download(vid["file_id"])
                if data:
                    parts.append({"text": text or "شوف الفيديو ده وقولي فيه إيه."})
                    parts.append({"inline_data": {"mime_type": vid.get("mime_type", "video/mp4"),
                                                  "data": base64.b64encode(data).decode()}})
                    has_media = True
            else:
                await send_text(chat_id, "الفيديو كبير عليّا. ابعته أقصر من ١٥ ميجا.")
                return
        if msg.get("document"):
            doc = msg["document"]
            mime = doc.get("mime_type") or ""
            size = doc.get("file_size") or 0
            data = await tg_download(doc["file_id"]) if size < 40_000_000 else None
            if data and len(data) <= FILE_MAX:
                try:
                    saved = store_file(doc.get("file_name") or "file", mime, data)
                    if saved:
                        await send_text(chat_id, f"خزنت الملف: {saved} — تقدر تطلبه في أي وقت بـ: هات ملف {saved}")
                except Exception as e:
                    log.warning("store file failed: %s", e)
            if data and (mime == "application/pdf" or doc.get("file_name", "").lower().endswith(".pdf")):
                if size < 15_000_000:
                    parts.append({"text": text or "اقرا الملف ده ولخصه."})
                    parts.append({"inline_data": {"mime_type": "application/pdf",
                                                  "data": base64.b64encode(data).decode()}})
                    has_media = True
                else:
                    try:
                        from pypdf import PdfReader
                        rd = PdfReader(io.BytesIO(data))
                        txt = "\n".join((p.extract_text() or "") for p in rd.pages)[:120000]
                        if len(txt) > 14000:
                            digest, nparts = await deep_summarize(txt, doc.get("file_name") or "ملف")
                            if digest:
                                digest_set(doc.get("file_name") or "ملف", digest, nparts)
                                await send_text(chat_id, digest)
                                await send_text(chat_id, f"(قريت الملف كله على {nparts} أجزاء — اسألني أي حاجة عنه)")
                                return
                        parts.append({"text": (text or "لخص الملف ده.") + "\n\n" + txt})
                    except Exception:
                        await send_text(chat_id, "الملف كبير ومش عارف أقراه. ابعته أصغر.")
                        return
            elif data:
                try:
                    txt = data.decode("utf-8", "ignore")[:120000]
                except Exception:
                    txt = ""
                if txt.strip():
                    parts.append({"text": (text or "لخص الملف ده.") + "\n\n" + txt})
                else:
                    await send_text(chat_id, "النوع ده من الملفات مش مدعوم. ابعت PDF أو صورة أو نص.")
                    return
    except Exception as e:
        log.exception("media handling failed")
        await send_text(chat_id, f"حصلت مشكلة في الملف: {e}")
        return

    dg = digest_get()
    if dg and not has_media and text and len(text) < 160 and (time.time() - float(dg.get("ts", 0)) < 7200):
        if re.search(r"[?؟]|ايه|إيه|ليه|ازاي|إزاي|امتى|فين|مين|كام|قولي|اشرح", text):
            parts.append({"text": f"(ملخص المستند اللي قريته قبل كده — {dg.get('title','')}:\n{dg.get('digest','')[:6000]}\n)\n\nسؤال صاحبه: {text}"})
    if not parts and not has_media and text:
        urls = URL_RE.findall(text)
        if urls:
            u = urls[0]
            await tg("sendChatAction", chat_id=chat_id, action="typing")
            content = await youtube_text(u) if ("youtube.com" in u or "youtu.be" in u) else await fetch_page_text(u)
            if content and len(content) > 11000:
                digest, nparts = await deep_summarize(content, u)
                if digest:
                    digest_set(u, digest, nparts)
                    await send_text(chat_id, digest)
                    await send_text(chat_id, f"(قريت المحتوى كله على {nparts} أجزاء — اسألني أي حاجة عنه)")
                    return
            if content:
                parts.append({"text": f"(محتوى اللينك {u}:\n{content}\n)\n\nطلب صاحبه: {text}\nلخص أو جاوب من المحتوى ده."})
            else:
                parts.append({"text": f"{text}\n\n(مقدرتش أقرا اللينك {u}، قول له كده لو محتاج.)"})

    if not parts:
        if not text:
            return
        parts = [{"text": mem_block(text) + text}]

    if (voice_mode(chat_id) or was_voice) and not any("رتّب اللي قاله" in (p.get("text") or "") for p in parts):
        parts.append({"text": SPOKEN_HINT})

    if uncensored_mode(chat_id) and not has_media:
        ph = await send_text_id(chat_id, "⏳ لحظة، الموديل الحر بياخد وقت أحيانًا (لحد دقيقة).")
        flat = "\n\n".join(p.get("text", "") for p in parts if p.get("text"))
        asyncio.create_task(horde_answer(chat_id, msg, flat, parts, ph, fwd, text or note or "[ميديا]"))
        return
    ph = None
    _act = "record_voice" if (voice_mode(chat_id) or was_voice) else "typing"
    await tg("sendChatAction", chat_id=chat_id, action=_act)
    txt, err = await think(chat_id, parts, has_media=has_media)
    bump_usage()

    if not txt:
        log.warning("reply failed: %s", err)
        msg_err = ("خلصت حصة الموديل المجاني النهاردة. جرب تاني بعد نص الليل بتوقيت كاليفورنيا، أو استعمل /search بكرة."
                   if err == "quota" else "حصلت مشكلة مؤقتة، جرب تاني بعد لحظة.")
        if ph:
            await edit_text(chat_id, ph, msg_err)
        else:
            await send_text(chat_id, msg_err)
        return

    history_push(chat_id, "user", text or note or "[ميديا]")
    history_push(chat_id, "assistant", txt)
    voice_sent, vmode = await deliver(chat_id, msg, txt, ph=ph)
    if fwd:
        await send_text(chat_id, "ملاحظة: الرسالة دي محوّلة من حد تاني، فمش حفظتها في ذاكرتك ولا في نماذج أسلوبك.")
    log.info("reply done voice_mode=%s voice_sent=%s chars=%d secs=%.2f fwd=%s",
             vmode, voice_sent, len(txt), time.time() - _t0, fwd)

# ---------------- app ----------------

app = FastAPI()
_seen = set()

@app.get("/")
async def health():
    return {"ok": True, "owner": owner_id() is not None, "mode": MODE}

@app.post("/webhook/{secret}")
async def webhook(secret: str, request: Request):
    if secret != WEBHOOK_SECRET:
        return Response(status_code=403)
    header = request.headers.get("x-telegram-bot-api-secret-token")
    if header and header != WEBHOOK_SECRET:
        return Response(status_code=403)
    update = await request.json()
    uid = update.get("update_id")
    if uid in _seen:
        return {"ok": True}
    _seen.add(uid)
    if len(_seen) > 500:
        _seen.clear()
    asyncio.create_task(handle_update(update))
    return {"ok": True}

async def set_webhook():
    url = f"{WEBHOOK_URL}/webhook/{WEBHOOK_SECRET}"
    res = await tg("setWebhook", url=url, secret_token=WEBHOOK_SECRET,
                   allowed_updates=["message", "edited_message"], drop_pending_updates=False)
    log.info("setWebhook -> %s", res)

async def poll_loop():
    offset = None
    log.info("polling mode")
    while True:
        try:
            params = {"timeout": 30, "allowed_updates": json.dumps(["message", "edited_message"])}
            if offset:
                params["offset"] = offset
            res = await tg("getUpdates", **params)
            for upd in res.get("result", []):
                offset = upd["update_id"] + 1
                asyncio.create_task(handle_update(upd))
        except Exception as e:
            log.warning("poll error: %s", e)
            await asyncio.sleep(3)

@app.on_event("startup")
async def on_start():
    if not TOKEN:
        log.error("TELEGRAM_BOT_TOKEN missing")
        return
    asyncio.create_task(reminder_loop())
    asyncio.create_task(brief_loop())
    asyncio.create_task(watch_loop())
    try:
        r = await tg("setMyCommands", commands=[{"command": c, "description": d} for c, d in BOT_COMMANDS])
        log.info("setMyCommands -> %s", r.get("ok"))
    except Exception as e:
        log.warning("setMyCommands failed: %s", e)
    if MODE == "polling":
        asyncio.create_task(poll_loop())
    elif WEBHOOK_URL:
        await set_webhook()
    else:
        log.error("webhook mode but WEBHOOK_URL missing -> switching to polling")
        asyncio.create_task(poll_loop())

if __name__ == "__main__":
    if MODE == "polling":
        asyncio.run(poll_loop())
    else:
        uvicorn.run(app, host="0.0.0.0", port=PORT)
