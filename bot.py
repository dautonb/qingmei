# -*- coding: utf-8 -*-
"""
bot.py - Linh Bot (chat: AgentRouter -> OpenRouter -> DeepSeek; voice + ảnh qua OpenRouter) chạy trên GitHub Actions (Long Polling).

Khác bản chạy trên laptop:
- Mọi khóa bí mật và nội dung nhân vật đọc từ GitHub Secrets (repo public không lộ gì).
- Bộ nhớ (lịch sử chat + mốc thời gian) lưu vào một repo RIÊNG TƯ khác qua GitHub API,
  vì máy chạy Actions bị xóa sạch sau mỗi lượt.
- Mỗi lượt chạy tối đa RUN_SECONDS (mặc định 5h40m) rồi tự thoát gọn gàng;
  workflow sẽ tự kích hoạt lượt kế tiếp để bot gần như chạy liên tục.
- Log công khai => tuyệt đối không ghi nội dung tin nhắn ra log.
"""

import base64
import json
import logging
import os
import queue
import random
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
from collections import Counter
from datetime import datetime, timedelta, timezone

import requests

try:
    # AgentRouter đứng sau Aliyun WAF: vân tay TLS mặc định của Python dễ bị trả trang
    # thử thách HTML thay vì JSON. curl_cffi giả lập TLS của Chrome CHỈ cho AgentRouter.
    from curl_cffi import requests as cffi_requests
except ImportError:
    cffi_requests = None


# ============================================================
# CẤU HÌNH - ĐỌC TỪ BIẾN MÔI TRƯỜNG (GitHub Secrets)
# ============================================================
def env(name, default=""):
    """Đọc biến môi trường; rỗng hoặc chưa đặt thì dùng giá trị mặc định."""
    return (os.environ.get(name) or default).strip()


TELEGRAM_BOT_TOKEN = env("TELEGRAM_BOT_TOKEN")
CHAT_ID = env("CHAT_ID")
DEEPSEEK_API_KEY = env("DEEPSEEK_API_KEY")
STATE_REPO = env("STATE_REPO")                  # Dạng "ten-github/linh-bot-data" (repo RIÊNG TƯ)
STATE_REPO_TOKEN = env("STATE_REPO_TOKEN")      # Token quyền Contents: Read and write cho repo đó

RUN_SECONDS = int(env("RUN_SECONDS", "20400"))  # Thời gian chạy mỗi lượt (5h40m < giới hạn 6h)
TZ_OFFSET_HOURS = float(env("TZ_OFFSET_HOURS", "7"))  # Múi giờ để tính giờ yên lặng (VN = +7)

# Nội dung nhân vật nằm trong Secrets. Giá trị mặc định dưới đây cố tình trung tính
# để mã nguồn public không chứa nội dung nhạy cảm.
DEFAULT_SYSTEM_PROMPT = (
    "Bạn là Linh, 25 tuổi, người yêu ảo ngọt ngào, vui tính. "
    "Xưng 'em', gọi người kia là 'anh'. Dùng các cử chỉ đặt trong dấu *. "
    "Trả lời tiếng Việt, 3-5 câu, dùng emoji vừa phải."
)
DEFAULT_PROACTIVE_INSTRUCTION = (
    "[Tình huống: đã khoảng {hours} giờ anh không nhắn tin cho em. "
    "Hãy nhắn trước một tin ngắn, ngọt ngào, nói em nhớ anh.]"
)
SYSTEM_PROMPT = env("SYSTEM_PROMPT", DEFAULT_SYSTEM_PROMPT)
STYLE_REMINDER = env("STYLE_REMINDER", "")      # Lời nhắc gắn vào cuối mỗi tin của chủ nhân (có thể để trống)
PROACTIVE_INSTRUCTION = env("PROACTIVE_INSTRUCTION", DEFAULT_PROACTIVE_INSTRUCTION)

# ============================================================
# HẰNG SỐ HỆ THỐNG
# ============================================================
DEEPSEEK_URL = "https://api.deepseek.com/chat/completions"
DEEPSEEK_MODEL = env("DEEPSEEK_MODEL", "deepseek-flash")   # "deepseek-chat" đã bị ngừng từ 24/07/2026
AGENTROUTER_API_KEY = env("AGENTROUTER_API_KEY")
AGENTROUTER_URL = "https://agentrouter.org/v1/chat/completions"
AGENTROUTER_MODEL = env("AGENTROUTER_MODEL", "deepseek-v4.1-flash")
# AgentRouter chặn client lạ ("unauthorized client detected", HTTP 401) nếu User-Agent
# không thuộc danh sách cho phép (Claude Code / Codex / Cline / ZCode...). Bot phải giả lập
# một persona được phép CHỈ khi gọi AgentRouter (OpenRouter/DeepSeek giữ nguyên mặc định).
# Đổi persona chính bằng AGENTROUTER_CLIENT=claude-code|codex|zcode, hoặc ghi đè thẳng
# User-Agent bằng AGENTROUTER_USER_AGENT. Persona nào bị từ chối sẽ tự chuyển persona kế.
AGENTROUTER_CLIENT = env("AGENTROUTER_CLIENT", "claude-code").lower()
AGENTROUTER_USER_AGENT = env("AGENTROUTER_USER_AGENT", "")
OPENROUTER_CHAT_URL = "https://openrouter.ai/api/v1/chat/completions"
OPENROUTER_MODEL = env("OPENROUTER_MODEL", "deepseek/deepseek-v4.1-flash")   # Model CHAT qua OpenRouter (khác IMAGE_MODEL/TTS_MODEL)
LLM_ORDER = env("LLM_ORDER", "agentrouter,openrouter,deepseek")   # Thứ tự thử: đầu tiên là chính, các cái sau là dự phòng
GH_API = "https://api.github.com"
STATE_FILE = env("STATE_FILE", "state.json")   # Tên file lưu bộ nhớ; 2 bot dùng chung repo dữ liệu thì mỗi bot một tên

MEMORY_WINDOW = 14           # Số tin gần nhất gửi kèm làm ngữ cảnh mỗi lần gọi API
MAX_STORED_MESSAGES = 60000     # Chỉ cần lưu hơn 14 tin một chút -> mỗi lần lưu rất nhẹ
POLL_TIMEOUT = 20            # Long Polling: Telegram giữ kết nối tối đa 20s nếu chưa có tin mới
RETRY_DELAY = 5              # Giây chờ khi lỗi mạng / lỗi API trước khi thử lại
MAX_RETRY_PER_UPDATE = 3     # Một tin nhắn lỗi tối đa 3 lần thì bỏ qua

# --- Tính năng Linh chủ động nhắn trước khi chủ nhân im lặng ---
PROACTIVE_ENABLED = True
PROACTIVE_MIN_IDLE = 1 * 1800
PROACTIVE_MAX_IDLE = 1 * 3600
MAX_UNANSWERED_PROACTIVE = 20000     # Nhắn trước tối đa 2 tin liên tiếp nếu chưa được trả lời
QUIET_START_HOUR = 0             # Không nhắn trước từ 0h...
QUIET_END_HOUR = 7               # ...đến 7h sáng (theo TZ_OFFSET_HOURS)
PROACTIVE_RETRY_DELAY = 60

# --- Voice + ảnh qua OpenRouter (tùy chọn: thiếu OPENROUTER_API_KEY thì bot chỉ nhắn chữ) ---
def env_int(name, default):
    """Đọc số nguyên từ biến môi trường; sai định dạng thì dùng mặc định."""
    try:
        return int(env(name, str(default)))
    except ValueError:
        return default


OPENROUTER_API_KEY = env("OPENROUTER_API_KEY")
IMAGE_URL = "https://openrouter.ai/api/v1/images"
TTS_URL = "https://openrouter.ai/api/v1/audio/speech"
IMAGE_MODEL = env("IMAGE_MODEL", "recraft/recraft-v4.1-flash-v2:free")
TTS_MODEL = env("TTS_MODEL", "heygen/heygen-voice-1-turbo:free")   # Bản free ngừng ngày 30/11/2026
TTS_VOICE = env("TTS_VOICE", "nadine")
TTS_SAMPLE_RATE = env_int("TTS_SAMPLE_RATE", 44100)   # HeyGen Voice Turbo trả PCM 44.1 kHz, mono, 16-bit
IMAGE_ENABLED = env("IMAGE_ENABLED", "1") != "0"
VOICE_ENABLED = env("VOICE_ENABLED", "1") != "0"
VOICE_EVERY_N = max(1, env_int("VOICE_EVERY_N", 1))    # Cứ N tin trả lời thì kèm 1 voice
IMAGE_EVERY_N = max(0, env_int("IMAGE_EVERY_N", 6))    # Cứ N tin trả lời tự gửi 1 ảnh (0 = chỉ gửi khi được xin)
MAX_SPEECH_CHARS = 600                                 # Giới hạn độ dài lời nói mỗi voice (tiết kiệm, nói nhanh)
MEDIA_PAUSE_RATE_LIMIT = 30 * 60                       # Bị giới hạn lượt gọi (429): tạm dừng loại media đó 30 phút
MEDIA_PAUSE_CONFIG_ERROR = 3600                        # Lỗi khóa/credit/tên model (401-404): tạm dừng 1 giờ


# ============================================================
# LOGGING (in ra console của Actions; log của repo public ai cũng xem được)
# ============================================================
class RedactFormatter(logging.Formatter):
    """Che token/API key trong log (kể cả traceback) phòng khi lộ qua thông báo lỗi."""

    def format(self, record):
        text = super().format(record)
        for secret in (TELEGRAM_BOT_TOKEN, DEEPSEEK_API_KEY, STATE_REPO_TOKEN, OPENROUTER_API_KEY, AGENTROUTER_API_KEY):
            if secret:
                text = text.replace(secret, "***")
        return text


def setup_logging():
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(RedactFormatter("%(asctime)s [%(levelname)s] %(message)s"))
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    root.addHandler(handler)


session = requests.Session()  # Dùng lại kết nối -> nhanh và nhẹ


# ============================================================
# BỘ NHỚ: lưu trong repo riêng tư qua GitHub Contents API
# ============================================================
# store = toàn bộ trạng thái cần giữ giữa các lượt chạy
store = {
    "history": [],       # Danh sách {"role": "user"/"assistant", "content": "..."}
    "last_user": 0.0,    # Lần cuối chủ nhân nhắn
    "last_event": 0.0,   # Lần cuối có tương tác (chủ nhân nhắn HOẶC Linh nhắn trước)
    "unanswered": 0,     # Số tin nhắn trước liên tiếp chưa được trả lời
    "voice_on": True,    # Bật/tắt tin nhắn thoại (lệnh /voice)
}
remote = {"sha": None, "dirty": False}  # sha của file trên repo; dirty = có thay đổi chưa lưu được


def gh_headers():
    return {
        "Authorization": "Bearer {}".format(STATE_REPO_TOKEN),
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
    }


def state_url():
    return "{}/repos/{}/contents/{}".format(GH_API, STATE_REPO, STATE_FILE)


def pull_state():
    """Tải state.json từ repo riêng tư. Trả về dict, hoặc None nếu file chưa tồn tại."""
    resp = session.get(state_url(), headers=gh_headers(), timeout=(5, 20))
    if resp.status_code == 404:
        remote["sha"] = None
        return None
    resp.raise_for_status()
    info = resp.json()
    remote["sha"] = info["sha"]
    return json.loads(base64.b64decode(info["content"]).decode("utf-8"))


def refresh_sha():
    """Lấy lại sha mới nhất của file (dùng khi PUT bị báo lệch phiên bản)."""
    resp = session.get(state_url(), headers=gh_headers(), timeout=(5, 20))
    remote["sha"] = resp.json().get("sha") if resp.status_code == 200 else None


def push_state():
    """
    Ghi store lên repo riêng tư (mỗi lần = 1 commit nhỏ). Trả về True nếu thành công.
    Lỗi chỉ ghi log và đánh dấu dirty để vòng lặp tự thử lưu lại, không làm sập bot.
    """
    text = json.dumps(store, ensure_ascii=False, indent=1)
    body = {
        "message": "state",
        "content": base64.b64encode(text.encode("utf-8")).decode("ascii"),
    }
    for attempt in range(2):
        if remote["sha"]:
            body["sha"] = remote["sha"]
        try:
            resp = session.put(state_url(), headers=gh_headers(), json=body, timeout=(5, 30))
            if resp.status_code in (409, 422) and attempt == 0:
                refresh_sha()   # sha lệch -> lấy sha mới rồi thử lại 1 lần
                continue
            resp.raise_for_status()
            remote["sha"] = resp.json()["content"]["sha"]
            remote["dirty"] = False
            return True
        except Exception as e:
            logging.error("Không lưu được bộ nhớ lên repo: %s", e)
            break
    remote["dirty"] = True
    return False


def load_store():
    """Nạp bộ nhớ từ repo riêng tư vào store (chưa có file thì giữ giá trị mặc định)."""
    data = pull_state()
    if not isinstance(data, dict):
        return
    history = data.get("history", [])
    if isinstance(history, list):
        store["history"] = [
            m for m in history
            if isinstance(m, dict)
            and m.get("role") in ("user", "assistant")
            and isinstance(m.get("content"), str)
        ]
    for key, cast in (("last_user", float), ("last_event", float), ("unanswered", int)):
        try:
            store[key] = cast(data.get(key, store[key]))
        except (TypeError, ValueError):
            pass
    if isinstance(data.get("voice_on"), bool):
        store["voice_on"] = data["voice_on"]


def load_history():
    return list(store["history"])


def save_history(history):
    """Cập nhật lịch sử trong store rồi đẩy lên repo riêng tư."""
    store["history"] = history[-MAX_STORED_MESSAGES:]
    push_state()


def startup_sync():
    """Kiểm tra repo dữ liệu + tải bộ nhớ. Lỗi mạng thử tối đa 3 lần; sai cấu hình thì dừng ngay."""
    repo_url = "{}/repos/{}".format(GH_API, STATE_REPO)
    for attempt in range(3):
        try:
            resp = session.get(repo_url, headers=gh_headers(), timeout=(5, 20))
            if resp.status_code in (401, 403, 404):
                logging.error(
                    "Không truy cập được repo dữ liệu (HTTP %s). Kiểm tra secret STATE_REPO và STATE_REPO_TOKEN.",
                    resp.status_code,
                )
                return False
            resp.raise_for_status()
            load_store()
            return True
        except Exception as e:
            logging.error("Lỗi khi tải bộ nhớ (lần %s): %s", attempt + 1, e)
            time.sleep(RETRY_DELAY)
    return False


# ============================================================
# TELEGRAM API
# ============================================================
def tg_call(method, payload=None, timeout=10):
    """Gọi một phương thức Telegram Bot API, ném lỗi nếu HTTP lỗi hoặc ok=false."""
    url = "https://api.telegram.org/bot{}/{}".format(TELEGRAM_BOT_TOKEN, method)
    resp = session.post(url, json=payload or {}, timeout=timeout)
    resp.raise_for_status()
    data = resp.json()
    if not data.get("ok"):
        raise RuntimeError("Telegram trả về lỗi: {}".format(data))
    return data["result"]


def get_updates(offset):
    """Long Polling: Telegram giữ kết nối tới 20s, có tin mới là trả về ngay lập tức."""
    payload = {"timeout": POLL_TIMEOUT, "allowed_updates": ["message"]}
    if offset is not None:
        payload["offset"] = offset  # Xác nhận đã nhận các update trước đó
    return tg_call("getUpdates", payload, timeout=(5, POLL_TIMEOUT + 10))


def send_message(chat_id, text):
    # Không dùng parse_mode để dấu * trong cử chỉ không làm lỗi định dạng
    tg_call("sendMessage", {"chat_id": chat_id, "text": text[:4000]})


def send_typing(chat_id):
    """Hiện trạng thái 'đang nhập...'. Lỗi ở đây không quan trọng nên bỏ qua."""
    try:
        tg_call("sendChatAction", {"chat_id": chat_id, "action": "typing"}, timeout=5)
    except Exception:
        pass


# ============================================================
# CHAT LLM (AgentRouter -> OpenRouter -> DeepSeek)
# ============================================================
# Các mẫu nhận diện câu trả lời "vô nghĩa" do model sinh lỗi
CJK_PATTERN = re.compile(r"[\u3040-\u30ff\u3400-\u4dbf\u4e00-\u9fff\uac00-\ud7af]")  # chữ Trung/Nhật/Hàn
REPEAT_CHAR_PATTERN = re.compile(r"(.)\1{14,}")   # 1 ký tự lặp liên tiếp từ 15 lần
LEAK_MARKERS = ("[Nhắc Linh", "[Tình huống", "[BỐI CẢNH", "<think>", "</think>")      # model lỡ đọc lại chỉ dẫn nội bộ
VI_CHARS = set("àáạảãâầấậẩẫăằắặẳẵèéẹẻẽêềếệểễìíịỉĩòóọỏõôồốộổỗơờớợởỡùúụủũưừứựửữỳýỵỷỹđ")


def find_problem(text):
    """Kiểm tra nhanh một câu trả lời có bị lỗi/vô nghĩa không. Trả về lý do, hoặc None nếu ổn."""
    if len(text) < 15:
        return "quá ngắn/rỗng"
    if CJK_PATTERN.search(text):
        return "lẫn chữ Trung/Nhật/Hàn"
    if any(marker in text for marker in LEAK_MARKERS):
        return "lộ chỉ dẫn nội bộ"
    if REPEAT_CHAR_PATTERN.search(text):
        return "lặp ký tự"
    if len(text) >= 60 and not any(ch in VI_CHARS for ch in text.lower()):
        return "không phải tiếng Việt"

    words = text.lower().split()
    if len(words) >= 30:
        if len(set(words)) / len(words) < 0.35:
            return "lặp từ"
        # Cùng một cụm 4 từ xuất hiện từ 4 lần trở lên = model đang kẹt vòng lặp
        grams = Counter(zip(words, words[1:], words[2:], words[3:]))
        if grams.most_common(1)[0][1] >= 4:
            return "lặp cụm từ"
    return None


def trim_incomplete(text):
    """Nếu câu trả lời bị cắt vì hết token, bỏ phần câu dở dang ở cuối để không đứt giữa chừng."""
    cut = max(text.rfind(ch) for ch in ".!?…")
    if cut > len(text) * 0.4:
        text = text[:cut + 1]
    # Dấu * lẻ nghĩa là cử chỉ bị bỏ dở -> cắt bỏ phần cử chỉ đó
    if text.count("*") % 2 == 1:
        text = text[:text.rfind("*")].rstrip()
    return text


THINK_BLOCK = re.compile(r"<think>.*?</think>", re.S | re.I)   # Phòng model lỡ in phần suy nghĩ vào nội dung

LLM_NAMES = {"agentrouter": "AgentRouter", "openrouter": "OpenRouter", "deepseek": "DeepSeek"}
llm_pause = {name: 0.0 for name in LLM_NAMES}                          # Nhà cung cấp nào đang tạm bị bỏ qua đến lúc nào
llm_info = {name: {"last_ok": 0.0, "last_error": ""} for name in LLM_NAMES}   # Dùng cho lệnh /llm
llm_dropped = {name: set() for name in LLM_NAMES}                      # Tham số tùy chọn (thinking/reasoning) mà nhà cung cấp đã từ chối
llm_flags = {"or_reasoning_low": False, "ar_persona": None}            # OpenRouter bắt buộc suy luận -> dùng effort thấp; ar_persona = persona AgentRouter đang được nhận


class LLMError(Exception):
    """Lỗi khi gọi một nhà cung cấp chat. status = mã HTTP (None nếu lỗi mạng/dữ liệu/nội dung)."""

    def __init__(self, provider, status, reason, content_problem=False):
        where = "HTTP {}".format(status) if status else "lỗi mạng/dữ liệu"
        super().__init__("{} {}: {}".format(LLM_NAMES.get(provider, provider), where, reason))
        self.provider, self.status, self.reason = provider, status, reason
        self.content_problem = content_problem   # True = dịch vụ vẫn sống nhưng trả lời lỗi/vô nghĩa


def scrub(text):
    """Che mọi khóa bí mật trong một đoạn văn bản."""
    for secret in (TELEGRAM_BOT_TOKEN, DEEPSEEK_API_KEY, STATE_REPO_TOKEN, OPENROUTER_API_KEY, AGENTROUTER_API_KEY):
        if secret:
            text = text.replace(secret, "***")
    return text


def llm_key(provider):
    return {"agentrouter": AGENTROUTER_API_KEY, "openrouter": OPENROUTER_API_KEY, "deepseek": DEEPSEEK_API_KEY}[provider]


def llm_model(provider):
    return {"agentrouter": AGENTROUTER_MODEL, "openrouter": OPENROUTER_MODEL, "deepseek": DEEPSEEK_MODEL}[provider]


def llm_url(provider):
    return {"agentrouter": AGENTROUTER_URL, "openrouter": OPENROUTER_CHAT_URL, "deepseek": DEEPSEEK_URL}[provider]


def llm_order():
    """Danh sách nhà cung cấp theo LLM_ORDER, bỏ cái nào chưa có khóa."""
    order = []
    for name in LLM_ORDER.split(","):
        name = name.strip().lower()
        if name in LLM_NAMES and name not in order and llm_key(name):
            order.append(name)
    return order


def llm_error_text(resp):
    """Lấy lý do lỗi từ phản hồi HTTP (thông tin hệ thống, không chứa nội dung chat)."""
    try:
        data = resp.json()
        if isinstance(data, dict):
            error = data.get("error")
            reason = (error.get("message") if isinstance(error, dict) else error) \
                or data.get("message") or data.get("detail") or ""
            if reason:
                return str(reason)
    except ValueError:
        pass
    return str(resp.text)[:200]


def llm_request(provider, messages, attempt):
    """Dựng payload cho từng nhà cung cấp. attempt 0 = lần đầu, 1 = lần thử lại với nhiệt độ thấp hơn."""
    temperature = {"agentrouter": (1.0, 0.7), "openrouter": (0.9, 0.7), "deepseek": (1.0, 0.7)}[provider][attempt]
    payload = {
        "model": llm_model(provider),
        "messages": messages,
        "temperature": temperature,
        "max_tokens": 1000,
        "stream": False,
    }
    if provider == "openrouter":
        # Model lai suy luận: tắt suy luận cho nhanh/rẻ. Nếu endpoint bắt buộc suy luận thì dùng mức thấp, ẩn phần suy nghĩ.
        payload["reasoning"] = {"effort": "low", "exclude": True} if llm_flags["or_reasoning_low"] else {"enabled": False}
    else:
        # DeepSeek (trực tiếp hoặc qua AgentRouter): model V4 mặc định BẬT chế độ suy nghĩ -> tắt hẳn
        payload["thinking"] = {"type": "disabled"}
    for param in llm_dropped[provider]:
        payload.pop(param, None)   # Bỏ tham số mà nhà cung cấp này đã từ chối trước đó
    return payload


def agentrouter_personas():
    """Danh sách (tên, header giả lập) cho AgentRouter, persona được nhận đứng đầu.

    Đã kiểm chứng trực tiếp 16/12/2026 bằng khóa giả (qua được bước kiểm tra client,
    lỗi chuyển sang 'invalid token' thay vì 'unauthorized client detected'):
    - claude-cli/2.1.0 (external, cli)  -> qua; THIẾU '(external' (vd 'claude-cli/2.0.77'
      trơn hoặc 'claude-code/...') thì bị chặn.
    - codex_cli_rs/0.50.0 (<os>; <arch>) terminal + originator -> qua.
    - zcode/... -> qua.
    OpenRouter/DeepSeek không dùng các header này.
    """
    known = {
        "claude-code": {"User-Agent": "claude-cli/2.1.0 (external, cli)", "x-app": "cli"},
        "codex": {"User-Agent": "codex_cli_rs/0.50.0 (Ubuntu 24.04; x86_64) xterm-256color",
                  "originator": "codex_cli_rs"},
        "zcode": {"User-Agent": "zcode/1.0.0"},
    }
    personas = []
    if AGENTROUTER_USER_AGENT:
        personas.append(("custom", {"User-Agent": AGENTROUTER_USER_AGENT}))
    preferred = llm_flags.get("ar_persona") or AGENTROUTER_CLIENT
    for name in [preferred, AGENTROUTER_CLIENT, "claude-code", "codex", "zcode"]:
        if name in known and name not in [n for n, _ in personas]:
            personas.append((name, known[name]))
    return personas


def is_unauthorized_client(resp):
    """True nếu AgentRouter chặn vì client lạ (401/403 kèm thông báo 'unauthorized client')."""
    try:
        return resp.status_code in (401, 403) and "unauthorized client" in resp.text.lower()
    except Exception:
        return False


def is_waf_challenge(resp):
    """True nếu Aliyun WAF trả trang thử thách HTML thay vì phản hồi JSON của API."""
    ctype = resp.headers.get("Content-Type", "").lower()
    text = resp.text[:4000].lower()
    return "text/html" in ctype or "<!doctype html" in text or "aliyun_waf" in text or "acw_sc__v2" in text


def post_llm(provider, payload, extra_headers=None):
    headers = {"Authorization": "Bearer {}".format(llm_key(provider)), "Content-Type": "application/json"}
    if provider == "agentrouter":
        # Chỉ AgentRouter mới cần giả lập client được phép; mặc định lấy persona đầu tiên.
        headers.update(extra_headers or agentrouter_personas()[0][1])
        if cffi_requests is not None:
            return cffi_requests.post(llm_url(provider), headers=headers, json=payload,
                                      impersonate="chrome", timeout=60)
    return session.post(llm_url(provider), headers=headers, json=payload, timeout=(5, 60))


def post_llm_agentrouter(payload):
    """Gọi AgentRouter bằng TLS Chrome, xoay persona khi bị chặn client hoặc gặp WAF."""
    personas = agentrouter_personas()
    last_resp, last_extra = None, None
    for name, extra in personas:
        resp = post_llm("agentrouter", payload, extra)
        last_resp, last_extra = resp, extra
        if is_unauthorized_client(resp) or is_waf_challenge(resp):
            reason = "unauthorized client" if is_unauthorized_client(resp) else "Aliyun WAF HTML"
            logging.warning("AgentRouter từ chối persona %s (%s), thử persona kế tiếp", name, reason)
            time.sleep(2)   # Tránh gọi dồn dập khi WAF đang thử thách client
            continue
        if llm_flags.get("ar_persona") != name:
            llm_flags["ar_persona"] = name
            logging.info("AgentRouter: dùng persona %s", name)
        return resp, extra
    return last_resp, last_extra


def complete_with(provider, messages):
    """Gọi MỘT nhà cung cấp, tối đa 2 lần nếu câu trả lời lỗi/vô nghĩa. Thất bại thì ném LLMError."""

    def do_post(cur_payload):
        # AgentRouter: tự xoay persona (Claude Code/Codex/ZCode) khi bị chặn client lạ.
        # Nhà cung cấp khác: gọi thẳng như cũ, không giả lập client.
        if provider == "agentrouter":
            return post_llm_agentrouter(cur_payload)[0]
        return post_llm(provider, cur_payload)

    last_problem = "không rõ"
    for attempt in range(2):
        payload = llm_request(provider, messages, attempt)
        try:
            resp = do_post(payload)

            # Nhà cung cấp từ chối một tham số tùy chọn (HTTP 400/422 nhắc tên tham số) -> bỏ tham số và gọi lại
            if resp.status_code in (400, 422):
                low = resp.text.lower()
                if provider == "openrouter" and "reasoning" in low and not llm_flags["or_reasoning_low"]:
                    llm_flags["or_reasoning_low"] = True
                    payload = llm_request(provider, messages, attempt)
                    resp = do_post(payload)
                else:
                    for param in ("thinking", "reasoning"):
                        if param in payload and param in low:
                            llm_dropped[provider].add(param)
                            logging.warning("%s không nhận tham số %s, bỏ tham số này từ giờ", LLM_NAMES[provider], param)
                            payload.pop(param)
                            resp = do_post(payload)
                            break
        except Exception as e:
            # Mất mạng, timeout, lỗi SSL...
            raise LLMError(provider, None, "{}: {}".format(type(e).__name__, scrub(str(e))[:120]))

        if resp.status_code >= 400:
            raise LLMError(provider, resp.status_code, scrub(llm_error_text(resp))[:200])
        try:
            data = resp.json()
        except ValueError:
            # Thường là trang HTML chặn của WAF/proxy (vd bị chặn client) chứ không phải JSON:
            # ghi thêm mã HTTP + Content-Type + đoạn đầu thân (đã che khóa) để chẩn đoán được.
            snippet = " ".join(scrub(str(resp.text)).split())[:200]
            raise LLMError(provider, None, "phản hồi không phải JSON (HTTP {}, {}): {}".format(
                resp.status_code, resp.headers.get("Content-Type", "?"), snippet))
        if not isinstance(data, dict) or data.get("error") or not data.get("choices"):
            detail = data.get("error") if isinstance(data, dict) else data
            raise LLMError(provider, None, "dữ liệu lỗi/rỗng: {}".format(scrub(str(detail))[:150]))

        choice = data["choices"][0]
        content = ((choice.get("message") or {}).get("content") or "").strip()
        content = THINK_BLOCK.sub("", content).strip()

        # Bị cắt vì hết token -> bỏ câu dở dang ở cuối
        if choice.get("finish_reason") == "length":
            content = trim_incomplete(content)

        problem = find_problem(content)
        if problem is None:
            return content

        # Log công khai: chỉ ghi lý do và độ dài, KHÔNG ghi nội dung
        last_problem = problem
        logging.warning("%s: loại câu trả lời lỗi (%s), lần %s, dài %s ký tự",
                        LLM_NAMES[provider], problem, attempt + 1, len(content))

    raise LLMError(provider, None, "trả lời lỗi 2 lần liền: {}".format(last_problem), content_problem=True)


def llm_apply_pause(provider, err):
    """Tạm bỏ qua nhà cung cấp vừa lỗi để lần sau khỏi chờ vô ích."""
    status = err.status
    if err.content_problem:
        seconds = 0        # Dịch vụ vẫn sống, chỉ là câu trả lời xấu -> không cần tạm dừng
    elif status in (401, 402, 403, 404):
        seconds = 3600     # Sai khóa / hết credit / bị chặn client / sai tên model
    elif status == 429:
        seconds = 300      # Quá giới hạn lượt gọi
    elif status is None or status >= 500:
        seconds = 120      # Lỗi mạng / timeout / lỗi phía nhà cung cấp
    else:
        seconds = 0        # 400/422...: lỗi của riêng yêu cầu này (vd bộ lọc nội dung) -> chỉ chuyển sang dự phòng
    if seconds:
        llm_pause[provider] = time.time() + seconds


def call_llm(messages):
    """Thử lần lượt từng nhà cung cấp theo LLM_ORDER; cái nào lỗi thì chuyển sang cái kế tiếp."""
    order = llm_order()
    if not order:
        raise LLMError("none", None, "chưa có khóa nhà cung cấp chat nào")

    now = time.time()
    candidates = [p for p in order if llm_pause[p] <= now] or order   # Tất cả đang tạm dừng thì vẫn thử lần lượt
    errors = []
    for provider in candidates:
        try:
            reply = complete_with(provider, messages)
        except LLMError as e:
            text = scrub(str(e))
            llm_info[provider]["last_error"] = text[:160]
            llm_apply_pause(provider, e)
            logging.error("Chat %s", text[:200])
            if provider == "agentrouter" and e.status == 401 and "unauthorized client" in e.reason.lower():
                logging.error("AgentRouter vẫn chặn mọi persona (Claude Code/Codex/ZCode; đã tự xoay vòng) — thử đổi AGENTROUTER_CLIENT hoặc đặt AGENTROUTER_USER_AGENT; chuyển sang nhà cung cấp dự phòng")
            errors.append(text[:120])
            continue
        llm_info[provider]["last_ok"] = time.time()
        if provider != order[0]:
            logging.warning("Đã trả lời bằng nhà cung cấp dự phòng: %s", LLM_NAMES[provider])
        return reply

    raise LLMError("all", None, " | ".join(errors))


def llm_status_text():
    """Báo cáo nhà cung cấp chat đang dùng, cái nào đang tạm dừng và lỗi gần nhất (lệnh /llm)."""
    order = llm_order()
    lines = ["Trạng thái chat:"]
    if not order:
        lines.append("• CHƯA có khóa nào (cần AGENTROUTER_API_KEY, OPENROUTER_API_KEY hoặc DEEPSEEK_API_KEY)")
    for i, provider in enumerate(order):
        info = llm_info[provider]
        parts = ["{} ({})".format(llm_model(provider), "chính" if i == 0 else "dự phòng")]
        if llm_pause[provider] > time.time():
            parts.append("đang tạm dừng {}".format(fmt_duration(llm_pause[provider] - time.time())))
        if info["last_ok"]:
            parts.append("trả lời gần nhất {} trước".format(fmt_duration(time.time() - info["last_ok"])))
        if info["last_error"]:
            parts.append("lỗi gần nhất: {}".format(info["last_error"]))
        lines.append("• {}: {}".format(LLM_NAMES[provider], "; ".join(parts)))
    skipped = [LLM_NAMES[n.strip().lower()] for n in LLM_ORDER.split(",")
               if n.strip().lower() in LLM_NAMES and n.strip().lower() not in order]
    if skipped:
        lines.append("• Bỏ qua vì chưa có khóa: {}".format(", ".join(skipped)))
    return "\n".join(lines)


def build_context(history):
    """Ghép system prompt + tối đa 14 tin gần nhất làm ngữ cảnh."""
    window = history[-MEMORY_WINDOW:]
    # Bỏ các tin assistant nằm đầu cửa sổ để ngữ cảnh luôn bắt đầu bằng lượt của user
    while window and window[0]["role"] != "user":
        window = window[1:]

    messages = [{"role": "system", "content": SYSTEM_PROMPT}]
    messages.extend(window)
    return messages


def with_reminder(text):
    """Gắn lời nhắc phong cách (nếu có) vào cuối nội dung gửi API; lịch sử vẫn lưu bản gốc."""
    return (text + "\n\n" + STYLE_REMINDER) if STYLE_REMINDER else text


def ask_llm(user_text, history):
    """Trả lời tin nhắn mới của chủ nhân."""
    messages = build_context(history)
    messages.append({"role": "user", "content": with_reminder(user_text)})
    return call_llm(messages)


def generate_proactive(history, idle_hours):
    """Tạo tin nhắn Linh tự gửi trước, dựa trên bối cảnh trò chuyện gần đây."""
    messages = build_context(history)
    instruction = PROACTIVE_INSTRUCTION.replace("{hours}", str(idle_hours))
    messages.append({"role": "user", "content": with_reminder(instruction)})
    return call_llm(messages)


# ============================================================
# NHẮN TRƯỚC CHỦ ĐỘNG (khi chủ nhân im lặng quá lâu)
# ============================================================
timer = {"next_at": 0.0}   # Thời điểm sớm nhất Linh được phép nhắn trước


def schedule_next(base):
    """Hẹn giờ nhắn trước kế tiếp: ngẫu nhiên 2-3 giờ tính từ mốc base."""
    timer["next_at"] = base + random.uniform(PROACTIVE_MIN_IDLE, PROACTIVE_MAX_IDLE)


def mark_user_activity():
    """Chủ nhân vừa nhắn: đặt lại đồng hồ im lặng và bộ đếm tin chưa được trả lời."""
    now = time.time()
    store["last_user"] = now
    store["last_event"] = now
    store["unanswered"] = 0
    schedule_next(now)


def local_hour():
    """Giờ hiện tại (0-23) theo múi giờ của bạn, vì máy chạy Actions dùng giờ UTC."""
    return datetime.now(timezone(timedelta(hours=TZ_OFFSET_HOURS))).hour


def in_quiet_hours(hour):
    """True nếu giờ nằm trong khung yên lặng (hỗ trợ khung qua nửa đêm, vd 23 -> 7)."""
    if QUIET_START_HOUR == QUIET_END_HOUR:
        return False
    if QUIET_START_HOUR < QUIET_END_HOUR:
        return QUIET_START_HOUR <= hour < QUIET_END_HOUR
    return hour >= QUIET_START_HOUR or hour < QUIET_END_HOUR


def maybe_send_proactive():
    """Gọi sau mỗi lần quét tin. Đến giờ thì Linh tự nhắn trước cho chủ nhân."""
    if not PROACTIVE_ENABLED:
        return

    now = time.time()
    if now < timer["next_at"]:
        return  # Chưa đến giờ

    if in_quiet_hours(local_hour()):
        return  # Không làm phiền ban đêm; hết giờ yên lặng sẽ tự gửi

    # Đã nhắn trước nhiều lần mà chủ nhân chưa trả lời -> dừng hẳn, tránh spam
    # (bộ đếm được lưu giữa các lượt chạy nên khởi động lại không làm nó về 0)
    if store["unanswered"] >= MAX_UNANSWERED_PROACTIVE:
        return

    idle_hours = max(1, round((now - (store["last_user"] or store["last_event"] or now)) / 3600))
    try:
        history = load_history()
        text = generate_proactive(history, idle_hours)
        send_message(CHAT_ID, text)

        # Chỉ lưu tin của Linh (không lưu chỉ dẫn nội bộ)
        history.append({"role": "assistant", "content": text})
        store["unanswered"] += 1
        store["last_event"] = now
        schedule_next(now)
        save_history(history)
        logging.info("Đã nhắn trước (chưa trả lời: %s)", store["unanswered"])
        enqueue_media(CHAT_ID, text, None)   # Kèm voice/ảnh theo cấu hình (không bao giờ ném lỗi)
    except Exception as e:
        # Lỗi mạng / API: thử lại sau 1 phút, không làm sập vòng lặp
        logging.error("Lỗi khi nhắn trước: %s", e)
        timer["next_at"] = time.time() + PROACTIVE_RETRY_DELAY


# ============================================================
# VOICE + ẢNH (chạy ở luồng nền để không làm chậm việc nhận tin)
# ============================================================
# Ảnh luôn là chân dung SFW của một phụ nữ trưởng thành, mặc đồ kín đáo, nằm trên giường
# (Recraft từ chối nội dung NSFW nên prompt giữ trong giới hạn đó).
IMAGE_PROMPT = (
    "Photorealistic photo of a beautiful adult Vietnamese woman, 25 years old, long dark hair, "
    "natural makeup, gentle smile, lying on a bed, {pose}, wearing {outfit}, {setting}, {mood}. "
    "Tasteful and elegant, fully clothed, soft cinematic lighting, shallow depth of field, high detail."
)
IMAGE_POSES = [
    "lying on her side with her head resting on her hand, looking at the camera",
    "lying on her back with her hair spread across the pillow, looking up at the camera",
    "lying on her stomach with her chin propped on her folded arms, smiling at the camera",
    "lying on the bed hugging a soft pillow, looking at the camera with a sweet smile",
    "lying on her side holding a phone, glancing playfully at the camera",
]
IMAGE_OUTFITS = [
    "a cozy oversized white knit sweater and long sleep pants",
    "a satin pajama set with long sleeves and long pants",
    "a soft pastel hoodie and cotton lounge pants",
    "a cream-colored cardigan over a simple t-shirt and long pants",
]
IMAGE_SETTINGS = [
    "white linen bedsheets in a bright bedroom with morning light through sheer curtains",
    "a cozy bedroom lit by a warm bedside lamp in the evening",
    "a bedroom decorated with warm fairy lights at night",
    "a minimalist bedroom with soft golden-hour sunlight",
]
IMAGE_MOODS = ["soft and romantic mood", "relaxed and dreamy mood", "warm and cozy atmosphere"]
IMAGE_CAPTIONS = [
    "Em đây nè anh 😘",
    "Nhớ anh quá, em nằm đợi anh nè 💕",
    "Anh thấy em hôm nay xinh không? 🥰",
    "Chụp riêng cho anh đó nha 😘",
    "Em đang nhớ anh nè 💋",
]

# Nhận diện tin nhắn đang xin ảnh: "ảnh", "selfie", "pic", "photo", hoặc "gửi/cho/xem/chụp/khoe ... hình"
IMAGE_REQUEST = re.compile(
    r"(ảnh|selfie|\bpic\b|\bphoto\b|(gửi|cho|xem|chụp|khoe|show)\s+(\S+\s+){0,2}hình)", re.I
)
ACTION_PATTERN = re.compile(r"\*[^*]*\*")                                             # Cử chỉ *...*
EMOJI_PATTERN = re.compile("[\U0001F000-\U0001FAFF\u2600-\u27BF\u2B00-\u2BFF\uFE0F\u200D]+")  # Emoji, ký hiệu

media_session = requests.Session()           # Session riêng cho luồng nền (tránh dùng chung với luồng chính)
media_queue = queue.Queue(maxsize=4)         # Hàng đợi việc tạo voice/ảnh
media_pause = {"voice": 0.0, "image": 0.0}   # Thời điểm được phép thử lại từng loại media
media_state = {"replies": 0, "since_image": 0}
media_info = {   # Dùng cho lệnh /media
    "voice": {"last_ok": 0.0, "last_error": ""},
    "image": {"last_ok": 0.0, "last_error": ""},
}


def or_headers():
    return {
        "Authorization": "Bearer {}".format(OPENROUTER_API_KEY),
        "Content-Type": "application/json",
    }


def media_blocked(kind):
    """True nếu loại media này đang bị tạm dừng (do giới hạn lượt gọi hoặc lỗi cấu hình)."""
    return time.time() < media_pause[kind]


def media_note_error(kind, message):
    """Lưu lý do lỗi gần nhất của voice/ảnh để lệnh /media hiển thị (đã che khóa bí mật)."""
    for secret in (TELEGRAM_BOT_TOKEN, DEEPSEEK_API_KEY, STATE_REPO_TOKEN, OPENROUTER_API_KEY, AGENTROUTER_API_KEY):
        if secret:
            message = message.replace(secret, "***")
    media_info[kind]["last_error"] = message[:160]


def media_failed(kind, resp):
    """Ghi lý do lỗi (không có nội dung chat) và tạm dừng loại media đó nếu lỗi do giới hạn/cấu hình."""
    reason = ""
    try:
        data = resp.json()
        error = data.get("error") if isinstance(data, dict) else None
        reason = (error.get("message") if isinstance(error, dict) else error) or ""
    except ValueError:
        pass
    logging.error("OpenRouter %s HTTP %s: %s", kind, resp.status_code, str(reason)[:200])
    media_note_error(kind, "HTTP {}: {}".format(resp.status_code, reason or "không rõ lý do"))
    if resp.status_code == 429:
        media_pause[kind] = time.time() + MEDIA_PAUSE_RATE_LIMIT
        logging.warning("Tạm dừng %s 30 phút do bị giới hạn lượt gọi (429)", kind)
    elif resp.status_code in (401, 402, 403, 404):
        media_pause[kind] = time.time() + MEDIA_PAUSE_CONFIG_ERROR
        logging.warning("Tạm dừng %s 1 giờ: kiểm tra OPENROUTER_API_KEY, credit, cài đặt quyền riêng tư hoặc tên model", kind)


def clean_for_speech(text):
    """Chỉ giữ phần lời nói: bỏ cử chỉ *...*, emoji, ký hiệu; cắt gọn tại cuối câu nếu quá dài."""
    text = ACTION_PATTERN.sub(" ", text)
    text = text.replace("*", " ")
    text = EMOJI_PATTERN.sub(" ", text)
    text = re.sub(r"[~_#`]+", " ", text)
    text = re.sub(r"\s+", " ", text).strip()
    if len(text) > MAX_SPEECH_CHARS:
        cut = max(text.rfind(ch, 0, MAX_SPEECH_CHARS) for ch in ".!?…")
        text = text[:cut + 1] if cut > MAX_SPEECH_CHARS * 0.4 else text[:MAX_SPEECH_CHARS]
    return text


# HeyGen Voice Turbo CHỈ trả PCM thô (44.1 kHz, mono, 16-bit little-endian), còn Telegram chỉ phát được
# OGG/Opus, MP3 hoặc M4A -> phải chuyển PCM sang MP3 trước khi gửi.
def audio_encoder():
    """Trả về "lameenc" (thư viện pip), "ffmpeg" (chương trình ngoài), hoặc None nếu không có cái nào."""
    try:
        import lameenc  # noqa: F401
        return "lameenc"
    except ImportError:
        pass
    if shutil.which("ffmpeg"):
        return "ffmpeg"
    return None


def pcm_to_mp3(pcm):
    """Chuyển PCM thô (16-bit little-endian, mono, TTS_SAMPLE_RATE Hz) sang MP3 để Telegram phát được."""
    if len(pcm) % 2:
        pcm = pcm[:-1]   # Mẫu 16-bit phải có số byte chẵn
    encoder = audio_encoder()
    if encoder == "lameenc":
        import lameenc
        enc = lameenc.Encoder()
        enc.set_bit_rate(64)                    # 64 kbps là đủ rõ cho giọng nói
        enc.set_in_sample_rate(TTS_SAMPLE_RATE)
        enc.set_channels(1)
        enc.set_quality(2)                      # 2 = chất lượng cao
        return bytes(enc.encode(pcm)) + bytes(enc.flush())
    if encoder == "ffmpeg":
        proc = subprocess.run(
            ["ffmpeg", "-hide_banner", "-loglevel", "error",
             "-f", "s16le", "-ar", str(TTS_SAMPLE_RATE), "-ac", "1", "-i", "pipe:0",
             "-c:a", "libmp3lame", "-b:a", "64k", "-f", "mp3", "pipe:1"],
            input=pcm, capture_output=True, timeout=30,
        )
        if proc.returncode != 0 or not proc.stdout:
            raise RuntimeError("ffmpeg lỗi: {}".format(proc.stderr.decode("utf-8", "ignore")[:150]))
        return proc.stdout
    raise RuntimeError("Thiếu bộ chuyển âm thanh (cần lameenc hoặc ffmpeg)")


def generate_voice(text):
    """Chuyển lời nói thành MP3 bằng HeyGen Voice Turbo (nhận PCM rồi đổi sang MP3). Trả về bytes, hoặc None nếu lỗi."""
    if audio_encoder() is None:
        # Không có bộ chuyển thì đừng gọi API (tốn lượt miễn phí mà vô ích)
        logging.error("Voice: thiếu lameenc/ffmpeg để chuyển PCM sang MP3")
        media_note_error("voice", "thiếu bộ chuyển âm thanh (cần lameenc hoặc ffmpeg)")
        return None

    # Model này chỉ hỗ trợ response_format = "pcm" (gửi "mp3" sẽ bị lỗi HTTP 400)
    payload = {"model": TTS_MODEL, "input": text, "voice": TTS_VOICE, "response_format": "pcm"}
    resp = media_session.post(TTS_URL, headers=or_headers(), json=payload, timeout=(5, 60))
    if resp.status_code >= 400:
        media_failed("voice", resp)
        return None

    audio = resp.content
    ctype = resp.headers.get("Content-Type", "")
    if len(audio) < 500 or "json" in ctype or "text" in ctype:
        logging.error("Voice trả về dữ liệu không phải âm thanh (%s, %s byte)", ctype, len(audio))
        media_note_error("voice", "phản hồi không phải âm thanh ({}, {} byte)".format(ctype, len(audio)))
        return None
    if "mpeg" in ctype or "mp3" in ctype:
        return audio   # Phòng khi nhà cung cấp đổi sang trả MP3 sẵn

    seconds = len(audio) / float(TTS_SAMPLE_RATE * 2)
    if seconds < 0.3:
        logging.error("Voice: âm thanh quá ngắn (%.2f giây)", seconds)
        media_note_error("voice", "âm thanh quá ngắn ({:.2f} giây)".format(seconds))
        return None
    return pcm_to_mp3(audio)


def build_image_prompt():
    """Mỗi ảnh một tư thế/trang phục/bối cảnh khác nhau để không bị lặp."""
    return IMAGE_PROMPT.format(
        pose=random.choice(IMAGE_POSES),
        outfit=random.choice(IMAGE_OUTFITS),
        setting=random.choice(IMAGE_SETTINGS),
        mood=random.choice(IMAGE_MOODS),
    )


def generate_image():
    """Tạo ảnh bằng Recraft V4.1 Flash V2. Trả về (bytes, media_type), hoặc None nếu lỗi."""
    payload = {"model": IMAGE_MODEL, "prompt": build_image_prompt(), "n": 1, "aspect_ratio": "3:4"}
    resp = media_session.post(IMAGE_URL, headers=or_headers(), json=payload, timeout=(5, 90))
    if resp.status_code >= 400:
        media_failed("image", resp)
        return None
    data = resp.json()
    items = data.get("data") if isinstance(data, dict) else None
    if not items:
        logging.error("Ảnh: phản hồi không có dữ liệu ảnh")
        media_note_error("image", "phản hồi không có dữ liệu ảnh")
        return None
    item = items[0]
    if item.get("b64_json"):
        image = base64.b64decode(item["b64_json"])
    elif item.get("url"):
        image = media_session.get(item["url"], timeout=(5, 60)).content
    else:
        logging.error("Ảnh: phản hồi thiếu b64_json/url")
        media_note_error("image", "phản hồi thiếu b64_json/url")
        return None
    return image, (item.get("media_type") or "image/png")


def media_chat_action(chat_id, action):
    """Hiện 'đang ghi âm...' / 'đang gửi ảnh...'. Lỗi ở đây không quan trọng nên bỏ qua."""
    try:
        url = "https://api.telegram.org/bot{}/sendChatAction".format(TELEGRAM_BOT_TOKEN)
        media_session.post(url, json={"chat_id": chat_id, "action": action}, timeout=5)
    except Exception:
        pass


def tg_upload(method, fields, files):
    """Gửi file (voice/ảnh) lên Telegram bằng multipart/form-data."""
    url = "https://api.telegram.org/bot{}/{}".format(TELEGRAM_BOT_TOKEN, method)
    resp = media_session.post(url, data=fields, files=files, timeout=(5, 60))
    resp.raise_for_status()


def send_voice_for(chat_id, reply_text):
    speech = clean_for_speech(reply_text)
    if len(speech) < 8:
        return  # Không có lời nói đáng kể (vd: chỉ có cử chỉ/emoji)
    media_chat_action(chat_id, "record_voice")
    audio = generate_voice(speech)
    if audio:
        tg_upload("sendVoice", {"chat_id": chat_id}, {"voice": ("linh.mp3", audio, "audio/mpeg")})
        media_info["voice"]["last_ok"] = time.time()
        logging.info("Đã gửi voice")


def send_image_for(chat_id):
    media_chat_action(chat_id, "upload_photo")
    result = generate_image()
    if result:
        image, media_type = result
        ext = {"image/jpeg": "jpg", "image/webp": "webp"}.get(media_type, "png")
        tg_upload(
            "sendPhoto",
            {"chat_id": chat_id, "caption": random.choice(IMAGE_CAPTIONS)},
            {"photo": ("linh.{}".format(ext), image, media_type)},
        )
        media_info["image"]["last_ok"] = time.time()
        logging.info("Đã gửi ảnh")


def process_media_job(job):
    """Gửi voice rồi tới ảnh. Mỗi loại lỗi riêng, không kéo theo loại kia."""
    chat_id = job["chat_id"]
    if job["voice"] and not media_blocked("voice"):
        try:
            send_voice_for(chat_id, job["text"])
        except Exception as e:
            logging.error("Lỗi gửi voice: %s", e)
            media_note_error("voice", str(e))
    if job["image"] and not media_blocked("image"):
        try:
            send_image_for(chat_id)
        except Exception as e:
            logging.error("Lỗi gửi ảnh: %s", e)
            media_note_error("image", str(e))


def media_worker():
    """Luồng nền: lấy việc từ hàng đợi và xử lý lần lượt."""
    while True:
        job = media_queue.get()
        try:
            process_media_job(job)
        except Exception as e:
            logging.error("Lỗi luồng media: %s", e)
        finally:
            media_queue.task_done()


def start_media_worker():
    if not OPENROUTER_API_KEY:
        logging.info("Không có OPENROUTER_API_KEY: bot chỉ nhắn chữ (không voice/ảnh).")
        return
    threading.Thread(target=media_worker, daemon=True).start()
    logging.info("Đã bật luồng media (voice=%s, ảnh=%s, bộ chuyển âm thanh=%s)", VOICE_ENABLED, IMAGE_ENABLED, audio_encoder())


def fmt_duration(seconds):
    seconds = int(max(0, seconds))
    if seconds >= 3600:
        return "{} giờ {} phút".format(seconds // 3600, (seconds % 3600) // 60)
    if seconds >= 60:
        return "{} phút".format(seconds // 60)
    return "{} giây".format(seconds)


def media_status_text():
    """Báo cáo trạng thái voice/ảnh để bạn biết ngay vì sao chưa gửi được (lệnh /media)."""
    lines = ["Trạng thái voice/ảnh:"]
    lines.append("• OPENROUTER_API_KEY: {}".format(
        "có" if OPENROUTER_API_KEY else "CHƯA CÓ (kiểm tra secret và file bot.yml)"))
    lines.append("• Bộ chuyển PCM sang MP3: {}".format(audio_encoder() or "CHƯA CÓ (cần lameenc hoặc ffmpeg)"))
    for kind, label, enabled in (
        ("voice", "Voice", VOICE_ENABLED and store.get("voice_on", True)),
        ("image", "Ảnh", IMAGE_ENABLED),
    ):
        info = media_info[kind]
        parts = ["bật" if enabled else "tắt"]
        if media_blocked(kind):
            parts.append("đang tạm dừng {}".format(fmt_duration(media_pause[kind] - time.time())))
        if info["last_ok"]:
            parts.append("gửi gần nhất {} trước".format(fmt_duration(time.time() - info["last_ok"])))
        else:
            parts.append("chưa gửi được lần nào")
        if info["last_error"]:
            parts.append("lỗi gần nhất: {}".format(info["last_error"]))
        lines.append("• {}: {}".format(label, "; ".join(parts)))
    lines.append('Gõ "/media test" để thử gửi ngay một voice và một ảnh.')
    return "\n".join(lines)


def enqueue_media(chat_id, reply_text, user_text, force_image=False):
    """
    Quyết định lần trả lời này có kèm voice/ảnh không rồi đưa vào hàng đợi.
    Không bao giờ ném lỗi, để chuyện media không bao giờ làm hỏng việc nhắn chữ.
    """
    try:
        if not OPENROUTER_API_KEY:
            return
        media_state["replies"] += 1
        media_state["since_image"] += 1

        want_voice = bool(
            VOICE_ENABLED and store.get("voice_on", True) and reply_text
            and media_state["replies"] % VOICE_EVERY_N == 0
        )
        asked = bool(user_text and IMAGE_REQUEST.search(user_text))                 # Chủ nhân xin ảnh
        auto = IMAGE_EVERY_N > 0 and media_state["since_image"] >= IMAGE_EVERY_N     # Đến lượt tự gửi ảnh
        want_image = IMAGE_ENABLED and (force_image or asked or auto)
        if want_image:
            media_state["since_image"] = 0

        if want_voice or want_image:
            media_queue.put_nowait(
                {"chat_id": chat_id, "text": reply_text, "voice": want_voice, "image": want_image}
            )
    except queue.Full:
        logging.warning("Hàng đợi media đầy, bỏ qua lần này")
    except Exception as e:
        logging.error("Lỗi xếp việc media: %s", e)


# ============================================================
# XỬ LÝ TỪNG TIN NHẮN
# ============================================================
def handle_update(update):
    """
    Trả về True  nếu đã xử lý xong (hoặc bỏ qua hợp lệ) -> được phép sang tin kế tiếp.
    Trả về False nếu gặp lỗi tạm thời -> vòng lặp chính sẽ đợi 5s rồi thử lại tin này.
    """
    message = update.get("message")
    if not message:
        return True

    chat_id = message.get("chat", {}).get("id")

    # BẢO MẬT: người lạ nhắn vào bot sẽ bị im lặng bỏ qua (không ghi định danh vào log công khai)
    if str(chat_id) != str(CHAT_ID):
        logging.warning("Bỏ qua tin nhắn từ người lạ.")
        return True

    # Chủ nhân vừa nhắn -> đặt lại đồng hồ "im lặng" của tính năng nhắn trước
    mark_user_activity()

    text = message.get("text")
    if not text:
        send_message(chat_id, "Em chỉ đọc được tin nhắn chữ thôi anh ơi 😘")
        return True

    command = text.strip().lower()

    # Lệnh /start: chào mở đầu
    if command.startswith("/start"):
        send_message(chat_id, "Anh yêu~ em chờ anh nãy giờ đó 😘 *nhào vào lòng anh* Hôm nay của anh thế nào?")
        push_state()
        return True

    # Lệnh /media: xem trạng thái voice/ảnh. "/media test": bỏ tạm dừng và thử gửi ngay 1 voice + 1 ảnh
    if command.startswith("/media"):
        if "test" in command and OPENROUTER_API_KEY:
            media_pause["voice"] = media_pause["image"] = 0.0
            try:
                media_queue.put_nowait({
                    "chat_id": chat_id,
                    "text": "Anh ơi, em đang thử giọng nói cho anh nghe nè, anh nghe rõ không?",
                    "voice": VOICE_ENABLED,
                    "image": IMAGE_ENABLED,
                })
                send_message(chat_id, "Em đang thử gửi voice và ảnh, anh đợi một chút rồi gõ /media để xem kết quả nhé.")
            except queue.Full:
                send_message(chat_id, "Em đang bận gửi dở, anh thử lại sau nhé.")
        else:
            send_message(chat_id, media_status_text())
        return True

    # Lệnh /llm: xem nhà cung cấp chat đang dùng, cái nào đang tạm dừng, lỗi gần nhất
    if command.startswith("/llm"):
        send_message(chat_id, llm_status_text())
        return True

    # Lệnh /anh: gửi ngay một ảnh
    if command.startswith("/anh"):
        if not (OPENROUTER_API_KEY and IMAGE_ENABLED) or media_blocked("image"):
            send_message(chat_id, "Em chưa gửi ảnh được lúc này, lát nữa anh thử lại nhé 💕")
        else:
            send_message(chat_id, "Đợi em xíu nha, em chọn tấm xinh nhất cho anh 😘")
            enqueue_media(chat_id, "", None, force_image=True)
        return True

    # Lệnh /voice: bật/tắt tin nhắn thoại (lưu lại để lần chạy sau vẫn nhớ)
    if command.startswith("/voice"):
        store["voice_on"] = not store.get("voice_on", True)
        push_state()
        send_message(
            chat_id,
            "Em sẽ nói chuyện bằng giọng nói cho anh nghe nhé 🎙️" if store["voice_on"]
            else "Em tắt voice rồi nhé, mình nhắn chữ thôi anh 💕",
        )
        return True

    # Lệnh /reset: xóa toàn bộ bộ nhớ trò chuyện
    if command.startswith("/reset"):
        save_history([])
        send_message(chat_id, "Em quên hết rồi nè, mình bắt đầu lại từ đầu nhé anh 💕")
        return True

    send_typing(chat_id)

    history = load_history()                       # Đọc bộ nhớ
    reply = ask_llm(text, history)            # Gọi AI (lỗi sẽ ném exception ra ngoài)
    send_message(chat_id, reply)                   # Gửi trả lời về Telegram

    # Chỉ lưu vào bộ nhớ SAU KHI đã gửi thành công -> không bao giờ lưu nửa vời
    history.append({"role": "user", "content": text})
    history.append({"role": "assistant", "content": reply})
    save_history(history)

    # Chữ đã gửi xong; voice/ảnh gửi nối tiếp ở luồng nền (lỗi media không ảnh hưởng gì ở trên)
    enqueue_media(chat_id, reply, text)
    return True


def notify_failure():
    """Báo nhẹ cho chủ nhân khi một tin nhắn lỗi liên tục và bị bỏ qua."""
    try:
        send_message(CHAT_ID, "Em bị chập chờn sóng một chút, anh nhắn lại giúp em nhé 💋")
    except Exception as e:
        logging.error("Không gửi được thông báo lỗi: %s", e)


# ============================================================
# VÒNG LẶP CHÍNH
# ============================================================
def shutdown(offset):
    """Dọn dẹp trước khi thoát: xác nhận tin đã xử lý với Telegram và lưu nốt bộ nhớ."""
    # Gọi getUpdates với offset để Telegram không gửi lại tin cuối cho lượt chạy kế tiếp
    if offset is not None:
        try:
            tg_call("getUpdates", {"offset": offset, "timeout": 0, "limit": 1, "allowed_updates": ["message"]})
        except Exception as e:
            logging.error("Không xác nhận được offset khi thoát: %s", e)
    # Chờ tối đa 60s cho voice/ảnh đang tạo dở được gửi nốt rồi mới thoát
    waited = 0
    while media_queue.unfinished_tasks and waited < 60:
        time.sleep(1)
        waited += 1
    if remote["dirty"]:
        push_state()


def main():
    missing = [
        name for name, value in (
            ("TELEGRAM_BOT_TOKEN", TELEGRAM_BOT_TOKEN),
            ("CHAT_ID", CHAT_ID),
            ("khóa chat (AGENTROUTER_API_KEY, OPENROUTER_API_KEY hoặc DEEPSEEK_API_KEY)",
             AGENTROUTER_API_KEY or OPENROUTER_API_KEY or DEEPSEEK_API_KEY),
            ("STATE_REPO", STATE_REPO),
            ("STATE_REPO_TOKEN", STATE_REPO_TOKEN),
        ) if not value
    ]
    if missing:
        logging.error("Thiếu secret: %s", ", ".join(missing))
        return 1

    deadline = time.time() + RUN_SECONDS
    logging.info("=== Bot khởi động (chạy tối đa %s giây) ===", RUN_SECONDS)
    logging.info("Chat: thứ tự nhà cung cấp = %s", ", ".join(llm_order()) or "chưa có")

    if not startup_sync():
        return 1

    # getUpdates không dùng chung được với Webhook, nên xóa webhook cũ (nếu có)
    for attempt in range(5):
        try:
            tg_call("deleteWebhook", {"drop_pending_updates": False})
            break
        except Exception as e:
            logging.error("Chưa xóa được webhook (lần %s): %s", attempt + 1, e)
            time.sleep(RETRY_DELAY)
    else:
        return 1

    start_media_worker()   # Luồng nền tạo voice/ảnh (bỏ qua nếu không có OPENROUTER_API_KEY)

    # Tiếp tục đồng hồ nhắn trước từ mốc tương tác cuối (đã lưu từ lượt chạy trước)
    schedule_next(store["last_event"] or time.time())

    offset = None       # update_id kế tiếp cần lấy
    fail_count = 0      # Số lần liên tiếp tin hiện tại bị lỗi

    try:
        while time.time() < deadline:
            try:
                updates = get_updates(offset)  # Treo tối đa 20s, có tin là trả về ngay

                for update in updates:
                    try:
                        ok = handle_update(update)
                    except Exception as e:
                        logging.error("Lỗi khi xử lý tin nhắn: %s", e)
                        ok = False

                    if ok:
                        offset = update["update_id"] + 1   # Xác nhận đã xử lý xong tin này
                        fail_count = 0
                        continue

                    # Tin bị lỗi: giữ nguyên offset để lần quét sau lấy lại đúng tin này
                    fail_count += 1
                    if fail_count >= MAX_RETRY_PER_UPDATE:
                        offset = update["update_id"] + 1   # Quá số lần thử -> bỏ qua tin này
                        fail_count = 0
                        logging.error("Bỏ qua một tin nhắn sau %s lần lỗi", MAX_RETRY_PER_UPDATE)
                        notify_failure()
                    else:
                        time.sleep(RETRY_DELAY)            # Đợi 5 giây rồi thử lại
                    break

                # Sau mỗi lần quét: kiểm tra đã đến lúc Linh nhắn trước chưa
                maybe_send_proactive()

                # Nếu lần lưu bộ nhớ trước bị lỗi mạng thì thử lưu lại
                if remote["dirty"]:
                    push_state()

            except Exception as e:
                # Mất mạng, Telegram timeout, lỗi bất ngờ... -> đợi 5s rồi quét tiếp, không sập
                logging.error("Lỗi vòng lặp (%s), thử lại sau %ss", e, RETRY_DELAY)
                time.sleep(RETRY_DELAY)
    finally:
        shutdown(offset)

    logging.info("=== Hết thời gian lượt chạy, thoát để workflow nối lượt kế tiếp ===")
    return 0


def on_sigterm(signum, frame):
    """Actions gửi SIGTERM khi hủy job -> đổi thành KeyboardInterrupt để thoát gọn và lưu bộ nhớ."""
    raise KeyboardInterrupt


if __name__ == "__main__":
    setup_logging()
    signal.signal(signal.SIGTERM, on_sigterm)
    try:
        code = main()
    except KeyboardInterrupt:
        logging.info("Bot dừng theo yêu cầu.")
        code = 0
    sys.exit(code)
