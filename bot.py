import asyncio
import os
import platform
import random
import re
import shutil
import sys
import time
from typing import Callable, Optional

import discord
import redis.asyncio as aioredis

# ═══════════════════════════════════════
# CONFIG
# ═══════════════════════════════════════
TOKEN = os.environ['TOKEN'].strip()
PREFIX = '$'
CONTROL_CHANNEL_ID = '0'
DELETE_COMMANDS = True
TEMP_TTL_MS = 5000
REPLY_DELAY_MS = 450
REPLY_JITTER_MS = 350
SLOW_DELAY_MS = 4000
SLOWCRASH_DELAY_MS = 5000
REACT_MIN_MS = 350
REACT_MAX_MS = 650
REDIS_URL = os.environ.get('REDIS_URL', '').strip()
PROXY_URL = os.environ.get('PROXY_URL', '').strip()
PHRASES_KEY = 'swarm_l_pool'

MENU = """```
✧ ────────────────────────────────────── ✧
      ✠   ᴀ ᴘ ʀ ᴀ ᴅ ʜ ɪ      ɢ ᴀ ᴡ ᴅ   ✠
✧ ────────────────────────────────────── ✧
```
**⟡ ʙ ɪ ɴ ᴅ**
`$crash` · `$dcrash` · `$slowcrash`
`$spem <text> <soul>`
`$uncrash` · `$duncrash` · `$slowuncrash` · `$spemoff`

**⟡ ᴍ ᴀ ʀ ᴋ**
`$r <emoji>` · `$rme <emoji>` · `$rw <emoji>`
`$r` · `$rme` · `$rw` · `$rmeoff` · `$rwoff`

**⟡ ꜰ ᴇ ᴇ ᴅ**
`$+` · `$-` · `$phrases` · `$clearphrases` · `$sync`

**⟡ ʀ ʜ ʏ ᴛ ʜ ᴍ**
`$custom <text> <min>-<max>` · `$custom`

**⟡ ꜱ ᴇ ᴇ**
`$targets` · `$status` · `$h` · `$m` · `$purge`
`$stop` · `$s`
`-crash` `-dcrash` `-slowcrash` `-spem`
`-r` `-rme` `-rw` `-custom` `-all`
```
✦ ────────────────────────────────────── ✦
       ✠   ɪ ᴛ ᴀɴꜱᴡᴇʀꜱ ᴏɴʟʏ ʜɪᴍ   ✠
✦ ────────────────────────────────────── ✦
```"""
# ═══════════════════════════════════════

START_TIME = time.monotonic()

# ---------- state ----------
phrases: list[str] = ['.']
armed: dict[str, Optional[str]] = {}
armed_slow: dict[str, Optional[str]] = {}
armed_slowcrash: dict[str, Optional[str]] = {}
armed_spem: dict[str, str] = {}
reactions: dict[str, list[str]] = {}
self_reactions: dict[str, list[str]] = {}
target_reactions: dict[str, list[str]] = {}
custom_loops: dict[str, dict] = {}
slowcrash_pending: set[str] = set()

redis_client: Optional[aioredis.Redis] = None
redis_ready: bool = False
_redis_initialized: bool = False


def _build_client() -> discord.Client:
    kwargs: dict = {
        'chunk_guilds_at_startup': False,
        'max_messages': 200,
        'member_cache_flags': discord.MemberCacheFlags.none(),
    }
    if PROXY_URL:
        kwargs['proxy'] = PROXY_URL
    return discord.Client(**kwargs)


client = _build_client()


def key_of(ch: str, u: str) -> str:
    return f'{ch}:{u}'


def log(*args) -> None:
    print('[crash]', *args, flush=True)


async def sleep_ms(ms: float) -> None:
    if ms > 0:
        await asyncio.sleep(ms / 1000.0)


async def sleep_jitter(min_ms: float, max_ms: float) -> None:
    await sleep_ms(random.uniform(min_ms, max_ms))


def fmt_num(n: float) -> str:
    return str(int(n)) if float(n).is_integer() else str(n)


# ---------- redis ----------
async def init_redis() -> None:
    global redis_client, redis_ready, phrases
    if not REDIS_URL:
        return
    try:
        if redis_client is not None:
            try:
                if hasattr(redis_client, 'aclose'):
                    await redis_client.aclose()
                else:
                    await redis_client.close()
            except Exception:
                pass
        redis_client = aioredis.from_url(
            REDIS_URL,
            decode_responses=True,
            socket_connect_timeout=10,
            retry_on_timeout=True,
        )
        await redis_client.ping()
        redis_ready = True
        log('redis: connected')
        m = await redis_client.smembers(PHRASES_KEY)
        if m:
            phrases = list(m)
            log(f'phrases: {len(phrases)} from {PHRASES_KEY}')
        else:
            log('phrases: empty set')
    except Exception as err:
        log(f'redis init failed: {err}')
        redis_client = None
        redis_ready = False


async def add_phrase(t: str) -> bool:
    if t in phrases:
        return False
    phrases.append(t)
    if redis_ready and redis_client is not None:
        try:
            await redis_client.sadd(PHRASES_KEY, t)
        except Exception as err:
            log(f'redis err: {err}')
    return True


async def remove_phrase(t: str) -> Optional[str]:
    if t not in phrases:
        return None
    phrases.remove(t)
    if redis_ready and redis_client is not None:
        try:
            await redis_client.srem(PHRASES_KEY, t)
        except Exception as err:
            log(f'redis err: {err}')
    return t


async def clear_phrases() -> int:
    global phrases
    n = len(phrases)
    phrases = ['.']
    if redis_ready and redis_client is not None:
        try:
            m = await redis_client.smembers(PHRASES_KEY)
            if m:
                await redis_client.srem(PHRASES_KEY, *m)
        except Exception as err:
            log(f'redis err: {err}')
    return n


# ---------- helpers ----------
def is_dm(ch) -> bool:
    return isinstance(ch, (discord.DMChannel, discord.GroupChannel))


def pick_phrase(pool: Optional[str]) -> str:
    if pool:
        return pool
    return random.choice(phrases) if phrases else '.'


def split_command(content: str) -> tuple[str, str]:
    raw = content[len(PREFIX):]
    m = re.match(r'^(\S+)([\s\S]*)$', raw)
    if not m:
        return raw.lower(), ''
    rest = m.group(2)
    if rest.startswith(' '):
        rest = rest[1:]
    return m.group(1).lower(), rest


def count_channel(mapping: dict, ch_id: str) -> int:
    prefix = f'{ch_id}:'
    return sum(1 for k in mapping if k.startswith(prefix))


def count_reactions(mapping: dict[str, list[str]]) -> int:
    return sum(len(v) for v in mapping.values())


# ---------- emoji parsing ----------
CUSTOM_EMOJI_RE = re.compile(r'^<(a?):([\w-]+):(\d{17,20})>$')
SNOWFLAKE_RE = re.compile(r'^\d{17,20}$')

_BASE_EMOJI = (
    r'(?:'
    r'\U0001F3F4[\U000E0020-\U000E007E]+\U000E007F'
    r'|[\U0001F1E6-\U0001F1FF]{2}'
    r'|[0-9#*]\uFE0F?\u20E3'
    r'|[\u203C\u2049\u2122\u2139\u2194-\u2199\u21A9-\u21AA\u231A-\u231B\u2328\u23CF'
    r'\u23E9-\u23F3\u23F8-\u23FA\u24C2\u25AA-\u25AB\u25B6\u25C0\u25FB-\u25FE'
    r'\u2600-\u27BF\u2934-\u2935\u2B05-\u2B07\u2B1B-\u2B1C\u2B50\u2B55\u3030\u303D'
    r'\u3297\u3299\U0001F000-\U0001FAFF][\uFE0E\uFE0F]?[\U0001F3FB-\U0001F3FF]?'
    r')'
)
EMOJI_SEQ_RE = re.compile(rf'{_BASE_EMOJI}(?:\u200D{_BASE_EMOJI})*')
EMOJI_FULL_RE = re.compile(rf'^{EMOJI_SEQ_RE.pattern}$')
EMOJI_CHUNK_RE = re.compile(rf'{EMOJI_SEQ_RE.pattern}|[^\s]')


def resolve_emoji(raw: str) -> Optional[str]:
    if CUSTOM_EMOJI_RE.match(raw):
        return raw
    if SNOWFLAKE_RE.match(raw):
        found = client.get_emoji(int(raw))
        return str(found) if found else f'<:e:{raw}>'
    if EMOJI_FULL_RE.match(raw):
        return raw
    name = re.sub(r'^:|:$', '', raw)
    for e in client.emojis:
        if e.name == name:
            return str(e)
    return None


def split_emoji_tokens(raw: str) -> list[str]:
    rough = [t for t in (raw or '').strip().split() if t]
    out: list[str] = []
    for tok in rough:
        if CUSTOM_EMOJI_RE.match(tok) or SNOWFLAKE_RE.match(tok):
            out.append(tok)
            continue
        if EMOJI_SEQ_RE.search(tok):
            out.extend(EMOJI_CHUNK_RE.findall(tok))
        else:
            out.append(tok)
    return out


def parse_emoji_tokens(rest: str) -> tuple[list[str], list[str]]:
    tokens = split_emoji_tokens(rest)
    resolved: list[str] = []
    failed: list[str] = []
    for tok in tokens:
        e = resolve_emoji(tok)
        if e:
            resolved.append(e)
        else:
            failed.append(tok)
    return resolved, failed


def append_emojis(mapping: dict[str, list[str]], key: str, resolved: list[str]) -> list[str]:
    merged = list(mapping.get(key, []))
    for e in resolved:
        if e not in merged:
            merged.append(e)
    mapping[key] = merged
    return merged


# ---------- send wrappers ----------
def _is_captcha_error(err: Exception) -> bool:
    name = type(err).__name__.lower()
    if 'captcha' in name:
        return True
    return 'captcha' in str(err).lower()


def _extract_retry_after(err: discord.HTTPException) -> float:
    retry = getattr(err, 'retry_after', None)
    if retry is not None:
        try:
            return max(1.0, float(retry))
        except Exception:
            pass
    resp = getattr(err, 'response', None)
    if resp is not None and hasattr(resp, 'headers'):
        hdr = resp.headers.get('Retry-After') or resp.headers.get('retry-after')
        if hdr:
            try:
                return max(1.0, float(hdr))
            except Exception:
                pass
    return 2.5


async def _silent_delete(msg: discord.Message, delay_s: float = 0.0) -> None:
    if delay_s > 0:
        await asyncio.sleep(delay_s)
    try:
        await msg.delete()
    except Exception:
        pass


async def safe_send(channel, content: str) -> bool:
    for _ in range(3):
        try:
            await channel.send(content)
            return True
        except discord.HTTPException as err:
            s = err.status
            if s == 401:
                log('unauthorized (401) — token invalidated')
                return False
            if _is_captcha_error(err):
                log('captcha triggered — aborting send')
                return False
            if s == 429:
                w = _extract_retry_after(err) + random.uniform(0.3, 0.9)
                log(f'429 wait {int(w * 1000)}ms')
                await asyncio.sleep(w)
                continue
            if s in (400, 403, 404):
                log(f'blocked {s}')
                return False
            log(f'send err: {err}')
            return False
        except Exception as err:
            if _is_captcha_error(err):
                log('captcha triggered — aborting send')
                return False
            log(f'send err: {err}')
            return False
    return False


async def safe_send_temp(channel, content: str, ttl_ms: int = TEMP_TTL_MS) -> bool:
    for _ in range(3):
        try:
            sent = await channel.send(content)
            delay_s = (ttl_ms + random.uniform(150, 750)) / 1000.0
            asyncio.create_task(_silent_delete(sent, delay_s))
            return True
        except discord.HTTPException as err:
            s = err.status
            if s == 401:
                log('unauthorized (401) — token invalidated')
                return False
            if _is_captcha_error(err):
                log('captcha triggered — aborting send')
                return False
            if s == 429:
                w = _extract_retry_after(err) + random.uniform(0.3, 0.9)
                log(f'429 wait {int(w * 1000)}ms')
                await asyncio.sleep(w)
                continue
            if s in (400, 403, 404):
                log(f'blocked {s}')
                return False
            log(f'send err: {err}')
            return False
        except Exception as err:
            if _is_captcha_error(err):
                log('captcha triggered — aborting send')
                return False
            log(f'send err: {err}')
            return False
    return False


async def safe_reply(message: discord.Message, content: str) -> bool:
    for _ in range(3):
        try:
            await message.reply(content)
            return True
        except discord.HTTPException as err:
            s = err.status
            if s == 401:
                log('unauthorized (401) — token invalidated')
                return False
            if _is_captcha_error(err):
                log('captcha triggered — aborting reply')
                return False
            if s == 429:
                w = _extract_retry_after(err) + random.uniform(0.3, 0.9)
                log(f'429 wait {int(w * 1000)}ms')
                await asyncio.sleep(w)
                continue
            if s in (400, 403, 404):
                log(f'reply blocked {s}')
                return False
            log(f'reply err: {err}')
            return False
        except Exception as err:
            if _is_captcha_error(err):
                log('captcha triggered — aborting reply')
                return False
            log(f'reply err: {err}')
            return False
    return False


async def safe_react(
    message: discord.Message,
    emoji: str,
    should_abort: Optional[Callable[[], bool]] = None,
) -> bool:
    for _ in range(3):
        if should_abort and should_abort():
            return False
        try:
            await message.add_reaction(emoji)
            return True
        except discord.HTTPException as err:
            s = err.status
            if s == 401:
                log('unauthorized (401) — token invalidated')
                return False
            if _is_captcha_error(err):
                log('captcha triggered — aborting react')
                return False
            if s == 429:
                w = _extract_retry_after(err) + random.uniform(0.3, 0.9)
                log(f'429 wait {int(w * 1000)}ms')
                await asyncio.sleep(w)
                continue
            if s in (400, 403, 404):
                log(f'react blocked {s}')
                return False
            log(f'react err: {err}')
            return False
        except Exception as err:
            if _is_captcha_error(err):
                log('captcha triggered — aborting react')
                return False
            log(f'react err: {err}')
            return False
    return False


async def safe_typing(channel) -> bool:
    try:
        if hasattr(channel, 'trigger_typing'):
            await channel.trigger_typing()
        else:
            await channel._state.http.send_typing(channel.id)
        return True
    except Exception:
        return False


# ---------- target parsing ----------
MENTION_RE = re.compile(r'<@!?(\d{17,20})>')


async def _get_referenced_author_id(message: discord.Message) -> Optional[str]:
    if not message.reference:
        return None
    resolved = message.reference.resolved
    if isinstance(resolved, discord.Message) and resolved.author:
        return str(resolved.author.id)
    if message.reference.message_id:
        try:
            ref = await message.channel.fetch_message(message.reference.message_id)
            if ref and ref.author:
                return str(ref.author.id)
        except Exception:
            pass
    return None


async def parse_targets(message: discord.Message, rest: str) -> list[dict[str, Optional[str]]]:
    out: list[dict[str, Optional[str]]] = []
    remainder = rest or ''

    mention_ids = list(dict.fromkeys(MENTION_RE.findall(remainder)))
    if mention_ids:
        remainder = re.sub(r'^(<@!?\d{17,20}>\s*)+', '', remainder)
        pool = remainder if len(remainder) else None
        for uid in mention_ids:
            out.append({'id': uid, 'pool': pool})
        return out

    if message.reference:
        uid = await _get_referenced_author_id(message)
        if uid:
            out.append({'id': uid, 'pool': remainder if len(remainder) else None})
            return out

    m = re.match(r'^(\d{17,20})(?:\s+([\s\S]*))?$', remainder)
    if m:
        out.append({'id': m.group(1), 'pool': m.group(2) or None})
    return out


async def parse_spem_args(message: discord.Message, rest: str) -> tuple[Optional[str], Optional[str]]:
    trimmed = (rest or '').strip()
    if not trimmed:
        return None, None

    m = re.match(r'^(.*?)\s*<@!?(\d{17,20})>\s*$', trimmed, re.DOTALL)
    if m and m.group(1).strip():
        return m.group(1).strip(), m.group(2)

    m = re.match(r'^(.*?)\s+(\d{17,20})\s*$', trimmed, re.DOTALL)
    if m and m.group(1).strip():
        return m.group(1).strip(), m.group(2)

    if message.reference:
        uid = await _get_referenced_author_id(message)
        if uid:
            return trimmed, uid

    mention_ids = MENTION_RE.findall(trimmed)
    if mention_ids:
        cleaned = MENTION_RE.sub('', trimmed).strip()
        if cleaned:
            return cleaned, mention_ids[0]

    return None, None


def parse_custom_args(rest: str) -> Optional[tuple[str, float, float]]:
    trimmed = (rest or '').strip()
    if not trimmed:
        return None
    m = re.match(r'^(.*?)\s+(\d+(?:\.\d+)?)(?:-(\d+(?:\.\d+)?))?\s*$', trimmed, re.DOTALL)
    if not m:
        return None
    text = m.group(1).strip()
    min_s = float(m.group(2))
    max_s = float(m.group(3)) if m.group(3) is not None else min_s
    if not text or not (min_s > 0) or max_s < min_s:
        return None
    return text, min_s, max_s


# ---------- system info helpers (for $h) ----------
def _fmt_duration(seconds: float) -> str:
    s = int(seconds)
    d, rem = divmod(s, 86400)
    h, rem = divmod(rem, 3600)
    m, sec = divmod(rem, 60)
    parts = []
    if d:
        parts.append(f'{d}d')
    if h:
        parts.append(f'{h}h')
    if m:
        parts.append(f'{m}m')
    parts.append(f'{sec}s')
    return ' '.join(parts)


def _get_cpu_model() -> str:
    try:
        with open('/proc/cpuinfo', 'r', encoding='utf-8', errors='ignore') as f:
            for line in f:
                if line.lower().startswith(('model name', 'hardware')):
                    parts = line.split(':', 1)
                    if len(parts) == 2 and parts[1].strip():
                        return re.sub(r'\s+', ' ', parts[1].strip())
    except Exception:
        pass
    proc = platform.processor().strip()
    return re.sub(r'\s+', ' ', proc) if proc else (platform.machine() or 'unknown')


def _get_sys_uptime() -> str:
    try:
        with open('/proc/uptime', 'r', encoding='utf-8') as f:
            return _fmt_duration(float(f.read().split()[0]))
    except Exception:
        return 'unavailable'


def _get_mem_line() -> str:
    gb = lambda b: f'{b / (1024 ** 3):.2f}'
    try:
        info = {}
        with open('/proc/meminfo', 'r', encoding='utf-8') as f:
            for line in f:
                parts = line.split()
                if len(parts) >= 2:
                    info[parts[0].rstrip(':')] = int(parts[1]) * 1024
        total = info.get('MemTotal', 0)
        avail = info.get('MemAvailable', info.get('MemFree', 0))
        if total > 0:
            used = total - avail
            pct = (used / total) * 100
            return f'{gb(used)}G / {gb(total)}G ({pct:.1f}%)'
    except Exception:
        pass
    return '☠ unavailable'


def _get_disk_line() -> str:
    gb = lambda b: f'{b / (1024 ** 3):.2f}'
    for path in ('/', os.path.expanduser('~'), '.'):
        try:
            du = shutil.disk_usage(path)
            pct = (du.used / du.total) * 100 if du.total else 0.0
            return f'{gb(du.used)}G / {gb(du.total)}G ({pct:.1f}%)'
        except Exception:
            continue
    return '☠ unavailable'


def _get_load_line() -> str:
    try:
        return ' / '.join(f'{n:.2f}' for n in os.getloadavg())
    except Exception:
        return '0.00 / 0.00 / 0.00'


def _stop_custom_loop(ch_id: str) -> bool:
    loop = custom_loops.pop(ch_id, None)
    if not loop:
        return False
    loop['stop_event'].set()
    loop['task'].cancel()
    return True


# ---------- disarm dispatcher ----------
async def handle_disarm(name: str, message: discord.Message) -> None:
    ch_id = str(message.channel.id)
    prefix = f'{ch_id}:'

    if name == 'crash':
        keys = [k for k in armed if k.startswith(prefix)]
        for k in keys:
            armed.pop(k, None)
        n = len(keys)
        log(f'-crash {ch_id} -{n}')
        await safe_send_temp(
            message.channel,
            f'✟ {n} chain{"" if n == 1 else "s"} severed' if n else '☠ none were bound here',
        )
        return

    if name == 'dcrash':
        keys = [k for k in armed_slow if k.startswith(prefix)]
        for k in keys:
            armed_slow.pop(k, None)
        n = len(keys)
        log(f'-dcrash {ch_id} -{n}')
        await safe_send_temp(
            message.channel,
            f'✟ {n} slow curse{"" if n == 1 else "s"} lifted' if n else '☠ none were bound',
        )
        return

    if name == 'slowcrash':
        keys = [k for k in armed_slowcrash if k.startswith(prefix)]
        for k in keys:
            armed_slowcrash.pop(k, None)
        n = len(keys)
        log(f'-slowcrash {ch_id} -{n}')
        if n:
            await safe_send_temp(message.channel, f'✟ {n} slow chain{"" if n == 1 else "s"} severed')
        return

    if name == 'spem':
        keys = [k for k in armed_spem if k.startswith(prefix)]
        for k in keys:
            armed_spem.pop(k, None)
        n = len(keys)
        log(f'-spem {ch_id} -{n}')
        if n:
            await safe_send_temp(message.channel, f'✟ {n} written word{"" if n == 1 else "s"} unwritten')
        return

    if name == 'r':
        had = reactions.pop(ch_id, None) is not None
        log(f'-r {ch_id} {had}')
        if had:
            await safe_send_temp(message.channel, '✟ the vessel is unmarked')
        return

    if name == 'rme':
        had = self_reactions.pop(ch_id, None) is not None
        log(f'-rme {ch_id} {had}')
        if had:
            await safe_send_temp(message.channel, '✟ your own words are unmarked')
        return

    if name == 'rw':
        keys = [k for k in target_reactions if k.startswith(prefix)]
        for k in keys:
            target_reactions.pop(k, None)
        n = len(keys)
        log(f'-rw {ch_id} -{n}')
        if n:
            await safe_send_temp(message.channel, f'✟ {n} mark{"" if n == 1 else "s"} torn from this vessel')
        return

    if name == 'custom':
        if not _stop_custom_loop(ch_id):
            return
        log(f'-custom {ch_id} stopped')
        await safe_send_temp(message.channel, '✟ the heartbeat stops — silence returns')
        return

    if name in ('all', 'stop'):
        n = 0
        for mapping in (armed, armed_slow, armed_slowcrash, armed_spem):
            keys = [k for k in mapping if k.startswith(prefix)]
            for k in keys:
                mapping.pop(k, None)
                n += 1
        reactions.pop(ch_id, None)
        self_reactions.pop(ch_id, None)
        for k in [k for k in target_reactions if k.startswith(prefix)]:
            target_reactions.pop(k, None)
        had_loop = _stop_custom_loop(ch_id)
        log(f'-all {ch_id} cleansed')
        await safe_send_temp(
            message.channel,
            f'✟ this vessel is cleansed — {n} chain{"" if n == 1 else "s"} broken'
            f'{" · the heartbeat silenced" if had_loop else ""}',
        )


# ---------- command handler ----------
async def handle_command(message: discord.Message) -> None:
    global phrases
    cmd, rest = split_command(message.content or '')
    ch_id = str(message.channel.id)
    prefix = f'{ch_id}:'

    if DELETE_COMMANDS:
        asyncio.create_task(_silent_delete(message, random.uniform(0.3, 0.75)))

    # ---- menu (permanent) ----
    if cmd in ('m', 'menu', 'help'):
        await safe_send(message.channel, MENU)
        return

    # ---- host (permanent) ----
    if cmd in ('h', 'host'):
        bot_up = time.monotonic() - START_TIME
        sys_up = _get_sys_uptime()
        cpu_model = _get_cpu_model()
        cores = os.cpu_count() or 1
        load = _get_load_line()
        mem_line = _get_mem_line()
        disk_line = _get_disk_line()
        py_v = f'v{platform.python_version()}'
        pid = os.getpid()
        plat = f'{platform.system()} {platform.release()} ({platform.machine()})'

        armed_total = len(armed) + len(armed_slow) + len(armed_slowcrash) + len(armed_spem)
        react_total = (
            count_reactions(reactions)
            + count_reactions(self_reactions)
            + count_reactions(target_reactions)
        )

        out = (
            '```\n'
            '        ⛧ ─────────────── ⛧\n'
            '              𝔥 𝔬 𝔰 𝔱   𝔯 𝔢 𝔭 𝔬 𝔯 𝔱\n'
            '        ⛧ ─────────────── ⛧\n'
            '```\n'
            '**❦ 𝔰 𝔬 𝔲 𝔩**\n'
            f'> `{client.user}`\n'
            f'> prefix `{PREFIX}` · pid `{pid}`\n'
            '\n**❦ 𝔟 𝔬 𝔡 𝔶**\n'
            f'> os      `{plat}`\n'
            f'> cpu     `{cpu_model}`\n'
            f'> cores   `{cores}`\n'
            f'> load    `{load}`\n'
            f'> mem     `{mem_line}`\n'
            f'> disk    `{disk_line}`\n'
            '\n**❦ 𝔴 𝔥 𝔦 𝔰 𝔭 𝔢 𝔯 𝔰**\n'
            f'> bot up  `{_fmt_duration(bot_up)}`\n'
            f'> sys up  `{sys_up}`\n'
            f'> python  `{py_v}`\n'
            f'> store   `{"redis" if redis_ready else "memory"}`\n'
            '\n**❦ 𝔱 𝔥 𝔢   𝔩 𝔢 𝔡 𝔤 𝔢 𝔯**\n'
            f'> bound   `{armed_total}` soul{"" if armed_total == 1 else "s"}\n'
            f'> marks   `{react_total}` sigil{"" if react_total == 1 else "s"}\n'
            f'> pit     `{len(phrases)}` whisper{"" if len(phrases) == 1 else "s"}\n'
            f'> hearts  `{len(custom_loops)}` loop{"" if len(custom_loops) == 1 else "s"}\n'
            '```\n'
            '        ⛧  the void remembers  ⛧\n'
            '```'
        )
        await safe_send(message.channel, out)
        return

    # ---- phrase management ----
    if cmd == '+':
        if not rest:
            await safe_send_temp(message.channel, '☠ an empty whisper is no whisper')
            return
        if len(rest) > 1900:
            await safe_send_temp(message.channel, '☠ the whisper is too vast for this vessel')
            return
        ok = await add_phrase(rest)
        log(f'phrase + ({len(phrases)})' if ok else 'duplicate')
        if ok:
            await safe_send_temp(message.channel, f'⛧ whisper fed to the pit ⛧\n> {len(phrases)} now writhe within')
        else:
            await safe_send_temp(message.channel, '☠ that whisper already haunts the pit')
        return

    if cmd == '-':
        if not rest:
            await safe_send_temp(message.channel, '☠ speak the exact whisper to drag back out')
            return
        r = await remove_phrase(rest)
        log('not found' if r is None else 'phrase removed')
        if r is None:
            await safe_send_temp(message.channel, '☠ that whisper was never in the pit')
        else:
            await safe_send_temp(message.channel, f'✟ whisper dragged out\n> {len(phrases)} remain')
        return

    if cmd == 'phrases':
        if not phrases:
            await safe_send(message.channel, '☠ the pit is empty')
            return
        out = '⚰ 𝖙𝖍𝖊 𝖕𝖎𝖙 𝖘𝖕𝖊𝖆𝖐𝖘 ⚰\n'
        shown = 0
        for i, ph in enumerate(phrases):
            line = f'  [{i}] {ph}\n'
            if len(out) + len(line) > 1800:
                break
            out += line
            shown += 1
        if shown < len(phrases):
            out += f'  …and {len(phrases) - shown} more whisper from the dark'
        await safe_send(message.channel, out)
        return

    if cmd == 'clearphrases':
        n = await clear_phrases()
        log(f'cleared {n}')
        await safe_send_temp(message.channel, f'✟ the pit devoured itself — {n} whisper{"" if n == 1 else "s"} gone')
        return

    if cmd == 'sync':
        if not redis_ready or redis_client is None:
            await init_redis()
        if not redis_ready or redis_client is None:
            await safe_send_temp(message.channel, '☠ the deep is silent — no connection')
            return
        try:
            m = await redis_client.smembers(PHRASES_KEY)
            phrases = list(m) if m else ['.']
            log(f'synced phrases — {len(phrases)}')
            await safe_send_temp(
                message.channel,
                f'⛧ reawakened from the deep — {len(phrases)} whisper{"" if len(phrases) == 1 else "s"}',
            )
        except Exception as err:
            log(f'sync err: {err}')
            await safe_send_temp(message.channel, '☠ the deep is silent — no connection')
        return

    # ---- crash ----
    if cmd == 'crash':
        targets = await parse_targets(message, rest)
        if not targets:
            await safe_send_temp(message.channel, '☠ no wretch named. reply, mention, or give a soul-id.')
            return
        for t in targets:
            armed[key_of(ch_id, t['id'])] = t['pool'] or None
        n = count_channel(armed, ch_id)
        log(f'crash {ch_id} +{len(targets)} → {n} here')
        names = ', '.join(f'<@{t["id"]}>' for t in targets)
        await safe_send_temp(
            message.channel,
            f'⛧ {names} bound ⛧\n> the void feasts on {n} {"soul" if n == 1 else "souls"} in this vessel',
        )
        return

    if cmd == 'uncrash':
        targets = await parse_targets(message, rest)
        if not targets:
            await safe_send_temp(message.channel, '☠ no wretch named to sever.')
            return
        n = 0
        for t in targets:
            k = key_of(ch_id, t['id'])
            if k in armed:
                del armed[k]
                n += 1
        log(f'uncrash {ch_id} -{n}')
        if n:
            await safe_send_temp(message.channel, f'✟ {n} chain{"" if n == 1 else "s"} severed')
        else:
            await safe_send_temp(message.channel, '☠ those souls were never bound here')
        return

    # ---- dcrash ----
    if cmd == 'dcrash':
        targets = await parse_targets(message, rest)
        if not targets:
            await safe_send_temp(message.channel, '☠ no wretch named. reply, mention, or give a soul-id.')
            return
        for t in targets:
            armed_slow[key_of(ch_id, t['id'])] = t['pool'] or None
        n = count_channel(armed_slow, ch_id)
        log(f'dcrash {ch_id} +{len(targets)} → {n} here')
        names = ', '.join(f'<@{t["id"]}>' for t in targets)
        await safe_send_temp(
            message.channel,
            f'⛧ {names} slow-cursed ⛧\n> 4 breaths of silence… then the whisper. {n} bound in this vessel',
        )
        return

    if cmd == 'duncrash':
        targets = await parse_targets(message, rest)
        if not targets:
            await safe_send_temp(message.channel, '☠ no wretch named to sever.')
            return
        n = 0
        for t in targets:
            k = key_of(ch_id, t['id'])
            if k in armed_slow:
                del armed_slow[k]
                n += 1
        log(f'duncrash {ch_id} -{n}')
        if n:
            await safe_send_temp(message.channel, f'✟ {n} slow curse{"" if n == 1 else "s"} lifted')
        else:
            await safe_send_temp(message.channel, '☠ no slow curses to break')
        return

    # ---- slowcrash ----
    if cmd == 'slowcrash':
        targets = await parse_targets(message, rest)
        if not targets:
            await safe_send_temp(message.channel, '☠ no wretch named. reply, mention, or give a soul-id.')
            return
        for t in targets:
            armed_slowcrash[key_of(ch_id, t['id'])] = t['pool'] or None
        n = count_channel(armed_slowcrash, ch_id)
        log(f'slowcrash {ch_id} +{len(targets)} → {n} here')
        names = ', '.join(f'<@{t["id"]}>' for t in targets)
        await safe_send_temp(
            message.channel,
            f'⛧ {names} slow-bound ⛧\n> 5 breaths of silence… then the whisper finds their latest. {n} bound in this vessel',
        )
        return

    if cmd == 'slowuncrash':
        targets = await parse_targets(message, rest)
        if not targets:
            await safe_send_temp(message.channel, '☠ no wretch named to sever.')
            return
        n = 0
        for t in targets:
            k = key_of(ch_id, t['id'])
            if k in armed_slowcrash:
                del armed_slowcrash[k]
                n += 1
        log(f'slowuncrash {ch_id} -{n}')
        if n:
            await safe_send_temp(message.channel, f'✟ {n} slow chain{"" if n == 1 else "s"} severed')
        else:
            await safe_send_temp(message.channel, '☠ none were slow-bound here')
        return

    # ---- spem ----
    if cmd == 'spem':
        text, target = await parse_spem_args(message, rest)
        if not target:
            await safe_send_temp(message.channel, '☠ no wretch named — write `$spem <whisper> @soul`')
            return
        if not text:
            await safe_send_temp(message.channel, '☠ no whisper given — write `$spem <whisper> @soul`')
            return
        if len(text) > 1900:
            await safe_send_temp(message.channel, '☠ the whisper is too vast')
            return
        armed_spem[key_of(ch_id, target)] = text
        clean_log = text[:40].replace('\n', '\\n')
        log(f'spem {ch_id}:{target} → {clean_log}')
        preview = text[:80] + '…' if len(text) > 80 else text
        await safe_send_temp(message.channel, f'⛧ <@{target}> bound by the written word ⛧\n> *{preview}*')
        return

    if cmd == 'spemoff':
        targets = await parse_targets(message, rest)
        if not targets:
            await safe_send_temp(message.channel, '☠ no wretch named')
            return
        n = 0
        for t in targets:
            k = key_of(ch_id, t['id'])
            if k in armed_spem:
                del armed_spem[k]
                n += 1
        log(f'spemoff {ch_id} -{n}')
        if n:
            await safe_send_temp(message.channel, f'✟ {n} written word{"" if n == 1 else "s"} unwritten')
        else:
            await safe_send_temp(message.channel, '☠ nothing was written here')
        return

    # ---- custom heartbeat ----
    if cmd == 'custom':
        if not rest or not rest.strip():
            if _stop_custom_loop(ch_id):
                log(f'$custom off in {ch_id}')
                await safe_send_temp(message.channel, '✟ the heartbeat stops — silence returns')
            else:
                await safe_send_temp(message.channel, '☠ use `$custom <whisper> <min>-<max>` — e.g. `$custom lo 7-8`')
            return

        parsed = parse_custom_args(rest)
        if not parsed:
            await safe_send_temp(message.channel, '☠ bad form — use `$custom <whisper> <min>-<max>`')
            return

        _stop_custom_loop(ch_id)

        text, min_s, max_s = parsed
        stop_event = asyncio.Event()
        channel = message.channel

        async def _heartbeat() -> None:
            try:
                while not stop_event.is_set():
                    ok = await safe_send(channel, text)
                    if not ok or stop_event.is_set():
                        break
                    delay = min_s + random.random() * (max_s - min_s)
                    try:
                        await asyncio.wait_for(stop_event.wait(), timeout=delay)
                    except asyncio.TimeoutError:
                        pass
            except asyncio.CancelledError:
                pass

        task = asyncio.create_task(_heartbeat())
        custom_loops[ch_id] = {
            'text': text,
            'min': min_s,
            'max': max_s,
            'stop_event': stop_event,
            'task': task,
        }
        clean_log = text[:40].replace('\n', '\\n')
        log(f'$custom {ch_id} → every {fmt_num(min_s)}-{fmt_num(max_s)}s — "{clean_log}"')
        preview = text[:80] + '…' if len(text) > 80 else text
        await safe_send_temp(
            message.channel,
            f'⛧ the heartbeat begins ⛧\n> every `{fmt_num(min_s)}-{fmt_num(max_s)}s` · the vessel will bleed:\n> *{preview}*',
        )
        return

    # ---- purge ----
    if cmd == 'purge':
        channel = message.channel
        self_id = client.user.id
        max_scan = 1000

        await safe_send_temp(channel, '⛧ scanning the vessel…', 3000)

        before_obj = discord.Object(id=message.id)
        scanned = 0
        deleted = 0

        while scanned < max_scan:
            try:
                batch = [m async for m in channel.history(limit=100, before=before_obj)]
            except Exception as err:
                log(f'purge fetch err: {err}')
                break
            if not batch:
                break

            before_obj = batch[-1]
            scanned += len(batch)

            mine = [m for m in batch if m.author.id == self_id]
            for m in mine:
                await _silent_delete(m)
                deleted += 1
                await asyncio.sleep(random.uniform(1.1, 1.7))

            if len(batch) < 100:
                break

        log(f'purge {channel.id} — scanned {scanned}, deleted {deleted}')
        await safe_send_temp(
            channel,
            f'✟ purge complete — {deleted} whisper{"" if deleted == 1 else "s"} devoured · {scanned} scanned',
        )
        return

    # ---- targets list (permanent) ----
    if cmd == 'targets':
        fast = [(k, p) for k, p in armed.items() if k.startswith(prefix)]
        slow = [(k, p) for k, p in armed_slow.items() if k.startswith(prefix)]
        slowc = [(k, p) for k, p in armed_slowcrash.items() if k.startswith(prefix)]
        spem = [(k, t) for k, t in armed_spem.items() if k.startswith(prefix)]
        if not fast and not slow and not slowc and not spem:
            await safe_send(message.channel, '☠ the ledger is empty. no souls bound here.')
            return

        lines = ['⚰ 𝖙𝖍𝖊 𝖇𝖔𝖚𝖓𝖉 ⚰']
        for k, p in fast:
            uid = k[len(prefix):]
            lines.append(f'  ⛧ <@{uid}> — {"fixed curse" if p else "the whisper rotation"}')
        for k, p in slow:
            uid = k[len(prefix):]
            lines.append(f'  ☾ <@{uid}> — dcrash (4s), {"fixed" if p else "rotation"}')
        for k, p in slowc:
            uid = k[len(prefix):]
            lines.append(f'  ♰ <@{uid}> — slowcrash (5s), {"fixed" if p else "rotation"}')
        for k, text in spem:
            uid = k[len(prefix):]
            short = text[:30] + ('…' if len(text) > 30 else '')
            lines.append(f'  ✎ <@{uid}> — spem: "{short}"')
        await safe_send(message.channel, '\n'.join(lines))
        return

    # ---- reactions: channel-wide ----
    if cmd == 'r':
        if not rest:
            if reactions.pop(ch_id, None) is not None:
                log(f'$r off in {ch_id}')
                await safe_send_temp(message.channel, '✟ the vessel is unmarked — curse lifted')
            else:
                await safe_send_temp(message.channel, '☠ use `$r <emoji>` to scar this vessel')
            return
        resolved, failed = parse_emoji_tokens(rest)
        if not resolved:
            await safe_send_temp(message.channel, f'☠ no sigil in: {rest[:60]}')
            return
        merged = append_emojis(reactions, ch_id, resolved)
        skip_str = f' skip: {",".join(failed)}' if failed else ''
        log(f'$r {ch_id} → [{" ".join(merged)}]{skip_str}')
        await safe_send_temp(message.channel, f'⛧ {" ".join(merged)} — every soul in this vessel now bears the mark')
        if failed:
            await safe_send_temp(message.channel, f'☠ ignored: {", ".join(failed)}')
        return

    # ---- reactions: self ----
    if cmd == 'rme':
        if not rest:
            if self_reactions.pop(ch_id, None) is not None:
                log(f'$rme off in {ch_id}')
                await safe_send_temp(message.channel, '✟ your own words are unmarked')
            else:
                await safe_send_temp(message.channel, '☠ use `$rme <emoji>` to scar your own words')
            return
        resolved, failed = parse_emoji_tokens(rest)
        if not resolved:
            await safe_send_temp(message.channel, f'☠ no sigil in: {rest[:60]}')
            return
        merged = append_emojis(self_reactions, ch_id, resolved)
        skip_str = f' skip: {",".join(failed)}' if failed else ''
        log(f'$rme {ch_id} → [{" ".join(merged)}]{skip_str}')
        await safe_send_temp(message.channel, f'⛧ {" ".join(merged)} — your own words now bear the mark')
        if failed:
            await safe_send_temp(message.channel, f'☠ ignored: {", ".join(failed)}')
        return

    if cmd == 'rmeoff':
        if self_reactions.pop(ch_id, None) is not None:
            log(f'$rme off in {ch_id}')
            await safe_send_temp(message.channel, '✟ your words are clean again')
        return

    # ---- reactions: per-target ----
    if cmd == 'rw':
        targets = await parse_targets(message, rest)
        if not targets and not rest:
            keys = [k for k in target_reactions if k.startswith(prefix)]
            for k in keys:
                target_reactions.pop(k, None)
            n = len(keys)
            if n:
                log(f'$rw off — cleared {n} target(s) in {ch_id}')
                await safe_send_temp(message.channel, f'✟ {n} mark{"" if n == 1 else "s"} torn from this vessel')
            else:
                await safe_send_temp(message.channel, '☠ no marks to lift')
            return
        if not targets:
            await safe_send_temp(message.channel, '☠ no wretch named — reply, mention, or give an id')
            return
        pool = targets[0]['pool']
        if not pool:
            await safe_send_temp(message.channel, '☠ no sigil given — use `$rw <emoji>`')
            return
        resolved, failed = parse_emoji_tokens(pool)
        if not resolved:
            await safe_send_temp(message.channel, f'☠ no sigil in: {pool[:60]}')
            return
        for t in targets:
            merged = append_emojis(target_reactions, key_of(ch_id, t['id']), resolved)
            log(f'$rw {ch_id}:{t["id"]} → [{" ".join(merged)}]')
        names = ', '.join(f'<@{t["id"]}>' for t in targets)
        await safe_send_temp(message.channel, f'⛧ {names} now bear {" ".join(resolved)} on every breath')
        if failed:
            await safe_send_temp(message.channel, f'☠ ignored: {", ".join(failed)}')
        return

    if cmd == 'rwoff':
        targets = await parse_targets(message, rest)
        if not targets:
            await safe_send_temp(message.channel, '☠ no wretch named')
            return
        n = 0
        for t in targets:
            if target_reactions.pop(key_of(ch_id, t['id']), None) is not None:
                n += 1
        log(f'$rwoff {ch_id} — {n}')
        if n:
            await safe_send_temp(message.channel, f'✟ {n} mark{"" if n == 1 else "s"} torn away')
        return

    # ---- stop ----
    if cmd == 'stop':
        n = 0
        for mapping in (armed, armed_slow, armed_slowcrash, armed_spem):
            keys = [k for k in mapping if k.startswith(prefix)]
            for k in keys:
                mapping.pop(k, None)
                n += 1
        reactions.pop(ch_id, None)
        self_reactions.pop(ch_id, None)
        for k in [k for k in target_reactions if k.startswith(prefix)]:
            target_reactions.pop(k, None)
        had_loop = _stop_custom_loop(ch_id)
        log(f'stop {ch_id} — cleared {n} target(s){" + heartbeat" if had_loop else ""}')
        await safe_send_temp(
            message.channel,
            f'✟ this vessel is cleansed — {n} chain{"" if n == 1 else "s"} broken'
            f'{" · the heartbeat silenced" if had_loop else ""}',
        )
        return

    if cmd in ('stopall', 's'):
        t = len(armed) + len(armed_slow) + len(armed_slowcrash) + len(armed_spem)
        r = count_reactions(reactions) + count_reactions(self_reactions) + count_reactions(target_reactions)
        c = len(custom_loops)
        for loop in list(custom_loops.values()):
            loop['stop_event'].set()
            loop['task'].cancel()
        custom_loops.clear()
        armed.clear()
        armed_slow.clear()
        armed_slowcrash.clear()
        armed_spem.clear()
        reactions.clear()
        self_reactions.clear()
        target_reactions.clear()
        log(f'nuked — {t} target(s), {r} emoji(s), {c} loop(s)')
        await safe_send_temp(
            message.channel,
            f'⛧ 𝖙𝖍𝖊 𝖛𝖔𝖎𝖉 𝖈𝖔𝖓𝖘𝖚𝖒𝖊𝖘 𝖆𝖑𝖑 ⛧\n'
            f'> {t} chain{"" if t == 1 else "s"} shattered · '
            f'{r} mark{"" if r == 1 else "s"} burned · '
            f'{c} heartbeat{"" if c == 1 else "s"} silenced',
        )
        return

    # ---- status (permanent) ----
    if cmd == 'status':
        store = 'redis' if redis_ready else 'memory'
        lines = ['⚰ 𝖙𝖍𝖊 𝖑𝖊𝖉𝖌𝖊𝖗 ⚰']
        for k, p in armed.items():
            ch, uid = k.split(':', 1)
            lines.append(f'  ⛧ crash     {ch} → <@{uid}> · {"fixed" if p else "rotation"}')
        for k, p in armed_slow.items():
            ch, uid = k.split(':', 1)
            lines.append(f'  ☾ dcrash    {ch} → <@{uid}> · {"fixed" if p else "rotation"}')
        for k, p in armed_slowcrash.items():
            ch, uid = k.split(':', 1)
            lines.append(f'  ♰ slowcrash {ch} → <@{uid}> · {"fixed" if p else "rotation"}')
        for k, text in armed_spem.items():
            ch, uid = k.split(':', 1)
            short = text[:20] + ('…' if len(text) > 20 else '')
            lines.append(f'  ✎ spem      {ch} → <@{uid}> · "{short}"')
        for ch, arr in reactions.items():
            lines.append(f'  ✟ r         {ch} → {" ".join(arr)}')
        for ch, arr in self_reactions.items():
            lines.append(f'  ✟ rme       {ch} → {" ".join(arr)}')
        for k, arr in target_reactions.items():
            ch, uid = k.split(':', 1)
            lines.append(f'  ✟ rw        {ch} → <@{uid}> · {" ".join(arr)}')
        for ch, info in custom_loops.items():
            lines.append(f'  ♰ custom    {ch} → every {fmt_num(info["min"])}-{fmt_num(info["max"])}s')
        lines.append(f'\n> 𝖜𝖍𝖎𝖘𝖕𝖊𝖗𝖘 𝖎𝖓 𝖙𝖍𝖊 𝖕𝖎𝖙: {len(phrases)} [{store}]')
        if len(lines) <= 2:
            await safe_send(message.channel, '☠ the ledger is empty — nothing stirs')
        else:
            await safe_send(message.channel, '\n'.join(lines))
        return


# ---------- slowcrash worker ----------
async def _run_slowcrash(message: discord.Message, k: str) -> None:
    try:
        await safe_typing(message.channel)
        await sleep_ms(SLOWCRASH_DELAY_MS + random.uniform(0, 500))

        if k not in armed_slowcrash:
            log('slowcrash aborted (disarmed during wait)')
            return

        still = armed_slowcrash[k]
        target = message
        try:
            async for recent_msg in message.channel.history(limit=20):
                if recent_msg.author.id == message.author.id:
                    target = recent_msg
                    break
        except Exception as err:
            log(f'slowcrash fetch latest failed: {err}')

        await safe_reply(target, pick_phrase(still))
    finally:
        slowcrash_pending.discard(k)


# ---------- events ----------
@client.event
async def on_ready() -> None:
    global _redis_initialized
    log(f'in as {client.user}')
    if not _redis_initialized:
        _redis_initialized = True
        await init_redis()
    log(
        f'prefix {PREFIX} | control {CONTROL_CHANNEL_ID} | '
        f'phrases {len(phrases)} | store {"redis" if redis_ready else "memory"}'
    )


@client.event
async def on_message(message: discord.Message) -> None:
    if client.user is None or message.author is None or message.channel is None:
        return

    is_self = message.author.id == client.user.id
    ch_id = str(message.channel.id)
    content = message.content or ''

    if is_self and content.startswith(PREFIX):
        ok = CONTROL_CHANNEL_ID == '0' or ch_id == CONTROL_CHANNEL_ID or is_dm(message.channel)
        if ok:
            await handle_command(message)
            return

    if is_self and content.startswith('-') and len(content) > 1 and not content.startswith('--'):
        ok = CONTROL_CHANNEL_ID == '0' or ch_id == CONTROL_CHANNEL_ID or is_dm(message.channel)
        if ok:
            parts = content[1:].strip().split()
            if parts:
                name = parts[0].lower()
                if DELETE_COMMANDS:
                    asyncio.create_task(_silent_delete(message, random.uniform(0.3, 0.75)))
                await handle_disarm(name, message)
                return

    # self reactions
    if is_self:
        initial = self_reactions.get(ch_id)
        if initial:
            snapshot = list(initial)
            for i, emoji in enumerate(snapshot):
                current = self_reactions.get(ch_id)
                if not current or emoji not in current:
                    log('self-react aborted (disarmed mid-fire)')
                    break
                ok = await safe_react(
                    message,
                    emoji,
                    lambda e=emoji: (e not in (self_reactions.get(ch_id) or ())),
                )
                if not ok:
                    break
                if i < len(snapshot) - 1:
                    await sleep_jitter(REACT_MIN_MS, REACT_MAX_MS)
        return

    k = key_of(ch_id, str(message.author.id))

    # dcrash priority, then crash
    if k in armed_slow:
        await safe_typing(message.channel)
        await sleep_ms(SLOW_DELAY_MS + random.uniform(0, 500))
        if k in armed_slow:
            await safe_reply(message, pick_phrase(armed_slow[k]))
        else:
            log('dcrash aborted (disarmed during 4s wait)')
    elif k in armed:
        if REPLY_DELAY_MS > 0 or REPLY_JITTER_MS > 0:
            await sleep_ms(REPLY_DELAY_MS + random.uniform(0, REPLY_JITTER_MS))
        if k in armed:
            await safe_reply(message, pick_phrase(armed[k]))
        else:
            log('crash aborted (disarmed mid-delay)')

    # slowcrash: typing + 5s + reply to latest
    if k in armed_slowcrash and k not in slowcrash_pending:
        slowcrash_pending.add(k)
        asyncio.create_task(_run_slowcrash(message, k))

    # spem: fixed-word reply
    if k in armed_spem:
        still = armed_spem.get(k)
        if still is not None:
            if REPLY_DELAY_MS > 0 or REPLY_JITTER_MS > 0:
                await sleep_ms(REPLY_DELAY_MS + random.uniform(0, REPLY_JITTER_MS))
            if k in armed_spem:
                await safe_reply(message, armed_spem[k])

    # channel-wide reactions
    initial_all = reactions.get(ch_id)
    if initial_all:
        snapshot = list(initial_all)
        for i, emoji in enumerate(snapshot):
            current = reactions.get(ch_id)
            if not current or emoji not in current:
                log('channel-react aborted (disarmed mid-fire)')
                break
            ok = await safe_react(
                message,
                emoji,
                lambda e=emoji: (e not in (reactions.get(ch_id) or ())),
            )
            if not ok:
                break
            if i < len(snapshot) - 1:
                await sleep_jitter(REACT_MIN_MS, REACT_MAX_MS)

    # per-target reactions
    initial_t = target_reactions.get(k)
    if initial_t:
        snapshot = list(initial_t)
        for i, emoji in enumerate(snapshot):
            current = target_reactions.get(k)
            if not current or emoji not in current:
                log('target-react aborted (disarmed mid-fire)')
                break
            ok = await safe_react(
                message,
                emoji,
                lambda e=emoji: (e not in (target_reactions.get(k) or ())),
            )
            if not ok:
                break
            if i < len(snapshot) - 1:
                await sleep_jitter(REACT_MIN_MS, REACT_MAX_MS)


# ---------- entry ----------
async def main() -> None:
    try:
        await client.start(TOKEN)
    finally:
        log('shutting down...')
        for loop in list(custom_loops.values()):
            loop['stop_event'].set()
            loop['task'].cancel()
        custom_loops.clear()
        if redis_client is not None and redis_ready:
            try:
                if hasattr(redis_client, 'aclose'):
                    await redis_client.aclose()
                else:
                    await redis_client.close()
            except Exception:
                pass
        if not client.is_closed():
            await client.close()


if __name__ == '__main__':
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
    except Exception as exc:
        print(exc, file=sys.stderr)
        sys.exit(1)
