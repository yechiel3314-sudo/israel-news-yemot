"""Hebrew text normalization and Yemot-compatible speech rendering."""
from array import array
from contextlib import closing, contextmanager
from datetime import datetime
from email.utils import parsedate_to_datetime
from functools import lru_cache
from importlib.metadata import version, PackageNotFoundError
from urllib.parse import urlsplit
import hashlib
import html
import logging
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
from threading import Event, Lock, Thread
import time
import unicodedata
import wave

from gtts import gTTS
from gtts.tts import gTTSError

logger = logging.getLogger(__name__)
SPEECH_SPEED = 1.3529
LINE_PAUSE_SECONDS = 0.35
TTS_SEGMENT_CHARS = 100
TTS_PUNCTUATION_WINDOW = 20
PROGRESS_INTERVAL_SECONDS = 10


@contextmanager
def log_while_waiting(stage):
    started = time.monotonic()
    finished = Event()

    def report_progress():
        while not finished.wait(PROGRESS_INTERVAL_SECONDS):
            logger.info("%s: still working (%.0fs elapsed)", stage, time.monotonic() - started)

    logger.info("%s: started", stage)
    reporter = Thread(target=report_progress, daemon=True, name="progress-logger")
    reporter.start()
    try:
        yield
    finally:
        finished.set()
        reporter.join()

CORE_ACRONYMS = {
    'רה"מ': "ראש הממשלה", 'רמטכ"ל': "ראש המטה הכללי", 'שב"כ': "שירות הביטחון הכללי",
    'צה"ל': "צבא הגנה לישראל", 'ח"כ': "חבר כנסת", 'ארה"ב': "ארצות הברית",
    'מפכ"ל': "המפקח הכללי", 'קמ"ש': "קילומטר לשעה", 'ש"ח': "שקלים חדשים",
    'מד"א': "מגן דוד אדום", 'מג"ב': "משמר הגבול", 'ת"א': "תל אביב",
    'י-ם': "ירושלים", 'ב"ש': "באר שבע", 'פ"ת': "פתח תקווה", 'ר"ג': "רמת גן",
    'מנכ"ל': "מנהל כללי", 'יו"ר': "יושב ראש", 'עו"ד': "עורך דין",
    'ד"ר': "דוקטור", 'פרופ\'': "פרופסור", 'מע"מ': "מס ערך מוסף",
    'NBA': "אן בי איי", 'MVP': "אם וי פי", 'VAR': "ואר", 'FIFA': "פיפא"
}

HEBREW_LETTERS = "א-ת"
HEBREW_MARKS = "\u05b0-\u05bd\u05bf\u05c1\u05c2\u05c4\u05c5\u05c7"
HEBREW_LETTER_NAMES = dict(zip(
    "אבגדהוזחטיכלמנסעפצקרשת",
    ("אָלֶף", "בֵּית", "גִּימֶל", "דָּלֶת", "הֵא", "וָו", "זַיִן", "חֵית", "טֵית", "יוֹד",
     "כַּף", "לָמֶד", "מֵם", "נוּן", "סָמֶךְ", "עַיִן", "פֵּא", "צָדִי", "קוֹף", "רֵישׁ",
     "שִׁין", "תָּו"),
))
FINAL_HEBREW_LETTERS = str.maketrans("ךםןףץ", "כמנפצ")
ENGLISH_LETTER_NAMES = dict(zip(
    "ABCDEFGHIJKLMNOPQRSTUVWXYZ",
    ("אֵיי", "בי", "סי", "די", "אִי", "אֶף", "ג׳י", "אייץ׳", "אַיי", "ג׳יי", "קיי", "אֶל",
     "אֶם", "אֶן", "או", "פי", "קיו", "אר", "אס", "טי", "יו", "וי", "דאבל יו", "אקס", "וואי", "זד"),
))
HORIZONTAL_SPACE = r"[^\S\r\n]"
SPEECH_PUNCTUATION = str.maketrans({
    "׳": "'", "’": "'", "‘": "'", "ʼ": "'", "`": "'", "＇": "'",
    "״": '"', "“": '"', "”": '"', "„": '"', "＂": '"',
    "\u200e": None, "\u200f": None, "\u061c": None, "\u202a": None,
    "\u202b": None, "\u202c": None, "\u202d": None, "\u202e": None,
    "\u2066": None, "\u2067": None, "\u2068": None, "\u2069": None,
})

HEBREW_MONTHS = (
    "ינואר", "פברואר", "מרץ", "אפריל", "מאי", "יוני", "יולי", "אוגוסט",
    "ספטמבר", "אוקטובר", "נובמבר", "דצמבר",
)
HEBREW_MONTH_NUMBERS = {month: index for index, month in enumerate(HEBREW_MONTHS, 1)}
HEBREW_MONTH_NUMBERS["מרס"] = 3
ENGLISH_MONTH_NUMBERS = {
    name: number
    for number, month in enumerate(
        ("January", "February", "March", "April", "May", "June", "July",
         "August", "September", "October", "November", "December"),
        1,
    )
    for name in (month.lower(), month[:3].lower())
}
ENGLISH_MONTH_NUMBERS["sept"] = 9
MALE_NUMBERS = ("", "אחד", "שניים", "שלושה", "ארבעה", "חמישה", "שישה", "שבעה", "שמונה", "תשעה", "עשרה")
FEMALE_NUMBERS = ("", "אחת", "שתיים", "שלוש", "ארבע", "חמש", "שש", "שבע", "שמונה", "תשע", "עשר")
TENS = ("", "", "עשרים", "שלושים", "ארבעים", "חמישים", "שישים", "שבעים", "שמונים", "תשעים")

_DAY = r"[0-9]{1,2}"
_YEAR = r"[0-9]{4}"
_SPACE = HORIZONTAL_SPACE + "*"
_GAP = HORIZONTAL_SPACE + "+"
_DATE_PREFIX = rf"(?<!\w)(?<![0-9][./-])(?:(?P<prefix>ו?[בלמכש]|[וה]){_SPACE}(?:[-־]{_SPACE})?)?"
_DATE_END = rf"(?!\w|[./-]{_SPACE}[0-9])"
_DATE_CUE = re.compile(r"(?:^|\W)(?:בתאריך|לתאריך|מתאריך|התאריך|תאריך|ביום|מיום|עד יום)[ \t]*:?[ \t]*$")
_EVENT_CUE = re.compile(r"(?:^|\W)(?:ייערך|תיערך|יתקיים|תתקיים|ייערכו|יתקיימו|נקבע|נקבעה|נקבעו)[ \t]+$")
_NUMERIC_DATE = re.compile(
    rf"{_DATE_PREFIX}(?:"
    rf"(?P<iso_year>{_YEAR})(?P<iso_separator>[-/])(?P<iso_month>{_DAY})(?P=iso_separator)(?P<iso_day>{_DAY})"
    rf"|(?P<day>{_DAY}){_SPACE}(?P<separator>[./-]){_SPACE}(?P<month>{_DAY})"
    rf"(?:{_SPACE}(?P=separator){_SPACE}(?P<year>{_YEAR}|[0-9]{{2}}))?"
    rf"){_DATE_END}(?!{_SPACE}%)"
)
_HEBREW_MONTH_PATTERN = "|".join(HEBREW_MONTH_NUMBERS)
_ENGLISH_MONTH_PATTERN = "|".join(sorted(ENGLISH_MONTH_NUMBERS, key=len, reverse=True))
_NAMED_DATE = re.compile(
    rf"{_DATE_PREFIX}(?:"
    rf"(?P<he_day>{_DAY}){_SPACE}(?:בחודש{_GAP}|[בל][-־]?{_SPACE})?"
    rf"(?P<he_month>{_HEBREW_MONTH_PATTERN})(?:{_GAP}(?:בשנת{_GAP})?(?P<he_year>{_YEAR}))?"
    rf"|(?P<en_day>{_DAY})(?:st|nd|rd|th)?{_GAP}"
    rf"(?P<en_month>{_ENGLISH_MONTH_PATTERN})(?:(?:\.,?|,)?{_GAP}(?P<en_year>{_YEAR}))?"
    rf"|(?P<us_month>{_ENGLISH_MONTH_PATTERN})\.?{_GAP}"
    rf"(?P<us_day>{_DAY})(?:st|nd|rd|th)?(?:(?:,{_SPACE}|{_GAP})(?P<us_year>{_YEAR}))?"
    rf"){_DATE_END}",
    re.IGNORECASE,
)

_ACRONYM = re.compile(
    rf"(?<!\w)(?:(?P<prefix>[ובכלמשה]{{1,3}})[-־])?(?P<token>"
    rf'[{HEBREW_LETTERS}]+["][{HEBREW_LETTERS}]+'
    rf"|[{HEBREW_LETTERS}]+'|י[-־]ם|[A-Z]{{2,5}})(?!\w)"
)
_TWO_HEBREW_INITIALS = re.compile(rf'([{HEBREW_LETTERS}])"([{HEBREW_LETTERS}])')
_PERCENT_NUMBER = r"[0-9]+(?:,[0-9]{3}(?![0-9]))*(?:[.,][0-9]+)?"
_PERCENT = re.compile(rf"(?P<before>{_PERCENT_NUMBER}){_SPACE}%|%(?P<after>{_PERCENT_NUMBER})?")
_STANDALONE_PREFIX = re.compile(
    rf"(?<![\w'{HEBREW_MARKS}])"
    rf"(?:[ובכלמשה][{HEBREW_MARKS}]*(?:{_GAP}[-־]?{_SPACE}|[-־]{_SPACE}))+"
    rf"(?=[{HEBREW_LETTERS}])"
)


def expand_acronyms(text):
    def replace_token(match):
        token = match["token"].replace("־", "-")
        spoken = CORE_ACRONYMS.get(token)
        if spoken is not None:
            return (match["prefix"] or "") + spoken

        # Hebrew acronyms can already contain attached prefix letters, such as בצה"ל.
        if match["prefix"] is None:
            for index in range(1, min(3, len(token) - 1) + 1):
                prefix = token[:index]
                if prefix[-1] not in "ובכלמשה":
                    break
                spoken = CORE_ACRONYMS.get(token[index:])
                if spoken is not None:
                    return prefix + spoken

        prefix = match["prefix"] or ""
        initials = _TWO_HEBREW_INITIALS.fullmatch(token)
        if initials:
            letters = "".join(initials.groups()).translate(FINAL_HEBREW_LETTERS)
            spoken = " ".join(HEBREW_LETTER_NAMES[letter] for letter in letters)
            return prefix + spoken
        if len(token) == 2 and all(letter in ENGLISH_LETTER_NAMES for letter in token):
            spoken = " ".join(ENGLISH_LETTER_NAMES[letter] for letter in token)
            return prefix + spoken
        return match[0]

    return _ACRONYM.sub(replace_token, text)


def _spoken_number_below_hundred(number, masculine):
    units = MALE_NUMBERS if masculine else FEMALE_NUMBERS
    if number <= 10:
        return units[number]
    if number < 20:
        unit = "שְׁנֵים" if masculine and number == 12 else units[number - 10]
        return f"{unit} {'עשר' if masculine else 'עשרה'}"
    tens, unit = divmod(number, 10)
    return TENS[tens] + (f" ו{units[unit]}" if unit else "")


def _replace_percent(match):
    number = match["before"] or match["after"]
    separator = " " if re.match(r"\w", match.string[match.end():match.end() + 1]) else ""
    if not number:
        return " אחוז" + separator
    unit = "אחוז"
    if len(number) <= 2 and number.isdigit():
        if len(number) == 2:
            unit = "אחוזים"
        value = int(number)
        if value == 0:
            number = "אפס"
        elif value == 2 and unit == "אחוז":
            number = "שני"
        else:
            number = _spoken_number_below_hundred(value, masculine=True)
    if match["after"]:
        number = " " + number
    return f"{number} {unit}{separator}"


def _spoken_year(year):
    thousands, remainder = divmod(year, 1000)
    hundreds, tail = divmod(remainder, 100)
    thousands_words = ("", "אלף", "אלפיים", "שלושת אלפים", "ארבעת אלפים",
                       "חמשת אלפים", "ששת אלפים", "שבעת אלפים", "שמונת אלפים", "תשעת אלפים")
    hundreds_words = ("", "מאה", "מאתיים", "שלוש מאות", "ארבע מאות",
                      "חמש מאות", "שש מאות", "שבע מאות", "שמונה מאות", "תשע מאות")
    parts = [thousands_words[thousands]]
    if hundreds:
        parts.append(hundreds_words[hundreds])
    if tail:
        connector = "ו" if tail <= 10 and (thousands or hundreds) else ""
        parts.append(connector + _spoken_number_below_hundred(tail, masculine=False))
    return " ".join(part for part in parts if part)


def _spoken_date(day, month, year, prefix):
    try:
        datetime(year if year is not None else 2000, month, day)
    except ValueError:
        return None

    # Examples: ב-10/12 -> בעשרה בדצמבר, ו-10/12 -> ועשרה בדצמבר.
    prefix = {"ש": "שב", "וש": "ושב"}.get(prefix, prefix) or ""
    spoken = f"{prefix}{_spoken_number_below_hundred(day, masculine=True)} ב{HEBREW_MONTHS[month - 1]}"
    return f"{spoken} {_spoken_year(year)}" if year is not None else spoken


def _replace_numeric_date(match):
    before = match.string[max(0, match.start() - 40):match.start()]
    has_date_cue = _DATE_CUE.search(before) is not None
    follows_event = match["prefix"] in ("ב", "וב") and _EVENT_CUE.search(before) is not None
    if match["iso_year"]:
        day, month, year = (int(match[key]) for key in ("iso_day", "iso_month", "iso_year"))
    else:
        day, month = int(match["day"]), int(match["month"])
        year_text = match["year"]
        if year_text is None and match["separator"] != "/" and not (has_date_cue or follows_event):
            return match[0]
        year = int(year_text) if year_text is not None else None
        if year_text is not None and len(year_text) == 2:
            year += 2000 if year <= 69 else 1900

    return _spoken_date(day, month, year, match["prefix"]) or match[0]


def _replace_named_date(match):
    if match["he_day"]:
        day = int(match["he_day"])
        month = HEBREW_MONTH_NUMBERS[match["he_month"].lower()]
        year_text = match["he_year"]
    elif match["en_day"]:
        day = int(match["en_day"])
        month = ENGLISH_MONTH_NUMBERS[match["en_month"].lower()]
        year_text = match["en_year"]
    else:
        day = int(match["us_day"])
        month = ENGLISH_MONTH_NUMBERS[match["us_month"].lower()]
        year_text = match["us_year"]

    year = int(year_text) if year_text is not None else None
    return _spoken_date(day, month, year, match["prefix"]) or match[0]


def clean_for_tts(text):
    if not text:
        return ""
    text = unicodedata.normalize("NFC", html.unescape(text)).translate(SPEECH_PUNCTUATION)
    text = re.sub(r"https?://[^\s<>\"']+?(?=[,.!?;:]*[\s<>\"']|[,.!?;:]*$)", "", text, flags=re.IGNORECASE)
    text = _NUMERIC_DATE.sub(_replace_numeric_date, text)
    text = _NAMED_DATE.sub(_replace_named_date, text)
    text = expand_acronyms(text)
    text = _PERCENT.sub(_replace_percent, text.replace("％", "%"))
    text = text.replace("#", " סולמית ")
    text = _STANDALONE_PREFIX.sub(lambda match: re.sub(r"[\s־-]+", "", match[0]), text)
    text = re.sub(rf'(?<=[{HEBREW_LETTERS}{HEBREW_MARKS}])"(?=[{HEBREW_LETTERS}])', "", text)
    text = text.replace("'", "")
    text = re.sub(r"(?<![0-9])[/-]|[/-](?![0-9])", " ", text)
    text = re.sub(rf"[^\u05d0-\u05ea{HEBREW_MARKS}׳a-zA-Z0-9\s.,?!:;/\-]", " ", text)
    text = re.sub(r" *[\r\n]+[ \r\n\t]*", "\n", text)
    text = re.sub(HORIZONTAL_SPACE + "+", " ", text)
    return text.strip()


def split_text_by_punctuation(text):
    """Fill requests like the sports bot while keeping every word."""
    chunks = []
    for paragraph in text.splitlines():
        paragraph = paragraph.strip()
        if not re.search(r"[א-תa-zA-Z0-9]", paragraph):
            continue
        while len(paragraph) > TTS_SEGMENT_CHARS:
            window = paragraph[:TTS_SEGMENT_CHARS + 1]
            minimum = TTS_SEGMENT_CHARS - TTS_PUNCTUATION_WINDOW
            cut = window.rfind(" ")
            for pattern in (r'[.!?](?=\s)', r'[,;:](?=\s)'):
                boundaries = [match.end() for match in re.finditer(pattern, window) if match.end() >= minimum]
                if boundaries:
                    cut = boundaries[-1]
                    break
            if cut <= 0:
                cut = TTS_SEGMENT_CHARS
            chunks.append(paragraph[:cut].rstrip())
            paragraph = paragraph[cut:].lstrip()
        if paragraph:
            chunks.append(paragraph)
    return chunks

def soften_phone_audio(output_file):
    with wave.open(output_file, "rb") as source:
        params = source.getparams()
        samples = array("h")
        samples.frombytes(source.readframes(params.nframes))
    if sys.byteorder != "little":
        samples.byteswap()

    block_size = 80
    fade_size = 120
    quiet_start = None
    for offset in range(0, len(samples) + block_size, block_size):
        block = samples[offset:offset + block_size]
        if block and sum(value * value for value in block) < block_size * 45**2:
            if quiet_start is None:
                quiet_start = offset
            continue
        if quiet_start is not None and offset - quiet_start >= 6 * block_size:
            end = min(offset, len(samples))
            for index in range(quiet_start, end):
                gain = 0.0
                if quiet_start and index - quiet_start < fade_size:
                    gain = 1.0 - (index - quiet_start) / (fade_size - 1)
                if end < len(samples) and end - index <= fade_size:
                    gain = 1.0 - (end - index - 1) / (fade_size - 1)
                samples[index] = round(samples[index] * gain)
        quiet_start = None

    fade_in = min(240, len(samples))
    for index in range(fade_in):
        samples[index] = round(samples[index] * index / 239)

    if sys.byteorder != "little":
        samples.byteswap()
    with wave.open(output_file, "wb") as result:
        result.setparams(params)
        result.writeframes(samples.tobytes())

def ensure_silence_file(silence_path, duration=LINE_PAUSE_SECONDS):
    if os.path.exists(silence_path) and os.path.getsize(silence_path) > 0:
        return
    try:
        subprocess.run(
            ["ffmpeg", "-y", "-f", "lavfi", "-i", "anullsrc=r=24000:cl=mono", "-t", str(duration), "-q:a", "9", "-acodec", "libmp3lame", silence_path],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=20,
        )
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError("FFmpeg timed out while creating silence file") from exc

TTS_RATE_LIMIT_GAP_SECONDS = 0.6
_tts_request_gap = TTS_RATE_LIMIT_GAP_SECONDS
_last_tts_request_at = 0.0
_tts_request_lock = Lock()
_tts_success_streak = 0
_TTS_CACHE_VERSION = "google-translate-iw-com-normal-sports-v2"
_TTS_CACHE_MAX_FILES = 512
_TTS_CACHE_MAX_BYTES = 64 * 1024 * 1024
_TTS_CACHE_TTL = 48 * 3600
_TTS_CACHE_DIR = Path(os.getenv("STATE_DIR") or str(Path(__file__).resolve().parent / "runtime")) / "tts-cache"


def _disk_cache_path(text):
    key = hashlib.sha256((_TTS_CACHE_VERSION + "\0" + text).encode("utf-8")).hexdigest()
    return _TTS_CACHE_DIR / (key + ".mp3")


def _read_cached_audio(path):
    try:
        if time.time() - path.stat().st_mtime > _TTS_CACHE_TTL:
            path.unlink(missing_ok=True)
            return None
        audio = path.read_bytes()
        return audio if audio else None
    except OSError:
        return None


def _store_cached_audio(path, audio):
    temporary = None
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=path.parent, prefix="tts-", suffix=".tmp", delete=False) as handle:
            temporary = Path(handle.name)
            handle.write(audio)
        temporary.replace(path)
        records = []
        now = time.time()
        for cached in path.parent.glob("*.mp3"):
            try:
                stat = cached.stat()
                if now - stat.st_mtime > _TTS_CACHE_TTL:
                    cached.unlink(missing_ok=True)
                else:
                    records.append((stat.st_mtime, stat.st_size, cached))
            except OSError:
                continue
        total = sum(row[1] for row in records)
        count = len(records)
        for _, size, cached in sorted(records):
            if count <= _TTS_CACHE_MAX_FILES and total <= _TTS_CACHE_MAX_BYTES:
                break
            cached.unlink(missing_ok=True)
            total -= size
            count -= 1
    except OSError:
        pass  # Audio generation must still work on a read-only or full cache disk.
    finally:
        if temporary is not None:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                pass


class TTSRateLimited(RuntimeError):
    def __init__(self, retry_after):
        super().__init__("Google gTTS returned HTTP 429")
        self.retry_after = retry_after


def _tts_retry_after(response):
    value = response.headers.get("Retry-After", "").strip()
    if value.isascii() and value.isdigit() and len(value) <= 12:
        return int(value)
    if value:
        try:
            return max(0, int(parsedate_to_datetime(value).timestamp() - time.time()) + 1)
        except (TypeError, ValueError, OverflowError):
            pass
    return 0


_tts_transport_logged = False


def _package_version(name):
    try:
        return version(name)
    except PackageNotFoundError:
        return "unknown"


def _log_tts_rejection(response):
    # Log diagnostic flags, never request text, headers with tokens, or response body.
    host = urlsplit(getattr(response, "url", "") or "").hostname or "unknown"
    headers = response.headers
    body = (getattr(response, "text", "") or "")[:8192].lower()
    unusual = "unusual traffic" in body
    captcha = "captcha" in body or "/sorry/" in body
    logger.warning("Google TTS response | status=%s | host=%s | server=%s | content_type=%s | "
                   "retry_after=%s | unusual_traffic=%s | captcha=%s",
                   response.status_code, host, headers.get("Server", "unknown"),
                   headers.get("Content-Type", "unknown"), headers.get("Retry-After", "unspecified"),
                   unusual, captcha)


@lru_cache(maxsize=96)
def _fetch_speech_mp3(text):
    """Reuse successful Google segments; slow down after an HTTP 429."""
    global _last_tts_request_at, _tts_request_gap, _tts_success_streak, _tts_transport_logged
    path = _disk_cache_path(text)
    with _tts_request_lock:
        cached = _read_cached_audio(path)
        if cached is not None:
            return cached
        if not _tts_transport_logged:
            logger.info("Google TTS transport | gTTS=%s | requests=%s | lang=iw | Google default domain | "
                        "default tokenizer (sports) | proxy configured=%s",
                        _package_version("gTTS"), _package_version("requests"),
                        any(os.getenv(name) for name in ("HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy")))
            _tts_transport_logged = True
        tts = gTTS(text=text, lang="iw", timeout=(10, 60))
        audio = bytearray()
        with closing(tts.stream()) as stream:
            while True:
                remaining = _last_tts_request_at + _tts_request_gap - time.monotonic()
                if remaining > 0:
                    time.sleep(remaining)
                try:
                    chunk = next(stream)
                except StopIteration:
                    break
                except gTTSError as exc:
                    _last_tts_request_at = time.monotonic()
                    response = exc.rsp
                    if response is not None and response.status_code == 429:
                        _log_tts_rejection(response)
                        _tts_success_streak = 0
                        _tts_request_gap = min(3.0, max(1.5, _tts_request_gap * 2))
                        logger.warning("Google rate limit: next requests will be spaced %.1fs apart after cooldown", _tts_request_gap)
                        raise TTSRateLimited(_tts_retry_after(response)) from exc
                    if response is not None:
                        raise RuntimeError(f"Google gTTS returned HTTP {response.status_code}") from None
                    raise RuntimeError("Google gTTS request failed without an HTTP response") from None
                _last_tts_request_at = time.monotonic()
                audio.extend(chunk)
                _tts_success_streak += 1
                if _tts_success_streak >= 40:
                    _tts_success_streak = 0
                    _tts_request_gap = max(TTS_RATE_LIMIT_GAP_SECONDS, _tts_request_gap * 0.8)
        if not audio:
            raise RuntimeError("Google gTTS returned no audio data")
        output = bytes(audio)
        _store_cached_audio(path, output)
        return output


def _render_segments(chunks, parallel=False):
    # The news bot has one publisher, just like the sports bot. Never prefetch TTS.
    yield from map(_fetch_speech_mp3, chunks)


def generate_structured_audio(text, output_file, workdir, *, parallel=False, progress=None):
    chunks = []
    paragraph_ends = set()
    for paragraph in clean_for_tts(text).splitlines():
        parts = split_text_by_punctuation(paragraph)
        if parts:
            chunks.extend(parts)
            paragraph_ends.add(len(chunks))
    if not chunks:
        logger.warning("  -> No readable text (Hebrew/English) found after cleaning. Skipping.")
        return False

    temp_files = []
    concat_entries = []
    silence_file = os.path.join(workdir, "line_silence.mp3")
    total = len(chunks)

    try:
        with log_while_waiting(f"Google TTS synthesis ({total} segments)"):
            last_progress = time.monotonic()
            for number, audio in enumerate(_render_segments(chunks, parallel), start=1):
                if number == 1 or time.monotonic() - last_progress >= PROGRESS_INTERVAL_SECONDS:
                    logger.info("Google TTS: received segment %d/%d", number, total)
                    last_progress = time.monotonic()
                if progress:
                    progress(f"speech segment {number}/{total}")
                seg_file = os.path.join(workdir, f"segment_{number}.mp3")
                temp_files.append(seg_file)
                with open(seg_file, "wb") as handle:
                    handle.write(audio)
                concat_entries.append(seg_file)
                if number < total and number in paragraph_ends:
                    concat_entries.append(silence_file)
            logger.info("Google TTS: completed %d/%d segments", total, total)

        list_file = os.path.join(workdir, "concat.txt")
        temp_files.append(list_file)
        with open(list_file, "w", encoding="utf-8") as f:
            for entry in concat_entries:
                abs_path = os.path.abspath(entry).replace("'", "'\\''")
                f.write(f"file '{abs_path}'\n")

        ffmpeg_command = [
            "ffmpeg", "-v", "error", "-y", "-f", "concat", "-safe", "0", "-i", list_file,
            "-filter:a", ("afade=t=in:st=0:d=0.03,apad=pad_dur=0.15,aresample=8000,aformat=sample_fmts=s16,"
                         "highpass=f=200:p=2,equalizer=f=265:t=q:w=1:g=-4,aformat=sample_fmts=s16,"
                         "afftdn=nr=4:nf=-54:tn=0:gs=5,equalizer=f=320:t=q:w=1.4:g=-1.3,"
                         "aformat=sample_fmts=s16,atrim=start_sample=200,asetpts=PTS-STARTPTS,"
                         f"apad=pad_len=200,atempo={SPEECH_SPEED},aformat=sample_fmts=s16,"
                         "highpass=f=240:p=2,lowpass=f=3450:p=2,"
                         "agate=threshold=0.0025:ratio=1.8:attack=2:release=90:range=0.35"),
            "-ar", "8000", "-ac", "1", "-vn", "-c:a", "pcm_s16le", output_file,
        ]
        if progress:
            progress("FFmpeg WAV encoding")
        with log_while_waiting("FFmpeg WAV encoding"):
            if len(paragraph_ends) > 1:
                ensure_silence_file(silence_file, LINE_PAUSE_SECONDS)
            try:
                subprocess.run(
                    ffmpeg_command, check=True, stdout=subprocess.DEVNULL,
                    stderr=subprocess.PIPE, text=True, timeout=180,
                )
            except subprocess.TimeoutExpired:
                raise RuntimeError("FFmpeg WAV encoding timed out after 180s") from None
            except subprocess.CalledProcessError as exc:
                details = (exc.stderr or "").strip()[-400:]
                raise RuntimeError(f"FFmpeg WAV encoding failed (exit {exc.returncode}): {details}") from None
            soften_phone_audio(output_file)
        return os.path.exists(output_file) and os.path.getsize(output_file) > 0
    finally:
        for tf in temp_files:
            if os.path.exists(tf):
                try: os.remove(tf)
                except Exception: pass

