"""An answer as it is read aloud (V3c): Markdown in, short spoken segments out.

The voice (delve-tts, OmniVoice) reads Hungarian words, whole numbers, times and numbers
with a suffix well (`86`, `1250`, `8-kor`, `10:30-ra`), and English words too; it fails on
abbreviations and symbols (`86 cm`, `15 km/h`, `7 °C`, `80%`), decimals (`2,5`) and
ordinals (`3.`) - measured on 2026-12-03. So this module writes those out and leaves the
rest as it is:

- Markdown: a code block or a table becomes one sentence that says it is on the screen; a
  link its text; an image nothing; headings and list items sentences of their own;
  emphasis, inline code marks and emoji go;
- a unit or a symbol after a number becomes its word, with the suffix written after it
  (`5 GB-ot` -> `5 gigabájtot`, `10 km-re` -> `10 kilométerre`, `80%-os` ->
  `80 százalékos`); `$5` and `5 €` too;
- decimals become words (`2,5` -> `kettő egész öt tized`; `2.5` too before a unit);
  versions and other dotted numbers are read with `pont` (`3.6`, `v0.2.1`, `127.0.0.1`);
- ordinals before a lower-case word and dates become words (`a 3. kártyán` ->
  `a harmadik kártyán`; `december 3-án`, `dec. 3.`, `2026. 12. 03.`, `2026-12-03`);
- a few abbreviations (`kb.`, `pl.`, `stb.`, ...), `~`, `≈`, `±`, `≥`, `≤` and ranges
  (`5–10 GB` -> `5-től 10 gigabájtig`);
- whole numbers, times and numbers with a suffix stay digits.

The operator's own corrections (`DELVE_TTS_SAY`, `/etc/delve/tts-say.conf`, the format of
the speech recognizer's corrections: `pattern => replacement`) come first, on the text as
written, for the words the voice still says wrong.

The text is cut into sentences and the sentences into segments of about 200 characters
(at most 400, the voice's limit for one request); the first segment is the first sentence
alone, so that the voice can start early. After about 1500 characters it stops with a
sentence that says the rest is on the screen.
"""

from __future__ import annotations

import html
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any

from delve.stt import Rule, apply_fixes

SEGMENT_CHARS = 200
MAX_SEGMENT = 400  # delve-tts' --max-chars
READ_MAX = 1500

CODE = "A kódot a képernyőn látod."
TABLE = "A táblázatot a képernyőn látod."
REST = "A többit a képernyőn látod."
LINK = "a link"
LONG_CODE = "a képernyőn látható szöveg"
INLINE_CODE_MAX = 48


@dataclass(frozen=True)
class Plan:
    segments: list[str]
    cut: bool  # stopped early: the last segment says the rest is on the screen


def plan_out(p: Plan) -> dict[str, Any]:
    return {"segments": p.segments, "cut": p.cut}


# --- Hungarian numbers --------------------------------------------------------------

_ONES = ("", "egy", "kettő", "három", "négy", "öt", "hat", "hét", "nyolc", "kilenc")
_TENS = {1: ("tíz", "tizen"), 2: ("húsz", "huszon"), 3: ("harminc", "harminc"),
         4: ("negyven", "negyven"), 5: ("ötven", "ötven"), 6: ("hatvan", "hatvan"),
         7: ("hetven", "hetven"), 8: ("nyolcvan", "nyolcvan"),
         9: ("kilencven", "kilencven")}  # fmt: skip
_SCALES = ("", "ezer", "millió", "milliárd", "billió")
_ORDINAL_END = {
    "egy": "egyedik", "kettő": "kettedik", "három": "harmadik", "négy": "negyedik",
    "öt": "ötödik", "hat": "hatodik", "hét": "hetedik", "nyolc": "nyolcadik",
    "kilenc": "kilencedik", "tíz": "tizedik", "húsz": "huszadik", "harminc": "harmincadik",
    "negyven": "negyvenedik", "ötven": "ötvenedik", "hatvan": "hatvanadik",
    "hetven": "hetvenedik", "nyolcvan": "nyolcvanadik", "kilencven": "kilencvenedik",
    "száz": "századik", "ezer": "ezredik", "millió": "milliomodik",
    "milliárd": "milliárdodik", "billió": "billiomodik", "nulla": "nulladik",
}  # fmt: skip
_FRACTION = {1: "tized", 2: "század", 3: "ezred"}


def _below_1000(n: int, *, last: bool) -> str:
    """1..999; `last`: nothing follows it (`kettő`), else `két` (kétezer, huszonkétezer)."""
    hundreds, rest = divmod(n, 100)
    out = ""
    if hundreds:
        out += {1: "", 2: "két"}.get(hundreds, _ONES[hundreds]) + "száz"
    tens, ones = divmod(rest, 10)
    if tens:
        alone, joined = _TENS[tens]
        out += joined if ones else alone
    if ones:
        out += "két" if ones == 2 and not last else _ONES[ones]
    return out


def cardinal(n: int) -> str:
    """`n` in words, Hungarian spelling: ezerkétszázötven, kétezer-huszonhat."""
    if n < 0:
        return "mínusz " + cardinal(-n)
    if n == 0:
        return "nulla"
    groups: list[tuple[int, int]] = []
    rest, scale = n, 0
    while rest:
        rest, group = divmod(rest, 1000)
        if group:
            groups.append((group, scale))
        scale += 1
    if groups[-1][1] >= len(_SCALES):
        return " ".join(cardinal(int(d)) for d in str(n))  # past billions: digit by digit
    words = []
    for group, scale in reversed(groups):
        if scale == 0:
            words.append(_below_1000(group, last=True))
        else:
            words.append(("" if group == 1 and scale == 1 else _below_1000(group, last=False))
                         + _SCALES[scale])  # fmt: skip
    return ("-" if n > 2000 else "").join(words)


def ordinal(n: int) -> str:
    """első, második, harmadik, ..., huszonegyedik, kétezer-huszonhatodik."""
    if n == 1:
        return "első"
    if n == 2:
        return "második"
    words = cardinal(n)
    for end in sorted(_ORDINAL_END, key=len, reverse=True):
        if words.endswith(end):
            return words[: -len(end)] + _ORDINAL_END[end]
    return words  # not reached for n >= 0


def decimal(whole: str, fraction: str) -> str:
    """`2`, `5` -> kettő egész öt tized; more than three digits are read one by one."""
    head = cardinal(int(whole)) + " egész "
    if len(fraction) <= 3:
        return head + cardinal(int(fraction)) + " " + _FRACTION[len(fraction)]
    return head + " ".join(cardinal(int(d)) for d in fraction)


# --- vowel harmony, suffixes ----------------------------------------------------------

BACK, FRONT, ROUNDED = "back", "front", "rounded"
_VOWELS = "aáeéiíoóöőuúüű"


def harmony(word: str) -> str:
    """The suffix class of a Hungarian word: back (-ban, -tól), front (-ben, -től), rounded
    (front with ö/ü last: -höz, -öt). The last vowel decides; an e/é/i/í last keeps a back
    vowel before it (harminc, papír, százalék) unless an ö/ü comes between (ötven).
    Compounds whose last part is front (kilométer) are not seen through: units carry
    their own class."""
    vowels = [c for c in word.lower() if c in _VOWELS]
    for v in reversed(vowels):
        if v in "aáoóuú":
            return BACK
        if v in "öőüű":
            return ROUNDED if v == vowels[-1] else FRONT
    return FRONT


def number_harmony(n: int) -> str:
    """Of the number as read: its last word (öt -> rounded, három -> back, tíz -> front)."""
    words = cardinal(abs(n)).replace("-", " ").split()[-1]
    for end in sorted(_ORDINAL_END, key=len, reverse=True):
        if words.endswith(end):
            return harmony(end)
    return harmony(words)


_ALTERNANTS = [
    ("ot", "et", "öt"), ("ra", "re", "re"), ("ba", "be", "be"), ("ban", "ben", "ben"),
    ("nak", "nek", "nek"), ("tól", "től", "től"), ("ból", "ből", "ből"),
    ("ról", "ről", "ről"), ("hoz", "hez", "höz"), ("on", "en", "ön"), ("os", "es", "ös"),
    ("nál", "nél", "nél"), ("ul", "ül", "ül"), ("ra", "re", "re"), ("ig", "ig", "ig"),
]  # fmt: skip
_SUFFIX_CLASS: dict[str, tuple[str, str, str]] = {}
for _forms in _ALTERNANTS:
    for _form in _forms:
        _SUFFIX_CLASS.setdefault(_form, _forms)
_DIGRAPHS = ("dzs", "cs", "dz", "gy", "ly", "ny", "sz", "ty", "zs")
_NO_LENGTHENING = {"kor", "ként", "szerű", "féle", "nyi"}
_INSTRUMENTAL = re.compile(r"^(?:v|[bcdfghjklmnpqrstwxz]{1,3})[ae]l$")


def _pick(forms: tuple[str, str, str], cls: str) -> str:
    return forms[0] if cls == BACK else forms[2] if cls == ROUNDED else forms[1]


def attach(word: str, suffix: str, cls: str | None = None) -> str:
    """`word` with a suffix written after an abbreviation (`GB-ot`, `km-re`, `%-kal`):
    the suffix brought into harmony with the word, -val/-vel assimilated, a final a/e
    lengthened, three same consonants made two."""
    low = suffix.lower()
    written = harmony(low) if any(c in _VOWELS for c in low) else None
    given = cls is not None
    cls = cls or written or harmony(word)
    if _INSTRUMENTAL.match(low):
        if word[-1].lower() in _VOWELS:
            out = _lengthen(word) + ("val" if cls == BACK else "vel")
        else:
            digraph = next((d for d in _DIGRAPHS if word.lower().endswith(d)), None)
            if digraph:
                out = word[: -len(digraph)] + digraph[0] + word[-len(digraph) :]
            else:
                out = word + word[-1]
            out += "al" if cls == BACK else "el"
        return re.sub(r"([bcdfghjklmnpqrstvwxz])\1\1", r"\1\1", out)
    if given and written is not None and (written == BACK) != (cls == BACK):
        # written for another reading of the abbreviation: the word's own class
        forms = _SUFFIX_CLASS.get(low)
        if forms is not None:
            suffix = _pick(forms, cls)
        elif low[:1] in "aeoö" and low[1:] in ("s", "t", "k", "n"):
            suffix = _pick(("o" + low[1:], "e" + low[1:], "ö" + low[1:]), cls)
    out = (word if low in _NO_LENGTHENING else _lengthen(word)) + suffix
    return re.sub(r"([bcdfghjklmnpqrstvwxz])\1\1", r"\1\1", out)


def _lengthen(word: str) -> str:
    if word.endswith("a"):
        return word[:-1] + "á"
    if word.endswith("e"):
        return word[:-1] + "é"
    return word


# --- units and symbols after numbers --------------------------------------------------

# symbol -> (word, harmony of the word); longest first in the pattern
UNITS: dict[str, tuple[str, str]] = {
    "km/h": ("kilométer per óra", BACK), "m/s": ("méter per másodperc", FRONT),
    "MB/s": ("megabájt per másodperc", FRONT), "GB/s": ("gigabájt per másodperc", FRONT),
    "kB/s": ("kilobájt per másodperc", FRONT), "Mbit/s": ("megabit per másodperc", FRONT),
    "Gbit/s": ("gigabit per másodperc", FRONT), "Mb/s": ("megabit per másodperc", FRONT),
    "Gb/s": ("gigabit per másodperc", FRONT), "tok/s": ("token per másodperc", FRONT),
    "t/s": ("token per másodperc", FRONT), "fps": ("képkocka per másodperc", FRONT),
    "rpm": ("fordulat per perc", FRONT),
    "mAh": ("milliamperóra", BACK), "kWh": ("kilowattóra", BACK), "Wh": ("wattóra", BACK),
    "kW": ("kilowatt", BACK), "W": ("watt", BACK), "V": ("volt", BACK),
    "GHz": ("gigahertz", FRONT), "MHz": ("megahertz", FRONT), "kHz": ("kilohertz", FRONT),
    "Hz": ("hertz", FRONT), "dB": ("decibel", FRONT),
    "TiB": ("tebibájt", BACK), "GiB": ("gibibájt", BACK), "MiB": ("mebibájt", BACK),
    "KiB": ("kibibájt", BACK), "TB": ("terabájt", BACK), "GB": ("gigabájt", BACK),
    "MB": ("megabájt", BACK), "kB": ("kilobájt", BACK), "KB": ("kilobájt", BACK),
    "ms": ("milliszekundum", BACK), "min": ("perc", FRONT), "s": ("másodperc", FRONT),
    "h": ("óra", BACK),
    "mm": ("milliméter", FRONT), "cm": ("centiméter", FRONT), "dm": ("deciméter", FRONT),
    "km": ("kilométer", FRONT), "m": ("méter", FRONT),
    "mg": ("milligramm", BACK), "dkg": ("dekagramm", BACK), "kg": ("kilogramm", BACK),
    "g": ("gramm", BACK),
    "ml": ("milliliter", FRONT), "cl": ("centiliter", FRONT), "dl": ("deciliter", FRONT),
    "l": ("liter", FRONT),
    "°C": ("fok", BACK), "℃": ("fok", BACK), "°F": ("Fahrenheit-fok", BACK), "°": ("fok", BACK),
    "%": ("százalék", BACK), "‰": ("ezrelék", FRONT),
    "Ft": ("forint", BACK), "HUF": ("forint", BACK), "€": ("euró", BACK),
    "EUR": ("euró", BACK), "$": ("dollár", BACK), "USD": ("dollár", BACK),
    "db": ("darab", BACK), "px": ("pixel", FRONT), "kn": ("csomó", BACK),
}  # fmt: skip
# after a space only: `27B` is a model's size, not 27 bytes
_SPACED_ONLY = {"B": ("bájt", BACK)}

_LETTER = "A-Za-zÁÉÍÓÖŐÚÜŰáéíóöőúüű"
_NUM = r"\d+(?:[.,]\d+)?"
_NUM_START = r"(?<![\w.,:/-])"


def _alt(keys: Sequence[str]) -> str:
    return "|".join(re.escape(k) for k in sorted(keys, key=len, reverse=True))


_UNIT_ALT = _alt(list(UNITS))
_UNIT_RE = re.compile(
    rf"{_NUM_START}(?P<num>{_NUM})(?:(?P<sp>[ \u00a0\u202f]?)(?P<unit>{_UNIT_ALT})"
    rf"|(?P<bsp>[ \u00a0\u202f])(?P<b>B))"
    rf"(?:-(?P<suf>[{_LETTER}]+))?(?![{_LETTER}0-9/])"
)
_CURRENCY_BEFORE = re.compile(rf"(?P<cur>[$€])[ \u00a0]?(?P<num>{_NUM})(?![\d])")


def _number_words(num: str, unit: str | None = None) -> str:
    """A number as it is read before a unit (or alone): whole numbers stay digits; a
    decimal comma always, a decimal point before a unit, become words."""
    if "," in num:
        whole, frac = num.split(",", 1)
        return decimal(whole, frac)
    if "." in num:
        whole, frac = num.split(".", 1)
        if unit in ("Ft", "HUF", "€", "EUR", "$", "USD") and len(frac) == 3:
            return whole + frac  # 1.250 Ft: a thousands point
        return decimal(whole, frac)
    return num


def _units(m: re.Match[str]) -> str:
    num = m.group("num")
    unit = m.group("unit") or m.group("b")
    word, cls = UNITS.get(unit) or _SPACED_ONLY[unit]
    suf = m.group("suf")
    if suf:
        word = attach(word, suf, cls)
    return f"{_number_words(num, unit)} {word}"


def _currency_before(m: re.Match[str]) -> str:
    cur = m.group("cur")
    return f"{_number_words(m.group('num'), cur)} {UNITS[cur][0]}"


# --- dates ----------------------------------------------------------------------------

MONTHS = ("január", "február", "március", "április", "május", "június", "július",
          "augusztus", "szeptember", "október", "november", "december")  # fmt: skip
_MONTH_ABBR = {"jan": 1, "febr": 2, "feb": 2, "márc": 3, "ápr": 4, "máj": 5, "jún": 6,
               "júl": 7, "aug": 8, "szept": 9, "szep": 9, "okt": 10, "nov": 11,
               "dec": 12}  # fmt: skip
_MONTH_ALT = "|".join(MONTHS)
_ABBR_ALT = "|".join(sorted(_MONTH_ABBR, key=len, reverse=True))
# a day's suffix: -án/-én/-jén (on), -áig, -ától, -ára, -i/-ai/-jei (of)
_DAY_SUFFIX = r"j?[áé]n|j?[áé]ig|j?[áé]t[óő]l|j?[áé]r[ae]|j?[ae]?i|ig"


def day_form(n: int, suffix: str | None = None) -> str:
    """The day of a month: harmadika; with a written suffix harmadikán, elsején,
    harmadikáig, ötödikétől, harmadikai."""
    if n == 1:
        base, cls = "elseje", FRONT
    elif n == 2:
        base, cls = "másodika", BACK
    else:
        cls = BACK if number_harmony(n) == BACK else FRONT
        base = ordinal(n) + ("a" if cls == BACK else "e")
    if not suffix:
        return base
    tail = suffix.lower().lstrip("j")
    if tail in ("i", "ai", "ei"):
        return base + "i"
    tail = tail.lstrip("áéae")
    if tail in ("tól", "től"):
        tail = "tól" if cls == BACK else "től"
    elif tail in ("ra", "re"):
        tail = "ra" if cls == BACK else "re"
    return _lengthen(base) + tail


def _month_day(month: int, day: str, suffix: str | None) -> str:
    return f"{MONTHS[month - 1]} {day_form(int(day), suffix)}"


_ISO_DATE = re.compile(
    rf"(?<![\d-])(?P<y>\d{{4}})-(?P<mo>0[1-9]|1[0-2])-(?P<d>0[1-9]|[12]\d|3[01])"
    rf"(?:-(?P<suf>{_DAY_SUFFIX}))?(?![\d{_LETTER}-])"
)
_DOT_DATE = re.compile(
    rf"(?<![\d.])(?P<y>\d{{4}})\.[ \u00a0]?(?P<mo>0?[1-9]|1[0-2])\.[ \u00a0]?"
    rf"(?P<d>0?[1-9]|[12]\d|3[01])(?:\.(?:-(?P<suf>{_DAY_SUFFIX}))?|-(?P<suf2>{_DAY_SUFFIX}))"
    rf"(?![\d{_LETTER}])"
)
_MONTH_DATE = re.compile(
    rf"\b(?P<month>{_MONTH_ALT}|(?:{_ABBR_ALT})\.)[ \u00a0](?P<d>0?[1-9]|[12]\d|3[01])"
    rf"(?:-(?P<suf>{_DAY_SUFFIX})|(?P<dot>\.)|(?=[\s,;:!?)]|$))(?![\d{_LETTER}])",
    re.IGNORECASE,
)
_YEAR_BEFORE_MONTH = re.compile(
    rf"(?<![\d.])(?P<y>\d{{4}})\.(?=[ \u00a0](?:{_MONTH_ALT}|(?:{_ABBR_ALT})\.))", re.IGNORECASE
)
_DAY_ALONE = re.compile(
    rf"(?<![\d.,:/-])(?P<d>0?[1-9]|[12]\d|3[01])-(?P<suf>j?[áé]n|j?[áé]ig|j?[áé]t[óő]l|j?[áé]r[ae])"
    rf"(?![{_LETTER}])"
)


def _keep_stop(m: re.Match[str], text: str) -> str:
    """A date's last period is also a full stop when a sentence follows."""
    rest = text[m.end() :]
    return "." if re.match(r"\s+[A-ZÁÉÍÓÖŐÚÜŰ„\"]|\s*$", rest) else ""


def _dates(text: str) -> str:
    def iso(m: re.Match[str]) -> str:
        return f"{m.group('y')} {_month_day(int(m.group('mo')), m.group('d'), m.group('suf'))}"

    def dotted(m: re.Match[str]) -> str:
        suf = m.group("suf") or m.group("suf2")
        stop = "" if suf else _keep_stop(m, text)
        return f"{m.group('y')} {_month_day(int(m.group('mo')), m.group('d'), suf)}{stop}"

    text = _ISO_DATE.sub(iso, text)
    text = _DOT_DATE.sub(dotted, text)
    text = _YEAR_BEFORE_MONTH.sub(lambda m: m.group("y"), text)

    def month_day(m: re.Match[str]) -> str:
        name = m.group("month").lower().rstrip(".")
        month = MONTHS.index(name) + 1 if name in MONTHS else _MONTH_ABBR[name]
        word = MONTHS[month - 1]
        if m.group("month")[0].isupper():
            word = word.capitalize()
        stop = _keep_stop(m, text) if m.group("dot") else ""
        return f"{word} {day_form(int(m.group('d')), m.group('suf'))}{stop}"

    text = _MONTH_DATE.sub(month_day, text)
    return _DAY_ALONE.sub(lambda m: day_form(int(m.group("d")), m.group("suf")), text)


# --- the rest of the inline rules -----------------------------------------------------

_ABBREVIATIONS = [
    (r"\bkb\.?(?=\s)", "körülbelül"), (r"\bca\.(?=\s)", "körülbelül"),
    (r"\bpl\.(?=[\s:,])", "például"), (r"\bstb\.?", "és a többi"),
    (r"\bill\.(?=\s)", "illetve"), (r"\bvö\.(?=\s)", "vesd össze"),
    (r"\bún\.(?=\s)", "úgynevezett"), (r"\bld\.(?=\s)", "lásd"),
    (r"\bti\.(?=\s)", "tudniillik"), (r"\bui\.(?=\s)", "ugyanis"),
    (r"(?<!\d\s)\bmax\.(?=\s)", "maximum"), (r"(?<!\d\s)\bmin\.(?=\s)", "minimum"),
]  # fmt: skip
_ABBREVIATIONS_RE = [(re.compile(p, re.IGNORECASE), w) for p, w in _ABBREVIATIONS]

_RANGE = re.compile(
    rf"{_NUM_START}(?P<a>\d+(?:,\d+)?)[ \u00a0]?[–—-][ \u00a0]?(?P<b>\d+(?:,\d+)?)"
    rf"(?![ \u00a0]?(?:{_UNIT_ALT})-)"
    rf"(?:(?P<sp>[ \u00a0]?)(?P<unit>{_UNIT_ALT}))?(?![\w.,/%°-]|\.\d)"
)


def _range(m: re.Match[str]) -> str:
    a, b, unit = m.group("a"), m.group("b"), m.group("unit")
    if (a.startswith("0") and len(a) > 1) or (b.startswith("0") and len(b) > 1):
        return m.group(0)  # 06-30: a phone number or a code, not a range
    if re.match(r"\s+között\b", m.string[m.end() :]):
        return f"{a} és {b}{m.group('sp') or ''}{unit or ''}"  # 2025–2026 között
    cls = FRONT if "," in a else number_harmony(int(a))
    tol = "tól" if cls == BACK else "től"
    if unit:
        return f"{a}-{tol} {b}{m.group('sp') or ''}{unit}-ig"
    return f"{a}-{tol} {b}-ig"


_MULTIPLIER = re.compile(rf"{_NUM_START}(?P<n>\d+)[x×](?![\w])")


def _multiplier(m: re.Match[str]) -> str:
    n = int(m.group("n"))
    return f"{m.group('n')}-" + _pick(("szor", "szer", "ször"), number_harmony(n))


_BEFORE_NUMBER = [
    (re.compile(r"(?:~|≈)\s?(?=\d)"), "körülbelül "), (re.compile(r"±\s?(?=\d)"), "plusz-mínusz "),
    (re.compile(r"≥\s?(?=\d)"), "legalább "), (re.compile(r"≤\s?(?=\d)"), "legfeljebb "),
    (re.compile(r"(?<![<>\w])>\s?(?=\d)"), "több mint "),
    (re.compile(r"(?<![<>\w])<\s?(?=\d)"), "kevesebb mint "),
]  # fmt: skip
_DECIMAL = re.compile(rf"{_NUM_START}(?P<w>\d+),(?P<f>\d+)(?:-(?P<suf>[{_LETTER}]+))?(?![\d,])")


def _decimal(m: re.Match[str]) -> str:
    words = decimal(m.group("w"), m.group("f"))
    suf = m.group("suf")
    if not suf:
        return words
    last = words.split()[-1]
    return words[: -len(last)] + attach(last, suf)


_DOTTED_TIME = re.compile(
    r"(?<![\d.])(?P<h>[01]?\d|2[0-3])\.(?P<m>[0-5]\d)(?=-(?:kor|ra|re|ig|tól|től|ás|es|as)\b)"
)
_VERSION = re.compile(
    rf"(?:(?<![\w.])v(?=\d)|(?<=[{_LETTER}]))?(?<![\d.])(?P<v>\d+(?:\.\d+)+)(?![\d]|\.\d)"
    rf"(?:-(?P<suf>[{_LETTER}]+))?"
)


def _version(m: re.Match[str]) -> str:
    parts = m.group("v").split(".")
    if len(parts) == 2 and len(parts[1]) == 3 and len(parts[0]) <= 3 and m.group(0)[0] != "v":
        # 1.250: probably a thousands point
        return m.group(0).replace(".", "")
    words = " pont ".join(cardinal(int(p)) for p in parts)
    if m.group("suf"):
        last = words.split()[-1]
        words = words[: -len(last)] + attach(last, m.group("suf"), number_harmony(int(parts[-1])))
    start = m.start()
    before = m.string[start - 1] if start > 0 else " "
    return (" " if before.isalpha() else "") + words


_ORDINAL = re.compile(r"(?<![\d.,:/])(?P<n>\d{1,4})\.(?=[ \u00a0]+[a-záéíóöőúüű])")
_MINUS = re.compile(r"(?:(?<=[\s(])|^)[−-](?=\d)")
_PLUS = re.compile(r"(?:(?<=[\s(])|^)\+(?=\d)")
_DOMAIN = re.compile(
    r"\b(?P<d>[a-z0-9-]+(?:\.[a-z0-9-]+)*\.(?:com|hu|org|net|io|dev|ai|me|app|vip|eu|de|uk))\b"
)

_EMOJI = re.compile(
    "[\U0001f000-\U0001faff\U00002600-\U000027bf\U00002b00-\U00002bff\U0001f1e6-\U0001f1ff"
    "️‍-←-⇿⌀-⏿■-◿]"
)
_REPLACE = [("→", " – "), ("⇒", " – "), ("←", " – "), ("•", ", "), ("—", " – "),
            ("&", " és ")]  # fmt: skip


# groups of three digits: always after a no-break or thin space, after a plain one only
# before a unit (12 000 Ft; but "86 120" stays two numbers)
_THOUSANDS = re.compile(
    rf"(?<![\d.,])\d{{1,3}}(?:(?:[\u00a0\u202f\u2009]\d{{3}})+(?!\d)"
    rf"|(?: \d{{3}})+(?=[ \u00a0]?(?:(?:{_UNIT_ALT})(?![{_LETTER}])|forint)))"
)


def _cased(word: str) -> Callable[[re.Match[str]], str]:
    def sub(m: re.Match[str]) -> str:
        return word.capitalize() if m.group(0)[0].isupper() else word

    return sub


def inline(text: str, say: Sequence[Rule] = ()) -> str:
    """One block's text (no Markdown left) as it is read."""
    text = html.unescape(text)
    text = _THOUSANDS.sub(lambda m: re.sub(r"\D", "", m.group(0)), text)  # 12 000 Ft
    text = text.replace("\u00a0", " ").replace("\u202f", " ").replace("\u2009", " ")
    for old, new in _REPLACE:
        text = text.replace(old, new)
    text = _EMOJI.sub("", text)
    if say:
        text, _ = apply_fixes(list(say), text)
    for rx, word in _ABBREVIATIONS_RE:
        text = rx.sub(_cased(word), text)
    text = _dates(text)
    for rx, words in _BEFORE_NUMBER:
        text = rx.sub(words, text)
    text = _RANGE.sub(_range, text)
    text = _MINUS.sub("mínusz ", text)
    text = _PLUS.sub("plusz ", text)
    text = _CURRENCY_BEFORE.sub(_currency_before, text)
    text = _UNIT_RE.sub(_units, text)
    text = _MULTIPLIER.sub(_multiplier, text)
    text = _DECIMAL.sub(_decimal, text)
    text = _DOTTED_TIME.sub(lambda m: f"{m.group('h')}:{m.group('m')}", text)
    text = _VERSION.sub(_version, text)
    text = _ORDINAL.sub(lambda m: ordinal(int(m.group("n"))), text)
    text = _DOMAIN.sub(lambda m: m.group("d").replace(".", " pont "), text)
    text = re.sub(r"#(?=\d)", "", text)
    text = re.sub(rf"(?<=[{_LETTER}0-9])_(?=[{_LETTER}0-9])", " ", text)
    text = re.sub(r"[*_`|]", "", text)
    text = re.sub(r"\s+([,.;:!?])", r"\1", text)
    return " ".join(text.split())


# --- Markdown -------------------------------------------------------------------------

_FENCE = re.compile(r"^\s{0,3}(`{3,}|~{3,})")
_HEADING = re.compile(r"^\s{0,3}#{1,6}\s+(.*?)\s*#*\s*$")
_ITEM = re.compile(r"^\s*(?:[-*+•]|\d{1,3}[.)])\s+(.*)$")
_QUOTE = re.compile(r"^\s*>\s?")
_RULE = re.compile(r"^\s{0,3}([-*_])(?:\s*\1){2,}\s*$")
_TABLE_SEP = re.compile(r"^\s*\|?\s*:?-{2,}:?\s*(?:\|\s*:?-{2,}:?\s*)+\|?\s*$")
_TABLE_ROW = re.compile(r"^\s*\|.*\|\s*$")
_FOOTNOTE_DEF = re.compile(r"^\s*\[\^[^\]]+\]:")


def _inline_markdown(text: str) -> str:
    text = re.sub(r"<!--.*?-->", "", text)
    text = re.sub(r"<br\s*/?>", " ", text, flags=re.IGNORECASE)
    text = re.sub(r"</?[A-Za-z][^>]*>", "", text)
    text = re.sub(r"!\[[^\]]*\]\([^)]*\)", "", text)  # images
    text = re.sub(r"\[\^[^\]]+\]", "", text)  # footnote marks
    text = re.sub(r"\[([^\]]+)\]\([^)]*\)", r"\1", text)  # links: their text
    text = re.sub(r"\[([^\]]+)\]\[[^\]]*\]", r"\1", text)
    text = re.sub(r"<(?:https?|mailto):[^>]+>", LINK, text)
    text = re.sub(r"(?<!\w)https?://[^\s<>()]+[^\s<>().,;:!?'\"]", LINK, text)

    def code(m: re.Match[str]) -> str:
        inner = m.group(2).strip()
        return inner if len(inner) <= INLINE_CODE_MAX else LONG_CODE

    text = re.sub(r"(`+)(.+?)\1", code, text)
    text = re.sub(r"(\*\*|__)(?=\S)(.+?)(?<=\S)\1", r"\2", text)
    text = re.sub(r"(?<![\w*])\*(?=\S)(.+?)(?<=\S)\*(?![\w*])", r"\1", text)
    text = re.sub(r"(?<![\w_])_(?=\S)(.+?)(?<=\S)_(?![\w_])", r"\1", text)
    text = re.sub(r"~~(.+?)~~", "", text)  # struck out: not said
    return re.sub(r"\\([\\`*_{}\[\]()#+\-.!>|~])", r"\1", text)


def blocks(markdown: str) -> list[str]:
    """The answer's blocks in order, Markdown removed: paragraphs, headings and list items
    as text, a code block or a table as the sentence that says so."""
    lines = markdown.replace("\r\n", "\n").replace("\r", "\n").split("\n")
    out: list[str] = []
    para: list[str] = []

    def flush() -> None:
        if para:
            out.append(" ".join(para))
            para.clear()

    def placeholder(text: str) -> None:
        flush()
        if not out or out[-1] != text:
            out.append(text)

    i = 0
    while i < len(lines):
        line = lines[i]
        fence = _FENCE.match(line)
        if fence:
            mark = fence.group(1)
            i += 1
            while i < len(lines) and not lines[i].strip().startswith(mark[0] * len(mark)):
                i += 1
            i += 1
            placeholder(CODE)
            continue
        nxt = lines[i + 1] if i + 1 < len(lines) else ""
        if ((_TABLE_ROW.match(line) or "|" in line) and _TABLE_SEP.match(nxt)) or (
            _TABLE_ROW.match(line) and _TABLE_ROW.match(nxt)
        ):
            while i < len(lines) and (_TABLE_ROW.match(lines[i]) or "|" in lines[i]):
                i += 1
            placeholder(TABLE)
            continue
        i += 1
        if not line.strip() or _RULE.match(line) or _FOOTNOTE_DEF.match(line):
            flush()
            continue
        line = _QUOTE.sub("", line)
        heading = _HEADING.match(line)
        item = _ITEM.match(line)
        if heading:
            flush()
            out.append(_inline_markdown(heading.group(1)))
        elif item:
            flush()
            out.append(_inline_markdown(item.group(1)))
        else:
            para.append(_inline_markdown(line.strip()))
    flush()
    return [b for b in (" ".join(x.split()) for x in out) if b]


def _closed(sentence: str) -> str:
    """A block ends a sentence: a colon becomes a full stop, a missing one is added."""
    s = sentence.rstrip()
    if s.endswith(":"):
        return s[:-1].rstrip() + "."
    if s and s[-1] not in ".!?…\"'”)":
        return s + "."
    return s


_SENTENCE_END = re.compile(r"(?:(?<=[.!?…])|(?<=[.!?…][\"'”)]))\s+(?=\S)")


def sentences(text: str) -> list[str]:
    return [s.strip() for s in _SENTENCE_END.split(text) if s.strip()]


def _pack(pieces: list[str], limit: int) -> list[str]:
    out: list[str] = []
    for piece in pieces:
        if out and len(out[-1]) + 1 + len(piece) <= limit:
            out[-1] += " " + piece
        else:
            out.append(piece)
    return out


def _split_long(sentence: str, limit: int) -> list[str]:
    """A sentence longer than `limit`: cut after `;`, then `,`, then before ` – `, then at
    spaces; a word longer than the voice's limit is cut in pieces."""
    if len(sentence) <= limit:
        return [sentence]
    for sep, keep in (("; ", ";"), (", ", ","), (" – ", " –")):
        parts = sentence.split(sep)
        if len(parts) > 1:
            pieces = [p + keep for p in parts[:-1]] + [parts[-1]]
            return [x for chunk in _pack(pieces, limit) for x in _split_long(chunk, limit)]
    chunks = _pack(sentence.split(" "), limit)
    return [c[i : i + MAX_SEGMENT] for c in chunks for i in range(0, len(c), MAX_SEGMENT)]


def prepare(
    markdown: str,
    *,
    say: Sequence[Rule] = (),
    read_max: int = READ_MAX,
    segment_chars: int = SEGMENT_CHARS,
) -> Plan:
    """The answer as the voice reads it: segments in order, and whether it was cut."""
    said: list[str] = []
    for block in blocks(markdown):
        spoken = block if block in (CODE, TABLE) else inline(block, say)
        if spoken:
            said.extend(sentences(_closed(spoken)))
    segments: list[str] = []
    total, cut = 0, False
    for piece in (p for sentence in said for p in _split_long(sentence, segment_chars)):
        if total + len(piece) > read_max and segments:
            cut = True
            break
        total += len(piece) + 1
        if len(segments) > 1 and len(segments[-1]) + 1 + len(piece) <= segment_chars:
            segments[-1] += " " + piece  # the first segment stays one sentence
        else:
            segments.append(piece)
    if cut:
        segments.append(REST)
    return Plan(segments=segments, cut=cut)
