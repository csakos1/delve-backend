"""The text the voice reads (V3c): Hungarian numbers, units, dates, Markdown, segments.

The sentences of the listening trials of 2026-12-03 come first: what the voice read wrong
(`86 cm`, `15 km/h`, `7 °C`, `80%`, `2,5`, `3.`) must come out written as it read them
right, and what it read right (`86`, `8-kor`, `10:30-ra`, `1250`) must stay as it is.
"""

from __future__ import annotations

import pytest

from delve.speech_text import (
    CODE,
    LINK,
    LONG_CODE,
    MAX_SEGMENT,
    REST,
    TABLE,
    attach,
    blocks,
    cardinal,
    day_form,
    decimal,
    harmony,
    inline,
    ordinal,
    prepare,
    sentences,
)
from delve.stt import parse_fixes

# --- the trials ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("written", "said"),
    [
        # the pronunciation trial (kiejt.sh 12 and 13): the abbreviations, written out
        (
            "A szél 15 km/h, a hőmérséklet 7 °C, a páratartalom 80%, a vízállás 86 cm.",
            "A szél 15 kilométer per óra, a hőmérséklet 7 fok, a páratartalom 80 százalék, "
            "a vízállás 86 centiméter.",
        ),
        # the digit trial: what was right stays digits
        (
            "A vízállás most 86 centiméter, tegnap 83 volt.",
            "A vízállás most 86 centiméter, tegnap 83 volt.",
        ),
        (
            "Holnap 8-kor indulunk, és 10:30-ra érünk a kikötőbe.",
            "Holnap 8-kor indulunk, és 10:30-ra érünk a kikötőbe.",
        ),
        # ... the decimal and the ordinal did not
        (
            "A modell 2,5 gigabájtot foglal, és 1250 tokent generált.",
            "A modell kettő egész öt tized gigabájtot foglal, és 1250 tokent generált.",
        ),
        ("A 3. kártyán 12 gigabájt memória van.", "A harmadik kártyán 12 gigabájt memória van."),
    ],
)
def test_the_trials(written: str, said: str) -> None:
    assert inline(written) == said


# --- numbers ----------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("n", "words", "nth"),
    [
        (0, "nulla", "nulladik"),
        (1, "egy", "első"),
        (2, "kettő", "második"),
        (3, "három", "harmadik"),
        (10, "tíz", "tizedik"),
        (12, "tizenkettő", "tizenkettedik"),
        (20, "húsz", "huszadik"),
        (21, "huszonegy", "huszonegyedik"),
        (30, "harminc", "harmincadik"),
        (99, "kilencvenkilenc", "kilencvenkilencedik"),
        (100, "száz", "századik"),
        (101, "százegy", "százegyedik"),
        (222, "kétszázhuszonkettő", "kétszázhuszonkettedik"),
        (1000, "ezer", "ezredik"),
        (1250, "ezerkétszázötven", "ezerkétszázötvenedik"),
        (2000, "kétezer", "kétezredik"),
        (2026, "kétezer-huszonhat", "kétezer-huszonhatodik"),
        (22000, "huszonkétezer", "huszonkétezredik"),
        (1_000_000, "egymillió", "egymilliomodik"),
        (1_250_000, "egymillió-kétszázötvenezer", "egymillió-kétszázötvenezredik"),
    ],
)
def test_cardinal_and_ordinal(n: int, words: str, nth: str) -> None:
    assert cardinal(n) == words
    assert ordinal(n) == nth


def test_decimals() -> None:
    assert decimal("2", "5") == "kettő egész öt tized"
    assert decimal("0", "05") == "nulla egész öt század"
    assert decimal("1", "125") == "egy egész százhuszonöt ezred"
    assert decimal("3", "14159") == "három egész egy négy egy öt kilenc"


def test_harmony() -> None:
    for word, cls in (("három", "back"), ("öt", "rounded"), ("tíz", "front"),
                      ("harminc", "back"), ("ötven", "front"), ("százalék", "back"),
                      ("kettő", "rounded"), ("millió", "back"), ("ezer", "front")):  # fmt: skip
        assert harmony(word) == cls, word


@pytest.mark.parametrize(
    ("word", "suffix", "out"),
    [
        ("gigabájt", "ot", "gigabájtot"),
        ("kilométer", "re", "kilométerre"),
        ("centiméter", "es", "centiméteres"),
        ("százalék", "kal", "százalékkal"),
        ("gigabájt", "tal", "gigabájttal"),
        ("milliszekundum", "mal", "milliszekundummal"),
        ("óra", "val", "órával"),
        ("óra", "kor", "órakor"),
        ("óra", "t", "órát"),
        ("watt", "tal", "wattal"),
        ("forint", "os", "forintos"),
        ("nyolc", "as", "nyolcas"),
        ("hat", "os", "hatos"),
    ],
)
def test_attach(word: str, suffix: str, out: str) -> None:
    assert attach(word, suffix) == out


def test_attach_follows_the_word_when_the_suffix_was_written_for_another_reading() -> None:
    # a unit's class is given (compounds fool the vowel rule); without one the writer wins
    assert attach("milliszekundum", "et", "back") == "milliszekundumot"
    assert attach("kilométer", "ra", "front") == "kilométerre"
    assert attach("másodperc", "mal", "front") == "másodperccel"
    assert attach("másodperc", "mal") == "másodperccal"


def test_day_forms() -> None:
    assert [day_form(d) for d in (1, 2, 3, 5, 10, 20, 21, 30, 31)] == [
        "elseje", "másodika", "harmadika", "ötödike", "tizedike", "huszadika",
        "huszonegyedike", "harmincadika", "harmincegyedike",
    ]  # fmt: skip
    assert day_form(1, "jén") == "elsején"
    assert day_form(3, "án") == "harmadikán"
    assert day_form(5, "én") == "ötödikén"
    assert day_form(3, "áig") == day_form(3, "ig") == "harmadikáig"
    assert day_form(3, "ától") == "harmadikától"
    assert day_form(5, "étől") == "ötödikétől"
    assert day_form(24, "i") == "huszonnegyedikei"
    assert day_form(1, "jei") == "elsejei"


# --- the inline rules --------------------------------------------------------------------


@pytest.mark.parametrize(
    ("written", "said"),
    [
        # units with suffixes (N803)
        ("A modell 5 GB-ot foglal.", "A modell 5 gigabájtot foglal."),
        ("10 km-re van, 86 cm-es.", "10 kilométerre van, 86 centiméteres."),
        ("80%-os, 80%-a, 100%-kal.", "80 százalékos, 80 százaléka, 100 százalékkal."),
        ("3 ms-mal gyorsabb, 8 h-kor.", "3 milliszekundummal gyorsabb, 8 órakor."),
        ("A 3060-on 11,2 GB foglalt.", "A 3060-on tizenegy egész kettő tized gigabájt foglalt."),
        ("~50 tok/s, 1,7 GB.", "körülbelül 50 token per másodperc, egy egész hét tized gigabájt."),
        ("7°C és -5 °C, +3 °C.", "7 fok és mínusz 5 fok, plusz 3 fok."),
        ("4,6 GB RAM, 1424 MiB VRAM.", "négy egész hat tized gigabájt RAM, 1424 mebibájt VRAM."),
        (
            "120 Hz, 2,4 GHz, 220 W, 12 V.",
            "120 hertz, kettő egész négy tized gigahertz, 220 watt, 12 volt.",
        ),
        # a decimal point before a unit is a decimal; a thousands point in a price
        ("A 2.5 GB-os modell.", "A kettő egész öt tized gigabájtos modell."),
        (
            "Az ára 1.250 Ft, 12 000 Ft vagy $5, 5 €.",
            "Az ára 1250 forint, 12000 forint vagy 5 dollár, 5 euró.",
        ),
        ("A 3 100 forintos jegy.", "A 3100 forintos jegy."),
        ("86 120 és 3 db.", "86 120 és 3 darab."),
        # no unit where it is not one
        ("A Qwen3.8-27B és a 27B modell.", "A Qwen három pont nyolc-27B és a 27B modell."),
        ("Q8_0, 4070S, 1080p, 3D, 5G.", "Q8 0, 4070S, 1080p, 3D, 5G."),
        # versions and dotted numbers
        (
            "A v0.2.1 a 127.0.0.1 címen.",
            "A nulla pont kettő pont egy a százhuszonhét pont nulla pont nulla pont egy címen.",
        ),
        (
            "A llama.cpp 3.6-os, a 3.8-as és az 1.5-ös.",
            "A llama.cpp három pont hatos, a három pont nyolcas és az egy pont ötös.",
        ),
        ("10.30-kor indulunk.", "10:30-kor indulunk."),
        # ordinals and dates (N803)
        (
            "A 20. században és a 2026. évi tervben.",
            "A huszadik században és a kétezer-huszonhatodik évi tervben.",
        ),
        ("December 3-án, dec. 5. után.", "December harmadikán, december ötödike után."),
        (
            "Március 15-én, május 1-jén, október 23-ig, december 31-i.",
            "Március tizenötödikén, május elsején, október huszonharmadikáig, december "
            "harmincegyedikei.",
        ),
        (
            "Határidő: 2026. 12. 03. Utána pihenünk.",
            "Határidő: 2026 december harmadika. Utána pihenünk.",
        ),
        (
            "A 2026-12-24-i ünnep, 2026.12.03-án.",
            "A 2026 december huszonnegyedikei ünnep, 2026 december harmadikán.",
        ),
        ("2026. december 3-án.", "2026 december harmadikán."),
        ("Ma 3-án van.", "Ma harmadikán van."),
        ("Ez 86. A következő.", "Ez 86. A következő."),
        # ranges, multipliers, symbols, abbreviations
        ("5–10 GB kell, 2025-2026 között.", "5-től 10 gigabájtig kell, 2025 és 2026 között."),
        ("3-5 perc, 10–20 ezer.", "3-tól 5-ig perc, 10-től 20-ig ezer."),
        ("06-30-123-4567", "06-30-123-4567"),
        ("Ez 10x gyorsabb, 3× annyi, 5x.", "Ez 10-szer gyorsabb, 3-szor annyi, 5-ször."),
        (
            "≥ 1,5 GB, ≤ 3, > 2, < 4, ± 1",
            "legalább egy egész öt tized gigabájt, legfeljebb 3, több mint 2, kevesebb mint 4, "
            "plusz-mínusz 1",
        ),
        ("Kb. 3, pl. ez, stb.", "Körülbelül 3, például ez, és a többi"),
        (
            "Lásd: akoshome.synology.me és csaba.vip.",
            "Lásd: akoshome pont synology pont me és csaba pont vip.",
        ),
        ("A #83-as átadó.", "A 83-as átadó."),
        # symbols and emoji
        ("Kész ✅ → a swap üres 🎉", "Kész – a swap üres"),
        ("AT&amp;T és kv_cache_type.", "AT és T és kv cache type."),
    ],
)
def test_inline(written: str, said: str) -> None:
    assert inline(written) == said


def test_the_operators_corrections_come_first() -> None:
    # on the text as written, before the rules here: a word the voice says wrong, and one
    # of the abbreviations read otherwise
    rules, problems = parse_fixes(r"\bDelve\b => Delv" "\n" r"\bkb\. => kilobájt" "\n")
    assert problems == []
    assert inline("A Delve kb. 2,5 GB-ot foglal.", rules) == (
        "A Delv kilobájt kettő egész öt tized gigabájtot foglal."
    )
    assert inline("A Delve szerint kb. 3.", []) == "A Delve szerint körülbelül 3."


# --- Markdown -----------------------------------------------------------------------------

ANSWER = """## Állapot

A **llama-server** fut, az aktív modell az *Ornith 1.5* (~50 tok/s). A 4070S-en 4,9 GB szabad.

- GPU0: 7,4 GB foglalt, 62 °C
- GPU1: 11,2 GB foglalt
1. A swap üres ✅

| GPU | VRAM | Hőfok |
|---|---|---|
| 4070S | 7,4 GB | 62 °C |

Újraindításhoz:

```bash
systemctl --user restart llama-server
```

~~~
még egy
~~~

Részletek: [a dokumentáció](https://github.com/ggml-org/llama.cpp) és https://example.com/x
alatt.
![kép](a.png) A `nvidia-smi` szerint minden rendben,
a `{a much longer piece of inline code, far too long to read}` is.

> Idézet egy sorban.

---
Vége
"""


def test_blocks() -> None:
    assert blocks(ANSWER) == [
        "Állapot",
        "A llama-server fut, az aktív modell az Ornith 1.5 (~50 tok/s). A 4070S-en 4,9 GB szabad.",
        "GPU0: 7,4 GB foglalt, 62 °C",
        "GPU1: 11,2 GB foglalt",
        "A swap üres ✅",
        TABLE,
        "Újraindításhoz:",
        CODE,
        f"Részletek: a dokumentáció és {LINK} alatt. A nvidia-smi szerint minden rendben, a "
        f"{LONG_CODE} is.",
        "Idézet egy sorban.",
        "Vége",
    ]


def test_a_table_without_outer_pipes_and_two_rows_with_pipes() -> None:
    assert blocks("a | b\n--- | ---\n1 | 2\n\nszöveg") == [TABLE, "szöveg"]
    assert blocks("| a | b |\n| 1 | 2 |") == [TABLE]
    assert blocks("x | y nem tábla") == ["x | y nem tábla"]


def test_prepare_an_answer() -> None:
    plan = prepare(ANSWER)
    assert plan.cut is False
    assert plan.segments[0] == "Állapot."  # the first sentence alone: the voice starts early
    text = " ".join(plan.segments)
    assert "Ornith egy pont öt (körülbelül 50 token per másodperc)." in text
    assert "GPU0: hét egész négy tized gigabájt foglalt, 62 fok. GPU1:" in text
    assert "A swap üres. A táblázatot a képernyőn látod. Újraindításhoz. A kódot a" in text
    assert text.count(CODE) == 1  # two code blocks in a row: said once
    assert text.endswith("Idézet egy sorban. Vége.")
    assert all(len(s) <= 200 for s in plan.segments)
    for bad in ("**", "`", "|", "#", "](", "http", "✅", "~"):
        assert bad not in text, bad


def test_only_code() -> None:
    assert prepare("```\nls -la\n```").segments == [CODE]
    assert prepare("![kép](x.png)").segments == []


def test_long_answers_are_cut() -> None:
    sentence = "Ez egy mondat, amely elég hosszú ahhoz, hogy a darabolás látszódjon, és még tart."
    plan = prepare(" ".join([sentence] * 40))
    assert plan.cut and plan.segments[-1] == REST
    assert 1300 < sum(len(s) for s in plan.segments[:-1]) <= 1500 + 200
    assert prepare(" ".join([sentence] * 40), read_max=300).segments[-1] == REST
    assert not prepare(sentence).cut


def test_long_sentences_are_split() -> None:
    clause = "a gép tegnap este újraindult, mert frissítés jött"
    long = "; ".join([clause] * 6) + "."
    plan = prepare(long)
    assert all(len(s) <= 200 for s in plan.segments)
    assert plan.segments[0].endswith(";")
    no_breaks = "szó " * 150
    assert all(len(s) <= 200 for s in prepare(no_breaks).segments)
    word = "a" * 900
    pieces = prepare(word).segments
    assert all(len(s) <= MAX_SEGMENT for s in pieces) and "".join(pieces).startswith("a" * 800)


def test_sentences() -> None:
    assert sentences("Egy. Kettő! Három? Négy… Öt") == ["Egy.", "Kettő!", "Három?", "Négy…", "Öt"]
    assert sentences('„Idézet." Utána') == ['„Idézet."', "Utána"]
