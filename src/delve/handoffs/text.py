"""What a handoff is written from and checked against (AT1, no I/O here): the transcript of a
chat as the model reads it, the machine facts, the prompts, the parts of a long chat, and
the check after writing.

The transcript is one block per message: the user's text with its attachments' names, the
assistant's tool steps condensed to a line each (the tool, the command or path, the start
and end of its result) and its answer; reasoning is left out and secrets are masked. A chat
longer than `MAP_RATIO` of the model's window goes in parts of at most `PART_TOKENS`, filled
from the end - the final step reads the last part verbatim and the notes of the others; a
message longer than a part goes on in pieces split at line ends (decision 2749).

The check (AX9, 2748) is what a machine can see: identifiers in backticks that the chat does
not have, words in another script or English, a missing section, a code block without
`bash`, a starting message that copies the chat's first one.

A consolidated handoff (AT1b-2, decision 2730) replaces the one its chat started from or the
one written from it before: the model gets that as `<previous_handoff>`, an item it keeps
keeps its number, and what is closed goes under "10. Lezárt". No open item is lost (AX1): the
check looks for every `N…` of the previous one under 5 or 10, and one that is in neither is
put back under 5 as it stood (decision 2784).
"""

from __future__ import annotations

import difflib
import json
import re
from collections.abc import Iterable, Mapping, Sequence
from typing import Any

PROMPT_VERSION = "v2.3"
CHARS_PER_TOKEN = 2.4  # no tokenizer here: a careful ratio (Strata has none either)
MAP_RATIO = 0.55  # of the model's window: above it the chat goes in parts (2746)
PART_TOKENS = 30_000
PART_WINDOW_RATIO = 0.4
MAP_MAX_TOKENS = 2_500
WRITE_MAX_TOKENS = {"brief": 3_000, "detailed": 6_000, "thorough": 6_000}
DEPTHS = ("brief", "detailed", "thorough")
MODES = ("new", "consolidated")  # supplement: later, if ever (decision 2786)
MEMORY_CONTEXT_CHARS = 6_000
FIRST_USER_CHARS = 2_000
START_CHARS = 19_200  # ~8K tokens of a handoff in the block of the chat it starts (2790)

SECTIONS = (
    "1. Cél",
    "2. Állapot",
    "3. Döntések",
    "4. Elvetett / nem működött",
    "5. Nyitott kérdések és kockázatok",
    "6. Következő lépések",
    "7. Hivatkozások",
    "8. A felhasználó kérései erre a feladatra",
    "9. Indító üzenet",
)
CLOSED = "10. Lezárt"

HANDOFF_SYSTEM = """You write handoff documents. A handoff lets someone who has never seen this
conversation continue the work in a new chat without asking anything. The reader is
another AI model, or the user weeks later. They will NOT see this conversation, its tool
results or its attachments - only the project's memory and files, and this document.

Rules
1. Write only in {language}. Words in another language may appear only inside identifiers,
   code and verbatim quotes. Use the headings exactly as given below.
2. Keep identifiers verbatim: paths, file and function names, commands, versions, commit
   hashes, numbers, measured values, URLs, model and preset names, error messages. Copy
   them character by character from the conversation, never from memory. Never round,
   translate or paraphrase them.
3. Only what the conversation shows. If something was not verified, or the conversation
   ends before it is known, write "(nem ellenőrzött)" or "(ismeretlen)". What the
   conversation does not say but you conclude from it gets "(következtetés)". Never invent
   results, commits, file contents or decisions.
4. Separate who decided: "döntés (felhasználó)" for what the user chose, asked for or
   confirmed - also when its result still waits for an approval (that state is a separate
   fact); "javaslat (asszisztens)" for what the assistant only proposed and the user did
   not confirm. Silence is not confirmation. When the assistant asked something and the
   user did not answer, the question is open (section 5). Never attribute the assistant's
   words, questions or proposals to the user. Example: the user says "jegyezd fel, hogy a
   próba sikeres volt" - recording it is "döntés (felhasználó)", even while the note waits
   for the user's approval in the app. What the assistant looked up, read or reported is
   not a decision of anybody: it is state (section 2).
5. Latest state wins: when something changed during the conversation, give the final
   state; mention the earlier one only where knowing it prevents a mistake.
6. Keep negative knowledge: what was tried and did not work, and why; rejected options
   with the reason. This saves the next chat from repeating them.
7. Dense: no greetings, no narration of how the conversation went, lists over prose, no
   repetition across sections, nothing the next step does not need. Never describe or
   evaluate content the user pasted (code, logs, configuration: its size, quality or
   purpose) beyond what the conversation said about it.
8. Never copy secrets (passwords, tokens, keys, codes) - not even old, revoked or
   invalid ones; write "[titok kihagyva]".
9. Commands go in ```bash blocks, one command per block, exactly as they were run or
   should be run.
10. Length: as long as needed to continue without the conversation, no longer
    ({length_hint}).
11. Output only the handoff, starting with the line "## 1. Cél" - nothing before it, no
    analysis, no closing remarks.{project_rule}

{mode_rules}

Sections
## 1. Cél
The task, and what "done" means.
## 2. Állapot
What is done, what is in progress, what has not started - concretely (file, commit,
version, measured value).
## 3. Döntések
Numbered; only choices and instructions - never facts or findings (those are section 2);
who decided (the user, or only a proposal), one line of reason each.
## 4. Elvetett / nem működött
What was tried and why it did not work; rejected options with the reason.
## 5. Nyitott kérdések és kockázatok
Numbered; unanswered questions of either side, unconfirmed proposals, risks.
## 6. Következő lépések
In order; the first one can be done right away; who does it, where the user said so.
## 7. Hivatkozások
Every path, file, service, commit hash, version, URL and identifier the conversation used
that the next chat may need - verbatim.
## 8. A felhasználó kérései erre a feladatra
Only what the user explicitly asked for or stated about style, constraints and standing
requests - nothing inferred; "—" if none.
## 9. Indító üzenet
2-5 sentences the user sends as the first message of the new chat, in the first person
as the user ("megnéztem", "kérlek, nézd meg") - never "a felhasználó" -, written in the user's
voice to the new assistant: where the work stands, what comes next, what to do or ask
first. Never address the user, never repeat the conversation's first message.{extra_sections}
Write "—" under a section that has nothing. Number the decisions {decisions} and the open
items {open_items}."""

CLOSED_SECTION = """
## 10. Lezárt
The previous handoff's open items and next steps that are closed now: the number where it
had one, what it was, and why it is closed (done, answered, dropped) - one line each."""

PROJECT_RULE = """
12. <project> is the project's memory, which the reader also sees: refer to an entry by its
    number (#12) instead of repeating it, unless the conversation changed it."""

MODE_RULES = {
    "new": "Write one self-contained handoff.",
    "consolidated": """<previous_handoff> is the handoff this conversation went on from. Write ONE
updated, self-contained handoff that replaces it - the reader will not see the previous one:
- keep what is still true, update what the conversation changed, drop what is done or
  obsolete; what the previous handoff says and the conversation does not touch is still true;
- an item you keep keeps its number (a decision's "12.", an open item's "N7"); only new
  items get new numbers;
- every open item (section 5) and every next step (section 6) of the previous handoff ends
  up either still open here, or under "## 10. Lezárt" with one line saying why it is
  closed. Never drop one silently; an open item the conversation did not touch stays open.""",
}

LENGTH = {
    "brief": "typically 200-500 words",
    "detailed": "typically 400-1500 words; a long technical conversation may need more",
    "thorough": "typically 400-1500 words; a long technical conversation may need more",
}

MAP_PROMPT = """Below is part {i} of {n} of a long conversation. Extract notes for a later handoff:
facts established, decisions (who decided - the user, or only proposed by the assistant),
state changes (what was done, with identifiers copied character by character), failed
attempts and why, questions left unanswered, the user's requests and constraints. Bullet
points, only in {language}, no narration. Keep every identifier that appears - paths,
services, commit hashes, versions, ids - character by character, even when it seems
minor. Never copy secrets (passwords, tokens, keys - not even old or invalid ones); write
"[titok kihagyva]". A message marked "rész i/n" goes on in the next part; a block marked
"project update" is what the project told the assistant before that answer. If a later
part may change something, still note it - the final step keeps the latest."""

FIX_PROMPT = """An automatic check found the problems listed in <problems> in the handoff below.
Fix exactly these problems and change nothing else:
- an identifier that does not occur in the conversation: use the exact identifier the
  conversation has (the closest one is given where found), or remove it if the conversation
  has no such thing;
- a word in another language: write it in {language};
- a missing section: add it, with "—" if it has nothing;
- a starting message (section 9) that repeats the conversation's first message: rewrite it so
  it continues from the current state;
- an open item of the previous handoff that is missing: put it back under section 5 with its
  number as it stood, or - only if the conversation closed it - under "## 10. Lezárt" with
  one line saying why.
Keep every other line word for word. Output only the corrected handoff, starting with the
line "## 1. Cél"."""

THINK = re.compile(r"<think>.*?</think>", re.S)

# --- masking ---------------------------------------------------------------------------------

BEARER = re.compile(r"(?i)\bbearer\s+[A-Za-z0-9._~+/=-]{16,}")
# a key whose name holds a secret word, then = or :, then the value - the name stays, so the
# handoff can still say which setting it was: INFLUX_TOKEN_ADMIN=[titok kihagyva] (N1187)
SECRET_KV = re.compile(
    r"(?i)\b([A-Za-z0-9_.-]*(?:api[_-]?key|token|secret|passw(?:or)?d|passwd|pwd|"
    r"private[_-]?key|access[_-]?key|credential|jelsz[óo])[A-Za-z0-9_.-]*)"
    r"(\s*[=:]\s*)(['\"]?)([^\s'\"]{6,})\3"
)
URL_CRED = re.compile(r"(?i)\b([a-z][a-z0-9+.-]*://[^\s:/@]+):([^\s@/]{3,})@")
HIDDEN = "[titok kihagyva]"


def _kv(m: re.Match[str]) -> str:
    value = m.group(4)
    if value.isdigit() or value.startswith("[titok"):  # max_tokens=250000 is not a secret
        return m.group(0)
    return f"{m.group(1)}{m.group(2)}{HIDDEN}"


# a random-looking run of letters and digits (16+, at least two upper, two lower and two
# digits) is taken for a key wherever it stands - a token pasted in prose, an old one the
# chat calls invalid (AT1-0: the models copied those); hex hashes and uuids are lowercase
RANDOM_RUN = re.compile(r"(?<![A-Za-z0-9_])[A-Za-z0-9]{16,}(?![A-Za-z0-9_])")


def _looks_random(run: str) -> bool:
    upper = sum(c.isupper() for c in run)
    lower = sum(c.islower() for c in run)
    digits = sum(c.isdigit() for c in run)
    return upper >= 2 and lower >= 2 and digits >= 2


def _random(m: re.Match[str]) -> str:
    return HIDDEN if _looks_random(m.group(0)) else m.group(0)


def mask(text: str | None) -> str:
    out = BEARER.sub(f"Bearer {HIDDEN}", text or "")
    out = URL_CRED.sub(rf"\1:{HIDDEN}@", out)
    out = SECRET_KV.sub(_kv, out)
    return RANDOM_RUN.sub(_random, out)


def redact(text: str) -> tuple[str, int]:
    """The written handoff once more through the mask (a secret the model rebuilt or a
    note carried); how many were hidden."""
    out = mask(text)
    return out, out.count(HIDDEN) - text.count(HIDDEN)


def clip(text: str | None, head: int, tail: int) -> str:
    text = text or ""
    if len(text) <= head + tail + 40:
        return text
    return text[:head] + f"\n… [{len(text) - head - tail} karakter kihagyva] …\n" + text[-tail:]


# --- the transcript --------------------------------------------------------------------------


def _when(value: str | None) -> str:
    return (value or "")[:16].replace("T", " ")


def step_line(t: dict[str, Any]) -> str:
    tool = t.get("tool") or "?"
    prev = mask((t.get("preview") or "").strip().replace("\n", " ⏎ "))
    raw = t.get("result_raw")
    if raw is None and t.get("result") is not None:
        raw = json.dumps(t["result"], ensure_ascii=False)
    res = mask(clip((raw or "").strip(), 500, 300))
    appr = t.get("approval") or {}
    a = f" · approval: {appr.get('status')}/{appr.get('choice')}" if appr else ""
    line = f"  ↳ tool {tool} [{t.get('status')}{a}]: {clip(prev, 400, 100)}"
    if res:
        line += "\n    result: " + res.replace("\n", "\n    ")
    return line


def attachment_names(m: dict[str, Any]) -> list[str]:
    return [f.get("name") or f.get("filename") or "?" for f in (m.get("attachments") or [])]


def build_transcript(
    msgs: Sequence[dict[str, Any]], deltas: dict[str, str] | None = None
) -> list[str]:
    """One block per message (`messages_with_steps` shapes): no reasoning, steps condensed.
    `deltas`: run id -> the project's changes sent before that run's input (N1191), as a
    block before its answer."""
    blocks = []
    for m in msgs:
        role = m.get("role")
        when = _when(m.get("created_at"))
        text = mask(m.get("content"))
        delta = (deltas or {}).get(m.get("run_id") or "") if role == "assistant" else None
        if delta:
            blocks.append(f"### [project update · {when}]\n{mask(delta)}")
        if role == "user":
            block = f"### [user · {when}]\n{text}"
            files = attachment_names(m)
            if files:
                block += "\n(attachments: " + ", ".join(files) + ")"
        elif role == "assistant":
            st = m.get("status")
            steps = [step_line(t) for t in (m.get("tool_steps") or [])]
            block = f"### [assistant · {when}" + (f" · {st}" if st and st != "final" else "") + "]"
            if steps:
                block += "\n" + "\n".join(steps)
            if text:
                block += "\n" + text
        else:
            if not text:
                continue
            block = f"### [{role} · {when}]\n{text}"
        blocks.append(block)
    return blocks


def first_user_text(msgs: Sequence[dict[str, Any]]) -> str:
    for m in msgs:
        if m.get("role") == "user" and (m.get("content") or "").strip():
            return mask(m["content"])[:FIRST_USER_CHARS]
    return ""


WRITE_TOOLS = re.compile(r"write|patch|edit|replace")
SHELL_TOOLS = ("terminal", "shell", "bash", "process")


def build_facts(
    conv: dict[str, Any],
    msgs: Sequence[dict[str, Any]],
    runs: Sequence[dict[str, Any]],
    project: str | None,
) -> str:
    """The machine facts (5.5): written from the database, not by the model; the model gets
    them as `<facts>` and the document ends with them."""
    models: dict[str, int] = {}
    for r in runs:
        label = r.get("preset") or r.get("model")
        if label:
            models[label] = models.get(label, 0) + 1
    steps = [t for m in msgs for t in (m.get("tool_steps") or [])]
    by_tool: dict[str, int] = {}
    for t in steps:
        name = t.get("tool") or "?"
        by_tool[name] = by_tool.get(name, 0) + 1
    writes = [mask((t.get("preview") or "").strip())[:160] for t in steps
              if WRITE_TOOLS.search(t.get("tool") or "")]  # fmt: skip
    cmds = [mask((t.get("preview") or "").strip().replace("\n", " ⏎ "))[:200] for t in steps
            if (t.get("tool") or "") in SHELL_TOOLS]  # fmt: skip
    appr = [t.get("approval") for t in steps if t.get("approval")]
    files = [n for m in msgs for n in attachment_names(m)]
    tokens_in = sum(int(((r.get("usage") or {}).get("input_tokens")) or 0) for r in runs)
    tokens_out = sum(int(((r.get("usage") or {}).get("output_tokens")) or 0) for r in runs)
    lines = [
        f"- chat: {conv.get('title') or '(untitled)'} · id {conv.get('id')}"
        + (f" · project {project}" if project else ""),
        f"- first message: {msgs[0].get('created_at') if msgs else '-'} · last: "
        f"{msgs[-1].get('created_at') if msgs else '-'}",
        f"- messages: {sum(1 for m in msgs if m.get('role') == 'user')} user, "
        f"{sum(1 for m in msgs if m.get('role') == 'assistant')} assistant · runs: {len(runs)}",
        f"- tokens: in {tokens_in}, out {tokens_out}",
        "- models (runs): " + (", ".join(f"{k} ×{v}" for k, v in models.items()) or "-"),
        "- tool steps: " + (", ".join(f"{k} ×{v}" for k, v in sorted(by_tool.items())) or "-"),
        "- attachments: " + (", ".join(files) or "-"),
        f"- approvals: {len(appr)}"
        + (" (" + ", ".join(f"{x.get('status')}/{x.get('choice')}" for x in appr[:20]) + ")"
           if appr else ""),
    ]  # fmt: skip
    if writes:
        lines.append("- files written or edited by the agent:")
        lines += [f"  - {w}" for w in writes[:40]]
    if cmds:
        lines.append(f"- commands run ({len(cmds)}; the last 40):")
        lines += [f"  - `{c}`" for c in cmds[-40:]]
    return "\n".join(lines)


def tokens_of(text: str) -> int:
    return int(len(text) / CHARS_PER_TOKEN)


# --- parts -----------------------------------------------------------------------------------


def split_block(block: str, max_chars: int, edge_room: int = 0) -> list[str]:
    """A message longer than a part goes on in pieces split at line ends, filled from the
    end; `edge_room`: what is left of the part being filled, for the last piece."""
    if len(block) <= max_chars:
        return [block]
    head, _, body = block.partition("\n")
    room = max(1000, max_chars - len(head) - 40)
    edge = max(1000, edge_room - len(head) - 40) if edge_room else room
    lines: list[str] = []
    for ln in body.split("\n"):  # a single line longer than a part is cut into pieces
        while len(ln) > room:
            lines.append(ln[:room])
            ln = ln[room:]
        lines.append(ln)
    pieces: list[list[str]] = []
    cur: list[str] = []
    size = 0
    for ln in reversed(lines):
        if cur and size + len(ln) + 1 > (edge if not pieces else room):
            pieces.append(cur)
            cur, size = [], 0
        cur.insert(0, ln)
        size += len(ln) + 1
    if cur:
        pieces.append(cur)
    pieces.reverse()
    n = len(pieces)
    label = head[:-1] if head.endswith("]") else head + " ["
    return [f"{label} · rész {i}/{n}]\n" + "\n".join(p) for i, p in enumerate(pieces, 1)]


def chunks_of(blocks: Sequence[str], max_chars: int) -> list[str]:
    """Parts of at most `max_chars`, filled from the end: the last part holds as many of
    the newest messages as fit."""
    out: list[list[str]] = []
    cur: list[str] = []
    size = 0
    for block in reversed(blocks):
        left = max_chars - size
        pieces = split_block(block, max_chars, left if cur and left > max_chars // 5 else 0)
        for b in reversed(pieces):
            if cur and size + len(b) + 2 > max_chars:
                out.append(cur)
                cur, size = [], 0
            cur.insert(0, b)
            size += len(b) + 2
    if cur:
        out.append(cur)
    return ["\n\n".join(c) for c in reversed(out)]


def part_chars(ctx: int) -> int:
    """How long a part may be for a model of `ctx` tokens."""
    return int(min(PART_TOKENS, int(PART_WINDOW_RATIO * ctx)) * CHARS_PER_TOKEN)


def needs_parts(transcript: str, ctx: int) -> bool:
    return tokens_of(transcript) > int(MAP_RATIO * ctx)


# --- prompts ---------------------------------------------------------------------------------


def numbering(
    decision_from: int | None, open_from: int | None, *, kept: bool = False
) -> tuple[str, str]:
    """How the prompt tells the numbers; `kept`: a consolidated handoff, whose kept items
    keep theirs."""
    d = f"from {decision_from}. on ({decision_from}., {decision_from + 1}., ...)" \
        if decision_from else "1., 2., ..."  # fmt: skip
    o = f"from N{open_from} on (N{open_from}, N{open_from + 1}, ...)" \
        if open_from else "N1, N2, ..."  # fmt: skip
    if kept:
        d, o = f"- the new ones {d}", f"- the new ones {o}"
    return d, o


def system_prompt(
    depth: str,
    language: str,
    *,
    mode: str = "new",
    decision_from: int | None = None,
    open_from: int | None = None,
    with_project: bool = False,
) -> str:
    kept = mode == "consolidated"
    d, o = numbering(decision_from, open_from, kept=kept)
    return HANDOFF_SYSTEM.format(
        language=language, length_hint=LENGTH[depth], mode_rules=MODE_RULES[mode],
        decisions=d, open_items=o, project_rule=PROJECT_RULE if with_project else "",
        extra_sections=CLOSED_SECTION if kept else "",
    )  # fmt: skip


def memory_context(name: str, entries: Sequence[tuple[int, str, str]]) -> str:
    """The project's accepted memory for the prompt: `#no kind: text`, newest first, up to
    `MEMORY_CONTEXT_CHARS`."""
    lines: list[str] = []
    size = 0
    for no, kind, text in entries:
        line = f"#{no} {kind}: {text}"
        if size + len(line) > MEMORY_CONTEXT_CHARS:
            lines.append(f"(+{len(entries) - len(lines)} more)")
            break
        lines.append(line)
        size += len(line) + 1
    body = "\n".join(lines) or "—"
    return f'<project name="{name}">\n{body}\n</project>\n\n'


def user_prompt(
    facts: str, source_tag: str, source: str, project: str = "", previous: str = ""
) -> str:
    if previous:
        project += f"<previous_handoff>\n{previous.strip()}\n</previous_handoff>\n\n"
    return (
        f"{project}<facts>\n{facts}\n</facts>\n\n<{source_tag}>\n{source}\n</{source_tag}>\n\n"
        "Write the handoff now."
    )


def map_prompt(i: int, n: int, language: str) -> str:
    return MAP_PROMPT.format(i=i, n=n, language=language)


def fix_prompt(language: str) -> str:
    return FIX_PROMPT.format(language=language)


def answer_text(answer: dict[str, Any]) -> tuple[str, str | None, dict[str, int]]:
    """(text without reasoning, finish_reason, token counts) of a chat completion."""
    choice = (answer.get("choices") or [{}])[0]
    msg = choice.get("message") or {}
    usage = answer.get("usage") or {}
    timings = answer.get("timings") or {}
    tokens = {
        "prompt_tokens": int(usage.get("prompt_tokens") or timings.get("prompt_n") or 0),
        "completion_tokens": int(usage.get("completion_tokens") or timings.get("predicted_n") or 0),
    }
    return THINK.sub("", msg.get("content") or "").strip(), choice.get("finish_reason"), tokens


# --- the check -------------------------------------------------------------------------------

FENCE = re.compile(r"```[^\n]*\n.*?```", re.S)
FENCE_OPEN = re.compile(r"^```([^\n`]*)$", re.M)
INLINE = re.compile(r"`([^`\n]{2,200})`")
QUOTED = re.compile(r"„[^”\n]*”|\"[^\"\n]*\"|“[^”\n]*”")
IDENT_HINT = re.compile(r"[/=_:.\\]|\d|^-|[a-z]-[a-z0-9]|[A-Z]{2,}_")
FOREIGN = re.compile(
    r"[\u0400-\u04ff\u3040-\u30ff\u3400-\u4dbf\u4e00-\u9fff\uac00-\ud7af\uff00-\uffef]+"
)
ENGLISH = re.compile(
    r"(?i)(?<![\w/.-])(the|and|said|with|which|were|was|would|should|from|that|this|there|"
    r"their|been|because|however|also|into|than)(?![\w/.-])"
)
SPLIT_TOK = re.compile(r"[\s`'\"()<>\[\]{};|]+")
# a pattern, not an identifier: `smooth_N`, `192.168.1.x`, `<prefix>_<szám>`, `step_###`
PLACEHOLDER = re.compile(r"[<>*#{}]|_N\b|\.x\b|(?<![A-Za-z0-9_])[NXY](?![A-Za-z0-9_])")
PATHLIKE = re.compile(r"^(?:~|\.{1,2})?/?[\w.@+-]+(?:/[\w.@+-]+)+/?$")
UNIT = re.compile(r"\s*(?:°C|°|%|ms|s|KB|MB|GB)$")
HEADING = re.compile(r"(?m)^#{1,3}\s*1\.")


def fold(text: str) -> str:
    return re.sub(r"\s+", " ", text or "").strip()


def cut_preamble(text: str) -> tuple[str, int]:
    """Text before the first "## 1." goes (an analysis nobody asked for)."""
    m = HEADING.search(text)
    if not m or m.start() == 0:
        return text, 0
    return text[m.start() :], m.start()


def section(text: str, no: int) -> str:
    m = re.search(rf"(?ms)^#{{1,3}}\s*{no}\.[^\n]*\n(.*?)(?=^#{{1,3}}\s*\d+\.|\Z)", text)
    return m.group(1).strip() if m else ""


def _source_tokens(source: str) -> list[str]:
    toks: set[str] = set()
    for t in SPLIT_TOK.split(source):
        t = t.strip(".:,")
        if 3 <= len(t) <= 120 and IDENT_HINT.search(t):
            toks.add(t)
            toks.update(p for p in re.split(r"[,;]", t) if len(p) >= 3)
    return sorted(toks)


def post_check(
    text: str, source: str, first_user: str = "", *, previous: str | None = None
) -> dict[str, Any]:
    """The machine check of a handoff against the (masked) chat it was written from.
    `previous`: the handoff a consolidated one replaces - its identifiers count as the
    chat's, section 10 is wanted, and every open item of it must be under 5 or 10
    (`open_lost`, with the item as it stood in `closest`)."""
    issues: list[dict[str, Any]] = []
    if previous:
        source = f"{source}\n\n{previous}"
    src = fold(source)
    src_lower = src.lower()
    prose = FENCE.sub(" ", text)
    seen: set[str] = set()
    tokens: list[str] | None = None
    for m in INLINE.finditer(prose):
        v = m.group(1).strip()
        if v in seen or len(v) < 3 or "titok kihagyva" in v or "…" in v or "..." in v:
            continue
        seen.add(v)
        if not IDENT_HINT.search(v) or PLACEHOLDER.search(v):
            continue
        cands = [
            c
            for c in {v, v.rstrip("/.,;:"), v.strip("'\""), v.replace("==", "-"), UNIT.sub("", v)}
            if len(c) >= 2
        ]
        if any(fold(c) in src for c in cands) or any(fold(c).lower() in src_lower for c in cands):
            continue
        if tokens is None:
            tokens = _source_tokens(source)
        if PATHLIKE.match(v):
            base = v.rstrip("/").rsplit("/", 1)[-1]
            if base and base in src:
                same = [t for t in tokens if t.rstrip("/").endswith("/" + base)]
                if not same:  # put together from a directory and a name the chat has
                    issues.append({"kind": "path_unverified", "value": v, "closest": None})
                    continue
                near = difflib.get_close_matches(v, same, n=1, cutoff=0.0)
                issues.append({"kind": "identifier", "value": v, "closest": near[0]})
                continue
        near = difflib.get_close_matches(v, tokens, n=1, cutoff=0.75)
        issues.append({"kind": "identifier", "value": v, "closest": near[0] if near else None})
    plain = QUOTED.sub(" ", INLINE.sub(" ", prose))
    for m in FOREIGN.finditer(plain):
        if m.group(0) not in source:
            issues.append({"kind": "foreign_script", "value": m.group(0)})
    words: dict[str, int] = {}
    for m in ENGLISH.finditer(plain):
        w = m.group(1).lower()
        words[w] = words.get(w, 0) + 1
    if words:
        issues.append({
            "kind": "english", "value": ", ".join(f"{k}×{n}" for k, n in sorted(words.items()))
        })  # fmt: skip
    for i, name in enumerate((*SECTIONS, CLOSED) if previous else SECTIONS, 1):
        if not re.search(rf"(?m)^#{{1,3}}\s*{i}\.", text):
            issues.append({"kind": "section_missing", "value": f"## {name}"})
    if previous:
        for no, item in open_lost(text, previous).items():
            issues.append({"kind": "open_lost", "value": f"N{no}", "closest": item[:300]})
    opening = [m.group(1).strip() for m in FENCE_OPEN.finditer(text)][0::2]
    bare = sum(1 for lang in opening if lang == "")
    if bare:
        issues.append({"kind": "fence_no_bash", "value": str(bare)})
    if first_user:
        start = " ".join(re.findall(r"\w+", section(text, 9).lower()))
        fu = re.findall(r"\w+", first_user.lower())
        shingles = {" ".join(fu[i : i + 6]) for i in range(max(0, len(fu) - 5))}
        hits = sum(1 for sh in shingles if sh and sh in start)
        if shingles and hits >= max(2, len(shingles) // 4):
            issues.append({"kind": "start_copies_first", "value": f"{hits}/{len(shingles)}"})
    kinds: dict[str, int] = {}
    for it in issues:
        kinds[it["kind"]] = kinds.get(it["kind"], 0) + 1
    return {"issues": issues, "kinds": kinds, "count": len(issues)}


def problems_text(check: dict[str, Any]) -> str:
    out = []
    for it in check["issues"]:
        kind, value = it["kind"], it["value"]
        if kind == "identifier":
            near = (f"; the closest in the conversation: `{it['closest']}`" if it.get("closest")
                    else "; the conversation has nothing close")  # fmt: skip
            out.append(f"- `{value}` does not occur in the conversation{near}")
        elif kind == "foreign_script":
            out.append(f"- words in another script: {value}")
        elif kind == "english":
            out.append(f"- English words outside code and quotes: {value}")
        elif kind == "section_missing":
            out.append(f"- missing section: {value}")
        elif kind == "start_copies_first":
            out.append("- section 9 repeats the conversation's first message")
        elif kind == "open_lost":
            out.append(
                f"- open item {value} of the previous handoff is missing; it stood as: "
                f"{it.get('closest') or value}"
            )
    return "\n".join(out)


SOFT = ("fence_no_bash", "path_unverified", "open_restored")


def fix_wanted(check: dict[str, Any]) -> bool:
    """Only what a fix round can mend: not a bare code fence, nor a path the chat makes up
    from a directory and a name (it may well be right - a warning in the preview), nor an
    open item that was put back already."""
    return any(it["kind"] not in SOFT for it in check["issues"])


def fix_kept(before: dict[str, Any], after: dict[str, Any], old: str, new: str) -> bool:
    """A fix round is kept only if it has fewer findings, every section and most of the
    text (decision 2772)."""
    return (
        after["count"] < before["count"]
        and "section_missing" not in after["kinds"]
        and len(new) > 0.6 * len(old)
    )


# --- numbers used (AX3) ----------------------------------------------------------------------

DECISION_NO = re.compile(r"(?m)^\s*(?:[-*]\s*)?\**(\d{1,6})\.\**\s")
OPEN_NO = re.compile(r"\bN(\d{1,6})\b")


def numbers_used(text: str) -> tuple[int | None, int | None]:
    """The highest decision number in section 3 and open-item number in sections 5 and 10."""
    ds = [int(x) for x in DECISION_NO.findall(section(text, 3))]
    os_ = [int(x) for x in OPEN_NO.findall(section(text, 5) + "\n" + section(text, 10))]
    return (max(ds) if ds else None), (max(os_) if os_ else None)


# --- nothing is lost (AX1) -------------------------------------------------------------------

OPEN_ITEM = re.compile(r"^\s*(?:[-*+]\s+|\d{1,3}[.)]\s+)?(?:\*\*|__)?N(\d{1,6})\b")
RESTORED = "*(az előző átadóból, gépi átvétel)*"


def open_items(text: str) -> dict[int, str]:
    """The open items of section 5 by number: an item is the line that starts with its
    `N…` and the lines under it up to the next item or an empty line."""
    items: dict[int, list[str]] = {}
    cur: int | None = None
    for line in section(text, 5).split("\n"):
        m = OPEN_ITEM.match(line)
        if m:
            cur = int(m.group(1))
            if cur in items:  # the same number twice: the first stands
                cur = None
            else:
                items[cur] = [line.strip()]
        elif not line.strip() or line.lstrip().startswith("#"):
            cur = None
        elif cur is not None:
            items[cur].append(line.rstrip())
    return {no: "\n".join(lines) for no, lines in items.items()}


def open_lost(text: str, previous: str) -> dict[int, str]:
    """The previous handoff's open items that are neither under 5 nor under 10 here."""
    here = {int(x) for x in OPEN_NO.findall(section(text, 5) + "\n" + section(text, 10))}
    return {no: item for no, item in open_items(previous).items() if no not in here}


def restore_open(text: str, previous: str) -> tuple[str, list[int]]:
    """The lost open items back at the end of section 5, as they stood, marked (decision
    2784); (the text, the numbers put back)."""
    lost = open_lost(text, previous)
    if not lost:
        return text, []
    added = "\n".join(
        (item if item.lstrip().startswith(("-", "*", "+")) else f"- {item}") + f" {RESTORED}"
        for _, item in sorted(lost.items())
    )
    head = re.search(r"(?m)^#{1,3}\s*5\.[^\n]*\n", text)
    if head is None:  # no section 5 at all: before the first later one, or at the end
        later = re.search(r"(?m)^#{1,3}\s*(?:[6-9]|\d{2,})\.", text)
        at = later.start() if later else len(text)
        before = text[:at].rstrip("\n")
        block = f"## {SECTIONS[4]}\n{added}\n"
        return (before + "\n" if before else "") + block + text[at:], sorted(lost)
    nxt = re.search(r"(?m)^#{1,3}\s*\d+\.", text[head.end() :])
    end = head.end() + nxt.start() if nxt else len(text)
    body = text[head.end() : end].strip("\n")
    body = added if body.strip() in ("", "—", "-", "–") else f"{body}\n{added}"
    return text[: head.end()] + body + "\n" + text[end:], sorted(lost)


def restored_check(check: dict[str, Any], restored: Sequence[int]) -> dict[str, Any]:
    """The check after `restore_open`: what was put back is told, not missing."""
    back = {f"N{no}" for no in restored}
    issues = [
        {**it, "kind": "open_restored"}
        if it["kind"] == "open_lost" and it["value"] in back else it
        for it in check.get("issues", [])
    ]  # fmt: skip
    kinds: dict[str, int] = {}
    for it in issues:
        kinds[it["kind"]] = kinds.get(it["kind"], 0) + 1
    return {"issues": issues, "kinds": kinds, "count": len(issues)}


# --- the handoff a chat starts from (2776, 2790) ---------------------------------------------


def start_block(text: str, *, title: str, written: str, where: str, top: bool = False) -> str:
    """A handoff as the chat that goes on from it reads it, in the pinned head of its runs'
    instructions: the model's text (no machine facts), at most `START_CHARS` cut at a line's
    end. `where`: where the whole document is; `top`: a chat without a project (its own
    block, not a part of the project's)."""
    body = text.strip()
    if len(body) > START_CHARS:
        cut = body.rfind("\n", 0, START_CHARS)
        body = body[: cut if cut > START_CHARS // 2 else START_CHARS].rstrip()
        body += f"\n(… cut here; the whole handoff: {where})"
    # its headings one level under the block's, so the block keeps its outline
    body = re.sub(r"(?m)^(#{1,5})(?=\s)", lambda m: m.group(1) + "##", body)
    head = "##" if top else "###"
    return (
        f'{head} Handoff this chat continues from (written {written} from the chat "{title}")\n'
        "A model wrote it from an earlier chat the user worked in; this chat goes on from "
        "where it ends. It is context - what to do now is in the user's messages.\n\n"
        f"{body}"
    )


def document(title: str, meta: str, text: str, facts: str, check: dict[str, Any]) -> str:
    """The stored handoff: the model's text, a line of the check's findings if any, and the
    machine facts as written here."""
    warn = ""
    if check.get("issues"):
        warn = "\n\n> **Gépi ellenőrzés:** " + "; ".join(
            f"{it['kind']}: {it['value']}" for it in check["issues"][:12]
        )
    return (
        f"# Átadó – {title}\n\n*{meta}*{warn}\n\n{text.strip()}\n\n---\n\n"
        f"## Melléklet: Gépi adatok\n\n{facts}\n"
    )


# --- what a handoff proposes for its project's memory (2767, AT1c) ----------------------------

PROPOSE_MAX = 24  # a handoff's proposals; what is over is told (`skipped`)
ITEM = re.compile(r"^\s*(?:[-*+]\s+|\d{1,4}[.)]\s+|(?=(?:\*\*|__)?N\d{1,6}\b))")
LIST_NO = re.compile(r"^\s*(?:[-*+]\s+|\d{1,4}[.)]\s+)")
BY_USER = re.compile(r"döntés\s*\(\s*felhasználó\s*\)", re.IGNORECASE)
BY_USER_LABEL = re.compile(
    r"\s*[-–—:(]?\s*\**döntés\s*\(\s*felhasználó\s*\)\**\s*[),:–—-]?\s*", re.IGNORECASE
)
NOTHING = ("", "—", "-", "–")
USER_TEMPLATE = (
    "{project}{previous}<facts>\n{facts}\n</facts>\n\n<{tag}>\n{source}\n</{tag}>\n\n"
    "Write the handoff now."
)


def items_of(body: str) -> list[str]:
    """The list items of a section's body: an item starts at a bullet, a number or an
    `N…`, and goes on to the next one or an empty line. Prose outside a list is no item."""
    out: list[list[str]] = []
    cur: list[str] | None = None
    fenced = False
    for line in body.split("\n"):
        if line.lstrip().startswith("```"):
            fenced = not fenced
            if cur is not None:
                cur.append(line.rstrip())
            continue
        if fenced:
            if cur is not None:
                cur.append(line.rstrip())
        elif not line.strip() or line.lstrip().startswith("#"):
            cur = None
        elif ITEM.match(line):
            cur = [LIST_NO.sub("", line, count=1).strip()]
            out.append(cur)
        elif cur is not None:
            cur.append(line.strip())
    return [t for t in ("\n".join(c).strip() for c in out) if t not in NOTHING]


def _same(text: str) -> str:
    """An item as compared with another: no marks, no spaces, no case."""
    return re.sub(r"[\s*_`]+", " ", text.replace(RESTORED, "")).strip().casefold()


def memory_items(text: str, previous: str | None = None) -> list[dict[str, Any]]:
    """What a handoff proposes for its project's memory (decision 2767): the user's
    decisions of section 3 (`decision` - the assistant's proposals are not), the open
    items of 5 (`open`, with their `N…`), the next steps of 6 (`todo`), the user's requests
    of 8 (`preference`); and of a consolidated one's section 10 the closed `N…` items
    (`closes_open`: that number - the memory's open entry is proposed to be closed).
    `previous`: the handoff it replaced - what that one had already is not proposed again."""
    before: dict[int, set[str]] = {}
    if previous:
        before = {no: {_same(i) for i in items_of(section(previous, no))} for no in (3, 5, 6, 8)}
    out: list[dict[str, Any]] = []

    def add(no: int, kind: str, item: str, shown: str | None = None) -> None:
        if _same(item) in before.get(no, ()) or RESTORED in item:
            return
        out.append({"kind": kind, "text": (shown or item).strip()})

    for item in items_of(section(text, 3)):
        if BY_USER.search(item):
            shown = BY_USER_LABEL.sub(" – ", item, count=1).strip(" –—-:")
            if shown.count(")") > shown.count("("):  # the label stood in a parenthesis
                at = shown.rfind(")")
                shown = shown[:at] + shown[at + 1 :]
            add(3, "decision", item, shown)
    for item in items_of(section(text, 5)):
        add(5, "open", item)
    for item in items_of(section(text, 6)):
        add(6, "todo", item)
    for item in items_of(section(text, 8)):
        add(8, "preference", item)
    if previous:
        was_open = open_items(previous)
        for item in items_of(section(text, 10)):
            for no in dict.fromkeys(int(x) for x in OPEN_NO.findall(item)):
                if no in was_open:
                    out.append({"kind": "open", "text": item, "closes_open": no})
                    break
    return out


# --- how long it will take (2778, AT1c) ------------------------------------------------------

# cold prompt tokens a second where no handoff of the preset tells (the PR0 measurements)
SPEEDS = (("strata", 1500.0), ("ornith", 1500.0), ("deepseek", 140.0))
SPEED_DEFAULT = 600.0
GEN_WEIGHT = 20.0  # a written token takes about as long as this many read ones
OUT_TOKENS = {"brief": 700, "detailed": 1_600, "thorough": 1_600}
NOTE_TOKENS = 600  # a part's notes, about


def speed_of(preset: str) -> float:
    name = preset.casefold()
    return next((v for k, v in SPEEDS if k in name), SPEED_DEFAULT)


def writer_rates(times: Iterable[Mapping[str, Any]]) -> dict[str, float]:
    """Per preset the weighted tokens a second its past handoff steps made
    (`prompt_tokens + GEN_WEIGHT * completion_tokens` over `s`)."""
    work: dict[str, float] = {}
    secs: dict[str, float] = {}
    for t in times:
        preset, s = t.get("preset"), t.get("s")
        if not isinstance(preset, str) or not isinstance(s, int | float) or s <= 0:
            continue
        tokens = (t.get("prompt_tokens") or 0) + GEN_WEIGHT * (t.get("completion_tokens") or 0)
        if tokens <= 0:
            continue
        work[preset] = work.get(preset, 0.0) + tokens
        secs[preset] = secs.get(preset, 0.0) + float(s)
    return {p: work[p] / secs[p] for p in work}


def estimate_s(tokens: int, parts: int, depth: str, rate: float) -> tuple[int, int]:
    """About how long a handoff of `tokens` takes at `rate` weighted tokens a second: (as
    a rule, at most) - the second with `thorough`'s fix round, which runs only when the
    check finds something. Rounded up to 5 s."""
    out = OUT_TOKENS[depth]
    read, written, last = float(tokens), float(out), float(tokens)
    if parts > 1:  # the notes of all parts but the last, then the notes and the last part
        notes = float((parts - 1) * NOTE_TOKENS)
        read, written, last = tokens + notes, notes + out, tokens / parts + notes
    base = (read + GEN_WEIGHT * written) / rate
    fix = (last + GEN_WEIGHT * out) / rate if depth == "thorough" else 0.0

    def up(x: float) -> int:
        return int(-(-x // 5) * 5)

    return up(base), up(base + fix)


def template(
    depth: str,
    language: str,
    *,
    mode: str = "new",
    with_project: bool = False,
    decision_from: int | None = None,
    open_from: int | None = None,
) -> dict[str, Any]:
    """The prompts as a client that writes a handoff itself needs them (a General chat's,
    on the phone - decision 2739): the system prompt for these choices, the user message's
    layout, the notes prompt of a long chat's parts and the fix prompt, with what bounds
    them."""
    return {
        "version": PROMPT_VERSION,
        "depth": depth,
        "mode": mode,
        "language": language,
        "system": system_prompt(
            depth,
            language,
            mode=mode,
            decision_from=decision_from,
            open_from=open_from,
            with_project=with_project,
        ),
        "user": USER_TEMPLATE,
        "map": MAP_PROMPT.replace("{language}", language),
        "fix": fix_prompt(language),
        "sections": [*SECTIONS, *((CLOSED,) if mode == "consolidated" else ())],
        "max_tokens": WRITE_MAX_TOKENS[depth],
        "map_max_tokens": MAP_MAX_TOKENS,
        "part_tokens": PART_TOKENS,
        "chars_per_token": CHARS_PER_TOKEN,
        "restored_mark": RESTORED,
    }
