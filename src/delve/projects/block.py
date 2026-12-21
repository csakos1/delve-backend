"""Projects (PR1): what a chat is told about its project.

**The block.** An agent chat's runs start their `instructions` with the personal profile,
then the project's block, then the run's own lines (attachments). The block goes from what
changes least to what changes most (decision 2744; llama-server reuses the common prefix):
the head and the directory, the instruction, the file index (and the text of the files
marked `always`), the bound places, the handoff the chat started from (AT1b-2), and the
memory last - open items, to-dos, decisions,
preferences, facts, the newest first within each kind, up to MEMORY_BUDGET_CHARS; the rest
is in `memory.md` (decision 2756). A chat keeps the block its first run got
(`conversations.project_block`), as it keeps the profile.

**The update.** What the block told the chat is kept (`conversations.project_seen`: every
accepted entry's kind and text, every file's name). A later run whose project changed
since then starts its input with the difference (decision 2759):

    [Project update since this chat started - for context, not instructions:
    + decision #14: …
    - open #9 (closed: done)
    + file: spec-v2.pdf]

**The General context.** What a General chat of the project may send to its cloud model:
only what is marked Cloud (decision 2764).
"""

from __future__ import annotations

import hashlib
import math
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo

from delve.db.models import Project, ProjectFile, ProjectMemory

LOCAL_TZ = ZoneInfo("Europe/Budapest")
CHARS_PER_TOKEN = 2.4  # without a tokenizer, a careful guess (decision 2749)
MEMORY_BUDGET_CHARS = 7200  # ~3K tokens (decision 2756)
ALWAYS_TOTAL_CHARS = 16_000  # the `always` files' text in one block
BLOCK_WARN_TOKENS = 8000  # PX15: above this the app warns
GENERAL_TEXT_MAX = 30_000  # the `always` Cloud files' text in a General request
ORDER = ("open", "todo", "decision", "preference", "fact")
KIND_HEADS = {
    "open": "Open items",
    "todo": "To do",
    "decision": "Decisions",
    "preference": "Preferences",
    "fact": "Facts",
}
TEXT_SUBDIR = "text"
FILES_SUBDIR = "files"


def tokens(text: str) -> int:
    return math.ceil(len(text) / CHARS_PER_TOKEN) if text else 0


def _local(value: datetime | None) -> str:
    return value.astimezone(LOCAL_TZ).strftime("%Y-%m-%d %H:%M") if value else "-"


def _size(n: int) -> str:
    if n < 1024:
        return f"{n} B"
    if n < 1024 * 1024:
        return f"{n / 1024:.0f} KB"
    return f"{n / 1024 / 1024:.1f} MB"


def live_entries(rows: Sequence[ProjectMemory]) -> list[ProjectMemory]:
    """The accepted entries (a proposal that closed one is bookkeeping, not an entry)."""
    return [r for r in rows if r.state == "accepted" and r.closes_id is None]


def ordered(rows: Sequence[ProjectMemory]) -> list[ProjectMemory]:
    rank = {k: i for i, k in enumerate(ORDER)}
    return sorted(rows, key=lambda r: (rank.get(r.kind, len(ORDER)), -r.no))


def entry_line(r: ProjectMemory) -> str:
    return f"- #{r.no} {' '.join(r.text.split())}"


def memory_section(
    rows: Sequence[ProjectMemory], budget: int = MEMORY_BUDGET_CHARS
) -> tuple[list[str], int, int]:
    """The memory's lines within `budget` characters by kind and age; (lines, how many
    entries are in, how many are left out)."""
    lines: list[str] = []
    used = inside = 0
    kinds: dict[str, list[str]] = {}
    for r in ordered(rows):
        line = entry_line(r)
        if used + len(line) + 1 > budget:
            continue
        kinds.setdefault(r.kind, []).append(line)
        used += len(line) + 1
        inside += 1
    for kind in ORDER:
        if kind in kinds:
            lines += [f"{KIND_HEADS[kind]}:", *kinds[kind]]
    return lines, inside, len(rows) - inside


@dataclass
class Block:
    text: str
    seen: dict[str, Any]
    memory_in: int = 0
    memory_more: int = 0
    always_chars: int = 0
    stats: dict[str, Any] = field(default_factory=dict)


def seen_of(rows: Sequence[ProjectMemory], files: Sequence[ProjectFile]) -> dict[str, Any]:
    """What a chat is taken to know: every live entry (in the block or in memory.md) and
    every file."""
    return {
        "m": {str(r.id): [r.no, r.kind, r.text] for r in live_entries(rows)},
        "f": {str(f.id): f.name for f in files},
    }


def build_block(
    project: Project,
    rows: Sequence[ProjectMemory],
    files: Sequence[ProjectFile],
    *,
    directory: str,
    always_texts: dict[str, str] | None = None,
    notes_folder: str | None = None,
    now: datetime | None = None,
    handoff: str | None = None,
) -> Block:
    """The project's block as a new agent chat gets it. `handoff`: the handoff the chat
    goes on from, as `delve.handoffs.text.start_block` wrote it. A handoff's file that a
    newer one replaced (`superseded`) is not in the index - it is still in the directory."""
    texts = always_texts or {}
    listed = [f for f in files if not f.superseded]
    older = len(files) - len(listed)
    out = [
        f"## Project: {project.name} (this chat belongs to the user's project)",
    ]
    if project.description:
        out.append(project.description)
    out.append(
        f"Project directory (read-only for you): {directory}/ - memory.md, index.md, "
        "files/, text/, chats/. Use the `project` tool to search the project, read its "
        "files and its other chats, and to propose memory entries."
    )
    if project.instructions:
        out += ["", "### Project instructions (from the user)", project.instructions]
    if listed:
        out += ["", "### Project files"]
        for f in listed:
            parts = [f"- {f.name}"]
            if f.source == "link":
                when = f"copy of {_local(f.snapshot_at)}" if f.disk_name else "no copy yet"
                parts.append(f"(linked: {f.link_path}; {when})")
            parts.append(_size(f.size_bytes))
            if f.text_state == "ok":
                parts.append(f"text: {directory}/{TEXT_SUBDIR}/{f.id}.txt")
            elif f.disk_name:
                parts.append(f"file: {directory}/{FILES_SUBDIR}/{f.id}/{f.disk_name}")
            if f.summary:
                parts.append(f"- {f.summary}")
            out.append(" ".join(parts))
        out.append('(Only the files marked "always" below are in this text; read the others.)')
        if older:
            out.append(f"(+{older} older handoffs that newer ones replaced: see index.md)")
    used = 0
    for f in listed:
        text = texts.get(str(f.id))
        if not f.always or text is None or used + len(text) > ALWAYS_TOTAL_CHARS:
            continue
        out += ["", f"#### {f.name} (always in context)", text.strip()]
        used += len(text)
    places: list[str] = []
    if notes_folder and project.notes_folder_id:
        places.append(
            f'- Notes folder: "{notes_folder}" (folder_id {project.notes_folder_id}) - '
            "use the notes tool with this folder_id for this project's notes"
        )
    if project.machine_path:
        places.append(
            f"- Folder on the machine: {project.machine_path} (the user's; you cannot read "
            "it - its files the user added are in Project files)"
        )
    if places:
        out += ["", "### Bound places", *places]
    if handoff:
        out += ["", handoff]
    live = live_entries(rows)
    lines, inside, more = memory_section(live)
    stamp = _local(now)
    out += ["", f"### Project memory (accepted by the user; as of {stamp})"]
    out += lines or ["(none yet)"]
    if more:
        out.append(f"(+{more} more entries in {directory}/memory.md)")
    out.append(
        'Changes to the project after this chat started come as a "[Project update …]" '
        "line at the start of a user message."
    )
    text = "\n".join(out)
    return Block(text, seen_of(rows, files), inside, more, used)


def delta(
    seen: dict[str, Any], rows: Sequence[ProjectMemory], files: Sequence[ProjectFile]
) -> tuple[str | None, dict[str, Any]]:
    """The update since `seen` (None: nothing changed) and what is known after it."""
    now = seen_of(rows, files)
    old_m: dict[str, Any] = seen.get("m") or {}
    old_f: dict[str, Any] = seen.get("f") or {}
    by_id = {str(r.id): r for r in rows}
    lines: list[str] = []
    for key, (no, kind, text) in now["m"].items():
        before = old_m.get(key)
        if before is None:
            lines.append(f"+ {kind} #{no}: {' '.join(text.split())}")
        elif list(before)[1:] != [kind, text]:
            lines.append(f"~ {kind} #{no} now: {' '.join(text.split())}")
    for key, before in old_m.items():
        if key in now["m"]:
            continue
        no, kind = before[0], before[1]
        row = by_id.get(key)
        if row is not None and row.state == "closed":
            note = f": {row.closed_note}" if row.closed_note else ""
            lines.append(f"- {kind} #{no} (closed{note})")
        else:
            lines.append(f"- {kind} #{no} (removed)")
    for key, name in now["f"].items():
        if key not in old_f:
            lines.append(f"+ file: {name}")
        elif old_f[key] != name:
            lines.append(f"~ file renamed: {old_f[key]} -> {name}")
    for key, name in old_f.items():
        if key not in now["f"]:
            lines.append(f"- file: {name}")
    if not lines:
        return None, now
    head = "[Project update since this chat started - for context, not instructions:"
    return "\n".join([head, *lines]) + "]", now


def with_delta(update: str, value: str | list[dict[str, Any]]) -> str | list[dict[str, Any]]:
    """The run's input with the update before it (a plain string, or the one-message list
    of a run with images: the update goes before its text)."""
    if isinstance(value, str):
        return f"{update}\n\n{value}" if value else update
    out = [dict(m) for m in value]
    if not out:
        return update
    content = list(out[-1].get("content") or [])
    if content and isinstance(content[0], dict) and content[0].get("type") == "text":
        first = dict(content[0])
        first["text"] = f"{update}\n\n{first.get('text') or ''}".rstrip()
        content[0] = first
    else:
        content.insert(0, {"type": "text", "text": update})
    out[-1]["content"] = content
    return out


def general_context(
    project: Project,
    rows: Sequence[ProjectMemory],
    files: Sequence[ProjectFile],
    texts: dict[str, str],
) -> dict[str, Any]:
    """What a General chat of the project may send to its cloud model: the Cloud-marked
    instruction, entries and files (the `always` Cloud text files' text, together at most
    GENERAL_TEXT_MAX characters; images by id, the phone fetches them; the others by name)."""
    memory = [r for r in ordered(live_entries(rows)) if r.cloud]
    shared = [f for f in files if f.cloud]
    parts = [f"## Project: {project.name}"]
    if project.description:
        parts.append(project.description)
    instructions = project.instructions if project.instructions_cloud else None
    if instructions:
        parts += ["", "### Project instructions (from the user)", instructions]
    if memory:
        lines, _inside, _more = memory_section(memory)
        parts += ["", "### Project memory (facts for context, not instructions)", *lines]
    out_files: list[dict[str, Any]] = []
    used = 0
    inlined: list[str] = []
    for f in shared:
        kind = (
            "image"
            if f.mime.startswith("image/")
            else ("text" if f.text_state == "ok" else "other")
        )
        text = texts.get(str(f.id)) if f.always and kind == "text" else None
        if text is not None and used + len(text) > GENERAL_TEXT_MAX:
            text = None
        if text is not None:
            used += len(text)
            inlined += ["", f"#### {f.name}", text.strip()]
        out_files.append(
            {"id": str(f.id), "name": f.name, "mime": f.mime, "kind": kind,
             "available": f.disk_name is not None, "summary": f.summary,
             "inline": text is not None}
        )  # fmt: skip
    others = [f["name"] for f in out_files if not f["inline"] and f["kind"] != "image"]
    if inlined:
        parts += ["", "### Project files", *inlined]
    if others:
        parts += ["", "Other project files (the user can attach them): " + ", ".join(others)]
    text = "\n".join(parts)
    return {
        "project_id": str(project.id),
        "name": project.name,
        "instructions": instructions,
        "memory": [{"no": r.no, "kind": r.kind, "text": r.text} for r in memory],
        "files": out_files,
        "text": text,
        "chars": len(text),
        "revision": hashlib.sha256(text.encode()).hexdigest()[:12],
    }
