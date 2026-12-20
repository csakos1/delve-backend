"""Projects (PR1): where a project's files live and what text the agent gets of them.

Under the projects directory (`DELVE_PROJECTS_DIR`, 2750 `delve:agent` from delve-infra
D-74) each project has its own directory:

    <project_id>/files/<file_id>/<name>   the copy (an upload, or a link's latest copy)
    <project_id>/text/<file_id>.txt       its extracted text, when there is one

The backend writes them (its `UMask=0027` makes them 0640 / 0750, setgid keeps the
group); the agent reads them and cannot change them.

Text comes from text files (by type or extension, no NUL byte in the start), PDF through
`pdftotext` (the poppler package; without it a PDF has no text) and DOCX with the standard
library (decision 2753); everything else has none. At most TEXT_MAX_CHARS are kept.
"""

from __future__ import annotations

import asyncio
import logging
import os
import shutil
import uuid
import zipfile
from pathlib import Path
from xml.etree import ElementTree

from delve.projects.core import TEXT_MAX_CHARS

log = logging.getLogger("delve.projects")

FILES_SUBDIR = "files"
TEXT_SUBDIR = "text"
PDF_TIMEOUT_S = 60.0
DOCX_XML_MAX = 64 * 1024 * 1024  # uncompressed word/document.xml
SNIFF_BYTES = 8192

PDF_MIME = "application/pdf"
DOCX_MIME = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
TEXT_MIMES = {
    "application/json",
    "application/xml",
    "application/x-yaml",
    "application/yaml",
    "application/toml",
    "application/javascript",
    "application/x-sh",
    "application/x-python",
    "application/sql",
    "application/x-ndjson",
}
TEXT_EXTENSIONS = {
    "txt", "md", "markdown", "rst", "csv", "tsv", "json", "jsonl", "ndjson", "xml", "yaml",
    "yml", "toml", "ini", "cfg", "conf", "log", "py", "dart", "js", "mjs", "ts", "tsx", "jsx",
    "sh", "bash", "zsh", "fish", "sql", "html", "htm", "css", "scss", "rs", "go", "java",
    "kt", "kts", "c", "h", "cc", "cpp", "hpp", "cs", "swift", "rb", "php", "lua", "pl", "r",
    "tex", "gradle", "properties", "service", "socket", "timer", "desktop", "env", "diff",
    "patch", "srt", "vtt", "org", "adoc", "nix", "cmake", "mk", "dockerfile", "gitignore",
}  # fmt: skip
TEXT_NAMES = {"makefile", "dockerfile", "readme", "license", "changelog", "pkgbuild"}

_W = "{http://schemas.openxmlformats.org/wordprocessingml/2006/main}"
_pdftotext_missing_logged = False


def _extension(name: str) -> str:
    stem, dot, ext = name.rpartition(".")
    return ext.lower() if dot and stem else ""


def kind_of(name: str, mime: str) -> str:
    """How the text of a file is read: pdf | docx | text | none."""
    ext = _extension(name)
    if mime == PDF_MIME or ext == "pdf":
        return "pdf"
    if mime == DOCX_MIME or ext == "docx":
        return "docx"
    if (
        mime.startswith("text/")
        or mime in TEXT_MIMES
        or ext in TEXT_EXTENSIONS
        or name.lower() in TEXT_NAMES
    ):
        return "text"
    return "none"


def _cut(text: str) -> str:
    return text[:TEXT_MAX_CHARS]


def read_text_file(path: Path) -> str | None:
    """The text of a text file; None when it looks binary (a NUL byte in its start)."""
    with open(path, "rb") as f:
        head = f.read(SNIFF_BYTES)
        if b"\x00" in head:
            return None
        rest = f.read(TEXT_MAX_CHARS * 4)
    return _cut((head + rest).decode("utf-8", "replace"))


def read_docx(path: Path) -> str:
    """The paragraphs of a DOCX's main document, one a line (tabs and breaks kept).
    Raises ValueError for a file that is not one, or one too large inside."""
    with zipfile.ZipFile(path) as z:
        try:
            info = z.getinfo("word/document.xml")
        except KeyError as exc:
            raise ValueError("no word/document.xml") from exc
        if info.file_size > DOCX_XML_MAX:
            raise ValueError("word/document.xml is too large")
        data = z.read(info)
    # the user's own document; expat (3.12+) refuses entity expansion bombs
    root = ElementTree.fromstring(data)  # noqa: S314
    lines: list[str] = []
    for p in root.iter(f"{_W}p"):
        parts: list[str] = []
        for el in p.iter():
            if el.tag == f"{_W}t" and el.text:
                parts.append(el.text)
            elif el.tag == f"{_W}tab":
                parts.append("\t")
            elif el.tag in (f"{_W}br", f"{_W}cr"):
                parts.append("\n")
        lines.append("".join(parts))
    return _cut("\n".join(lines).strip())


async def read_pdf(path: Path, *, timeout_s: float = PDF_TIMEOUT_S) -> str | None:
    """`pdftotext` of the PDF; None when the program is not installed. Raises
    ValueError when it fails or takes longer than `timeout_s`."""
    global _pdftotext_missing_logged
    exe = shutil.which("pdftotext")
    if exe is None:
        if not _pdftotext_missing_logged:
            log.warning("pdftotext not installed: PDFs get no text (pacman -S poppler)")
            _pdftotext_missing_logged = True
        return None
    proc = await asyncio.create_subprocess_exec(
        exe, "-enc", "UTF-8", "-q", str(path), "-",
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
    )  # fmt: skip
    try:
        out, _ = await asyncio.wait_for(proc.communicate(), timeout_s)
    except TimeoutError as exc:
        proc.kill()
        await proc.wait()
        raise ValueError("pdftotext took too long") from exc
    if proc.returncode != 0:
        raise ValueError(f"pdftotext exited {proc.returncode}")
    return _cut(out.decode("utf-8", "replace").replace("\f", "\n").strip())


async def extract_text(path: Path, name: str, mime: str) -> tuple[str, str | None]:
    """(text_state, text): ok with the text, unsupported (a type without text, a binary
    file, no pdftotext) or failed (a broken file)."""
    kind = kind_of(name, mime)
    try:
        if kind == "pdf":
            text = await read_pdf(path)
        elif kind == "docx":
            text = await asyncio.to_thread(read_docx, path)
        elif kind == "text":
            text = await asyncio.to_thread(read_text_file, path)
        else:
            return "unsupported", None
    except (OSError, ValueError, zipfile.BadZipFile, ElementTree.ParseError) as exc:
        log.info("project file text failed", extra={"kind": kind, "error": type(exc).__name__})
        return "failed", None
    if text is None:
        return "unsupported", None
    return "ok", text


class FileStore:
    """The projects directory. Writing needs it to exist (delve-infra makes it)."""

    def __init__(self, root: Path) -> None:
        self.root = root

    def available(self) -> bool:
        return self.root.is_dir()

    def project_dir(self, project_id: uuid.UUID) -> Path:
        return self.root / str(project_id)

    def file_path(self, project_id: uuid.UUID, file_id: uuid.UUID, disk_name: str) -> Path:
        return self.project_dir(project_id) / FILES_SUBDIR / str(file_id) / disk_name

    def text_path(self, project_id: uuid.UUID, file_id: uuid.UUID) -> Path:
        return self.project_dir(project_id) / TEXT_SUBDIR / f"{file_id}.txt"

    def write(self, project_id: uuid.UUID, file_id: uuid.UUID, disk_name: str, data: bytes) -> Path:
        """The copy, replaced whole (other names in the file's directory go: a new copy
        may have another name)."""
        path = self.file_path(project_id, file_id, disk_name)
        path.parent.mkdir(parents=True, exist_ok=True)  # inherits the group (setgid)
        _atomic(path, data)
        for other in path.parent.iterdir():
            if other.name != disk_name and not other.name.startswith("."):
                other.unlink(missing_ok=True)
        return path

    def write_text(self, project_id: uuid.UUID, file_id: uuid.UUID, text: str | None) -> None:
        path = self.text_path(project_id, file_id)
        if text is None:
            path.unlink(missing_ok=True)
            return
        path.parent.mkdir(parents=True, exist_ok=True)
        _atomic(path, text.encode("utf-8"))

    def read_text(self, project_id: uuid.UUID, file_id: uuid.UUID) -> str | None:
        try:
            return self.text_path(project_id, file_id).read_text(encoding="utf-8")
        except OSError:
            return None

    def remove_file(self, project_id: uuid.UUID, file_id: uuid.UUID) -> None:
        shutil.rmtree(self.project_dir(project_id) / FILES_SUBDIR / str(file_id), True)
        self.text_path(project_id, file_id).unlink(missing_ok=True)

    def remove_project(self, project_id: uuid.UUID) -> None:
        shutil.rmtree(self.project_dir(project_id), ignore_errors=True)


def write_if_changed(path: Path, text: str) -> bool:
    """Writes `text` unless the file already holds it; True when it wrote."""
    try:
        if path.read_text(encoding="utf-8") == text:
            return False
    except OSError:
        pass
    _atomic(path, text.encode("utf-8"))
    return True


def _atomic(path: Path, data: bytes) -> None:
    tmp = path.with_name(f".{path.name}.part")
    try:
        with open(tmp, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        tmp.replace(path)
    except OSError:
        tmp.unlink(missing_ok=True)
        raise
