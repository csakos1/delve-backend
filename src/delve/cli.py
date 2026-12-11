"""Command line: `delve-backend [serve]`, `delve-backend pair`,
`delve-backend token {create,list,revoke}`, `delve-backend news {import,export,rescore,split}`,
`delve-backend helper <verb>`, `delve-backend stt [FILE]` and `delve-backend tts [TEXT]`.

The token commands only need the database (DELVE_DATABASE_URL), like Alembic, so they
work without the Hermes key in the environment. `helper` talks to the privileged helper's
socket (DELVE_HELPER_SOCKET) exactly as the server does - `sudo delve helper gpu.status`
checks the socket, its group and the helper in one go. `stt` does the same with the
speech recognizer (DELVE_STT_SOCKET, the corrections of DELVE_STT_FIXES):
`sudo delve stt < question.wav`, and `tts` with the voice (DELVE_TTS_SOCKET, the
pronunciations of DELVE_TTS_SAY): `sudo delve tts "Jó estét!" > hello.wav`.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import uuid
from collections.abc import Sequence
from datetime import timedelta
from pathlib import Path

from sqlalchemy import select
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError, InterfaceError, OperationalError, ProgrammingError

from delve.auth import (
    ROLE_APP,
    ROLES,
    create_device,
    create_pairing_code,
    format_code,
    revoke_device,
)
from delve.db.models import Device
from delve.db.session import make_engine, make_sessionmaker

DEFAULT_DB_URL = "postgresql+asyncpg:///delve?host=/run/postgresql"
HELPER_VERBS = (
    "llama.status",
    "hermes.status",
    "gpu.status",
    "host.status",
    "agent.incidents",
    "llama.start",
    "llama.stop",
    "agent.cron.list",
    "agent.cron.pause",
    "agent.cron.resume",
    "agent.cron.run",
    "llama.models",
    "llama.select",
    "units.status",
    "journal.errors",
    "journal.tail",
    "disk.status",
    "pacman.log",
    "hermes.restart",
    "smart.refresh",
    "pacman.cache_status",
    "pacman.cache_clean",
    "host.reboot",
    "host.poweroff",
)
ARG_VERBS = ("agent.cron.pause", "agent.cron.resume", "agent.cron.run", "llama.select",
             "journal.tail", "pacman.log")  # fmt: skip


def _db_url() -> str:
    return os.environ.get("DELVE_DATABASE_URL", DEFAULT_DB_URL)


async def _token_create(name: str, role: str = ROLE_APP) -> int:
    engine = make_engine(_db_url())
    try:
        async with make_sessionmaker(engine)() as session:
            device, token = await create_device(session, name, role=role)
            await session.commit()
    finally:
        await engine.dispose()
    print(f"device: {device.id}  name: {device.name}  role: {device.role}", file=sys.stderr)
    where = "the app" if role == ROLE_APP else "the agent's environment file"
    print(f"token (shown once, store it in {where}):", file=sys.stderr)
    print(token)
    return 0


async def _pair(name: str | None, ttl_min: int) -> int:
    engine = make_engine(_db_url())
    try:
        async with make_sessionmaker(engine)() as session:
            code, expires = await create_pairing_code(
                session, name=name, ttl=timedelta(minutes=ttl_min)
            )
            await session.commit()
    finally:
        await engine.dispose()
    local = expires.astimezone().strftime("%H:%M:%S")
    print(f"pairing code, valid until {local} (one use; replaces earlier codes):", file=sys.stderr)
    print(format_code(code))
    return 0


async def _token_list() -> int:
    engine = make_engine(_db_url())
    try:
        async with make_sessionmaker(engine)() as session:
            rows = (
                (await session.execute(select(Device).order_by(Device.created_at))).scalars().all()
            )
    finally:
        await engine.dispose()
    for d in rows:
        seen = d.last_seen_at.isoformat(timespec="seconds") if d.last_seen_at else "-"
        state = "revoked" if d.revoked else "active"
        print(f"{d.id}  {state:7}  {d.role:4}  last_seen={seen}  {d.name}")
    return 0


async def _token_revoke(device_id: str) -> int:
    try:
        did = uuid.UUID(device_id)
    except ValueError:
        print(f"not a device id: {device_id}", file=sys.stderr)
        return 2
    engine = make_engine(_db_url())
    try:
        async with make_sessionmaker(engine)() as session:
            ok = await revoke_device(session, did)
            await session.commit()
    finally:
        await engine.dispose()
    print("revoked" if ok else "no active device with that id", file=sys.stderr)
    return 0 if ok else 1


async def _news(
    action: str, replace: bool = False, hours: int = 48, story: str | None = None
) -> int:
    from delve.events import EventHub
    from delve.news import NewsError, NewsService

    if action == "import":
        try:
            data = json.loads(sys.stdin.read(4 * 1024 * 1024))
        except ValueError as exc:
            print(f"news import: not JSON ({exc})", file=sys.stderr)
            return 2
    engine = make_engine(_db_url())
    news = NewsService(
        make_sessionmaker(engine),
        EventHub(),
        news_dir=Path(os.environ.get("DELVE_NEWS_DIR", "/var/lib/delve-news")),
        batch_dir=Path("/nonexistent"),
    )
    try:
        if action == "export":
            print(json.dumps(await news.export_config(), ensure_ascii=False, indent=1))
            return 0
        if action == "rescore":
            n = await news.rescore(hours)
            print(
                f"news: {n} stories of the last {hours} hours will be scored again "
                "(when llama is idle)",
                file=sys.stderr,
            )
            return 0
        if action == "split":
            assert story is not None  # noqa: S101 - argparse requires it
            try:
                lead, title, n = await news.split(int(story) if story.isdigit() else story)
            except NewsError as exc:
                print(f"news split: {exc.message}", file=sys.stderr)
                return 1
            print(
                f"news: story {lead} ({title[:60]}): {n} stories split off; they and the "
                "story are scored and grouped again (when llama is idle)",
                file=sys.stderr,
            )
            return 0
        try:
            counts = await news.import_config(data, replace=replace)
        except NewsError as exc:
            print(f"news import: {exc.message}", file=sys.stderr)
            return 2
        written = await news.write_sources()
    finally:
        await engine.dispose()
    print(
        f"news: {counts['topics']} topics, {counts['sources']} sources, "
        f"{counts['settings']} settings imported; sources.json "
        + ("written" if written else "NOT written (no news directory)"),
        file=sys.stderr,
    )
    return 0


def _serve() -> int:
    import uvicorn

    from delve.app import create_app
    from delve.config import get_settings
    from delve.log import configure_logging

    settings = get_settings()
    configure_logging(settings.log_level)
    app = create_app(settings)
    server = uvicorn.Server(
        uvicorn.Config(
            app,
            host=settings.bind_host,
            port=settings.bind_port,
            log_config=None,
            proxy_headers=False,
            server_header=False,
            ws_ping_interval=None,  # the app sends its own keepalives (plan 6.7)
        )
    )
    # uvicorn waits for open requests before it stops; the desktop agent's long poll
    # would hold a restart for up to 30 s (delve.mirror)
    app.state.mirror.stopping = lambda: server.should_exit
    server.run()
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="delve-backend")
    sub = parser.add_subparsers(dest="command")
    sub.add_parser("serve", help="run the HTTP/WebSocket server (default)")
    pair = sub.add_parser("pair", help="print a one-time code for pairing a phone")
    pair.add_argument("--name", help="device name (default: what the app sends)")
    pair.add_argument("--ttl", type=int, default=10, choices=range(1, 61), metavar="MINUTES")
    token = sub.add_parser("token", help="manage device tokens")
    tsub = token.add_subparsers(dest="action", required=True)
    create = tsub.add_parser("create", help="create a device and print its token once")
    create.add_argument("--name", required=True)
    create.add_argument(
        "--role",
        choices=ROLES,
        default=ROLE_APP,
        help="app: a phone (default); desk: the desktop agent (delve-desk)",
    )
    tsub.add_parser("list", help="list devices")
    revoke = tsub.add_parser("revoke", help="revoke a device")
    revoke.add_argument("device_id")
    news = sub.add_parser("news", help="News topics and feeds (personal: kept out of git)")
    nsub = news.add_subparsers(dest="action", required=True)
    imp = nsub.add_parser("import", help="topics, sources and settings from JSON on stdin")
    imp.add_argument(
        "--replace", action="store_true", help="also remove the topics and sources not in it"
    )
    nsub.add_parser("export", help="print them as JSON (the import format)")
    rescore = nsub.add_parser(
        "rescore", help="score, group and explain the recent stories again (topics changed)"
    )
    rescore.add_argument("--hours", type=int, default=48, choices=range(1, 49), metavar="1-48")
    split = nsub.add_parser(
        "split", help="undo the model's merges in one story of the last 48 hours"
    )
    split.add_argument("story", help="the story's id, or a piece of its title")
    helper = sub.add_parser("helper", help="ask the privileged helper (as the backend would)")
    helper.add_argument("verb", choices=HELPER_VERBS)
    helper.add_argument(
        "arg",
        nargs="?",
        help="a job id (agent.cron.*), a preset (llama.select), scope:unit (journal.tail), "
        "seconds since 1970 (pacman.log)",
    )
    stt = sub.add_parser("stt", help="transcribe a recording (as the backend would)")
    stt.add_argument("file", nargs="?", default="-", help="the audio; - or none: stdin")
    stt.add_argument("--health", action="store_true", help="only ask whether it answers")
    tts = sub.add_parser("tts", help="read a text aloud into a WAV on stdout (as the app would)")
    tts.add_argument("text", nargs="?", default="-", help="the text (Markdown); - or none: stdin")
    mode = tts.add_mutually_exclusive_group()
    mode.add_argument("--prepare", action="store_true", help="only print the segments")
    mode.add_argument("--raw", action="store_true", help="speak the text as given, unprepared")
    mode.add_argument("--health", action="store_true", help="only ask whether it answers")
    return parser


def _db_commands(args: argparse.Namespace) -> int:
    if args.command == "news":
        return asyncio.run(
            _news(
                args.action,
                getattr(args, "replace", False),
                getattr(args, "hours", 48),
                getattr(args, "story", None),
            )
        )
    if args.command == "pair":
        try:
            return asyncio.run(_pair(args.name, args.ttl))
        except ValueError as exc:
            print(exc, file=sys.stderr)
            return 2
    if args.action == "create":
        return asyncio.run(_token_create(args.name, args.role))
    if args.action == "list":
        return asyncio.run(_token_list())
    return asyncio.run(_token_revoke(args.device_id))


def _db_name() -> str:
    try:
        return make_url(_db_url()).database or "?"
    except ArgumentError:
        return "?"


async def _helper(verb: str, arg: str | None = None) -> int:
    from delve.actions import CACHE_TIMEOUT_S
    from delve.brief import INCIDENTS_TIMEOUT_S
    from delve.system import CONTROL_TIMEOUT_S, STATUS_TIMEOUT_S, HelperClient, HelperFailed
    from delve.watches import CRON_TIMEOUT_S

    path = Path(os.environ.get("DELVE_HELPER_SOCKET", "/run/delve-helper.sock"))
    timeout = CONTROL_TIMEOUT_S if verb in ("llama.start", "llama.stop") else STATUS_TIMEOUT_S
    if verb in ("hermes.restart", "smart.refresh", "host.reboot", "host.poweroff"):
        timeout = CONTROL_TIMEOUT_S
    elif verb == "pacman.cache_clean":
        timeout = CACHE_TIMEOUT_S
    elif verb in ("agent.incidents", "units.status", "journal.errors", "journal.tail",
                  "pacman.log"):  # fmt: skip
        timeout = INCIDENTS_TIMEOUT_S
    elif verb.startswith("agent.cron."):
        timeout = CRON_TIMEOUT_S
    try:
        data = await HelperClient(path).call(verb, arg=arg, timeout_s=timeout)
    except HelperFailed as exc:
        print(f"helper: {exc.code}: {exc.message}", file=sys.stderr)
        return 1
    except Exception as exc:  # HelperUnavailable and anything unexpected, one line
        print(f"helper not reachable at {path}: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(data, indent=1))
    return 0


def _read_audio(file: str) -> bytes | None:
    """The recording from a file or stdin; None (and a line on stderr) when it cannot be."""
    from delve.stt import MAX_AUDIO_BYTES

    try:
        if file == "-":
            audio = sys.stdin.buffer.read(MAX_AUDIO_BYTES + 1)
        else:
            with open(file, "rb") as f:
                audio = f.read(MAX_AUDIO_BYTES + 1)
    except OSError as exc:
        print(f"stt: cannot read {file}: {exc.strerror}", file=sys.stderr)
        return None
    if not audio or len(audio) > MAX_AUDIO_BYTES:
        print(f"stt: give 1 to {MAX_AUDIO_BYTES} bytes of audio", file=sys.stderr)
        return None
    return audio


async def _stt(audio: bytes | None) -> int:
    """`audio` None: only the health answer."""
    from delve.stt import Fixes, SttClient, SttFailed, apply_fixes, stt_out

    path = Path(os.environ.get("DELVE_STT_SOCKET", "/run/delve-stt.sock"))
    client = SttClient(path)
    try:
        if audio is None:
            print(json.dumps(await client.health(), indent=1))
            return 0
        t = await client.transcribe(audio, max_s=float(os.environ.get("DELVE_STT_MAX_S", "60")))
    except SttFailed as exc:
        print(f"stt: {exc.code}: {exc.message}", file=sys.stderr)
        return 1
    except Exception as exc:  # SttUnavailable and anything unexpected, one line
        print(f"stt not reachable at {path}: {exc}", file=sys.stderr)
        return 2
    fixes = Fixes(Path(os.environ.get("DELVE_STT_FIXES", "/etc/delve/stt-fixes.conf")))
    text, fixed = apply_fixes(fixes.rules(), t.text)
    out = stt_out(t) | {"text": text}
    if fixed:
        out["heard"] = t.text
    print(json.dumps(out, ensure_ascii=False, indent=1))
    return 0


def _tts_text(text: str) -> str | None:
    if text == "-":
        if sys.stdin.isatty():
            print("tts: give the text, or pipe it in", file=sys.stderr)
            return None
        text = sys.stdin.read()
    if not text.strip():
        print("tts: the text is empty", file=sys.stderr)
        return None
    return text


def _join_wavs(parts: list[bytes]) -> bytes:
    import io
    import wave

    out = io.BytesIO()
    with wave.open(out, "wb") as dst:
        for i, part in enumerate(parts):
            with wave.open(io.BytesIO(part)) as src:
                if i == 0:
                    dst.setparams(src.getparams())
                dst.writeframes(src.readframes(src.getnframes()))
    return out.getvalue()


async def _tts(args: argparse.Namespace) -> int:
    from delve.speech_text import prepare
    from delve.stt import Fixes
    from delve.tts import TtsBusy, TtsClient, TtsFailed

    path = Path(os.environ.get("DELVE_TTS_SOCKET", "/run/delve-tts.sock"))
    client = TtsClient(path)
    if args.health:
        try:
            print(json.dumps(await client.health(), indent=1))
        except Exception as exc:  # TtsUnavailable and anything unexpected, one line
            print(f"tts not reachable at {path}: {exc}", file=sys.stderr)
            return 2
        return 0
    text = _tts_text(args.text)
    if text is None:
        return 2
    if args.raw:
        segments = [" ".join(text.split())]
    else:
        say = Fixes(Path(os.environ.get("DELVE_TTS_SAY", "/etc/delve/tts-say.conf")))
        plan = prepare(text, say=say.rules())
        if args.prepare:
            print(json.dumps({"segments": plan.segments, "cut": plan.cut}, ensure_ascii=False,
                             indent=1))  # fmt: skip
            return 0
        segments = plan.segments
    if not segments:
        print("tts: nothing to say", file=sys.stderr)
        return 1
    if sys.stdout.isatty():
        print("tts: the WAV goes to stdout - redirect it to a file", file=sys.stderr)
        return 2
    wavs = []
    try:
        for n, segment in enumerate(segments, 1):
            speech = await client.speak(segment)
            print(f"tts: {n}/{len(segments)} chars={len(segment)} seconds={speech.seconds:.2f} "
                  f"ms={speech.ms}", file=sys.stderr)  # fmt: skip
            wavs.append(speech.wav)
    except TtsBusy as exc:
        print(f"tts: busy: {exc}", file=sys.stderr)
        return 1
    except TtsFailed as exc:
        print(f"tts: {exc.code}: {exc.message}", file=sys.stderr)
        return 1
    except Exception as exc:  # TtsUnavailable and anything unexpected, one line
        print(f"tts not reachable at {path}: {exc}", file=sys.stderr)
        return 2
    sys.stdout.buffer.write(_join_wavs(wavs))
    sys.stdout.buffer.flush()
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.command in (None, "serve"):
        return _serve()
    if args.command == "helper":
        if (args.arg is not None) != (args.verb in ARG_VERBS):
            need = "needs its argument" if args.verb in ARG_VERBS else "takes no argument"
            print(f"helper: {args.verb} {need}", file=sys.stderr)
            return 2
        return asyncio.run(_helper(args.verb, args.arg))
    if args.command == "stt":
        if args.health:
            return asyncio.run(_stt(None))
        audio = _read_audio(args.file)
        return 2 if audio is None else asyncio.run(_stt(audio))
    if args.command == "tts":
        return asyncio.run(_tts(args))
    try:
        return _db_commands(args)
    except ProgrammingError as exc:
        if "does not exist" not in str(exc.orig):
            raise
        print(
            f"database '{_db_name()}' is not migrated: run `alembic upgrade head` "
            "(with the same DELVE_DATABASE_URL)",
            file=sys.stderr,
        )
        return 3
    except (OperationalError, InterfaceError, OSError) as exc:
        print(f"cannot reach database '{_db_name()}': {type(exc).__name__}", file=sys.stderr)
        return 3
