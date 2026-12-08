"""The machine's own state (C1, API 26): units, disks, the journal's errors.

Read through the privileged helper's four read-only verbs (`delve-infra`, D-63, D-64):

* `units.status` - the failed units of the system and of the two user managers, and the
  watched ones whatever their state; asked every `units_s` seconds;
* `disk.status` - the mounted file systems, btrfs' own counters, every physical disk with
  the SMART summary `delve-smart.service` leaves; every `disks_s` seconds;
* `journal.errors` - a day of the journal at priority err and worse, grouped by where it
  came from; every `errors_s` seconds;
* `journal.tail` - the last lines of one watched or failed unit; only when an app asks.

`GET /api/v1/machine` is the three parts with a verdict each (`ok`, `warn`, `alert`,
`unknown`) and one for the machine. The verdicts are made here, by the pure functions
below, not in the helper:

* a watched unit that is not active is an alert; a failed unit nobody watches a warning;
* a file system is a warning from `WARN_PCT` percent, an alert from `ALERT_PCT`; btrfs
  error counters above zero are an alert, metadata nearly full with nothing left to
  allocate a warning;
* a disk: a controller the kernel gave up on, a failed SMART check, a critical warning, a
  spare below its threshold, pending or uncorrectable sectors are an alert; reallocated
  sectors, media or read errors, wear, heat, a disk SMART cannot read are a warning.
  `smart_status.passed` alone decides nothing (a disk passes with a thousand reallocated
  sectors).

A disk with no mounted file system does not change the machine's verdict - it is listed
with its own, and counted in `disks.unused_attention`: a disk on the shelf must not keep
the Dashboard red. The journal's errors never change it either; they are there to be read.

Nothing is stored. Journal text reaches the paired apps only (`GET /api/v1/machine/errors`,
`/machine/logs`): it is not put into a push, the brief carries counts and unit names only,
and nothing of it is handed to the model. The hub event `machine.updated` says that the
picture changed, with the verdict and nothing else.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from delve.events import EventHub
from delve.system import HelperClient, HelperFailed, HelperUnavailable

log = logging.getLogger("delve.machine")

STATES = ("ok", "unknown", "warn", "alert")  # in rising order
SCOPES = ("system", "operator", "agent")
WARN_PCT, ALERT_PCT = 90.0, 97.0
WEAR_WARN_PCT, WEAR_ALERT_PCT = 90, 100
HOT_SSD_C, HOT_HDD_C = 70.0, 55.0
METADATA_FULL = 0.9
METADATA_ROOM_BYTES = 1024**3
TOP_SOURCES = 3
BRIEF_NAMES = 5
UNITS_TIMEOUT_S = 35.0  # six systemctl calls of at most 8 s in the helper, which may run 40
DISKS_TIMEOUT_S = 15.0
ERRORS_TIMEOUT_S = 30.0
TAIL_TIMEOUT_S = 30.0
SMART_KEYS = (
    "checked_at", "standby", "passed", "temp_c", "power_on_hours", "power_cycles",
    "percent_used", "spare_pct", "spare_threshold_pct", "critical_warning", "media_errors",
    "error_log_entries", "unsafe_shutdowns", "reallocated", "pending",
    "offline_uncorrectable", "reported_uncorrectable", "crc_errors", "firmware",
    "rotation_rpm", "error",
)  # fmt: skip


class MachineError(Exception):
    def __init__(self, code: str, message: str, status: int = 502) -> None:
        super().__init__(message)
        self.code, self.message, self.status = code, message, status


def worst(states: list[str]) -> str:
    return max(states, key=STATES.index) if states else "ok"


def _iso(ts: Any) -> str | None:
    if isinstance(ts, (int, float)) and not isinstance(ts, bool) and ts > 0:
        return datetime.fromtimestamp(ts, UTC).isoformat()
    return None


def _num(v: Any) -> float | None:
    return v if isinstance(v, (int, float)) and not isinstance(v, bool) else None


def _text(v: Any, limit: int) -> str | None:
    if not isinstance(v, str) or not v.strip():
        return None
    flat = " ".join(v.split())
    return flat if len(flat) <= limit else flat[: limit - 1] + "…"


def _rows(v: Any) -> list[dict[str, Any]]:
    return [r for r in v if isinstance(r, dict)] if isinstance(v, list) else []


# --- units ---------------------------------------------------------------------------


def unit_state(row: dict[str, Any]) -> str:
    if row.get("load") in ("not-found", "unknown", None):
        return "unknown"
    return "ok" if row.get("active") in ("active", "reloading", "activating") else "alert"


def watched_out(row: dict[str, Any]) -> dict[str, Any]:
    up = row.get("active") in ("active", "reloading", "activating")
    return {
        "unit": _text(row.get("unit"), 128),
        "load": _text(row.get("load"), 24),
        "active": _text(row.get("active"), 24),
        "sub": _text(row.get("sub"), 24),
        "result": _text(row.get("result"), 40),
        "since": _iso(row.get("active_since") if up else row.get("inactive_since")),
        "restarts": _num(row.get("restarts")),
        "state": unit_state(row),
    }


def failed_out(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "unit": _text(row.get("unit"), 128),
        "sub": _text(row.get("sub"), 40),
        "description": _text(row.get("description"), 120),
    }


def scope_out(raw: dict[str, Any]) -> dict[str, Any]:
    error = _text(raw.get("error"), 200)
    watched = [watched_out(r) for r in _rows(raw.get("watched"))]
    failed = [failed_out(r) for r in _rows(raw.get("failed"))]
    names = {w["unit"] for w in watched}
    states = [w["state"] for w in watched]
    # a failed unit that is watched is already an alert of its own row
    states += ["warn" for f in failed if f["unit"] not in names]
    return {
        "scope": raw.get("scope") if raw.get("scope") in SCOPES else "system",
        "error": error,
        "state": "unknown" if error else worst(states),
        "failed": failed,
        "watched": watched,
    }


def units_out(data: dict[str, Any] | None, error: str | None, at: float | None) -> dict[str, Any]:
    scopes = [scope_out(s) for s in _rows((data or {}).get("scopes"))]
    known = [s["state"] for s in scopes if not s["error"]]
    return {
        "state": worst(known) if known else "unknown",
        "checked_at": _iso(at),
        "error": error,
        "failed": sum(len(s["failed"]) for s in scopes),
        "down": sum(1 for s in scopes for w in s["watched"] if w["state"] == "alert"),
        "scopes": scopes,
    }


# --- disks ---------------------------------------------------------------------------


def btrfs_out(raw: dict[str, Any]) -> dict[str, Any]:
    def part(name: str) -> dict[str, Any]:
        p: dict[str, Any] = raw[name] if isinstance(raw.get(name), dict) else {}
        return {"used_bytes": _num(p.get("used_bytes")), "total_bytes": _num(p.get("total_bytes"))}

    errors: dict[str, Any] | None = raw["errors"] if isinstance(raw.get("errors"), dict) else None
    return {
        "data": part("data"),
        "metadata": part("metadata"),
        "unallocated_bytes": _num(raw.get("unallocated_bytes")),
        "errors": sum(int(v) for v in errors.values() if _num(v)) if errors is not None else None,
    }


def filesystem_out(raw: dict[str, Any], btrfs: list[dict[str, Any]]) -> dict[str, Any]:
    source = _text(raw.get("source"), 200) or ""
    device = source.rsplit("/", 1)[-1]
    own = next((b for b in btrfs if device in (b.get("devices") or [])), None)
    bt = btrfs_out(own) if own is not None else None
    pct = _num(raw.get("used_pct"))
    reasons: list[str] = []
    if pct is not None and pct >= ALERT_PCT:
        reasons.append("space_critical")
    elif pct is not None and pct >= WARN_PCT:
        reasons.append("space_low")
    if bt is not None:
        if bt["errors"]:
            reasons.append("btrfs_errors")
        meta, room = bt["metadata"], bt["unallocated_bytes"]
        if (
            meta["used_bytes"] is not None
            and meta["total_bytes"]
            and room is not None
            and meta["used_bytes"] / meta["total_bytes"] >= METADATA_FULL
            and room < METADATA_ROOM_BYTES
        ):
            reasons.append("metadata_low")
    if "space_critical" in reasons or "btrfs_errors" in reasons:
        state = "alert"
    elif reasons:
        state = "warn"
    else:
        state = "unknown" if pct is None else "ok"
    return {
        "source": source or None,
        "mount": _text(raw.get("mount"), 200),
        "mounts": [m for m in raw.get("mounts") or [] if isinstance(m, str)][:16],
        "fstype": _text(raw.get("fstype"), 16),
        "size_bytes": _num(raw.get("size_bytes")),
        "used_bytes": _num(raw.get("used_bytes")),
        "avail_bytes": _num(raw.get("avail_bytes")),
        "used_pct": pct,
        "btrfs": bt,
        "state": state,
        "reasons": reasons,
    }


ALERT_REASONS = frozenset(
    {"dead", "smart_failed", "critical_warning", "spare_low", "worn_out", "pending_sectors",
     "uncorrectable"}
)  # fmt: skip


def disk_reasons(raw: dict[str, Any]) -> list[str]:
    """Why a disk needs attention, worst first is not promised; see ALERT_REASONS."""
    smart = raw.get("smart") if isinstance(raw.get("smart"), dict) else None
    out: list[str] = []
    if raw.get("transport") == "nvme" and raw.get("state") not in (None, "live"):
        return ["dead"]
    if smart is None:
        return ["no_smart"]

    def over(key: str, limit: float = 0) -> bool:
        v = _num(smart.get(key))
        return v is not None and v > limit

    if smart.get("error"):
        out.append("unreadable")
    if smart.get("passed") is False:
        out.append("smart_failed")
    if over("critical_warning"):
        out.append("critical_warning")
    spare, floor = _num(smart.get("spare_pct")), _num(smart.get("spare_threshold_pct"))
    if spare is not None and floor is not None and spare <= floor:
        out.append("spare_low")
    used = _num(smart.get("percent_used"))
    if used is not None and used >= WEAR_ALERT_PCT:
        out.append("worn_out")
    elif used is not None and used >= WEAR_WARN_PCT:
        out.append("wear_high")
    if over("pending"):
        out.append("pending_sectors")
    if over("offline_uncorrectable"):
        out.append("uncorrectable")
    if over("reallocated"):
        out.append("reallocated")
    if over("media_errors") or over("reported_uncorrectable"):
        out.append("read_errors")
    temp = _num(raw.get("temp_c"))
    temp = temp if temp is not None else _num(smart.get("temp_c"))
    if temp is not None and temp >= (HOT_HDD_C if raw.get("rotational") else HOT_SSD_C):
        out.append("hot")
    return out


def disk_out(raw: dict[str, Any]) -> dict[str, Any]:
    smart = raw.get("smart") if isinstance(raw.get("smart"), dict) else None
    reasons = disk_reasons(raw)
    if ALERT_REASONS & set(reasons):
        state = "alert"
    elif reasons == ["no_smart"]:
        state = "unknown"
    else:
        state = "warn" if reasons else "ok"
    temp = _num(raw.get("temp_c"))
    out_smart: dict[str, Any] | None = None
    if smart is not None:
        out_smart = {k: smart.get(k) for k in SMART_KEYS}
        out_smart["checked_at"] = _iso(smart.get("checked_at"))
        out_smart["error"] = _text(smart.get("error"), 200)
        out_smart["firmware"] = _text(smart.get("firmware"), 40)
        out_smart["standby"] = smart.get("standby") is True
    size = _num(raw.get("size_bytes"))
    return {
        "name": _text(raw.get("name"), 40),
        # sysfs cuts a SATA model at 16 characters; SMART has the whole name
        "model": _text((smart or {}).get("model"), 80) or _text(raw.get("model"), 80),
        "transport": _text(raw.get("transport"), 12),
        "rotational": raw.get("rotational") if isinstance(raw.get("rotational"), bool) else None,
        "size_bytes": size or _num((smart or {}).get("capacity_bytes")),
        "mounted": raw.get("mounted") is True,
        "temp_c": temp if temp is not None else _num((smart or {}).get("temp_c")),
        "state": state,
        "reasons": reasons,
        "smart": out_smart,
    }


def disks_out(data: dict[str, Any] | None, error: str | None, at: float | None) -> dict[str, Any]:
    data = data or {}
    btrfs = _rows(data.get("btrfs"))
    filesystems = [filesystem_out(f, btrfs) for f in _rows(data.get("filesystems"))]
    disks = [disk_out(d) for d in _rows(data.get("disks"))]
    in_use = [f["state"] for f in filesystems] + [d["state"] for d in disks if d["mounted"]]
    return {
        "state": "unknown" if error or not (filesystems or disks) else worst(in_use),
        "checked_at": _iso(at),
        "error": error,
        "smart_at": _iso(data.get("smart_at")),
        # disks that hold no mounted file system and need attention: listed, not counted
        "unused_attention": sum(
            1 for d in disks if not d["mounted"] and d["state"] in ("warn", "alert")
        ),
        "filesystems": filesystems,
        "disks": disks,
    }


# --- the journal's errors --------------------------------------------------------------


def group_out(raw: dict[str, Any]) -> dict[str, Any]:
    return {
        "scope": _text(raw.get("scope"), 24),
        "source": _text(raw.get("source"), 128),
        "count": _num(raw.get("count")) or 0,
        "priority": _num(raw.get("priority")),
        "last_at": _iso(raw.get("last_at")),
        "last_message": _text(raw.get("last_message"), 200),
    }


def errors_out(
    data: dict[str, Any] | None, error: str | None, at: float | None, *, groups: bool = False
) -> dict[str, Any]:
    data = data or {}
    rows = [group_out(g) for g in _rows(data.get("groups"))]
    out: dict[str, Any] = {
        "checked_at": _iso(at),
        "error": error,
        "hours": _num(data.get("hours")) or 24,
        "entries": _num(data.get("entries")),
        "sources": _num(data.get("sources")),
        "truncated": data.get("truncated") is True,
    }
    if groups:
        out["data"] = rows
    else:
        top = sorted(rows, key=lambda g: -g["count"])[:TOP_SOURCES]
        out["top"] = [
            {"scope": g["scope"], "source": g["source"], "count": g["count"]} for g in top
        ]
    return out


def log_out(data: dict[str, Any]) -> dict[str, Any]:
    return {
        "scope": data.get("scope"),
        "unit": data.get("unit"),
        "lines": [
            {
                "at": _iso(line.get("at")),
                "priority": _num(line.get("priority")),
                "message": line.get("message") if isinstance(line.get("message"), str) else "",
            }
            for line in _rows(data.get("lines"))
        ],
    }


def machine_out(
    units: dict[str, Any], disks: dict[str, Any], errors: dict[str, Any]
) -> dict[str, Any]:
    stamps = [p["checked_at"] for p in (units, disks, errors) if p["checked_at"]]
    return {
        "checked_at": max(stamps) if stamps else None,
        "state": worst([units["state"], disks["state"]]),
        "units": units,
        "disks": disks,
        "errors": errors,
    }


def brief_machine(view: dict[str, Any]) -> dict[str, Any]:
    """What the morning brief says of the machine: verdicts, counts and names - no journal
    text (the brief is pushed)."""
    units, disks, errors = view["units"], view["disks"], view["errors"]
    watched = [w for s in units["scopes"] for w in s["watched"]]
    names = {w["unit"] for w in watched}
    root = next((f for f in disks["filesystems"] if f["mount"] == "/"), None)
    return {
        "state": view["state"],
        "units_down": [w["unit"] for w in watched if w["state"] == "alert"][:BRIEF_NAMES],
        "units_failed": [
            f["unit"] for s in units["scopes"] for f in s["failed"] if f["unit"] not in names
        ][:BRIEF_NAMES],
        "root_used_pct": root["used_pct"] if root else None,
        "disks": [
            {
                "name": d["name"],
                "model": d["model"],
                "state": d["state"],
                "mounted": d["mounted"],
                "reasons": d["reasons"],
            }
            for d in disks["disks"]
            if d["state"] in ("warn", "alert")
        ][:BRIEF_NAMES],
        "errors_24h": errors["entries"],
        "error_sources": [t["source"] for t in errors["top"]],
    }


# --- the service -----------------------------------------------------------------------


class _Part:
    __slots__ = ("at", "data", "error", "every_s", "timeout_s", "verb")

    def __init__(self, verb: str, every_s: float, timeout_s: float) -> None:
        self.verb, self.every_s, self.timeout_s = verb, every_s, timeout_s
        self.data: dict[str, Any] | None = None
        self.error: str | None = None
        self.at: float | None = None


class MachineService:
    def __init__(
        self,
        hub: EventHub | None,
        helper: HelperClient,
        *,
        units_s: float = 60.0,
        disks_s: float = 300.0,
        errors_s: float = 300.0,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._hub = hub
        self._helper = helper
        self._clock = clock
        self._parts = {
            "units": _Part("units.status", units_s, UNITS_TIMEOUT_S),
            "disks": _Part("disk.status", disks_s, DISKS_TIMEOUT_S),
            "errors": _Part("journal.errors", errors_s, ERRORS_TIMEOUT_S),
        }
        self._lock = asyncio.Lock()
        self._task: asyncio.Task[None] | None = None
        self._signature: Any = None
        # C2: told the units every time they were read (the timeline finds what changed)
        self.on_units: Callable[[dict[str, Any]], None] | None = None

    @property
    def polling(self) -> bool:
        return min(p.every_s for p in self._parts.values()) > 0

    async def _read(self, part: _Part) -> None:
        try:
            part.data = await self._helper.call(part.verb, timeout_s=part.timeout_s)
            part.error = None
        except HelperUnavailable:
            part.data, part.error = None, "helper_unavailable"
        except HelperFailed as exc:
            # an older helper does not know the verb: said as it is, the rest still shows
            part.data, part.error = (
                None,
                exc.code
                if exc.code == "unknown_verb"
                else (f"{part.verb}: {exc.message or exc.code}"[:200]),
            )
        part.at = self._clock()

    async def refresh(self, *, force: bool = False) -> None:
        """Read the parts that are due (all of them with `force`), then say so if the
        picture changed."""
        async with self._lock:
            now = self._clock()
            due = [
                p
                for p in self._parts.values()
                if force or p.at is None or (p.every_s > 0 and now - p.at >= p.every_s)
            ]
            if due:
                await asyncio.gather(*(self._read(p) for p in due))
            units = self._parts["units"]
            if self.on_units is not None and units in due and units.error is None:
                try:
                    self.on_units(units_out(units.data, None, units.at))
                except Exception:
                    log.exception("the units' listener failed")
        self._announce()

    def view(self) -> dict[str, Any]:
        u, d, e = self._parts["units"], self._parts["disks"], self._parts["errors"]
        return machine_out(
            units_out(u.data, u.error, u.at),
            disks_out(d.data, d.error, d.at),
            errors_out(e.data, e.error, e.at),
        )

    def _announce(self) -> None:
        view = self.view()
        disks = view["disks"]
        signature = (
            view["state"],
            view["units"]["state"],
            view["units"]["failed"],
            view["units"]["down"],
            disks["state"],
            disks["unused_attention"],
            tuple(
                (f["mount"], f["state"], round(f["used_pct"] or 0)) for f in disks["filesystems"]
            ),
            tuple((d["name"], d["state"], tuple(d["reasons"])) for d in disks["disks"]),
            view["errors"]["entries"],
            view["errors"]["sources"],
        )
        if signature != self._signature:
            first = self._signature is None
            self._signature = signature
            if self._hub is not None:
                self._hub.publish(
                    "machine.updated", {"state": view["state"], "updated_at": view["checked_at"]}
                )
            if not first:
                log.info(
                    "machine state changed",
                    extra={"state": view["state"], "units": view["units"]["state"],
                           "disks": view["disks"]["state"]},
                )  # fmt: skip

    async def snapshot(self, *, fresh: bool = False) -> dict[str, Any]:
        """The view; read first when asked to or when nothing was read yet."""
        if fresh or any(p.at is None for p in self._parts.values()):
            await self.refresh(force=fresh)
        return self.view()

    async def reread(self, name: str) -> dict[str, Any]:
        """One part read now (`units`, `disks`, `errors`), said if the picture changed;
        the view (C4: the disks after a SMART check)."""
        async with self._lock:
            await self._read(self._parts[name])
        self._announce()
        return self.view()

    async def errors(self, *, fresh: bool = False) -> dict[str, Any]:
        part = self._parts["errors"]
        if fresh or part.at is None:
            async with self._lock:
                await self._read(part)
            self._announce()
        return errors_out(part.data, part.error, part.at, groups=True)

    async def logs(self, scope: str, unit: str) -> dict[str, Any]:
        try:
            data = await self._helper.call(
                "journal.tail", arg=f"{scope}:{unit}", timeout_s=TAIL_TIMEOUT_S
            )
        except HelperUnavailable as exc:
            raise MachineError(
                "helper_unavailable", "the privileged helper is not reachable", 503
            ) from exc
        except HelperFailed as exc:
            if exc.code in ("unit_not_found", "bad_request"):
                raise MachineError(
                    "unit_not_found", "only a watched or a failed unit's journal can be read", 404
                ) from exc
            raise MachineError("helper_failed", exc.message or exc.code) from exc
        return log_out(data)

    async def start(self) -> None:
        if self._task is None and self.polling:
            self._task = asyncio.create_task(self._loop(), name="machine")

    async def close(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None

    async def _loop(self) -> None:
        tick = max(1.0, min(p.every_s for p in self._parts.values()) / 4)
        while True:
            try:
                await self.refresh()
            except Exception:
                log.exception("machine poll failed")
            await asyncio.sleep(tick)
