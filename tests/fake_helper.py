"""A fake of the privileged helper's socket (`delve-infra/bin/delve-helper`).

A threaded unix-socket server, so it answers both the TestClient's event loop and the
test's own. Answers come from `fixtures/system/helper-responses.json`; `llama.stop` and
`llama.start` flip the state (and, if given, the fake llama's /health). `llama.models` and
`llama.select` work on the recorded preset listing; a preset named in `crash` never comes
up: after `llama.start` the unit is in systemd's restart loop, one more restart per status
read.
"""

from __future__ import annotations

import copy
import json
import socketserver
import tempfile
import threading
from pathlib import Path
from typing import Any

from .fake_hermes import load_json
from .fake_llama import FakeLlama

MACHINE_VERBS = ("units.status", "disk.status", "journal.errors", "journal.tail")


class FakeHelper:
    def __init__(self, llama: FakeLlama | None = None) -> None:
        self.dir = Path(tempfile.mkdtemp(prefix="dh"))  # short: sun_path is 108 bytes
        self.path = self.dir / "helper.sock"
        self.responses: dict[str, Any] = load_json("system/helper-responses.json")
        self.state = "running"
        self.calls: list[str] = []
        self.fail: dict[str, tuple[str, str]] = {}  # verb -> (error code, message)
        self.silent: set[str] = set()  # verbs that never answer
        self.llama = llama
        self.start_to = "loading"  # the fake llama's /health right after llama.start
        self.incidents = "closed"  # agent.incidents answer: closed | detected | none
        self.jobs: list[dict[str, Any]] = []  # agent.cron.list (W2)
        # M: model presets
        listing = copy.deepcopy(self.responses["llama.models/presets"])
        self.presets: list[dict[str, Any]] = listing["models"]
        self.active: str | None = listing["active"]
        self.crash: set[str] = {"test-crash"}
        self.restarts = 0
        self.models_verb = True  # False: an older helper without llama.models
        # C1: the machine's state; tests change the three answers in place
        self.machine_verbs = True  # False: an older helper without them
        self.units: dict[str, Any] = copy.deepcopy(self.responses["units.status/ok"])
        self.disks: dict[str, Any] = copy.deepcopy(self.responses["disk.status/ok"])
        self.errors: dict[str, Any] = copy.deepcopy(self.responses["journal.errors/ok"])
        self.tail_units: set[str] = {"system:delve-backend.service"}
        # C2: pacman.log - the transactions the helper would read; False: an older helper
        self.pacman_verb = True
        self.transactions: list[dict[str, Any]] = copy.deepcopy(
            self.responses["pacman.log/ok"]["transactions"]
        )
        # C4: the actions; `host` is host.status (tests change it in place)
        self.host: dict[str, Any] = copy.deepcopy(self.responses["host.status/ok"])
        self.cache: dict[str, Any] = {"packages": 143, "bytes": 2265595166, "keep": 2}
        self.pacman_busy = False
        self.reboots = 0
        self.poweroffs = 0  # W2: host.poweroff; the two refuse each other once one waits
        self._server: socketserver.ThreadingUnixStreamServer | None = None

    def answer(self, verb: str, arg: str | None = None) -> dict[str, Any]:
        self.calls.append(verb if arg is None else f"{verb} {arg}")
        if verb in self.fail:
            code, msg = self.fail[verb]
            return {"ok": False, "error": code, "message": msg}
        if verb == "llama.stop":
            self.state = "stopped"
            if self.llama is not None:
                self.llama.health = "gone"
        elif verb == "llama.start":
            self.restarts = 0
            if self.active in self.crash:
                self.state = "auto-restart"
                if self.llama is not None:
                    self.llama.health = "gone"
            else:
                self.state = "running"
                if self.llama is not None:
                    self.llama.health = self.start_to
                    self._load(self.llama)
        if verb in ("llama.models", "llama.select") and not self.models_verb:
            return {"ok": False, "error": "unknown_verb", "message": "unknown verb"}
        if verb == "llama.models":
            data = {"active": self.active, "models": copy.deepcopy(self.presets)}
        elif verb == "llama.select":
            row = next((m for m in self.presets if m["name"] == arg), None)
            if row is None:
                return {"ok": False, "error": "unknown_model", "message": f"no preset {arg}"}
            if not row["usable"]:
                return {"ok": False, "error": "model_not_usable",
                        "message": f"preset {arg}: {row['reason']}"}  # fmt: skip
            data = {"active": arg, "previous": self.active, "model": dict(row)}
            self.active = arg
        elif verb == "llama.status" and self.state == "auto-restart":
            data = {**self.responses["llama.status/auto-restart"], "restarts": self.restarts}
            self.restarts += 1
        elif verb in ("llama.status", "llama.stop", "llama.start"):
            data = self.responses[
                "llama.status/auto-restart"
                if self.state == "auto-restart"
                else f"llama.status/{self.state}"
            ]
        elif verb == "hermes.status":
            data = self.responses["hermes.status/running"]
        elif verb == "gpu.status":
            data = self.responses[f"gpu.status/{self.state}"]
        elif verb == "host.status":
            data = copy.deepcopy(self.host)
        elif verb == "hermes.restart":
            data = self.responses["hermes.status/running"]
        elif verb == "smart.refresh":
            before = self.disks.get("smart_at")
            # the summary is written at once here: the next disk.status has a newer one
            self.disks["smart_at"] = (before or 1_796_000_000) + 600
            data = {"started": True, "smart_at": before}
        elif verb == "pacman.cache_status":
            data = {**self.cache, "busy": self.pacman_busy}
        elif verb in ("pacman.cache_clean", "host.reboot", "host.poweroff") and self.pacman_busy:
            return {"ok": False, "error": "busy", "message": "pacman is running"}
        elif verb == "host.reboot" and self.poweroffs:
            return {"ok": False, "error": "busy", "message": "a power-off is on its way"}
        elif verb == "host.poweroff" and self.reboots:
            return {"ok": False, "error": "busy", "message": "a reboot is on its way"}
        elif verb == "pacman.cache_clean":
            data = {"removed": self.cache["packages"], "bytes": self.cache["bytes"], "left": 0}
            self.cache.update(packages=0, bytes=0)
        elif verb == "host.reboot":
            self.reboots += 1
            data = {"in_s": 10 if self.reboots == 1 else None, "already": self.reboots > 1}
        elif verb == "host.poweroff":
            self.poweroffs += 1
            data = {"in_s": 10 if self.poweroffs == 1 else None, "already": self.poweroffs > 1}
        elif verb == "agent.incidents":
            data = self.responses[f"agent.incidents/{self.incidents}"]
        elif verb == "pacman.log":
            if not self.pacman_verb:
                return {"ok": False, "error": "unknown_verb", "message": "unknown verb"}
            since = int(arg or 0)
            data = {"since": since, "running": False, "truncated": False,
                    "transactions": [copy.deepcopy(t) for t in self.transactions
                                     if t["started_at"] > since]}  # fmt: skip
        elif verb in MACHINE_VERBS and not self.machine_verbs:
            return {"ok": False, "error": "unknown_verb", "message": "unknown verb"}
        elif verb == "units.status":
            data = copy.deepcopy(self.units)
        elif verb == "disk.status":
            data = copy.deepcopy(self.disks)
        elif verb == "journal.errors":
            data = copy.deepcopy(self.errors)
        elif verb == "journal.tail":
            if arg not in self.tail_units:
                return {"ok": False, "error": "unit_not_found",
                        "message": "the unit is neither watched nor failed"}  # fmt: skip
            scope, unit = str(arg).split(":", 1)
            data = {**self.responses["journal.tail/ok"], "scope": scope, "unit": unit}
        elif verb == "agent.cron.list":
            data = {"jobs": [dict(j) for j in self.jobs]}
        elif verb in ("agent.cron.pause", "agent.cron.resume", "agent.cron.run"):
            job = next((j for j in self.jobs if j["id"] == arg), None)
            if job is None:
                return {"ok": False, "error": "failed", "message": "Job not found"}
            if verb != "agent.cron.run":
                paused = verb.endswith("pause")
                job.update(state="paused" if paused else "scheduled", enabled=not paused)
            data = {"job_id": arg, "action": verb.rsplit(".", 1)[1]}
        else:
            return {"ok": False, "error": "unknown_verb", "message": "unknown verb"}
        return {"ok": True, "verb": verb, "data": data}

    def _load(self, llama: FakeLlama) -> None:
        """The fake llama answers /props for the preset that was just started."""
        row = next((m for m in self.presets if m["name"] == self.active), None)
        if row is None or not row.get("file"):
            return
        props = copy.deepcopy(llama.props)
        props["model_path"] = f"/home/operator/models/{row['file']}"
        props["default_generation_settings"]["n_ctx"] = row["ctx"]
        props["modalities"] = {**(props.get("modalities") or {}), "vision": row["vision"]}
        llama.props = props

    def start(self) -> FakeHelper:
        fake = self

        class Handler(socketserver.StreamRequestHandler):
            def handle(self) -> None:
                line = self.rfile.readline(2048)
                try:
                    req = json.loads(line)
                    verb, arg = req["verb"], req.get("arg")
                except (ValueError, KeyError, TypeError):
                    out = {"ok": False, "error": "bad_request", "message": "bad"}
                else:
                    if verb in fake.silent:
                        fake.calls.append(verb)
                        threading.Event().wait(5)
                        return
                    out = fake.answer(verb, arg)
                self.wfile.write(json.dumps(out).encode() + b"\n")

        self._server = socketserver.ThreadingUnixStreamServer(str(self.path), Handler)
        self._server.daemon_threads = True
        threading.Thread(target=self._server.serve_forever, daemon=True).start()
        return self

    def stop(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
        self.path.unlink(missing_ok=True)
