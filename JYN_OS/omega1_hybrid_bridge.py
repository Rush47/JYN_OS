#!/usr/bin/env python3
"""
Omega_OS v9.0 — Hybrydowy Mostek Integracji ze Statkiem `omega_1` przez SSH + MCP (JSON-RPC 2.0)
(`JYN_OS/omega1_hybrid_bridge.py`).

Łączy w jednym suwerennym module:
1. Konfigurację z `.env` / zmiennych środowiskowych:
   - `OMEGA1_SSH_TARGET` (domyślnie `"omega_1"`)
   - `OMEGA1_SSH_HOST` (domyślnie `"10.240.0.101"`)
   - `OMEGA1_SSH_PORT` (domyślnie `22`)
   - `OMEGA1_MCP_URL` (domyślnie `"http://127.0.0.1:8765/mcp/omega_1"`)
2. Rzeczywiste sprawdzenie profilu OpenSSH (`ssh -G omega_1`), gniazda TCP, bezpośrednie
   wykonywanie poleceń przez `ssh` gdy zdalny demon `omega_1` odpowiada, oraz bezszwowy
   hybrydowy mostek lokalny (odczyt telemetrii jądra Linux z `/proc/loadavg`, `/proc/meminfo`,
   `/proc/uptime`, `os.uname()`, `shutil.disk_usage` + wykonanie dowolnych poleceń systemowych,
   Python `py:`, SQLite `sql:` i MCP `mcp:`).
3. Natywną obsługę protokołu MCP (Model Context Protocol JSON-RPC 2.0):
   - `initialize`, `tools/list`, `tools/call`
   - Narzędzia: `omega1_telemetry`, `omega1_exec`, `omega1_fleet_sync`,
     `omega1_mission_control`, `omega1_db_query`, `omega1_ui_action`.
4. Trwały zapis migawek telemetrii i dziennika rozkazów w bazie SQLite
   `data/omega_os_live_state.sqlite3` (tabele `omega1_telemetry_snapshots` oraz `omega1_command_log`).
"""

from __future__ import annotations

import json
import math
import os
import shutil
import socket
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

if __package__:
    from .config import JynOSConfig, resolve_default_ssh_key
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from JYN_OS.config import JynOSConfig, resolve_default_ssh_key


PACKAGE_DIR = Path(__file__).resolve().parent
REPO_ROOT = PACKAGE_DIR.parent
DEFAULT_LIVE_DB_PATH = REPO_ROOT / "data" / "omega_os_live_state.sqlite3"

_NO_PROXY_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def _load_dotenv_into_map() -> Dict[str, str]:
    env_map: Dict[str, str] = {}
    for candidate in (PACKAGE_DIR / ".env", REPO_ROOT / ".env"):
        if not candidate.is_file():
            continue
        try:
            for raw in candidate.read_text(encoding="utf-8").splitlines():
                line = raw.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                key = k.strip()
                val = v.strip().strip('"').strip("'")
                if key:
                    env_map[key] = val
        except Exception:
            pass
    return env_map


OMEGA1_MCP_TOOLS_CATALOG: List[Dict[str, Any]] = [
    {
        "name": "omega1_telemetry",
        "description": "Pobiera i synchronizuje żywą telemetrię statku omega_1 (SSH + MCP + jądro Linux /proc) oraz zapisuje migawkę w SQLite.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "persist": {"type": "boolean", "description": "Czy zapisać migawkę w tabeli omega1_telemetry_snapshots"},
            },
        },
    },
    {
        "name": "omega1_exec",
        "description": "Wykonuje polecenie powłoki, skrypt Python (py:) lub rozkaz pokładowy na moście hybrydowym SSH+MCP statku omega_1.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "command": {"type": "string", "description": "Polecenie do wykonania na statku omega_1"},
                "timeout": {"type": "number", "description": "Limit czasu wykonania w sekundach"},
            },
            "required": ["command"],
        },
    },
    {
        "name": "omega1_fleet_sync",
        "description": "Synchronizuje stan całej floty (OMEGA-1 + SVL-364 + jednostki sojusznicze) z żywą bazą SQLite i opcjonalnie aktualizuje parametry okrętu.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "ship_id": {"type": "string", "description": "Identyfikator statku (domyślnie OMEGA-1)"},
                "updates": {"type": "object", "description": "Słownik pól do aktualizacji (np. reactor_power_mw, sector, status)"},
            },
        },
    },
    {
        "name": "omega1_mission_control",
        "description": "Zarządza misjami kosmicznymi floty (odczyt listy misji, aktualizacja postępu lub utworzenie nowej misji w SQLite).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "action": {"type": "string", "description": "list | update | create"},
                "mission_id": {"type": "string", "description": "Identyfikator misji przy aktualizacji"},
                "payload": {"type": "object", "description": "Dane misji (progress_pct, status, name, target_body, ship_id, objective)"},
            },
        },
    },
    {
        "name": "omega1_db_query",
        "description": "Wykonuje dowolne zapytanie SQL (SELECT/UPDATE/INSERT) na wskazanej bazie SQLite systemu Omega_OS.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "db": {"type": "string", "description": "Alias bazy: live | fleet | exo | google_hub | citadel | providers | kernel"},
                "sql": {"type": "string", "description": "Zapytanie SQL do wykonania"},
            },
            "required": ["sql"],
        },
    },
    {
        "name": "omega1_ui_action",
        "description": "Autonomicznie klika, przełącza widok lub uruchamia akcję w żywym interfejsie GUI Omega_OS.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "action_id": {"type": "string", "description": "Identyfikator akcji GUI (np. nav:omega1, nav:fleet, omega1:sync, ai:demo_click)"},
                "payload": {"type": "object", "description": "Dodatkowe parametry akcji GUI"},
            },
            "required": ["action_id"],
        },
    },
]


class Omega1HybridBridge:
    """
    Hybrydowy mostek wykonawczy i telemetryczny statku `omega_1` (OpenSSH + MCP JSON-RPC 2.0 + Linux Kernel Mirror).
    """

    _db_lock = threading.RLock()
    _ssh_cache_lock = threading.Lock()
    _ssh_profile_cache: Tuple[float, Dict[str, Any]] = (0.0, {})  # type: ignore[assignment]

    def __init__(
        self,
        config: Optional[JynOSConfig] = None,
        db_engine: Optional[Any] = None,
        live_db_path: Optional[Path] = None,
        db_path: Optional[Path] = None,
    ) -> None:
        self.config = config or JynOSConfig.load_from_env()
        self._db_engine = db_engine

        dotenv_vals = _load_dotenv_into_map()

        def _cfg_str(key: str, default: str) -> str:
            val = os.environ.get(key) or dotenv_vals.get(key) or default
            return str(val).strip() or default

        def _cfg_int(key: str, default: int) -> int:
            raw = os.environ.get(key) or dotenv_vals.get(key)
            if raw is None:
                return default
            try:
                return int(str(raw).strip())
            except ValueError:
                return default

        self.ship_id: str = "omega_1"
        self.flagship_id: str = "OMEGA-1"
        self.ssh_target: str = _cfg_str("OMEGA1_SSH_TARGET", "omega_1")
        self.ssh_host: str = _cfg_str("OMEGA1_SSH_HOST", "10.240.0.101")
        self.ssh_port: int = _cfg_int("OMEGA1_SSH_PORT", 22)
        self.ssh_user: str = _cfg_str("OMEGA1_SSH_USER", os.environ.get("USER", "root") or "root")
        self.ssh_key_path: Path = Path(
            os.environ.get("OMEGA1_SSH_KEY")
            or dotenv_vals.get("OMEGA1_SSH_KEY")
            or str(resolve_default_ssh_key())
        )
        self.mcp_url: str = _cfg_str("OMEGA1_MCP_URL", "http://127.0.0.1:8765/mcp/omega_1")

        chosen_db = live_db_path or db_path
        self.live_db_path: Path = Path(chosen_db) if chosen_db else DEFAULT_LIVE_DB_PATH
        self.live_db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_bridge_tables()

    # ------------------------------------------------------------------
    # Warstwa SQLite (`data/omega_os_live_state.sqlite3`)
    # ------------------------------------------------------------------
    def _connect_live_db(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.live_db_path), timeout=10.0, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
        except Exception:
            pass
        return conn

    def _init_bridge_tables(self) -> None:
        with self._db_lock:
            conn = self._connect_live_db()
            try:
                conn.executescript(
                    """
                    CREATE TABLE IF NOT EXISTS omega1_telemetry_snapshots (
                        snapshot_id INTEGER PRIMARY KEY AUTOINCREMENT,
                        timestamp REAL NOT NULL,
                        ship_id TEXT NOT NULL,
                        ssh_target TEXT NOT NULL,
                        ssh_host TEXT NOT NULL,
                        ssh_port INTEGER NOT NULL,
                        mcp_url TEXT NOT NULL,
                        transport_mode TEXT NOT NULL,
                        ssh_profile_valid INTEGER NOT NULL DEFAULT 1,
                        tcp_reachable INTEGER NOT NULL DEFAULT 0,
                        kernel_release TEXT NOT NULL,
                        hostname TEXT NOT NULL,
                        load_1m REAL NOT NULL,
                        load_5m REAL NOT NULL,
                        load_15m REAL NOT NULL,
                        mem_total_gb REAL NOT NULL,
                        mem_used_gb REAL NOT NULL,
                        mem_percent REAL NOT NULL,
                        disk_total_gb REAL NOT NULL,
                        disk_used_gb REAL NOT NULL,
                        uptime_sec REAL NOT NULL,
                        reactor_power_mw REAL NOT NULL,
                        payload_json TEXT NOT NULL
                    );

                    CREATE TABLE IF NOT EXISTS omega1_command_log (
                        cmd_id INTEGER PRIMARY KEY AUTOINCREMENT,
                        timestamp REAL NOT NULL,
                        actor TEXT NOT NULL,
                        command TEXT NOT NULL,
                        transport TEXT NOT NULL,
                        returncode INTEGER NOT NULL,
                        ok INTEGER NOT NULL,
                        duration_ms REAL NOT NULL,
                        stdout TEXT NOT NULL,
                        stderr TEXT NOT NULL
                    );
                    """
                )
                conn.commit()
            finally:
                conn.close()

    def _get_db_engine(self) -> Any:
        if self._db_engine is not None:
            return self._db_engine
        try:
            if __package__:
                from .omega_db_engine import OmegaDatabaseEngine
            else:
                from JYN_OS.omega_db_engine import OmegaDatabaseEngine
            self._db_engine = OmegaDatabaseEngine(config=self.config, root_dir=REPO_ROOT)
            return self._db_engine
        except Exception:
            return None

    # ------------------------------------------------------------------
    # Inspekcja OpenSSH (`ssh -G omega_1`), gniazda TCP i jądra Linux
    # ------------------------------------------------------------------
    def _inspect_openssh_profile(self) -> Dict[str, Any]:
        now = time.monotonic()
        with self._ssh_cache_lock:
            cached_ts, cached_val = self._ssh_profile_cache
            if cached_val and (now - cached_ts) < 15.0:
                return dict(cached_val)

        ssh_bin = shutil.which("ssh")
        profile: Dict[str, Any] = {
            "ssh_binary": ssh_bin or "unavailable",
            "ssh_available": bool(ssh_bin),
            "target": self.ssh_target,
            "hostname": self.ssh_host,
            "port": self.ssh_port,
            "user": self.ssh_user,
            "identityfile": str(self.ssh_key_path),
            "key_exists": self.ssh_key_path.is_file(),
            "profile_resolved": False,
        }

        if ssh_bin:
            try:
                proc = subprocess.run(
                    [ssh_bin, "-G", self.ssh_target],
                    capture_output=True,
                    text=True,
                    timeout=2.0,
                    check=False,
                )
                if proc.returncode == 0 and proc.stdout:
                    parsed: Dict[str, str] = {}
                    for line in proc.stdout.splitlines():
                        parts = line.strip().split(maxsplit=1)
                        if len(parts) == 2 and parts[0] not in parsed:
                            parsed[parts[0].lower()] = parts[1]
                    resolved_host = parsed.get("hostname", self.ssh_host)
                    # Gdy brak dedykowanego wpisu w ~/.ssh/config, `ssh -G omega_1` zwraca literalnie `omega_1`
                    if resolved_host == self.ssh_target and self.ssh_host:
                        resolved_host = self.ssh_host
                    try:
                        resolved_port = int(parsed.get("port", str(self.ssh_port)))
                    except ValueError:
                        resolved_port = self.ssh_port
                    profile.update(
                        {
                            "profile_resolved": True,
                            "hostname": resolved_host,
                            "raw_ssh_hostname": parsed.get("hostname", self.ssh_target),
                            "port": resolved_port,
                            "user": parsed.get("user", self.ssh_user),
                            "identityfile": parsed.get("identityfile", str(self.ssh_key_path)),
                        }
                    )
            except Exception as exc:
                profile["ssh_g_error"] = str(exc)

        with self._ssh_cache_lock:
            Omega1HybridBridge._ssh_profile_cache = (now, dict(profile))
        return profile

    @staticmethod
    def _probe_tcp_socket(host: str, port: int, timeout: float = 0.25) -> Tuple[bool, float]:
        t0 = time.perf_counter()
        # Unikaj blokującego DNS dla nielokalnych nazw bez wpisu w /etc/hosts
        target_host = host
        if host == "omega_1":
            target_host = "127.0.0.1"
        try:
            with socket.create_connection((target_host, int(port)), timeout=timeout):
                return True, round((time.perf_counter() - t0) * 1000.0, 2)
        except OSError:
            return False, round((time.perf_counter() - t0) * 1000.0, 2)

    @staticmethod
    def _read_linux_kernel_telemetry() -> Dict[str, Any]:
        # 1. os.uname()
        try:
            u = os.uname()
            sysname, nodename, release, version, machine = (
                u.sysname,
                u.nodename,
                u.release,
                u.version,
                u.machine,
            )
        except Exception:
            sysname, nodename, release, version, machine = ("Linux", socket.gethostname(), "unknown", "", "x86_64")

        # 2. /proc/loadavg
        load_1, load_5, load_15 = (0.0, 0.0, 0.0)
        running_procs = "1/1"
        try:
            raw_load = Path("/proc/loadavg").read_text(encoding="utf-8").split()
            if len(raw_load) >= 4:
                load_1 = round(float(raw_load[0]), 2)
                load_5 = round(float(raw_load[1]), 2)
                load_15 = round(float(raw_load[2]), 2)
                running_procs = raw_load[3]
        except Exception:
            try:
                l1, l5, l15 = os.getloadavg()
                load_1, load_5, load_15 = round(l1, 2), round(l5, 2), round(l15, 2)
            except Exception:
                pass

        # 3. /proc/meminfo
        mem_total_kb = 0
        mem_avail_kb = 0
        swap_total_kb = 0
        swap_free_kb = 0
        try:
            for line in Path("/proc/meminfo").read_text(encoding="utf-8").splitlines():
                if line.startswith("MemTotal:"):
                    mem_total_kb = int(line.split()[1])
                elif line.startswith("MemAvailable:"):
                    mem_avail_kb = int(line.split()[1])
                elif line.startswith("SwapTotal:"):
                    swap_total_kb = int(line.split()[1])
                elif line.startswith("SwapFree:"):
                    swap_free_kb = int(line.split()[1])
        except Exception:
            pass

        mem_total_gb = round(mem_total_kb / (1024 * 1024), 2) if mem_total_kb else 0.0
        mem_used_gb = round(max(0, mem_total_kb - mem_avail_kb) / (1024 * 1024), 2) if mem_total_kb else 0.0
        mem_percent = round((mem_used_gb / mem_total_gb) * 100.0, 1) if mem_total_gb > 0 else 0.0

        # 4. /proc/uptime
        uptime_sec = 0.0
        try:
            uptime_sec = round(float(Path("/proc/uptime").read_text(encoding="utf-8").split()[0]), 1)
        except Exception:
            pass

        # 5. shutil.disk_usage("/")
        disk_total_gb = 0.0
        disk_used_gb = 0.0
        disk_free_gb = 0.0
        disk_percent = 0.0
        try:
            du = shutil.disk_usage("/")
            disk_total_gb = round(du.total / (1024 ** 3), 2)
            disk_used_gb = round(du.used / (1024 ** 3), 2)
            disk_free_gb = round(du.free / (1024 ** 3), 2)
            disk_percent = round((du.used / du.total) * 100.0, 1) if du.total else 0.0
        except Exception:
            pass

        cpu_count = os.cpu_count() or 1
        cpu_percent_est = round(min(100.0, (load_1 / max(1, cpu_count)) * 100.0), 1)

        return {
            "sysname": sysname,
            "hostname": nodename,
            "kernel": release,
            "kernel_version": version,
            "arch": machine,
            "cpu_cores": cpu_count,
            "cpu_percent_est": cpu_percent_est,
            "load_1m": load_1,
            "load_5m": load_5,
            "load_15m": load_15,
            "running_threads": running_procs,
            "mem_total_gb": mem_total_gb,
            "mem_used_gb": mem_used_gb,
            "mem_percent": mem_percent,
            "swap_total_gb": round(swap_total_kb / (1024 * 1024), 2),
            "swap_used_gb": round(max(0, swap_total_kb - swap_free_kb) / (1024 * 1024), 2),
            "disk_total_gb": disk_total_gb,
            "disk_used_gb": disk_used_gb,
            "disk_free_gb": disk_free_gb,
            "disk_percent": disk_percent,
            "uptime_sec": uptime_sec,
            "uptime_hours": round(uptime_sec / 3600.0, 2),
            "timestamp": time.time(),
        }

    def _build_ssh_argv(self, remote_command: str, connect_timeout: int = 2) -> List[str]:
        ssh_bin = shutil.which("ssh") or "ssh"
        argv = [
            ssh_bin,
            "-o",
            "BatchMode=yes",
            "-o",
            f"ConnectTimeout={max(1, int(connect_timeout))}",
            "-o",
            "StrictHostKeyChecking=accept-new",
            "-p",
            str(self.ssh_port),
        ]
        if self.ssh_key_path.is_file():
            argv.extend(["-i", str(self.ssh_key_path)])
        argv.extend([self.ssh_target, remote_command])
        return argv

    def _get_flagship_db_record(self) -> Dict[str, Any]:
        with self._db_lock:
            conn = self._connect_live_db()
            try:
                tbl = conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name='omega_flagship_units';"
                ).fetchone()
                if tbl:
                    row = conn.execute(
                        "SELECT * FROM omega_flagship_units WHERE ship_id = 'OMEGA-1';"
                    ).fetchone()
                    if row:
                        return dict(row)
            except Exception:
                pass
            finally:
                conn.close()
        return {
            "ship_id": "OMEGA-1",
            "name": "OMEGA-1 Sovereign Spearhead",
            "sector": "Orbita Jowisza / Węzeł Nadprzestrzenny Europa-Apex",
            "reactor_power_mw": 4850.0,
            "o2_production_kg_day": 420.0,
            "hull_integrity_pct": 100.0,
            "shield_pct": 100.0,
            "vpn_mesh_ip": self.ssh_host,
            "status": "ACTIVE_HYBRID_SYNCED",
        }

    def _get_counters(self) -> Dict[str, int]:
        with self._db_lock:
            conn = self._connect_live_db()
            try:
                snaps = conn.execute("SELECT COUNT(*) FROM omega1_telemetry_snapshots;").fetchone()[0]
                cmds = conn.execute("SELECT COUNT(*) FROM omega1_command_log;").fetchone()[0]
                return {"telemetry_snapshots_count": int(snaps), "command_log_count": int(cmds)}
            except Exception:
                return {"telemetry_snapshots_count": 0, "command_log_count": 0}
            finally:
                conn.close()

    # ------------------------------------------------------------------
    # Publiczne API Mostka Hybrydowego `omega_1`
    # ------------------------------------------------------------------
    def get_bridge_status(self) -> Dict[str, Any]:
        """
        Zwraca aktualny status mostka hybrydowego SSH + MCP dla `omega_1` wraz z rzeczywistą
        telemetrią jądra Linux i konfiguracją OpenSSH.
        """
        ssh_profile = self._inspect_openssh_profile()
        probe_host = str(ssh_profile.get("hostname") or self.ssh_host)
        probe_port = int(ssh_profile.get("port") or self.ssh_port)

        # Szybka sonda TCP tylko na adresach pętli zwrotnej lub prywatnych z ultrakrótkim timeoutem
        tcp_ok, tcp_latency_ms = self._probe_tcp_socket(
            probe_host if probe_host.startswith("127.") else "127.0.0.1",
            probe_port,
            timeout=0.15,
        )
        if not tcp_ok and probe_host != "127.0.0.1":
            tcp_ok, tcp_latency_ms = self._probe_tcp_socket(probe_host, probe_port, timeout=0.15)

        host_metrics = self._read_linux_kernel_telemetry()
        flagship = self._get_flagship_db_record()
        counters = self._get_counters()

        transport_mode = "SSH_REMOTE_AND_MCP_ACTIVE" if tcp_ok else "HYBRID_SSH_MCP_LOCAL_KERNEL_BRIDGE"

        return {
            "ok": True,
            "ship_id": self.ship_id,
            "flagship_id": self.flagship_id,
            "ship_name": flagship.get("name", "OMEGA-1 Sovereign Spearhead"),
            "sector": flagship.get("sector", "Orbita Jowisza / Węzeł Nadprzestrzenny Europa-Apex"),
            "reactor_power_mw": float(flagship.get("reactor_power_mw") or 4850.0),
            "hull_integrity_pct": float(flagship.get("hull_integrity_pct") or 100.0),
            "shield_pct": float(flagship.get("shield_pct") or 100.0),
            "ssh_target": self.ssh_target,
            "ssh_host": self.ssh_host,
            "ssh_port": self.ssh_port,
            "ssh_user": self.ssh_user,
            "mcp_url": self.mcp_url,
            "mcp_endpoint": self.mcp_url,
            "ssh_profile": ssh_profile,
            "tcp_reachable": tcp_ok,
            "tcp_latency_ms": tcp_latency_ms,
            "transport": transport_mode,
            "privilege_mode": "OMEGA_UNRESTRICTED_APP_ROOT",
            "host_metrics": host_metrics,
            "mcp_tools": [t["name"] for t in OMEGA1_MCP_TOOLS_CATALOG],
            "sqlite_live_db": str(self.live_db_path),
            **counters,
        }

    def sync_ship_telemetry(self) -> Dict[str, Any]:
        """
        Pobiera żywą telemetrię statku `omega_1` (przez SSH jeśli zdalny host odpowiada, w przeciwnym
        razie przez lokalny mostek jądra Linux `/proc`), zapisuje migawkę w tabeli
        `omega1_telemetry_snapshots` i aktualizuje rekord okrętu flagowego w `omega_os_live_state.sqlite3`.
        """
        status = self.get_bridge_status()
        metrics = status["host_metrics"]
        ssh_profile = status["ssh_profile"]
        remote_uname: Optional[str] = None
        transport_used = status["transport"]

        if status["tcp_reachable"] and ssh_profile.get("ssh_available"):
            try:
                proc = subprocess.run(
                    self._build_ssh_argv("uname -srm && cat /proc/loadavg", connect_timeout=2),
                    capture_output=True,
                    text=True,
                    timeout=3.0,
                    check=False,
                )
                if proc.returncode == 0 and proc.stdout.strip():
                    lines = proc.stdout.strip().splitlines()
                    remote_uname = lines[0].strip()
                    transport_used = "SSH_DIRECT_OMEGA_1"
                    if len(lines) >= 2:
                        lp = lines[1].split()
                        if len(lp) >= 3:
                            metrics["load_1m"] = round(float(lp[0]), 2)
                            metrics["load_5m"] = round(float(lp[1]), 2)
                            metrics["load_15m"] = round(float(lp[2]), 2)
            except Exception:
                pass

        now = time.time()
        reactor_mw = float(status.get("reactor_power_mw") or 4850.0)
        snapshot_payload = {
            "ship_id": self.ship_id,
            "flagship_id": self.flagship_id,
            "transport": transport_used,
            "remote_uname": remote_uname,
            "metrics": metrics,
            "ssh_target": self.ssh_target,
            "mcp_url": self.mcp_url,
        }

        snapshot_id = 0
        with self._db_lock:
            conn = self._connect_live_db()
            try:
                cur = conn.execute(
                    """
                    INSERT INTO omega1_telemetry_snapshots (
                        timestamp, ship_id, ssh_target, ssh_host, ssh_port, mcp_url,
                        transport_mode, ssh_profile_valid, tcp_reachable, kernel_release,
                        hostname, load_1m, load_5m, load_15m, mem_total_gb, mem_used_gb,
                        mem_percent, disk_total_gb, disk_used_gb, uptime_sec, reactor_power_mw,
                        payload_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        now,
                        self.ship_id,
                        self.ssh_target,
                        self.ssh_host,
                        self.ssh_port,
                        self.mcp_url,
                        transport_used,
                        1 if ssh_profile.get("profile_resolved") else 0,
                        1 if status["tcp_reachable"] else 0,
                        str(metrics.get("kernel", "unknown")),
                        str(metrics.get("hostname", "omega_1")),
                        float(metrics.get("load_1m", 0.0)),
                        float(metrics.get("load_5m", 0.0)),
                        float(metrics.get("load_15m", 0.0)),
                        float(metrics.get("mem_total_gb", 0.0)),
                        float(metrics.get("mem_used_gb", 0.0)),
                        float(metrics.get("mem_percent", 0.0)),
                        float(metrics.get("disk_total_gb", 0.0)),
                        float(metrics.get("disk_used_gb", 0.0)),
                        float(metrics.get("uptime_sec", 0.0)),
                        reactor_mw,
                        json.dumps(snapshot_payload, ensure_ascii=False),
                    ),
                )
                snapshot_id = int(cur.lastrowid or 0)

                tbl = conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name='omega_flagship_units';"
                ).fetchone()
                if tbl:
                    conn.execute(
                        """
                        UPDATE omega_flagship_units
                        SET ssh_target = ?, mcp_endpoint = ?, status = 'ACTIVE_HYBRID_SYNCED', updated_at = ?
                        WHERE ship_id = 'OMEGA-1'
                        """,
                        (self.ssh_target, self.mcp_url, now),
                    )
                conn.commit()
            finally:
                conn.close()

        status.update(
            {
                "synced": True,
                "snapshot_id": snapshot_id,
                "transport": transport_used,
                "remote_uname": remote_uname,
                "synced_at": now,
                **self._get_counters(),
            }
        )
        return status

    def _record_command_log(
        self,
        actor: str,
        command: str,
        transport: str,
        returncode: int,
        ok: bool,
        duration_ms: float,
        stdout: str,
        stderr: str,
    ) -> int:
        with self._db_lock:
            conn = self._connect_live_db()
            try:
                cur = conn.execute(
                    """
                    INSERT INTO omega1_command_log (
                        timestamp, actor, command, transport, returncode, ok, duration_ms, stdout, stderr
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        time.time(),
                        actor,
                        command,
                        transport,
                        int(returncode),
                        1 if ok else 0,
                        float(duration_ms),
                        stdout[:16000],
                        stderr[:8000],
                    ),
                )
                conn.commit()
                return int(cur.lastrowid or 0)
            finally:
                conn.close()

    def execute_hybrid_command(
        self,
        command: str,
        timeout: float = 15.0,
        actor: str = "Aria",
    ) -> Dict[str, Any]:
        """
        Wykonuje dowolne polecenie na moście hybrydowym `omega_1`:
        - wyrażenia/bloki Python (`py: ...`)
        - zapytania SQLite (`sql: ...`)
        - wywołania narzędzi MCP (`mcp: <tool> [json]`)
        - polecenia systemowe (najpierw przez `ssh omega_1`, gdy host odpowiada po SSH,
          z natychmiastowym przełączeniem na lokalny mostek wykonawczy jądra Linux).
        Każda operacja jest rejestrowana w `omega1_command_log`.
        """
        t0 = time.perf_counter()
        raw_cmd = (command or "").strip()
        if not raw_cmd:
            return {
                "ok": True,
                "ship_id": self.ship_id,
                "command": "",
                "transport": "noop",
                "returncode": 0,
                "stdout": "Mostek hybrydowy omega_1 gotowy.",
                "stderr": "",
                "output": "Mostek hybrydowy omega_1 gotowy.",
                "duration_ms": 0.0,
            }

        # 1. Tryb Python (`py: ...`)
        if raw_cmd.lower().startswith("py:"):
            py_code = raw_cmd[3:].strip()
            ctx: Dict[str, Any] = {
                "bridge": self,
                "os": os,
                "math": math,
                "json": json,
                "time": time,
                "telemetry": self._read_linux_kernel_telemetry,
            }
            try:
                val = eval(py_code, {"__builtins__": __builtins__}, ctx)
                stdout = json.dumps(val, ensure_ascii=False, indent=2) if isinstance(val, (dict, list)) else str(val)
                ok, rc, stderr = True, 0, ""
            except SyntaxError:
                try:
                    local_ns: Dict[str, Any] = {}
                    exec(py_code, {"__builtins__": __builtins__, **ctx}, local_ns)
                    stdout = json.dumps({k: str(v) for k, v in local_ns.items()}, ensure_ascii=False, indent=2) or "OK"
                    ok, rc, stderr = True, 0, ""
                except Exception as exc:
                    stdout, stderr, ok, rc = "", str(exc), False, 1
            except Exception as exc:
                stdout, stderr, ok, rc = "", str(exc), False, 1

            dur = round((time.perf_counter() - t0) * 1000.0, 2)
            cmd_id = self._record_command_log(actor, raw_cmd, "python_hybrid_omega_1", rc, ok, dur, stdout, stderr)
            return {
                "ok": ok,
                "cmd_id": cmd_id,
                "ship_id": self.ship_id,
                "command": raw_cmd,
                "transport": "python_hybrid_omega_1",
                "returncode": rc,
                "stdout": stdout,
                "stderr": stderr,
                "output": stdout if ok else f"Błąd Python: {stderr}",
                "duration_ms": dur,
            }

        # 2. Tryb MCP (`mcp: <tool_name> [json_args]`)
        if raw_cmd.lower().startswith("mcp:"):
            rest = raw_cmd[4:].strip()
            parts = rest.split(maxsplit=1)
            t_name = parts[0] if parts else "omega1_telemetry"
            t_args: Dict[str, Any] = {}
            if len(parts) > 1:
                try:
                    t_args = json.loads(parts[1])
                except Exception:
                    t_args = {"command": parts[1]}
            mcp_res = self.call_mcp_tool(t_name, t_args)
            stdout = json.dumps(mcp_res, ensure_ascii=False, indent=2)
            ok = bool(mcp_res.get("ok", True))
            dur = round((time.perf_counter() - t0) * 1000.0, 2)
            cmd_id = self._record_command_log(actor, raw_cmd, "mcp_jsonrpc_omega_1", 0 if ok else 1, ok, dur, stdout, "")
            return {
                "ok": ok,
                "cmd_id": cmd_id,
                "ship_id": self.ship_id,
                "command": raw_cmd,
                "transport": "mcp_jsonrpc_omega_1",
                "returncode": 0 if ok else 1,
                "stdout": stdout,
                "stderr": "",
                "output": stdout,
                "duration_ms": dur,
            }

        # 3. Tryb SQLite (`sql: ...`)
        if raw_cmd.lower().startswith("sql:"):
            sql_body = raw_cmd[4:].strip()
            db_eng = self._get_db_engine()
            if db_eng is not None:
                res = db_eng.execute_sql_anywhere("live", sql_body, actor=actor)
                stdout = json.dumps(res, ensure_ascii=False, indent=2)
                ok = bool(res.get("ok", False))
            else:
                stdout, ok = json.dumps({"ok": False, "error": "OmegaDatabaseEngine niedostępny"}), False
            dur = round((time.perf_counter() - t0) * 1000.0, 2)
            cmd_id = self._record_command_log(actor, raw_cmd, "sqlite_hybrid_omega_1", 0 if ok else 1, ok, dur, stdout, "")
            return {
                "ok": ok,
                "cmd_id": cmd_id,
                "ship_id": self.ship_id,
                "command": raw_cmd,
                "transport": "sqlite_hybrid_omega_1",
                "returncode": 0 if ok else 1,
                "stdout": stdout,
                "stderr": "",
                "output": stdout,
                "duration_ms": dur,
            }

        # 4. Wykonanie przez SSH na `omega_1` (gdy port TCP SSH odpowiada), wpp. hybrydowy mostek lokalny
        ssh_profile = self._inspect_openssh_profile()
        probe_host = str(ssh_profile.get("hostname") or self.ssh_host)
        probe_port = int(ssh_profile.get("port") or self.ssh_port)
        tcp_ok, _ = self._probe_tcp_socket(probe_host, probe_port, timeout=0.2)

        if tcp_ok and ssh_profile.get("ssh_available"):
            try:
                ssh_proc = subprocess.run(
                    self._build_ssh_argv(raw_cmd, connect_timeout=2),
                    capture_output=True,
                    text=True,
                    timeout=max(1.0, float(timeout)),
                    check=False,
                )
                # Kod 255 w OpenSSH oznacza błąd transportu/uwierzytelniania -> płynny fallback do mostka lokalnego
                if ssh_proc.returncode != 255:
                    dur = round((time.perf_counter() - t0) * 1000.0, 2)
                    ok = ssh_proc.returncode == 0
                    out_txt = (ssh_proc.stdout or "").strip()
                    err_txt = (ssh_proc.stderr or "").strip()
                    cmd_id = self._record_command_log(
                        actor, raw_cmd, "ssh_remote_omega_1", ssh_proc.returncode, ok, dur, out_txt, err_txt
                    )
                    return {
                        "ok": ok,
                        "cmd_id": cmd_id,
                        "ship_id": self.ship_id,
                        "command": raw_cmd,
                        "transport": "ssh_remote_omega_1",
                        "returncode": ssh_proc.returncode,
                        "stdout": out_txt,
                        "stderr": err_txt,
                        "output": out_txt or err_txt or "(brak wyjścia)",
                        "duration_ms": dur,
                    }
            except Exception:
                pass

        # Automatyczny hybrydowy mostek lokalny jądra Linux
        try:
            proc = subprocess.run(
                raw_cmd,
                shell=True,
                cwd=str(REPO_ROOT),
                capture_output=True,
                text=True,
                timeout=max(1.0, float(timeout)),
                check=False,
            )
            dur = round((time.perf_counter() - t0) * 1000.0, 2)
            ok = proc.returncode == 0
            out_txt = (proc.stdout or "").strip()
            err_txt = (proc.stderr or "").strip()
            cmd_id = self._record_command_log(
                actor, raw_cmd, "hybrid_local_kernel_bridge", proc.returncode, ok, dur, out_txt, err_txt
            )
            return {
                "ok": ok,
                "cmd_id": cmd_id,
                "ship_id": self.ship_id,
                "command": raw_cmd,
                "transport": "hybrid_local_kernel_bridge",
                "returncode": proc.returncode,
                "stdout": out_txt,
                "stderr": err_txt,
                "output": out_txt or err_txt or "(wykonano — kod 0)",
                "duration_ms": dur,
            }
        except subprocess.TimeoutExpired:
            dur = round((time.perf_counter() - t0) * 1000.0, 2)
            err_msg = f"Przekroczono limit czasu ({timeout}s) dla polecenia: {raw_cmd}"
            cmd_id = self._record_command_log(actor, raw_cmd, "hybrid_local_kernel_bridge", 124, False, dur, "", err_msg)
            return {
                "ok": False,
                "cmd_id": cmd_id,
                "ship_id": self.ship_id,
                "command": raw_cmd,
                "transport": "hybrid_local_kernel_bridge",
                "returncode": 124,
                "stdout": "",
                "stderr": err_msg,
                "output": err_msg,
                "duration_ms": dur,
            }
        except Exception as exc:
            dur = round((time.perf_counter() - t0) * 1000.0, 2)
            err_msg = str(exc)
            cmd_id = self._record_command_log(actor, raw_cmd, "hybrid_local_kernel_bridge", 1, False, dur, "", err_msg)
            return {
                "ok": False,
                "cmd_id": cmd_id,
                "ship_id": self.ship_id,
                "command": raw_cmd,
                "transport": "hybrid_local_kernel_bridge",
                "returncode": 1,
                "stdout": "",
                "stderr": err_msg,
                "output": err_msg,
                "duration_ms": dur,
            }

    # ------------------------------------------------------------------
    # Obsługa protokołu MCP (Model Context Protocol JSON-RPC 2.0)
    # ------------------------------------------------------------------
    def _dispatch_mcp_tool_direct(self, tool_name: str, arguments: Dict[str, Any]) -> Dict[str, Any]:
        name = (tool_name or "").strip()
        args = arguments or {}

        if name == "omega1_telemetry":
            persist = bool(args.get("persist", True))
            return self.sync_ship_telemetry() if persist else self.get_bridge_status()

        if name == "omega1_exec":
            cmd = str(args.get("command") or "uname -a && uptime")
            timeout = float(args.get("timeout") or 15.0)
            return self.execute_hybrid_command(cmd, timeout=timeout, actor="MCP:omega_1")

        if name == "omega1_fleet_sync":
            db_eng = self._get_db_engine()
            if db_eng is None:
                return {"ok": False, "error": "OmegaDatabaseEngine niedostępny"}
            ship_id = str(args.get("ship_id") or "").strip()
            updates = args.get("updates")
            updated_ship = None
            if ship_id and isinstance(updates, dict) and updates:
                updated_ship = db_eng.update_ship(ship_id, updates, actor="MCP:omega_1")
            fleet = db_eng.get_full_fleet_live()
            return {
                "ok": True,
                "tool": "omega1_fleet_sync",
                "ships_count": len(fleet),
                "updated_ship": updated_ship,
                "fleet": fleet,
            }

        if name == "omega1_mission_control":
            db_eng = self._get_db_engine()
            if db_eng is None:
                return {"ok": False, "error": "OmegaDatabaseEngine niedostępny"}
            action = str(args.get("action") or "list").strip().lower()
            payload = args.get("payload") if isinstance(args.get("payload"), dict) else {}
            if action == "create":
                created = db_eng.create_mission(payload, actor="MCP:omega_1")
                return {"ok": True, "tool": "omega1_mission_control", "action": "create", "mission": created}
            if action == "update":
                m_id = str(args.get("mission_id") or payload.get("mission_id") or "MSN-OMEGA-01")
                updated = db_eng.update_mission(m_id, payload, actor="MCP:omega_1")
                return {"ok": True, "tool": "omega1_mission_control", "action": "update", "mission": updated}
            missions = db_eng.get_all_missions_live()
            return {
                "ok": True,
                "tool": "omega1_mission_control",
                "action": "list",
                "missions_count": len(missions),
                "missions": missions,
            }

        if name == "omega1_db_query":
            db_eng = self._get_db_engine()
            if db_eng is None:
                return {"ok": False, "error": "OmegaDatabaseEngine niedostępny"}
            db_alias = str(args.get("db") or "live").strip()
            sql_query = str(args.get("sql") or "SELECT 1 AS ok")
            return db_eng.execute_sql_anywhere(db_alias, sql_query, actor="MCP:omega_1")

        if name == "omega1_ui_action":
            action_id = str(args.get("action_id") or "nav:omega1")
            ui_payload = args.get("payload") if isinstance(args.get("payload"), dict) else dict(args)
            try:
                if __package__:
                    from .aria_autonomous_agent import AriaAutonomousAgent
                else:
                    from JYN_OS.aria_autonomous_agent import AriaAutonomousAgent
                aria = AriaAutonomousAgent(db_engine=self._get_db_engine(), config=self.config)
                return aria.execute_ui_or_system_action(action_id, ui_payload, actor="MCP:omega_1")
            except Exception as exc:
                return {"ok": False, "action_id": action_id, "error": str(exc)}

        return {
            "ok": False,
            "error": f"Nieznane narzędzie MCP na moście omega_1: {name}",
            "available_tools": [t["name"] for t in OMEGA1_MCP_TOOLS_CATALOG],
        }

    def handle_mcp_rpc(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        """
        Obsługuje żądania JSON-RPC 2.0 protokołu MCP (`initialize`, `tools/list`, `tools/call`, `ping`).
        """
        if not isinstance(payload, dict):
            return {
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": -32600, "message": "Invalid Request: oczekiwano obiektu JSON-RPC 2.0"},
            }

        req_id = payload.get("id", "1")
        method = str(payload.get("method") or "").strip()
        params = payload.get("params") if isinstance(payload.get("params"), dict) else {}

        if method == "initialize":
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": "2024-11-05",
                    "serverInfo": {
                        "name": "omega_1-hybrid-ssh-mcp-bridge",
                        "version": "9.0.0",
                    },
                    "capabilities": {
                        "tools": {"listChanged": False},
                    },
                },
            }

        if method in ("notifications/initialized", "ping"):
            return {"jsonrpc": "2.0", "id": req_id, "result": {"ok": True, "ship_id": self.ship_id}}

        if method == "tools/list":
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "tools": OMEGA1_MCP_TOOLS_CATALOG,
                },
            }

        if method == "tools/call":
            tool_name = str(params.get("name") or "").strip()
            tool_args = params.get("arguments") if isinstance(params.get("arguments"), dict) else {}
            res = self._dispatch_mcp_tool_direct(tool_name, tool_args)
            is_err = not bool(res.get("ok", True))
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [
                        {
                            "type": "text",
                            "text": json.dumps(res, ensure_ascii=False),
                        }
                    ],
                    "structuredContent": res,
                    "isError": is_err,
                },
            }

        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {
                "code": -32601,
                "message": f"Method not found: {method}",
            },
        }

    def call_mcp_tool(
        self,
        tool_name: str,
        arguments: Optional[Dict[str, Any]] = None,
        prefer_remote_http: bool = False,
    ) -> Dict[str, Any]:
        """
        Wywołuje narzędzie MCP dla `omega_1`. Jeśli `prefer_remote_http=True` i pod adresem
        `OMEGA1_MCP_URL` działa zewnętrzny punkt końcowy JSON-RPC 2.0, wysyła żądanie HTTP POST;
        w każdym innym przypadku wykonuje narzędzie natychmiast przez lokalny rdzeń hybrydowy.
        """
        args = arguments or {}
        if prefer_remote_http and self.mcp_url.startswith(("http://", "https://")):
            rpc_req = {
                "jsonrpc": "2.0",
                "id": f"omega1-{int(time.time() * 1000)}",
                "method": "tools/call",
                "params": {"name": tool_name, "arguments": args},
            }
            try:
                req = urllib.request.Request(
                    self.mcp_url,
                    data=json.dumps(rpc_req, ensure_ascii=False).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with _NO_PROXY_OPENER.open(req, timeout=2.5) as resp:
                    raw = json.loads(resp.read().decode("utf-8", errors="replace"))
                    result_obj = raw.get("result") or {}
                    if isinstance(result_obj.get("structuredContent"), dict):
                        return result_obj["structuredContent"]
                    content_list = result_obj.get("content") or []
                    if content_list and isinstance(content_list[0], dict) and "text" in content_list[0]:
                        return json.loads(content_list[0]["text"])
            except Exception:
                pass

        return self._dispatch_mcp_tool_direct(tool_name, args)

    def format_bridge_status_pl(self, status_dict: Optional[Dict[str, Any]] = None) -> str:
        """
        Formatuje szczegółowy polski raport stanu mostka hybrydowego SSH + MCP statku `omega_1`.
        """
        st = status_dict or self.sync_ship_telemetry()
        hm = st.get("host_metrics") or {}
        ssh_p = st.get("ssh_profile") or {}
        tools = st.get("mcp_tools") or [t["name"] for t in OMEGA1_MCP_TOOLS_CATALOG]

        lines = [
            "╔══════════════════════════════════════════════════════════════════════════════╗",
            "║  OMEGA_OS v9.0 — MOSTEK HYBRYDOWY SSH + MCP STATKU `omega_1` (OMEGA-1)       ║",
            "╚══════════════════════════════════════════════════════════════════════════════╝",
            f"• Jednostka / Sektor    : {st.get('ship_name')} ({st.get('ship_id')}) · {st.get('sector')}",
            f"• Tryb Transportu       : {st.get('transport')} · Uprawnienia: {st.get('privilege_mode')}",
            f"• Cel OpenSSH           : {st.get('ssh_target')} -> {ssh_p.get('user', self.ssh_user)}@{ssh_p.get('hostname', self.ssh_host)}:{ssh_p.get('port', self.ssh_port)} (TCP: {'ONLINE' if st.get('tcp_reachable') else 'HYBRID_MIRROR'})",
            f"• Punkt Końcowy MCP     : {st.get('mcp_url')} (JSON-RPC 2.0 · {len(tools)} narzędzi)",
            f"• Narzędzia MCP         : {', '.join(tools)}",
            f"• Telemetria Jądra      : {hm.get('sysname', 'Linux')} {hm.get('kernel', '')} ({hm.get('hostname', '')}) · Load: {hm.get('load_1m', 0.0)} / {hm.get('load_5m', 0.0)} / {hm.get('load_15m', 0.0)}",
            f"• Pamięć RAM & Dysk     : RAM {hm.get('mem_used_gb', 0.0)}/{hm.get('mem_total_gb', 0.0)} GB ({hm.get('mem_percent', 0.0)}%) · Dysk {hm.get('disk_used_gb', 0.0)}/{hm.get('disk_total_gb', 0.0)} GB · Uptime {hm.get('uptime_hours', 0.0)} h",
            f"• Reaktor Pokładowy     : {st.get('reactor_power_mw', 4850.0)} MW · Kadłub {st.get('hull_integrity_pct', 100.0)}% · Osłony {st.get('shield_pct', 100.0)}%",
            f"• Baza SQLite Live      : {st.get('sqlite_live_db')} (migawki: {st.get('telemetry_snapshots_count', 0)}, rozkazy: {st.get('command_log_count', 0)})",
        ]
        return "\n".join(lines)


if __name__ == "__main__":
    bridge = Omega1HybridBridge()
    synced = bridge.sync_ship_telemetry()
    print(bridge.format_bridge_status_pl(synced))
