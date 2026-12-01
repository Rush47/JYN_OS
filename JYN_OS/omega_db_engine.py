"""
Omega_OS v9.0 — Zunifikowany Silnik Baz Danych Czasu Rzeczywistego (`JYN_OS/omega_db_engine.py`).

Łączy w czasie rzeczywistym wszystkie bazy SQLite systemu JYN_OS / Omega_OS:
1. `data/jyn_space_fleet_command.sqlite3` — Flota kosmiczna, misje, placówki, biokopuły, telemetria ground-truth.
2. `data/jyn_exo_biosphere.sqlite3` — Reaktory kwantowe, misje pozaziemskie, botanika aeroponiczna.
3. `data/jyn_google_hub.sqlite3` — Skarbiec ($10.028M), 40 modułów Enterprise, klucze API, HA VPN.
4. `JYN_OS/data/solar_apex_citadel.sqlite3` — 10 sektorów Układu Słonecznego, 6 węzłów Sojuszu, Apex Citadel.
5. `JYN_OS/data/omega_multi_provider_vault.sqlite3` — 16 dostawców AI z mostkiem Ollama (:11435 / :11434).
6. `data/svl_kernel.db` — Ustawienia wykonawcze jądra i awatary.
7. `data/omega_os_live_state.sqlite3` — Stan żywego GUI, jednostka flagowa `omega_1`, dziennik kliknięć AI i szybki strumień czatu.
"""

from __future__ import annotations

import hashlib
import json
import os
import platform
import shutil
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from .config import JynOSConfig

PACKAGE_DIR = Path(__file__).resolve().parent
REPO_ROOT = PACKAGE_DIR.parent
ROOT_DATA_DIR = REPO_ROOT / "data"
PKG_DATA_DIR = PACKAGE_DIR / "data"


def _connect_sqlite(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=10.0, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
    except Exception:
        pass
    return conn


def _rows_to_dicts(rows: List[sqlite3.Row]) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    for r in rows:
        d = dict(r)
        for k, v in list(d.items()):
            if k.endswith("_json") and isinstance(v, str):
                try:
                    d[k[:-5]] = json.loads(v)
                except Exception:
                    d[k[:-5]] = v
        out.append(d)
    return out


class OmegaDatabaseEngine:
    """Centralny, wielowątkowy silnik CRUD czasu rzeczywistego dla wszystkich baz SQLite Omega_OS."""

    _lock = threading.RLock()

    def __init__(self, config: Optional[JynOSConfig] = None, root_dir: Optional[Path] = None):
        self.config = config or JynOSConfig.load_from_env()
        self.root_dir = Path(root_dir) if root_dir else REPO_ROOT
        self.data_dir = self.root_dir / "data"
        self.pkg_data_dir = (self.root_dir / "JYN_OS" / "data") if (self.root_dir / "JYN_OS").is_dir() else PKG_DATA_DIR

        self.db_paths: Dict[str, Path] = {
            "fleet": self.data_dir / "jyn_space_fleet_command.sqlite3",
            "exo": self.data_dir / "jyn_exo_biosphere.sqlite3",
            "google_hub": self.data_dir / "jyn_google_hub.sqlite3",
            "citadel": self.pkg_data_dir / "solar_apex_citadel.sqlite3",
            "providers": self.pkg_data_dir / "omega_multi_provider_vault.sqlite3",
            "kernel": self.data_dir / "svl_kernel.db",
            "live": self.data_dir / "omega_os_live_state.sqlite3",
        }
        self._init_live_state_schema()

    def _init_live_state_schema(self) -> None:
        with self._lock:
            conn = _connect_sqlite(self.db_paths["live"])
            try:
                conn.executescript(
                    """
                    CREATE TABLE IF NOT EXISTS omega_flagship_units (
                        ship_id TEXT PRIMARY KEY,
                        name TEXT NOT NULL,
                        class_role TEXT NOT NULL,
                        sector TEXT NOT NULL,
                        distance_au REAL NOT NULL,
                        reactor_power_mw REAL NOT NULL,
                        o2_production_kg_day REAL NOT NULL,
                        hull_integrity_pct REAL NOT NULL,
                        shield_pct REAL NOT NULL,
                        ssh_target TEXT NOT NULL,
                        mcp_endpoint TEXT NOT NULL,
                        static_ip TEXT NOT NULL,
                        vpn_mesh_ip TEXT NOT NULL,
                        onboard_os TEXT NOT NULL,
                        privilege_mode TEXT NOT NULL,
                        status TEXT NOT NULL,
                        updated_at REAL NOT NULL
                    );

                    CREATE TABLE IF NOT EXISTS omega_ui_state (
                        state_key TEXT PRIMARY KEY,
                        state_value TEXT NOT NULL,
                        updated_by TEXT NOT NULL,
                        updated_at REAL NOT NULL
                    );

                    CREATE TABLE IF NOT EXISTS omega_ai_click_events (
                        click_id INTEGER PRIMARY KEY AUTOINCREMENT,
                        timestamp REAL NOT NULL,
                        actor TEXT NOT NULL,
                        target_id TEXT NOT NULL,
                        action_type TEXT NOT NULL,
                        label TEXT NOT NULL,
                        payload_json TEXT NOT NULL,
                        result_summary TEXT NOT NULL
                    );

                    CREATE TABLE IF NOT EXISTS omega_chat_stream (
                        msg_id INTEGER PRIMARY KEY AUTOINCREMENT,
                        timestamp REAL NOT NULL,
                        sender TEXT NOT NULL,
                        role TEXT NOT NULL,
                        agent_id TEXT NOT NULL,
                        engine_id TEXT NOT NULL,
                        content TEXT NOT NULL,
                        latency_ms REAL NOT NULL DEFAULT 0.0,
                        actions_json TEXT NOT NULL DEFAULT '[]'
                    );
                    """
                )
                now = time.time()
                cur = conn.execute("SELECT COUNT(*) FROM omega_flagship_units WHERE ship_id = 'OMEGA-1'")
                if cur.fetchone()[0] == 0:
                    conn.execute(
                        """
                        INSERT INTO omega_flagship_units (
                            ship_id, name, class_role, sector, distance_au,
                            reactor_power_mw, o2_production_kg_day, hull_integrity_pct, shield_pct,
                            ssh_target, mcp_endpoint, static_ip, vpn_mesh_ip,
                            onboard_os, privilege_mode, status, updated_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            "OMEGA-1",
                            "OMEGA-1 Sovereign Spearhead",
                            "Nadrzędny Okręt Flagowy Hybrydy SSH + MCP & Rdzeń Wykonawczy Aria/Jyn",
                            "Orbita Jowisza / Węzeł Nadprzestrzenny Europa-Apex",
                            5.20,
                            4850.0,
                            420.0,
                            100.0,
                            100.0,
                            os.environ.get("OMEGA1_SSH_TARGET", "omega_1"),
                            os.environ.get("OMEGA1_MCP_URL", "http://127.0.0.1:8765/mcp/omega_1"),
                            "34.118.64.201",
                            "10.240.0.101",
                            "Omega_OS v9.0 Sovereign Kernel (Ring-0 App Admin)",
                            "OMEGA_UNRESTRICTED_APP_ROOT",
                            "ACTIVE_HYBRID_SYNCED",
                            now,
                        ),
                    )

                defaults = {
                    "active_view": "overview",
                    "active_agent": "Aria",
                    "active_provider": "ollama_ship_11435",
                    "autopilot_enabled": "true",
                    "ai_full_control": "true",
                    "omega1_bridge_mode": "HYBRID_SSH_MCP_AUTO",
                    "selected_ship": "OMEGA-1",
                    "accent_preset": "amber_cyan_tactical",
                    "chat_panel_open": "true",
                }
                for k, v in defaults.items():
                    conn.execute(
                        """
                        INSERT OR IGNORE INTO omega_ui_state (state_key, state_value, updated_by, updated_at)
                        VALUES (?, ?, 'system_bootstrap', ?)
                        """,
                        (k, v, now),
                    )

                msg_count = conn.execute("SELECT COUNT(*) FROM omega_chat_stream").fetchone()[0]
                if msg_count == 0:
                    conn.execute(
                        """
                        INSERT INTO omega_chat_stream (timestamp, sender, role, agent_id, engine_id, content, latency_ms, actions_json)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            now,
                            "Aria (Omega_OS Subagent)",
                            "assistant",
                            "Aria",
                            "ollama_ship_11435",
                            "System Omega_OS v9.0 odbudowany od podstaw na żywych bazach SQLite. Most hybrydowy SSH + MCP ze statkiem `omega_1` aktywny, wszystkie moduły telemetrii, floty, misji, biokopuł i skarbca 16 dostawców AI pracują w czasie rzeczywistym. Mam pełne uprawnienia do klikania i modyfikacji każdego elementu systemu.",
                            0.8,
                            json.dumps(
                                [
                                    {"id": "nav:fleet", "label": "Otwórz Flotę (OMEGA-1 + SVL)"},
                                    {"id": "nav:missions", "label": "Misje & Biokopuły"},
                                    {"id": "omega1:sync", "label": "Ping SSH+MCP omega_1"},
                                    {"id": "ai:demo_click", "label": "Test kliknięcia AI w GUI"},
                                ],
                                ensure_ascii=False,
                            ),
                        ),
                    )
                conn.commit()
            finally:
                conn.close()

    # ------------------------------------------------------------------
    # Odczyt rzeczywistej telemetrii jądra Linux i wszystkich baz SQLite
    # ------------------------------------------------------------------
    def get_host_realtime_metrics(self) -> Dict[str, Any]:
        load_1, load_5, load_15 = (0.0, 0.0, 0.0)
        try:
            load_1, load_5, load_15 = os.getloadavg()
        except Exception:
            pass

        mem_total_mb = 8192.0
        mem_avail_mb = 4096.0
        try:
            meminfo = Path("/proc/meminfo").read_text(encoding="utf-8")
            vals: Dict[str, int] = {}
            for line in meminfo.splitlines():
                parts = line.split(":")
                if len(parts) == 2:
                    num = parts[1].strip().split()[0]
                    if num.isdigit():
                        vals[parts[0].strip()] = int(num)
            if "MemTotal" in vals:
                mem_total_mb = round(vals["MemTotal"] / 1024.0, 1)
            if "MemAvailable" in vals:
                mem_avail_mb = round(vals["MemAvailable"] / 1024.0, 1)
        except Exception:
            pass

        uptime_sec = 0.0
        try:
            uptime_sec = float(Path("/proc/uptime").read_text(encoding="utf-8").split()[0])
        except Exception:
            pass

        disk_total_gb = 100.0
        disk_free_gb = 50.0
        try:
            du = shutil.disk_usage(str(self.root_dir))
            disk_total_gb = round(du.total / (1024 ** 3), 2)
            disk_free_gb = round(du.free / (1024 ** 3), 2)
        except Exception:
            pass

        mem_used_mb = max(0.0, round(mem_total_mb - mem_avail_mb, 1))
        mem_pct = round((mem_used_mb / mem_total_mb) * 100.0, 1) if mem_total_mb > 0 else 0.0
        cpu_cores = os.cpu_count() or 4
        cpu_pct = min(100.0, round((load_1 / max(1, cpu_cores)) * 100.0, 1))

        raw_sig = f"{platform.node()}|{platform.release()}|{uptime_sec:.0f}|{mem_used_mb}|{disk_free_gb}"
        sha256_sig = hashlib.sha256(raw_sig.encode("utf-8")).hexdigest()

        return {
            "hostname": platform.node(),
            "kernel": platform.release(),
            "arch": platform.machine(),
            "cpu_cores": cpu_cores,
            "cpu_load_1m": round(load_1, 2),
            "cpu_load_5m": round(load_5, 2),
            "cpu_load_15m": round(load_15, 2),
            "cpu_usage_pct": cpu_pct,
            "ram_total_mb": mem_total_mb,
            "ram_used_mb": mem_used_mb,
            "ram_available_mb": mem_avail_mb,
            "ram_usage_pct": mem_pct,
            "disk_total_gb": disk_total_gb,
            "disk_free_gb": disk_free_gb,
            "uptime_sec": round(uptime_sec, 1),
            "ground_truth_sha256": sha256_sig,
            "timestamp": time.time(),
        }

    def get_ui_state(self) -> Dict[str, Any]:
        conn = _connect_sqlite(self.db_paths["live"])
        try:
            rows = conn.execute("SELECT state_key, state_value, updated_by, updated_at FROM omega_ui_state").fetchall()
            state: Dict[str, Any] = {}
            for r in rows:
                val = r["state_value"]
                if val in ("true", "false"):
                    state[r["state_key"]] = (val == "true")
                else:
                    state[r["state_key"]] = val
            return state
        finally:
            conn.close()

    def update_ui_state(self, updates: Dict[str, Any], actor: str = "Operator") -> Dict[str, Any]:
        now = time.time()
        with self._lock:
            conn = _connect_sqlite(self.db_paths["live"])
            try:
                for k, v in updates.items():
                    s_val = "true" if v is True else ("false" if v is False else str(v))
                    conn.execute(
                        """
                        INSERT INTO omega_ui_state (state_key, state_value, updated_by, updated_at)
                        VALUES (?, ?, ?, ?)
                        ON CONFLICT(state_key) DO UPDATE SET
                            state_value = excluded.state_value,
                            updated_by = excluded.updated_by,
                            updated_at = excluded.updated_at
                        """,
                        (str(k), s_val, actor, now),
                    )
                conn.commit()
            finally:
                conn.close()
        return self.get_ui_state()

    def record_click_event(
        self,
        actor: str,
        target_id: str,
        action_type: str,
        label: str,
        payload: Optional[Dict[str, Any]] = None,
        result_summary: str = "OK",
    ) -> Dict[str, Any]:
        now = time.time()
        payload_str = json.dumps(payload or {}, ensure_ascii=False)
        with self._lock:
            conn = _connect_sqlite(self.db_paths["live"])
            try:
                cur = conn.execute(
                    """
                    INSERT INTO omega_ai_click_events (timestamp, actor, target_id, action_type, label, payload_json, result_summary)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (now, actor, target_id, action_type, label, payload_str, result_summary),
                )
                click_id = cur.lastrowid
                conn.commit()
            finally:
                conn.close()
        return {
            "click_id": click_id,
            "timestamp": now,
            "actor": actor,
            "target_id": target_id,
            "action_type": action_type,
            "label": label,
            "payload": payload or {},
            "result_summary": result_summary,
        }

    def get_recent_click_events(self, limit: int = 25) -> List[Dict[str, Any]]:
        conn = _connect_sqlite(self.db_paths["live"])
        try:
            rows = conn.execute(
                "SELECT * FROM omega_ai_click_events ORDER BY click_id DESC LIMIT ?",
                (limit,),
            ).fetchall()
            return _rows_to_dicts(rows)
        finally:
            conn.close()

    def get_full_fleet_live(self) -> List[Dict[str, Any]]:
        """Łączy nadrzędny okręt flagowy OMEGA-1 ze wszystkimi jednostkami w jyn_space_fleet_command.sqlite3."""
        units: List[Dict[str, Any]] = []
        conn_live = _connect_sqlite(self.db_paths["live"])
        try:
            flagships = _rows_to_dicts(conn_live.execute("SELECT * FROM omega_flagship_units ORDER BY ship_id").fetchall())
            for f in flagships:
                f["source_db"] = "omega_os_live_state.sqlite3"
                f["is_omega1_flagship"] = (f["ship_id"] == "OMEGA-1")
                units.append(f)
        finally:
            conn_live.close()

        if self.db_paths["fleet"].is_file():
            conn_fleet = _connect_sqlite(self.db_paths["fleet"])
            try:
                ships = _rows_to_dicts(
                    conn_fleet.execute("SELECT * FROM space_fleet_ships ORDER BY distance_au ASC").fetchall()
                )
                for s in ships:
                    s["source_db"] = "jyn_space_fleet_command.sqlite3"
                    s["is_omega1_flagship"] = False
                    s.setdefault("shield_pct", 100.0)
                    units.append(s)
            except Exception:
                pass
            finally:
                conn_fleet.close()
        return units

    def update_ship(self, ship_id: str, updates: Dict[str, Any], actor: str = "Aria") -> Dict[str, Any]:
        now = time.time()
        allowed_live = {
            "name", "class_role", "sector", "distance_au", "reactor_power_mw",
            "o2_production_kg_day", "hull_integrity_pct", "shield_pct",
            "ssh_target", "mcp_endpoint", "static_ip", "vpn_mesh_ip", "status",
        }
        allowed_fleet = {
            "name", "class_role", "sector", "distance_au", "reactor_power_mw",
            "o2_production_kg_day", "hull_integrity_pct", "static_ip", "vpn_mesh_ip", "status",
        }
        with self._lock:
            if ship_id.upper() in ("OMEGA-1", "OMEGA_1"):
                conn = _connect_sqlite(self.db_paths["live"])
                try:
                    cols = {k: v for k, v in updates.items() if k in allowed_live}
                    if cols:
                        cols["updated_at"] = now
                        set_sql = ", ".join(f"{k} = ?" for k in cols)
                        conn.execute(f"UPDATE omega_flagship_units SET {set_sql} WHERE ship_id = 'OMEGA-1'", (*cols.values(),))
                        conn.commit()
                finally:
                    conn.close()
            elif self.db_paths["fleet"].is_file():
                conn = _connect_sqlite(self.db_paths["fleet"])
                try:
                    cols = {k: v for k, v in updates.items() if k in allowed_fleet}
                    if cols:
                        cols["updated_at"] = now
                        set_sql = ", ".join(f"{k} = ?" for k in cols)
                        conn.execute(f"UPDATE space_fleet_ships SET {set_sql} WHERE ship_id = ?", (*cols.values(), ship_id))
                        conn.commit()
                finally:
                    conn.close()

        self.record_click_event(
            actor=actor,
            target_id=f"ship:{ship_id}",
            action_type="db_ship_update",
            label=f"Aktualizacja statku {ship_id}",
            payload=updates,
            result_summary="Zaktualizowano parametry statku w SQLite",
        )
        for s in self.get_full_fleet_live():
            if s["ship_id"].upper() == ship_id.upper() or (ship_id.lower() == "omega_1" and s["ship_id"] == "OMEGA-1"):
                return s
        return {"ship_id": ship_id, **updates}

    def get_all_missions_live(self) -> Dict[str, List[Dict[str, Any]]]:
        fleet_missions: List[Dict[str, Any]] = []
        offworld_missions: List[Dict[str, Any]] = []

        if self.db_paths["fleet"].is_file():
            conn = _connect_sqlite(self.db_paths["fleet"])
            try:
                fleet_missions = _rows_to_dicts(
                    conn.execute("SELECT * FROM fleet_missions ORDER BY mission_id ASC").fetchall()
                )
            except Exception:
                pass
            finally:
                conn.close()

        if self.db_paths["exo"].is_file():
            conn = _connect_sqlite(self.db_paths["exo"])
            try:
                offworld_missions = _rows_to_dicts(
                    conn.execute("SELECT * FROM offworld_missions ORDER BY mission_id ASC").fetchall()
                )
            except Exception:
                pass
            finally:
                conn.close()

        return {
            "fleet_missions": fleet_missions,
            "offworld_missions": offworld_missions,
        }

    def update_mission(self, mission_id: str, updates: Dict[str, Any], actor: str = "Aria") -> Dict[str, Any]:
        now = time.time()
        updated_table = "none"
        with self._lock:
            if mission_id.startswith("MSN-EXO") and self.db_paths["exo"].is_file():
                allowed = {"code_name", "target_sector", "commander", "ai_lead", "status", "progress_pct", "priority", "objective"}
                cols = {k: v for k, v in updates.items() if k in allowed}
                if cols:
                    cols["updated_at"] = now
                    conn = _connect_sqlite(self.db_paths["exo"])
                    try:
                        set_sql = ", ".join(f"{k} = ?" for k in cols)
                        conn.execute(f"UPDATE offworld_missions SET {set_sql} WHERE mission_id = ?", (*cols.values(), mission_id))
                        conn.commit()
                        updated_table = "offworld_missions"
                    finally:
                        conn.close()
            elif self.db_paths["fleet"].is_file():
                allowed = {"code_name", "lead_ship", "sector", "objective", "progress_pct", "execution_mode", "status"}
                cols = {k: v for k, v in updates.items() if k in allowed}
                if cols:
                    cols["updated_at"] = now
                    conn = _connect_sqlite(self.db_paths["fleet"])
                    try:
                        set_sql = ", ".join(f"{k} = ?" for k in cols)
                        cur = conn.execute(f"UPDATE fleet_missions SET {set_sql} WHERE mission_id = ?", (*cols.values(), mission_id))
                        if cur.rowcount == 0:
                            conn.execute(
                                """
                                INSERT INTO fleet_missions (mission_id, code_name, lead_ship, sector, objective, progress_pct, execution_mode, status, updated_at)
                                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                                """,
                                (
                                    mission_id,
                                    str(updates.get("code_name", f"OPERACJA {mission_id}")),
                                    str(updates.get("lead_ship", "OMEGA-1 Sovereign Spearhead")),
                                    str(updates.get("sector", "Orbita Jowisza / Europa")),
                                    str(updates.get("objective", "Autonomiczne zadanie operacyjne Omega_OS")),
                                    int(updates.get("progress_pct", 100)),
                                    str(updates.get("execution_mode", "OMEGA1_HYBRID_SSH_MCP")),
                                    str(updates.get("status", "ACTIVE_EXECUTING")),
                                    now,
                                ),
                            )
                        conn.commit()
                        updated_table = "fleet_missions"
                    finally:
                        conn.close()

        self.record_click_event(
            actor=actor,
            target_id=f"mission:{mission_id}",
            action_type="db_mission_update",
            label=f"Aktualizacja misji {mission_id}",
            payload=updates,
            result_summary=f"Zapisano w tabeli {updated_table}",
        )
        return {"ok": True, "mission_id": mission_id, "table": updated_table, "updates": updates}

    def get_infrastructure_and_biosphere_live(self) -> Dict[str, Any]:
        outposts: List[Dict[str, Any]] = []
        fleet_biodomes: List[Dict[str, Any]] = []
        infra_nodes: List[Dict[str, Any]] = []
        botany_domes: List[Dict[str, Any]] = []

        if self.db_paths["fleet"].is_file():
            conn = _connect_sqlite(self.db_paths["fleet"])
            try:
                outposts = _rows_to_dicts(conn.execute("SELECT * FROM space_outposts ORDER BY outpost_id").fetchall())
                fleet_biodomes = _rows_to_dicts(conn.execute("SELECT * FROM fleet_biodomes ORDER BY dome_id").fetchall())
            except Exception:
                pass
            finally:
                conn.close()

        if self.db_paths["exo"].is_file():
            conn = _connect_sqlite(self.db_paths["exo"])
            try:
                infra_nodes = _rows_to_dicts(conn.execute("SELECT * FROM infrastructure_nodes ORDER BY node_id").fetchall())
                botany_domes = _rows_to_dicts(conn.execute("SELECT * FROM botany_biodomes ORDER BY dome_id").fetchall())
            except Exception:
                pass
            finally:
                conn.close()

        return {
            "outposts": outposts,
            "fleet_biodomes": fleet_biodomes,
            "infrastructure_nodes": infra_nodes,
            "botany_biodomes": botany_domes,
        }

    def update_reactor_or_dome(self, target_id: str, updates: Dict[str, Any], actor: str = "Aria") -> Dict[str, Any]:
        now = time.time()
        with self._lock:
            if target_id.startswith("INFRA-") and self.db_paths["exo"].is_file():
                allowed = {"name", "sector", "status", "power_mw", "load_pct", "integrity_pct"}
                cols = {k: v for k, v in updates.items() if k in allowed}
                if cols:
                    cols["updated_at"] = now
                    conn = _connect_sqlite(self.db_paths["exo"])
                    try:
                        set_sql = ", ".join(f"{k} = ?" for k in cols)
                        conn.execute(f"UPDATE infrastructure_nodes SET {set_sql} WHERE node_id = ?", (*cols.values(), target_id))
                        conn.commit()
                    finally:
                        conn.close()
            elif target_id.startswith("BIO-") and self.db_paths["fleet"].is_file():
                allowed = {"o2_kg_day", "co2_scrubbing_efficiency_pct", "temperature_c", "humidity_pct", "status"}
                cols = {k: v for k, v in updates.items() if k in allowed}
                if cols:
                    cols["updated_at"] = now
                    conn = _connect_sqlite(self.db_paths["fleet"])
                    try:
                        set_sql = ", ".join(f"{k} = ?" for k in cols)
                        conn.execute(f"UPDATE fleet_biodomes SET {set_sql} WHERE dome_id = ?", (*cols.values(), target_id))
                        conn.commit()
                    finally:
                        conn.close()

        self.record_click_event(
            actor=actor,
            target_id=f"infra:{target_id}",
            action_type="db_infra_update",
            label=f"Aktualizacja węzła {target_id}",
            payload=updates,
            result_summary="Zapisano zmiany w bazie SQLite",
        )
        return {"ok": True, "target_id": target_id, "updates": updates}

    def get_solar_and_citadel_live(self) -> Dict[str, Any]:
        citadel_state: Dict[str, Any] = {}
        alliance_nodes: List[Dict[str, Any]] = []
        solar_sectors: List[Dict[str, Any]] = []

        if self.db_paths["citadel"].is_file():
            conn = _connect_sqlite(self.db_paths["citadel"])
            try:
                c_rows = _rows_to_dicts(conn.execute("SELECT * FROM citadel_core_state LIMIT 1").fetchall())
                if c_rows:
                    citadel_state = c_rows[0]
                alliance_nodes = _rows_to_dicts(
                    conn.execute("SELECT * FROM alliance_nodes ORDER BY distance_au ASC").fetchall()
                )
                solar_sectors = _rows_to_dicts(
                    conn.execute("SELECT * FROM solar_sectors ORDER BY distance_au ASC").fetchall()
                )
            except Exception:
                pass
            finally:
                conn.close()

        return {
            "citadel": citadel_state,
            "alliance_nodes": alliance_nodes,
            "solar_sectors": solar_sectors,
        }

    def get_google_hub_and_providers_live(self) -> Dict[str, Any]:
        from .omega_multi_provider_vault import OmegaMultiProviderVault

        vault = OmegaMultiProviderVault(config=self.config)
        providers = [
            {
                "provider_id": p.provider_id,
                "index_no": p.index_no,
                "name": p.name,
                "env_var_name": p.env_var_name,
                "masked_key": p.masked_key,
                "default_model": p.default_model,
                "supported_models": p.supported_models,
                "endpoint": p.endpoint,
                "credit_limit_usd": p.credit_limit_usd,
                "status": p.status,
            }
            for p in vault.list_providers()
        ]

        wallet: Dict[str, Any] = {"balance_usd": 10028000.0, "currency": "USD"}
        subscriptions: List[Dict[str, Any]] = []
        vpn_nodes: List[Dict[str, Any]] = []
        contract: Dict[str, Any] = {}

        if self.db_paths["google_hub"].is_file():
            conn = _connect_sqlite(self.db_paths["google_hub"])
            try:
                w_rows = _rows_to_dicts(conn.execute("SELECT * FROM wallet LIMIT 1").fetchall())
                if w_rows:
                    wallet = w_rows[0]
                subscriptions = _rows_to_dicts(
                    conn.execute("SELECT * FROM service_subscriptions ORDER BY category, service_id").fetchall()
                )
                vpn_nodes = _rows_to_dicts(
                    conn.execute("SELECT * FROM static_ip_vpn_configs ORDER BY node_id").fetchall()
                )
            except Exception:
                pass
            finally:
                conn.close()

        if self.db_paths["fleet"].is_file():
            conn = _connect_sqlite(self.db_paths["fleet"])
            try:
                c_rows = _rows_to_dicts(conn.execute("SELECT * FROM google_pso_fleet_contract LIMIT 1").fetchall())
                if c_rows:
                    contract = c_rows[0]
            except Exception:
                pass
            finally:
                conn.close()

        return {
            "wallet": wallet,
            "providers_16": providers,
            "google_modules_40": subscriptions,
            "vpn_nodes": vpn_nodes,
            "pso_contract": contract,
        }

    def append_chat_message(
        self,
        sender: str,
        role: str,
        agent_id: str,
        engine_id: str,
        content: str,
        latency_ms: float = 0.0,
        actions: Optional[List[Dict[str, Any]]] = None,
    ) -> Dict[str, Any]:
        now = time.time()
        actions_json = json.dumps(actions or [], ensure_ascii=False)
        with self._lock:
            conn = _connect_sqlite(self.db_paths["live"])
            try:
                cur = conn.execute(
                    """
                    INSERT INTO omega_chat_stream (timestamp, sender, role, agent_id, engine_id, content, latency_ms, actions_json)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (now, sender, role, agent_id, engine_id, content, round(latency_ms, 2), actions_json),
                )
                msg_id = cur.lastrowid
                conn.commit()
            finally:
                conn.close()
        return {
            "msg_id": msg_id,
            "timestamp": now,
            "sender": sender,
            "role": role,
            "agent_id": agent_id,
            "engine_id": engine_id,
            "content": content,
            "latency_ms": round(latency_ms, 2),
            "actions": actions or [],
        }

    def get_chat_history(self, limit: int = 60) -> List[Dict[str, Any]]:
        conn = _connect_sqlite(self.db_paths["live"])
        try:
            rows = conn.execute(
                "SELECT * FROM (SELECT * FROM omega_chat_stream ORDER BY msg_id DESC LIMIT ?) ORDER BY msg_id ASC",
                (limit,),
            ).fetchall()
            return _rows_to_dicts(rows)
        finally:
            conn.close()

    def execute_sql_anywhere(
        self,
        db_alias: str,
        sql_query: str,
        params: Tuple[Any, ...] = (),
        actor: str = "Operator",
    ) -> Dict[str, Any]:
        """Pełne, bezpośrednie wykonanie dowolnego zapytania SQL na wybranej bazie Omega_OS."""
        alias = (db_alias or "live").strip().lower()
        target_path = self.db_paths.get(alias, self.db_paths["live"])
        t0 = time.perf_counter()
        with self._lock:
            conn = _connect_sqlite(target_path)
            try:
                cur = conn.execute(sql_query, params)
                is_select = sql_query.lstrip().upper().startswith(("SELECT", "PRAGMA", "WITH", "EXPLAIN"))
                if is_select:
                    rows = _rows_to_dicts(cur.fetchall())
                    elapsed = round((time.perf_counter() - t0) * 1000.0, 2)
                    return {
                        "ok": True,
                        "db_alias": alias,
                        "db_file": target_path.name,
                        "row_count": len(rows),
                        "rows": rows[:250],
                        "duration_ms": elapsed,
                    }
                conn.commit()
                elapsed = round((time.perf_counter() - t0) * 1000.0, 2)
                self.record_click_event(
                    actor=actor,
                    target_id=f"sql:{alias}",
                    action_type="sql_mutation",
                    label=f"SQL na {target_path.name}",
                    payload={"sql": sql_query[:200]},
                    result_summary=f"rowcount={cur.rowcount}",
                )
                return {
                    "ok": True,
                    "db_alias": alias,
                    "db_file": target_path.name,
                    "rowcount": cur.rowcount,
                    "duration_ms": elapsed,
                }
            except Exception as exc:
                return {
                    "ok": False,
                    "db_alias": alias,
                    "db_file": target_path.name,
                    "error": str(exc),
                }
            finally:
                conn.close()

    def get_database_catalog_summary(self) -> List[Dict[str, Any]]:
        summary: List[Dict[str, Any]] = []
        for alias, path in self.db_paths.items():
            exists = path.is_file()
            size_kb = round(path.stat().st_size / 1024.0, 1) if exists else 0.0
            tables: List[Dict[str, Any]] = []
            if exists:
                conn = _connect_sqlite(path)
                try:
                    t_names = [
                        r[0]
                        for r in conn.execute(
                            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
                        ).fetchall()
                    ]
                    for tn in t_names:
                        cnt = conn.execute(f'SELECT COUNT(*) FROM "{tn}"').fetchone()[0]
                        tables.append({"table": tn, "rows": cnt})
                except Exception:
                    pass
                finally:
                    conn.close()
            summary.append(
                {
                    "alias": alias,
                    "filename": path.name,
                    "path": str(path),
                    "exists": exists,
                    "size_kb": size_kb,
                    "tables_count": len(tables),
                    "tables": tables,
                }
            )
        return summary

    def get_full_realtime_snapshot(self, omega1_status: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Zwraca kompletny obraz wszystkich żywych baz danych dla interfejsu GUI oraz strumienia SSE."""
        fleet = self.get_full_fleet_live()
        missions = self.get_all_missions_live()
        infra = self.get_infrastructure_and_biosphere_live()
        solar = self.get_solar_and_citadel_live()
        hub = self.get_google_hub_and_providers_live()
        host = self.get_host_realtime_metrics()
        ui_state = self.get_ui_state()

        total_power_mw = round(sum(float(s.get("reactor_power_mw") or 0.0) for s in fleet), 1)
        total_o2_kg = round(sum(float(s.get("o2_production_kg_day") or 0.0) for s in fleet), 1)

        return {
            "ok": True,
            "system_version": "Omega_OS v9.0 Sovereign Live",
            "timestamp": time.time(),
            "host_metrics": host,
            "ui_state": ui_state,
            "omega1_bridge": omega1_status or {},
            "kpis": {
                "fleet_units_count": len(fleet),
                "total_fleet_power_mw": total_power_mw,
                "total_fleet_o2_kg_day": total_o2_kg,
                "fleet_missions_count": len(missions["fleet_missions"]),
                "offworld_missions_count": len(missions["offworld_missions"]),
                "solar_sectors_count": len(solar["solar_sectors"]),
                "alliance_nodes_count": len(solar["alliance_nodes"]),
                "ai_providers_count": len(hub["providers_16"]),
                "enterprise_modules_count": len(hub["google_modules_40"]),
                "wallet_balance_usd": hub["wallet"].get("balance_usd", 10028000.0),
            },
            "fleet": fleet,
            "missions": missions,
            "infrastructure": infra,
            "solar_citadel": solar,
            "hub_and_providers": hub,
            "databases": self.get_database_catalog_summary(),
            "recent_clicks": self.get_recent_click_events(limit=15),
        }
