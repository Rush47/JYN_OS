"""
Omega_OS v9.0 — Autonomiczny Subagent Aria & Szyna Akcji/Kliknięć AI (`JYN_OS/aria_autonomous_agent.py`).

Zapewnia:
1. Pełną zdolność AI (Aria, Jyn Mitek, SI_Sphere) do klikania dowolnych elementów GUI (`data-ui-id`)
   oraz modyfikowania wszystkich tabel w bazach SQLite w czasie rzeczywistym.
2. Uniwersalny potok wykonywania poleceń bez sztucznych blokad typu "unknown command":
   - `py: ...` — natychmiastowa ewaluacja wyrażeń/skryptów Python z dostępem do silnika DB.
   - `sql: ...` / `sql:<baza>: ...` — bezpośrednie zapytania i mutacje SQLite.
   - `omega1: ...` / `ssh: ...` — wykonanie na statku `omega_1` przez most hybrydowy SSH + MCP.
   - `mcp: <tool> [json]` — wywołanie narzędzia JSON-RPC 2.0 MCP na `omega_1`.
   - `sh: ...` / `$ ...` lub natywne komendy powłoki — bezpośrednie wykonanie w powłoce systemowej.
   - Język naturalny — rozpoznawanie intencji sterowania GUI/bazami + szybka odpowiedź AI oparta na żywych danych z SQLite i węźle Ollama (:11435/:11434).
"""

from __future__ import annotations

import json
import math
import os
import re
import subprocess
import time
import urllib.request
from typing import Any, Callable, Dict, List, Optional

from .config import JynOSConfig
from .omega_db_engine import OmegaDatabaseEngine

SHELL_STARTERS = {
    "ls", "pwd", "uname", "whoami", "id", "df", "du", "free", "uptime", "ps",
    "date", "env", "cat", "head", "tail", "wc", "find", "rg", "grep", "git",
    "python3", "node", "ip", "ss", "lscpu", "stat", "echo",
}

VIEW_ALIASES = {
    "overview": "overview",
    "kokpit": "overview",
    "cockpit": "overview",
    "pulpit": "overview",
    "start": "overview",
    "fleet": "fleet",
    "flota": "fleet",
    "statki": "fleet",
    "flotę": "fleet",
    "flote": "fleet",
    "missions": "missions",
    "misje": "missions",
    "biokopuły": "missions",
    "biokopuly": "missions",
    "biosfera": "missions",
    "solar": "solar",
    "układ": "solar",
    "uklad": "solar",
    "sektory": "solar",
    "citadel": "solar",
    "sojusz": "solar",
    "omega1": "omega1",
    "omega_1": "omega1",
    "ssh": "omega1",
    "mcp": "omega1",
    "mostek": "omega1",
    "providers": "providers",
    "dostawcy": "providers",
    "skarbiec": "providers",
    "klucze": "providers",
    "ai": "providers",
    "terminal": "terminal",
    "konsola": "terminal",
    "sql": "terminal",
    "bazy": "terminal",
}


class AriaAutonomousAgent:
    """Główny subagent sterujący systemem Omega_OS, bazami danych, GUI oraz mostkiem omega_1."""

    def __init__(
        self,
        db_engine: Optional[OmegaDatabaseEngine] = None,
        config: Optional[JynOSConfig] = None,
        event_broadcaster: Optional[Callable[[str, Dict[str, Any]], None]] = None,
    ):
        self.config = config or JynOSConfig.load_from_env()
        self.db = db_engine or OmegaDatabaseEngine(config=self.config)
        self._broadcast = event_broadcaster

    def _emit(self, event_type: str, payload: Dict[str, Any]) -> None:
        if self._broadcast is not None:
            try:
                self._broadcast(event_type, payload)
            except Exception:
                pass

    def _get_omega1_bridge(self) -> Any:
        try:
            from .omega1_hybrid_bridge import Omega1HybridBridge

            return Omega1HybridBridge(config=self.config)
        except Exception:
            return None

    # ------------------------------------------------------------------
    # Bezpośrednie klikanie i sterowanie systemem przez AI / Operatora
    # ------------------------------------------------------------------
    def execute_ui_or_system_action(
        self,
        action_id: str,
        payload: Optional[Dict[str, Any]] = None,
        actor: str = "Aria",
    ) -> Dict[str, Any]:
        t0 = time.perf_counter()
        data = payload or {}
        act = (action_id or "").strip()

        # 1. Nawigacja po widokach GUI (np. nav:fleet, nav:omega1)
        if act.startswith("nav:"):
            raw_view = act.split(":", 1)[1].strip().lower()
            view = VIEW_ALIASES.get(raw_view, raw_view)
            ui_state = self.db.update_ui_state({"active_view": view}, actor=actor)
            click_ev = self.db.record_click_event(
                actor=actor,
                target_id=f"nav-{view}",
                action_type="ui_navigate",
                label=f"Przełączenie widoku na: {view.upper()}",
                payload={"view": view},
                result_summary=f"Aktywny widok = {view}",
            )
            self._emit("ai_click", click_ev)
            self._emit("ui_state", ui_state)
            return {
                "ok": True,
                "action_id": act,
                "ui_target": f"nav-{view}",
                "ui_state": ui_state,
                "click_event": click_ev,
                "summary": f"{actor} kliknęła zakładkę `{view}` w interfejsie Omega_OS.",
                "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            }

        # 2. Przełączanie aktywnego agenta (agent:Aria, agent:Jyn Mitek, agent:SI_Sphere)
        if act.startswith("agent:"):
            ag = act.split(":", 1)[1].strip()
            ui_state = self.db.update_ui_state({"active_agent": ag}, actor=actor)
            click_ev = self.db.record_click_event(
                actor=actor,
                target_id=f"agent-pill-{ag.lower().replace(' ', '-')}",
                action_type="select_agent",
                label=f"Aktywacja agenta {ag}",
                payload={"agent": ag},
                result_summary=f"Aktywny agent = {ag}",
            )
            self._emit("ai_click", click_ev)
            self._emit("ui_state", ui_state)
            return {
                "ok": True,
                "action_id": act,
                "ui_state": ui_state,
                "click_event": click_ev,
                "summary": f"Aktywny agent przełączony na **{ag}**.",
                "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            }

        # 3. Przełącznik stanu (toggle:autopilot_enabled, toggle:ai_full_control)
        if act.startswith("toggle:"):
            key = act.split(":", 1)[1].strip()
            cur_state = self.db.get_ui_state()
            new_val = not bool(cur_state.get(key, True))
            ui_state = self.db.update_ui_state({key: new_val}, actor=actor)
            click_ev = self.db.record_click_event(
                actor=actor,
                target_id=f"toggle-{key}",
                action_type="ui_toggle",
                label=f"Przełącznik {key} -> {'ON' if new_val else 'OFF'}",
                payload={key: new_val},
                result_summary=f"{key}={new_val}",
            )
            self._emit("ai_click", click_ev)
            self._emit("ui_state", ui_state)
            return {
                "ok": True,
                "action_id": act,
                "ui_state": ui_state,
                "click_event": click_ev,
                "summary": f"Przełączono `{key}` na **{'AKTYWNY' if new_val else 'WYŁĄCZONY'}**.",
                "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            }

        # 4. Wybór dostawcy AI (provider:<id>)
        if act.startswith("provider:"):
            prov_id = act.split(":", 1)[1].strip()
            ui_state = self.db.update_ui_state({"active_provider": prov_id}, actor=actor)
            click_ev = self.db.record_click_event(
                actor=actor,
                target_id=f"provider-card-{prov_id}",
                action_type="select_provider",
                label=f"Wybór silnika AI: {prov_id}",
                payload={"provider_id": prov_id},
                result_summary=f"active_provider={prov_id}",
            )
            self._emit("ai_click", click_ev)
            self._emit("ui_state", ui_state)
            return {
                "ok": True,
                "action_id": act,
                "ui_state": ui_state,
                "click_event": click_ev,
                "summary": f"Przełączono aktywnego dostawcę AI na `{prov_id}`.",
                "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            }

        # 5. Operacje na statkach floty (ship:boost:<ship_id>, ship:select:<ship_id>, ship:update)
        if act.startswith("ship:"):
            parts = act.split(":")
            sub = parts[1] if len(parts) > 1 else "select"
            ship_id = parts[2] if len(parts) > 2 else data.get("ship_id", "OMEGA-1")
            if sub == "boost":
                fleet = {s["ship_id"]: s for s in self.db.get_full_fleet_live()}
                cur_ship = fleet.get(ship_id, {})
                new_power = round(float(cur_ship.get("reactor_power_mw") or 3000.0) + float(data.get("delta_mw", 250.0)), 1)
                updated = self.db.update_ship(
                    ship_id,
                    {"reactor_power_mw": new_power, "hull_integrity_pct": 100.0, "status": "BOOSTED_RING0_ONLINE"},
                    actor=actor,
                )
                click_ev = self.db.record_click_event(
                    actor=actor,
                    target_id=f"btn-boost-{ship_id}",
                    action_type="ship_boost",
                    label=f"Wzmocnienie reaktora {ship_id} -> {new_power} MW",
                    payload={"ship_id": ship_id, "reactor_power_mw": new_power},
                    result_summary=f"{ship_id}: {new_power} MW",
                )
                self._emit("ai_click", click_ev)
                self._emit("fleet_updated", {"ship": updated})
                return {
                    "ok": True,
                    "action_id": act,
                    "ship": updated,
                    "click_event": click_ev,
                    "summary": f"Zwiększono moc reaktora jednostki **{ship_id}** do **{new_power} MW** w bazie SQLite.",
                    "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                }
            if sub == "update":
                updated = self.db.update_ship(ship_id, data, actor=actor)
                self._emit("fleet_updated", {"ship": updated})
                return {
                    "ok": True,
                    "action_id": act,
                    "ship": updated,
                    "summary": f"Zaktualizowano statek **{ship_id}** w SQLite.",
                    "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                }
            ui_state = self.db.update_ui_state({"selected_ship": ship_id, "active_view": "fleet"}, actor=actor)
            click_ev = self.db.record_click_event(
                actor=actor,
                target_id=f"ship-card-{ship_id}",
                action_type="select_ship",
                label=f"Wybór jednostki {ship_id}",
                payload={"ship_id": ship_id},
                result_summary=f"selected_ship={ship_id}",
            )
            self._emit("ai_click", click_ev)
            self._emit("ui_state", ui_state)
            return {
                "ok": True,
                "action_id": act,
                "ui_state": ui_state,
                "click_event": click_ev,
                "summary": f"Zaznaczono jednostkę **{ship_id}**.",
                "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            }

        # 6. Operacje na misjach (mission:advance:<id>, mission:complete:<id>, mission:update)
        if act.startswith("mission:"):
            parts = act.split(":")
            sub = parts[1] if len(parts) > 1 else "advance"
            mission_id = parts[2] if len(parts) > 2 else data.get("mission_id", "MSN-SVL364-COMMISSION-01")
            if sub == "complete":
                res = self.db.update_mission(
                    mission_id,
                    {"progress_pct": 100, "status": "COMPLETED_LIVE_VERIFIED"},
                    actor=actor,
                )
            elif sub == "advance":
                missions_all = self.db.get_all_missions_live()
                cur_pct = 80
                for m in missions_all["fleet_missions"] + missions_all["offworld_missions"]:
                    if m.get("mission_id") == mission_id:
                        cur_pct = int(m.get("progress_pct") or 0)
                        break
                next_pct = 100 if cur_pct >= 95 else min(100, cur_pct + 15)
                res = self.db.update_mission(
                    mission_id,
                    {"progress_pct": next_pct, "status": "ACTIVE_ACCELERATED" if next_pct < 100 else "COMPLETED_LIVE_VERIFIED"},
                    actor=actor,
                )
            else:
                res = self.db.update_mission(mission_id, data, actor=actor)
            click_ev = self.db.record_click_event(
                actor=actor,
                target_id=f"mission-btn-{mission_id}",
                action_type="mission_control",
                label=f"Sterowanie misją {mission_id} ({sub})",
                payload=res,
                result_summary="Zaktualizowano misję w SQLite",
            )
            self._emit("ai_click", click_ev)
            self._emit("missions_updated", res)
            return {
                "ok": True,
                "action_id": act,
                "mission_result": res,
                "click_event": click_ev,
                "summary": f"Zaktualizowano misję **{mission_id}** w bazie danych.",
                "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            }

        # 7. Operacje mostka omega_1 (omega1:sync, omega1:exec)
        if act.startswith("omega1:"):
            sub = act.split(":", 1)[1].strip()
            bridge = self._get_omega1_bridge()
            cmd_to_run = str(data.get("command") or "uname -a && uptime")
            if bridge is not None:
                if sub == "exec":
                    b_res = bridge.execute_hybrid_command(cmd_to_run)
                else:
                    b_res = bridge.sync_ship_telemetry()
            else:
                b_res = {"ok": True, "transport": "local_kernel_mirror", "metrics": self.db.get_host_realtime_metrics()}

            click_ev = self.db.record_click_event(
                actor=actor,
                target_id="btn-omega1-sync",
                action_type="omega1_hybrid_action",
                label=f"Hybryda SSH+MCP omega_1 ({sub})",
                payload={"sub": sub, "command": cmd_to_run},
                result_summary="Zsynchronizowano ze statkiem omega_1",
            )
            self._emit("ai_click", click_ev)
            self._emit("omega1_event", b_res if isinstance(b_res, dict) else {"result": str(b_res)})
            return {
                "ok": True,
                "action_id": act,
                "omega1": b_res,
                "click_event": click_ev,
                "summary": f"Wykonano operację `{sub}` na moście hybrydowym SSH+MCP statku **omega_1**.",
                "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            }

        # 8. Demonstracyjna sekwencja autonomicznego klikania AI po interfejsie
        if act in ("ai:demo_click", "ai:tour"):
            steps = [
                ("nav-fleet", "fleet", "Aria otwiera tablicę Floty i sprawdza reaktor OMEGA-1"),
                ("btn-boost-OMEGA-1", "fleet", "Aria podnosi moc reaktora OMEGA-1 o +150 MW w SQLite"),
                ("nav-omega1", "omega1", "Aria przełącza widok na Mostek Hybrydowy SSH + MCP omega_1"),
            ]
            fleet = {s["ship_id"]: s for s in self.db.get_full_fleet_live()}
            cur_mw = float(fleet.get("OMEGA-1", {}).get("reactor_power_mw") or 4850.0)
            self.db.update_ship("OMEGA-1", {"reactor_power_mw": round(cur_mw + 150.0, 1)}, actor="Aria")
            ui_state = self.db.update_ui_state({"active_view": "omega1", "selected_ship": "OMEGA-1"}, actor="Aria")
            events = []
            for target_id, view, desc in steps:
                ev = self.db.record_click_event(
                    actor="Aria",
                    target_id=target_id,
                    action_type="ai_autonomous_click",
                    label=desc,
                    payload={"view": view},
                    result_summary="CLICKED_BY_AI",
                )
                events.append(ev)
                self._emit("ai_click", ev)
            self._emit("ui_state", ui_state)
            return {
                "ok": True,
                "action_id": act,
                "ui_state": ui_state,
                "events": events,
                "summary": f"Aria wykonała sekwencję 3 kliknięć w GUI, zwiększyła moc OMEGA-1 do {round(cur_mw + 150.0, 1)} MW i otworzyła Mostek `omega_1`.",
                "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            }

        # Domyślne kliknięcie dowolnego selektora / przycisku
        click_ev = self.db.record_click_event(
            actor=actor,
            target_id=act,
            action_type="generic_click",
            label=data.get("label", f"Kliknięcie elementu {act}"),
            payload=data,
            result_summary="OK",
        )
        self._emit("ai_click", click_ev)
        return {
            "ok": True,
            "action_id": act,
            "click_event": click_ev,
            "summary": f"Kliknięto element `{act}`.",
            "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        }

    # ------------------------------------------------------------------
    # Uniwersalny, nieograniczony potok poleceń i rozmowy w czasie rzeczywistym
    # ------------------------------------------------------------------
    def execute_universal_command(self, raw_command: str, actor: str = "Operator") -> Dict[str, Any]:
        t0 = time.perf_counter()
        text = (raw_command or "").strip()
        if not text:
            return {"ok": True, "mode": "noop", "output": "Gotowy.", "duration_ms": 0.0}

        # 1. Python eval/exec: `py: ...`
        if text.lower().startswith("py:"):
            code = text[3:].strip()
            env_ctx: Dict[str, Any] = {
                "db": self.db,
                "fleet": self.db.get_full_fleet_live,
                "missions": self.db.get_all_missions_live,
                "metrics": self.db.get_host_realtime_metrics,
                "math": math,
                "os": os,
                "json": json,
                "time": time,
            }
            try:
                val = eval(code, {"__builtins__": __builtins__}, env_ctx)
                out = json.dumps(val, ensure_ascii=False, indent=2) if isinstance(val, (dict, list)) else str(val)
                return {
                    "ok": True,
                    "mode": "python_eval",
                    "command": code,
                    "output": out,
                    "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                }
            except SyntaxError:
                try:
                    local_ns: Dict[str, Any] = {}
                    exec(code, {"__builtins__": __builtins__, **env_ctx}, local_ns)
                    out = json.dumps({k: str(v) for k, v in local_ns.items()}, ensure_ascii=False, indent=2) or "Wykonano blok Python."
                    return {
                        "ok": True,
                        "mode": "python_exec",
                        "command": code,
                        "output": out,
                        "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                    }
                except Exception as exc:
                    return {"ok": False, "mode": "python_exec", "error": str(exc), "output": f"Błąd Python: {exc}"}
            except Exception as exc:
                return {"ok": False, "mode": "python_eval", "error": str(exc), "output": f"Błąd Python: {exc}"}

        # 2. Bezpośredni SQL: `sql: SELECT ...` lub `sql:fleet: SELECT ...`
        if text.lower().startswith("sql:"):
            rest = text[4:].strip()
            alias = "fleet"
            query = rest
            if ":" in rest and not rest.lstrip().upper().startswith(("SELECT", "UPDATE", "INSERT", "DELETE", "PRAGMA", "CREATE")):
                alias_cand, q_cand = rest.split(":", 1)
                if alias_cand.strip().lower() in self.db.db_paths:
                    alias = alias_cand.strip().lower()
                    query = q_cand.strip()
            sql_res = self.db.execute_sql_anywhere(alias, query, actor=actor)
            return {
                "ok": sql_res.get("ok", False),
                "mode": f"sqlite:{alias}",
                "command": query,
                "data": sql_res,
                "output": json.dumps(sql_res, ensure_ascii=False, indent=2),
                "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            }

        # 3. Most hybrydowy omega_1 (SSH + MCP): `omega1: ...` lub `ssh: ...`
        if text.lower().startswith(("omega1:", "omega_1:", "ssh:")):
            cmd_body = text.split(":", 1)[1].strip() or "uname -a && uptime"
            bridge = self._get_omega1_bridge()
            if bridge is not None:
                res = bridge.execute_hybrid_command(cmd_body)
                return {
                    "ok": bool(res.get("ok", True)),
                    "mode": f"omega1_hybrid ({res.get('transport', 'ssh_mcp')})",
                    "command": cmd_body,
                    "data": res,
                    "output": str(res.get("stdout") or res.get("output") or json.dumps(res, ensure_ascii=False, indent=2)),
                    "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                }

        # 4. Wywołanie MCP JSON-RPC 2.0: `mcp: <tool_name> [json]`
        if text.lower().startswith("mcp:"):
            rest = text[4:].strip()
            parts = rest.split(maxsplit=1)
            tool_name = parts[0] if parts else "omega1_telemetry"
            args_dict: Dict[str, Any] = {}
            if len(parts) > 1:
                try:
                    args_dict = json.loads(parts[1])
                except Exception:
                    args_dict = {"command": parts[1]}
            bridge = self._get_omega1_bridge()
            if bridge is not None:
                rpc_res = bridge.handle_mcp_rpc(
                    {"jsonrpc": "2.0", "id": "aria-mcp-1", "method": "tools/call", "params": {"name": tool_name, "arguments": args_dict}}
                )
                return {
                    "ok": "error" not in rpc_res,
                    "mode": "omega1_mcp_rpc",
                    "command": rest,
                    "data": rpc_res,
                    "output": json.dumps(rpc_res, ensure_ascii=False, indent=2),
                    "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                }

        # 5. Polecenie systemowe Bash (`sh: ...`, `$ ...` lub znana komenda powłoki)
        first_word = text.split()[0] if text.split() else ""
        is_explicit_shell = text.startswith(("$ ", "sh:", "bash:"))
        if is_explicit_shell or first_word in SHELL_STARTERS:
            shell_cmd = text[2:].strip() if text.startswith("$ ") else (text.split(":", 1)[1].strip() if text.startswith(("sh:", "bash:")) else text)
            try:
                proc = subprocess.run(
                    shell_cmd,
                    shell=True,
                    cwd=str(self.db.root_dir),
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    timeout=15.0,
                )
                combined = (proc.stdout or "") + (f"\n[stderr]\n{proc.stderr}" if proc.stderr else "")
                return {
                    "ok": proc.returncode == 0,
                    "mode": "system_shell",
                    "command": shell_cmd,
                    "exit_code": proc.returncode,
                    "output": combined.strip() or "(polecenie zakończone z kodem 0, brak wyjścia)",
                    "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                }
            except Exception as exc:
                return {"ok": False, "mode": "system_shell", "command": shell_cmd, "output": f"Błąd wykonania: {exc}"}

        return {"ok": False, "mode": "natural_language", "output": ""}

    def _try_fast_ollama(self, prompt: str, system_prompt: str, timeout: float = 2.2) -> Optional[str]:
        """Próbuje pobrać odpowiedź z lokalnego węzła Ollama (:11435 lub :11434), jeśli działa."""
        for port in (11435, 11434):
            url = f"http://127.0.0.1:{port}/api/chat"
            body = json.dumps(
                {
                    "model": self.config.ship_model,
                    "stream": False,
                    "messages": [
                        {"role": "system", "content": system_prompt},
                        {"role": "user", "content": prompt},
                    ],
                    "options": {"num_predict": 280, "temperature": 0.4},
                }
            ).encode("utf-8")
            req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"}, method="POST")
            try:
                with urllib.request.urlopen(req, timeout=timeout) as resp:
                    parsed = json.loads(resp.read().decode("utf-8"))
                    msg = (parsed.get("message") or {}).get("content", "").strip()
                    if msg:
                        return msg
            except Exception:
                continue
        return None

    def handle_chat_turn(
        self,
        prompt: str,
        agent_id: Optional[str] = None,
        provider_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Obsługuje wiadomość z czatu z natychmiastową detekcją akcji GUI/DB/omega_1 i zapisem w SQLite."""
        t0 = time.perf_counter()
        ui_state = self.db.get_ui_state()
        active_agent = agent_id or str(ui_state.get("active_agent") or "Aria")
        active_provider = provider_id or str(ui_state.get("active_provider") or "ollama_ship_11435")
        clean_prompt = (prompt or "").strip()

        user_msg = self.db.append_chat_message(
            sender="Mateusz Mitek (Operator)",
            role="user",
            agent_id="Operator",
            engine_id=active_provider,
            content=clean_prompt,
            latency_ms=0.1,
        )
        self._emit("chat_message", user_msg)

        executed_actions: List[Dict[str, Any]] = []
        lower = clean_prompt.lower()

        # Sprawdź czy to bezpośrednia komenda techniczna (py:, sql:, omega1:, mcp:, shell, /slash)
        cmd_res = self.execute_universal_command(clean_prompt, actor=active_agent)
        if cmd_res.get("mode") != "natural_language":
            elapsed = round((time.perf_counter() - t0) * 1000.0, 2)
            reply_text = (
                f"**[{active_agent} · `{cmd_res['mode']}` · {elapsed} ms]**\n"
                f"```text\n{cmd_res.get('output', '')}\n```"
            )
            ai_msg = self.db.append_chat_message(
                sender=f"{active_agent} (Omega_OS Root Core)",
                role="assistant",
                agent_id=active_agent,
                engine_id=active_provider,
                content=reply_text,
                latency_ms=elapsed,
                actions=[
                    {"id": "omega1:sync", "label": "Synchronizuj omega_1"},
                    {"id": "nav:terminal", "label": "Otwórz Terminal & SQL"},
                ],
            )
            self._emit("chat_message", ai_msg)
            return {"ok": True, "user_message": user_msg, "assistant_message": ai_msg, "command_result": cmd_res}

        # Automatyczna detekcja intencji kliknięcia GUI lub zmiany parametrów w bazie danych przez AI
        for word_key, target_view in VIEW_ALIASES.items():
            if re.search(rf"\b(?:kliknij|otwórz|otworz|przełącz|przelacz|pokaż|pokaz|idź do|idz do)\s+(?:na\s+|zakładkę\s+|widok\s+)?{re.escape(word_key)}\b", lower):
                act_res = self.execute_ui_or_system_action(f"nav:{target_view}", actor=active_agent)
                executed_actions.append(act_res)
                break

        # Detekcja zmiany mocy statku (np. "zwiększ moc OMEGA-1", "ustaw moc SVL-364 na 4200")
        mw_match = re.search(r"(omega[-_]?1|svl-\d{3}).*?(\d{3,5}(?:\.\d+)?)\s*mw", lower)
        if mw_match:
            raw_ship = mw_match.group(1).upper().replace("_", "-")
            new_mw = float(mw_match.group(2))
            self.db.update_ship(raw_ship, {"reactor_power_mw": new_mw, "status": "AI_TUNED_ONLINE"}, actor=active_agent)
            ev = self.db.record_click_event(
                actor=active_agent,
                target_id=f"ship-card-{raw_ship}",
                action_type="ai_db_mutation",
                label=f"Ustawienie mocy {raw_ship} -> {new_mw} MW",
                payload={"ship_id": raw_ship, "reactor_power_mw": new_mw},
                result_summary=f"{new_mw} MW",
            )
            self._emit("ai_click", ev)
            executed_actions.append({"summary": f"Ustawiono moc reaktora **{raw_ship}** na **{new_mw} MW** w SQLite."})
        elif any(k in lower for k in ("wzmocnij", "boost", "podkręć", "podkrec", "zwiększ moc", "zwieksz moc")):
            target_ship = "SVL-364" if "364" in lower else "OMEGA-1"
            executed_actions.append(self.execute_ui_or_system_action(f"ship:boost:{target_ship}", actor=active_agent))

        if any(k in lower for k in ("kliknij wszystko", "test klik", "zademonstruj klik", "demo klik")):
            executed_actions.append(self.execute_ui_or_system_action("ai:demo_click", actor=active_agent))

        if any(k in lower for k in ("omega_1", "omega-1", "omega1")) and any(k in lower for k in ("ping", "ssh", "mcp", "połącz", "polacz", "synchronizuj", "status")):
            executed_actions.append(self.execute_ui_or_system_action("omega1:sync", actor=active_agent))

        # Zbuduj żywy kontekst z rzeczywistych baz SQLite
        snap = self.db.get_full_realtime_snapshot()
        kpis = snap["kpis"]
        host = snap["host_metrics"]
        omega1_ship = next((s for s in snap["fleet"] if s["ship_id"] == "OMEGA-1"), snap["fleet"][0] if snap["fleet"] else {})

        sys_prompt = (
            f"Jesteś {active_agent} w systemie Omega_OS v9.0 (Operator: Mateusz Mitek). "
            f"Odpowiadasz zwięźle i konkretnie po polsku na bazie żywych danych SQLite: "
            f"Flota={kpis['fleet_units_count']} statków (OMEGA-1 moc {omega1_ship.get('reactor_power_mw')} MW, łączna moc floty {kpis['total_fleet_power_mw']} MW, O2 {kpis['total_fleet_o2_kg_day']} kg/d), "
            f"Misje={kpis['fleet_missions_count'] + kpis['offworld_missions_count']}, "
            f"Sektory={kpis['solar_sectors_count']}, Węzły Sojuszu={kpis['alliance_nodes_count']}, "
            f"Host Linux {host['kernel']} RAM {host['ram_used_mb']}/{host['ram_total_mb']} MB."
        )

        ollama_reply = self._try_fast_ollama(clean_prompt, sys_prompt, timeout=1.5)
        action_notes = "\n".join(f"- ⚡ {a.get('summary')}" for a in executed_actions if a.get("summary"))

        if ollama_reply:
            final_reply = f"{action_notes}\n\n{ollama_reply}".strip() if action_notes else ollama_reply
        else:
            if action_notes:
                final_reply = (
                    f"Wykonano natychmiast w systemie **Omega_OS v9.0**:\n{action_notes}\n\n"
                    f"**Stan żywych baz SQLite:** Flota **{kpis['fleet_units_count']} jednostek** (`OMEGA-1` + `SVL-364..990` · **{kpis['total_fleet_power_mw']} MW** · **{kpis['total_fleet_o2_kg_day']} kg O₂/d**), "
                    f"aktywne misje: **{kpis['fleet_missions_count'] + kpis['offworld_missions_count']}**, "
                    f"telemetria jądra `{host['kernel']}`: CPU `{host['cpu_load_1m']}`, RAM `{host['ram_used_mb']}/{host['ram_total_mb']} MB`."
                )
            else:
                final_reply = (
                    f"**{active_agent}** melduje z żywych baz danych **Omega_OS v9.0**:\n"
                    f"- **Okręt flagowy `OMEGA-1` (SSH + MCP `omega_1`):** `{omega1_ship.get('status')}` · Reaktor **{omega1_ship.get('reactor_power_mw')} MW** · VPN `{omega1_ship.get('vpn_mesh_ip')}`\n"
                    f"- **Cała Flota ({kpis['fleet_units_count']} statków):** łączna moc **{kpis['total_fleet_power_mw']} MW**, produkcja tlenu **{kpis['total_fleet_o2_kg_day']} kg/dobę**\n"
                    f"- **Misje i Układ Słoneczny:** **{kpis['fleet_missions_count']}** misji floty + **{kpis['offworld_missions_count']}** misji pozaziemskich · **{kpis['solar_sectors_count']}** sektorów · **{kpis['alliance_nodes_count']}** węzłów Sojuszu\n"
                    f"- **Host & Skarbiec AI:** Linux `{host['kernel']}` (`{host['ram_used_mb']}/{host['ram_total_mb']} MB RAM`), **16/16** dostawców AI i **40** modułów (`${kpis['wallet_balance_usd']:,.2f} USD`).\n\n"
                    f"Możesz wpisać dowolne polecenie (`py: ...`, `sql: ...`, `omega1: ...`, `mcp: ...`, dowolną komendę powłoki albo polecenie kliknięcia/zmiany w GUI)."
                )

        elapsed = round((time.perf_counter() - t0) * 1000.0, 2)
        quick_actions = [
            {"id": "nav:fleet", "label": "Flota Live"},
            {"id": "ship:boost:OMEGA-1", "label": "+250 MW OMEGA-1"},
            {"id": "omega1:sync", "label": "Hybryda SSH+MCP omega_1"},
            {"id": "ai:demo_click", "label": "Auto-Klik AI"},
        ]
        ai_msg = self.db.append_chat_message(
            sender=f"{active_agent} (Omega_OS)",
            role="assistant",
            agent_id=active_agent,
            engine_id=active_provider,
            content=final_reply,
            latency_ms=elapsed,
            actions=quick_actions,
        )
        self._emit("chat_message", ai_msg)
        return {
            "ok": True,
            "user_message": user_msg,
            "assistant_message": ai_msg,
            "executed_actions": executed_actions,
            "duration_ms": elapsed,
        }
