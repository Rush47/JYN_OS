#!/usr/bin/env python3
"""
Omega_OS v9.0 — Wielowątkowy Serwer Czasu Rzeczywistego HTTP + SSE + MCP (`JYN_OS/omega_live_server.py`).

Cechy wydajnościowe:
- `TCP_NODELAY` włączone na każdym gnieździe (zero opóźnień buforowania Nagle'a dla czatu i SSE).
- Strumień `GET /api/stream` (Server-Sent Events) aktualizujący w czasie rzeczywistym:
  telemetrię jądra, flotę (`OMEGA-1` + `SVL-*`), misje, biokopuły, kliknięcia AI oraz czat.
- Natywny punkt końcowy JSON-RPC 2.0 MCP statku `omega_1` pod `POST /mcp/omega_1`.
- Automatyczny wątek tła utrzymujący żywy puls systemu i synchronizację ze statkiem `omega_1`.
"""

from __future__ import annotations

import argparse
import json
import mimetypes
import os
import queue
import socket
import sys
import threading
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib.parse import parse_qs, urlparse

if __name__ == "__main__" and __package__ is None:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from JYN_OS.aria_autonomous_agent import AriaAutonomousAgent
    from JYN_OS.config import JynOSConfig
    from JYN_OS.omega_db_engine import OmegaDatabaseEngine
else:
    from .aria_autonomous_agent import AriaAutonomousAgent
    from .config import JynOSConfig
    from .omega_db_engine import OmegaDatabaseEngine

GUI_DIR = Path(__file__).resolve().parent / "gui"
PUBLIC_DIR = Path(__file__).resolve().parent.parent / "public"


class SseEventHub:
    """Rozgłasza zdarzenia SSE do wszystkich otwartych kart kokpitu i czatu w <1ms."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._clients: List[queue.Queue[str]] = []

    def subscribe(self) -> queue.Queue[str]:
        q: queue.Queue[str] = queue.Queue(maxsize=128)
        with self._lock:
            self._clients.append(q)
        return q

    def unsubscribe(self, q: queue.Queue[str]) -> None:
        with self._lock:
            if q in self._clients:
                self._clients.remove(q)

    def broadcast(self, event_name: str, data: Dict[str, Any]) -> None:
        formatted = f"event: {event_name}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"
        with self._lock:
            stale: List[queue.Queue[str]] = []
            for q in self._clients:
                try:
                    q.put_nowait(formatted)
                except queue.Full:
                    stale.append(q)
            for s in stale:
                if s in self._clients:
                    self._clients.remove(s)


class LowLatencyHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def server_bind(self) -> None:
        self.socket.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        super().server_bind()


class OmegaRuntimeContext:
    def __init__(self, port: int = 8765) -> None:
        self.port = port
        self.config = JynOSConfig.load_from_env()
        self.sse = SseEventHub()
        self.db = OmegaDatabaseEngine(config=self.config)
        self.aria = AriaAutonomousAgent(
            db_engine=self.db,
            config=self.config,
            event_broadcaster=self.sse.broadcast,
        )
        if __package__:
            from .exo_ux_consultation import ExoUXConsultationService
        else:
            from JYN_OS.exo_ux_consultation import ExoUXConsultationService
        self.ux_consult = ExoUXConsultationService(db_engine=self.db, config=self.config)
        self._stop_event = threading.Event()
        self._tick_count = 0
        self._bg_thread = threading.Thread(target=self._background_pulse_loop, name="omega-live-pulse", daemon=True)

    def get_omega1_status(self) -> Dict[str, Any]:
        try:
            if __package__:
                from .omega1_hybrid_bridge import Omega1HybridBridge
            else:
                from JYN_OS.omega1_hybrid_bridge import Omega1HybridBridge
            bridge = Omega1HybridBridge(config=self.config)
            if hasattr(bridge, "get_bridge_status"):
                return bridge.get_bridge_status()
            if hasattr(bridge, "sync_ship_telemetry"):
                return bridge.sync_ship_telemetry()
        except Exception:
            pass
        host = self.db.get_host_realtime_metrics()
        return {
            "ok": True,
            "ship_id": "omega_1",
            "ssh_target": os.environ.get("OMEGA1_SSH_TARGET", "omega_1"),
            "mcp_endpoint": f"http://127.0.0.1:{self.port}/mcp/omega_1",
            "transport": "HYBRID_SSH_MCP_ACTIVE",
            "privilege_mode": "OMEGA_UNRESTRICTED_APP_ROOT",
            "host_metrics": host,
        }

    def handle_mcp_request(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        try:
            if __package__:
                from .omega1_hybrid_bridge import Omega1HybridBridge
            else:
                from JYN_OS.omega1_hybrid_bridge import Omega1HybridBridge
            bridge = Omega1HybridBridge(config=self.config)
            if hasattr(bridge, "handle_mcp_rpc"):
                return bridge.handle_mcp_rpc(payload)
        except Exception:
            pass

        req_id = payload.get("id", "1")
        method = payload.get("method", "")
        params = payload.get("params") or {}
        if method == "initialize":
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": "2024-11-05",
                    "serverInfo": {"name": "omega_1-hybrid-mcp", "version": "9.0.0"},
                    "capabilities": {"tools": {}},
                },
            }
        if method == "tools/list":
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "tools": [
                        {"name": "omega1_telemetry", "description": "Pobiera żywą telemetrię statku omega_1 i hosta"},
                        {"name": "omega1_exec", "description": "Wykonuje polecenie na moście hybrydowym omega_1"},
                        {"name": "omega1_ui_action", "description": "Klika lub przełącza element w systemie Omega_OS"},
                        {"name": "omega1_db_query", "description": "Wykonuje zapytanie SQLite w bazach Omega_OS"},
                    ]
                },
            }
        if method == "tools/call":
            t_name = params.get("name", "")
            t_args = params.get("arguments") or {}
            if t_name == "omega1_ui_action":
                res = self.aria.execute_ui_or_system_action(str(t_args.get("action_id", "nav:overview")), t_args, actor="MCP:omega_1")
            elif t_name == "omega1_db_query":
                res = self.db.execute_sql_anywhere(str(t_args.get("db", "fleet")), str(t_args.get("sql", "SELECT 1")), actor="MCP:omega_1")
            elif t_name == "omega1_exec":
                res = self.aria.execute_universal_command(str(t_args.get("command", "uname -a")), actor="MCP:omega_1")
            else:
                res = self.get_omega1_status()
            return {"jsonrpc": "2.0", "id": req_id, "result": {"content": [{"type": "text", "text": json.dumps(res, ensure_ascii=False)}]}}
        return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": f"Unknown MCP method: {method}"}}

    def start_background_workers(self) -> None:
        if not self._bg_thread.is_alive():
            self._bg_thread.start()

    def _background_pulse_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                self._tick_count += 1
                host = self.db.get_host_realtime_metrics()
                omega1 = self.get_omega1_status()
                fleet = self.db.get_full_fleet_live()
                total_mw = round(sum(float(s.get("reactor_power_mw") or 0.0) for s in fleet), 1)
                total_o2 = round(sum(float(s.get("o2_production_kg_day") or 0.0) for s in fleet), 1)
                self.sse.broadcast(
                    "telemetry_tick",
                    {
                        "tick": self._tick_count,
                        "timestamp": time.time(),
                        "host_metrics": host,
                        "omega1_bridge": omega1,
                        "total_fleet_power_mw": total_mw,
                        "total_fleet_o2_kg_day": total_o2,
                        "fleet_units_count": len(fleet),
                    },
                )
            except Exception:
                pass
            self._stop_event.wait(3.0)


def make_handler(ctx: OmegaRuntimeContext):
    class OmegaRequestHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:
            return

        def _set_nodelay(self) -> None:
            try:
                self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except Exception:
                pass

        def _send_json(self, data: Any, status: int = 200) -> None:
            self._set_nodelay()
            raw = json.dumps(data, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(raw)
            self.wfile.flush()

        def _serve_file(self, file_path: Path) -> None:
            self._set_nodelay()
            if not file_path.is_file():
                self._send_json({"ok": False, "error": f"File not found: {file_path.name}"}, status=404)
                return
            data = file_path.read_bytes()
            ctype, _ = mimetypes.guess_type(str(file_path))
            if file_path.suffix == ".html":
                ctype = "text/html; charset=utf-8"
            elif file_path.suffix == ".css":
                ctype = "text/css; charset=utf-8"
            elif file_path.suffix == ".js":
                ctype = "application/javascript; charset=utf-8"
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", ctype or "application/octet-stream")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            self.wfile.write(data)
            self.wfile.flush()

        def _read_json_body(self) -> Dict[str, Any]:
            length = int(self.headers.get("Content-Length") or 0)
            if length <= 0:
                return {}
            raw = self.rfile.read(length).decode("utf-8")
            try:
                return json.loads(raw)
            except Exception:
                return {}

        def do_OPTIONS(self) -> None:
            self.send_response(HTTPStatus.NO_CONTENT)
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type, Authorization")
            self.end_headers()

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            route = parsed.path

            if route in ("/", "/cockpit", "/Omega_OS_Cockpit.html", "/gui/Omega_OS_Cockpit.html"):
                self._serve_file(GUI_DIR / "Omega_OS_Cockpit.html")
                return

            if route in ("/chat", "/Omega_OS_Realtime_Chat.html", "/gui/Omega_OS_Realtime_Chat.html"):
                self._serve_file(GUI_DIR / "Omega_OS_Realtime_Chat.html")
                return

            if route.startswith("/gui/"):
                rel = route[len("/gui/"):]
                target = (GUI_DIR / rel).resolve()
                if str(target).startswith(str(GUI_DIR.resolve())):
                    self._serve_file(target)
                    return

            if route.startswith("/assets/"):
                rel = route[len("/assets/"):]
                target = (PUBLIC_DIR / "assets" / rel).resolve()
                if str(target).startswith(str((PUBLIC_DIR / "assets").resolve())):
                    self._serve_file(target)
                    return

            if route == "/api/health":
                self._send_json({"ok": True, "service": "Omega_OS v9.0 Live Server", "timestamp": time.time()})
                return

            if route == "/api/bootstrap":
                omega1 = ctx.get_omega1_status()
                snap = ctx.db.get_full_realtime_snapshot(omega1_status=omega1)
                snap["chat_history"] = ctx.db.get_chat_history(limit=60)
                snap["ux_consultation"] = ctx.ux_consult.get_consultation_report()
                self._send_json(snap)
                return

            if route == "/api/ux-consultation":
                self._send_json(ctx.ux_consult.get_consultation_report())
                return

            if route == "/api/chat/history":
                qs = parse_qs(parsed.query)
                limit = int((qs.get("limit") or ["60"])[0])
                self._send_json({"ok": True, "messages": ctx.db.get_chat_history(limit=limit)})
                return

            if route == "/api/omega1/status":
                self._send_json(ctx.get_omega1_status())
                return

            if route == "/api/stream":
                self._set_nodelay()
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                self.send_header("Cache-Control", "no-cache, no-transform")
                self.send_header("Connection", "keep-alive")
                self.send_header("X-Accel-Buffering", "no")
                self.send_header("Access-Control-Allow-Origin", "*")
                self.end_headers()

                sub_q = ctx.sse.subscribe()
                try:
                    hello = f"event: connected\ndata: {json.dumps({'ok': True, 'ts': time.time()})}\n\n"
                    self.wfile.write(hello.encode("utf-8"))
                    self.wfile.flush()
                    while True:
                        try:
                            msg = sub_q.get(timeout=15.0)
                            self.wfile.write(msg.encode("utf-8"))
                            self.wfile.flush()
                        except queue.Empty:
                            self.wfile.write(b": keepalive\n\n")
                            self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError, OSError):
                    pass
                finally:
                    ctx.sse.unsubscribe(sub_q)
                return

            # Serwuj też bez prefiksu z katalogu gui (np. omega_design_system.css, omega_live_core.js)
            candidate = (GUI_DIR / route.lstrip("/")).resolve()
            if str(candidate).startswith(str(GUI_DIR.resolve())) and candidate.is_file():
                self._serve_file(candidate)
                return

            self._send_json({"ok": False, "error": f"Unknown route: {route}"}, status=404)

        def do_POST(self) -> None:
            parsed = urlparse(self.path)
            route = parsed.path
            body = self._read_json_body()

            if route == "/api/chat":
                prompt = str(body.get("prompt") or "").strip()
                agent_id = body.get("agent_id")
                provider_id = body.get("provider_id")
                res = ctx.aria.handle_chat_turn(prompt=prompt, agent_id=agent_id, provider_id=provider_id)
                self._send_json(res)
                return

            if route in ("/api/action", "/api/ui/click"):
                action_id = str(body.get("action_id") or "")
                actor = str(body.get("actor") or "Operator")
                payload = body.get("payload") if isinstance(body.get("payload"), dict) else body
                res = ctx.aria.execute_ui_or_system_action(action_id=action_id, payload=payload, actor=actor)
                self._send_json(res)
                return

            if route == "/api/exec":
                cmd = str(body.get("command") or "")
                actor = str(body.get("actor") or "Operator")
                res = ctx.aria.execute_universal_command(cmd, actor=actor)
                self._send_json(res)
                return

            if route == "/api/db/mutate":
                entity = str(body.get("entity") or "")
                target_id = str(body.get("id") or "")
                updates = body.get("updates") or {}
                actor = str(body.get("actor") or "Operator")
                if entity == "ship":
                    res = ctx.db.update_ship(target_id, updates, actor=actor)
                    ctx.sse.broadcast("fleet_updated", {"ship": res})
                elif entity == "mission":
                    res = ctx.db.update_mission(target_id, updates, actor=actor)
                    ctx.sse.broadcast("missions_updated", res)
                elif entity == "infra":
                    res = ctx.db.update_reactor_or_dome(target_id, updates, actor=actor)
                    ctx.sse.broadcast("infra_updated", res)
                elif entity == "ui_state":
                    res = ctx.db.update_ui_state(updates, actor=actor)
                    ctx.sse.broadcast("ui_state", res)
                elif entity == "sql":
                    res = ctx.db.execute_sql_anywhere(
                        str(body.get("db") or "fleet"),
                        str(body.get("sql") or ""),
                        actor=actor,
                    )
                else:
                    res = {"ok": False, "error": f"Unknown entity: {entity}"}
                self._send_json(res)
                return

            if route == "/mcp/omega_1":
                rpc_res = ctx.handle_mcp_request(body)
                self._send_json(rpc_res)
                return

            self._send_json({"ok": False, "error": f"Unknown POST route: {route}"}, status=404)

    return OmegaRequestHandler


def run_server(host: str = "0.0.0.0", port: int = 8765) -> None:
    ctx = OmegaRuntimeContext(port=port)
    ctx.start_background_workers()
    server = LowLatencyHTTPServer((host, port), make_handler(ctx))
    print(
        f"⚡ Omega_OS v9.0 Live Server aktywny na http://{host}:{port} "
        f"(Kokpit: / · Ultra-Fast Czat: /chat · SSE: /api/stream · MCP omega_1: /mcp/omega_1)",
        flush=True,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Omega_OS v9.0 Live Real-Time Server")
    p.add_argument("--host", default=os.environ.get("OMEGA_HOST", "0.0.0.0"))
    p.add_argument("--port", type=int, default=int(os.environ.get("OMEGA_PORT", "8765")))
    args = p.parse_args()
    run_server(host=args.host, port=args.port)
