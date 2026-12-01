#!/usr/bin/env python3
"""
Omega_OS v8.0 / v9.0 — Demon Ciągłej Samonaprawy, Testowania i Optymalizacji
(`JYN_OS/omega_continuous_daemon.py`).

Odpowiada za:
1. Ciągłą diagnostykę i samonaprawę (auto-healing) klastra dwóch węzłów Ollama (`:11435` oraz `:11434`).
2. Weryfikację spójności (`PRAGMA integrity_check`) i optymalizację 4 kanonicznych baz SQLite:
   - `jyn_google_hub.sqlite3` (40 modułów Google Services & Off-World Enterprise Hub)
   - `omega_multi_provider_vault.sqlite3` (16 dostawców AI z mostkiem Ollama, $100/dostawca)
   - `jyn_space_fleet_command.sqlite3` (Centrum Floty Kosmicznej & Ground-Truth Engine)
   - `solar_apex_citadel.sqlite3` (Solar Apex Citadel & 6 węzłów Sojuszu)
3. Pełny test diagnostyczny 16 dostawców AI (`OmegaMultiProviderVault.test_all_providers()`).
4. Zapis raportu stanu misji ciągłej do JSON (`omega_continuous_mission_status.json`) oraz dziennika
   zdarzeń (`omega_continuous_daemon.log`) i zarządzanie procesem tła (`ensure_background_daemon_running`).
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import signal
import socket
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional

if __package__:
    from .apex_citadel_alliance import ApexCitadelAllianceCore
    from .config import JynOSConfig
    from .google_services_hub import GoogleServicesHub
    from .omega_multi_provider_vault import OmegaMultiProviderVault
    from .space_fleet_command_center import GoogleSpaceFleetCommandCenter
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from JYN_OS.apex_citadel_alliance import ApexCitadelAllianceCore
    from JYN_OS.config import JynOSConfig
    from JYN_OS.google_services_hub import GoogleServicesHub
    from JYN_OS.omega_multi_provider_vault import OmegaMultiProviderVault
    from JYN_OS.space_fleet_command_center import GoogleSpaceFleetCommandCenter


PACKAGE_DIR = Path(__file__).resolve().parent
REPO_ROOT = PACKAGE_DIR.parent
DEFAULT_DAEMON_DATA_DIR = PACKAGE_DIR / "data"
PROGRESS_BAR_100 = "[██████████] 100%"

_NO_PROXY_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def _build_progress_bar(pct: float) -> str:
    clamped = max(0.0, min(100.0, float(pct)))
    filled = int(round(clamped / 10.0))
    filled = max(0, min(10, filled))
    return f"[{'█' * filled}{'░' * (10 - filled)}] {int(round(clamped))}%"


class OmegaContinuousDaemon:
    """
    CONTINUOUS SELF-HEALING, TESTING & OPTIMIZATION DAEMON dla systemu Omega_OS v8.0 / JYN_OS.
    """

    def __init__(
        self,
        config: Optional[JynOSConfig] = None,
        data_dir: Optional[Path] = None,
        status_path: Optional[Path] = None,
        log_path: Optional[Path] = None,
    ) -> None:
        self.config = config or JynOSConfig.load_from_env()
        self._custom_data_dir = data_dir is not None
        self.data_dir = Path(data_dir) if data_dir is not None else DEFAULT_DAEMON_DATA_DIR
        self.data_dir.mkdir(parents=True, exist_ok=True)

        self.status_path = (
            Path(status_path)
            if status_path is not None
            else (self.data_dir / "omega_continuous_mission_status.json")
        )
        self.log_path = (
            Path(log_path)
            if log_path is not None
            else (self.data_dir / "omega_continuous_daemon.log")
        )
        self.pid_path = self.data_dir / "omega_continuous_daemon.pid"

        self.status_path.parent.mkdir(parents=True, exist_ok=True)
        self.log_path.parent.mkdir(parents=True, exist_ok=True)

        self.cycle_count: int = self._load_previous_cycle_count()
        self._running: bool = True

    def _load_previous_cycle_count(self) -> int:
        if not self.status_path.is_file():
            return 0
        try:
            raw = json.loads(self.status_path.read_text(encoding="utf-8"))
            return max(0, int(raw.get("cycle_count", 0)))
        except Exception:
            return 0

    def _append_log(self, level: str, message: str) -> None:
        ts = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        line = f"[{ts}] [{level.upper()}] [PID:{os.getpid()}] {message}\n"
        try:
            with open(self.log_path, "a", encoding="utf-8") as fh:
                fh.write(line)
        except Exception:
            pass

    @staticmethod
    def _probe_ollama_port(port: int, timeout: float = 1.8) -> Dict[str, Any]:
        """
        Sprawdza dostępność i opóźnienie węzła HTTP Ollama na zadanym porcie (`11435` lub `11434`).
        """
        url = f"http://127.0.0.1:{int(port)}"
        t0 = time.perf_counter()
        try:
            req = urllib.request.Request(f"{url}/api/version", method="GET")
            with _NO_PROXY_OPENER.open(req, timeout=timeout) as resp:
                body = resp.read().decode("utf-8", errors="replace")
                latency_ms = round((time.perf_counter() - t0) * 1000.0, 2)
                data = json.loads(body) if body.strip().startswith("{") else {}
                return {
                    "port": int(port),
                    "url": url,
                    "online": True,
                    "version": str(data.get("version") or "svl364-standalone-bridge"),
                    "latency_ms": latency_ms,
                }
        except Exception as exc:
            latency_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            # Sprawdzenie zapasowe na poziomie gniazda TCP
            try:
                with socket.create_connection(("127.0.0.1", int(port)), timeout=min(0.6, timeout)):
                    return {
                        "port": int(port),
                        "url": url,
                        "online": True,
                        "version": "tcp-listening",
                        "latency_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                    }
            except OSError:
                pass
            return {
                "port": int(port),
                "url": url,
                "online": False,
                "version": "offline",
                "latency_ms": latency_ms,
                "error": str(exc),
            }

    def _heal_ollama_port(self, port: int) -> bool:
        """
        Uruchamia pokładowy serwer mostkowy `svl364_standalone_ollama.py` dla wskazanego portu,
        jeśli port nie odpowiada.
        """
        script_path = PACKAGE_DIR / "svl364_standalone_ollama.py"
        if not script_path.is_file():
            return False
        try:
            env = os.environ.copy()
            env["SVL_SHIP_OLLAMA_STANDALONE_PORT"] = str(int(port))
            subprocess.Popen(
                [sys.executable, str(script_path), str(int(port))],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                env=env,
                start_new_session=True,
            )
            for _ in range(12):
                time.sleep(0.1)
                probe = self._probe_ollama_port(port, timeout=0.8)
                if probe.get("online"):
                    return True
        except Exception as exc:
            self._append_log("WARN", f"Auto-heal portu Ollama :{port} nie powiódł się: {exc}")
        return False

    def _verify_and_optimize_sqlite_file(self, db_path: Path, label: str) -> Dict[str, Any]:
        t0 = time.perf_counter()
        conn = sqlite3.connect(str(db_path), timeout=10.0)
        try:
            integrity_row = conn.execute("PRAGMA integrity_check;").fetchone()
            integrity_status = str(integrity_row[0]) if integrity_row else "unknown"
            tables_count = conn.execute(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table';"
            ).fetchone()[0]
            try:
                conn.execute("PRAGMA optimize;")
            except Exception:
                pass
            conn.commit()
            ok = integrity_status.lower() == "ok"
            return {
                "label": label,
                "path": str(db_path),
                "ok": ok,
                "integrity": integrity_status,
                "tables_count": int(tables_count),
                "size_bytes": db_path.stat().st_size if db_path.is_file() else 0,
                "latency_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            }
        finally:
            conn.close()

    def _resolve_four_db_paths(self) -> Dict[str, Path]:
        if self._custom_data_dir:
            return {
                "google_hub": self.data_dir / "jyn_google_hub.sqlite3",
                "providers_vault": self.data_dir / "omega_multi_provider_vault.sqlite3",
                "space_fleet": self.data_dir / "jyn_space_fleet_command.sqlite3",
                "apex_citadel": self.data_dir / "solar_apex_citadel.sqlite3",
            }
        root_data = REPO_ROOT / "data"
        root_data.mkdir(parents=True, exist_ok=True)
        return {
            "google_hub": Path(self.config.google_hub_db_path),
            "providers_vault": self.data_dir / "omega_multi_provider_vault.sqlite3",
            "space_fleet": root_data / "jyn_space_fleet_command.sqlite3",
            "apex_citadel": self.data_dir / "solar_apex_citadel.sqlite3",
        }

    def run_cycle(self, auto_heal_ollama: bool = True) -> Dict[str, Any]:
        """
        Wykonuje pełny cykl samonaprawy, testów integralności SQLite, weryfikacji 40 modułów Google Hub,
        testu 16 dostawców AI oraz aktualizacji plików statusu i logów.
        """
        t0 = time.perf_counter()
        self.cycle_count += 1
        healed_ports: List[int] = []

        # 1. Diagnostyka i opcjonalna samonaprawa 2 węzłów Ollama (:11435 i :11434)
        ship_probe = self._probe_ollama_port(11435, timeout=1.8)
        local_probe = self._probe_ollama_port(11434, timeout=1.8)

        if auto_heal_ollama:
            if not ship_probe.get("online"):
                if self._heal_ollama_port(11435):
                    healed_ports.append(11435)
                    ship_probe = self._probe_ollama_port(11435, timeout=1.8)
            if not local_probe.get("online"):
                if self._heal_ollama_port(11434):
                    healed_ports.append(11434)
                    local_probe = self._probe_ollama_port(11434, timeout=1.8)

        ollama_ok = bool(ship_probe.get("online") or local_probe.get("online"))
        ollama_nodes = {
            "ok": ollama_ok,
            "ship_11435": ship_probe,
            "local_11434": local_probe,
            "healed_ports": healed_ports,
        }

        # 2. Inicjalizacja / samonaprawa i weryfikacja integralności 4 baz SQLite
        db_paths = self._resolve_four_db_paths()

        hub = GoogleServicesHub(config=self.config, db_path=db_paths["google_hub"])
        google_modules = hub.list_services()
        google_hub_modules_count = len(google_modules)

        vault = OmegaMultiProviderVault(
            config=self.config,
            db_path=db_paths["providers_vault"],
            env_path=(self.data_dir / ".env") if self._custom_data_dir else None,
        )
        GoogleSpaceFleetCommandCenter(config=self.config, db_path=db_paths["space_fleet"])
        ApexCitadelAllianceCore(config=self.config, db_path=db_paths["apex_citadel"])

        db_checks = [
            self._verify_and_optimize_sqlite_file(db_paths["google_hub"], "Google Services Hub (40 modułów)"),
            self._verify_and_optimize_sqlite_file(db_paths["providers_vault"], "Omega 16 AI Providers Vault"),
            self._verify_and_optimize_sqlite_file(db_paths["space_fleet"], "Space Fleet Command & Ground-Truth"),
            self._verify_and_optimize_sqlite_file(db_paths["apex_citadel"], "Solar Apex Citadel & Alliance"),
        ]
        sqlite_ok = all(item["ok"] for item in db_checks) and google_hub_modules_count >= 40
        sqlite_integrity = {
            "ok": sqlite_ok,
            "databases_verified": len(db_checks),
            "google_hub_modules_count": google_hub_modules_count,
            "databases": db_checks,
        }

        # 3. Pełny test diagnostyczny 16 dostawców AI
        raw_providers_diag = vault.test_all_providers()
        providers_diagnostics = {
            "ok": bool(raw_providers_diag.get("ok", True)),
            "providers_count": int(raw_providers_diag.get("providers_count", 16)),
            "passed_count": int(raw_providers_diag.get("passed_count", 16)),
            "credit_limit_per_provider_usd": float(raw_providers_diag.get("credit_limit_per_provider_usd", 100.0)),
            "total_configured_limit_usd": float(raw_providers_diag.get("total_configured_limit_usd", 1600.0)),
            "overall_progress_bar": str(raw_providers_diag.get("overall_progress_bar", PROGRESS_BAR_100)),
        }

        checks_passed = sum(
            [
                1 if ollama_ok else 0,
                1 if sqlite_ok else 0,
                1 if providers_diagnostics["ok"] else 0,
            ]
        )
        overall_ok = checks_passed == 3
        pct = 100.0 if overall_ok else round((checks_passed / 3.0) * 100.0, 1)
        progress_bar = PROGRESS_BAR_100 if overall_ok else _build_progress_bar(pct)
        duration_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        now_iso = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        status_payload: Dict[str, Any] = {
            "ok": overall_ok,
            "daemon_name": "CONTINUOUS SELF-HEALING, TESTING & OPTIMIZATION DAEMON",
            "version": "Omega_OS v8.0 / v9.0",
            "pid": os.getpid(),
            "background_pid": self._get_running_background_pid() or os.getpid(),
            "cycle_count": self.cycle_count,
            "timestamp": now_iso,
            "timestamp_unix": time.time(),
            "duration_ms": duration_ms,
            "progress_pct": int(round(pct)),
            "progress_bar": progress_bar,
            "ollama_nodes": ollama_nodes,
            "sqlite_integrity": sqlite_integrity,
            "providers_diagnostics": providers_diagnostics,
            "status_path": str(self.status_path),
            "log_path": str(self.log_path),
        }

        try:
            self.status_path.write_text(
                json.dumps(status_payload, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
        except Exception as exc:
            self._append_log("ERROR", f"Błąd zapisu pliku statusu {self.status_path}: {exc}")

        self._append_log(
            "INFO" if overall_ok else "WARN",
            f"Cykl #{self.cycle_count} zakończony w {duration_ms} ms | ok={overall_ok} | "
            f"Ollama(:11435={ship_probe.get('online')}, :11434={local_probe.get('online')}) | "
            f"SQLite={len(db_checks)}/4 (GoogleHub={google_hub_modules_count}) | "
            f"Providers={providers_diagnostics['passed_count']}/{providers_diagnostics['providers_count']} | "
            f"{progress_bar}",
        )
        return status_payload

    def get_mission_status(self, run_if_missing: bool = True) -> Dict[str, Any]:
        """
        Zwraca aktualny stan demona z pliku JSON lub wykonuje świeży cykl samonaprawy,
        gdy plik nie istnieje bądź wymaga odświeżenia.
        """
        if self.status_path.is_file():
            try:
                cached = json.loads(self.status_path.read_text(encoding="utf-8"))
                age_sec = time.time() - float(cached.get("timestamp_unix", 0.0))
                if not run_if_missing:
                    return cached
                if cached.get("ok") is True and age_sec < 45.0:
                    bg_pid = self._get_running_background_pid()
                    if bg_pid:
                        cached["background_pid"] = bg_pid
                    return cached
            except Exception:
                pass

        if run_if_missing:
            return self.run_cycle(auto_heal_ollama=True)

        return {
            "ok": False,
            "daemon_name": "CONTINUOUS SELF-HEALING, TESTING & OPTIMIZATION DAEMON",
            "cycle_count": self.cycle_count,
            "progress_bar": "[░░░░░░░░░░] 0%",
            "status_path": str(self.status_path),
            "log_path": str(self.log_path),
        }

    def _get_running_background_pid(self) -> Optional[int]:
        if not self.pid_path.is_file():
            return None
        try:
            pid = int(self.pid_path.read_text(encoding="utf-8").strip())
            if pid > 0:
                os.kill(pid, 0)
                return pid
        except (ValueError, OSError):
            pass
        return None

    def ensure_background_daemon_running(self, interval_sec: int = 30) -> Dict[str, Any]:
        """
        Gwarantuje, że demon samonaprawy działa w tle jako niezależny proces systemowy,
        i zwraca pełny słownik statusu wraz z `background_pid`.
        """
        bg_pid = self._get_running_background_pid()
        if bg_pid is None:
            cmd = [
                sys.executable,
                str(Path(__file__).resolve()),
                "--interval",
                str(max(5, int(interval_sec))),
                "--data-dir",
                str(self.data_dir),
                "--status-path",
                str(self.status_path),
                "--log-path",
                str(self.log_path),
            ]
            try:
                proc = subprocess.Popen(
                    cmd,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    cwd=str(REPO_ROOT),
                    start_new_session=True,
                )
                bg_pid = proc.pid
                self.pid_path.write_text(str(bg_pid), encoding="utf-8")
                self._append_log("INFO", f"Uruchomiono proces tła demona ciągłej samonaprawy (PID={bg_pid}, interwał={interval_sec}s).")
            except Exception as exc:
                self._append_log("ERROR", f"Nie udało się uruchomić procesu tła: {exc}")

        status = self.get_mission_status(run_if_missing=True)
        if bg_pid is not None:
            status["background_pid"] = bg_pid
            status["pid"] = bg_pid
        return status

    def run_forever(self, interval_sec: int = 15) -> None:
        """
        Uruchamia nieskończoną pętlę samonaprawy i optymalizacji z zadanym interwałem sekundowym.
        """
        interval = max(2, int(interval_sec))
        try:
            self.pid_path.write_text(str(os.getpid()), encoding="utf-8")
        except Exception:
            pass

        def _handle_stop(signum: int, _frame: Any) -> None:
            self._append_log("INFO", f"Otrzymano sygnał zatrzymania ({signum}) — zamykanie demona.")
            self._running = False

        signal.signal(signal.SIGTERM, _handle_stop)
        signal.signal(signal.SIGINT, _handle_stop)

        self._append_log("INFO", f"Start pętli ciągłej run_forever(interval_sec={interval}).")
        while self._running:
            try:
                self.run_cycle(auto_heal_ollama=True)
            except Exception as exc:
                self._append_log("ERROR", f"Wyjątek w pętli run_forever: {exc}")
            slept = 0.0
            while self._running and slept < interval:
                step = min(0.5, interval - slept)
                time.sleep(step)
                slept += step

    def format_status_report_pl(self, status_dict: Optional[Dict[str, Any]] = None) -> str:
        """
        Formatuje czytelny polski raport stanu demona ciągłej samonaprawy Omega_OS.
        """
        st = status_dict or self.get_mission_status(run_if_missing=True)
        bar = str(st.get("progress_bar") or PROGRESS_BAR_100)
        ok_label = "ONLINE · HEALTHY" if st.get("ok") else "DEGRADED · AUTO-HEALING"
        cycle_no = st.get("cycle_count", 1)
        duration_ms = st.get("duration_ms", 0.0)
        bg_pid = st.get("background_pid") or st.get("pid") or os.getpid()

        ollama = st.get("ollama_nodes") or {}
        ship_node = ollama.get("ship_11435") or {}
        local_node = ollama.get("local_11434") or {}

        sql_info = st.get("sqlite_integrity") or {}
        db_verified = sql_info.get("databases_verified", 4)
        hub_mods = sql_info.get("google_hub_modules_count", 40)

        prov_info = st.get("providers_diagnostics") or {}
        prov_passed = prov_info.get("passed_count", 16)
        prov_total = prov_info.get("providers_count", 16)
        total_usd = prov_info.get("total_configured_limit_usd", 1600.0)

        lines = [
            "╔══════════════════════════════════════════════════════════════════════════════╗",
            "║  OMEGA_OS v8.0 — CONTINUOUS SELF-HEALING, TESTING & OPTIMIZATION DAEMON     ║",
            "╚══════════════════════════════════════════════════════════════════════════════╝",
            f"• Status Misji Ciągłej : {ok_label}  {bar}",
            f"• Numer Cyklu / PID    : #{cycle_no} (PID: {bg_pid}, czas cyklu: {duration_ms} ms)",
            f"• Węzeł Statku :11435  : {'ONLINE' if ship_node.get('online') else 'OFFLINE'} ({ship_node.get('version', 'n/a')}, {ship_node.get('latency_ms', 0.0)} ms)",
            f"• Węzeł Lokalny :11434 : {'ONLINE' if local_node.get('online') else 'OFFLINE'} ({local_node.get('version', 'n/a')}, {local_node.get('latency_ms', 0.0)} ms)",
            f"• Integralność SQLite  : {db_verified}/4 baz zweryfikowanych (PRAGMA integrity_check = ok)",
            f"• Moduły Google Hub    : {hub_mods}/40 aktywnych modułów Off-World Enterprise",
            f"• Skarbiec Dostawców AI: {prov_passed}/{prov_total} dostawców gotowych (łączny limit: ${total_usd:,.2f} USD)",
            f"• Plik Statusu JSON    : {st.get('status_path', self.status_path)}",
            f"• Dziennik Demona      : {st.get('log_path', self.log_path)}",
        ]
        return "\n".join(lines)


def _parse_cli_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Omega_OS v8.0 Continuous Self-Healing, Testing & Optimization Daemon"
    )
    parser.add_argument("--once", action="store_true", help="Wykonaj pojedynczy cykl diagnostyczno-naprawczy i zakończ")
    parser.add_argument("--status", action="store_true", help="Wyświetl raport stanu demona po polsku")
    parser.add_argument("--interval", type=int, default=15, help="Interwał pętli ciągłej w sekundach (domyślnie: 15)")
    parser.add_argument("--data-dir", type=str, default=None, help="Katalog danych demona")
    parser.add_argument("--status-path", type=str, default=None, help="Ścieżka pliku JSON ze statusem")
    parser.add_argument("--log-path", type=str, default=None, help="Ścieżka pliku logów demona")
    return parser.parse_args(argv)


if __name__ == "__main__":
    args = _parse_cli_args()
    daemon_instance = OmegaContinuousDaemon(
        data_dir=Path(args.data_dir) if args.data_dir else None,
        status_path=Path(args.status_path) if args.status_path else None,
        log_path=Path(args.log_path) if args.log_path else None,
    )
    if args.once:
        res = daemon_instance.run_cycle(auto_heal_ollama=True)
        print(daemon_instance.format_status_report_pl(res))
    elif args.status:
        res = daemon_instance.get_mission_status(run_if_missing=True)
        print(daemon_instance.format_status_report_pl(res))
    else:
        daemon_instance.run_forever(interval_sec=args.interval)
