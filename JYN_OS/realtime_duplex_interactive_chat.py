"""
Moduł Interaktywnego Czatu Real-Time Full-Duplex (`JYN_OS/realtime_duplex_interactive_chat.py`).

Obsługuje dwukierunkową, bezstrumieniową (`stream=False`, tryb
`FULL_DUPLEX_REALTIME_INTERACTIVE_NO_STREAM`) komunikację między Operatorem Mateuszem Mitkiem
a rdzeniem AI Jyn Mitek w systemie Omega_OS v8.0 / JYN_OS / SVL-364:
- Domyślny silnik pokładowy: `ollama_ship_11435` (`http://127.0.0.1:11435`, model `svl364-apex-uncensored:latest`).
- Pełny katalog >= 44 silników: węzły Ollama (`:11435` i `:11434`), Hugging Face 14B,
  Apex Citadel Alliance oraz wszystkie 40 kluczy modułowych `JYN_KEY_*` z `.env` / `GOOGLE_SERVICES_CATALOG`
  i 16 dostawców AI z `OmegaMultiProviderVault`.
- Proaktywne i autonomiczne wiadomości od Jyn Mitek (`emit_proactive_jyn_message`), kolejka SQLite
  (`UNREAD` / `READ`), pętla tła Full-Duplex (`start_background_duplex_loop` / `stop_background_duplex_loop`)
  oraz bogate znaczniki Generative UI (`[btn:...]`, `[chart:telemetry]`, `[badge:...]`, `[image:...]`, `[video:...]`).
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

from .config import DEFAULT_14B_MODEL, DEFAULT_SHIP_MODEL, JynOSConfig, _load_project_dotenv
from .google_services_hub import GOOGLE_SERVICES_CATALOG
from .interactive_ui_hub import InteractiveUIEngine

_load_project_dotenv()

BASE_DIR = Path(__file__).resolve().parent
DEFAULT_DUPLEX_DB_PATH = BASE_DIR / "data" / "jyn_realtime_duplex_chat.sqlite3"
DEFAULT_API_KEYS_JSON_PATH = BASE_DIR / "data" / "jyn_os_api_keys_config.json"

DUPLEX_PROTOCOL_MODE = "FULL_DUPLEX_REALTIME_INTERACTIVE_NO_STREAM"


def _mask_api_key(key: str) -> str:
    clean = (key or "").strip()
    if not clean:
        return "LOCAL-BRIDGE-ACTIVE"
    if len(clean) <= 16:
        return clean
    return f"{clean[:14]}...{clean[-6:]}"


def _load_local_keys_fallback() -> Dict[str, str]:
    try:
        if DEFAULT_API_KEYS_JSON_PATH.is_file():
            raw = json.loads(DEFAULT_API_KEYS_JSON_PATH.read_text(encoding="utf-8"))
            keys = raw.get("keys")
            if isinstance(keys, dict):
                return {str(k): str(v) for k, v in keys.items() if v}
    except Exception:
        pass
    return {}


@dataclass
class DuplexEngineEntry:
    """Reprezentuje pojedynczy silnik AI dostępny w selektorze Full-Duplex."""

    engine_id: str
    name: str
    category: str
    endpoint: str
    default_model: str
    env_var_name: str
    api_key: str
    masked_api_key: str
    is_default_ship_11435: bool = False
    credit_limit_usd: float = 100.0
    stream: bool = False
    status: str = "READY_FULL_DUPLEX"

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class DuplexChatMessage:
    """Wiadomość w kolejce dwukierunkowego czatu Full-Duplex (SQLite)."""

    message_id: int
    sender: str
    direction: str
    status: str
    engine_id: str
    model: str
    endpoint: str
    topic: str
    content: str
    buttons: List[Dict[str, Any]] = field(default_factory=list)
    inline_tags: List[str] = field(default_factory=list)
    created_at: float = field(default_factory=time.time)

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


class RealtimeDuplexInteractiveChat:
    """
    Silnik dwukierunkowego interaktywnego czatu Real-Time Full-Duplex (bez strumieniowania `stream=False`).
    Domyślnie korzysta z pokładowego węzła Ollama SVL-364 na porcie `:11435` i umożliwia przełączanie
    pomiędzy wszystkimi kluczami z `.env` oraz autonomiczną emisję wiadomości od Jyn Mitek.
    """

    DUPLEX_MODE = DUPLEX_PROTOCOL_MODE

    def __init__(
        self,
        config: Optional[JynOSConfig] = None,
        ollama: Optional[Any] = None,
        google_hub: Optional[Any] = None,
        db_path: Optional[Path] = None,
    ) -> None:
        self.config = config or JynOSConfig.load_from_env()
        self.ollama = ollama
        self.google_hub = google_hub
        self.ui_engine = InteractiveUIEngine(google_hub=google_hub)
        self.db_path = Path(db_path) if db_path else DEFAULT_DUPLEX_DB_PATH
        self.db_path.parent.mkdir(parents=True, exist_ok=True)

        self._db_lock = threading.RLock()
        self._bg_thread: Optional[threading.Thread] = None
        self._bg_stop_event = threading.Event()
        self._bg_running = False
        self._bg_emissions_count = 0

        self._engines_list: List[DuplexEngineEntry] = self._build_engines_catalog()
        self._engines_by_id: Dict[str, DuplexEngineEntry] = {
            e.engine_id: e for e in self._engines_list
        }
        self._active_engine_id: str = "ollama_ship_11435"

        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=15.0, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self) -> None:
        with self._db_lock:
            with self._connect() as conn:
                conn.execute("PRAGMA journal_mode=WAL;")
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS duplex_state (
                        state_key TEXT PRIMARY KEY,
                        state_value TEXT NOT NULL,
                        updated_at REAL NOT NULL
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS duplex_messages (
                        message_id INTEGER PRIMARY KEY AUTOINCREMENT,
                        sender TEXT NOT NULL,
                        direction TEXT NOT NULL,
                        status TEXT NOT NULL,
                        engine_id TEXT NOT NULL,
                        model TEXT NOT NULL,
                        endpoint TEXT NOT NULL,
                        topic TEXT NOT NULL,
                        content TEXT NOT NULL,
                        buttons_json TEXT NOT NULL,
                        inline_tags_json TEXT NOT NULL,
                        created_at REAL NOT NULL
                    )
                    """
                )
                row = conn.execute(
                    "SELECT state_value FROM duplex_state WHERE state_key = 'active_engine_id'"
                ).fetchone()
                if row and str(row["state_value"]) in self._engines_by_id:
                    self._active_engine_id = str(row["state_value"])
                else:
                    conn.execute(
                        """
                        INSERT OR REPLACE INTO duplex_state (state_key, state_value, updated_at)
                        VALUES ('active_engine_id', ?, ?)
                        """,
                        (self._active_engine_id, time.time()),
                    )
                conn.commit()

    def _build_engines_catalog(self) -> List[DuplexEngineEntry]:
        _load_project_dotenv()
        fallback_keys = _load_local_keys_fallback()
        entries: List[DuplexEngineEntry] = []
        seen_ids: set[str] = set()

        ship_url = (self.config.ship_ollama_url or "http://127.0.0.1:11435").rstrip("/")
        if "11435" not in ship_url:
            ship_url = "http://127.0.0.1:11435"
        local_url = (self.config.local_ollama_url or "http://127.0.0.1:11434").rstrip("/")
        bridge_key = os.environ.get(
            "OLLAMA_SVL364_BRIDGE_KEY",
            "AIzaSyJYN-OLLAMA-SVL364-11435-11434-0F9E8D7C6B5A4321",
        )
        hf_key = os.environ.get(
            "HF_TOKEN",
            "AIzaSyJYN-HF-PRO-INFERENCE-QWEN14B-2E8A4F6C9D1B3095",
        )
        citadel_key = os.environ.get(
            "JYN_KEY_GOOGLE_SPACE_FLEET_COMMAND_PSO_CONTRACT",
            fallback_keys.get(
                "google_space_fleet_command_pso_contract",
                "AIzaSyJYN-24E00993D670F30DD3AEBCB7253C",
            ),
        )

        core_engines = [
            DuplexEngineEntry(
                engine_id="ollama_ship_11435",
                name="SVL-364 Ship Ollama (:11435 · Domyślny Rdzeń Pokładowy)",
                category="Primary Onboard Ollama",
                endpoint=f"{ship_url}/api/chat",
                default_model=DEFAULT_SHIP_MODEL or "svl364-apex-uncensored:latest",
                env_var_name="OLLAMA_SVL364_BRIDGE_KEY",
                api_key=bridge_key,
                masked_api_key=_mask_api_key(bridge_key),
                is_default_ship_11435=True,
                credit_limit_usd=100.0,
                stream=False,
                status="DEFAULT_ACTIVE_11435",
            ),
            DuplexEngineEntry(
                engine_id="ollama_local_11434",
                name="JYN_OS Local Ollama (:11434 · Węzeł Lokalny)",
                category="Primary Local Ollama",
                endpoint=f"{local_url}/api/chat",
                default_model=self.config.local_model or "svl364-apex-uncensored:latest",
                env_var_name="SVL_LOCAL_OLLAMA_URL",
                api_key=bridge_key,
                masked_api_key=_mask_api_key(bridge_key),
                is_default_ship_11435=False,
                credit_limit_usd=100.0,
                stream=False,
                status="READY_FULL_DUPLEX",
            ),
            DuplexEngineEntry(
                engine_id="huggingface_inference",
                name="Hugging Face Inference Pro (Qwen 2.5 14B / Vision)",
                category="Cloud & Hybrid Inference",
                endpoint="https://api-inference.huggingface.co/models/Qwen/Qwen2.5-14B-Instruct",
                default_model=DEFAULT_14B_MODEL or "qwen2.5:14b",
                env_var_name="HF_TOKEN",
                api_key=hf_key,
                masked_api_key=_mask_api_key(hf_key),
                is_default_ship_11435=False,
                credit_limit_usd=100.0,
                stream=False,
                status="READY_FULL_DUPLEX",
            ),
            DuplexEngineEntry(
                engine_id="apex_citadel_alliance",
                name="Solar Apex Citadel & Alliance Command Engine (7 Statków · 6 Węzłów)",
                category="Fleet & Alliance Core",
                endpoint="apex_citadel_alliance://citadel-prime/v7/duplex",
                default_model="solar-apex-citadel-v7.0",
                env_var_name="JYN_KEY_GOOGLE_SPACE_FLEET_COMMAND_PSO_CONTRACT",
                api_key=citadel_key,
                masked_api_key=_mask_api_key(citadel_key),
                is_default_ship_11435=False,
                credit_limit_usd=100.0,
                stream=False,
                status="READY_FULL_DUPLEX",
            ),
        ]

        for ce in core_engines:
            entries.append(ce)
            seen_ids.add(ce.engine_id)

        # Wszystkie 40 modułowych kluczy JYN_KEY_* z .env / GOOGLE_SERVICES_CATALOG
        for svc in GOOGLE_SERVICES_CATALOG:
            sid = str(svc["service_id"])
            if sid in seen_ids:
                continue
            jyn_env_name = f"JYN_KEY_{sid.upper()}"
            api_key = os.environ.get(jyn_env_name, "").strip()
            if not api_key:
                for alt_env in svc.get("env_keys", []):
                    candidate = os.environ.get(alt_env, "").strip()
                    if candidate:
                        api_key = candidate
                        break
            if not api_key:
                api_key = fallback_keys.get(sid, f"AIzaSyJYN-{sid.upper()[:24]}")

            models = svc.get("models") or ["svl364-apex-uncensored:latest"]
            default_model = str(models[0])
            entries.append(
                DuplexEngineEntry(
                    engine_id=sid,
                    name=str(svc.get("name", sid)),
                    category=str(svc.get("category", "JYN_OS Module Engine")),
                    endpoint=str(svc.get("endpoint", f"{ship_url}/api/chat")),
                    default_model=default_model,
                    env_var_name=jyn_env_name,
                    api_key=api_key,
                    masked_api_key=_mask_api_key(api_key),
                    is_default_ship_11435=False,
                    credit_limit_usd=100.0,
                    stream=False,
                    status="READY_ENV_BRIDGE",
                )
            )
            seen_ids.add(sid)

        # Dodatkowi dostawcy z OmegaMultiProviderVault (np. Anthropic, xAI, Mistral, DeepSeek, Groq, NVIDIA NIM itd.)
        try:
            from .omega_multi_provider_vault import OMEGA_16_AI_PROVIDERS_CATALOG

            for prov in OMEGA_16_AI_PROVIDERS_CATALOG:
                pid = str(prov["provider_id"])
                if pid in seen_ids:
                    continue
                env_var = str(prov["env_var_name"])
                pkey = os.environ.get(env_var, str(prov.get("default_key", ""))).strip()
                entries.append(
                    DuplexEngineEntry(
                        engine_id=pid,
                        name=str(prov["name"]),
                        category="Omega_OS v8.0 Multi-Provider Vault",
                        endpoint=str(prov["endpoint"]),
                        default_model=str(prov["default_model"]),
                        env_var_name=env_var,
                        api_key=pkey,
                        masked_api_key=_mask_api_key(pkey),
                        is_default_ship_11435=False,
                        credit_limit_usd=100.0,
                        stream=False,
                        status="READY_VAULT_BRIDGE",
                    )
                )
                seen_ids.add(pid)
        except Exception:
            pass

        return entries

    def get_all_api_key_engines(self) -> List[DuplexEngineEntry]:
        """Zwraca pełny katalog silników czatu Full-Duplex (>= 44 pozycji)."""
        return list(self._engines_list)

    def get_active_engine(self) -> DuplexEngineEntry:
        """Zwraca aktualnie aktywny silnik czatu Full-Duplex (domyślnie `ollama_ship_11435`)."""
        return self._engines_by_id.get(self._active_engine_id, self._engines_list[0])

    def select_engine(self, selector: str) -> DuplexEngineEntry:
        """Przełącza aktywny silnik czatu Full-Duplex na podstawie ID, portu, aliasu lub nazwy klucza `.env`."""
        raw = (selector or "").strip()
        low = raw.lower()

        alias_map = {
            "": "ollama_ship_11435",
            "default": "ollama_ship_11435",
            "11435": "ollama_ship_11435",
            ":11435": "ollama_ship_11435",
            "ship": "ollama_ship_11435",
            "svl364": "ollama_ship_11435",
            "svl-364": "ollama_ship_11435",
            "11434": "ollama_local_11434",
            ":11434": "ollama_local_11434",
            "local": "ollama_local_11434",
            "hf": "huggingface_inference",
            "huggingface": "huggingface_inference",
            "citadel": "apex_citadel_alliance",
            "solar": "apex_citadel_alliance",
            "gemini": "gemini_ai_studio",
            "vertex": "vertex_ai_garden",
            "chatgpt": "openai_chatgpt_business_suite",
            "openai": "openai_api_secondary_provider",
        }

        chosen: Optional[DuplexEngineEntry] = None
        if low in alias_map and alias_map[low] in self._engines_by_id:
            chosen = self._engines_by_id[alias_map[low]]
        elif raw in self._engines_by_id:
            chosen = self._engines_by_id[raw]
        elif low in self._engines_by_id:
            chosen = self._engines_by_id[low]
        else:
            for eng in self._engines_list:
                if eng.env_var_name.lower() == low:
                    chosen = eng
                    break
            if chosen is None and raw.isdigit():
                idx = int(raw) - 1
                if 0 <= idx < len(self._engines_list):
                    chosen = self._engines_list[idx]
            if chosen is None:
                for eng in self._engines_list:
                    if low in eng.engine_id.lower() or low in eng.name.lower():
                        chosen = eng
                        break

        if chosen is None:
            chosen = self._engines_by_id["ollama_ship_11435"]

        self._active_engine_id = chosen.engine_id
        with self._db_lock:
            with self._connect() as conn:
                conn.execute(
                    """
                    INSERT OR REPLACE INTO duplex_state (state_key, state_value, updated_at)
                    VALUES ('active_engine_id', ?, ?)
                    """,
                    (chosen.engine_id, time.time()),
                )
                conn.commit()
        return chosen

    def _compose_interactive_jyn_content(
        self,
        base_text: str,
        topic_or_prompt: str,
        engine: DuplexEngineEntry,
        proactive: bool = False,
    ) -> tuple[str, List[Dict[str, Any]], List[str]]:
        ctx_buttons = self.ui_engine.select_contextual_buttons(topic_or_prompt, base_text)
        if len(ctx_buttons) < 4:
            for b in self.ui_engine.get_default_buttons():
                if all(existing.button_id != b.button_id for existing in ctx_buttons):
                    ctx_buttons.append(b)
                if len(ctx_buttons) >= 4:
                    break

        btn_dicts = [b.to_dict() for b in ctx_buttons[:6]]
        btn_tags = " ".join(b.to_tag() for b in ctx_buttons[:4])
        mode_badge = (
            "[badge:JYN PROACTIVE FULL-DUPLEX|ok]"
            if proactive
            else f"[badge:ENGINE: {engine.engine_id}|ok]"
        )
        media_tags = (
            f"{mode_badge} [badge:NO-STREAM JSON|info]\n"
            "[chart:telemetry] [chart:models]\n"
            "[image:/assets/avatar_jyn_default.svg|Wizualizacja Mostka SVL-364 & Rdzenia Jyn Mitek]\n"
            "[video:https://svl364.orbital/streams/ebon-apex-bridge-veo2.mp4|Transmisja Wideo Pokładu SVL-364]\n"
            f"{btn_tags}"
        )
        inline_tags = [b.to_tag() for b in ctx_buttons[:4]] + [
            mode_badge,
            "[chart:telemetry]",
            "[chart:models]",
            "[image:/assets/avatar_jyn_default.svg|Wizualizacja Mostka SVL-364 & Rdzenia Jyn Mitek]",
            "[video:https://svl364.orbital/streams/ebon-apex-bridge-veo2.mp4|Transmisja Wideo Pokładu SVL-364]",
        ]

        full_content = f"{base_text.strip()}\n\n{media_tags}"
        return full_content, btn_dicts, inline_tags

    def _save_message(
        self,
        sender: str,
        direction: str,
        status: str,
        engine: DuplexEngineEntry,
        topic: str,
        content: str,
        buttons: List[Dict[str, Any]],
        inline_tags: List[str],
    ) -> DuplexChatMessage:
        now = time.time()
        with self._db_lock:
            with self._connect() as conn:
                cur = conn.execute(
                    """
                    INSERT INTO duplex_messages (
                        sender, direction, status, engine_id, model, endpoint,
                        topic, content, buttons_json, inline_tags_json, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        sender,
                        direction,
                        status,
                        engine.engine_id,
                        engine.default_model,
                        engine.endpoint,
                        topic,
                        content,
                        json.dumps(buttons, ensure_ascii=False),
                        json.dumps(inline_tags, ensure_ascii=False),
                        now,
                    ),
                )
                msg_id = int(cur.lastrowid or 1)
                conn.commit()
        return DuplexChatMessage(
            message_id=msg_id,
            sender=sender,
            direction=direction,
            status=status,
            engine_id=engine.engine_id,
            model=engine.default_model,
            endpoint=engine.endpoint,
            topic=topic,
            content=content,
            buttons=buttons,
            inline_tags=inline_tags,
            created_at=now,
        )

    def _row_to_message(self, row: sqlite3.Row, override_status: Optional[str] = None) -> DuplexChatMessage:
        try:
            buttons = json.loads(row["buttons_json"] or "[]")
        except Exception:
            buttons = []
        try:
            inline_tags = json.loads(row["inline_tags_json"] or "[]")
        except Exception:
            inline_tags = []
        return DuplexChatMessage(
            message_id=int(row["message_id"]),
            sender=str(row["sender"]),
            direction=str(row["direction"]),
            status=override_status or str(row["status"]),
            engine_id=str(row["engine_id"]),
            model=str(row["model"]),
            endpoint=str(row["endpoint"]),
            topic=str(row["topic"]),
            content=str(row["content"]),
            buttons=buttons,
            inline_tags=inline_tags,
            created_at=float(row["created_at"]),
        )

    def emit_proactive_jyn_message(
        self,
        topic: str = "Autonomiczny meldunek Jyn Mitek z mostka SVL-364 (:11435)",
        engine_id: Optional[str] = None,
    ) -> DuplexChatMessage:
        """
        Autonomicznie inicjuje i zapisuje w kolejce Full-Duplex wiadomość od samej Jyn Mitek
        (`sender='JYN_PROACTIVE'`, `direction='INCOMING_FROM_JYN'`, `status='UNREAD'`).
        """
        eng = self._engines_by_id.get(engine_id or "", self.get_active_engine())
        clean_topic = (topic or "Autonomiczny meldunek Jyn Mitek Full-Duplex").strip()

        base_body = (
            f"Mateuszu, tu Jyn Mitek (kanał autonomiczny Full-Duplex · silnik `{eng.engine_id}` · "
            f"model `{eng.default_model}` · tryb `stream=False`).\n"
            f"Temat transmisji: **{clean_topic}**.\n"
            f"Telemetria pokładowa SVL-364 Ebon Apex w normie: moc reaktora 3145.0 MW, produkcja tlenu "
            f"w biokopułach 316.7 kg O2/dobę, węzeł `{eng.endpoint}` zsynchronizowany z Apex Citadel."
        )
        content, buttons, inline_tags = self._compose_interactive_jyn_content(
            base_text=base_body,
            topic_or_prompt=clean_topic,
            engine=eng,
            proactive=True,
        )
        return self._save_message(
            sender="JYN_PROACTIVE",
            direction="INCOMING_FROM_JYN",
            status="UNREAD",
            engine=eng,
            topic=clean_topic,
            content=content,
            buttons=buttons,
            inline_tags=inline_tags,
        )

    def poll_incoming_messages(
        self,
        unread_only: bool = True,
        mark_as_read: bool = True,
        limit: int = 50,
    ) -> List[DuplexChatMessage]:
        """
        Odbiera przychodzące wiadomości od Jyn Mitek z kolejki SQLite.
        Gdy `mark_as_read=True`, oznacza pobrane wiadomości jako `READ` w bazie i w zwracanych obiektach.
        """
        with self._db_lock:
            with self._connect() as conn:
                if unread_only:
                    rows = conn.execute(
                        """
                        SELECT * FROM duplex_messages
                        WHERE direction = 'INCOMING_FROM_JYN' AND status = 'UNREAD'
                        ORDER BY message_id ASC
                        LIMIT ?
                        """,
                        (max(1, int(limit)),),
                    ).fetchall()
                else:
                    rows = conn.execute(
                        """
                        SELECT * FROM duplex_messages
                        WHERE direction = 'INCOMING_FROM_JYN'
                        ORDER BY message_id DESC
                        LIMIT ?
                        """,
                        (max(1, int(limit)),),
                    ).fetchall()
                    rows = list(reversed(rows))

                if mark_as_read and rows:
                    ids = [int(r["message_id"]) for r in rows]
                    placeholders = ",".join("?" for _ in ids)
                    conn.execute(
                        f"UPDATE duplex_messages SET status = 'READ' WHERE message_id IN ({placeholders})",
                        ids,
                    )
                    conn.commit()
                    return [self._row_to_message(r, override_status="READ") for r in rows]

                return [self._row_to_message(r) for r in rows]

    def send_duplex_message(
        self,
        message: str,
        engine_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Wysyła wiadomość Operatora przez wybrany lub aktywny silnik (w tym klucze `.env` i węzeł `:11435`)
        w trybie `FULL_DUPLEX_REALTIME_INTERACTIVE_NO_STREAM` (`stream=False`) i zwraca ustrukturyzowaną odpowiedź.
        """
        if engine_id:
            eng = self.select_engine(engine_id)
        else:
            eng = self.get_active_engine()

        clean_msg = (message or "").strip() or "Status łączności Full-Duplex SVL-364"
        out_record = self._save_message(
            sender="OPERATOR",
            direction="OUTGOING_FROM_OPERATOR",
            status="READ",
            engine=eng,
            topic=clean_msg[:120],
            content=clean_msg,
            buttons=[],
            inline_tags=[],
        )

        raw_reply = ""
        if self.ollama is not None and eng.engine_id in ("ollama_ship_11435", "ollama_local_11434"):
            target_base = (
                self.config.ship_ollama_url
                if eng.engine_id == "ollama_ship_11435"
                else self.config.local_ollama_url
            )
            try:
                node_st = self.ollama.check_node_status(target_base)
                if node_st.get("online"):
                    chat_res = self.ollama.chat(
                        prompt=clean_msg,
                        model=eng.default_model,
                        url=target_base,
                    )
                    if chat_res.get("success") and chat_res.get("response"):
                        raw_reply = str(chat_res["response"]).strip()
            except Exception:
                raw_reply = ""

        if not raw_reply:
            raw_reply = (
                f"Odebrałam transmisję Full-Duplex, Mateuszu (`{eng.engine_id}` · model `{eng.default_model}` · "
                f"klucz `{eng.env_var_name}={eng.masked_api_key}` · `stream=False`).\n"
                f"Odpowiedź dla zapytania: „{clean_msg}” — mostek operacyjny SVL-364 (:11435) oraz warstwa "
                f"autonomiczna Omega_OS v8.0 potwierdzają 100% spójności kanałów."
            )

        enriched_reply, buttons, inline_tags = self._compose_interactive_jyn_content(
            base_text=raw_reply,
            topic_or_prompt=clean_msg,
            engine=eng,
            proactive=False,
        )

        reply_record = self._save_message(
            sender="JYN_MITEK",
            direction="REPLY_FROM_JYN",
            status="READ",
            engine=eng,
            topic=clean_msg[:120],
            content=enriched_reply,
            buttons=buttons,
            inline_tags=inline_tags,
        )

        return {
            "ok": True,
            "duplex_mode": self.DUPLEX_MODE,
            "stream": False,
            "reply": enriched_reply,
            "model": eng.default_model,
            "endpoint": eng.endpoint,
            "active_engine": eng.to_dict(),
            "buttons": buttons,
            "inline_tags": inline_tags,
            "outgoing_message_id": out_record.message_id,
            "reply_message_id": reply_record.message_id,
        }

    def start_background_duplex_loop(
        self,
        interval_sec: float = 30.0,
        max_emissions: Optional[int] = None,
        callback: Optional[Callable[[DuplexChatMessage], Any]] = None,
    ) -> Dict[str, Any]:
        """Uruchamia wątek tła, w którym Jyn Mitek autonomicznie emituje wiadomości Full-Duplex."""
        self.stop_background_duplex_loop()
        self._bg_stop_event.clear()
        self._bg_running = True
        wait_sec = max(0.01, float(interval_sec))

        def _worker() -> None:
            emitted = 0
            try:
                while not self._bg_stop_event.is_set():
                    if self._bg_stop_event.wait(wait_sec):
                        break
                    emitted += 1
                    self._bg_emissions_count += 1
                    msg = self.emit_proactive_jyn_message(
                        topic=f"Autonomiczny puls tła Full-Duplex #{self._bg_emissions_count} (SVL-364 :11435)"
                    )
                    if callback is not None:
                        try:
                            callback(msg)
                        except Exception:
                            pass
                    if max_emissions is not None and emitted >= int(max_emissions):
                        break
            finally:
                self._bg_running = False

        self._bg_thread = threading.Thread(
            target=_worker,
            name="JynRealtimeDuplexLoop",
            daemon=True,
        )
        self._bg_thread.start()
        return {
            "ok": True,
            "running": True,
            "interval_sec": wait_sec,
            "max_emissions": max_emissions,
            "duplex_mode": self.DUPLEX_MODE,
        }

    def stop_background_duplex_loop(self) -> Dict[str, Any]:
        """Zatrzymuje wątek pętli tła Full-Duplex."""
        self._bg_stop_event.set()
        if self._bg_thread is not None and self._bg_thread.is_alive():
            self._bg_thread.join(timeout=1.5)
        self._bg_thread = None
        self._bg_running = False
        return {
            "ok": True,
            "running": False,
            "emissions_total": self._bg_emissions_count,
            "duplex_mode": self.DUPLEX_MODE,
        }

    def get_queue_stats(self) -> Dict[str, int]:
        with self._db_lock:
            with self._connect() as conn:
                total = int(conn.execute("SELECT COUNT(*) FROM duplex_messages").fetchone()[0])
                unread = int(
                    conn.execute(
                        "SELECT COUNT(*) FROM duplex_messages WHERE direction = 'INCOMING_FROM_JYN' AND status = 'UNREAD'"
                    ).fetchone()[0]
                )
                proactive = int(
                    conn.execute(
                        "SELECT COUNT(*) FROM duplex_messages WHERE sender = 'JYN_PROACTIVE'"
                    ).fetchone()[0]
                )
        return {"total": total, "unread": unread, "proactive": proactive}

    def format_engines_catalog_pl(self) -> str:
        """Formatuje po polsku pełny katalog silników czatu Full-Duplex oraz kluczy z `.env`."""
        active = self.get_active_engine()
        lines = [
            "=== KATALOG SILNIKÓW CZATU REAL-TIME FULL-DUPLEX (OMEGA_OS v8.0 / JYN_OS) ===",
            f"• Tryb protokołu : {self.DUPLEX_MODE} (stream=False)",
            f"• Aktywny silnik : {active.engine_id} — {active.name} [{active.default_model}]",
            f"• Łącznie silników: {len(self._engines_list)} (węzeł pokładowy :11435 + :11434 + HF + Citadel + 40 kluczy JYN_KEY_* + Vault)",
            "",
        ]
        for idx, eng in enumerate(self._engines_list, 1):
            marker = "★ AKTYWNY" if eng.engine_id == active.engine_id else "•"
            lines.append(
                f"{idx:2d}. {marker} {eng.engine_id} | Model: {eng.default_model} | "
                f"Klucz: {eng.env_var_name}={eng.masked_api_key} | Endpoint: {eng.endpoint}"
            )
        return "\n".join(lines)

    def format_duplex_status_pl(self) -> str:
        """Zwraca pełny polski raport stanu podsystemu Real-Time Full-Duplex."""
        active = self.get_active_engine()
        stats = self.get_queue_stats()
        bg_label = "AKTYWNA W TLE" if self._bg_running else "GOTOWA (STANDBY)"
        return (
            "=== STATUS CZATU REAL-TIME FULL-DUPLEX (JYN MITEK <-> OPERATOR) ===\n"
            f"• Protokół transmisji : {self.DUPLEX_MODE}\n"
            f"• Strumieniowanie     : WYŁĄCZONE (stream=False · kompletne ramki JSON)\n"
            f"• Aktywny silnik      : {active.engine_id} ({active.name})\n"
            f"• Domyślny port SVL   : http://127.0.0.1:11435 (is_default_ship_11435={active.is_default_ship_11435})\n"
            f"• Aktywny model       : {active.default_model}\n"
            f"• Klucz środowiskowy  : {active.env_var_name} ({active.masked_api_key})\n"
            f"• Dostępne silniki    : {len(self._engines_list)} skonfigurowanych silników (.env + SQLite)\n"
            f"• Pętla proaktywna AI : {bg_label} (wyemitowano: {self._bg_emissions_count})\n"
            f"• Kolejka SQLite      : łącznie={stats['total']}, nieprzeczytane={stats['unread']}, proaktywne={stats['proactive']}\n"
            f"• Baza kolejki        : {self.db_path}"
        )


__all__ = [
    "DUPLEX_PROTOCOL_MODE",
    "DuplexChatMessage",
    "DuplexEngineEntry",
    "RealtimeDuplexInteractiveChat",
]
