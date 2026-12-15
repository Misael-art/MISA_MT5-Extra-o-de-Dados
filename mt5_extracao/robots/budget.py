"""Orçamento cooperativo e checkpoint operacional das filas existentes (T20.24).

Não é um registro estatístico de tentativas nem um novo agendador. Interrupção
nativa é conferida na volta do Tester: nenhum terminal alheio é encerrado.
"""
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import threading
import time
import uuid

from sqlalchemy import inspect, text
from mt5_extracao.process_owner import current as _owner, is_alive as _alive


class Interrupted(RuntimeError):
    """Uma execução parcial não pode ser publicada como backtest completo."""


def job_key(robot_key, symbol, timeframe):
    from mt5_extracao.timeframes import parse_local
    tf = parse_local(timeframe)
    if tf is None:
        raise ValueError(f"Timeframe inválido: {timeframe}")
    return hashlib.sha256(_json([robot_key, symbol, tf.name]).encode()).hexdigest()


@dataclass(frozen=True)
class Limits:
    max_jobs: int = 0
    max_seconds: float = 0
    hard_cpu_pct: float = 0
    hard_ram_pct: float = 0
    min_free_mb: float = 256

    def __post_init__(self):
        for key, value in asdict(self).items():
            if not math.isfinite(value) or value < 0 or (key.endswith("_pct") and value > 100) or (key == "max_jobs" and value != int(value)):
                raise ValueError("Orçamento inválido; use limites não negativos e percentuais até 100.")

    @classmethod
    def from_config(cls, config):
        values = {}
        for key, default in asdict(cls()).items():
            raw = config.get("ROBOTS", "batch_" + key, fallback=str(default)) if config is not None else default
            try:
                value = float(raw)
            except (TypeError, ValueError):
                raise ValueError(f"Orçamento batch_{key} inválido; use um número não negativo.") from None
            if not math.isfinite(value) or value < 0 or (key.endswith("_pct") and value > 100) or (key == "max_jobs" and value != int(value)):
                raise ValueError(f"Orçamento batch_{key} inválido; confira [ROBOTS].")
            values[key] = int(value) if key == "max_jobs" else value
        return cls(**values)


def _stamp():
    return datetime.now(timezone.utc).isoformat()


def _json(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _sample(path, *, cpu_interval=None):
    import psutil
    import shutil
    proc = psutil.Process()
    io = proc.io_counters() if hasattr(proc, "io_counters") else None
    return dict(cpu=psutil.cpu_percent(interval=cpu_interval), ram=psutil.virtual_memory().percent,
                rss=proc.memory_info().rss, cpu_seconds=sum(proc.cpu_times()[:2]),
                read_bytes=getattr(io, "read_bytes", None), write_bytes=getattr(io, "write_bytes", None),
                free_bytes=shutil.disk_usage(path).free)


_SCHEMA_LOCK = threading.RLock()

def ensure_schema(db):
    with _SCHEMA_LOCK, db.engine.begin() as conn:
        conn.execute(text("CREATE TABLE IF NOT EXISTS _robot_batch_queue (batch_id TEXT PRIMARY KEY, "
                          "plan_json TEXT NOT NULL, owner_json TEXT NOT NULL, status TEXT NOT NULL, "
                          "reason TEXT NOT NULL, elapsed DOUBLE PRECISION NOT NULL, updated_at TEXT NOT NULL, metrics_json TEXT)"))
        if "metrics_json" not in {c["name"] for c in inspect(conn).get_columns("_robot_batch_queue")}:
            conn.execute(text("ALTER TABLE _robot_batch_queue ADD COLUMN metrics_json TEXT"))
        conn.execute(text("CREATE TABLE IF NOT EXISTS _robot_batch_jobs (batch_id TEXT NOT NULL, "
                          "job_key TEXT NOT NULL, run_id TEXT NOT NULL, status TEXT NOT NULL, "
                          "history_json TEXT NOT NULL, PRIMARY KEY (batch_id, job_key))"))


def checkpoint(db, batch_id):
    if not inspect(db.engine).has_table("_robot_batch_queue"):
        return None
    with db.engine.connect() as conn:
        row = conn.execute(text("SELECT * FROM _robot_batch_queue WHERE batch_id=:b"), {"b": batch_id}).mappings().first()
        if row is None:
            return None
        data = dict(row)
        data["plan"] = json.loads(data.pop("plan_json"))
        data["owner"] = json.loads(data.pop("owner_json"))
        data["measurements"] = json.loads(data.pop("metrics_json", None) or "{}")
        data["jobs"] = [dict(x) for x in conn.execute(text("SELECT job_key, run_id, status, history_json FROM "
                         "_robot_batch_jobs WHERE batch_id=:b ORDER BY job_key"), {"b": batch_id}).mappings()]
    for job in data["jobs"]:
        job["history"] = json.loads(job.pop("history_json"))
    return data


@contextmanager
def artifact_guard(db, config):
    """Usa o mesmo lease de Recursos que protege a limpeza de arquivos."""
    from mt5_extracao.resources import actions, policy
    with actions.exclusive(policy.archive_dir(db, policy.load(config)), "vínculos de artefatos do lote"):
        yield


def _artifact_paths(values):
    if not isinstance(values, (list, tuple)) or any(
            not isinstance(value, str) or not value or "\0" in value or not Path(value).is_absolute() for value in values):
        raise ValueError("Referência de lote inválida ou relativa; confira/restaure o contexto antes de limpar arquivos.")
    return sorted(set(values))


def retained_artifacts(db, batch_id=None, *, check=lambda: None):
    """Projeção do journal atual; sem catálogo novo, curvas, migração ou exclusão."""
    schema = inspect(db.engine)
    present = [schema.has_table(name) for name in ("_robot_batch_queue", "_robot_batch_jobs")]
    if not any(present):
        return []
    if not all(present):
        raise ValueError("Journal de lotes incompleto; confira a base antes de limpar arquivos.")
    refs = []
    where, params = (" WHERE batch_id=:b", {"b": batch_id}) if batch_id is not None else ("", {})
    try:
        with db.engine.connect() as conn:
            for row in conn.execute(text("SELECT batch_id,plan_json,status FROM _robot_batch_queue" + where), params).mappings():
                check()
                plan = json.loads(row["plan_json"])
                if not isinstance(plan, dict) or plan.get("version") != 1 or not isinstance(plan.get("jobs"), list):
                    raise ValueError()
                review = plan.get("context", {}).get("review", {})
                packages = [review["manifest_path"]] if review.get("manifest_path") else []
                for entry in plan["jobs"]:
                    execution = entry.get("execution") or {}
                    if execution.get("mode") == "preset_package":
                        packages.append(execution["manifest_path"])
                for path in _artifact_paths(packages):
                    refs.append(dict(batch_id=row["batch_id"], job_key=None, run_id=None, status=row["status"],
                                     basis="frozen_package", files=[path], directories=[str(Path(path).parent)]))
            for row in conn.execute(text("SELECT batch_id,job_key,run_id,status,history_json FROM _robot_batch_jobs" + where), params).mappings():
                check()
                history = json.loads(row["history_json"])
                if not isinstance(history, list):
                    raise ValueError()
                for index, event in enumerate(history):
                    artifacts = event.get("artifacts")
                    if artifacts is not None:
                        files, directories = _artifact_paths(artifacts["files"]), _artifact_paths(artifacts["directories"])
                        refs.append(dict(batch_id=row["batch_id"], job_key=row["job_key"], run_id=row["run_id"],
                                         status=row["status"], history_index=index, basis="native_session",
                                         files=files, directories=directories))
    except (ValueError, TypeError, KeyError, AttributeError) as error:
        raise ValueError("Referências de lotes ilegíveis ou sem caminho absoluto; preserve os arquivos e confira o journal.") from error
    return refs


class Budget:
    def __init__(self, db=None, config=None, *, limits=None, sample=None, clock=time.monotonic, batch_id=None,
                 validate_run=None):
        self.db, self.config = db, config
        self._validate_run = validate_run
        self.limits = limits or Limits.from_config(config)
        self.explicit_id = batch_id is not None
        self.batch_id = batch_id or uuid.uuid4().hex
        self._clock, self._start = clock, clock()
        self._sample = sample or (lambda path: _sample(path, cpu_interval=.05 if self.limits.hard_cpu_pct else None))
        from mt5_extracao.resources import guard
        self._write_guard = guard.make(db, config) if db is not None else None
        # O disco do banco SQLite contém os blocos/snapshots; temporários podem
        # estar em outro volume e são conferidos adicionalmente pelo consumidor.
        self.path = Path(db.db_path).resolve().parent if db is not None and getattr(db, "dialect", "") == "sqlite" else Path.cwd()
        self._lock = threading.RLock()
        self._reason_lock = threading.Lock()
        self._stop = threading.Event()
        self.reason, self.measurements = "", {}
        self._sample_at = None
        self._claimed, self._owner_json = False, _json(_owner())
        self._previous_elapsed = 0.0
        self._admitted = 0
        self._jobs = {}
        self._plan = {"jobs": []}
        self._entries = {}

    def cancel(self, reason="Cancelado pelo usuário; retome o lote para continuar o que falta."):
        # A UI não espera por I/O de publicação nem pela leitura de recursos.
        with self._reason_lock:
            self.reason = self.reason or reason
            self._stop.set()

    @property
    def elapsed(self):
        return self._previous_elapsed + max(0.0, self._clock() - self._start)

    def check(self, *, path=None, reserve_bytes=0):
        with self._lock:
            if self._stop.is_set():
                raise Interrupted(self.reason)
            if self._write_guard is not None:
                reason = self._write_guard()
                if reason:
                    self.cancel("Gravação bloqueada pela política de Recursos: " + reason)
                    raise Interrupted(self.reason)
            if self.limits.max_seconds and self.elapsed >= self.limits.max_seconds:
                self.cancel("Tempo máximo do lote atingido; aumente batch_max_seconds ou retome com outro orçamento.")
                raise Interrupted(self.reason)
            now = self._clock()
            if path is not None or self._sample_at is None or now - self._sample_at >= .25:
                try:
                    measured = self._sample(Path(path) if path is not None else self.path)
                except Exception:
                    self.cancel("Não foi possível medir os recursos; confira o disco e retome o lote.")
                    raise Interrupted(self.reason) from None
                self.measurements = dict(measured, elapsed_seconds=self.elapsed, scope="process_and_host_not_per_job",
                                         sampled_rss_peak=max(measured["rss"], self.measurements.get("sampled_rss_peak", 0)))
                self._sample_at = now
            m = self.measurements
            for key, threshold, label in (("cpu", self.limits.hard_cpu_pct, "CPU"), ("ram", self.limits.hard_ram_pct, "RAM")):
                if threshold and m[key] >= threshold:
                    self.cancel(f"Limite de {label} do lote atingido; libere recursos ou ajuste batch_hard_{key}_pct.")
            if m["free_bytes"] < self.limits.min_free_mb * 1024**2 + reserve_bytes:
                self.cancel("Disco sem espaço para a reserva do lote; libere espaço ou ajuste batch_min_free_mb.")
            if self._stop.is_set():
                raise Interrupted(self.reason)

    def prepare(self, jobs, *, start=None, end=None, preset=None, resume_latest=False,
                execution=None, context=None, manifest_ids=None, claim=True, aggregate_sources=None,
                private_native=False, review_eligibility=False, require_checkpoint=False,
                read_broker_calendar=None, same_native_window=False, native_reference=None):
        """Fixa o plano uma vez; retomada relê os mesmos manifests, não a base atual."""
        if type(claim) is not bool:
            raise ValueError("A posse do plano exige booleano explícito.")
        from dataclasses import asdict
        from datetime import timedelta
        from mt5_extracao import timeframes
        from mt5_extracao.strategies import research
        from mt5_extracao.analytics import datasets
        from . import catalog, controls, mt5_tools, backtest as backtest_mod
        jobs = list(jobs)
        entries, signatures, keys, fingerprints = [], [], set(), {}
        # Hashes do código, sem caminhos pessoais no checkpoint.
        root = Path(__file__).resolve().parents[1]
        code = {p.relative_to(root).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
                for p in sorted(root.rglob("*.py"))}
        for robot, symbol, timeframe in jobs:
            tf = timeframes.parse_local(timeframe)
            if tf is None:
                raise ValueError(f"Timeframe inválido: {timeframe}")
            key = job_key(robot.key, symbol, tf)
            if key in keys:
                raise ValueError("Combinação repetida no lote; remova a duplicata antes de executar.")
            keys.add(key)
            entries.append(dict(key=key, robot=robot.key, symbol=symbol, timeframe=tf.name, kind=robot.kind))
            source_tf = getattr(robot, "backtest_source_timeframe", None)
            if robot.kind == catalog.PYTHON and source_tf:
                entries[-1]["source_timeframe"] = source_tf
                if tf.name not in robot.timeframes:
                    entries[-1]["preparation_error"] = f"{robot.name} não suporta o timeframe {tf.name}."
            if execution is not None:
                entries[-1]["execution"] = json.loads(_json(execution))
            elif private_native and robot.kind == catalog.MQL5:
                entries[-1]["execution"] = dict(mode="native_private", preset=preset,
                                                params=controls.native_values(robot, preset),
                                                model=mt5_tools.tester_model(self.config))
            if key in (aggregate_sources or {}):
                entries[-1]["aggregate_from"] = aggregate_sources[key]
            if robot.key not in fingerprints:
                fingerprints[robot.key] = (catalog.fingerprint(robot)
                                           if robot.kind == catalog.MQL5 and hasattr(robot, "files") else "")
            signatures.append(dict(key=key, robot=robot.key, kind=robot.kind, fingerprint=fingerprints[robot.key],
                                   preset={k: v for k, v in getattr(robot, "presets", {}).get(preset, {}).items() if k != "__file__"}))
        if manifest_ids is not None and set(manifest_ids) != {e["key"] for e in entries if e["kind"] == catalog.PYTHON}:
            raise ValueError("O plano precisa de uma revisão congelada para cada série Python.")
        signature_data = dict(jobs=sorted(entries, key=lambda x: x["key"]),
                                 sources=sorted(signatures, key=lambda x: x["key"]), code=code, preset=preset,
                                 start=str(start), end=str(end), settings=asdict(research.backtest_config(self.config)),
                                 tester_model=mt5_tools.tester_model(self.config),
                                 runtime_code=backtest_mod._execution_code_digest())
        if context is not None:
            signature_data["context"] = context
        if review_eligibility:
            signature_data["review_eligibility"] = True
        if same_native_window:
            signature_data["same_native_window"] = True
        if manifest_ids is not None:
            signature_data["manifest_ids"] = manifest_ids
        if native_reference is not None:
            signature_data["native_reference"] = native_reference
        signature = hashlib.sha256(_json(signature_data).encode()).hexdigest()
        previous = checkpoint(self.db, self.batch_id) if self.db is not None else None
        if require_checkpoint and previous is None:
            raise ValueError("Checkpoint ausente. Reabra a campanha ou prepare uma nova prévia.")
        if previous is not None:
            if previous["plan"].get("version") != 1:
                raise ValueError("Versão de checkpoint desconhecida; use uma versão compatível do aplicativo.")
            if previous["plan"].get("signature") != signature:
                raise ValueError("Checkpoint de outro plano/código/configuração; use um novo lote.")
            self.begin(previous["plan"], claim=claim)
            by_key = {entry["key"]: entry for entry in previous["plan"]["jobs"]}
            return [by_key[entry["key"]] for entry in entries]
        reference = {}
        if native_reference is not None:
            saved = checkpoint(self.db, native_reference)
            if (not private_native or not same_native_window or saved is None
                    or saved["plan"].get("context") != context):
                raise ValueError("A campanha precisa do checkpoint nativo do controle.")
            reference = {entry["key"]: entry for entry in saved["plan"]["jobs"]}
            for entry in entries:
                prior = reference.get(entry["key"])
                if (entry["kind"] != catalog.MQL5 or prior is None or prior["kind"] != catalog.MQL5
                        or prior.get("aggregate_from") != entry.get("aggregate_from")):
                    raise ValueError("A série ou sua fonte diverge do controle da campanha.")
        native_end = end or datetime.now()
        native_start = start or native_end - timedelta(days=365)
        # Um plano compartilha a primeira revisão capturada de cada fonte.
        # O memo vive só neste preparo; outro lote consulta a origem novamente.
        manifests, capture_errors, strategies, native_errors = {}, {}, {}, {}
        source_manifests = {}
        source_keys = {(entry["symbol"], entry["aggregate_from"]) for entry in entries if "aggregate_from" in entry}
        source_asset = None
        for entry, (robot, _, _) in zip(entries, jobs):
            self.check()
            if reference:
                prior = reference[entry["key"]]
                entry.update({key: prior[key] for key in ("start", "end", "local_data_manifest_id",
                             "broker_calendar", "preparation_error") if key in prior})
                continue
            native = entry["kind"] == catalog.MQL5
            if private_native and native:
                from ..presets import NATIVE_PRESET_KEYS
                if entry["robot"] in NATIVE_PRESET_KEYS:
                    entry["preparation_error"] = "Este Expert exige um pacote de preset revisado na aba Robôs."
                    continue
                if timeframes.parse(entry["timeframe"]) is None:
                    entry["preparation_error"] = "Este timeframe local não possui período nativo no Strategy Tester."
                    continue
                if review_eligibility:
                    from mt5_extracao.composition.native import runtime_binding_required
                    if robot.key not in native_errors:
                        try:
                            error = ""
                            if runtime_binding_required(robot):
                                error = "Este Expert exige um pacote de preset revisado na aba Robôs."
                            elif not robot.has_source:
                                error = "Fonte indisponível para conferir e observar a sessão privada."
                        except ValueError as exc:
                            error = str(exc)
                        native_errors[robot.key] = error
                    if native_errors[robot.key]:
                        entry["preparation_error"] = native_errors[robot.key]
                        continue
            if entry.get("preparation_error"):
                continue
            if (entry["kind"] == catalog.PYTHON or private_native and native) and self.db is not None:
                try:
                    symbol = entry["symbol"]
                    timeframe = entry.get("source_timeframe", entry["timeframe"])
                    base = entry.get("aggregate_from") if "source_timeframe" not in entry else None
                    if symbol != source_asset:
                        source_manifests.clear()
                        source_asset = symbol
                    source = (symbol, timeframe, base)
                    if source in capture_errors:
                        raise ValueError(capture_errors[source])
                    parent_key = (symbol, base, None)
                    if base and parent_key in capture_errors:
                        raise ValueError(capture_errors[parent_key])
                    if source not in manifests:
                        if manifest_ids is None and base and (symbol, base) not in source_manifests:
                            try:
                                source_manifests[symbol, base] = datasets.capture(
                                    self.db, symbol, base, start, end, guard=self.check)
                            except ValueError as error:
                                if review_eligibility:
                                    capture_errors[parent_key] = str(error)
                                raise
                        if manifest_ids is None:
                            parent = source_manifests.get((symbol, base))
                            extra = dict(aggregate_from=parent, guard=self.check) if base or private_native else {}
                            if parent is not None and read_broker_calendar is not None:
                                extra["read_broker_calendar"] = read_broker_calendar
                            try:
                                snapshot = datasets.capture(self.db, symbol, timeframe, start, end, **extra)
                            except ValueError as error:
                                if review_eligibility:
                                    capture_errors[source] = str(error)
                                raise
                            if base is None and (symbol, timeframe) in source_keys:
                                source_manifests[symbol, timeframe] = snapshot
                        else:
                            snapshot = datasets.load(self.db, manifest_ids[entry["key"]])
                            if ((snapshot.manifest["symbol"], snapshot.manifest["timeframe"]) != source[:2] or
                                    any(value is not None and datasets.selection_time(value) != snapshot.manifest["selection"][name]
                                        for name, value in (("start", start), ("end", end)))):
                                raise ValueError("Revisão congelada não corresponde à série/período do plano.")
                        manifest = snapshot.manifest
                        proof = manifest["derivation"].get("aggregation", {}).get("calendar")
                        manifests[source] = (snapshot.manifest_id, manifest["period"],
                                             snapshot.quality if private_native or review_eligibility else None, proof)
                    manifest_id, period, quality, proof = manifests[source]
                    if native:
                        from mt5_extracao.analytics import data_eligibility
                        from mt5_extracao.trade_analytics.trajectories.clocks import bar_end_in_source
                        if same_native_window and timeframe == "D1" and base is not None and proof is None:
                            raise ValueError("Conecte o MT5 e prepare outra prévia para verificar o calendário do D1.")
                        eligibility = data_eligibility.evaluate(quality, ["ohlcv"])
                        if not eligibility["eligible"]:
                            raise ValueError(" ".join(eligibility["reasons"]))
                        begin = datetime.fromisoformat(period["first"]).replace(hour=0, minute=0, second=0, microsecond=0)
                        finish = bar_end_in_source(period["last"], timeframe).ceil("D")
                        entry.update(start=begin.isoformat(), end=finish.isoformat(),
                                     local_data_manifest_id=manifest_id)
                        if proof is not None:
                            entry["broker_calendar"] = proof
                    else:
                        if review_eligibility:
                            from mt5_extracao.strategies import get_strategy
                            if entry["robot"] not in strategies:
                                strategies[entry["robot"]] = get_strategy(entry["robot"].split(":", 1)[1])
                            backtest_mod.python_data_eligibility(strategies[entry["robot"]], period["rows"], quality)
                        entry["data_manifest_id"] = manifest_id
                except (ValueError, OSError) as error:
                    if manifest_ids is not None:
                        raise
                    entry["preparation_error"] = f"Sem revisão utilizável de {entry['symbol']} {entry['timeframe']}. {error}"
            if native and not private_native:
                entry.update(start=native_start.isoformat(), end=native_end.isoformat())
        if same_native_window:
            self._align_native_windows(entries)
        if resume_latest and not self.explicit_id and self.db is not None and inspect(self.db.engine).has_table("_robot_batch_queue"):
            with self.db.engine.connect() as conn:
                candidates = conn.execute(text("SELECT batch_id,plan_json FROM _robot_batch_queue "
                                               "ORDER BY updated_at DESC,batch_id DESC")).mappings().all()
            current_data = {entry["key"]: entry.get("data_manifest_id") for entry in entries if entry["kind"] == catalog.PYTHON}
            for candidate in candidates:
                try:
                    old = json.loads(candidate["plan_json"])
                except (TypeError, ValueError):
                    continue
                if old.get("version") != 1 or old.get("signature") != signature:
                    continue
                old_data = {entry["key"]: entry.get("data_manifest_id") for entry in old["jobs"] if entry["kind"] == catalog.PYTHON}
                if old_data != current_data:
                    continue
                self.batch_id = candidate["batch_id"]
                self.begin(old, claim=claim)
                by_key = {entry["key"]: entry for entry in old["jobs"]}
                return [by_key[entry["key"]] for entry in entries]
        plan = dict(version=1, signature=signature, jobs=entries)
        if native_reference is not None:
            plan["native_reference"] = native_reference
        if context is not None:
            plan["context"] = json.loads(_json(context))
        self.begin(plan, claim=claim)
        return entries

    @staticmethod
    def _align_native_windows(entries):
        from .catalog import MQL5

        native = [entry for entry in entries if entry["kind"] == MQL5 and not entry.get("preparation_error")]
        if not native:
            return
        first = max(entry["start"] for entry in native)
        end = min(entry["end"] for entry in native)
        holes = sorted({day for entry in native for day in entry.get("broker_calendar", {}).get("rejected_days", [])
                        if first[:10] <= day < end[:10]})
        error = ""
        if first >= end:
            error = "As séries elegíveis não têm um intervalo comum no Strategy Tester."
        elif holes:
            dates = ", ".join(holes[:5]) + ("…" if len(holes) > 5 else "")
            error = f"Janela comum contém pregões sem cobertura local conciliada: {dates}."
        for entry in native:
            if error:
                entry["preparation_error"] = error
            else:
                entry.update(start=first, end=end)

    def begin(self, plan, *, claim=True):
        """Plano fechado; a identidade inclui as revisões escolhidas pelo chamador."""
        self.check()
        if self.db is None:
            return
        if claim:
            owner = _owner()
            if not isinstance(owner, dict) or not owner.get("host_scope") or _json(owner) != self._owner_json:
                raise ValueError("Não foi possível confirmar a identidade deste executor; confira o estado antes de iniciar.")
        ensure_schema(self.db)
        payload = _json(plan)
        with self.db.engine.begin() as conn:
            conn.execute(text("INSERT INTO _robot_batch_queue (batch_id, plan_json, owner_json, status, reason, elapsed, updated_at) "
                              "VALUES (:b,:p,:empty,:state,:reason,0,:t) ON CONFLICT (batch_id) DO NOTHING"),
                         {"b": self.batch_id, "p": payload, "t": _stamp(), "empty": "{}", "state": "pending", "reason": ""})
            row = conn.execute(text("SELECT plan_json, owner_json, status, elapsed FROM _robot_batch_queue WHERE batch_id=:b"), {"b": self.batch_id}).mappings().one()
            if row["plan_json"] != payload:
                raise ValueError("Checkpoint de outro plano/código/dados; use um novo identificador de lote.")
            if not claim:
                self._plan = plan
                return
            if row["status"] not in {"pending", "running", "completed", "interrupted", "failed"}:
                raise ValueError("Estado desconhecido do lote. Confira o checkpoint antes de retomar.")
            previous = json.loads(row["owner_json"])
            if not isinstance(previous, dict) or (not previous and row["status"] == "running"):
                raise ValueError("A identidade do executor está indisponível. Confira o encerramento antes de retomar.")
            if previous and _alive(previous):
                raise ValueError("Há um executor ativo ou com encerramento ainda não confirmado. "
                                 "Consulte o estado antes de retomar.")
            elapsed = float(row["elapsed"])
            if not math.isfinite(elapsed) or elapsed < 0:
                raise ValueError("Tempo do checkpoint inválido; confira o lote antes de retomar.")
            jobs = {x["job_key"]: dict(x) for x in conn.execute(text("SELECT * FROM _robot_batch_jobs WHERE batch_id=:b"),
                                                              {"b": self.batch_id}).mappings()}
            admitted = 0
            for job in jobs.values():
                history = json.loads(job["history_json"])
                if (not isinstance(history, list) or not history
                        or any(not isinstance(event, dict) or event.get("status") not in
                               {"running", "completed", "interrupted", "failed"} for event in history)
                        or history[-1]["status"] != job["status"]):
                    raise ValueError("Histórico do checkpoint inválido; confira o lote antes de retomar.")
                admitted += sum(event["status"] == "running" for event in history)
            changed = conn.execute(text("UPDATE _robot_batch_queue SET owner_json=:o, status=:s, reason=:r, updated_at=:t "
                                        "WHERE batch_id=:b AND owner_json=:old AND status=:old_state AND plan_json=:plan"),
                                   {"b": self.batch_id, "o": self._owner_json, "old": row["owner_json"],
                                    "old_state": row["status"], "plan": payload, "t": _stamp(),
                                    "s": "running", "r": ""}).rowcount
            if changed != 1:
                raise ValueError("O checkpoint mudou. Consulte o estado antes de retomar.")
        self._previous_elapsed, self._jobs, self._admitted = elapsed, jobs, admitted
        self._plan = plan
        self._entries = {entry["key"]: entry for entry in plan["jobs"]}
        self._claimed = True

    def admit(self, key):
        with self._lock:
            if self.db is not None and not self._claimed:
                raise ValueError("Assuma o plano pelo executor antes de admitir um job.")
            self.check()
            if self.limits.max_jobs and self._admitted >= self.limits.max_jobs:
                # O teto de admissões não cancela testes já admitidos.
                with self._reason_lock:
                    self.reason = self.reason or "Orçamento de testes do lote atingido; aumente batch_max_jobs ao retomar os itens restantes."
                raise Interrupted(self.reason)
            self._admitted += 1
            prior = self._jobs.get(key)
            run_id = prior["run_id"] if prior else uuid.uuid4().hex
            if self.db is not None:
                self._record(key, run_id, "running", "")
            return JobBudget(self, key, run_id)

    def recovered(self, key):
        from . import store
        prior = self._jobs.get(key)
        if prior is None:
            return None
        records = store.load_runs(self.db, run_id=prior["run_id"])
        if records:
            from . import catalog
            record = records[0]
            expected = self._entries.get(key)
            valid = expected is not None and all(record[field] == expected[name] for field, name in
                                                  (("robot_key", "robot"), ("symbol", "symbol"), ("timeframe", "timeframe")))
            if valid and expected["kind"] == catalog.PYTHON:
                valid = record["source"] == "backtest" and record.get("data_manifest_id") == expected.get("data_manifest_id")
            elif valid:
                valid = record["source"] == "strategy tester" and all(
                    record["data_" + name] == datetime.fromisoformat(expected[name]).strftime("%Y-%m-%d %H:%M:%S")
                    for name in ("start", "end"))
            if not valid:
                raise ValueError("Resultado do checkpoint não corresponde ao plano/revisão; restaure a referência antes de retomar.")
            return record
        if prior["status"] == "completed":
            raise ValueError("Resultado do checkpoint está ausente; restaure o artefato antes de retomar.")
        return None

    def _record(self, key, run_id, state, reason, conn=None):
        previous = self._jobs.get(key, {})
        history = json.loads(previous.get("history_json", "[]"))
        history.append(dict(status=state, reason=reason, at=_stamp()))
        params = dict(b=self.batch_id, k=key, r=run_id, s=state, h=_json(history))
        sql = text("INSERT INTO _robot_batch_jobs (batch_id,job_key,run_id,status,history_json) VALUES (:b,:k,:r,:s,:h) "
                   "ON CONFLICT (batch_id,job_key) DO UPDATE SET status=:s, history_json=:h")
        if conn is not None:
            conn.execute(sql, params)
        else:
            with self.db.engine.begin() as connection:
                connection.execute(sql, params)
        if conn is None:
            self._jobs[key] = dict(job_key=key, run_id=run_id, status=state, history_json=params["h"])

    def remember(self, key, record):
        """Mantém a referência exata reutilizada, sem regravar o resultado."""
        if self.db is not None:
            with self._lock:
                prior = self._jobs.get(key)
                if prior is not None and prior["run_id"] != record["run_id"]:
                    raise ValueError("Checkpoint já reservou outro resultado; retome sem o cache legado.")
                if prior is None:
                    self._record(key, record["run_id"], "completed", "reutilizado pela identidade de execução; origem preservada")

    def finish(self, *, failed=False):
        if self.db is not None and self._claimed:
            state = "interrupted" if self._stop.is_set() or self.reason else "failed" if failed else "completed"
            with self.db.engine.begin() as conn:
                unfinished = conn.execute(text("SELECT job_key,run_id FROM _robot_batch_jobs "
                                               "WHERE batch_id=:b AND status=:s"),
                                          {"b": self.batch_id, "s": "running"}).mappings().all()
                if unfinished and state == "completed":
                    state = "failed"
                    self.reason = "Executor retornou sem publicar um resultado completo; confira o checkpoint."
                for job in unfinished:
                    self._record(job["job_key"], job["run_id"], "interrupted", self.reason or "execução sem publicação", conn)
                conn.execute(text("UPDATE _robot_batch_queue SET owner_json=:empty,status=:s,reason=:r,elapsed=:e,updated_at=:t,metrics_json=:m "
                                  "WHERE batch_id=:b AND owner_json=:o"),
                             dict(s=state, r=self.reason, e=self.elapsed, t=_stamp(), b=self.batch_id,
                                  o=self._owner_json, empty="{}", m=_json(self.measurements)))
            self._claimed = False


class JobBudget:
    def __init__(self, parent, key, run_id):
        self.parent, self.key, self.run_id = parent, key, run_id

    def check(self, **kwargs):
        self.parent.check(**kwargs)

    def result(self, state, reason="", conn=None):
        if self.parent.db is not None:
            with self.parent._lock:
                self.parent._record(self.key, self.run_id, state, reason, conn)

    def retain_artifacts(self, *, files=(), directories=()):
        """Vincula antes de criar arquivos; a tentativa e suas falhas permanecem no journal."""
        files, directories = _artifact_paths(files), _artifact_paths(directories)
        parent = self.parent
        if parent.db is None or not parent._claimed:
            raise ValueError("Artefatos exigem um job admitido no journal com posse válida.")
        with artifact_guard(parent.db, parent.config), parent._lock:
            parent.check()
            with parent.db.engine.begin() as conn:
                owner = conn.execute(text("SELECT owner_json FROM _robot_batch_queue WHERE batch_id=:b"),
                                     {"b": parent.batch_id}).scalar_one()
                row = conn.execute(text("SELECT run_id,status,history_json FROM _robot_batch_jobs WHERE batch_id=:b AND job_key=:k"),
                                   {"b": parent.batch_id, "k": self.key}).mappings().one()
                if owner != parent._owner_json or row["run_id"] != self.run_id or row["status"] != "running":
                    raise ValueError("O vínculo exige o proprietário e a tentativa em andamento; referências preservadas.")
                history = json.loads(row["history_json"])
                previous = history[-1].get("artifacts", dict(files=[], directories=[]))
                history[-1]["artifacts"] = dict(files=_artifact_paths(previous["files"] + files),
                                                directories=_artifact_paths(previous["directories"] + directories))
                payload = _json(history)
                parent.check(reserve_bytes=len(payload.encode("utf-8")))
                conn.execute(text("UPDATE _robot_batch_jobs SET history_json=:h WHERE batch_id=:b AND job_key=:k"),
                             {"h": payload, "b": parent.batch_id, "k": self.key})
            parent._jobs[self.key]["history_json"] = payload

    def provenance(self):
        """Contexto revisado do consumidor, ligado ao mesmo journal e publicação."""
        plan = self.parent._plan
        context = plan.get("context", {}).get("provenance") if plan else None
        if context is None:
            return None
        entry = next(item for item in plan["jobs"] if item["key"] == self.key)
        return dict(json.loads(_json(context)), batch_id=self.parent.batch_id,
                    plan_signature=plan["signature"], job_key=self.key,
                    symbol=entry["symbol"], timeframe=entry["timeframe"],
                    data_manifest_id=entry.get("data_manifest_id"))

    def validate_run(self, run):
        if self.parent._validate_run is not None:
            self.parent._validate_run(self.key, run)

    @contextmanager
    def publication(self):
        with self.parent._lock:
            self.check()
            yield
