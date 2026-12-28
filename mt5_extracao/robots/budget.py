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


def job_key(robot_key, symbol, timeframe, variant=None):
    from mt5_extracao.timeframes import parse
    tf = parse(timeframe)
    if tf is None:
        raise ValueError(f"Timeframe inválido: {timeframe}")
    parts = [robot_key, symbol, tf.name]
    if variant:
        parts.append(variant)
    return hashlib.sha256(_json(parts).encode()).hexdigest()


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
    # O perfil privado é reservado antes do mkdir. Só suba se o componente
    # ainda não existe. Erros de acesso e links quebrados continuam bloqueando.
    path = Path(path).absolute()
    while True:
        try:
            free = shutil.disk_usage(path).free
            break
        except FileNotFoundError:
            if path == path.parent or path.is_symlink():
                raise
            path = path.parent
    proc = psutil.Process()
    io = proc.io_counters() if hasattr(proc, "io_counters") else None
    return dict(cpu=psutil.cpu_percent(interval=cpu_interval), ram=psutil.virtual_memory().percent,
                rss=proc.memory_info().rss, cpu_seconds=sum(proc.cpu_times()[:2]),
                read_bytes=getattr(io, "read_bytes", None), write_bytes=getattr(io, "write_bytes", None),
                free_bytes=free)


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


def checkpoint(db, batch_id, *, connection=None):
    from contextlib import nullcontext
    if not inspect(db.engine if connection is None else connection).has_table("_robot_batch_queue"):
        return None
    with (db.engine.connect() if connection is None else nullcontext(connection)) as conn:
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
                 validate_run=None, check_cancel=None):
        self._check_cancel = check_cancel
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
        self.user_canceled = False
        self.closed_here = False
        self.expected_revision = None
        self._sample_at = None
        self._claimed, self._owner_json = False, _json(_owner())
        self._previous_elapsed = 0.0
        self._admitted = 0
        self._jobs = {}
        self._plan = {"jobs": []}

    def cancel(self, reason="Cancelado pelo usuário; retome o lote para continuar o que falta.", *, user=False):
        # A UI não espera por I/O de publicação nem pela leitura de recursos.
        with self._reason_lock:
            if user and not self.reason:
                self.user_canceled = True
            self.reason = self.reason or reason
            self._stop.set()

    @property
    def elapsed(self):
        return self._previous_elapsed + max(0.0, self._clock() - self._start)

    def check(self, *, path=None, reserve_bytes=0):
        with self._lock:
            if self._check_cancel:
                self._check_cancel()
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
                execution=None, context=None, manifest_ids=None, claim=True, directives=None, batch_reader=None):
        """Fixa o plano uma vez; retomada relê os mesmos manifests, não a base atual."""
        if type(claim) is not bool:
            raise ValueError("A posse do plano exige booleano explícito.")
        from dataclasses import asdict
        from datetime import timedelta
        from mt5_extracao import timeframes
        from mt5_extracao.strategies import research
        from mt5_extracao.analytics import datasets
        from . import catalog, mt5_tools, backtest as backtest_mod
        entries, signatures = [], []
        # Hashes do código, sem caminhos pessoais no checkpoint.
        root = Path(__file__).resolve().parents[1]
        code = {p.relative_to(root).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
                for p in sorted(root.rglob("*.py"))}
        if directives is not None and len(directives) != len(jobs):
            raise ValueError("Plano e métodos têm quantidades diferentes. Revise o lote.")
        seen = set()
        for index, (robot, symbol, timeframe) in enumerate(jobs):
            directive = directives[index] if directives is not None else {}
            tf = timeframes.parse(timeframe)
            if tf is None:
                raise ValueError(f"Timeframe inválido: {timeframe}")
            key = job_key(robot.key, symbol, tf, directive.get("variant"))
            if key in seen:
                raise ValueError("Combinação repetida no lote; remova a duplicata antes de executar.")
            seen.add(key)
            entries.append(dict(key=key, robot=robot.key, symbol=symbol, timeframe=tf.name, kind=robot.kind))
            if directive:
                if any(directive.get(k) != v for k, v in
                       (("robot", robot.key), ("symbol", symbol), ("target", tf.name))):
                    raise ValueError("O método recebido não corresponde ao trabalho revisado.")
                entries[-1]["directive"] = json.loads(_json(directive))
            source_tf = getattr(robot, "backtest_source_timeframe", None)
            if robot.kind == catalog.PYTHON and source_tf:
                entries[-1]["source_timeframe"] = source_tf
                if tf.name not in robot.timeframes:
                    entries[-1]["preparation_error"] = f"{robot.name} não suporta o timeframe {tf.name}."
            if execution is not None:
                entries[-1]["execution"] = json.loads(_json(execution))
            signatures.append(dict(key=key, robot=robot.key, kind=robot.kind,
                                   fingerprint=catalog.fingerprint(robot) if robot.kind == catalog.MQL5 and hasattr(robot, "files") else "",
                                   preset={k: v for k, v in getattr(robot, "presets", {}).get(preset, {}).items() if k != "__file__"}))
        if manifest_ids is not None and set(manifest_ids) != {e["key"] for e in entries if e["kind"] == catalog.PYTHON}:
            raise ValueError("O plano precisa de uma revisão congelada para cada série Python.")
        from .eligibility import currency
        signature_data = dict(currency=currency(self.config), jobs=sorted(entries, key=lambda x: x["key"]),
                                 sources=sorted(signatures, key=lambda x: x["key"]), code=code, preset=preset,
                                 start=str(start), end=str(end), settings=asdict(research.backtest_config(self.config)),
                                 tester_model=mt5_tools.tester_model(self.config),
                                 runtime_code=backtest_mod._execution_code_digest())
        if context is not None:
            if directives is not None and context.get("code") and context["code"] != signature_data["runtime_code"]:
                raise ValueError("O motor mudou após a revisão. Revise o lote novamente.")
            signature_data["context"] = context
        if manifest_ids is not None:
            signature_data["manifest_ids"] = manifest_ids
        signature = hashlib.sha256(_json(signature_data).encode()).hexdigest()
        previous = checkpoint(self.db, self.batch_id) if self.db is not None else None
        if previous is not None:
            if previous["plan"].get("version") != 1:
                raise ValueError("Versão de checkpoint desconhecida; use uma versão compatível do aplicativo.")
            if previous["plan"].get("signature") != signature:
                raise ValueError("Checkpoint de outro plano/código/configuração; use um novo lote.")
            if claim and (context or {}).get("workflow") in ("plus-batch-v2", "plus-base-v2"):
                from . import batch_retry
                observed = batch_retry.revision(previous)
                if self.expected_revision and self.expected_revision != observed:
                    raise ValueError("A fila mudou. Confira a revisão antes de retomar.")
                self.expected_revision = observed
                batch_retry.verify(self.db, previous, self.check, self._validate_result, batch_reader)
            self.begin(previous["plan"], claim=claim)
            by_key = {entry["key"]: entry for entry in previous["plan"]["jobs"]}
            return [by_key[entry["key"]] for entry in entries]
        if self.expected_revision is not None:
            raise ValueError("O checkpoint não está disponível. Não foi iniciado outro lote.")
        native_end = end or datetime.now()
        native_start = start or native_end - timedelta(days=365)
        from .timings import phase
        # Um plano compartilha a primeira revisão capturada de cada fonte.
        # O memo vive só neste preparo; outro lote consulta a origem novamente.
        manifests, absent = {}, {}
        for entry in entries:
            self.check()
            if entry["kind"] == catalog.PYTHON and self.db is not None and not entry.get("preparation_error"):
                source = (entry["symbol"], entry.get("source_timeframe", entry["timeframe"]))
                directive = entry.get("directive", {})
                stop = datetime.fromisoformat(directive["end"]) if directive.get("end") else end
                if source in absent:
                    entry["preparation_error"] = absent[source]
                    continue
                try:
                    if source not in manifests:
                        with phase("capture"):
                            if manifest_ids is None:
                                snapshot = datasets.capture(self.db, *source, start, stop, guard=self.check)
                            else:
                                snapshot = datasets.load(self.db, manifest_ids[entry["key"]])
                                if ((snapshot.manifest["symbol"], snapshot.manifest["timeframe"]) != source or
                                        any(value is not None and datasets.selection_time(value) != snapshot.manifest["selection"][name]
                                            for name, value in (("start", start), ("end", end)))):
                                    raise ValueError("Revisão congelada não corresponde à série/período do plano.")
                            if batch_reader is not None:
                                batch_reader.remember(snapshot)
                        from .eligibility import snapshot_content
                        proof = snapshot_content(snapshot) if directive.get("fingerprint") else None
                        manifests[source] = (snapshot.manifest_id, proof, stop)
                    identity, proof, observed_stop = manifests[source]
                    if directive.get("fingerprint") != proof or observed_stop != stop:
                        raise ValueError("O conteúdo da série ou o contrato mudou desde a revisão. Revise o lote.")
                    entry["data_manifest_id"] = identity
                except (ValueError, OSError) as exc:
                    if manifest_ids is not None or directive.get("fingerprint"):
                        raise
                    entry["preparation_error"] = ("Sem revisão utilizável de {} {}; ".format(*source) +
                                                  "confira o histórico e inicie outro lote após corrigir os dados.")
                    if isinstance(exc, ValueError) and str(exc).startswith("Sem barras de "):
                        absent[source] = entry["preparation_error"]
            if entry["kind"] == catalog.MQL5:
                entry.update(start=native_start.isoformat(), end=native_end.isoformat())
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
        if context is not None:
            plan["context"] = json.loads(_json(context))
        self.begin(plan, claim=claim)
        return entries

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
            if self.expected_revision is not None:
                from .batch_retry import revision
                # A fila pode ter sido retomada enquanto os blocos eram conferidos.
                # Manter a linha reservada até a transferência de dono, tanto no
                # SQLite quanto no PostgreSQL. Nenhum trabalho é admitido aqui.
                if conn.dialect.name == "postgresql":
                    conn.execute(text("SELECT batch_id FROM _robot_batch_queue WHERE batch_id=:b FOR UPDATE"),
                                 {"b": self.batch_id}).first()
                else:
                    conn.execute(text("UPDATE _robot_batch_queue SET status=status WHERE batch_id=:b"),
                                 {"b": self.batch_id})
                saved = checkpoint(self.db, self.batch_id, connection=conn)
                if not saved or self.expected_revision != revision(saved):
                    raise ValueError("A fila mudou durante a conferência. Confira o estado antes de retomar.")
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

    def _validate_result(self, expected, record, reviewed):
        from . import catalog
        valid = expected is not None and all(record[field] == expected[name] for field, name in
                                              (("robot_key", "robot"), ("symbol", "symbol"), ("timeframe", "timeframe")))
        if valid and expected["kind"] == catalog.PYTHON:
            valid = record["source"] == "backtest" and record.get("data_manifest_id") == expected.get("data_manifest_id")
            directive = expected.get("directive")
            if valid and directive:
                metrics = record["metrics"]
                scope = metrics.get("comparison_context", {})
                identity = metrics.get("execution_identity", {})
                from .eligibility import currency
                from mt5_extracao.strategies import research
                valid = (record["params"] == directive["params"]
                         and identity.get("cache_eligible") is True and metrics.get("execution_receipt")
                         and (scope.get("currency") or "") == currency(self.config)
                         and scope.get("settings") == asdict(research.backtest_config(self.config))
                         and metrics.get("composition") == directive.get("composition")
                         and scope.get("trade_from") == directive.get("trade_from")
                         and identity.get("code_sha256") == reviewed.get("code"))
        elif valid:
            valid = record["source"] == "strategy tester" and all(
                record["data_" + name] == datetime.fromisoformat(expected[name]).strftime("%Y-%m-%d %H:%M:%S")
                for name in ("start", "end"))
        if not valid:
            raise ValueError("Resultado do checkpoint não corresponde ao plano/revisão; restaure a referência antes de retomar.")

    def can_reuse_pending(self, key, *, explicit):
        """Só itens sem reserva podem receber o identificador de outro lote."""
        if key in self._jobs:
            return False
        if not (self.explicit_id or explicit):
            return True
        # A retomada explícita do Plus conserva a opção da revisão.
        # Protocolos de pesquisa e outros executores mantêm suas próprias regras.
        context = self._plan.get("context") or {}
        return (context.get("workflow") == "plus-batch-v2" and not context.get("forward")
                and (context.get("request") or {}).get("resume") is True)

    def recovered(self, key, *, compact=False):
        from . import store
        prior = self._jobs.get(key)
        if prior is None:
            return None
        records = (store.load_run_summaries(self.db, run_id=prior["run_id"], with_trades=True) if compact else
                   store.load_runs(self.db, run_id=prior["run_id"]))
        if records:
            self._validate_result(self._entries.get(key), records[0], self._plan.get("context") or {})
            return records[0]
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

    def defer(self, key, reason):
        """Uma pausa encerrada antes da admissão não consome o limite de testes."""
        if self.db is not None:
            with self._lock:
                prior = self._jobs.get(key)
                self._record(key, prior["run_id"] if prior else uuid.uuid4().hex, "interrupted", reason)

    def remember(self, key, record):
        """Mantém a referência exata reutilizada, sem regravar o resultado."""
        if self.db is not None:
            with self._lock:
                prior = self._jobs.get(key)
                if prior is not None and prior["run_id"] != record["run_id"]:
                    raise ValueError("Checkpoint já reservou outro resultado; retome sem o cache legado.")
                if prior is None:
                    self._record(key, record["run_id"], "completed", "reutilizado pela identidade de execução; origem preservada")
                elif not json.loads(prior["history_json"])[-1].get("reason", "").startswith("reutilizado do checkpoint"):
                    self._record(key, record["run_id"], "completed", "reutilizado do checkpoint")

    def finish(self, *, failed=False):
        if self.user_canceled:
            self.measurements["user_canceled"] = True
            if not self._claimed and not failed and self.db is not None:
                self.measurements["canceled_before_start"] = True
                self.reason = ("Retomada cancelada durante o preparo. O plano anterior foi preservado."
                               if self.explicit_id else "Cancelado durante o preparo. Revise a seleção para iniciar outro lote.")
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
                updated = conn.execute(text("UPDATE _robot_batch_queue SET owner_json=:empty,status=:s,reason=:r,elapsed=:e,updated_at=:t,metrics_json=:m "
                                  "WHERE batch_id=:b AND owner_json=:o"),
                             dict(s=state, r=self.reason, e=self.elapsed, t=_stamp(), b=self.batch_id,
                                  o=self._owner_json, empty="{}", m=_json(self.measurements)))
            self._claimed = False
            self.closed_here = updated.rowcount == 1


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
        entry = next((e for e in self.parent._plan["jobs"] if e["key"] == self.key), None)
        if entry and entry.get("directive", {}).get("variant"):
            run["metrics"]["method_variant"] = entry["directive"]["variant"]
        if self.parent._validate_run is not None:
            self.parent._validate_run(self.key, run)

    @contextmanager
    def publication(self):
        with self.parent._lock:
            self.check()
            yield
