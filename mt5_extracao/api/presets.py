"""Compor no MT5 Plus: presets Default/Manual por Expert × ativo × TF, pelos serviços do percurso do Tk.

Abrir cria o Default imutável do perfil efetivo quando ainda não existe (``presets.defaults.ensure_default``, o mesmo
que o Tk faz ao abrir). Detalhe, comparação e pacote só leem; o pacote é o de ``presets.manual.export_package``, o
mesmo que "Exportar pacote" grava em pasta. Nada aqui executa o MT5, aplica preset em conta ou envia ordem.
"""
import io
import json
import threading
import weakref
import zipfile
from typing import Optional

from .studies import StudyError


_CATALOG_LOCK = threading.Lock()
_CATALOG = {"key": None, "at": 0.0, "robots": []}
CATALOG_SECONDS = 30      # ler a biblioteca MQL5 custa ~1 s (fontes + fingerprint); mudança aparece em até 30 s


def _catalog(config, db) -> list:
    import time
    from mt5_extracao.robots import catalog, store
    folders = config.get("ROBOTS", "library_dirs", fallback="") if config is not None else ""
    risk = config.getfloat("STRATEGY", "risk_per_trade", fallback=0.01) if config is not None else 0.01
    key = (folders, risk)
    # Compor e Campanhas pedem o catálogo em paralelo. Compartilhar a leitura,
    # sem reutilizar a identidade numérica de uma conexão já encerrada.
    with _CATALOG_LOCK:
        now = time.monotonic()
        previous = _CATALOG.get("db_ref")
        if (previous is not None and previous() is db and _CATALOG["key"] == key
                and now - _CATALOG["at"] < CATALOG_SECONDS):
            return _CATALOG["robots"]
        robots = catalog.load_catalog(config, db, summary_runs=store.load_run_summaries(db))
        try:
            reference = weakref.ref(db)
        except TypeError:
            return robots
        _CATALOG.update(db_ref=reference, key=key, at=now, robots=robots)
        return robots


def _robot(config, db, robot_key: str):
    robot = next((r for r in _catalog(config, db) if r.key == robot_key), None)
    if robot is None:
        raise StudyError("robo_ausente", "Robô não encontrado no catálogo (biblioteca em [ROBOTS] library_dirs).", 404)
    return robot


def robots(config, db) -> list:
    """Experts MQL5 do catálogo e se o perfil nativo aprovado aceita a fonte encontrada (motivo quando não)."""
    from mt5_extracao.robots import catalog
    from mt5_extracao.composition.profiles import native_adapter_profile
    out = []
    for robot in _catalog(config, db):
        if robot.kind != catalog.MQL5:
            continue
        try:
            fingerprint, _inputs, level, revision = native_adapter_profile(robot)
            row = {"eligible": True, "reason": None, "profile_level": level, "hadouken_revision": revision,
                   "fingerprint": fingerprint}
        except ValueError as error:
            row = {"eligible": False, "reason": str(error)}
        out.append({"key": robot.key, "name": robot.name, "version": robot.version, **row})
    return sorted(out, key=lambda r: (not r["eligible"], r["key"]))


def _summary(item, robot) -> dict:
    from mt5_extracao.composition.profiles import native_adapter_profile
    source = item.manifest["native"]["robot"]
    try:
        fingerprint = native_adapter_profile(robot)[0]
    except ValueError:
        fingerprint = None
    identity = item.identity
    return {"preset_id": identity.id, "revision": identity.revision, "category": identity.category,
            "label": identity.label, "config_hash": item.composition.config_hash, "filename": item.name.filename,
            "source_version": source["version"], "source_fingerprint": source["fingerprint"],
            # Revisão de outra fonte só se consulta (Tk: sem conversão automática de lotes).
            "source_compatible": source["version"] == robot.version and source["fingerprint"] == fingerprint}


def open_presets(config, db, robot_key: str, symbol: str, timeframe: str) -> dict:
    """"Abrir presets" do Tk (_load): Default efetivo + Manuais do contexto + seleção gravada."""
    from mt5_extracao import timeframes
    from mt5_extracao.presets import defaults, manual, store
    robot = _robot(config, db, robot_key)
    tf = timeframes.parse(timeframe) if isinstance(timeframe, str) else None
    if not isinstance(symbol, str) or not symbol.strip() or tf is None:
        raise StudyError("parametro_invalido", "Escolha ativo e timeframe antes de abrir os presets.")
    try:
        default = defaults.ensure_default(db, robot, symbol=symbol, timeframe=tf.name)
    except ValueError as error:
        raise StudyError("perfil_recusado", str(error))
    items = [default] + manual.list_manual(db, robot.key, symbol, tf.name)
    chosen = store.selected_preset(db, robot.key, symbol, tf.name)
    if chosen and all(item.identity.id != chosen.identity.id for item in items):
        items.append(chosen)
    selected = chosen.identity.id if chosen else default.identity.id
    return {"robot": robot.key, "symbol": symbol, "timeframe": tf.name, "selected": selected,
            "items": [_summary(item, robot) for item in items]}


def list_context(config, db, robot_key: str, symbol: str, timeframe: str) -> dict:
    """Lê Default efetivo e Manuais existentes sem qualquer gravação."""
    from mt5_extracao import timeframes
    from mt5_extracao.presets import defaults, manual, store
    robot = _robot(config, db, robot_key)
    tf = timeframes.parse(timeframe) if isinstance(timeframe, str) else None
    if not isinstance(symbol, str) or not symbol.strip() or tf is None:
        raise StudyError("parametro_invalido", "Escolha ativo e timeframe antes de consultar os presets.")
    try:
        default = defaults.lookup_default(db, robot, symbol=symbol, timeframe=tf.name)
        items = ([default] if default else []) + manual.list_manual(db, robot.key, symbol, tf.name)
        chosen = store.selected_preset(db, robot.key, symbol, tf.name)
    except ValueError as error:
        raise StudyError("perfil_recusado", str(error))
    if chosen and all(item.identity.id != chosen.identity.id for item in items):
        items.append(chosen)
    selected = (chosen or default or (items[0] if items else None))
    return {"robot":robot.key,"symbol":symbol,"timeframe":tf.name,
            "selected":selected.identity.id if selected else None,"default_missing":default is None,
            "items":[_summary(item,robot) for item in items]}


def _flatten(value, prefix=""):
    if isinstance(value, dict):
        out = {}
        for key in sorted(value):
            out.update(_flatten(value[key], f"{prefix}.{key}" if prefix else str(key)))
        return out
    return {prefix: value}


def _get(db, preset_id: str, revision=None):
    """Como o Tk carrega: Manual com o nome atual (renomear muda só a apresentação); Default como gravado."""
    from mt5_extracao.presets import manual, store
    item = store.get_preset(db, preset_id, revision)
    if item is not None and item.identity.category == "Manual":
        return manual.get_manual(db, preset_id, revision)
    return item


def detail(config, db, robot_key: str, preset_id: str, revision: Optional[int] = None) -> dict:
    robot = _robot(config, db, robot_key)
    item = _get(db, preset_id, revision)
    if item is None:
        raise StudyError("preset_ausente", "Preset ou revisão não encontrado nesta base.", 404)
    manifest = item.manifest
    return {**_summary(item, robot), "composition": item.composition.to_dict(),
            "native_parameters": manifest["native"].get("parameters"), "test_context": manifest.get("test_context"),
            "set_text": getattr(item, "record", item).set_bytes.decode("utf-16"), "parameters_sha256": manifest.get("parameters_sha256")}


def compare(config, db, robot_key: str, left: tuple, right: tuple) -> dict:
    """Comparação antes de aplicar: composição e parâmetros nativos, campo a campo (ausência ≠ zero)."""
    a, b = (detail(config, db, robot_key, ident, rev) for ident, rev in (left, right))
    rows = []
    for section, key in (("composição", "composition"), ("parâmetro nativo", "native_parameters")):
        fa, fb = _flatten(a[key] or {}), _flatten(b[key] or {})
        for path in sorted(set(fa) | set(fb)):
            va, vb = fa.get(path, "ausente"), fb.get(path, "ausente")
            if va != vb:
                rows.append({"section": section, "path": path, "left": va, "right": vb})
    return {"left": {k: a[k] for k in ("preset_id", "revision", "label", "category", "config_hash")},
            "right": {k: b[k] for k in ("preset_id", "revision", "label", "category", "config_hash")},
            "same_configuration": a["config_hash"] == b["config_hash"], "differences": rows}


def package_zip(config, db, robot_key: str, preset_id: str, revision: Optional[int], *, start: str = "",
                end: str = "", deposit: Optional[float] = None, model: str = "0") -> dict:
    """"Exportar pacote" do Tk como download: .set (UTF-16) e manifesto, os mesmos bytes de export_preset."""
    from mt5_extracao.presets import manual
    from mt5_extracao.presets.compiler import TestContext
    robot = _robot(config, db, robot_key)
    context = None
    if start or end or deposit is not None or model != "0":
        try:
            context = TestContext(start, end, deposit=float(deposit) if deposit is not None else -1.0, model=model)
        except (ValueError, TypeError) as error:
            raise StudyError("parametro_invalido", str(error))
    try:
        package = manual.export_package(db, robot, preset_id, revision=revision, test_context=context)
    except ValueError as error:
        raise StudyError("pacote_recusado", str(error))
    filename = package.manifest["parameters_file"]
    manifest_name = filename.rsplit(".", 1)[0] + ".manifest.json"
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(f"{package.execution_hash[:16]}/{filename}", package.set_bytes)
        archive.writestr(f"{package.execution_hash[:16]}/{manifest_name}", package.to_json().encode("utf-8"))
    return {"bytes": buffer.getvalue(), "filename": f"{filename.rsplit('.', 1)[0]}.zip",
            "execution_hash": package.execution_hash, "manifest": json.loads(package.to_json())}


# --- Editar, salvar revisão, Salvar como Manual, Renomear, Importar e consultar (percurso de presets do Tk) -------

MAX_PACKAGE_BYTES = 2 * 1024 * 1024


def _retype(value, reference):
    """JSON do navegador perde float inteiro (2.0 → 2): devolve o tipo da revisão de origem quando o valor é igual."""
    if isinstance(value, dict) and isinstance(reference, dict):
        return {k: _retype(v, reference.get(k)) for k, v in value.items()}
    if isinstance(value, list) and isinstance(reference, list) and len(value) == len(reference):
        return [_retype(v, r) for v, r in zip(value, reference)]
    if type(value) is int and type(reference) is float and float(value) == reference:
        return float(value)
    return value


def _composition(robot, source, value):
    """Composição editada conferida como na prévia do Tk: Composition + adaptador nativo, mesmo ativo/TF."""
    from mt5_extracao.composition import Composition, native
    if not isinstance(value, dict):
        raise StudyError("parametro_invalido", "Envie a composição editada como objeto JSON.")
    try:
        composition = Composition(_retype(value, source.composition.to_dict()))
        if composition.to_dict()["context"] != source.composition.to_dict()["context"]:
            raise ValueError("A revisão conserva ativo/TF; salve outro Manual para outro contexto.")
        native.native_adapter(composition, robot)
    except (KeyError, TypeError, ValueError, OverflowError) as error:
        raise StudyError("composicao_recusada", str(error).strip("'\""))
    return composition


def _after(config, db, robot, item) -> dict:
    """Como o Tk depois de salvar: a revisão nova fica selecionada no contexto e a lista é reaberta."""
    from mt5_extracao.presets import store
    ctx = item.composition.to_dict()["context"]
    store.select_preset(db, robot.key, ctx["symbol"], ctx["timeframe"], item.identity.id, item.identity.revision)
    return {"item": _summary(item, robot),
            **open_presets(config, db, robot.key, ctx["symbol"], ctx["timeframe"])}


def check(config, db, robot_key: str, preset_id: str, revision, composition) -> dict:
    """Confere a edição sem gravar: devolve a composição normalizada, o hash e o que muda em relação à revisão."""
    robot = _robot(config, db, robot_key)
    source = _get(db, preset_id, revision)
    if source is None:
        raise StudyError("preset_ausente", "Preset ou revisão não encontrado nesta base.", 404)
    edited = _composition(robot, source, composition)
    before, after = _flatten(source.composition.to_dict()), _flatten(edited.to_dict())
    changes = [{"path": p, "before": before.get(p, "ausente"), "after": after.get(p, "ausente")}
               for p in sorted(set(before) | set(after)) if before.get(p, "ausente") != after.get(p, "ausente")]
    return {"composition": edited.to_dict(), "config_hash": edited.config_hash,
            "same_configuration": edited.config_hash == source.composition.config_hash, "changes": changes}


def save_revision(config, db, robot_key: str, preset_id: str, composition, expected_revision) -> dict:
    """"Salvar revisão" do Tk: só Manual; repetir sem mudança não cria revisão."""
    from mt5_extracao.presets import manual
    robot = _robot(config, db, robot_key)
    try:
        current = manual.get_manual(db, preset_id)
        edited = _composition(robot, current, composition)
        item = manual.save_revision(db, robot, preset_id, edited, expected_revision=expected_revision)
    except ValueError as error:
        raise StudyError("revisao_recusada", str(error), 409)
    return _after(config, db, robot, item)


def save_as_manual(config, db, robot_key: str, preset_id: str, revision, name) -> dict:
    """"Salvar como Manual" do Tk: cópia nomeada da revisão escolhida, sem edição pendente."""
    from mt5_extracao.presets import manual
    robot = _robot(config, db, robot_key)
    try:
        item = manual.save_as_manual(db, robot, preset_id, name, source_revision=revision)
    except ValueError as error:
        raise StudyError("manual_recusado", str(error), 409)
    return _after(config, db, robot, item)


def rename(config, db, robot_key: str, preset_id: str, name) -> dict:
    """"Renomear" do Tk: só apresentação; snapshot, parâmetros, revisão e provas preservados."""
    from mt5_extracao.presets import manual
    robot = _robot(config, db, robot_key)
    try:
        item = manual.rename_manual(db, preset_id, name)
    except ValueError as error:
        raise StudyError("nome_recusado", str(error), 409)
    return _after(config, db, robot, item)


def name_preview(config, db, robot_key: str, preset_id: str, revision, name: str) -> dict:
    """O nome de arquivo que o diálogo de nome do Tk mostra antes de salvar."""
    from mt5_extracao.presets.compiler import PresetIdentity
    from mt5_extracao.presets.names import make_name
    robot = _robot(config, db, robot_key)
    source = _get(db, preset_id, revision)
    if source is None:
        raise StudyError("preset_ausente", "Preset ou revisão não encontrado nesta base.", 404)
    try:
        identity = PresetIdentity("preview", category="Manual", label=(name or "").strip())
        ctx = source.composition.to_dict()["context"]
        return {"filename": make_name(robot.key.split(":", 1)[-1], ctx["symbol"], ctx["timeframe"], identity,
                                      source.composition.config_hash).filename}
    except ValueError as error:
        raise StudyError("nome_recusado", str(error))


def import_package(config, db, robot_key: str, package_b64) -> dict:
    """"Importar Manual…" do Tk com o pacote baixado (.zip com .set e manifesto), pelo mesmo import_manual."""
    import base64
    import binascii
    import tempfile
    from pathlib import Path
    from mt5_extracao.presets import manual
    robot = _robot(config, db, robot_key)
    try:
        raw = base64.b64decode(package_b64 or "", validate=True)
    except (binascii.Error, TypeError, ValueError):
        raise StudyError("pacote_recusado", "Envie o pacote .zip exportado (base64).")
    if not raw or len(raw) > MAX_PACKAGE_BYTES:
        raise StudyError("pacote_recusado", "Pacote vazio ou maior que 2 MiB.")
    try:
        archive = zipfile.ZipFile(io.BytesIO(raw))
    except zipfile.BadZipFile:
        raise StudyError("pacote_recusado", "O arquivo não é o pacote .zip exportado pelo Compor.")
    names = [n for n in archive.namelist() if not n.endswith("/")]
    manifests = [n for n in names if n.endswith(".manifest.json")]
    if len(manifests) != 1 or len(names) > 4 or any(Path(n).is_absolute() or ".." in Path(n).parts for n in names):
        raise StudyError("pacote_recusado", "O pacote precisa ter um manifesto e o .set do mesmo preset.")
    with tempfile.TemporaryDirectory(prefix="mt5p-importar-") as folder:
        for name in names:                              # nomes conferidos acima; tamanho limitado pelo zip de 2 MiB
            target = Path(folder) / Path(name).name
            with archive.open(name) as source:
                data = source.read(MAX_PACKAGE_BYTES * 4 + 1)
            if len(data) > MAX_PACKAGE_BYTES * 4:
                raise StudyError("pacote_recusado", "Conteúdo do pacote grande demais.")
            target.write_bytes(data)
        try:
            item = manual.import_manual(db, robot, Path(folder) / Path(manifests[0]).name)
        except (OSError, KeyError, ValueError) as error:
            raise StudyError("pacote_recusado", str(error))
    return _after(config, db, robot, item)


def evidence(config, db, robot_key: str, preset_id: str, revision, *, start="", end="", deposit=None, model="0") -> dict:
    """"Consultar resultados salvos" do Tk: prova nativa gravada desta revisão/contexto e métricas do run, sem executar."""
    from mt5_extracao.presets import execution
    from mt5_extracao.presets.compiler import TestContext, compile_package
    from mt5_extracao.robots import store as robot_store
    robot = _robot(config, db, robot_key)
    current = _get(db, preset_id, revision)
    if current is None:
        raise StudyError("preset_ausente", "Preset ou revisão não encontrado nesta base.", 404)
    summary = _summary(current, robot)
    if not summary["source_compatible"]:
        rows = [row for row in execution.load_evidence(db)
                if row["preset"]["id"] == current.identity.id and row["preset"]["revision"] == current.identity.revision
                and row["source"] == current.manifest["native"]["robot"]
                and row["context"] == current.composition.to_dict()["context"]]
        basis = "revisão/fonte anterior (o contexto de teste da tela não filtra esta consulta)"
    else:
        try:
            context = TestContext(start, end, deposit=float(deposit), model=model)
            package = compile_package(current.composition, robot, current.identity, context, canonical_filename=True)
        except (TypeError, ValueError) as error:
            raise StudyError("parametro_invalido", f"Informe início, fim e depósito do teste: {error}")
        rows = execution.load_evidence(db, execution_hash=package.execution_hash)
        basis = f"execução {package.execution_hash[:16]}"
    if not rows:
        return {"found": False, "basis": basis, "message": "Sem evidência nativa salva para esta revisão/contexto."}
    runs = robot_store.load_runs(db, run_id=rows[0]["run_id"])
    from mt5_extracao.cli import _jsonable
    return _jsonable({"found": True, "basis": basis, "proof": rows[0], "metrics": runs[0]["metrics"] if runs else {}})
