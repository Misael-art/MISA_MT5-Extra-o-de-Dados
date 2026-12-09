"""Compor no MT5 Plus: presets Default/Manual por Expert × ativo × TF, pelos serviços do percurso do Tk.

Abrir cria o Default imutável do perfil efetivo quando ainda não existe (``presets.defaults.ensure_default``, o mesmo
que o Tk faz ao abrir). Detalhe, comparação e pacote só leem; o pacote é o de ``presets.manual.export_package``, o
mesmo que "Exportar pacote" grava em pasta. Nada aqui executa o MT5, aplica preset em conta ou envia ordem.
"""
import io
import json
import zipfile
from typing import Optional

from .studies import StudyError


_CATALOG = {"key": None, "at": 0.0, "robots": []}
CATALOG_SECONDS = 30      # ler a biblioteca MQL5 custa ~1 s (fontes + fingerprint); mudança aparece em até 30 s


def _catalog(config, db) -> list:
    import time
    from mt5_extracao.robots import catalog
    key = (id(db), config.get("ROBOTS", "library_dirs", fallback="") if config is not None else "")
    now = time.monotonic()
    # >=: com CATALOG_SECONDS = 0 toda chamada relê; no Windows monotonic() anda em passos de ~15,6 ms e a diferença
    # entre duas chamadas seguidas pode ser 0, o que com > deixaria o catálogo antigo em uso.
    if _CATALOG["key"] != key or now - _CATALOG["at"] >= CATALOG_SECONDS:
        _CATALOG.update(key=key, at=now, robots=catalog.load_catalog(config, db))
    return _CATALOG["robots"]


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


def _flatten(value, prefix=""):
    if isinstance(value, dict):
        out = {}
        for key in sorted(value):
            out.update(_flatten(value[key], f"{prefix}.{key}" if prefix else str(key)))
        return out
    return {prefix: value}


def detail(config, db, robot_key: str, preset_id: str, revision: Optional[int] = None) -> dict:
    from mt5_extracao.presets import store
    robot = _robot(config, db, robot_key)
    item = store.get_preset(db, preset_id, revision)
    if item is None:
        raise StudyError("preset_ausente", "Preset ou revisão não encontrado nesta base.", 404)
    manifest = item.manifest
    return {**_summary(item, robot), "composition": item.composition.to_dict(),
            "native_parameters": manifest["native"].get("parameters"), "test_context": manifest.get("test_context"),
            "set_text": item.set_bytes.decode("utf-16"), "parameters_sha256": manifest.get("parameters_sha256")}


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
                end: str = "", deposit: Optional[float] = None) -> dict:
    """"Exportar pacote" do Tk como download: .set (UTF-16) e manifesto, os mesmos bytes de export_preset."""
    from mt5_extracao.presets import manual
    from mt5_extracao.presets.compiler import TestContext
    robot = _robot(config, db, robot_key)
    context = None
    if start or end or deposit is not None:
        try:
            context = TestContext(start, end, deposit=float(deposit) if deposit is not None else -1.0, model="0")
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
