"""Configurações › Recursos no MT5 Plus: espaço, higienização, arquivo e cópias, pelos serviços de ``mt5x resources``.

Leitura: ``status`` (mede a base e o disco e grava a medição, como a CLI), ``scan``, ``archives``, ``backups``, ``files``
e ``orphans`` (sem apagar), ``trim`` sem ``--yes`` (o plano) e ``history``. Ações com confirmação explícita, como o
``--yes`` da CLI: ``backup``, ``vacuum``, ``archive`` (reversível com ``restore``), ``restore``, ``trim`` (as linhas
velhas vão para o arquivo; reversível), ``orphans`` (remove registros de controle sem tabela), ``files`` (apaga logs e
exportações além da retenção) e ``restore-backup`` (troca a base inteira por uma cópia, guardando antes o estado atual).
Ficam no MT5 Extração: automação, sessões e Google Drive. ``doctor`` é o diagnóstico do ambiente de ``mt5x doctor``.
Os objetos devolvidos são os de ``mt5x --json resources ...`` e ``mt5x --json doctor``.
"""
import threading

from .studies import StudyError

_ACTING = threading.Lock()          # uma ação de manutenção por vez (cópia, otimizar, arquivar)


def _jsonable(value):
    from mt5_extracao.cli import _jsonable as convert
    return convert(value)


def _policy(config):
    from mt5_extracao.resources import policy as policy_mod
    return policy_mod.load(config)


def status(config, db) -> dict:
    """``resources status``: tamanho da base e das tabelas, disco, pastas, crescimento e alertas."""
    from mt5_extracao.resources import automation, storage
    from mt5_extracao.resources import policy as policy_mod
    policy = _policy(config)
    report = storage.measure(db, policy_mod.archive_dir(db, policy), config=config)
    storage.record_snapshot(db, report, policy.keep_snapshots_days)
    trend = storage.growth(storage.load_snapshots(db, 90))
    found = automation.alerts(report, policy)
    return _jsonable({**{k: report[k] for k in ("db_bytes", "reclaimable_bytes", "disk", "tables", "dirs", "dialect")},
                      "growth": trend, "alerts": found, "warnings": report["warnings"] + policy.errors,
                      "automation": {"enabled": policy.auto_enabled, "last_cycle": automation.last_cycle(db)}})


def scan(config, db, rules: str = "", selected: str = "") -> dict:
    """``resources scan``: candidatas a sair da base e as protegidas, com o motivo de cada regra."""
    from mt5_extracao.resources import hygiene, storage
    sizes = {t["table"]: t["bytes"] for t in storage.measure(db, with_dirs=False)["tables"]}
    chosen = [s.strip() for s in (selected or "").split(",") if s.strip()]
    names = [r.strip() for r in (rules or "").split(",") if r.strip()] or None
    try:
        found = hygiene.scan(db, _policy(config), chosen, sizes, rules=names)
    except ValueError as error:
        raise StudyError("parametro_invalido", str(error))
    return _jsonable({**found, "labels": hygiene.LABELS})


def archives(config, db) -> dict:
    from mt5_extracao.resources import actions
    return _jsonable({"archives": actions.list_archives(db, config)})


def backups(config, db) -> dict:
    from mt5_extracao.resources import files
    return _jsonable({"backups": files.list_backups(db, config)})


def old_files(config, db) -> dict:
    """``resources files`` sem ``--yes``: só lista logs e exportações mais velhos que a retenção."""
    from mt5_extracao.resources import files
    return _jsonable({"files": files.old_files(db, config)})


def history(db, limit: int = 30) -> dict:
    from mt5_extracao.resources import actions, storage
    return _jsonable({"snapshots": storage.load_snapshots(db)[-limit:], "actions": actions.load_actions(db, limit)})


def _act(function, *args, **kwargs):
    if not _ACTING.acquire(blocking=False):
        raise StudyError("manutencao_em_andamento", "Já há uma ação de manutenção em andamento; aguarde.", 409)
    try:
        return _jsonable(function(*args, **kwargs))
    except ValueError as error:
        raise StudyError("acao_recusada", str(error))
    finally:
        _ACTING.release()


def backup(config, db) -> dict:
    """``resources backup --yes``: cópia conferida da base (SQLite), guardando as mais novas."""
    from mt5_extracao.resources import files
    return _act(files.backup, db, config, origin="plus")


def vacuum(config, db) -> dict:
    """``resources vacuum --yes``: devolve ao disco o espaço livre dentro da base."""
    from mt5_extracao.resources import actions
    return _act(actions.vacuum, db, config, origin="plus")


def archive(config, db, tables, rules=None) -> dict:
    """``resources archive --yes``: arquiva e retira da base as tabelas (reversível com restaurar)."""
    from mt5_extracao.resources import actions, hygiene
    names = [t for t in (tables or []) if isinstance(t, str) and t.strip()]
    reasons = {}
    chosen_rules = [r for r in (rules or []) if isinstance(r, str) and r.strip()]
    if chosen_rules:
        found = hygiene.scan(db, _policy(config), rules=chosen_rules)
        reasons = {c["table"]: c["reasons"] for c in found["candidates"]}
        names += [t for t in reasons if t not in names]
    if not names:
        raise StudyError("parametro_invalido", "Informe as tabelas ou as regras.")
    known = set(db.get_all_tables())
    unknown = [t for t in names if t not in known]
    if unknown:
        raise StudyError("tabela_ausente", "Tabela(s) inexistente(s): " + ", ".join(unknown), 404)
    return {"results": _act(actions.archive_tables, db, config, names, origin="plus", reasons=reasons)}


def restore(config, db, path: str) -> dict:
    """``resources restore --yes``: devolve à base a tabela de um arquivo listado em ``archives``."""
    from mt5_extracao.resources import actions
    listed = {item["path"] for item in actions.list_archives(db, config)}
    if path not in listed:
        raise StudyError("arquivo_ausente", "Escolha um arquivo da lista de arquivos restauráveis.", 404)
    return _act(actions.restore_archive, db, config, path, origin="plus")


def orphans(config, db) -> dict:
    """``resources orphans`` sem ``--yes``: registros de controle que apontam para tabelas que não existem mais."""
    from mt5_extracao.resources import hygiene
    return _jsonable({"orphans": hygiene.find_orphans(db)})


def clean_orphans(config, db) -> dict:
    """``resources orphans --yes``: remove esses registros (as tabelas já não existem; nada de dados sai)."""
    from mt5_extracao.resources import actions
    return _act(actions.clean_orphans, db, config, origin="plus")


def trim_plan(config, db, tables=None, days=None) -> dict:
    """``resources trim`` sem ``--yes``: {tabela: dias a manter} das tabelas dadas, ou da retenção de [RESOURCES]."""
    from mt5_extracao.resources import automation, storage
    names = [t for t in (tables or []) if isinstance(t, str) and t.strip()]
    if days is not None and (isinstance(days, bool) or not isinstance(days, int) or days < 1):
        raise StudyError("parametro_invalido", "Dias a manter deve ser um inteiro a partir de 1.")
    if names:
        if not days:
            raise StudyError("parametro_invalido", "Informe quantos dias manter (como --days).")
        known = set(db.get_all_tables())
        unknown = [t for t in names if t not in known]
        if unknown:
            raise StudyError("tabela_ausente", "Tabela(s) inexistente(s): " + ", ".join(unknown), 404)
        plan = {t: days for t in names}
    else:
        plan = automation.retention_plan(storage.measure(db, with_dirs=False), _policy(config))
        if days:
            plan = {t: days for t in plan}
    if not plan:
        raise StudyError("nada_a_aparar", "Nada a aparar: escolha as tabelas e os dias, ou ligue a retenção em [RESOURCES].")
    return {"would_trim": plan}


def trim(config, db, plan: dict) -> dict:
    """``resources trim --yes``: as linhas mais velhas vão para o arquivo e saem da base (Restaurar devolve)."""
    from mt5_extracao.resources import actions
    return {"results": _act(actions.trim_tables, db, config, plan, origin="plus")}


def clean_files(config, db) -> dict:
    """``resources files --yes``: apaga logs e exportações mais velhos que a retenção de [RESOURCES]."""
    from mt5_extracao.resources import files
    return _act(files.clean_files, db, config, origin="plus")


def restore_backup(config, db, path: str) -> dict:
    """``resources restore-backup --yes``: volta a base inteira a uma cópia listada (guarda antes o estado atual)."""
    from mt5_extracao.resources import files
    listed = {item["path"] for item in files.list_backups(db, config)}
    if path not in listed:
        raise StudyError("copia_ausente", "Escolha uma cópia da lista de cópias de segurança.", 404)
    return _act(files.restore_backup, db, config, path, origin="plus")


def doctor() -> dict:
    """``mt5x --json doctor``: o diagnóstico do ambiente (Python, dependências, configuração, ponte e conta)."""
    from mt5_extracao.bootstrap import doctor as core
    from mt5_extracao.bootstrap import paths
    checks = core.checks_to_dicts(core.run_checks(paths.PROJECT_ROOT.resolve(), probe_bridge_conn=True))
    return {"checks": checks, "summary": {s: sum(1 for c in checks if c["status"] == s) for s in (core.OK, core.WARN, core.FAIL)}}


# --- limites, automação e pastas (guias Espaço, Automação, Arquivo e Cópias do Tk) ---------------------------------

def settings(config) -> dict:
    """Os valores atuais de [RESOURCES] que a tela edita, com as opções e faixas da guia Automação."""
    from mt5_extracao.resources import hygiene, policy as policy_mod
    p = _policy(config)
    return _jsonable({
        "limits": {"block_disk_free_pct": policy_mod.num_text(p.block_disk_free_pct),
                   "block_db_gb": policy_mod.num_text(p.block_db_gb),
                   "retention_overrides": ", ".join(f"{s}:{d}" for s, d in p.retention_overrides.items())},
        "automation": {"auto_enabled": p.auto_enabled, **{key: getattr(p, key) for key, _, _ in policy_mod.AUTO_FLAGS},
                       "archive_format": p.archive_format, "auto_archive_rules": list(p.auto_archive_rules),
                       "numbers": {key: policy_mod.num_text(getattr(p, key)) for key, _, _, _ in policy_mod.AUTO_NUMBERS}},
        "flags": [{"key": k, "label": label, "hint": hint} for k, label, hint in policy_mod.AUTO_FLAGS],
        "numbers": [{"key": k, "label": label, "min": low, "max": high} for k, label, low, high in policy_mod.AUTO_NUMBERS],
        "rules": [{"code": code, "label": hygiene.LABELS[code]} for code in hygiene.RULES],
        "formats": list(policy_mod.ARCHIVE_FORMATS), "errors": list(p.errors)})


def write_values(ctx, values: dict) -> dict:
    """Grava as chaves em [RESOURCES] do config.ini em uso (o arquivo real, mesmo que o caminho seja um link) e na
    configuração carregada, como o Tk; o resto do arquivo fica como está."""
    from pathlib import Path
    from mt5_extracao.bootstrap import config_builder
    from mt5_extracao.resources import policy as policy_mod
    path = Path(ctx.config_path).resolve()
    try:
        for key, value in values.items():
            config_builder.set_config_value(path, policy_mod.SECTION, key, value)
    except (OSError, ValueError) as error:
        raise StudyError("config_nao_gravado", f"Não foi possível gravar em {path.name}: {error}", 500)
    if not ctx.config.has_section(policy_mod.SECTION):
        ctx.config.add_section(policy_mod.SECTION)
    for key, value in values.items():
        ctx.config.set(policy_mod.SECTION, key, value)
    return {"saved": path.name, "values": values}


def save_limits(ctx, body) -> dict:
    """"Salvar limites": parar extrações por disco livre ou tamanho da base, e retenção por ativo."""
    from mt5_extracao.resources import policy as policy_mod
    body = body if isinstance(body, dict) else {}
    try:
        values = policy_mod.limits_values(body.get("block_disk_free_pct", ""), body.get("block_db_gb", ""),
                                          body.get("retention_overrides", ""))
    except ValueError as error:
        raise StudyError("parametro_invalido", str(error), 400)
    return write_values(ctx, values)


def save_automation(ctx, body) -> dict:
    """"Salvar" da guia Automação: liga/desliga o ciclo opt-in, as ações, as regras, o formato e os números."""
    from mt5_extracao.resources import policy as policy_mod
    body = body if isinstance(body, dict) else {}
    flags, rules, numbers = body.get("flags") or {}, body.get("rules") or [], body.get("numbers") or {}
    if not isinstance(flags, dict) or not isinstance(rules, list) or not isinstance(numbers, dict):
        raise StudyError("parametro_invalido", "flags e numbers são objetos; rules é uma lista.", 400)
    try:
        values = policy_mod.automation_values(flags, [str(r) for r in rules], body.get("archive_format"), numbers)
    except ValueError as error:
        raise StudyError("parametro_invalido", str(error), 400)
    return write_values(ctx, values)


def run_cycle(ctx) -> dict:
    """"Rodar um ciclo agora" (Tk, origem ui): mede, avalia os alertas e, com a automação ligada, executa as ações
    marcadas. Os avisos vão para os eventos desta sessão em vez de pop-ups do sistema."""
    from mt5_extracao.resources import automation
    levels = {"aviso": "WARNING", "erro": "ERROR"}
    result = automation.run_cycle(ctx.db, ctx.config, origin="ui",
                                  notify_fn=lambda title, text, level: ctx.events.add("recursos", f"{title}: {text}",
                                                                                      levels.get(level, "INFO")))
    return _jsonable({"alerts": result["alerts"], "actions": result["actions"], "db_bytes": result["report"]["db_bytes"],
                      "policy_errors": result["policy_errors"], "ran_at": result["ran_at"],
                      "automation": {"enabled": _policy(ctx.config).auto_enabled,
                                     "last_cycle": automation.last_cycle(ctx.db)}})


def folders(config, db) -> dict:
    """"Abrir pasta do arquivo" e "Abrir pasta das cópias" do Tk: o caminho e o conteúdo de cada pasta (só leitura)."""
    import datetime as _dt
    from mt5_extracao.resources import files, policy as policy_mod
    p = _policy(config)
    out = {}
    for name, folder in (("arquivo", policy_mod.archive_dir(db, p)), ("copias", files.backup_dir(db, p))):
        items = []
        if folder.is_dir():
            for entry in sorted(folder.iterdir()):
                if entry.is_file():
                    stat = entry.stat()
                    items.append({"name": entry.name, "bytes": stat.st_size,
                                  "modified": _dt.datetime.fromtimestamp(stat.st_mtime).isoformat(timespec="seconds")})
        out[name] = {"path": str(folder), "exists": folder.is_dir(), "files": items}
    return _jsonable(out)
