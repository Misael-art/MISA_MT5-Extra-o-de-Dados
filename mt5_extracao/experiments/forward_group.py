"""Grupo de pesquisa fechado antes da confirmação. Uma abertura por etapa para todo o grupo."""
from sqlalchemy import bindparam, text

from mt5_extracao.analytics import datasets
from mt5_extracao.robots import budget, operational
from mt5_extracao.strategies import verdicts
from . import exposure, forward, forward_plan, frozen, store
from .schema import digest

RULE = "same_family_absolute_criteria_v1"


def _require(value, message="Seleção, ordem ou pareceres incompatíveis com o grupo registrado."):
    if not value:
        raise ValueError(message)


def linked(events):
    return "members" in events.get("forward_start_select", {})


def grid(db, protocol, *, with_index=False):
    """Somente a grade já calculada e registrada. Ordem de revisão, sem ordenar pelo resultado."""
    d = protocol["definition"]
    pack = budget.checkpoint(db, d["objective"]["batch_id"])
    if not with_index and (not pack or pack["status"] != "completed"):
        return []
    membership = dict(forward._membership(protocol,pack),group=True)
    jobs = pack["plan"]["jobs"]
    runs = {r["job_key"]: r["run_id"] for r in pack["jobs"] if r["status"] == "completed"}
    names = {row["id"]: row["name"] for row in operational.catalog()["methods"]}
    names["reference"] = "Referência"
    names["parameter"] = "Parâmetro da estratégia"
    choices = [dict(run=runs[job["key"]], robot=job["robot"], method=job["directive"]["method_id"],
                 label=names[job["directive"]["method_id"]],
                 variant=job["directive"]["variant"],
                 volume=job["directive"]["params"].get("volume_source")) for job in jobs]
    return (choices,membership) if with_index else choices


def _selector(start, member):
    return dict(**member, group=start, rule=RULE)


class Qualifications:
    """Conferência local a uma única composição. O fechamento repete a leitura independente."""
    def __init__(self, db, pid, expected, check):
        self.db = db
        self.pid = pid
        self.expected = expected
        self.check = check
        self.receipts = None
        self.closed = False

    def _read(self):
        self.check()
        protocol = forward_plan.protocol(self.db, self.pid)
        choices, membership = grid(self.db, protocol, with_index=True)
        with self.db.consistent_read() as conn:
            events = forward._read(conn, protocol)
            _lock(conn, protocol, events, membership)
            link = _chain(conn, protocol, events, choices, check=self.check)
        _require(not link["incomplete"] and link["stage"] is None and link["signature"] == self.expected,
                 "Os vereditos de reserva ou a seleção mudaram durante a composição.")
        ready = {}
        for key in link["active"]:
            _require(len(link["ids"][key]) == len(forward.STEPS))
            ready[key] = link["members"][key]["subject"], link["ids"][key][-1]
        return ready

    def holdout(self, db, record):
        _require(not self.closed and db is self.db and forward._scope(record) == self.pid)
        self.check()
        if self.receipts is None:
            self.receipts = self._read()
        key = record["run_id"]
        current = frozen.subject(record)
        _require(current and key in self.receipts and current == self.receipts[key][0],
                 "A revisão não pertence à reserva conferida.")
        return self.receipts[key][1]

    def finish(self):
        _require(not self.closed)
        self.closed = True
        if self.receipts is not None:
            _require(self._read() == self.receipts)
        self.receipts = None


def _verified(conn, protocol, step, finish, expected, check):
    """Preserva a ordem declarada. Nenhuma consulta reúne todos os JSON da grade em memória."""
    query = text("SELECT * FROM _strategy_verdicts WHERE id IN :ids").bindparams(bindparam("ids", expanding=True))
    matches = finish["verdicts"]
    for start in range(0, len(expected), 64):
        if check:
            check()
        batch = expected[start:start+64]
        wanted = [matches[m["run"]] for m in batch]
        rows = {r["id"]: r for r in conn.execute(query, dict(ids=wanted)).mappings()}
        _require(len(rows) == len(batch))
        for m, ident in zip(batch, wanted):
            yield m["run"], ident, _result(rows.get(ident), protocol, step, finish["started"], m)


def _result(row, protocol, step, start, member):
    _require(row is not None)
    item = verdicts._record(row)
    data = item["payload"]
    _require(item["kind"] == "forward" and item["subject"] == member["subject"] and item["run_id"] == member["run"]
             and data["protocol"] == protocol["protocol_id"] and data["step"] == step
             and data["selection"] == _selector(start, member) and data["role"] == forward.ROLE[step]
             and data["manifest"] == protocol["definition"]["roles"][forward.ROLE[step]]["data_manifest_id"])
    stats = data["statistics"]
    passed = all(bool(stats[k]["checks"]) and all(v is True for v in stats[k]["checks"].values())
                 for k in ("baseline", "adverse"))
    _require(data["passed"] is passed and stats["passed"] is passed)
    return passed


def _chain(conn, protocol, events, choices, *, check=None):
    keys = [choice["run"] for choice in choices]
    _require(keys and linked(events))
    start = events["forward_start_select"]
    selected = [m["run"] for m in start["members"]]
    unique = set(selected)
    _require(len(selected) >= 2 and selected == [key for key in keys if key in unique]
             and start["discarded"] == [key for key in keys if key not in unique])
    members = {m["run"]: m for m in start["members"]}
    ids = {key: [] for key in selected}
    active, stage = selected, None
    incomplete = False
    for phase in forward.STEPS:
        begin = events.get("forward_start_"+phase)
        if not begin:
            stage = phase if active else None
            break
        _require(active and begin["rule"] == RULE and begin["step"] == phase and
                 begin["protocol"] == protocol["protocol_id"] and (phase == "select" or not begin["discarded"]))
        expected = [dict(members[key], prior=ids[key][-1] if ids[key] else None) for key in active]
        _require(begin["members"] == expected)
        finish = events.get("forward_finish_"+phase)
        if not finish:
            incomplete = True
            break
        _require(finish["started"] == digest(begin) and finish["verdicts"].keys() == set(active))
        passed = []
        for key, ident, accepted in _verified(conn, protocol, phase, finish, expected, check):
            if accepted:
                passed.append(key)
            ids[key].append(ident)
        _require(finish["passed"] == passed)
        active = passed
    signature = digest([RULE, start, ids, active, stage, incomplete])
    return dict(members=members, active=active, stage=stage, ids=ids, signature=signature, incomplete=incomplete)


def view(db, p, events, record, choices):
    with db.consistent_read() as conn:
        _require(forward._read(conn, p) == events)
        link = _chain(conn, p, events, choices)
    key = record["run_id"]
    member = link["members"].get(key)
    ids = link["ids"].get(key, [])
    active = key in link["active"]
    if member:
        _require(frozen.subject(record) == member["subject"], "O ensaio mudou desde a seleção.")
    qualification = None
    if not member:
        label = "Hipótese fora da seleção registrada."
    elif not active:
        label = "A hipótese não alcançou os critérios. As etapas seguintes não serão abertas para este ensaio."
    elif link["incomplete"]:
        label = "Etapa já iniciada. Uma interrupção consome o acesso do grupo."
    elif link["stage"]:
        label = "O grupo permanece congelado. Só avançam os participantes que satisfizeram todos os critérios."
    else:
        _require(len(ids) == len(forward.STEPS))
        qualification = ids[-1]
        label = "As três etapas foram atendidas. A equivalência técnica e a carteira exigem provas separadas."
    remaining = set(link["active"])
    included = [dict(row, passed=row["run"] in remaining, assessed=len(link["ids"][row["run"]]))
                for row in choices if row["run"] in link["members"]]
    return dict(step=link["stage"] if active else None, evidence=ids, label=label, qualification=qualification,
                group=dict(signature=link["signature"], entries=included, active=len(link["active"]),
                           selected=len(included), incomplete=link["incomplete"]))


def _prepare(db, p, key, cache, membership, *, check):
    check()
    trial = frozen.load(db, key, shared=cache)
    same, base, _ = forward._member(db, trial, p["protocol_id"], membership=membership)
    _require(same == p)
    return trial, base


def _window_check(conn, protocol, step, *, started):
    d = protocol["definition"]
    roles = protocol["context"]["roles"]
    windows = {role: roles[role] for role in (("holdout",) if step == "holdout" else ("validation", "holdout"))}
    exposure.ensure_unseen(conn, d["objective"]["plan"]["symbol"], windows, own=protocol["protocol_id"],
                           include_own=not started, manifests=[v["data_manifest_id"] for v in d["roles"].values()])


def _lock(conn, p, expected, membership):
    pid = p["protocol_id"]
    checkpoint = budget.checkpoint(None,p["definition"]["objective"]["batch_id"],connection=conn)
    _require(dict(forward._membership(p,checkpoint),group=True) == membership, "A fila de descoberta mudou.")
    _require(forward_plan.protocol(None, pid, conn=conn) == p and forward._read(conn, p) == expected,
             "A etapa ou a reserva do grupo mudou. Consulte o livro antes de continuar.")


def _register(conn, protocol, kind, item):
    pid = protocol["protocol_id"]
    store.event(conn, "forward:"+digest([pid, kind, item]), pid, "", kind, item)


def evaluate(db, request, *, guard, progress):
    step, pid, run = request["step"], request["protocol_id"], request["run_id"]
    p = forward_plan.protocol(db, pid)
    d = p["definition"]
    choices,membership = grid(db,p,with_index=True)
    with db.consistent_read() as conn:
        events = forward._read(conn, p)
        if step == "select":
            _require("forward_start_select" not in events, "Já existe uma seleção imutável.")
            wanted = {run, *request["members"]}
            selected = [row["run"] for row in choices if row["run"] in wanted]
            _require(len(selected) >= 2 and len(selected) == len(wanted) == len(request["members"]) + 1,
                     "Só é possível selecionar uma vez cada execução da mesma grade.")
            discarded = [row["run"] for row in choices if row["run"] not in wanted]
            chain = None
        else:
            chain = _chain(conn, p, events, choices, check=guard.check)
            selected, discarded = chain["active"], []
            _require(chain["signature"] == request["group"] and chain["stage"] == step and run in selected,
                     "A etapa ou a seleção ativa mudou. Consulte novamente o livro.")
    caps = (guard.limits.max_jobs, d["budget"]["limits"]["max_jobs"])
    if step == "select":
        units = sum(1 if membership["by_run"][k]["directive"]["method_id"] == "reference" else 2
                    for k in selected)
        _require(not caps[1] or 3 * units <= caps[1],
                 f"Orçamento congelado insuficiente. Se todas passarem, o grupo precisará de {3*units} "
                 "cálculos por etapa posterior. Reduza a seleção antes de congelar.")
    mult = 2 if step == "select" else 3
    guard.check()
    cache = datasets.load(db, d["roles"]["train"]["data_manifest_id"])
    members, calculations = [], 0
    for i, key in enumerate(selected):
        progress(f"Conferindo hipótese {i+1} de {len(selected)} antes de abrir a etapa…")
        trial, base = _prepare(db, p, key, cache, membership, check=guard.check)
        calculations += mult * (1 if trial is base else 2)
        _require(all(not cap or calculations <= cap for cap in caps), "Orçamento insuficiente para o grupo.")
        member = dict(run=key, subject=trial.subject, reference=base.subject,
                      prior=chain["ids"][key][-1] if chain else None)
        if chain:
            _require(member == dict(chain["members"][key], prior=member["prior"]))
            trial.reproduce(db, check=guard.check)
            if trial is not base:
                base.reproduce(db, check=guard.check)
        members.append(member)
        del trial, base
    start = dict(rule=RULE, protocol=pid, step=step, members=members, discarded=discarded)
    guard.check()
    with store.transaction(db) as conn:
        _lock(conn, p, events, membership)
        _window_check(conn, p, step, started=False)
        if step != "select":
            role = forward.ROLE[step]
            store.access(conn, pid, role, p["context"]["roles"][role], "open_"+role, "evaluation")
        _register(conn, p, "forward_start_"+step, start)
        opened = forward._read(conn, p)
    issued = forward._window(db, p, step) if step != "select" else None
    results, references = [], {}
    cohort = digest(start)
    for i, member in enumerate(members):
        key = member["run"]
        progress(f"Avaliando hipótese {i+1} de {len(selected)} nas mesmas observações…")
        trial, base = _prepare(db, p, key, cache, membership, check=guard.check)
        _require(trial.subject == member["subject"] and base.subject == member["reference"])
        left = right = None
        if step == "select":
            left = trial.reproduce(db, check=guard.check)
            right = left if trial is base else base.reproduce(db, check=guard.check)
        payload = forward._score(db, p, trial, base, step, guard, _selector(cohort, member), left, right, issued,
                                 references=references)
        results.append((member, trial.strategy.key, payload))
        del left, right, trial, base
    guard.check()
    ids, passed = {}, []
    plan = d["objective"]["plan"]
    with store.transaction(db) as conn:
        _lock(conn, p, opened, membership)
        _window_check(conn, p, step, started=True)
        conn.execute(text(verdicts.DDL))
        for member, strategy, payload in results:
            key = member["run"]
            ids[key] = verdicts.insert(conn, "forward", plan["symbol"], plan["target"], strategy, payload,
                                       run_id=key, subject=member["subject"])
            if payload["passed"]:
                passed.append(key)
        done = dict(started=digest(start), verdicts=ids, passed=passed)
        _register(conn, p, "forward_finish_"+step, done)
        _chain(conn, p, forward._read(conn, p), choices, check=guard.check)
    return verdicts.get(db, ids[run])
