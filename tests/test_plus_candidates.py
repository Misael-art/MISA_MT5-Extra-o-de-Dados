"""Regressões de origem Python e vínculo com o pacote do Tester, sem terminal instalado."""
from copy import deepcopy

import pytest
from sqlalchemy import text

from mt5_extracao.api import candidate_view
from mt5_extracao.experiments import frozen
from mt5_extracao.experiments.schema import digest, encoded
from mt5_extracao.presets import candidates, candidate_parity, manual
from mt5_extracao.presets.compiler import read_package
from mt5_extracao.robots import tester_history
from mt5_extracao.strategies import verdicts
from tests.test_s09_native_profile import robot
from tests.test_mt5_plus_studies import env, _bars
from tests.test_plus_frozen_validation import samples, evaluate

ROOT = "/api/backtests/candidates/"
JOBS = "/api/validation/jobs"
TESTER = "/api/backtests/tester"


def test_candidate_is_immutable_and_reimport_never_promotes_a_diagnostic(env):
    client, ctx = env()
    db = ctx.db
    rows = samples(client, ctx, methods=["fixed_r"])
    assert len(rows) == 2
    parent = None
    for index, row in enumerate(rows, 1):
        key = row["run_id"]
        assert client.get(ROOT+key).json() == dict(candidate=None)
        assert client.get(ROOT+key+"/file").status_code == 404
        job = evaluate(client, "candidate", run_id=key)
        assert job["state"] == "concluido", job
        out = client.get(ROOT + key + "/file")
        assert out.status_code == 200 and out.headers["content-disposition"].startswith("attachment")
        doc = out.json()
        data = doc["candidate"]
        assert data["revision"] == index and data["parent"] == parent
        assert data["manifest"] == row["data_manifest_id"] and data["subject"] == frozen.subject(row)
        assert data["activation_authorized"] is False and data["research_only"] is True
        assert doc == candidates.create(db, key)
        assert job["result"]["fingerprint"] == doc["fingerprint"] == digest(data)
        parent = doc["fingerprint"]
        changed = deepcopy(doc)
        changed["candidate"]["settings"]["commission_per_lot"] += 1
        changed["fingerprint"] = digest(changed["candidate"])
        assert evaluate(client, "reimport", run_id=key, document=encoded(changed))["state"] == "erro"
        assert not candidates.reimport_receipt(db, doc)
        job = evaluate(client, "reimport", run_id=key, document=out.text)
        assert job["state"] == "concluido" and "document" not in job["request"], job
        overview = client.get(ROOT+key).json()
        assert overview["reimport"] == job["result"]["receipt"]
        assert overview["matches"] == []
        assert not verdicts.latest(db, run_id=key, kind="parity")
    with db.engine.begin() as conn:
        conn.execute(text("UPDATE _preset_candidates SET payload='{}' WHERE revision=1"))
    with pytest.raises(ValueError, match="alterada"):
        candidates.get(db, fingerprint=parent)


def test_ambiguous_json_unauthorized_modes_and_external_paths_rejected(env):
    client, _ = env()
    with pytest.raises(ValueError):
        candidate_view.read_document('{"a":1,"a":2}')
    assert client.post(JOBS, json=dict(action="reimport", run_id="x", document="a"*524289)).status_code == 422
    payload = dict(action="tester_demo", acknowledge=True, mode="backtest", run_id="x",
                   robot="mql5:hdk_s09", package="b"*64, fingerprint="c"*64)
    assert client.post(JOBS, json=payload).status_code == 422
    for invalid in (dict(mode="play"), dict(acknowledge=False), dict(acknowledge=1),
                    dict(path="local.set"), dict(model="0"), dict(mode="real"), dict(robot={}),
                    dict(action="parity"), dict(command="test"), dict(package="incorrect")):
        assert client.post(TESTER, json=dict(payload, **invalid)).status_code == 422


def saved_s09(client, ctx):
    ctx.config["STRATEGY"] = dict(risk_per_trade="0.01", account_currency="BRL", commission_per_lot="0.007",
                                  slippage_points="0")
    frame = _bars(800)
    for key in ("open", "high", "low", "close"):
        frame[key] = frame[key].round(2)
    db = ctx.db
    db.save_ohlcv_data("ZETA", "5 minutos", frame)
    db.save_symbol_spec("ZETA", dict(point=.01, digits=2, tick_size=.01, tick_value=1., volume_min=.01,
                        volume_step=.01, volume_max=100., contract_size=100., spread=1., currency_profit="BRL"),
                        source="synthetic_test")
    row, = samples(client, ctx, symbols=["ZETA"], robots=["python:s09_reference"], study_risk_pct=.5)
    assert row["metrics"]["risk_per_trade"] == .005
    assert ctx.config.getfloat("STRATEGY","risk_per_trade") == .01
    key = row["run_id"]
    doc = candidates.create(db, key)
    candidates.reimport(db, doc, run_id=key)
    return doc


def test_exact_native_named_package_no_active_selection_or_launch(env, robot, monkeypatch, tmp_path):
    client, ctx = env()
    doc = saved_s09(client, ctx)
    data, db = doc["candidate"], ctx.db
    assert not data["mapping_error"] and data["history"]["rows"] == 800
    package = candidates.native(doc, robot)
    monkeypatch.setattr(candidate_view.presets, "_catalog", lambda c,d:[robot])
    info = client.get(ROOT+data["run_id"]).json()
    match, = info["matches"]
    assert match["package"] == package.package_hash
    assert match["tests"]["start"] == "2025-01-06" and match["tests"]["end"] == "2025-01-09"
    assert match["tests"]["model"] == "4" and not match["sessions"]
    monkeypatch.setattr("mt5_extracao.robots.sessions.session_root", lambda c:tmp_path/"sessions")
    file = candidates.materialize(ctx.config, package)
    assert read_package(file, robot) == package
    assert candidates.materialize(ctx.config, package) == file
    assert not manual.list_manual(db, robot.key, "ZETA", "M5")
    params = dict(package=package.package_hash, run_id=data["run_id"], fingerprint=doc["fingerprint"], robot=robot.key)
    assert evaluate(client, "parity", **params)["state"] == "erro"
    assert evaluate(client, "save_qualified", **params)["state"] == "erro"
    assert not manual.list_manual(db, robot.key, "ZETA", "M5")
    with pytest.raises(ValueError, match="DEMO"):
        candidate_view._account(ctx, frozen.load(db, data["run_id"]))
    path = file.with_name(package.manifest["parameters_file"])
    path.write_bytes(b"x")
    with pytest.raises(ValueError, match="difere"):
        candidates.materialize(ctx.config, package)


def _tester_proof(result, trial, data):
    """Transforma a trajetória artificial em eventos independentes para isolar o comparador."""
    positions, costs, signals, deals = [], [], [], []
    for i, trade in enumerate(candidate_parity._fills(result, trial.snapshot.spec)):
        entry = tester_history.epoch(trade["entry_time"])
        position, order = i+1, 5000+i
        events = trade["observations"]
        record = {k:trade[k] for k in ("direction", "entry_price", "exit_price", "volume", "pnl",
                                        "stop_price", "target_price", "exit_reason")}
        record.update(entry_time=str(trade["entry_time"]), exit_time=events[-1]["start_time"].replace("T"," "))
        positions.append(record)
        first_deal = 100000 + len(deals)
        signals.append(dict(available_at=entry, confirmed_at=entry, direction=trade["direction"], opened=True,
                     event_at=entry-300, order_ticket=order, deal_ticket=first_deal, filled_volume=trade["volume"]))
        costs.append(dict(trade["costs"], position_id=str(position), entry_order=str(order),
                          entry_deal=str(first_deal), exit_deal=str(first_deal+len(events)-1)))
        for n, fill in enumerate(events):
            deals.append(dict(position=position, deal=first_deal+n, order=order+n, entry=int(n>0),
                type=int((trade["direction"]==1) == (n>0)), at_msc=1000*tester_history.epoch(fill["start_time"]),
                price=fill["fill_price"], volume=fill["fill_volume"], profit=fill["gross"],
                commission=-result.config.commission_per_lot*fill["fill_volume"], swap=0., fee=0.))
            if fill["phase"] == "open":
                deals[-1].update(bar_at=deals[-1]["at_msc"]//1000, first_msc=deals[-1]["at_msc"])
    return dict(signals=signals, tester_terms=tester_history.terms(trial.snapshot.spec), tester_fills=deals, ledger=positions, position_costs=costs,
                net_profit=result.metrics["net_profit"], currency=data["currency"], history_revision=data["history"])


def test_parity_per_signal_volume_cost_deal_and_money_even_if_total_unchanged(env):
    client, ctx = env()
    doc = saved_s09(client, ctx)
    trial, result = candidates.verify(ctx.db, doc, run_id=doc["candidate"]["run_id"], keep=True)
    proof = _tester_proof(result, trial, doc["candidate"])
    assert proof["ledger"] and result.metrics["entry_attempts"] == len(proof["signals"])
    def compare(value):
        return candidate_parity.compare(trial, result, doc, value)
    report = compare(proof)
    assert report["passed"], (report["summary"], report["intent_differences"][:1], report["fills"][:1])
    late = deepcopy(proof)
    fill = late["tester_fills"][0]
    opening = fill["at_msc"] // 1000
    fill["at_msc"] += 1823
    fill.update(bar_at=opening, first_msc=fill["at_msc"])
    late["signals"][0]["available_at"] += 1
    from datetime import datetime, timezone
    stamp = datetime.fromtimestamp(opening+1, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    late["ledger"][0]["entry_time"] = stamp
    report = compare(late)
    assert report["passed"], report["fills"][:1]
    assert report["positions"][0]["native_times"]["entry_time"] == stamp
    fill["first_msc"] -= 1
    assert not compare(late)["passed"]
    fill["first_msc"] = 0
    assert not compare(late)["passed"]
    for group, field in (("signals","event_at"), ("signals","order_ticket"), ("signals","confirmed_at"),
                         ("tester_fills","volume"), ("tester_fills","profit"), ("tester_fills","deal"), ("tester_fills","at_msc"), ("tester_fills","price"),
                         ("position_costs","commission"), ("position_costs","swap"), ("position_costs","fee"),
                         ("ledger","exit_price"), ("ledger","volume"), ("ledger","stop_price"),
                         ("ledger","target_price"), ("ledger","pnl")):
        changed = deepcopy(proof)
        changed[group][0][field] += 10000
        assert not compare(changed)["passed"], (group,field)
    changed = deepcopy(proof)
    changed["ledger"][0]["exit_reason"] = "unknown"
    assert not compare(changed)["passed"]
    with pytest.raises(ValueError, match="Barras"):
        compare(dict(proof, history_revision={}))
    divergence = candidate_parity._diagnose(trial,result,doc,
        dict(proof,history_revision={},first_bar_difference=dict(index=7,field="history")))
    assert not divergence["passed"] and divergence["net_difference"] is None
    assert divergence["intent_differences"][0] == dict(index=7,field="history")
    with pytest.raises(ValueError, match="Moeda"):
        compare(dict(proof, currency="XYZ"))


def _pair_fixture(db, package, robot, artificial, directory, *, reported):
    """Somente contratos. Duas sessões e recibos sintéticos, sem evidência externa ou conexão."""
    from mt5_extracao.presets import execution
    from mt5_extracao.robots import store, budget
    from mt5_extracao.trade_analytics import ledger
    from mt5_extracao.analytics import data_eligibility

    manifest = package.manifest
    context = manifest["composition"]["context"]
    symbol, tf = context["symbol"], context["timeframe"]
    native, tests = manifest["native"], manifest["test_context"]
    count = len(artificial["ledger"])
    result = artificial["net_profit"]
    reports = []
    for index, mode in enumerate(("backtest", "replay")):
        session = str(index+1)*32
        import configparser
        guard = budget.Budget(db, configparser.ConfigParser())
        jobs = guard.prepare([(robot, symbol, tf)], execution=dict(mode="preset_package", session_mode=mode,
                                                                 package_hash=package.package_hash))
        control = guard.admit(jobs[0]["key"])
        run_id = control.run_id
        created = f"2025-02-01 01:20:0{index}"
        observed = dict(session=session, values=native["expected_native_inputs"], symbol=symbol,
                        timeframe=tf, tester=True, demo=True, preset_verified=True, complete=True, compared=True)
        if native.get("runtime_binding_required"):
            observed["runtime_binding"] = dict(session_id=session, native_verified=True,
                preset_hash=package.package_hash, revision=manifest["identity"]["revision"],
                source_hash=native["project_source_sha256"])
        visual = mode == "replay"
        report = "<table><tr><td>Real ticks</td><td>100%</td></tr></table>" if reported else ""
        quality = data_eligibility.tester_report(report, "4")
        assert (quality["real_tick_fraction_reported"] == 1) == reported
        shared = dict(currency=artificial["currency"], data_quality=quality, tester_model="ticks",
                      trades=count, net_profit=result, native_cash_result=result)
        metrics = dict(**shared, tester_model_code="4", visual=visual, native_profile_isolated=True,
                       entries=count, native_detail_capture="observer", source_fingerprint=native["robot"]["fingerprint"],
                       entries_without_stop=0, cash_reconciled=True, artifact_directory=str(directory/session))
        record = dict(run_id=run_id, robot_key=robot.key, source="strategy tester", symbol=symbol,
                      timeframe=tf, data_start=tests["start"]+" 00:00:00", data_end=tests["end"]+" 00:00:00",
                      bars=0, params={}, equity=[], metrics=metrics, created_at=created,
                      trades=[[t["exit_time"],t["pnl"],t["volume"]] for t in artificial["ledger"]])
        store.save_run(db, record)
        store.save_native_input_receipt(db, run_id, observed, artifact_directory=directory/session, robot_key=robot.key)
        ledger.save_trades(db, run_id, artificial["ledger"], robot_key=robot.key, symbol=symbol, timeframe=tf,
                           source="mql5_tester")
        from mt5_extracao.robots import native_inputs
        artifacts = dict(session=session, package=package.package_hash, templates=tester_history.templates(),
                         source_sha256=native_inputs.project_sources_hash(native_inputs.project_sources(robot)),
                         wrapper_sha256="a"*64,binary_sha256="b"*64)
        capture = dict(artifacts=artifacts,terms={k:artificial["tester_terms"][k] for k in ("currency","leverage")},
                       parameters_sha256=manifest["parameters_sha256"], matches_exported_set=True, ini_sha256="c"*64)
        proof = dict(artificial, run_id=run_id, session=session, execution_hash=package.execution_hash,
                     status="reconciled_"+mode, mode=mode, created_at=created, preset=manifest["identity"],
                     actual_mode=dict(tester=True, demo=True, visual=visual), source=native["robot"],
                     package_hash=package.package_hash, test_context=tests, config_hash=manifest["config_hash"],
                     set_sha256=manifest["parameters_sha256"], inputs=observed, tester_capture=capture,
                     allows_live=False, functional_native_activity=True, resources_released=True, context=context,
                     functional_cycle=visual, reference_match=visual, first_difference=None,
                     reference_backtest_run_id=reports[0]["run_id"] if visual else None, **shared)
        proof["app_source"] = dict(execution.app_source_identity(), changed_during_run=False)
        proof["resource_budget"] = dict(batch_id=guard.batch_id, job_key=control.key, job_run_id=control.run_id)
        control.result("completed")
        guard.finish()
        execution._save_evidence(db, proof)
        reports.append(proof)
    return reports


@pytest.mark.parametrize("reported", [False, True])
def test_pair_requires_attested_history_and_latest_evidence_and_exact_ledger(env, robot, tmp_path, monkeypatch, reported):
    client, ctx = env()
    doc = saved_s09(client, ctx)
    key = doc["candidate"]["run_id"]
    package = candidates.native(doc, robot)
    trial, result = candidates.verify(ctx.db, doc, run_id=key, keep=True)
    proof = _tester_proof(result, trial, doc["candidate"])
    first, replay = _pair_fixture(ctx.db, package, robot, proof, tmp_path, reported=reported)
    for field in ("resources_released", "actual_mode", "tester_capture", "inputs", "source", "package_hash",
                  "app_source", "resource_budget"):
        with pytest.raises(ValueError):
            candidate_parity._proof(ctx.db, package, dict(replay, **{field:None}), robot, "replay")
    wrong_templates = dict(replay["tester_capture"]["artifacts"], templates={})
    with pytest.raises(ValueError, match="binário"):
        broken = dict(replay, tester_capture=dict(replay["tester_capture"], artifacts=wrong_templates))
        candidate_parity._proof(ctx.db,package,broken,robot,"replay")
    original = candidate_parity.audit(ctx.db, doc, robot)
    from mt5_extracao.robots import matrix
    row, = [row for row in matrix.build(ctx.db, ctx.config)["cells"] if row["run_id"] == key]
    assert row["verdict_id"] == original["id"] and "sem qualificação" in row["verdict"]
    assert original["payload"]["complete_real_ticks"] is reported
    assert not original["payload"]["portfolio_eligible"]
    assert original["payload"]["backtest"]["passed"] and original["payload"]["replay"]["passed"]
    assert client.get(ROOT+key+"/file?comparison="+original["id"]).json() == original
    with pytest.raises(ValueError, match="sem parecer"):
        candidate_parity.qualification(ctx.db, doc, robot)
    # Isole a exigência de reserva. O protocolo real é testado separadamente em test_plus_forward.
    monkeypatch.setattr(candidate_parity.forward, "qualified", lambda db,row:"synthetic-reserve")
    diagnostic = candidate_parity.audit(ctx.db, doc, robot)
    assert not diagnostic["payload"]["portfolio_eligible"]
    assert any("exploratório" in message for message in diagnostic["payload"]["issues"])
    # Injete apenas o resultado da verificação financeira para exercitar o armazenamento positivo.
    monkeypatch.setattr(candidate_parity, "exploratory", lambda trial:False)
    qualified = candidate_parity.audit(ctx.db, doc, robot)
    assert qualified["payload"]["portfolio_eligible"] is reported
    if reported:
        assert candidate_parity.qualification(ctx.db, doc, robot) == qualified
        monkeypatch.setattr(candidate_view.presets, "_catalog", lambda c,d:[robot])
        monkeypatch.setattr("mt5_extracao.robots.sessions.session_root", lambda c:tmp_path/"sessions")
        saved = evaluate(client, "save_qualified", run_id=key, fingerprint=doc["fingerprint"],
                         package=package.package_hash, robot=robot.key)
        assert saved["state"] == "concluido" and not saved["result"]["activation_authorized"], saved
        assert manual.get_manual(ctx.db, saved["result"]["id"]).package(robot, canonical_filename=True) == package
    with ctx.db.engine.begin() as conn:
        corrupt = dict(first, resources_released=False)
        conn.execute(text("UPDATE _preset_native_runs SET evidence_json=:e WHERE run_id=:r"),
                     dict(e=encoded(corrupt), r=first["run_id"]))
    with pytest.raises(ValueError, match="liberação"):
        candidate_parity.audit(ctx.db, doc, robot)


def test_study_limit_is_signed_recoverable_and_keeps_the_configured_cap(env):
    from mt5_extracao.robots import budget, store
    from tests.test_plus_batch_review import BATCH, BODY, REVIEW, _review, _submit, wait
    client, ctx = env()
    for value in (0., -1, .6, "0.5", True, []) :
        assert client.post(REVIEW, json=dict(BODY, study_risk_pct=value)).status_code in (400,422)
    ctx.config["STRATEGY"] = dict(risk_per_trade="0.003")
    assert client.post(REVIEW, json=dict(BODY, study_risk_pct=.4)).status_code in (400,422)
    plan = _review(client, dict(BODY, study_risk_pct=.2, methods=["fixed_r"]))
    assert client.post(BATCH, json=plan["request"]).status_code == 409
    assert client.post(BATCH, json=dict(plan["request"], study_risk_pct=.1, review_id=plan["review_id"])).status_code == 409
    job = wait(client, _submit(client, plan).json())
    assert job["state"] == "concluido" and ctx.config.getfloat("STRATEGY","risk_per_trade") == .003
    checkpoint = budget.checkpoint(ctx.db, job["batch_id"])
    assert checkpoint["plan"]["context"]["study_risk_pct"] == .2
    assert len(checkpoint["jobs"]) == 2
    for run in store.load_runs(ctx.db):
        assert frozen.load(ctx.db, run["run_id"]).settings.risk_per_trade == .002


@pytest.mark.parametrize("module", ["native","ha_hilo_native","madrid_native","pullback_native","stoch_native","vwap_native"])
def test_new_source_identity_is_exclusive_to_the_reviewed_inputs(robot, module, monkeypatch):
    from importlib import import_module
    from mt5_extracao.composition import native, profiles
    from mt5_extracao.robots import mql,catalog
    adapter = import_module("mt5_extracao.composition."+module)
    robot.version = (native.PANEL_SCOPE_FIX_ROBOT_VERSION if module=="native" else
                     adapter.PANEL_ROBOT_VERSION if module=="pullback_native" else adapter.ROBOT_VERSION)
    robot.key = adapter.ROBOT_KEY
    types = native.PRESENTATION_API_INPUT_TYPES if module=="native" else adapter.INPUT_TYPES
    robot.inputs = [mql.MqlInput(name, kind, "0") for name, kind in types.items()]
    fingerprint = catalog.fingerprint(robot)
    monkeypatch.setattr(adapter, "RESIDUAL_FINGERPRINT", fingerprint)
    profile = profiles.native_adapter_profile(robot)
    assert profile[0] == fingerprint and profile[-1] == native.RESIDUAL_HADOUKEN_REVISION
    assert profile[1] == types
    if module=="native":
        assert profile[2] == 20 and native.runtime_binding_required(robot)
    robot.inputs.pop()
    with pytest.raises(ValueError):
        profiles.native_adapter_profile(robot)

def test_declared_costs_are_per_lot_and_side_bound_to_review_and_recovery(env):
    from mt5_extracao.robots import budget, store
    from tests.test_plus_batch_review import BATCH, BODY, REVIEW, _review, _submit, wait
    client, ctx = env()
    terms = dict(account_currency="BRL", slippage_points=2., commission_per_lot=1.45)
    for value in (False, None, [], {}, dict(terms, rule="day"), dict(terms, account_currency="brl"),
                  dict(terms, commission_per_lot=1_000_001), dict(terms, slippage_points=True),
                  dict(terms, slippage_points=-1), dict(terms, commission_per_lot=None)):
        assert client.post(REVIEW,json=dict(BODY,study_costs=value)).status_code in (400,422)
    body = dict(BODY, study_costs=terms, study_risk_pct=.45)
    plan = _review(client, body)
    assert plan["request"]["study_costs"] == terms == plan["study_costs"]
    assert plan["details"][0]["financial"]["currency"] == "BRL"
    assert client.post(BATCH,json={**body,"study_costs":dict(terms, slippage_points=0),
                                  "review_id":plan["review_id"]}).status_code == 409
    outcome = wait(client, _submit(client, plan).json())
    assert outcome["state"] == "concluido", outcome
    assert not ctx.config.has_section("STRATEGY")
    saved = budget.checkpoint(ctx.db, outcome["batch_id"])
    assert saved["plan"]["context"]["study_costs"] == terms
    run, = store.load_runs(ctx.db)
    trial = frozen.load(ctx.db,run["run_id"])
    assert trial.settings.slippage_points == 2 and trial.settings.commission_per_lot == 1.45
    assert trial.evidence["exploratory"]
    assert trial.evidence["financial"]["currency"] == "BRL"


def test_discovery_with_known_contract_decouples_demo_account_and_research_eligibility(env,monkeypatch):
    from tests.test_plus_forward import observed, REQUEST
    from tests.test_plus_batch_review import _review,_submit,wait
    from mt5_extracao.robots import store
    client, ctx = env()
    observed(ctx)
    body = {k:v for k,v in REQUEST.items() if k not in ("forward","methods")}
    plan = _review(client,dict(body,study_risk_pct=.5))
    assert plan["eligible"] == 1
    job = wait(client,_submit(client,plan).json())
    assert job["state"] == "concluido"
    run, = store.load_run_summaries(ctx.db)
    trial = frozen.load(ctx.db,run["run_id"])
    assert not candidate_parity.exploratory(trial)
    actual = trial.snapshot.spec.execution_profile
    account = {k:actual[k] for k in ("currency","server","leverage")}
    account.update(login=123,trade_mode="DEMO")
    monkeypatch.setattr(ctx.gateway,"status",lambda fresh:dict(account=account))
    candidate_view._account(ctx,trial)
    for field,value in (("server","Alternate"),("leverage",0),("currency","XXX"),("login",0),("trade_mode","REAL")):
        with monkeypatch.context() as patch:
            patch.setitem(account,field,value)
            with pytest.raises(ValueError,match="DEMO"):
                candidate_view._account(ctx,trial)
    trial.record["metrics"]["exploratory"] = True
    candidate_view._account(ctx,trial)
    assert candidate_parity.exploratory(trial)
    trial.evidence["financial"]["blockers"] = ["contrato"]
    with pytest.raises(ValueError,match="contrato"):
        candidate_view._account(ctx,trial)


@pytest.mark.parametrize("strategy, field", [("s09_reference", "min_bars"), ("stoch_ema9", "min_bars"),
                                              ("vwap_bands", "required_columns")])
def test_derived_properties_require_the_reviewed_data_and_reconstructible_state(strategy, field):
    from types import SimpleNamespace
    from mt5_extracao.robots import backtest, eligibility
    from mt5_extracao.strategies import get_strategy
    from mt5_extracao.strategies.backtester import BacktestConfig, SymbolSpec
    snap = SimpleNamespace(manifest_id="sample", bars=_bars(357), spec=SymbolSpec("S"), quality={},
                           manifest={"source":{}, "time":{}})
    instance = get_strategy(strategy)
    def identity(proof=None):
        return backtest._python_execution_identity(snap,instance,BacktestConfig(),reviewed_content=proof)
    assert not identity()["cache_eligible"]
    assert not identity("wrong")["cache_eligible"]
    proof = eligibility.snapshot_content(snap)
    result = identity(proof)
    assert result["cache_eligible"] and result["reviewed_content"] == proof
    setattr(instance,field,() if field=="required_columns" else 1)
    assert not identity(proof)["cache_eligible"]
