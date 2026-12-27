"""Matriz, prova de origem e atribuição sintéticas. Somente o leitor histórico é exercitado."""
from datetime import datetime, timedelta
import hashlib
import json

import pytest
from sqlalchemy import text

from mt5_extracao.api import archived_campaigns, archived_portfolios
from mt5_extracao.experiments.schema import digest
from mt5_extracao.laboratory import portfolio_attribution as attribution
from mt5_extracao.laboratory.portfolio_journal import MARKER
from mt5_extracao.robots import budget, store
from mt5_extracao.trade_analytics import ledger
from tests.test_mt5_plus_studies import env  # noqa: F401

ARCHIVE = "/api/campaigns/archive/"
PASS = "b" * 32
STRATEGIES = ["ema_atr", "bb_rsi"]
SOURCE = "strategy tester"
OPENED = datetime(1970, 1, 1)
SIGNED = "f" * 64


def _clock(at):
    return (OPENED + timedelta(seconds=at)).isoformat(" ")


def _save(path, value):
    if isinstance(value, bytes):
        path.write_bytes(value)
    else:
        path.write_text(json.dumps(value, ensure_ascii=False), encoding="utf-8")
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _trades(db, folder):
    routes, slots, owners = [], [], []
    ledger.ensure_table(db)
    for i, name in enumerate(STRATEGIES, 1):
        key = str(i) * 32
        inputs = dict(InpRiskPct="0.5", InpDailyLossPct=2, InpWeeklyLossPct=4, InpMaxDrawdownPct=8)
        session = folder / "mt5x_sessions" / key
        session.mkdir(parents=True)
        artifact = key + "_" + "c" * 32
        report = session / f"mt5x_{artifact}.htm"
        sha = _save(report, b"QA")
        qty, money = (.02, 19.98) if i == 1 else (.01, -3.02)
        csv = folder / f"mt5x_session_{key}_trades.csv"
        csv.write_text("entry_time;direction;time;volume;currency;symbol;result;commission;swap;fee;entry_price;exit_price\n"
                       f"{_clock(60*i)};buy;{_clock(240+i)};{qty};USD;QA;{money};-0.02;0;0;100;{101 if i == 1 else 99.7}\n", encoding="utf-8")
        m = dict(tester_configuration=dict(inputs=inputs, leverage="1:100"), source_fingerprint=SIGNED,
                 data_quality=dict(report_sha256=sha, real_tick_coverage_status="reported", real_tick_fraction_reported=1.),
                 native_profile_isolated=True, cash_reconciled=True, currency="USD", initial_equity=1000.,
                 tester_model_code="4", trades=1, net_profit=money, costs=dict(commission=-.02, fee=0, swap=0),
                 trades_csv=str(csv), report=str(report), artifact_id=artifact)
        robot = archived_portfolios.STRATEGIES[name]
        store.save_run(db, dict(run_id=key, robot_key=robot, symbol="QA", timeframe="M1", metrics=m, equity=[],
                                data_start=_clock(1), data_end=_clock(300), source=SOURCE, bars=5, created_at=_clock(301)))
        with db.engine.begin() as conn:
            conn.execute(text("INSERT INTO _trade_ledger (run_id, seq, source, direction, entry_time, exit_time, "
                              "volume, entry_price, exit_price, pnl, completeness) "
                              "VALUES (:id,0,:src,1,:entry,:end,:qty,100,:price,:pnl,'completo')"),
                         dict(id=key, src=SOURCE, entry=_clock(60*i), end=_clock(240+i), qty=qty, price=101 if i == 1 else 99.7, pnl=money))
        routes.append(dict(strategy=name, timeframe="M1", magic=i, run_id=key, risk_pct="0.5",
                           inputs=inputs, report_sha256=sha))
        policy = dict(inputs=dict(inputs, InpMagicNumber=str(i), InpExportTrades="false"), run_id=key, timeframe="M1")
        label = name + ":M1"
        slots.append(dict(**policy, key=label, priority=i-1, magic=i, inputs_sha256=digest(policy),
                          preset_sha256=digest([label, policy])))
        owners.append(dict(magic=i, key=label, entries=1, evaluated_bars=i, signal_bars=i,
                           refused={} if i == 1 else {"margem ou preço": 1}))
    return routes, slots, owners


def _matrix(db, routes):
    budget.ensure_schema(db)
    doc = dict(schema="mt5x-campaign-matrix/1", planned=6, combinations=[], experts=[],
               tester=dict(deposit=1000, model="4"))
    with db.engine.begin() as conn:
        for i, route in enumerate(routes, 1):
            robot = archived_portfolios.STRATEGIES[route["strategy"]]
            doc["experts"].append(dict(robot=robot, fingerprint=SIGNED))
            combo = dict(id="same_across_robots", robot=robot, batch_id=str(i), reused={}, preset=None, values={})
            entries = []
            states = ("completed", "failed", "running", "pending", "failed") if i == 1 else ("completed",)
            for j, status in enumerate(states, 1):
                tf = f"M{j}"
                key = budget.job_key(robot, "QA", tf)
                entries.append(dict(key=key, robot=robot, symbol="QA", timeframe=tf, kind="mql5",
                    start=_clock(1), end=_clock(86400 if j == 2 else 300),
                    execution=dict(mode="native_private", model="4", preset=None, params={})))
                if status == "pending":
                    continue
                bid = str(i) if i == 1 else "previous"
                run_id = route["run_id"] if j == 1 else str(j)
                reason = "interrompido" if j == 2 else "compilação"
                conn.execute(text("INSERT INTO _robot_batch_jobs VALUES (:bid, :k, :r, :s, :h)"),
                             dict(bid=bid, k=key, r=run_id, s=status, h=json.dumps([dict(status=status, reason=reason)])))
                if i == 2:
                    combo["reused"][tf] = dict(batch_id=bid, run_id=run_id, job_key=key)
            doc["combinations"].append(combo)
            for bid in (["1"] if i == 1 else ["2", "previous"]):
                plan = dict(context=dict(workflow="inventory_campaign"), jobs=entries)
                conn.execute(text("INSERT INTO _robot_batch_queue (batch_id,plan_json,owner_json,status,reason,elapsed,updated_at) "
                                  "VALUES (:b,:p,:o,'running','',10,'test')"),
                             dict(b=bid, p=json.dumps(plan), o=json.dumps({"host": "qa-scope"})))
        doc["signature"] = archived_campaigns._signature(doc)
        key = doc["signature"][:16]
        conn.execute(text("CREATE TABLE _campaign_matrices (matrix_id TEXT PRIMARY KEY, signature TEXT,"
                          " manifest_json TEXT, updated_at TEXT)"))
        conn.execute(text("INSERT INTO _campaign_matrices VALUES (:id,:s,:m,'2025')"),
                     dict(id=key, s=doc["signature"], m=json.dumps(doc)))
    return key


def _journal(folder, observed, boundary):
    logs = folder / "logs" / "Tester" / "Agent-127.0.0.1-17077" / "logs"
    logs.mkdir(parents=True)
    rows = ["PRESET|" + "|".join(observed)]
    for i, at, deal in ((1, 60, 1), (2, 120, 0), (2, 180, 2)):
        rows += [f"BAR|{i}|{at}000|{at}|{at-60}|1|0|0|0|99|0|0|0",
                 f"PLAN|{i}|{at}000|0|0.01|100|99|0|5|1000|1000|900",
                 f"ENTRY|{i}|{at}000|0|" + (f"4|1|10009|{deal}|{deal}|0.01|" if deal else "2|0|0|0|0|0.01|margem ou preço")]
    deals, html = [], []
    def line(*values):
        html.append("<tr>" + "".join(f"<td>{v}</td>" for v in values) + "</tr>")
    line(_clock(0).replace("-", "."), "", "", "balance", "", "", "", "", "", "", 1000, 1000, "")
    cash = 100000
    for ticket, (owner, at, pnl) in enumerate(((1, 60, 0), (2, 180, 0), (1, 241, 1000), (2, 242, -500)), 1):
        side, entry = ("BUY", "IN") if ticket < 3 else ("SELL", "OUT")
        kind, mode = "DEAL_TYPE_" + side, "DEAL_ENTRY_" + entry
        deals.append(dict(ticket=ticket, owner=owner, position=owner, order=ticket, msc=at*1000, entry=mode,
                          type=kind, cause="DEAL_REASON_EXPERT", steps=1, price=10000 + pnl // 10, sl=9900, tp=0,
                          commission=-1, swap=0, fee=0, profit=pnl))
        cash += pnl - 1
        rows.append(f"DEAL|{ticket}|{owner}|{owner}|{ticket}|{at}000|{mode}|{kind}|DEAL_REASON_EXPERT|"
                    f"0.01|{100+pnl/1000}|99|0|-0.01|0|0|{pnl/100}")
        line(_clock(at).replace("-", "."), ticket, "QA", side.lower(), entry.lower(), ".01", 100+pnl/1000, ticket,
             "-0.01", 0, pnl/100, cash/100, "")
    rows += ["BOUNDARY|" + "|".join(boundary), "FINAL|qa"]
    raw = "\r\n".join(MARKER + value for value in rows).encode("utf-16")
    return deals, _save(logs / "20000101.log", raw), _save(folder / "report.htm", "".join(html).encode("utf-16"))

def historical(db, folder, monkeypatch):
    routes, slots, owners = _trades(db, folder)
    matrix = _matrix(db, routes)
    monkeypatch.setattr(archived_portfolios.mt5_tools, "common_files_dir", lambda config: folder)
    monkeypatch.setattr(archived_campaigns.process_owner, "is_alive", lambda value: value.get("host") != "qa-scope")
    root = folder / "tester" / PASS
    root.mkdir(parents=True)
    plan = dict(schema="mt5x-carteira-campeoes/1", symbol="QA", routes=routes, start_msc=1000,
                end_msc=300000, deposit_cents=100000, cap_pct=1., leverage=100, identity=SIGNED, source="matrix:"+matrix,
                study=dict(full=dict(n=2, win_rate=.5, net=16.96)))
    plan["plan_sha256"] = digest(plan)
    preset = dict(schema=plan["schema"], version=1, policy=plan, profile=dict(
        market=dict(symbol="QA", snapshot_sha256=SIGNED, account=dict(currency="USD")), modules=slots))
    preset["preset_sha256"] = digest(preset)
    observed = [preset["preset_sha256"], "1", SIGNED, "qa", "qa"]
    boundary = ["299999", "15", "0", "0"]
    deals, journal_hash, report_hash = _journal(root, observed, boundary)
    source = _save(root / "UltraMarketPortfolio.mq5", b"// qa")
    binary = _save(root / "UltraMarketPortfolio.ex5", b"qa")
    comp = dict(deals=deals, owners=owners, status="portfolio_matches", issues=[], peak=dict(chronological=2),
                tick_comparison=dict(status="diverged", observed_ticks=888, quotes_exact=True,
                                     mismatch_counts=dict(flags=471), changed_flag_bits={"0x400":471}),
                units=dict(cash_unit="0.01 USD", volume_step="0.01", tick_size="0.01"),
                observations=dict(preset=[observed], plans=3, boundary=[boundary]),
                report_comparison=dict(status="report_matches", deals=4, cash=100496),
                final=dict(settled=True, audit_confirmed=True, open_positions=0, pending_orders=0, cash=100496, equity=100496))
    receipt = dict(attempt=PASS, mode="portfolio", manifest_hash=SIGNED, status="portfolio_matches", symbol="QA",
                   tester_port=17077, preset=preset, preset_sha256=preset["preset_sha256"], slots=slots, comparison=comp,
                   tester_model="4", report_sha256=report_hash, binary_sha256=binary, source_sha256=source,
                   journal_sha256=journal_hash, ultra7=dict(plan_sha256=digest(plan), deposit_cents=100000))
    _save(root / "receipt.json", receipt)
    _save(root / "preset-frozen.json", preset)
    saved = dict(schema=archived_portfolios.SCHEMA, symbol="QA", status="aprovado", pass_id=PASS,
                 identity=SIGNED, source=plan["source"], receipt_status="portfolio_matches", snapshot_sha256=SIGNED,
                 plan_sha256=plan["plan_sha256"], blocked_entries=1, filled_entries=2, owners=owners,
                 binary_sha256=binary, source_sha256=source, report_sha256=report_hash, receipt_path=str(root / "receipt.json"),
                 study_net=16.96, net=4.96, study_gap=-12.)
    with db.engine.begin() as conn:
        conn.execute(text("CREATE TABLE _champion_portfolio_passes (pass_id TEXT PRIMARY KEY, source TEXT, identity TEXT,"
                          " status TEXT, result_json TEXT, created_at TEXT)"))
        conn.execute(text("INSERT INTO _champion_portfolio_passes VALUES (:id,:src,:identity,'aprovado',:body,'2000')"),
                     dict(id=PASS, src=plan["source"], identity=SIGNED, body=json.dumps(saved)))
    return matrix, root


def test_ledger_and_archive_read_only(env, tmp_path, monkeypatch):
    client, ctx = env()
    assert client.get(ARCHIVE+"matrices").json() == dict(items=[])
    for suffix in ("", "/pending"):
        assert client.get(ARCHIVE + "matrices/0123456789abcdef" + suffix).status_code == 409
    matrix, root = historical(ctx.db, tmp_path, monkeypatch)
    url = ARCHIVE+"matrices/"+matrix
    assert client.get(ARCHIVE+"matrices").json()["items"][0]["matrix_id"] == matrix
    report = client.get(url).json()
    assert report["results"] == dict(completed=1, reused=1, interrupted=1, failed=2, pending=1)
    assert report["reasons"] == dict(compile=1, interruption=1)
    assert report["recorded"] == report["ticks"] == 2
    assert report["resume_allowed"] is report["activation_authorized"] is False
    assert len(report["rows"]) == 3
    export = client.get(url+"/pending")
    assert export.headers["Content-Disposition"].startswith("attachment")
    tasks = export.json()
    assert tasks["total"] == 4 and tasks["recorded"] == 2 and not tasks["resume_allowed"]
    assert tasks == client.get(url+"/pending").json()
    assert len({(i["batch_id"],i["job_key"]) for i in tasks["items"]}) == 4
    assert all(t["action"] and t["start"] and t["end"] for t in tasks["items"])
    assert "MetaEditor" in export.text and "ticks" in export.text
    assert "receipt_path" not in export.text and "owner_json" not in export.text and "history_json" not in export.text
    assert len(client.get(url+"?state=all").json()["rows"]) == 6
    assert client.get(url+"?state=invalid").status_code == 409
    assert client.get(url+"?state=interrupted").json()["rows"][0]["original"] == "running"
    with ctx.db.engine.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM _robot_batch_jobs WHERE status='running'")).scalar_one() == 1
    assert report["passes"][0]["members"] == 2
    response = client.get(ARCHIVE+"passes/"+PASS)
    assert response.status_code == 200, response.text
    assert str(root.name) in response.text and "receipt_path" not in response.text and "trades_csv" not in response.text
    data = response.json()["difference"]
    assert "positions" not in data
    assert data["ticks"]["changed_flag_bits"] == {"0x400":471}
    assert data["delta"] == sum(data["components"].values()) == -1200
    assert data["components"] == dict(study_only=300, native_only=-500, unit=0, sizing=-1000,
                                      fee=0, swap=0, commission=0, unseparated=0)
    assert data["journal_verified"] and data["separated"] and not data["activation_authorized"]
    assert data["study_only_evidence"] == dict(margin_or_price=dict(count=1, delta=302))
    download = client.get(ARCHIVE+"passes/"+PASS+"?positions=true")
    assert download.headers["Content-Disposition"].startswith("attachment")
    positions = download.json()["positions"]
    assert len(positions) == 3 and positions[1]["order_plan"]["free"] == 90000
    monkeypatch.setattr(archived_portfolios.mt5_tools, "common_files_dir", lambda config: None)
    net = client.get(ARCHIVE+"passes/"+PASS).json()["difference"]
    assert not net["separated"] and net["components"]["unseparated"] == -1000
    assert net["delta"] == sum(net["components"].values()) == data["delta"]


@pytest.mark.parametrize("target", ["receipt", "report", "ledger", "source", "journal", "csv", "matrix", "order", "flags"])
def test_corrupt_evidence_denied(env, tmp_path, monkeypatch, target):
    client, ctx = env()
    matrix, folder = historical(ctx.db, tmp_path, monkeypatch)
    url = ARCHIVE+"passes/"+PASS
    if target == "matrix":
        url = ARCHIVE+"matrices/"+matrix
        with ctx.db.engine.begin() as conn:
            conn.execute(text("UPDATE _campaign_matrices SET manifest_json=replace(manifest_json,'same_across_robots','new')"))
    elif target == "ledger":
        with ctx.db.engine.begin() as conn:
            conn.execute(text("UPDATE _trade_ledger SET pnl=pnl+1"))
    elif target == "report":
        (folder / "report.htm").write_bytes(b"changed")
    elif target == "source":
        (folder / "UltraMarketPortfolio.mq5").write_bytes(b"edited")
    elif target == "journal":
        log = next(folder.glob("logs/Tester/Agent-*/logs/*.log"))
        log.write_bytes(log.read_bytes() + "\n".encode("utf-16-le"))
    elif target == "csv":
        csv = next(tmp_path.glob("*trades.csv"))
        csv.write_text(csv.read_text().replace("-0.02", "0.01"))
    else:
        path = folder / "receipt.json"
        doc = json.loads(path.read_text())
        if target == "flags":
            doc["comparison"]["tick_comparison"]["changed_flag_bits"]["0x400"] += 1
        elif target == "order":
            doc["comparison"]["deals"][0]["order"] += 10
        else:
            doc["comparison"]["deals"][0]["owner"] = 2
        _save(path, doc)
    assert client.get(url).status_code == 409


def test_no_pairing_by_direction_only():
    row = dict(owner=0, side=1, entry=1, steps=1, net=100, costs=None)
    with pytest.raises(ValueError, match="Duas entradas"):
        attribution._pair([row, row], [])
    details, separated = attribution._pair([row], [dict(row, entry=2)])
    assert not separated and [d["status"] for d in details] == ["study_only", "native_only"]
    assert {d["delta"] for d in details} == {-100, 100}
