"""Boletins de contrato no histórico de instrumentos. A revisão é declarada e separada do cache MT5."""
from datetime import datetime, timezone
import hashlib
import json
import math
import re

import pandas as pd
from sqlalchemy import inspect

from ..analytics import datasets, instruments
from ..experiments import store
from ..experiments.schema import digest, encoded
from ..strategies import contract, specs
from .studies import StudyError

SCHEMA = "mt5x-historical-terms/1"
MAX_BYTES = 65536
FACT = "specification"


def _require(predicate, message):
    if not predicate:
        raise ValueError(message)


def _body_template(db, symbol, server):
    fields = {k: None for k in db.SPEC_FIELDS}
    sample = {k: None for k in ("price", "distance", "volume", "loss", "gain", "margin")}
    profile = {k: None for k in ("currency", "observed_at", "leverage", "stops_level", "freeze_level",
                                  "calc_mode", "currency_margin", "swap_known")}
    profile.update(source="documented", server=server,
                   margin_rates=dict(base=None, fixed=None, buy=None, sell=None), reference=dict(buy=sample, sell=sample.copy()))
    return dict(schema=SCHEMA, symbol=symbol, bulletin=None, known_at=None, valid_from=None, valid_to=None,
                specification=fields, execution_profile=profile,
                spread_profile=dict(hours=[None]*24, open=[None]*24, ticks=None, days=None,
                                    measured_from=None, measured_until=None))


def _read(raw, symbol, db):
    def unique(items):
        data = dict(items)
        if len(data) != len(items):
            raise ValueError("Propriedade JSON duplicada.")
        return data

    _require(isinstance(raw, str) and 0 < len(raw.encode("utf-8")) <= MAX_BYTES, "Envie até 64 KiB de texto JSON.")
    try:
        data = json.loads(raw.removeprefix("\ufeff"), object_pairs_hook=unique)
        encoded(data).encode("utf-8")
    except (ValueError, TypeError, OverflowError, RecursionError):
        raise ValueError("JSON inválido, com propriedades duplicadas ou números não finitos.") from None
    _require(isinstance(data, dict) and set(data) == set(_body_template(db, symbol, None))
             and data["schema"] == SCHEMA and data["symbol"] == symbol,
             "Use o modelo de vigência deste ativo. O arquivo não deve conter login ou campos extras.")
    label = data["bulletin"]
    _require(isinstance(label, str) and re.fullmatch(r"[\w][\w. -]{0,95}", label) and label == label.strip(),
             "Identifique o boletim com até 96 letras, números, espaços, pontos ou traços.")
    fields, financial, spread = (data[k] for k in ("specification", "execution_profile", "spread_profile"))
    _require(isinstance(fields, dict) and set(fields) == set(db.SPEC_FIELDS)
             and isinstance(financial, dict) and isinstance(spread, dict)
             and set(spread) == {"hours","open","days","ticks","measured_from","measured_until"},
             "São necessários o contrato, as referências financeiras e a calibração documentada.")
    _require(all(v is not None for v in fields.values())
             and all(type(v) in (float,int) and math.isfinite(v) for k,v in fields.items() if k != "currency_profit")
             and all(type(fields[k]) is int for k in ("digits", "swap_mode", "swap_rollover3days"))
             and isinstance(fields["currency_profit"],str) and re.fullmatch("[A-Z]{3,12}",fields["currency_profit"]),
             "Informe cada propriedade do ativo com o tipo correto, incluindo moeda, swap e precisão.")
    contract.profile(financial)
    _require("margin_rates" in financial,"Declare a moeda base e se as taxas de margem são fixas.")
    _require(isinstance(financial["currency"], str) and financial["source"] == "documented" and financial["reference"]
             and type(financial["leverage"]) is int and financial["swap_known"]
             and financial["calc_mode"] is not None and financial["stops_level"] is not None
             and financial["freeze_level"] is not None and re.fullmatch("[A-Z]{3,12}", financial["currency_margin"]),
             "Complete a referência documentada dos dois lados e as condições financeiras do ativo.")
    dates = (data["known_at"], data["valid_from"], data["valid_to"], financial["observed_at"],
             spread["measured_from"], spread["measured_until"])
    _require(all(isinstance(v,str) and len(v)<=40 for v in dates),
             "Cada data requer hora e fuso explícitos, inclusive os limites da medição de spread.")
    _require(all(re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})",v)
                 for v in dates), "Use datas ISO com horário e fuso, por exemplo 2025-01-01T00:00:00Z.")
    known, start, end, observed, measured, until = (pd.Timestamp(instruments.utc(v)) for v in dates)
    _require(observed <= known < end and start < end and measured < until <= known <= datetime.now(timezone.utc),
             "Confira a cronologia. As medições precisam estar disponíveis na data de conhecimento do boletim.")
    _require(type(spread["ticks"]) is int and type(spread["days"]) is int
             and 0 < spread["days"] <= (until.date()-measured.date()).days+1
             and spread["ticks"] >= max(24, spread["days"])
             and all(isinstance(spread[k], list) and len(spread[k]) == 24 and
                     all(type(v) in (int,float) and math.isfinite(v) and v >= 0 for v in spread[k])
                     for k in ("hours","open")),
             "Informe dias, ticks e os 24 valores de spread médio e de abertura, em pontos do servidor.")
    values = dict(fields, execution_profile=financial, spread_profile=encoded(spread))
    instruments._payload(FACT, values, historical=True)
    spec = specs.to_symbol_spec(symbol, values)
    contract.validate_terms(spec)
    _require(contract.verify_reference(spec), "É necessária a referência para cada lado.")
    sha = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    mapping = dict(source="boletim "+label+" #"+sha, known_at=known.isoformat(),
                   valid_from=start.isoformat(), valid_to=end.isoformat())
    return data, values, mapping, sha


def _history(db, conn, symbol):
    origin = datasets.identity(db, connection=conn) if inspect(conn).has_table("_dataset_origin") else {}
    table = instruments.history(db, symbol, connection=conn)
    instruments.validate_history(table)
    rows = table.loc[table.kind==FACT]
    cols = ["revision_id", "valid_from", "valid_to", "known_at", "source"]
    return origin.get("server"), rows[cols].to_dict("records")


def _selected(db, symbol):
    _require(isinstance(symbol,str) and symbol and symbol in {x["symbol"] for x in db.data_inventory()},
             "Escolha um ativo do inventário local.")


def catalogue(config, db, symbol):
    try:
        _selected(db, symbol)
        with db.consistent_read() as conn:
            server, entries = _history(db, conn, symbol)
        ordered = sorted(entries, key=lambda row:(row["known_at"], row["revision_id"]), reverse=True)
        return dict(server=server, items=ordered[:50], count=len(entries), clock=db.time_context(),
                    template=_body_template(db, symbol, server))
    except (ValueError,KeyError,TypeError) as exc:
        raise StudyError("historico_invalido",str(exc),409) from exc


def save(config, db, body):
    """Primeiro revisão sem DDL. Depois, releitura sob a mesma transação do acréscimo."""
    try:
        _require(isinstance(body,dict) and set(body) in ({"document","symbol"},
                 {"document","symbol","review_id","attested"}), "Envie o JSON e o ativo selecionado.")
        symbol = body["symbol"]
        _selected(db, symbol)
        commit = "review_id" in body
        if commit:
            _require(body["attested"] is True and isinstance(body["review_id"], str),
                     "Confirme a vigência, a origem e os custos depois de conferir o arquivo.")
        doc, values, context, sha = _read(body["document"], symbol, db)
        profile = values["execution_profile"]
        when = max(pd.Timestamp(context[k]) for k in ("known_at","valid_from"))
        with (store.transaction(db) if commit else db.consistent_read()) as conn:
            server, entries = _history(db, conn, symbol)
            _require(server and server == profile["server"], "Confira o servidor de origem da base e do boletim.")
            today = [row for row in entries if row["valid_from"] is not None]
            prior = None
            for row in today:
                if row["source"] == context["source"]:
                    _require(all(row[k] == v for k,v in context.items()),
                             "Documento já registrado com outra vigência.")
                    prior = row["revision_id"]
                elif row["valid_from"] == context["valid_from"] and row["known_at"] == context["known_at"]:
                    raise ValueError("Outra revisão já tem esta vigência e o mesmo instante de conhecimento.")
            review = digest([symbol,server,sha,entries])
            if commit and not prior:
                if review != body["review_id"]:
                    raise StudyError("revisao_alterada","O arquivo ou o histórico mudou. Confira a prévia novamente.",409)
                prior = instruments.record(db,symbol,FACT,values,connection=conn,**context)
            return dict(symbol=symbol, server=server, currency=profile["currency"], bulletin=doc["bulletin"],
                        documented_at=context["known_at"], valid_from=context["valid_from"], valid_to=context["valid_to"],
                        earliest=when.isoformat(), sha256=sha, review_id=review, revision=prior,
                        declared=True, activation_authorized=False, specification=doc["specification"],
                        execution_profile=profile, spread_profile=doc["spread_profile"])
    except StudyError:
        raise
    except ValueError as error:
        raise StudyError("documento_invalido",str(error)) from error
    except (AttributeError,KeyError,TypeError,ArithmeticError,RecursionError) as error:
        raise StudyError("documento_invalido","Confira os números, campos e horários do modelo de vigência.") from error
