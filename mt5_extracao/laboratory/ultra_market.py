"""Fita imutável da base local, no relógio MT5. Não conecta o terminal nem baixa ticks."""
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
from struct import Struct

import numpy as np
from sqlalchemy import inspect, text

from ..analytics import datasets
from ..experiments.schema import digest, encoded

SCHEMA = "mt5x-plus-ticks/1"
FIELDS = ("time_msc", "bid", "ask", "last", "volume", "flags", "volume_real")
CONTRACT = ("digits","point","trade_tick_size","trade_tick_value","trade_contract_size","volume_min",
            "volume_max","volume_step","trade_exemode","filling_mode","trade_calc_mode","trade_stops_level",
            "trade_freeze_level","trade_mode","order_mode","chart_mode")
PROBE_RECORD = Struct("<qdddqId")
PROBE_MARKER = "MT5X_ULTRA_MARKET|"
TICK = np.dtype(list(zip(FIELDS, ("<i8","<f8","<f8","<f8","<i8","<u4","<f8"))))
STORED = np.dtype([(k,"<i8" if k=="flags" else TICK[k]) for k in FIELDS] + [("seq","<i8")])
CHUNK = 16384


def _require(value, message="Fita local alterada ou incompatível com o relógio e a origem da carteira."):
    if not value:
        raise ValueError(message)


def _sha(path):
    h = sha256()
    with Path(path).open("rb") as stream:
        while data := stream.read(1 << 20):
            h.update(data)
    return h.hexdigest()


def _local(conn, db, plan):
    if not inspect(conn).has_table("_dataset_origin") or not plan["basis"]["terms"].get("server"):
        raise ValueError("Falta identificar o servidor e a origem da série para preparar a fita.")
    origin = datasets.identity(db,connection=conn)
    _require(origin["server"] == plan["basis"]["terms"]["server"],
             "A base de ticks precisa do mesmo servidor declarado nos contratos da carteira.")
    table = db.find_table_for_symbol(plan["symbol"],"ticks",connection=conn)
    if not table or not (set(FIELDS)|{"seq"}) <= {c["name"] for c in inspect(conn).get_columns(table)}:
        raise ValueError("Extraia os ticks em Dados para a mesma janela, preservando a ordem dentro do milissegundo.")
    name = conn.dialect.identifier_preparer.quote(table)
    source = f" FROM {name} WHERE time_msc>=:start AND time_msc<:stop"
    params = dict(start=plan["start_msc"], stop=plan["end_msc"])
    count = conn.execute(text("SELECT COUNT(*)"+source),params).scalar_one()
    _require(count > 0, "Não há ticks reais neste recorte. Revise a janela em Dados.")
    return origin, source, params, count


def estimate(db, plan):
    with db.consistent_read() as conn:
        n = _local(conn,db,plan)[3]
    return dict(rows=n, bytes_per_tick=TICK.itemsize, per_tape=n*TICK.itemsize)


def _check_rows(block, previous, seq, tick):
    _require(len(block) > 0 and np.all(block["time_msc"] > 0))
    _require(np.all((block["flags"]>=0) & (block["flags"]<=0xffffffff)))
    for k in ("bid","ask","last","volume","volume_real"):
        _require(np.all(np.isfinite(block[k])) and np.all(block[k]>=0),"Há cotações ou quantidades inválidas na base.")
    _require(np.all(block["ask"]>=block["bid"]) and np.all(block["bid"]>0),
             "Há cotações cruzadas ou sem os dois lados na fita.")
    for k in ("bid","ask"):
        atoms = block[k]/tick
        _require(np.all(np.abs(atoms-np.rint(atoms))<1e-6),"Preço da fita fora do passo do contrato.")
    intervals = np.diff(block["time_msc"],prepend=previous)
    increments = np.diff(block["seq"],prepend=seq)
    _require(np.all(intervals>=0) and np.all(np.where(intervals==0,increments==1,block["seq"]==0)),
             "Sequência de ticks fora de ordem ou com salto no mesmo milissegundo.")
    return int(np.sum(intervals==0))


def capture(db,plan,current,destination,*,check,progress,chunk=CHUNK):
    """Cópia binária com memória limitada. Os sete campos têm o mesmo layout escrito por OnTick."""
    root = Path(destination)
    root.mkdir(mode=0o700,parents=True,exist_ok=False)
    first, last, seq, simultaneous, total = None, -1, -1, 0, 0
    h = sha256()
    tick = current["contract"]["current"]["trade_tick_size"]
    _require(type(tick) in (float,int) and np.isfinite(tick) and tick>0)
    _require(TICK.itemsize == PROBE_RECORD.size == 52)
    with db.consistent_read() as conn, (root/"ticks.bin").open("xb") as stream:
        origin, source, params, count = _local(conn,db,plan)
        check(path=root,reserve_bytes=count*(2*TICK.itemsize+int(plan.get("purpose")=="diagnostic_only")))
        result = conn.execution_options(stream_results=True).execute(
            text("SELECT "+",".join(FIELDS)+",seq"+source+" ORDER BY time_msc,seq"),params)
        while rows := result.fetchmany(chunk):
            check()
            try:
                block = np.fromiter(map(tuple,rows), dtype=STORED, count=len(rows))
            except (TypeError,ValueError,OverflowError) as error:
                raise ValueError("Tick sem todos os campos ou fora da precisão admitida.") from error
            simultaneous += _check_rows(block,last,seq,tick)
            if first is None:
                first = int(block["time_msc"][0])
            last,seq = int(block["time_msc"][-1]),int(block["seq"][-1])
            total += len(block)
            bounded = np.empty(len(block),dtype=TICK)
            for field in FIELDS:
                bounded[field] = block[field]
            tape = bounded.tobytes()
            h.update(tape)
            _require(stream.write(tape)==len(tape))
            if total==count or total%(chunk*32)==0:
                progress(f"Conferindo ticks da base · {total} de {count}")
        _require(total==count and stream.tell()==total*TICK.itemsize)
    payload = dict(schema=SCHEMA,plan=plan["plan_sha256"],symbol=plan["symbol"],origin=origin,
                   source=current["source"],account=current["account"],contract=current["contract"],
                   time=dict(start_msc=plan["start_msc"], end_msc=plan["end_msc"],basis="mt5_raw_clock"),
                   coverage=dict(rows=total,first_msc=first,last_msc=last,same_ms=simultaneous,executable=True),
                   bytes=total*TICK.itemsize,tick_sha256=h.hexdigest())
    if plan.get("purpose")=="diagnostic_only":
        from . import ultra_tick_flags
        payload["flag_map"]=ultra_tick_flags.capture(root,TICK,check)
    payload["manifest_hash"] = digest(payload)
    with (root/"manifest.json").open("x",encoding="utf-8") as stream:
        stream.write(encoded(payload))
    return payload


def verify(source,*,ident=None,check=lambda:None):
    root = Path(source)
    doc = json.loads((root/"manifest.json").read_text(encoding="utf-8"))
    key = doc["manifest_hash"]
    _require(doc.get("schema")==SCHEMA and (not ident or key==ident)
             and digest({k:v for k,v in doc.items() if k!="manifest_hash"})==key)
    if "flag_map" in doc:
        from . import ultra_tick_flags
        flags = root/"flags400.bin"
        mask = doc["flag_map"]
        _require(flags.is_file() and not flags.is_symlink() and
                 flags.stat().st_size==doc["coverage"]["rows"] and
                 mask==dict(schema=ultra_tick_flags.SCHEMA,bit=ultra_tick_flags.BIT,sha256=_sha(flags)))
    expected = doc["coverage"]["rows"]*TICK.itemsize
    tape = root/"ticks.bin"
    _require(tape.is_file() and not tape.is_symlink() and tape.stat().st_size==doc["bytes"]==expected)
    h = sha256()
    with tape.open("rb") as f:
        while block := f.read(CHUNK*TICK.itemsize):
            check()
            h.update(block)
    _require(h.hexdigest()==doc["tick_sha256"])
    return doc


def _represent(row):
    return {k:row[k].item() for k in FIELDS} if row is not None else None


def compare_probe(source, tape, *, binding, agent_journal, manifest_hash, check=lambda:None, history=False):
    """Compara ordinal, horário, preços, volumes e todas as flags. Igualdade da cotação não aprova o passe."""
    source,tape = Path(source),Path(tape)
    manifest = verify(source,ident=manifest_hash,check=check)
    marker = "MT5X_ULTRA_HISTORY|" if history else PROBE_MARKER
    markers = [line.partition(marker)[2].split("|")
               for line in agent_journal.splitlines() if marker in line]
    _require(len(markers)==2 and len(markers[0])==6 and len(markers[1])==5
             and markers[0][:4] == ["BEGIN",manifest_hash,binding,manifest["symbol"]]
             and markers[1][:2] == ["END",binding],
             "O diário não identifica uma única execução da tentativa e da fita de origem.")
    _,_,_,_,build,mode = markers[0]
    _,_,declared,ended,failed = markers[1]
    expected = manifest["coverage"]["rows"]
    n, remainder = divmod(tape.stat().st_size,TICK.itemsize)
    _require(not remainder,"Gravação do Tester interrompida no meio de um tick.")
    differences,flags = Counter(),Counter()
    first,h,reference = None,sha256(),sha256()
    projected,restored = sha256(),sha256()
    # Hipótese restrita ao diagnóstico de flags do EURUSD. Nunca altera os bytes do teste.
    profile = (manifest["symbol"]=="EURUSD" and manifest["source"]["mode"]=="demo" and
               build=="6410" and mode=="2" and n==expected)
    # No build observado o histórico relido conservou o prefixo e perdeu o bit
    # apenas nos 131.072 últimos eventos. A hipótese é fixa, jamais ajustada pela saída.
    start_projection = max(0, expected-131072) if history else 0
    with (source/"ticks.bin").open("rb") as left,tape.open("rb") as right:
        for offset in range(0,max(n,expected),CHUNK):
            check()
            a,b = left.read(CHUNK*TICK.itemsize),right.read(CHUNK*TICK.itemsize)
            h.update(b)
            reference.update(a)
            if profile:
                event = np.frombuffer(b,dtype=TICK).copy()
                quote = np.frombuffer(a,dtype=TICK).copy()
                start = max(0,start_projection-offset)
                event["flags"][start:] |= quote["flags"][start:] & 0x400
                quote["flags"][start:] &= 0xfffffbff
                projected.update(quote.tobytes())
                restored.update(event.tobytes())
            if a==b:
                continue
            want,got = np.frombuffer(a,dtype=TICK),np.frombuffer(b,dtype=TICK)
            m = min(len(want),len(got))
            if len(want)!=len(got):
                differences["tick"] += abs(len(want)-len(got))
            position,field = m,"tick"
            for k in FIELDS:
                x,y = want[k][:m],got[k][:m]
                off = x!=y
                if np.issubdtype(y.dtype,np.floating):
                    _require(np.all(np.isfinite(y)),"Valor não finito na fita do agente do Tester.")
                    off |= x.view("<u8") != y.view("<u8")
                if off.any():
                    differences[k] += int(off.sum())
                    i = int(off.argmax())
                    if i<position:
                        position,field = i,k
                    if k=="flags":
                        values,counts = np.unique(x[off]^y[off],return_counts=True)
                        flags.update({hex(int(v)):int(total) for v,total in zip(values,counts)})
            if first is None:
                first = dict(ordinal=offset+position,field=field,
                             expected=_represent(want[position] if position<len(want) else None),
                             observed=_represent(got[position] if position<len(got) else None))
        _require(not left.read(1) and not right.read(1) and reference.hexdigest()==manifest["tick_sha256"])
    complete = n==expected==int(declared) and ended=="1" and failed=="0" and n>0
    status = "incomplete" if not complete else ("diverged" if first else "tick_stream_matches")
    report = dict(status=status,manifest_hash=manifest_hash,binding=binding,tape_sha256=h.hexdigest(),
                terminal_build=int(build),account_margin_mode=int(mode),first_divergence=first,expected_ticks=expected,
                observed_ticks=n,matching_prefix=first["ordinal"] if first else expected,passed_end=ended=="1",
                mismatch_counts=dict(differences),changed_flag_bits=dict(flags),
                quotes_exact=bool(complete and not set(differences).difference({"flags"})))
    if (profile and complete and status=="diverged" and set(differences)=={"flags"} and
            set(flags)=={"0x400"} and projected.digest()==h.digest() and restored.digest()==reference.digest()):
        report["projection"] = dict(schema="eurusd_demo_6410_flag400_v1", removed=flags["0x400"],
                                    from_ordinal=start_projection,
                                    event_sha256=projected.hexdigest(), reconstructed_sha256=restored.hexdigest(),
                                    raw_identical=False, economic_approval=False, activation_authorized=False)
    if "flag_map" in manifest:
        from . import ultra_tick_flags
        proof=ultra_tick_flags.recover(source,tape,manifest,report,TICK,check)
        if proof:
            report["reconstruction"]=proof
    return report


def diagnose_history(events, history):
    """Distingue divergência na leitura do histórico de uma diferença só na entrega OnTick."""
    _require(all(events[k]==history[k] for k in
                 ("binding","terminal_build","account_margin_mode","manifest_hash","expected_ticks")))
    if history["status"]=="incomplete" or events["status"]=="incomplete":
        result = "incomplete"
    elif history["status"]=="tick_stream_matches":
        result = "exact" if events["status"]=="tick_stream_matches" else "event_difference"
    elif history["tape_sha256"]==events["tape_sha256"]:
        result = "tester_history_difference"
    else:
        result = "multiple_differences"
    # Não substituir nenhum dos estados brutos nem conceder promoção por esta conferência.
    coverage = all(probe["quotes_exact"] and (probe["status"]=="tick_stream_matches" or
                   probe.get("projection") or probe.get("reconstruction")) for probe in (events,history))
    extra={}
    if events.get("reconstruction") or history.get("reconstruction"):
        def canonical(probe):
            if probe["status"]=="tick_stream_matches":
                return probe["tape_sha256"]
            return probe.get("reconstruction",{}).get("reconstructed_sha256")
        a,b=canonical(events),canonical(history)
        extra=dict(canonical_match=bool(a and a==b),raw_match=False,
                   event_reconstruction=events.get("reconstruction"),
                   history_reconstruction=history.get("reconstruction"))
    return dict(**extra,status=result, history=history["status"], history_sha256=history["tape_sha256"],
                quotes_and_other_flags_exact=coverage,
                event_projection=events.get("projection"), history_projection=history.get("projection"))
