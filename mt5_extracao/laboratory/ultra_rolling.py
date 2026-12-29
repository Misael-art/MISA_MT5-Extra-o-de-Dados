"""Compara decisões às mesmas 1.500 barras fechadas do Expert em cada abertura."""
from collections import Counter
from decimal import Decimal
import math

import numpy as np
import pandas as pd

from ..composition import BaseAdapter
from ..experiments.schema import digest
from . import ultra_catalog, ultra_demo_costs, ultra_market_portfolio_audit as audit
from .ultra_diagnostic import PURPOSE, PERIODS
from .ultra_market_decisions import Decisions, point_levels
from ..strategies.backtester import SymbolSpec
from .ultra_group_decisions import pooled

COLUMNS = ("open","high","low","close","tick_volume","real_volume","spread")
LOOKBACK = 1500


def _frame(rates,start,end,seconds=300):
    bars = pd.DataFrame(rates).loc[:,["time",*COLUMNS]].reset_index(drop=True)
    epochs = bars.time.to_numpy()
    if (epochs.dtype.kind not in "iu" or not np.isfinite(bars.to_numpy()).all()
            or np.any(epochs % seconds) or np.any(epochs[1:]<=epochs[:-1]) or epochs.size==0
            or epochs[-1]>=end or epochs[-1]<start):
        raise ValueError("Forneça barras do período ordenadas no relógio do servidor até o fim do dia.")
    first = int(epochs.searchsorted(start))
    if first < LOOKBACK:
        raise ValueError("Faltam 1.500 barras anteriores para o aquecimento independente.")
    bars["time"] = pd.to_datetime(epochs,unit="s")
    return bars, [int(t) for t in epochs], first


class Rolling(Decisions):
    def __init__(self,plan,rates,check):
        if plan.get("purpose")!=PURPOSE or "study" in plan or plan["timeframe"] not in PERIODS:
            raise ValueError("A leitura móvel exige um diagnóstico M5, M15 ou H1.")
        self.check = check
        terms = plan["basis"]["terms"]
        self.spec = SymbolSpec(symbol=plan["symbol"],point=terms["point"],tick_size=terms["tick_size"],known=True)
        bars,epochs,first = _frame(rates,plan["start_msc"]//1000,plan["end_msc"]//1000,PERIODS[plan["timeframe"]])
        self.all_times = epochs
        self.history = bars
        self.offset = first-1
        self.routes = {str(row["magic"]):row for row in plan["routes"]}
        self.adapters = {}
        self.custom = {}
        self.virtual = {}
        self.mismatches = Counter()
        self.checked = Counter()
        times = epochs[self.offset:]
        values = bars.loc[self.offset:,list(COLUMNS)].to_numpy()
        rules,keys,groups = {},{},{}
        for magic,route in self.routes.items():
            adapter = self.adapters[magic] = BaseAdapter(ultra_catalog.composition(route))
            if operations := route.get("gradient_preset",{}).get("operational"):
                from ..composition import base_composition, gradient_native
                from ..presets import ultra_gradient
                ultra_gradient.check(route)
                data = base_composition(route["strategy"],symbol=route["symbol"],timeframe=route["timeframe"],
                                        params=route["parameters"],gradient=route["gradient"],
                                        risk_fraction=route["gradient_preset"]["risk_bp"]/10000).to_dict()
                data.update({key:operations[key] for key in gradient_native.SLOTS})
                self.custom[magic] = BaseAdapter(data)
            r = adapter.rules()
            rules[magic] = (r.target_r or 0,r.partial_r or 0,r.partial_fraction if r.partial_r else None,
                            int(r.breakeven_after_partial) if r.partial_r else None,
                            r.trailing_atr or 0,r.max_bars or 0,int(r.eod_exit))
            keys[magic] = (np.zeros(len(times),dtype=np.uint8),{})
            if "pool" in route:
                groups[magic] = ([None]*len(times),[row[1] for row in route["pool"]["members"]])
        super().__init__(times,values,keys,rules,plan["basis"]["terms"]["tick_size"],list(self.routes),groups=groups)

    def _rate(self,row):
        stamp = int(row[0])
        i = self.rate_count
        first = self.offset+1-LOOKBACK
        if (i+first>=len(self.all_times) or self.all_times[first+i]!=stamp or
                not np.allclose(self.history.iloc[first+i][list(COLUMNS)].to_numpy(dtype=float),
                                np.array(row[1:],dtype=float),rtol=0,atol=self.tick*1e-6)):
            self._fault("warmup_rate",at=stamp)
        super()._rate(row)

    def consume(self,kind,row):
        if kind=="GRIDINTENT":
            m,msc,_,_,event,side,*_ = row
            key = m,msc,int(side=="-1")
            if m not in self.custom or side not in ("1","-1"):
                self._fault("unknown_intent",owner=m)
            elif event=="arm":
                if key not in self.pending or m in self.virtual:
                    self._fault("unplanned_intent",owner=m,msc=msc)
                self.pending.discard(key)
                self.virtual[m]=(side,"armed")
            else:
                stage = self.virtual.get(m)
                mode = self.routes[m]["gradient_preset"]["operational"]["entry"]["mode"]
                prior = "returned" if mode=="stop_limit" and event=="touch" else "armed"
                if event=="trigger" and mode=="stop_limit" and stage==(side,"armed"):
                    self.virtual[m]=(side,"triggered")
                elif event=="return" and stage==(side,"triggered"):
                    self.virtual[m]=(side,"returned")
                elif event=="expiry" and stage in ((side,"armed"),(side,"returned")):
                    del self.virtual[m]
                    self.ignored["Expiração"]+=1
                elif event=="touch" and stage==(side,prior):
                    del self.virtual[m]
                    self.pending.add(key)
                else:
                    self._fault("intent_phase",owner=m,msc=msc)
            return True
        return super().consume(kind,row)

    def _decision(self,row):
        magic = row[0]
        i = self.index.get(int(row[3]))
        if i is None or not self.raw or magic not in self.routes:
            raise ValueError("Decisão fora da cobertura da série ou sem proposta bruta.")
        start = self.offset+i+1-LOOKBACK
        if int(self.raw[3])!=self.all_times[start] or int(self.raw[5])!=LOOKBACK:
            self._fault("rolling_window",owner=magic,bar=row[2])
        self.check()
        bars = self.history.iloc[start:start+LOOKBACK].reset_index(drop=True)
        adapter = self.custom.get(magic,self.adapters[magic])
        signals = point_levels(adapter.signals(bars),bars,adapter.rules(),self.spec)
        route = self.routes[magic]
        if magic in self.groups:
            self.groups[magic][0][i] = pooled(route["pool"],route["parameters"],bars,signals,check=self.check)[-1]
        s = signals.iloc[-1]
        flags,levels = self.keys[magic]
        flags[i] = sum(int(s[key])<<k for k,key in enumerate(("entry_long","entry_short","exit_long","exit_short")))
        for pos,side in enumerate(("long","short")):
            if flags[i] & (1<<pos):
                value = s["target_"+side]
                stop = float(s["stop_"+side])
                if magic in self.custom:
                    operations = route["gradient_preset"]["operational"]
                    protection = operations["protection"]["params"]
                    # Níveis calculados no fill são comprovados em gradient_native_audit.
                    if protection.get("stop_points") or protection.get("stop_atr"):
                        stop = 0.
                    if operations["profit_exit"]["mode"]!="strategy_default" or route["gradient"]["target_milli_r"]:
                        value = 0.
                levels[i,pos] = stop, float(value) if math.isfinite(value) else 0.
        before = sum(self.reasons.values())
        super()._decision(row)
        self.checked[magic]+=1
        if sum(self.reasons.values())>before:
            self.mismatches[magic]+=1


def _attribution(plan,deals,totals):
    """Decomposição a volume fixo. Exige posição fechada pelo mesmo responsável."""
    grouped = {str(r["magic"]):[] for r in plan["routes"]}
    active = {}
    for row in sorted(deals,key=lambda r:(r["msc"],r["ticket"])):
        key = str(row["owner"])
        pos = row["position"]
        if key not in grouped or not pos:
            raise ValueError("Execução sem participante da carteira.")
        if row["entry"]=="DEAL_ENTRY_IN" and pos not in active:
            active[pos] = (key,row["steps"])
        elif row["entry"]=="DEAL_ENTRY_OUT" and pos in active and active[pos][0]==key:
            left = active[pos][1]-row["steps"]
            if left<0:
                raise ValueError("Volume fechado superior à posição.")
            if left:
                active[pos] = (key,left)
            else:
                del active[pos]
        else:
            raise ValueError("Ciclo da posição ou responsável divergente.")
        grouped[key].append(row)
    if active:
        raise ValueError("Posição sem encerramento.")
    values = {}
    for key,rows in grouped.items():
        net = sum(sum(r[k] for k in ("profit","swap","commission","fee")) for r in rows)
        result = ultra_demo_costs.scenario(plan,rows,plan["deposit_cents"]+net)
        values[key] = {k:v for k,v in result.items() if k.endswith("_cents")}
    if any(sum(r[k] for r in values.values())!=total for k,total in totals.items() if k.endswith("_cents")):
        raise ValueError("A atribuição por estratégia não fecha com o relatório.")
    return values


def evaluate(receipt,rates,journal,check):
    """Sinais, níveis, prioridades e regras. Não certifica o lucro nem a execução das saídas."""
    if receipt["status"]!=PURPOSE or receipt["journals"]!=journal.hashes:
        raise ValueError("Diário diferente do diagnóstico.")
    plan = receipt["preset"]["policy"]
    ref = Rolling(plan,rates,check)
    rows = audit._records(journal,ref,[],check)
    if not journal.unchanged() or [r[0] for r in rows["RULES"]]!=ref.order:
        raise ValueError("Diário alterado ou regras fora de ordem.")
    result = ref.finish()
    deals = list(audit._deals(rows["DEAL"],Decimal(str(ref.tick)),Decimal(str(plan["basis"]["terms"]["volume_step"]))))
    counts = Counter(str(r["owner"]) for r in deals)
    costs = _attribution(plan,deals,receipt["comparison"]["costs"])
    result.update(by_strategy=[dict(strategy=route["strategy"],rules=list(ref.rules[m]),bars=ref.checked[m],
                                    **(dict(magic=int(m),method=route["gradient"]["mode"],
                                            revision=route["gradient_preset"]["signature"]) if "gradient" in route else {}),
                                    mismatched_bars=ref.mismatches[m],signals=ref.signals[m],deals=counts[m],costs=costs[m])
                               for m,route in ref.routes.items()],
                  receipt=digest(receipt),history=digest(ref.history.to_csv(index=False)),
                  economic_approval=False,activation_authorized=False)
    return dict(result,signature=digest(result))
