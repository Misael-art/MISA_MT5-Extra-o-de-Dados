"""Filtro opcional de admissão e saídas declaradas para o passe nativo de carteira."""
from .. import combo_book
from ..experiments.schema import digest


def _integer(value, low, high, field):
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f"{field}: informe um inteiro entre {low} e {high}.")
    return value


def _fields(value, expected, field, *, optional=False):
    if not isinstance(value, dict) or set(value) - expected or (not optional and set(value) != expected):
        raise ValueError(f"{field}: campos aceitos: {', '.join(sorted(expected))}.")
    return value


def normalize(value):
    if value is None:
        return None
    value = _fields(value, {"family_per_side", "regime", "hours", "session", "max_minutes", "giveback", "pause_days"}, "context_policy",
                    optional=True)
    policy = {}
    if "family_per_side" in value:
        if type(value["family_per_side"]) is not bool:
            raise ValueError("family_per_side: informe true ou false.")
        if value["family_per_side"]:
            policy["family_per_side"] = True
    if "regime" in value:
        field = _fields(value["regime"], {"window", "trend_min_bps", "compression_max_bps"}, "regime")
        policy["regime"] = dict(window=_integer(field["window"], 2, 1024, "regime.window"),
                                trend_min_bps=_integer(field["trend_min_bps"], 1, 10000, "regime.trend_min_bps"),
                                compression_max_bps=_integer(field["compression_max_bps"], 1, 10000,
                                                             "regime.compression_max_bps"))
    if "hours" in value:
        raw = value["hours"]
        if not isinstance(raw, list) or not raw:
            raise ValueError("hours: informe a lista de horas autorizadas no relógio da corretora.")
        hours = [_integer(hour, 0, 23, "hours") for hour in raw]
        if len(set(hours)) != len(hours):
            raise ValueError("hours: horas repetidas.")
        policy["hours"] = sorted(hours)
    if "session" in value:
        session = _fields(value["session"], {"start_minute", "end_minute", "flatten"}, "session")
        start = _integer(session["start_minute"], 0, 1439, "session.start_minute")
        end = _integer(session["end_minute"], 0, 1440, "session.end_minute")
        if start == end or type(session["flatten"]) is not bool:
            raise ValueError("session: início e fim distintos e flatten booleano. Para sessão de 24h use 0 e 1440.")
        policy["session"] = dict(start_minute=start, end_minute=end, flatten=session["flatten"])
    if "max_minutes" in value:
        policy["max_minutes"] = _integer(value["max_minutes"], 1, 525600, "max_minutes")
    if "giveback" in value:
        rule = _fields(value["giveback"], {"trigger_r_bps", "fraction_bps"}, "giveback")
        policy["giveback"] = dict(trigger_r_bps=_integer(rule["trigger_r_bps"], 1, 1000000, "giveback.trigger_r_bps"),
                                  fraction_bps=_integer(rule["fraction_bps"], 1, 10000, "giveback.fraction_bps"))
    if "pause_days" in value:
        policy["pause_days"] = _integer(value["pause_days"], 1, 60, "pause_days")
    return policy or None


def family(strategy):
    return next((index for index, keys in enumerate(combo_book.FAMILIES.values(), 1) if strategy in keys), 0)


def check_routes(policy, routes):
    if policy and "regime" in policy:
        unclassified = sorted({route["strategy"] for route in routes if not family(route["strategy"])})
        if unclassified:
            raise ValueError("Regime: declare uma família para " + ", ".join(unclassified) + ".")


def has_admission(policy):
    return bool(policy and {"family_per_side", "regime", "hours", "session"} & policy.keys())


def has_exit(policy):
    return bool(policy and ("max_minutes" in policy or "giveback" in policy or policy.get("session", {}).get("flatten")))


def native_policy(plan):
    policy = normalize(plan.get("context_policy"))
    if policy is None:
        return "", ""
    check_routes(policy, plan["routes"])
    parts = []
    if has_admission(policy):
        parts.append(_admission(policy, plan["routes"]))
    if has_exit(policy):
        parts.append(_exits(policy, len(plan["routes"])))
    return "".join(parts), f'\n   Print(UltraPrefix,"ULTRA7_CONTEXT|{digest(policy)}");'


def _admission(policy, routes):
    cases = "".join(f"   if(magic=={route['magic']}) return {family(route['strategy'])};\n" for route in routes)
    mask = sum(1 << hour for hour in policy.get("hours", []))
    session = policy.get("session")
    checks = ""
    if mask or session:
        checks += ('''   MqlDateTime wall;
   if(!TimeToStruct((datetime)(ultra_msc/1000),wall)) return "ultra7:relogio";
''')
    if mask:
        checks += f'   if((((uint){mask}) & ((uint)1 << wall.hour))==0) return "ultra7:calendario";\n'
    if policy.get("family_per_side") or policy.get("regime"):
        checks += '   int family=UltraContextFamily(magic);\n'
    if session:
        start, end = session["start_minute"], session["end_minute"]
        off = (f"minute<{start} || minute>={end}" if start < end else f"minute<{start} && minute>={end}")
        checks += f'   int minute=wall.hour*60+wall.min;\n   if({off}) return "ultra7:sessao";\n'
    if regime := policy.get("regime"):
        checks += f'''   const int window={regime["window"]};
   if(n<window) return "ultra7:regime_sem_dados";
   double hi=high[n-window],lo=low[n-window],last=close[n-1],first=close[n-window];
   if(!MathIsValidNumber(last) || !MathIsValidNumber(first) || last==0)
      return "ultra7:regime_sem_dados";
   for(int i=n-window;i<n;i++)
   {{
      if(!MathIsValidNumber(high[i]) || !MathIsValidNumber(low[i]) || high[i]<low[i])
         return "ultra7:regime_sem_dados";
      hi=MathMax(hi,high[i]);lo=MathMin(lo,low[i]);
   }}
   double span=hi-lo;
   int regime=(span==0 || span/MathAbs(last)<={regime["compression_max_bps"]}/10000.0) ? 3 :
              ((MathAbs(last-first)/span>={regime["trend_min_bps"]}/10000.0) ? 1 : 2);
   if(family!=regime) return "ultra7:regime";
'''
    if policy.get("family_per_side"):
        checks += '''   int seat=family*2+(buy ? 0 : 1);
   if(family>0 && UltraContextClaims[seat]==ultra_msc) return "ultra7:familia";
   if(family>0) UltraContextClaims[seat]=ultra_msc;
'''
    return f'''
long UltraContextClaims[8];
int UltraContextFamily(const long magic)
{{
{cases}   return 0;
}}
string UltraContextAdmission(const long magic,const bool buy,const double &high[],
                             const double &low[],const double &close[],const int n)
{{
{checks}   return "";
}}
'''


def _exits(policy, routes):
    checks = ""
    if policy.get("max_minutes"):
        checks += f'   if(ultra_msc-opened>={policy["max_minutes"]}*60000L) return "contexto:tempo";\n'
    session = policy.get("session")
    if session and session["flatten"]:
        start, end = session["start_minute"], session["end_minute"]
        checks += f'''   long day=opened-opened%86400000;
   if({start}>{end} && opened-day>={start}*60000L) day+=86400000;
   if(ultra_msc>=day+{end}*60000L) return "contexto:sessao";
'''
    state = ""
    if rule := policy.get("giveback"):
        state = f'''
long UltraPathPosition[{routes}];
double UltraPathRisk[{routes}],UltraPathPeak[{routes}];

double UltraInitialPriceRisk(const long identifier,const long magic,const int dir)
{{
   if(!HistorySelectByPosition(identifier)) return 0;
   for(int i=0;i<HistoryDealsTotal();i++)
   {{
      ulong deal=HistoryDealGetTicket(i);
      if(deal==0 || HistoryDealGetInteger(deal,DEAL_ENTRY)!=DEAL_ENTRY_IN ||
         HistoryDealGetInteger(deal,DEAL_MAGIC)!=magic) continue;
      double price=HistoryDealGetDouble(deal,DEAL_PRICE),stop=HistoryDealGetDouble(deal,DEAL_SL);
      if(stop==0 || !MathIsValidNumber(price) || !MathIsValidNumber(stop)) return 0;
      return MathMax(0,dir*(price-stop));
   }}
   return 0;
}}
'''
        checks += f'''   long identifier=PositionGetInteger(POSITION_IDENTIFIER);
   if(identifier<=0 || slot<0 || slot>={routes}) return "";
   double entry=PositionGetDouble(POSITION_PRICE_OPEN);
   if(UltraPathPosition[slot]!=identifier)
   {{
      UltraPathPosition[slot]=identifier;
      UltraPathRisk[slot]=UltraInitialPriceRisk(identifier,magic,dir);
      UltraPathPeak[slot]=0;
   }}
   MqlTick tick;
   if(!SymbolInfoTick(_Symbol,tick) || tick.time_msc!=ultra_msc || !MathIsValidNumber(tick.bid) ||
      !MathIsValidNumber(tick.ask) || tick.ask<tick.bid) return "";
   double advanced=dir*((dir>0 ? tick.bid : tick.ask)-entry),risk=UltraPathRisk[slot];
   UltraPathPeak[slot]=MathMax(UltraPathPeak[slot],advanced);
   double peak=UltraPathPeak[slot];
   if(risk>0 && peak>=risk*{rule["trigger_r_bps"]}/10000.0 &&
      advanced<=peak*(10000-{rule["fraction_bps"]})/10000.0) return "contexto:devolucao";
'''
    return state + f'''
string UltraContextExit(const int slot,const ulong ticket,const long magic,const int dir)
{{
   if(!PositionSelectByTicket(ticket) || PositionGetInteger(POSITION_MAGIC)!=magic ||
      PositionGetString(POSITION_SYMBOL)!=_Symbol) return "";
   long opened=PositionGetInteger(POSITION_TIME_MSC);
   if(opened<=0 || ultra_msc<opened) return "";
{checks}   return "";
}}
'''
