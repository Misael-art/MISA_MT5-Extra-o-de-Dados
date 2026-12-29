"""Estratégias com assinaturas conferidas. Tradução dos quatro módulos para o passe isolado do Tester."""
from decimal import Decimal
from pathlib import Path

from ..composition import gradient_native
from ..composition.partials import stages

TEMPLATE = Path(__file__).with_name("templates") / "UltraGradientRules.mqh.tmpl"

# Nenhum texto da composição é interpolado no Expert. Só nomes locais fixos e valores numéricos.
_FIELDS = {
    "entry": ("distance_points", "return_points"),
    "profit_exit": ("target_points", "target_r", "atr_multiplier", "minimum_r", "maximum_r", "minutes"),
    "protection": ("stop_points", "stop_atr", "trailing_mode", "trailing_points", "trailing_atr",
                   "trailing_trigger_r", "breakeven_trigger_r", "trigger_points", "distance_points",
                   "step_points", "offset_points", "atr_multiplier", "period"),
}
_PREFIX = {"entry":"e", "profit_exit":"x", "protection":"p"}


def _number(value, scale=1):
    n = Decimal(str(value)) * scale
    if not n.is_finite() or n < 0 or n > 10**14 or (scale != 1 and n != int(n)):
        raise ValueError("Parâmetro fora do domínio numérico do diagnóstico.")
    return str(int(n)) if n == int(n) else format(n,"f")


def configure(index, rules):
    """O exportador valida a assinatura e reconstitui o BaseAdapter antes desta etapa."""
    if type(index) is not int or not 0<=index<32 or rules.get("schema")!=gradient_native.CONTRACT:
        raise ValueError("Contrato ou participante operacional inválido.")
    p = f"uop[{index}]"
    protect = rules["protection"]["params"]
    values = {f"{prefix}_mode":gradient_native.SLOTS[key].index(rules[key]["mode"])
              for key,prefix in _PREFIX.items()}
    for key, fields in _FIELDS.items():
        params = rules[key]["params"]
        for name in fields:
            if name in params:
                field = _PREFIX[key]+"_"+name
                if name in ("trailing_trigger_r","breakeven_trigger_r"):
                    # Quantizar uma só vez por preset. O Expert compara o avanço em ticks inteiros.
                    values[field+"_units"] = int(_number(params[name], 10**8))
                else:
                    values[field] = params[name]
    values["opposite"] = int(bool(protect.get("exit_on_opposite")))
    partial = rules["partial_exit_plan"]
    agenda = stages(partial)
    values["be"] = int(bool(partial["params"].get("breakeven_after_confirmation")))
    values["stages"] = len(agenda)
    lines = [f"   {p}.{k}={_number(v)};" for k,v in values.items()]
    for j, step in enumerate(agenda):
        lines.append(f"   {p}.triggers[{j}]={_number(step['trigger_r'],10**6)};")
        lines.append(f"   {p}.lots[{j}]={step['mode']}; {p}.bases[{j}]={step['base']};")
        scale = 10**8 if step["mode"] else 10**6
        lines.append(f"   {p}.quantities[{j}]={_number(step['quantity'],scale)};")
    if rules["profit_exit"]["mode"]!="strategy_default":
        lines.append(f"   ug[{index}].target_r=0;")
    if partial["mode"]!="strategy_default":
        lines.append(f"   U{index}_g_rules.partial_r=0;")
    if rules["protection"]["mode"]=="managed_v1":
        lines.append(f"   U{index}_g_rules.eod_exit=false;")
    if rules["profit_exit"]["mode"]=="session_exit":
        lines.append(f"   U{index}_g_rules.eod_exit=true;")
    lines.append(f"   if(!UOPContract({p}))return INIT_PARAMETERS_INCORRECT;")
    return "\n".join(lines)


def adapt_host(source, replace):
    # Reposição pode preencher 0,1,3,2 ou 0,1,2,4,3. Conservar a ordem efetiva
    # de execução inclusive quando vários fills carregam o mesmo horário.
    source = replace(source,"   int side,filled;","   int side,filled,fill_order[9];")
    source = replace(source,"   s.filled++;","   s.fill_order[s.filled]=i;\n   s.filled++;")
    source = replace(source,"if(s.mode==UG_VECTOR)s.target=avg+s.side*s.offset;",
                     "if(s.mode==UG_VECTOR && s.offset>0)s.target=avg+s.side*s.offset;")
    source = replace(source,"$includes",TEMPLATE.read_text(encoding="utf-8")+"\n$includes")
    return replace(source,"$ticks","$ticks\n   uop_bid=tick.bid;uop_ask=tick.ask;")


def adapt_engine(source, index, replace):
    """Mantém Buy/Sell, dimensionamento, reserva e confirmação no fluxo original do executor."""
    p, grid = f"uop[{index}]", f"ug[{index}]"
    old = "   double sl_dist = buy ? price - stop : stop - price;"
    source = replace(source,old,f"""   if(reason=="")UOPLevels({p},price,g_bars.atr[g_bars.n-1],stop,target,reason);
{old}""")
    source = replace(source,"else if(g_rules.target_r > 0)",
                     f"else if({p}.x_mode==0 && g_rules.target_r > 0)")
    old = "   double close = g_bars.close[last];"
    source = replace(source,old,old+f"""
   if({p}.x_mode==6 || {p}.opposite>0)
   {{
      if(s.entry_short)s.exit_long=true;
      if(s.entry_long)s.exit_short=true;
   }}
   // A validação do stop do sinal continua para os métodos que dependem dele.
   if({p}.p_stop_points>0 || {p}.p_stop_atr>0)
   {{
      // Zero identifica nível dependente do fill. UOPLevels precisa calculá-lo antes de CalcLot.
      s.stop_long=0;s.stop_short=0;
   }}
   if({p}.x_mode>0 || {grid}.target_r>0){{s.target_long=0;s.target_short=0;}}""")
    for token in ("s.entry_long && (s.stop_long", "s.entry_short && (s.stop_short",
                  "s.stop_long <= 0 || s.stop_long >= close", "s.stop_short <= 0 || s.stop_short <= close"):
        if "entry_" in token:
            source = replace(source,"if("+token, f"if({p}.p_stop_points==0 && {p}.p_stop_atr==0 && "+token)
        else:
            source = replace(source,"if("+token+")", f"if({p}.p_stop_points==0 && {p}.p_stop_atr==0 && ("+token+"))")
    old = "      if(g_rules.trailing_atr > 0 && g_bars.atr[last] > 0)"
    source = replace(source,old,f"""      if({p}.p_mode>0)
         UOPProtect({p},{grid},g_exec,g_bars.low,g_bars.high,g_bars.atr[last],last);
      else if(g_rules.trailing_atr > 0 && g_bars.atr[last] > 0)""")
    source = replace(source,"if(guard > 0 && PositionSelectByTicket(ticket))",
                     f"if({p}.p_mode==0 && guard > 0 && PositionSelectByTicket(ticket))")
    source = replace(source,"   bool sent = TryEnter(want > 0 ? ORDER_TYPE_BUY : ORDER_TYPE_SELL, s);",
                     f"""   bool sent = UOPArm({p},{grid},want,close,want>0?s.stop_long:s.stop_short,
                      want>0?s.target_long:s.target_short);
   if(!sent)StrategyIgnored(want,"Grade","Já há intenção, fechamento nesta barra ou fim da fita");""")
    source = replace(source,"      StrategyOnBar(bar);",
                     f"      UOPNext({p},{grid});\n      StrategyOnBar(bar);")
    old = "   if(TimeCurrent() != g_shown)"
    return replace(source,old,f"""   if({p}.phase>0 && UOPReady({p},{grid}))
   {{
      HDKSignal pending;
      ZeroMemory(pending);
      pending.stop_long={p}.sl;pending.stop_short={p}.sl;
      pending.target_long={p}.tp;pending.target_short={p}.tp;
      bool sent=TryEnter({p}.side>0 ? ORDER_TYPE_BUY : ORDER_TYPE_SELL,pending);
      if(sent){{{p}.started=ultra_msc;{p}.first_bar=ultra_bars;{p}.stage=0;}}
   }}
{old}""")
