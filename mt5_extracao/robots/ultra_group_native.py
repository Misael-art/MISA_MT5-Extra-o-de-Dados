"""Especializa apenas o bloco de entrada de dois perfis atestados do motor compartilhado.

Os quatro tamanhos de prefixo por barra identificam todas as condições satisfeitas em ordem
monótona. O menor ordinal é escolhido na ordem de registro, sem ler o P&L das revisões.
"""
from decimal import Decimal
from itertools import accumulate
from textwrap import indent, dedent

from ..composition.ultra_groups import RULE, validate

_BLOCK = {
    "bb_rsi": """   double upper = mid[i] + InpBbDeviation * dev[i];
   double lower = mid[i] - InpBbDeviation * dev[i];
   bool lateral  = adx[i] < InpAdxMax;
   s.entry_long  = lateral && b.low[i] <= lower && rsi[i] < InpRsiLow;
   s.entry_short = lateral && b.high[i] >= upper && rsi[i] > 100.0 - InpRsiLow;
""",
    "squeeze": """   bool recent = false;
   for(int k = MathMax(0, i - InpLookback); k < i && !recent; k++)
      recent = (mid[k] + InpBbDeviation * dev[k] < kc_mid[k] + InpKeltnerMult * kc_atr[k]) &&
               (mid[k] - InpBbDeviation * dev[k] > kc_mid[k] - InpKeltnerMult * kc_atr[k]);

   double momentum = b.close[i] - mid[i], before = b.close[i - 1] - mid[i - 1];
   s.entry_long  = recent && b.close[i] > mid[i] + InpBbDeviation * dev[i] && momentum > 0;
   s.entry_short = recent && b.close[i] < mid[i] - InpBbDeviation * dev[i] && momentum < 0;
""",
}
_MOMENTUM = "   double momentum = b.close[i] - mid[i], before = b.close[i - 1] - mid[i - 1];\n"


def _literal(number):
    if type(number) is int:
        return str(number)
    if type(number) is not float:
        raise ValueError("Limiar de entrada sem tipo numérico.")
    return format(Decimal(str(number)), "f")


def _array(kind, name, values):
    values = [_literal(v) for v in values]
    lines = [",".join(values[i:i+12]) for i in range(0, len(values), 12)]
    return f"      static const {kind} {name}[{len(values)}]={{\n         " + ",\n         ".join(lines) + "};"


def _axis(pool, k, template):
    axis = pool["axes"][k]
    size = len(axis)
    if not size:
        return ""
    y_type = "int" if pool["strategy"] == "squeeze" else "double"
    ranks = list(accumulate([len(pool["members"])] + [ordinal for ordinal, _ in axis], min))
    parameters = [_literal(value) for value in pool["constants"]]
    parameters[k] = "ultra_threshold[probe]"
    levels = _array(y_type if k else "double", "ultra_threshold", [value for _,value in axis])
    first = _array("int", "ultra_first", ranks)
    return f"""   {{
{levels}
{first}
      for(int side=0; side<2; side++)
      {{
         int left=0, right={size};
         while(left<right)
         {{
            int probe=left+(right-left)/2;
            const double axis_x={parameters[0]};
            const {y_type} axis_y={parameters[1]};
{indent(dedent(template).strip(), "            ")}
            if(side==0 ? long_hit : short_hit) left=probe+1;
            else right=probe;
         }}
         hits[{k*2}+side]=left;
         if(ultra_first[left]<winner) winner=ultra_first[left];
      }}
   }}
"""


def specialize(source, route):
    pool, key = route["pool"], route["strategy"]
    validate(route)
    if pool["rule"] != RULE or source.count(_BLOCK[key]) != 1:
        raise ValueError("A estratégia mudou no trecho das condições. Requalifique o perfil.")
    fragment = _BLOCK[key].replace("s.entry_long", "bool long_hit").replace("s.entry_short", "bool short_hit")
    fixed = ""
    if key == "squeeze":
        fixed = _MOMENTUM
        fragment = fragment.replace(fixed, "").replace("InpKeltnerMult","axis_x").replace("InpLookback","axis_y")
    else:
        fragment = fragment.replace("InpBbDeviation","axis_x").replace("InpRsiLow","axis_y")
    n = len(pool["members"])
    selection = (fixed + f"   int hits[4]={{0,0,0,0}}, winner={n};\n" +
                 _axis(pool, 0, fragment) + _axis(pool, 1, fragment) +
                 f"""   if(winner=={n}) winner=-1;
   s.entry_long=(hits[0]+hits[2])>0;
   s.entry_short=(hits[1]+hits[3])>0;
   PrintFormat("%sPOOL|%I64d|%I64d|%d|%d|%d|%d|%d",UltraPrefix,InpMagicNumber,(long)b.time[i],
               hits[0],hits[1],hits[2],hits[3],winner);
""")
    return source.replace(_BLOCK[key], selection)
