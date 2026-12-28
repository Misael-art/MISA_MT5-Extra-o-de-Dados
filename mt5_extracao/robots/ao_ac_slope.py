"""Especialização do Expert do SDK para o estudo de inclinações no Strategy Tester."""
import json
import re

from mt5_extracao.strategies.ao_ac_slope import AoAcSlope, WAIT

from . import generate, scaffold


def create(name, folder, robots=(), config=None):
    code = scaffold.render("AoAcSlope.mqh.tmpl", WAIT=WAIT)
    files = scaffold.create(name, folder, robots, config)
    expert, manifest, readme, preset = files
    source = expert.read_text(encoding="utf-8")
    sections = {
        "PARAMETROS": """input group "5. AO/AC · Somente Strategy Tester"
input int InpEntryMode = 0; // 0 AO x zero, 1 AO x AC, 2 AC x zero (inclinações)
input bool InpResearchOrders = false; // Simular operações no Tester""",
        "PREINIT": """   if(!MQLInfoInteger(MQL_TESTER)) return INIT_FAILED;
   if(InpEntryMode<0 || InpEntryMode>2 || InpAtrPeriod!=14 || InpStopAtrMult<=0 ||
      InpTakeProfitR!=0 || InpRiskPct<=0 || InpDailyLossPct<=0 || InpWeeklyLossPct<=0 ||
      InpMaxDrawdownPct<=0) return INIT_PARAMETERS_INCORRECT;""",
        "GLOBAIS": code,
        "INIT": "   g_last_bar=iTime(_Symbol, PERIOD_CURRENT, 0);\n   return g_last_bar>0;",
        "SINAL": "   return ClosedSlopeSignal();",
        "ATR_INIT": "   // Wilder calculado na sequência de barras observadas pelo Expert.",
        "ATR_READ": "   double atr[1];\n   atr[0]=g_wilder;",
        "BARRA": "   ManageSlopeBar();",
    }
    for section, body in sections.items():
        source = scaffold.set_section(source, section, body)
    settings = preset.read_text(encoding="utf-8")
    for key, value in (("InpStopAtrMult", AoAcSlope.default_params["stop_atr"]), ("InpTakeProfitR", 0)):
        source = generate._set_default(source, key, str(value))
        settings = re.sub(rf"^{key}=.*$", f"{key}={value}", settings, flags=re.M)
    settings += "InpEntryMode=0\nInpResearchOrders=false\n"
    data = json.loads(manifest.read_text(encoding="utf-8"))
    data.update(description="AO/AC · Inclinações. Somente Strategy Tester, simulação desligada por padrão.",
                regime=AoAcSlope.info.regime, timeframes=list(AoAcSlope.info.timeframes), tunable=["InpStopAtrMult"])
    manifest.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    preset.write_text(settings, encoding="utf-8")
    readme.write_text(f"""# {name} · AO/AC · Inclinações

Expert de pesquisa exclusivo do Strategy Tester. O preset conservador registra sinais no diário.
Para simular negócios no Tester, use InpResearchOrders=true. A execução fora dele é bloqueada.
Compile pelo MT5X com a biblioteca Safety indicada no manifesto.

InpEntryMode segue entry_mode do Plus. {AoAcSlope.info.summary}
Os registros AO_AC trazem a abertura da vela de sinal no servidor. O primeiro lado depois de 39
velas só fixa a referência. Sinal no fechamento, decisão na abertura seguinte. Stop a 2 ATR(14)
do fechamento por padrão. Sai na virada contrária da contínua. Sem alvo fixo.
Compare a partir da mesma primeira barra, com os mesmos custos e limites. A paridade com o
simulador Python precisa de conferência no terminal antes de qualquer conclusão econômica.
""", encoding="utf-8")
    expert.write_text(source, encoding="utf-8")
    return files
