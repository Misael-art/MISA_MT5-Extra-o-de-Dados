"""Gera somente instruções tipadas para a cópia privada do Tester."""
import re
from pathlib import Path

from ..composition.ultra_gradients import CONTROL, MODES, validate_cycle

NATIVE = dict(zip(MODES, ("UG_FIXED","UG_ATR","UG_PYRAMID","UG_VECTOR","UG_ANCHOR","UG_REPLACE")))
TEMPLATE = Path(__file__).with_name("templates")/"UltraGradient.mqh.tmpl"


def configure(index, magic, spec):
    validate_cycle(spec)
    if type(index) is not int or not 0<=index<32 or type(magic) is not int or not 0<magic<2**53:
        raise ValueError("Participante inválido para o Gradiente.")
    if spec["mode"] == CONTROL:
        return f'   if(!UGControl(ug[{index}],{magic}))return INIT_PARAMETERS_INCORRECT;'
    weights = ",".join(map(str,spec["weights"]))
    partial=spec.get("partial")
    settings=(f' ug[{index}].trigger={partial["trigger_milli_r"]}; ug[{index}].fraction={partial["fraction_bp"]};'
              if partial else "")
    return (f'   if(!UGConfigure(ug[{index}],{magic},{NATIVE[spec["mode"]]},'
            f'{spec["levels"]},{spec["distance"]},{spec["target_milli_r"]},"{weights}")) '
            'return INIT_PARAMETERS_INCORRECT;'+settings)
MANAGER = TEMPLATE.with_name("UltraGradientManage.mqh.tmpl")

GATE = TEMPLATE.with_name("UltraGradientBudget.mqh.tmpl")


def adapt_engine(source, index, spec, replace):
    """Somente a rota com contrato multiordem pode acumular, até seu limite assinado."""
    validate_cycle(spec)
    s = f"ug[{index}]"
    limit = str(spec["position_limit"])
    for key in ("max_positions","max_correlated"):
        old, = re.findall(r"cfg\."+key+r" += 1;",source)
        source = replace(source,old,old.replace("= 1;",f"= {limit};"))
    if spec["mode"] != CONTROL:
        source = replace(source,"cfg.block_averaging      = true;","cfg.block_averaging      = false;")
    source = replace(source,f"if(UltraFitLot(owner_{index},",
                     f"if(UGPrepare({s},type,price,sent_stop,g_bars.atr[g_bars.n-1],lot,tp_dist,reason) &&\n"
                     f"            UltraFitLot(owner_{index},")
    old = "g_name, ticket, observed, reason);"
    source = replace(source,old,"g_name, ticket, observed, reason, UltraSentStop(stop));\n"
                     f"   if(opened) UGRegister({s},0,observed);")
    source = replace(source, "bool closed = UltraClose(g_exec,InpMagicNumber,ticket,why,volume);",
                     f"bool closed = volume==0 && UGOwn({s},0) && ticket=={s}.ticket[0] && UGFinish({s},g_exec,why);")
    # O relógio e o tempo máximo pertencem à raiz. Não usar a última perna para reiniciar o prazo.
    source = replace(source, "   ticket = 0; direction = 0;",
                     f"   if({s}.filled>0 && UGOwn({s},0)){{ticket={s}.ticket[0];direction={s}.side;return true;}}\n"
                     "   ticket = 0; direction = 0;")
    for name,why in (("moved","trailing"),("guard","move_guard")):
        source = replace(source,f'UltraProtect(g_exec,InpMagicNumber,ticket,{name},"{why}")',
                         f'UGProtect({s},g_exec,{name},"{why}")')
    source = replace(source,"UltraCloseOwned(g_exec,InpMagicNumber,g_risk.BlockReason());",
                     f"UGFinish({s},g_exec,g_risk.BlockReason());")
    return source


def adapt_host(source, risk_header, replace):
    """Instala o modelo apenas no Expert DEMO gerado. As rotas simples consideram reservas da grade."""
    # Duas estratégias podem abrir e fechar no mesmo tick. Meça o pico antes da próxima ação.
    start = source.index("   int count=PositionsTotal();\n   if(count>ultra_peak)")
    end = source.index("   // Liquida a janela",start)
    block = source[start:end]
    source = replace(source,block,"   UGPeak();\n")
    source = replace(source,"void UltraEntry(", "void UGPeak()\n{\n"+block+"}\n\nvoid UltraEntry(")
    source = replace(source,"   UltraSampleMargin();\n   PrintFormat(\"%sENTRY|",
                     "   UltraSampleMargin();UGPeak();\n   PrintFormat(\"%sENTRY|")
    original = "bool UltraFitLot("
    source = replace(source,original,f'#include "{risk_header}"\n'+TEMPLATE.read_text(encoding="utf-8")+"\n"+original)
    source = replace(source, "double &lot,double &risk_money,string &reason)\n{\n   double room=0,available=0;",
                     """double &lot,double &risk_money,string &reason,const int leg=0)
{
   int grid=-1;
   for(int k=0;k<32;k++)if(ug[k].magic==magic && ug[k].mode!=UG_SIMPLE){grid=k;break;}
   double own_loss=0;
   double room=0,available=0;""")
    source = replace(source,'if(PositionGetInteger(POSITION_MAGIC)==magic){reason="ultra:posicao_propria";return false;}',
        """bool same=PositionGetInteger(POSITION_MAGIC)==magic;
      if(same)
      {
         bool tracked=false;
         if(grid>=0 && leg>0)
            for(int j=0;j<ug[grid].count;j++)
               if(ug[grid].ticket[j]==(ulong)PositionGetInteger(POSITION_TICKET) &&
                  ug[grid].identifier[j]==PositionGetInteger(POSITION_IDENTIFIER))tracked=true;
         if(!tracked){reason="ultra:posicao_propria";return false;}
      }""")
    source = replace(source,'gross+=m;exposed+=r;','gross+=m;exposed+=r;if(same)own_loss+=r;')
    anchor = '   PrintFormat("%sBUDGET|'
    source = replace(source,anchor,GATE.read_text(encoding="utf-8")+anchor)
    return replace(source,"$includes",MANAGER.read_text(encoding="utf-8")+"\n$includes")
