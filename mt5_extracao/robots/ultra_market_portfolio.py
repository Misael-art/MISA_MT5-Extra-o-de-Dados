"""Vincula as referências MQL5 e seus motores ao mesmo passe de carteira."""
from pathlib import Path, PurePosixPath
from decimal import Decimal
from posixpath import relpath
import re
from hashlib import sha256
from string import Template
from ..laboratory import champion_portfolio as portfolio
from ..laboratory.ultra_catalog import MARKET_NATIVE
from ..laboratory import ultra_session, ultra_ao_ac
from ..experiments.schema import digest, encoded
from ..composition import profiles, ultra
from ..timeframes import parse
from . import native_inputs, ultra_gradients, ultra_journal
from ..presets import ultra_gradient

_TEMPLATES = Path(__file__).with_name("templates")
_NATIVE = PurePosixPath("Framework/HADOUKEN")
_ENGINE = _NATIVE / "Strategies/HDK_StrategyRobot.mqh"
_OBSERVATION = _ENGINE.with_name("HDK_StrategyObservation.mqh")
_EXECUTOR = _NATIVE / "Safety/HDK_SafeExecutor.mqh"
_INCLUDE = re.compile(r'^(\s*#include\s+)(?:<([^>]+)>|"([^"]+)")', re.MULTILINE)
_INPUT = re.compile(r"^input\s+(\w+)\s+(Inp\w+)\s*=\s*([^;\n]+);", re.MULTILINE)
_LITERALS = {"bool": r"true|false", "int": r"-?[0-9]+", "long": r"[0-9]+",
             "datetime": r"\(datetime\)[0-9]+", "double": r"-?[0-9]+(?:\.[0-9]+)?"}
_SYMBOLS = """
HDKSignal HDKExitRules HDKGuardTightens HDK_STRATEGY_ROBOT_MQH HDK_STRATEGY_OBSERVATION_MQH
HDK_STRATEGY_OBSERVE_ENTRIES HDK_STRATEGY_BARS HDK_STRATEGY_MIN_BARS HDK_STRATEGY_ATR
StrategyPosition StrategyStatus StrategyLoadBars StrategyDay StrategySessionEnd StrategyPartialKey
StrategyInitialKey StrategyPartialBlockReason StrategyInitialAnchor StrategyIgnored TryEnter
StrategyManageTick StrategyClosePosition StrategyOnBar StrategyInit StrategyTick StrategyTester
UltraAoMean StrategyRules StrategySignal StrategyEntryTrace StrategyTraceAppend StrategyContextTrace
OnInit OnTick OnTester OnDeinit OnTimer OnChartEvent OnTradeTransaction
s09_anchor g_log g_risk g_exec g_trade_export g_rules g_bars g_last_bar g_name g_note g_shown g_episode
 g_panel g_panel_on g_guard_long g_guard_short g_entry_uncertain g_observed_bars
 VwapVolumes g_vwap_observed_rates g_vwap_observed_source VwapTraceAppend VwapVolumeTrace
 VwapVolumeUnavailable HDK_VWAP_OBSERVATION_MQH
""".split()


def _replace(source, old, new):
    if source.count(old) != 1:
        raise ValueError(f"Contrato MQL5 do HADOUKEN mudou perto de {old!r}.")
    return source.replace(old, new)


def _load_bars(source, index, timeframe):
    """Mesma série e ATR em todos os participantes do período. O primeiro só publica quando completos."""
    if source.count("PERIOD_CURRENT") != 3:
        raise ValueError("O motor nativo mudou a leitura do timeframe do gatilho.")
    source = _replace(source,"datetime bar = iTime(_Symbol, PERIOD_CURRENT, 0);","datetime bar = ultra_bar;")
    source = source.replace("PERIOD_CURRENT", f"PERIOD_{timeframe}")
    before = re.findall(r"bool StrategyLoadBars\(\)\s*\{.*?\n\}",source,re.S)
    if len(before) != 1:
        raise ValueError("Leitura da estratégia fora do contrato.")
    source = _replace(source, "HDKBars          g_bars;", "HDKBars          ultra_shared;" if not index else "")
    if index:
        block = "bool StrategyLoadBars()\n{\n   return ultra_ready;\n}"
    else:
        block = _replace(before[0], "   MqlRates rates[];\n", "   ultra_reads++;\n")
        block = _replace(block,"   g_bars.n = n;", "   UltraRates(rates,n);\n   g_bars.n = n;")
        block = _replace(block,"   return true;","   ultra_ready=true;\n   return true;")
        block = re.sub(r"\brates\b", "ultra_closed_rates", block)
    return _replace(source, before[0], block)


def _memo(group):
    return f"""   UltraProposals saved=ultra_memo[{group}];
   if(saved.bar==bar)
   {{
      s.entry_long=saved.el; s.entry_short=saved.es; s.exit_long=saved.xl; s.exit_short=saved.xs;
      s.stop_long=saved.sl; s.stop_short=saved.ss; s.target_long=saved.tl; s.target_short=saved.ts;
      g_guard_long=saved.gl; g_guard_short=saved.gs;
      ultra_cached_signals++;
   }}
   else
   {{
      StrategySignal(g_bars, s);
      saved.bar=bar;
      saved.el=s.entry_long; saved.es=s.entry_short; saved.xl=s.exit_long; saved.xs=s.exit_short;
      saved.sl=s.stop_long; saved.ss=s.stop_short; saved.tl=s.target_long; saved.ts=s.target_short;
      saved.gl=g_guard_long; saved.gs=g_guard_short;
      ultra_memo[{group}]=saved;
      ultra_computed_signals++;
   }}
"""


def _engine(source, index, timeframe, group, gradient=None):
    source = _load_bars(source, index, timeframe)
    patches = (
        ("   g_hdk_visual_ignored.Record(",
         '   PrintFormat("%sIGNORED|%I64d|%I64d|%d|%s|%s",UltraPrefix,InpMagicNumber,ultra_msc,side,reason,detail);\n'
         '   g_hdk_visual_ignored.Record('),
        ('#include "HDK_StrategyObservation.mqh"', f'#include "portfolio_observation_{index}.mqh"'),
        ('   if(reason != "")\n   {\n#ifdef HDK_STRATEGY_OBSERVE_ENTRIES',
         '   if(reason=="") reason=UltraAdmission(tick);\n'
         '   if(reason=="" && UltraReconcile(reason))\n'
         '      g_exec.EntryIntent(IntegerToString(g_last_bar)+":"+side,g_last_bar,reason);\n'
         '   if(reason != "")\n   {\n#ifdef HDK_STRATEGY_OBSERVE_ENTRIES'),
        ("      if(g_risk.CalcLot(_Symbol, type, price, stop, lot, risk_money, reason))\n"
         "         g_risk.CheckEntry(_Symbol, type, risk_money, reason);",
         "      // O risco do lote usa o stop arredondado ao tick, o mesmo que o executor envia e o guarda mede.\n"
         "      double sent_stop = UltraSentStop(stop);\n"
         "      reason=UltraAdmission(tick);\n"
         '      if(reason=="" && UltraStopAllowed(InpMagicNumber,tick,buy,sent_stop,reason) &&\n'
         "         g_risk.CalcLot(_Symbol, type, price, sent_stop, lot, risk_money, reason))\n      {\n"
         f"         if(UltraFitLot(owner_{index}, InpMagicNumber, type, price, sent_stop, lot, risk_money,reason))\n"
         "            g_risk.CheckEntry(_Symbol, type, risk_money, reason);\n"
         '         else if(reason=="") reason="ultra:calculo";\n      }'),
        ("   HDKExecutionResultV1 observed;", "   UltraPlan(InpMagicNumber,type,lot,price,stop,tp_dist,risk_money);\n"
         "   HDKExecutionResultV1 observed;"),
        ("   StrategySignal(g_bars, s);", _memo(group) +
         "   UltraRaw(InpMagicNumber,bar,g_bars.time[0],g_bars.time[last],g_bars.n,s.entry_long,"
         "s.entry_short,s.exit_long,s.exit_short,s.stop_long,s.stop_short,s.target_long,s.target_short);"),
        ("   StrategyContextTrace(bar, s);", "   UltraDecision(InpMagicNumber,bar,g_bars.time[last],s.entry_long,"
         "s.entry_short,s.exit_long,s.exit_short,s.stop_long,s.stop_short,s.target_long,s.target_short);"),
        ("g_exec.ClosePosition(ticket, why, volume)", "UltraClose(g_exec,InpMagicNumber,ticket,why,volume)"),
        ("g_exec.ModifySL(ticket,entry)", 'UltraProtect(g_exec,InpMagicNumber,ticket,entry,"breakeven")'),
        ("g_exec.ModifySL(ticket, moved)", 'UltraProtect(g_exec,InpMagicNumber,ticket,moved,"trailing")'),
        ("g_exec.ModifySL(ticket, guard)", 'UltraProtect(g_exec,InpMagicNumber,ticket,guard,"move_guard")'),
        ("g_exec.CloseAll(g_risk.BlockReason(), failed);", "UltraCloseOwned(g_exec,InpMagicNumber,g_risk.BlockReason());"),
        ("      int failed = 0;\n", ""),
        ("InpDeviationPoints, 3,", "InpDeviationPoints, 1,"),
    )
    for old, new in patches:
        source = _replace(source, old, new)
    if gradient is not None:
        source = ultra_gradients.adapt_engine(source,index,gradient,_replace)
    return re.sub(r"\bg_bars\b","ultra_shared",source)


def _qualified(source, index):
    tokens = re.compile(r"\b(?:" + "|".join(_SYMBOLS) + r"|Inp\w+)\b")
    return tokens.sub(lambda m: f"U{index}_{m[0]}", source)


_GUARD = _NATIVE / "Safety/HDK_PortfolioRiskGuard.mqh"
# Compactação do diário de reservas, aplicada só na cópia do guarda dentro do pacote da carteira. O arquivo do
# HADOUKEN fica intacto: as impressões digitais dos Experts da campanha (e seus checkpoints) não mudam.
_COMPACT_JOURNAL = """   // No Tester privado cada intenção de entrada inclui a barra monotônica.
   // Somente grupos terminais de barras anteriores podem sair da projeção.
   // A sequência e os vínculos de posições abertas nunca são reciclados.
   static bool ArchiveTerminal(const string base,const ulong parent,const datetime horizon)
   {
      double state=GlobalVariableGet(base+".S"),created=GlobalVariableGet(base+".C");
      string intent=GetDigest(base+".I");
      if(!IsDigest(intent) || created<=0 || created>=(double)horizon ||
         (state!=HDK_RESERVATION_SETTLED && state!=HDK_RESERVATION_REJECTED))return false;
      int width=StringLen(parent==0 ? ReservePrefix() : ManagementPrefix());
      long id=StringToInteger(StringSubstr(base,width));
      if(id<=0 || id>GlobalVariableGet(SequenceKey()))return false;
      PrintFormat("MT5X_ULTRA_PORTFOLIO|ARCHIVE|%I64d|%I64u|%d|%I64d|%I64d|%s",
                  id,parent,(int)state,(long)created,(long)horizon,intent);
      ultra_archived++;
      DeleteReservation(base);
      return !GlobalVariableCheck(base+".S");
   }

   static bool CompactJournal()
   {
      datetime horizon=ultra_bar;
      if(!MQLInfoInteger(MQL_TESTER) || AccountInfoInteger(ACCOUNT_TRADE_MODE)!=ACCOUNT_TRADE_MODE_DEMO)
         return false;
      if(horizon==0)return true;
      if(horizon>TimeCurrent() || !TransactionIdentity())return false;
      ulong done[],keep[],parents[];string actions[];int nd=0,nk=0,na=0;
      for(int i=0;i<GlobalVariablesTotal();i++)
      {
         string name=GlobalVariableName(i);if(!SuffixIs(name,".S"))continue;
         bool management=HasPrefix(name,ManagementPrefix());
         if(!management && !HasPrefix(name,ReservePrefix()))continue;
         string base=StringSubstr(name,0,StringLen(name)-2);double state=GlobalVariableGet(name);
         bool terminal=(state==HDK_RESERVATION_SETTLED || state==HDK_RESERVATION_REJECTED) &&
            GlobalVariableCheck(base+".C") && GlobalVariableGet(base+".C")<(double)horizon;
         if(management)
         {
            ulong parent=0;if(!GetId(base+".E",parent) || parent==0)return true;
            if(!terminal){if(ArrayResize(keep,nk+1)!=nk+1)return false;keep[nk++]=parent;continue;}
            if(ArrayResize(actions,na+1)!=na+1 || ArrayResize(parents,na+1)!=na+1)return false;
            actions[na]=base;parents[na++]=parent;continue;
         }
         if(!terminal)continue;
         long id=StringToInteger(StringSubstr(base,StringLen(ReservePrefix())));
         if(id<=0)continue;
         if(ArrayResize(done,nd+1)!=nd+1)return false;done[nd++]=(ulong)id;
      }
      for(int i=0;i<nd;i++)
      {
         bool held=false;
         for(int k=0;k<nk && !held;k++)held=keep[k]==done[i];
         if(held)continue;
         for(int j=0;j<na;j++)
            if(parents[j]==done[i] && !ArchiveTerminal(actions[j],done[i],horizon))return false;
         if(!ArchiveTerminal(ReserveBase(done[i]),0,horizon))return false;
      }
      return true;
   }
"""


_BUDGET_ROOM = """   // Folga do orçamento do robô e da carteira para dimensionar o lote antes do envio. Mesma exposição, reservas e
   // percentuais que WithinBudgets usa na reserva; a reserva continua sendo a decisão final.
   static bool BudgetRoom(const long magic,const string symbol,double &robot_room,double &global_room,string &reason)
   {
      robot_room=EMPTY_VALUE;global_room=EMPTY_VALUE;reason="";double lease=0;
      if(!AcquireLock(lease)){reason="journal/trava indisponível para medir a folga";return false;}
      double balance=0,current_global=0,current_robot=0,reserved_global=0,reserved_robot=0;
      bool complete=false,hedging=false,occupied=false,conflict=false,reservations=true;int count=0;
      bool ok=ReadLiveExposure(magic,symbol,current_global,current_robot,balance,complete,hedging,occupied,conflict);
      if(ok && complete)CollectReservations(magic,reserved_global,reserved_robot,reservations,count);
      ReleaseLock(lease);
      if(!ok || !complete || !reservations || !Number(balance) || balance<=0)
      {reason="exposição ou reservas indisponíveis";return false;}
      double global_pct=GlobalVariableCheck(GlobalCapKey()) ? GlobalVariableGet(GlobalCapKey()) : 0,robot_pct=0;
      bool has_robot=false;if(!ReadBudget(magic,robot_pct,has_robot,reason))return false;
      if(global_pct>0)global_room=balance*global_pct/100.0-current_global-reserved_global;
      if(has_robot)robot_room=balance*robot_pct/100.0-current_robot-reserved_robot;
      return true;
   }

"""


_SNAPSHOT = """   // Só reutilizar uma projeção já validada na mesma transação lógica.
   // A fonte continua sendo o arquivo relido integralmente sob exclusão.
   static bool SameProjection(const string text)
   {
      int count=ArraySize(ultra_journal_names);
      if(!MQLInfoInteger(MQL_TESTER) || !TransactionIdentity() || count<1 ||
         ultra_journal_identity!=g_hdk_portfolio_identity || ArraySize(ultra_journal_values)!=count ||
         text=="" || text!=ultra_journal_text)return false;
      int seen=0;
      string seq=SequenceKey(),entries=ReservePrefix(),actions=ManagementPrefix();
      for(int i=0;i<GlobalVariablesTotal();i++)
      {
         string name=GlobalVariableName(i);
         if(name==seq || HasPrefix(name,entries) || HasPrefix(name,actions))seen++;
      }
      if(seen!=count)return false;
      for(int i=0;i<count;i++)
      {
         double value=0;
         if(!GlobalVariableGet(ultra_journal_names[i],value) || value!=ultra_journal_values[i])return false;
      }
      return TransactionIdentity();
   }

   static void RememberProjection(const string text,const string &names[],const double &values[])
   {
      ultra_journal_text="";
      int count=ArraySize(names);
      if(count<1 || ArraySize(values)!=count || ArrayResize(ultra_journal_names,count)!=count ||
         ArrayResize(ultra_journal_values,count)!=count || ArrayCopy(ultra_journal_names,names)!=count ||
         ArrayCopy(ultra_journal_values,values)!=count)return;
      ultra_journal_identity=g_hdk_portfolio_identity;
      ultra_journal_text=text;
   }

"""


def _read_projection(source):
    source = _replace(source, "class CHDKPortfolioRiskGuard",
                      'string ultra_journal_names[],ultra_journal_text="",ultra_journal_identity="";\n'
                      'double ultra_journal_values[];\nclass CHDKPortfolioRiskGuard')
    anchor = "   static bool LoadJournal()"
    source = _replace(source,anchor,_SNAPSHOT+anchor)
    source = _replace(source,
        "      if(!ReadJournalFile(JournalFile(),text) || !DecodeJournal(text,names,values))return false;",
        """      if(!ReadJournalFile(JournalFile(),text))return false;
      if(SameProjection(text)){g_hdk_portfolio_journal=text;return true;}
      if(!DecodeJournal(text,names,values))return false;""")
    valid = "      if(!TransactionIdentity() || !JournalProjectionValid())return false;\n      g_hdk_portfolio_journal=text;"
    return _replace(source, valid, valid+"RememberProjection(text,names,values);")


def _compact_guard(source):
    """Liga, no guarda copiado para o pacote, a compactação do diário e a leitura da folga do orçamento; falha se o
    contrato do HADOUKEN mudar."""
    source = _read_projection(source)
    source = _replace(source, "   bool ReserveRequest(const MqlTradeRequest &request,", _BUDGET_ROOM +
                      "   bool ReserveRequest(const MqlTradeRequest &request,")
    source = _replace(source, "   static bool PersistJournal()\n   {", _COMPACT_JOURNAL + "\n   static bool PersistJournal()\n   {")
    management_snapshot = (
        '         if(count>=65536 || ArrayResize(ids,count+1)!=count+1)return false;\n'
        '         ids[count++]=(ulong)StringToInteger(StringSubstr(name,StringLen(ManagementPrefix()),'
        'StringLen(name)-StringLen(ManagementPrefix())-2));'
    )
    source = _replace(source, management_snapshot, '''         ulong id=(ulong)StringToInteger(StringSubstr(name,StringLen(ManagementPrefix()),
            StringLen(name)-StringLen(ManagementPrefix())-2));
         string base=ManagementBase(id);double state=GlobalVariableGet(base+".S");
         // PersistJournal pode compactar grupos encerrados enquanto concilia as ações ativas.
         if(state==HDK_RESERVATION_SETTLED || state==HDK_RESERVATION_REJECTED)
         {
            if(!ManagementRecordValid(base)){reason="intenção de gestão inválida";return false;}
            continue;
         }
         if(count>=65536 || ArrayResize(ids,count+1)!=count+1)return false;
         ids[count++]=id;''')
    source = _replace(source, '      string text=SerializeJournal();if(text=="" || StringLen(text)>8388608)return false;',
                      '      if(!CompactJournal())return false;\n'
                      '      string text=SerializeJournal();if(text=="" || StringLen(text)>8388608)return false;')
    source = _replace(source, '      reservation_id=0;risk_money=0;reason="";bool enforced=false;',
                      '      reservation_id=0;risk_money=0;reason="";bool enforced=false;\n'
                      '      if(event_at<=0 || event_at!=ultra_bar || StringFind(intent_id,IntegerToString(event_at)+":")!=0)\n'
                      '      {reason="intenção fora da barra corrente";return false;}')
    # Reserva de capacidade, sem alterar contagem, ordenação ou formato do diário.
    source = _replace(source,'ArrayResize(names,count+1)!=count+1','ArrayResize(names,count+1,256)!=count+1')
    # Separar validação, leitura, compactação, serialização e confirmação física.
    source = _replace(source, "      if(!TransactionIdentity() || !JournalProjectionValid() || FileIsExist(",
                      "      ulong t0=GetMicrosecondCount();\n"
                      "      if(!TransactionIdentity() || !JournalProjectionValid() || FileIsExist(")
    source = _replace(source, "      bool exists=FileIsExist(JournalFile(),FILE_COMMON);",
                      "      ulong t1=GetMicrosecondCount();\n"
                      "      bool exists=FileIsExist(JournalFile(),FILE_COMMON);")
    source = _replace(source, "      if(!CompactJournal())return false;",
                      "      ulong t2=GetMicrosecondCount();\n      if(!CompactJournal())return false;\n"
                      "      ulong t3=GetMicrosecondCount();")
    source = _replace(source,'      if(text==g_hdk_portfolio_journal)return true;',
                      '      ulong t4=GetMicrosecondCount();\n      if(text==g_hdk_portfolio_journal)return true;')
    source = _replace(source,'      g_hdk_portfolio_journal=text;return true;',"""
      ulong t5=GetMicrosecondCount();
      static int printed=0;
      if(t5-t0>=10000 && printed<128)
      {
         PrintFormat("MT5X_ULTRA_SAVE|%I64d|%d|%I64u|%I64u|%I64u|%I64u|%I64u",
                     (long)TimeCurrent(),StringLen(text),t1-t0,t2-t1,t3-t2,t4-t3,t5-t4);
         printed++;
      }
      g_hdk_portfolio_journal=text;return true;""")
    for name,metric in (("LoadJournal","load"),("PersistJournal","save")):
        signature = "   static bool "+name+"()"
        source = _replace(source,signature,signature+"""
   {
      ulong started=GetMicrosecondCount();
      bool ok=Measured"""+name+"""();
      ultra_"""+metric+"""_us+=GetMicrosecondCount()-started;
      ultra_"""+metric+"""_n++;
      return ok;
   }

   static bool Measured"""+name+"()")
    return ultra_journal.optimize(_write_projection(source),_replace)


def _write_projection(source):
    """Serializa uma vez cada projeção alterada e preserva a releitura sob trava."""
    # Não abreviar a persistência se o arquivo, a identidade ou um único valor mudou.
    source = _replace(source, "      ulong t3=GetMicrosecondCount();",
                      "      if(exists && SameProjection(previous))return true;\n"
                      "      ulong t3=GetMicrosecondCount();")
    source = _replace(source,
        '      for(int i=0;i<64;i++)if(StringFind("0123456789abcdef",StringSubstr(value,i,1))<0)return false;',
        """      for(int i=0;i<64;i++)
      {
         ushort digit=StringGetCharacter(value,i);
         if((digit<'0' || digit>'9') && (digit<'a' || digit>'f'))return false;
      }""")
    old = r'''      for(int i=0;i<count;i++)
      {
         string value=JournalNumber(GlobalVariableGet(names[i]));if(value=="")return "";
         payload+=names[i]+"|"+value+"\n";
      }
      string checksum=Digest(payload);return checksum=="" ? "" : payload+"checksum="+checksum+"\n";'''
    new = r'''      double numbers[];
      if(ArrayResize(numbers,count)!=count || !StringReserve(payload,(uint)(count*96+192)))return "";
      for(int i=0;i<count;i++)
      {
         if(!GlobalVariableGet(names[i],numbers[i]))return "";
         string value=JournalNumber(numbers[i]);if(value=="")return "";
         if(!StringAdd(payload,names[i]+"|"+value+"\n"))return "";
      }
      string checksum=Digest(payload);
      if(checksum=="" || !StringAdd(payload,"checksum="+checksum+"\n"))return "";
      // Somente a confirmação física publica a projeção para a próxima transação.
      RememberProjection(payload,names,numbers);
      return payload;'''
    source = _replace(source,old,new)
    source = _replace(source,'      bool ok=MeasuredPersistJournal();',
                      '      bool ok=MeasuredPersistJournal();\n      if(!ok)ultra_journal_text="";')
    return source


_RISK = _NATIVE / "Safety/HDK_RiskGuard.mqh"


def _step_down_lot(source):
    """CalcLot do pacote desce passos de volume quando o lote arredondado passa do risco do preset, em vez de recusar."""
    old = ('      double final_risk=-profit,budget=m_cfg.lot_mode==HDK_LOT_FIXED ? ceiling : MathMin(money,ceiling);\n'
           '      if(final_risk>budget+MathMax(1e-10,budget*1e-10))\n')
    return _replace(source, old,
                    '      double final_risk=-profit,budget=m_cfg.lot_mode==HDK_LOT_FIXED ? ceiling : MathMin(money,ceiling);\n'
                    '      while(final_risk>budget+MathMax(1e-10,budget*1e-10) && candidate-step>=vmin-1e-9)\n'
                    '      {\n'
                    '         candidate=NormalizeDouble(candidate-step,8);\n'
                    '         if(!OrderCalcProfit(type,symbol,candidate,price,sl,profit) || !Number(profit) || profit>=0)\n'
                    '         {reason="risco do lote final indisponível";return false;}\n'
                    '         final_risk=-profit;\n'
                    '      }\n'
                    '      if(final_risk>budget+MathMax(1e-10,budget*1e-10))\n')


class _Sources:
    def __init__(self, workspace, paths):
        self.paths = paths
        self.workspace = workspace
        self.originals = {}
        self.files = {}

    def read(self, relative):
        name = str(relative)
        if name not in self.paths:
            raise ValueError(f"{name} não aparece no grafo dos Experts qualificados.")
        path, expected = self.paths[name]
        source = path.read_bytes()
        actual = sha256(source).hexdigest()
        if actual != expected:
            raise ValueError("Código alterado desde a montagem do pacote de pesquisa.")
        self.originals[name] = actual
        return source.decode("utf-8-sig").replace("\r\n","\n")

    def write(self, relative, source):
        content = source.encode("utf-8")
        if self.workspace is not None:
            path = self.workspace / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("xb") as stream:
                stream.write(content)
        self.files[str(relative)] = sha256(content).hexdigest()

    def includes(self, source, origin, destination, engine=None):
        def include(match):
            angular, quoted = match[2], match[3]
            if angular and not angular.startswith("Framework/"):
                return match[0]  # Biblioteca padrão do MetaEditor.
            relative = PurePosixPath(angular) if angular else PurePosixPath(
                relpath("/" + str(origin.parent / quoted), "/"))
            if engine and relative == _ENGINE:
                installed = engine
            elif relative.name.startswith(("portfolio_observation_", "portfolio_vwap_")):
                return match[0]  # Derivada pelo gerador, na mesma pasta do motor.
            else:
                installed = self.header(relative)
            return match[1] + '"' + relpath(installed, destination.parent) + '"'

        return _INCLUDE.sub(include, source)

    def header(self, relative):
        installed = PurePosixPath("refs") / relative
        if str(installed) not in self.files:
            source = self.read(PurePosixPath("Include") / relative)
            if relative == _GUARD:
                source = _compact_guard(source)
            elif relative == _RISK:
                source = _step_down_lot(source)
            self.write(installed, self.includes(source, relative, installed))
        return installed

    def owner(self, index, route, group):
        key, timeframe = route["strategy"], route["timeframe"]
        if key == ultra_ao_ac.KEY:
            origin = PurePosixPath(ultra_ao_ac.REFERENCE)
        else:
            name = MARKET_NATIVE[key]
            origin = PurePosixPath(f"Experts/HADOUKEN/Estrategias/HDK_{name}/HDK_{name}.mq5")
        source = self.read(origin)
        if key == "vwap_bands":
            source = _replace(source, "CopyRates(_Symbol,PERIOD_CURRENT,1,b.n,rates)",
                              "ArrayCopy(rates,ultra_closed_rates,0,0,b.n)")
            ref = _ENGINE.with_name("HDK_VwapObservation.mqh")
            obs_ref = PurePosixPath("refs") / ref.with_name(f"portfolio_vwap_{index}.mqh")
            obs_text = self.read(PurePosixPath("Include") / ref)
            self.write(obs_ref, _qualified(self.includes(obs_text, ref, obs_ref), index))
            source = _replace(source, f"#include <{ref}>", f'#include "{obs_ref}"')
        if "pool" in route:
            from .ultra_group_native import specialize
            source = specialize(source, route)
        declared = [match[2] for match in _INPUT.finditer(source)]
        if (set(declared) != route["inputs"].keys() or len(set(declared)) != len(declared) or
                re.search(r"\b(_Period|PERIOD_CURRENT)\b", source)):
            raise ValueError(f"{key}/{timeframe} tem inputs ou relógio diferentes do Tester individual.")
        overrides = dict(route["inputs"], InpMagicNumber=str(route["magic"]), InpExportTrades="false")
        if overrides["InpRiskPct"] != route["risk_pct"]:
            raise ValueError("O risco precisa coincidir com o da revisão verificada.")
        effective = {}

        def freeze(match):
            kind, param, _ = match.groups()
            value = overrides[param]
            if not isinstance(value,str) or not re.fullmatch(_LITERALS.get(kind,r"(?!)"),value):
                raise ValueError(f"Input {key}.{param} incompatível com o tipo {kind} no MQL5.")
            effective[param] = value
            return f"const {kind} {param} = {value};"

        source = _INPUT.sub(freeze, source)
        source = re.sub(r"^(?:#property |input group |#define HDK_STRATEGY_OBSERVE_ENTRIES).*\n", "", source,
                        flags=re.MULTILINE)
        if effective != overrides or re.search(r"^input\b", source, re.MULTILINE):
            raise ValueError("Inputs do participante não identificados.")
        engine = PurePosixPath("refs") / _ENGINE.with_name(f"portfolio_engine_{index}.mqh")
        observation = engine.with_name(f"portfolio_observation_{index}.mqh")
        # O arquivo de observação canônico usa o mesmo resultado de execução do Safety.
        # A versão de carteira guarda a amostra por barra e o recibo de cada entrada.
        self.read(PurePosixPath("Include") / _OBSERVATION)
        obs = """bool g_entry_uncertain=false;
void StrategyEntryTrace(const ENUM_ORDER_TYPE type,const HDKExecutionResultV1 &out,const string reason)
{
   UltraEntry(InpMagicNumber,type,out,reason);
}
"""
        self.write(observation, _qualified(obs, index))
        engine_text = _engine(self.read(PurePosixPath("Include") / _ENGINE), index, timeframe, group, route.get("gradient"))
        if route.get("operations",{}).get("filters"):
            if engine_text.count("reason=UltraAdmission(tick);") != 2:
                raise ValueError("As verificações de entrada do motor mudaram.")
            engine_text = engine_text.replace("reason=UltraAdmission(tick);","reason=UltraInitial(tick);")
        self.write(engine, _qualified(self.includes(engine_text, _ENGINE, engine), index))
        slot = PurePosixPath(f"owner_{index}.mqh")
        derived = self.includes(source, origin, slot, engine)
        self.write(slot, _qualified("#define HDK_STRATEGY_OBSERVE_ENTRIES\n" + derived, index))
        policy = dict(inputs=effective, timeframe=timeframe, run_id=route["run_id"])
        if "gradient" in route:
            policy["gradient_preset"]=route["gradient_preset"]
        if "pool" in route:
            policy.update(group_sha256=digest(route["pool"]), conditions=len(route["pool"]["members"]))
        identity = ultra.slot_name(route)
        return dict(key=identity, magic=route["magic"], priority=index, **policy,
                    preset_sha256=digest([identity, policy]), inputs_sha256=digest(policy),
                    reference=str(origin), include=str(slot))


def _canonical(robots, routes):
    from . import mt5_tools
    from ..presets import STRATEGY_EXPERT
    graph = {}
    for row in routes:
        if row["strategy"] == ultra_ao_ac.KEY:
            graph[ultra_ao_ac.REFERENCE] = ultra_ao_ac.SOURCE, row["source_fingerprint"]
            continue
        key = STRATEGY_EXPERT.get(row["strategy"])
        matched = [r for r in robots if r.key == key]
        if row["strategy"] not in MARKET_NATIVE or len(matched) != 1 or key != row["robot"]:
            raise ValueError("Biblioteca da carteira incompleta ou com referências conflitantes.")
        robot, = matched
        source = native_inputs.project_sources(robot)
        fingerprint, types, _, _ = profiles.native_adapter_profile(robot)
        if (fingerprint != row["source_fingerprint"] or types.keys()!=row["inputs"].keys()
                or source != native_inputs.project_sources(robot)):
            raise ValueError("O Expert ou uma dependência mudou depois da confirmação.")
        for item in mt5_tools.install_plan(robot, Path(".")):
            name = item.target.relative_to(Path("MQL5")).as_posix()
            if name in source:
                if name in graph and graph[name][1] != source[name]:
                    raise ValueError("Dois participantes apontam para versões diferentes da biblioteca.")
                graph[name] = item.source, source[name]
    return graph


def _number(value, *, integer=False, zero=False):
    if type(value) not in ((int,) if integer else (float,int,str)):
        raise ValueError("Contrato ou parâmetro numérico sem valor.")
    amount = Decimal(str(value))
    if not amount.is_finite() or amount < 0 or (not amount and not zero):
        raise ValueError("Parâmetro numérico incompatível.")
    return format(amount,"f")


def _require(test, msg="Plano, mercado ou versões dos participantes diferentes da composição verificada."):
    if not test:
        raise ValueError(msg)


def _market(plan, manifest):
    """Mercado da fita de ticks reais e do livro já validado. Mesmo servidor, contrato e moeda."""
    checks = (("symbol",plan["symbol"]),("source",manifest["source"]["server"]),("currency",plan["basis"]["currency"]))
    for key, name in checks:
        _require(isinstance(name,str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.@#&$+ -]{0,95}",name)
                 and name == name.strip(), f"Nome de {key} incompatível com o Tester de carteira.")
    tf = parse(plan["timeframe"])
    _require(tf and tf.name == plan["timeframe"] and plan["schema"] == portfolio.SCHEMA and plan["variant"] == "plus"
             and plan["activation_authorized"] is False and plan["economic_approval"] is False
             and plan["plan_sha256"] == digest({k:v for k,v in plan.items() if k!="plan_sha256"})
             and plan["index"] == ultra.index(plan["routes"],plan["symbol"],tf.name)
             and 2 <= len(plan["routes"]) <= ultra.MAX_OWNERS)
    account, src, clock = manifest["account"],manifest["source"],manifest["time"]
    coverage, terms = manifest["coverage"],plan["basis"]["terms"]
    _require(manifest["symbol"] == plan["symbol"] and src["server"] == terms["server"]
             and src["mode"] == "demo" and account["currency"] == terms["currency"] == plan["basis"]["currency"]
             and account["margin_mode"] == account["currency_digits"] == 2 and len(terms["currency"]) == 3
             and account["leverage"] == terms["leverage"] == plan["leverage"]
             and plan["basis"]["model"] == "4" and 0 < float(plan["cap_pct"]) <= 1)
    _require(coverage["executable"] is True and coverage["rows"]>0 and
             clock["basis"] == plan["clock"] == "mt5_raw_clock" and
             all(plan[k] == clock[k] and plan[k]%86400000 == 0 for k in ("start_msc","end_msc")) and
             clock["start_msc"] <= coverage["first_msc"] <= coverage["last_msc"] < clock["end_msc"])
    observed = manifest["contract"]["current"]
    _require(observed["digits"] == plan["basis"]["history"]["digits"])
    fields = {"point":"point","tick_size":"trade_tick_size","tick_value":"trade_tick_value",
              "contract_size":"trade_contract_size","volume_min":"volume_min","volume_step":"volume_step",
              "volume_max":"volume_max","calc_mode":"trade_calc_mode","stops_level":"trade_stops_level",
              "freeze_level":"trade_freeze_level"}
    for k, field in fields.items():
        _require(observed[field] == terms[k],f"O contrato do Tester difere da revisão em {field}.")
    return dict(symbol=manifest["symbol"],data=src,account=account,specifications=manifest["contract"],
                clock=clock,timeframe=tf.name,session="broker_day",tester_model=4,snapshot_sha256=manifest["manifest_hash"])


def _compatibility(contract):
    code = []
    for field in ("volume_min","volume_max","trade_contract_size","trade_tick_value","trade_exemode",
                  "filling_mode","trade_calc_mode","trade_stops_level","trade_freeze_level","trade_mode","order_mode","chart_mode"):
        integer = field not in ("volume_min","volume_max","trade_contract_size","trade_tick_value")
        kind = "Integer" if integer else "Double"
        literal = _number(contract[field],integer=integer,zero=integer)
        code.append(f'   if(SymbolInfo{kind}(_Symbol,SYMBOL_{field.upper()})!={literal})\n'
                    f'   {{Print(UltraPrefix,"DENIED|contract.{field}");return INIT_FAILED;}}')
    return "\n".join(code)


def package_bytes(bundle):
    body = encoded(bundle["preset"]).encode("utf-8")
    _require(len(body) == bundle["package_size"] <= 8388608 and sha256(body).hexdigest() == bundle["package_sha256"],
             "A composição ou a codificação do arquivo do Ultra mudou.")
    return body


def export(robots, plan, manifest, destination, *, attempt, check_only=False):
    """Produz um Expert Tester-only a partir do plano reconstruído pelo serviço, nunca de arquivo fornecido."""
    market = _market(plan, manifest)
    _require(re.fullmatch(r"[a-f0-9]{32}", attempt))
    destination = Path(destination)
    _require(re.fullmatch(r"[A-Za-z0-9_]{1,50}\.mq5",destination.name))
    routes, groups = plan["routes"],plan["index"]["groups"]
    session = ultra_session.verify(plan)
    for route in routes:
        ultra_gradient.check(route)
        if route["strategy"] == ultra_ao_ac.KEY:
            ultra_ao_ac.verify(plan, route)
    multi = any("gradient" in route for route in routes)
    if multi:
        _require(plan.get("purpose")=="diagnostic_only" and "study" not in plan,
                 "A carteira multiordem requer um novo ensaio DEMO específico do ciclo.")
    which = {a["priority"]:i for i,group in enumerate(groups) for a in group["actions"]}
    sources = _Sources(None if check_only else destination.parent,_canonical(robots,routes))
    safety = sources.header(_EXECUTOR)
    slots = [sources.owner(i,row,which[i]) for i,row in enumerate(routes)]
    original = (_TEMPLATES / "UltraMarketPortfolio.mq5.tmpl").read_bytes()
    if multi:
        original = ultra_gradients.adapt_host(original.decode("utf-8-sig"),sources.header(_RISK),_replace).encode()
    if session:
        marker = "bool UltraReconcile(string &reason)"
        gate = """string UltraInitial(const MqlTick &tick)
{
   string reason=UltraAdmission(tick);
   if(reason!="")return reason;
   MqlDateTime clock;
   if(!TimeToStruct((datetime)(tick.time_msc/1000),clock))return "ultra:cotacao";
   if(clock.day_of_week<1 || clock.day_of_week>5 || clock.hour<9 || clock.hour>=17)
      return "ultra:fora_da_janela";
   return "";
}

"""
        original = _replace(original.decode("utf-8-sig"),marker,gate+marker).encode()
    closure = digest(dict(reference=sources.originals,generated=sources.files,host_template=sha256(original).hexdigest()))
    profile = dict(market=market, modules=slots, source_closure_sha256=closure,
                   canonical_files=sources.originals, portfolio_cap_pct=plan["cap_pct"])
    preset = dict(schema=portfolio.SCHEMA,version=1,profile=profile,policy=plan)
    preset["preset_sha256"] = digest(preset)
    document = encoded(preset).encode("utf-8")
    fingerprint = sha256(document).hexdigest()
    _require(0 < len(document) <= 8388608)
    coverage = manifest["coverage"]
    binding = digest([manifest["manifest_hash"], preset["preset_sha256"],fingerprint,attempt])
    window = dict(start_msc=plan["start_msc"],last_msc=coverage["last_msc"],ticks=coverage["rows"])
    execution = dict(ultra7=dict(filter_hours=bool(session),hours=plan["hours"],max_spread_points=0, plan_sha256=digest(plan),
                                 deposit_cents=plan["deposit_cents"],leverage=plan["leverage"]),
                     account_currency=market["account"]["currency"], package_sha256=fingerprint, package_size=len(document),
                     package_name=f"MT5XUltraPreset_{binding}.json")
    budgets = ";".join(f"{row['magic']}={row['inputs']['InpRiskPct']}" for row in slots)
    includes, init, ticks, settlement = [], [], [], []
    for i, row in enumerate(slots):
        includes.append(f'CHDKPortfolioRiskGuard owner_{i};\n#include "{row["include"]}"')
        init.append(f'''   if(U{i}_OnInit()!=INIT_SUCCEEDED ||
      !UltraBind(owner_{i},U{i}_g_exec,{row["magic"]},"{row["key"]}",
                "{row["preset_sha256"]}","{row["inputs_sha256"]}")) return INIT_FAILED;
   UltraRules({row["magic"]},U{i}_g_rules.target_r,U{i}_g_rules.partial_r,U{i}_g_rules.partial_fraction,
              U{i}_g_rules.breakeven_after_partial,U{i}_g_rules.trailing_atr,U{i}_g_rules.max_bars,U{i}_g_rules.eod_exit);''')
        if "gradient_preset" in row:
            ext = row["gradient_preset"]
            init.append(ultra_gradients.configure(i,row["magic"],ext["method"]))
            init.append(f'   ug[{i}].budget={ext["risk_bp"]};\n'
                        f'   if(U{i}_g_rules.partial_r>0)return INIT_PARAMETERS_INCORRECT;')
            if routes[i]["strategy"] == ultra_ao_ac.KEY:
                init.append(f"   ug[{i}].duration_ms={ultra_ao_ac.DURATION_MS};")
            ticks.append(f"   UGSync(ug[{i}],U{i}_g_exec,tick);\n   if(ultra_failed)return;\n"
                         f"   U{i}_OnTick();\n   UGDrive(ug[{i}],U{i}_g_exec,owner_{i},U{i}_g_risk,tick);\n"
                         "   if(ultra_failed)return;")
            settlement.append(f'      UGFinish(ug[{i}],U{i}_g_exec,"fim da fita");')
        else:
            ticks.append(f"   U{i}_OnTick();")
            settlement.append(f'      UltraCloseOwned(U{i}_g_exec,{row["magic"]},"fim da fita");')
    contract = market["specifications"]["current"]
    settings = plan["basis"]["settings"]
    limits = plan["deadlines_us"]
    capture_history = plan.get("purpose")=="diagnostic_only"
    if capture_history:
        execution["history_tape"] = f"MT5XUltraHistory_{binding}.bin"
    template = Template(original.decode("utf-8-sig"))
    sources.write(PurePosixPath(destination.name), template.substitute(
        manifest=manifest["manifest_hash"], binding=binding, start=plan["start_msc"], timeframe=plan["timeframe"],
        end=plan["end_msc"], last=window["last_msc"], tick_count=window["ticks"],
        history_read="UltraHistory();" if capture_history else "",
        closure=closure,safety=safety,cap=_number(plan["cap_pct"]),budgets=budgets,groups=len(groups),
        preset_sha=preset["preset_sha256"],preset_version=1,package_sha=fingerprint,package_length=len(document),
        point=_number(contract["point"]),tick=_number(contract["trade_tick_size"]),
        lot_step=_number(contract["volume_step"]),digits=_number(contract["digits"],integer=True,zero=True),
        symbol=market["symbol"],server=market["data"]["server"],currency=market["account"]["currency"],
        leverage=_number(plan["leverage"],integer=True),check_contract=_compatibility(contract),
        slip=_number(settings["slippage_points"],zero=True),cost=_number(settings["commission_per_lot"],zero=True),
        bar_limit=_number(limits["bar"],integer=True),tick_limit=_number(limits["tick"],integer=True),
        includes="\n".join(includes),init="\n".join(init),ticks="\n".join(ticks),settlement="\n".join(settlement)))
    return dict(manifest_hash=manifest["manifest_hash"], symbol=market["symbol"], binding=binding, tester_model="4",
                journal_schema="bar_v1",latency_schema="upper_us_v1", equity_schema="before_after_cents_v1",
                preset=preset, preset_sha256=preset["preset_sha256"], preset_version=1,
                source_sha256=sources.files[destination.name], source_closure_sha256=closure,
                source_files=sources.files, canonical_files=sources.originals, slots=slots, orders=True,
                slot_risk_pct=plan["risk_pct"], portfolio_cap_pct=float(plan["cap_pct"]),
                window=window,tape=f"MT5XUltraMarket_{binding}.bin", **execution)
