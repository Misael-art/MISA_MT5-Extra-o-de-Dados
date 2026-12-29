"""Reprodução independente dos métodos DEMO a partir das barras, fita e negócios do Tester."""
from bisect import bisect_left
from collections import defaultdict, deque
from decimal import Decimal, ROUND_HALF_UP
from math import floor

from ..composition import partials
from .ultra_grid_audit import require


def _rounded(number):
    return int(Decimal(str(number)).to_integral_value(rounding=ROUND_HALF_UP))


class Book:
    """As barras apontam o sinal. A sequência da fita decide qual cotação tocou a intenção."""

    def __init__(self, owners, rows, data, period, tick, step, check):
        self.owners = owners
        self.data, self.period = data, period
        self.tick, self.step = tick, step
        self.rates = rows["RATE"]
        self.times = [int(row[0]) for row in self.rates]
        self.volatility = {}
        self.partial_actions = defaultdict(list)
        self.observed = defaultdict(dict)
        self.intent = defaultdict(list)
        self.bars = { (int(b[0]),int(b[2])):b for b in rows["BAR"] }
        self.events = defaultdict(list)
        self.ended = {(int(r[0]),int(r[3])):r[-1] for r in rows["GRIDEND"]}
        self.roots = {}
        for row in rows["GRIDFILL"]:
            if int(row[4])==0:
                fields = list(map(int,row))
                key = fields[0],fields[2]
                require(key not in self.roots,"duas raízes no mesmo tick")
                self.roots[key] = fields
        for row in rows.get("GRIDINTENT",()):
            require(int(row[0]) in owners and "operational" in owners[int(row[0])]["gradient_preset"],"participante da intenção")
            self.intent[int(row[0])].append(row)
        for entry in rows["ENTRY"]:
            self.events[int(entry[0])].append(entry)
        for m, owner in owners.items():
            check()
            if operations := owner["gradient_preset"].get("operational"):
                self._verify_intents(m,operations)
                require(all(key[1] in self.observed[m] for key in self.roots if key[0]==m),
                        "raiz sem intenção tocada")

    def bar(self,k):
        return int(self.data[k-1]["time_msc"])//(1000*self.period)*self.period

    def price(self,k,side):
        return round(float(self.data[k-1]["ask" if side>0 else "bid"])/self.tick)

    def atr(self,bar):
        if bar not in self.volatility:
            end = bisect_left(self.times,bar)
            require(end>=1500,"aquecimento do método")
            previous = None
            for _,_,high,low,close,*_ in self.rates[end-1500:end]:
                h, l = float(high),float(low)
                if previous is None:
                    value = h-l
                else:
                    tr = max(h-l,abs(h-previous),abs(l-previous))
                    value = tr*(1/14)+(1-1/14)*value
                previous = float(close)
            self.volatility[bar] = value/self.tick
        return self.volatility[bar]

    def _verify_intents(self,m,ops):
        events = deque(self.events[m])
        recorded = deque(self.intent[m])
        entry = ops["entry"]
        mode, params = entry["mode"],entry["params"]
        last_arm = -1
        while recorded:
            first = recorded[0]
            k,side = int(first[2]),int(first[5])
            require(1<=k<len(self.data) and side in (-1,1),"janela da intenção")
            bar = self.bar(k)
            signal = self.bars.get((m,bar))
            require(bar>last_arm and (k==1 or self.bar(k-1)!=bar) and signal and
                    signal[4 if side>0 else 5]=="1","sinal de entrada")
            last_arm = bar
            if k>1:
                quote = self.price(k-1,side)
            else:
                r = self.rates[bisect_left(self.times,bar)-1]
                quote = round(float(r[4])/self.tick)+(int(r[7]) if side>0 else 0)
            trigger = quote+side*(-1 if mode=="limit" else 1)*int(params.get("distance_points",0))
            back = trigger-side*int(params["return_points"]) if mode=="stop_limit" else 0

            def expect(seq,kind,reference):
                expected = [m,int(self.data[seq-1]["time_msc"]),seq,self.bar(seq),kind,side,reference,trigger,back]
                require(recorded and recorded.popleft()==list(map(str,expected)),"sequência da intenção "+kind)

            expect(k,"arm",quote)
            phase = mode
            while k<=len(self.data):
                if self.bar(k)!=bar:
                    if phase!="return":
                        expect(k,"expiry",0)
                        break
                    bar, phase = self.bar(k),"limit"
                    expect(k,"return",0)
                if k==len(self.data):
                    break
                price = self.price(k,side)
                planned = price if phase=="market_next_open" else back if back and phase=="limit" else trigger
                if phase!="return" and (price-planned)*side*(-1 if phase=="limit" else 1)>=0:
                    if phase=="stop_limit":
                        expect(k,"trigger",price)
                        phase="return"
                    else:
                        expect(k,"touch",price)
                        require(events,"tentativa não registrada")
                        attempt = events.popleft()
                        require(int(attempt[1])==int(self.data[k-1]["time_msc"]) and
                                int(attempt[2])==int(side<0),"preço da tentativa")
                        root = self.roots.get((m,k))
                        require(bool(root)==(attempt[3]=="4"),"confirmação da intenção")
                        if root:
                            require(root[8]==side and root[10]==price and int(attempt[7])==root[7] and
                                    int(attempt[6])==root[6],"negócio da intenção")
                            self.observed[m][k]=(planned,signal)
                        break
                k+=1
        require(not events,"tentativa sem disparo")

    def verify_partials(self, closes):
        """O índice da etapa distingue volumes iguais sem autorizar uma repetição."""
        actual = defaultdict(list)
        for owner,stamp,position,kind,before,amount,after,ok,registered,_ in closes:
            if not kind.startswith("grid_partial_"):
                continue
            require(kind in ("grid_partial_1","grid_partial_2") and ok==registered=="1",
                    "confirmação da etapa parcial")
            try:
                volumes = tuple(Decimal(s) for s in (before,amount,after))
            except ArithmeticError as err:
                raise ValueError("Volume inválido no diário de parciais.") from err
            actual[int(owner),int(position)].append((int(stamp),kind,*volumes))
        require(actual==self.partial_actions, "identidade da etapa parcial")

    def begin(self,root,spec,end,parts,report):
        magic,_,k,cycle,_,_,_,_,side,_,price,_,_,stop,target,*_ = root
        preset = self.owners[magic]["gradient_preset"]
        ops = preset.get("operational")
        if not ops:
            return None
        planned, signal = self.observed[magic][k]
        protect = ops["protection"]["params"]
        mode = ops["profit_exit"]["mode"]
        params = ops["profit_exit"]["params"]
        bar = self.bar(k)
        if protect.get("stop_points"):
            expected = price-side*protect["stop_points"]
        elif protect.get("stop_atr"):
            expected = _rounded(price-side*self.atr(bar)*protect["stop_atr"])
        else:
            expected = _rounded(float(signal[8 if side>0 else 9])/self.tick)
        require(stop==expected,"stop inicial da política")
        risk = (price-stop)*side
        if mode=="strategy_default":
            expected = (price+side*floor(risk*spec["target_milli_r"]/1000+.5)
                        if spec["target_milli_r"] else target)
        elif mode=="fixed_points":
            expected = price+side*params["target_points"]
        elif mode in ("fixed_r","planned_r_v1","postfill_r_v1"):
            base = planned if mode=="planned_r_v1" else price
            expected = _rounded(base+(base-stop)*Decimal(str(params["target_r"])))
        elif mode=="dynamic_atr_v1":
            advance = max(risk*params["minimum_r"], min(risk*params["maximum_r"],self.atr(bar)*params["atr_multiplier"]))
            expected = _rounded(price+side*advance)
        else:
            expected = 0
        require(target==expected,"alvo inicial da política")
        if mode=="time_exit":
            deadline = int(root[1])+params["minutes"]*60000
            require(end==len(self.data) or int(self.data[end-2]["time_msc"])<deadline,"prazo excedido")
            if self.ended[magic,cycle]=="op_time":
                require(int(self.data[end-1]["time_msc"])>=deadline,"saída antecipada por prazo")
        else:
            require(self.ended[magic,cycle]!="op_time","prazo não selecionado")
        report["methods"] = {key:ops[key]["mode"] for key in
                             ("entry","profit_exit","protection","partial_exit_plan")}
        return Cycle(self,root,ops,parts,report,spec.get("partial"))


class Cycle:
    def __init__(self, book, root, ops, parts, report, legacy):
        self.book, self.ops, self.root, self.report = book,ops,root,report
        self.parts = deque(() if legacy else parts)
        self.schedule = partials.stages(ops["partial_exit_plan"])
        self.units = {}
        self.step = book.step
        self.stage = 0
        self.d = root[8]
        self.risk = abs(root[10]-root[13])
        self.initial_bar = book.bar(root[2])

    @property
    def override(self):
        return self.ops["profit_exit"]["mode"]!="strategy_default"

    def mean(self,filled):
        total = sum(self.units[r[5]] for r in filled)
        aggregate = sum(r[10]*self.units[r[5]] for r in filled)
        return (aggregate+(total-1 if self.d>0 else 0))//total

    def _reduce(self,k,mark,mean,target,filled):
        while self.stage<len(self.schedule):
            step = self.schedule[self.stage]
            level = _rounded(mean+self.d*self.risk*Decimal(str(step["trigger_r"])))
            if ((level-mean)*self.d<=0 or (mark-level)*self.d<0 or
                    target and (target-level)*self.d<=0):
                return
            volumes = [self.units[row[5]]*self.step for row in filled]
            try:
                if step["mode"]==1:
                    takes = partials.basket_lots(volumes,step["quantity"],self.step,self.step)
                else:
                    takes = [partials.reduction(row[11]*self.step,volume,step,self.step,
                                                row[11]*self.step,self.step) for row,volume in zip(filled,volumes)]
            except ValueError:
                return
            for row,value in zip(filled,takes):
                if not value:
                    continue
                pos = row[5]
                before = self.units[pos]
                take = int(Decimal(str(value))/self.step)
                expected = (k,pos,before,take,before-take,mark)
                require(self.parts and self.parts.popleft()==expected,"parcial por etapa")
                self.book.partial_actions[self.root[0],pos].append((
                    int(self.book.data[k-1]["time_msc"]), "grid_partial_"+str(self.stage+1),
                    before*self.step, take*self.step, (before-take)*self.step))
                self.units[pos] -= take
                self.report["partial_tickets"] = self.report.get("partial_tickets",0)+1
            if self.stage==0:
                self.report["partial_cycles"] = self.report.get("partial_cycles",0)+1
            self.stage += 1
            self.report["partial_stages"] = self.report.get("partial_stages",0)+1

    def _protection(self,k,mean):
        """Preço conhecido no fechamento anterior, sem usar extrema da barra corrente."""
        policy = self.ops["protection"]
        mode, p = policy["mode"],policy["params"]
        book, d, origin = self.book,self.d,self.root[10]
        bar = book.bar(k)
        if mode in ("strategy_default","fixed_points") or bar==book.bar(k-1):
            return
        mark = book.price(k-1,-d)
        advance = (mark-mean)*d
        if mode=="stepped_points_v1":
            gain = (mark-origin)*d
            trigger,step = int(p["trigger_points"]),int(p["step_points"])
            if gain<trigger:
                return
            level = origin+d*(trigger+(gain-trigger)//step*step-p["distance_points"])
        elif mode=="managed_v1":
            if p["breakeven_trigger_r"] and advance>=Decimal(str(p["breakeven_trigger_r"]))*self.risk:
                yield mean,"op_be"
            if not p["trailing_mode"] or advance<Decimal(str(p["trailing_trigger_r"]))*self.risk:
                return
            delta = p["trailing_points"] if p["trailing_mode"]==1 else book.atr(bar)*p["trailing_atr"]
            level = _rounded(mark-d*delta)
        elif mode=="break_even":
            if advance>=p["trigger_points"]:
                yield mean,"op_be"
            return
        elif mode in ("signal_guard","trailing_barras"):
            n = p.get("period",1)
            end = bisect_left(book.times,bar)
            if end-n<bisect_left(book.times,self.initial_bar) or n>1500:
                return
            rates = book.rates[end-n:end]
            level = _rounded((min(float(b[3]) for b in rates) if d>0 else max(float(b[2]) for b in rates))/book.tick)
            if mode=="signal_guard":
                level -= d*p["offset_points"]
            elif d<0:
                level += book.price(k-1,1)-book.price(k-1,-1)
        elif mode=="trailing_points":
            level = mark-d*p["distance_points"]
        elif mode=="trailing_atr":
            level = _rounded(mark-d*book.atr(bar)*p["atr_multiplier"])
        else:
            raise ValueError("Proteção operacional não reconhecida pelo auditor.")
        if (mark-level)*d>0:
            yield int(level),"op_protect"

    def observe(self,k,end,filled,mark,stop,target,ready,moves):
        observed = [(level,why) for level,why in moves if why.startswith("op_")]
        if not filled or (k==end and not observed and not self.parts):
            require(not observed,"alteração antes da raiz")
            return False
        for row in filled:
            self.units.setdefault(row[5],row[11])
        before = self.stage
        levels = []
        if before<len(self.schedule) and (k<end or self.parts and self.parts[0][0]==k):
            mean = self.mean(filled)
            self._reduce(k,mark,mean,target,filled)
            if self.stage>before and self.ops["partial_exit_plan"]["params"]["breakeven_after_confirmation"]:
                levels.append((mean,"op_partial"))
        if k<end or any(why!="op_partial" for _,why in observed):
            if self.book.bar(k)!=self.book.bar(k-1):
                levels.extend(self._protection(k,self.mean(filled)))
        expected = []
        for level,why in levels:
            if (level-stop)*self.d>0 and ready(level):
                expected.append((level,why))
                stop = level
        require(expected==observed,"proteção operacional por tick")
        return self.stage>0


def detail(cycles, plan, grid, rows):
    """Distinguir a política escolhida do que efetivamente foi acionado na fita."""
    from collections import Counter
    from ..composition.gradient_options import LABELS
    actors = {r["magic"]:r for r in plan["routes"] if r.get("gradient_preset",{}).get("operational")}
    if not actors:
        return
    counts = defaultdict(Counter)
    moves = defaultdict(Counter)
    names = {"grid_anchor":"Reancoragem", "grid_pyramid":"Entrada anterior",
             "move_guard":"Guarda do Expert", "trailing":"Trailing do Expert",
             "op_be":"Break-even", "op_partial":"Break-even após parcial",
             "op_protect":"Proteção da revisão"}
    for event in rows.get("GRIDMOVE", ()):
        owner, reason = int(event[0]), event[-1]
        if owner in actors:
            require(reason in names, "origem de ajuste de stop")
            moves[owner][names[reason]] += 1
    for row in rows["GRIDINTENT"]:
        counts[int(row[0])][row[4]] += 1
    for row in cycles["rows"]:
        owner = row["owner"]
        if owner not in actors:
            continue
        route = actors[owner]
        config = route["gradient_preset"]["operational"]
        proof = grid["participants"][str(owner)]
        events = counts[owner]
        refused = events["touch"]-row["cycles"]
        outstanding = events["arm"]-events["touch"]-events["expiry"]
        require(refused>=0 and 0<=outstanding<=1 and row["cycles"]==proof["cycles"] and
                row["preset"]==route["gradient_preset"]["signature"],"resumo de intenções")
        require(sum(moves[owner].values())==proof["moves"], "total de ajustes de stop")
        row.update(protection_by_reason=dict(moves[owner]), reduced_tickets=proof.get("partial_tickets",0),
                   methods={key:LABELS[key][config[key]["mode"]] for key in
                    ("entry","profit_exit","protection","partial_exit_plan")},
                   priority=route["priority"], armed=events["arm"], touched=events["touch"],
                   expired=events["expiry"], pending=outstanding, refused=refused,
                   reductions=proof.get("partial_stages",proof.get("partial_cycles",0)),
                   protection_changes=proof["moves"])
