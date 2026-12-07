"""Aba "Régua de risco" do dashboard do ativo: níveis de 0 a 10 para a carteira e para cada Expert.

A régua mostra, sobre os livros conciliados da carteira, o que cada escolha faria: quanto cada Expert arrisca, quando
ele para sozinho (os outros seguem) e quando a carteira inteira para. O nível 10 é o risco usado hoje; acima disso o
sistema quebra, então a régua não passa dele.
"""
import tkinter as tk
from tkinter import ttk

import matplotlib.dates as mdates
import pandas as pd

from mt5_extracao.laboratory import campaign_presets, risk_policy
from mt5_extracao.ui.charts import Chart, money, plain, style_axis
from mt5_extracao.ui.theme import fmt_int, fmt_num
from mt5_extracao.ui.visual_tokens import TYPOGRAPHY

INTRO = ("Arraste a régua da carteira e, se quiser, a de cada Expert. 0 = parado; 10 = o risco usado hoje (acima "
         "disso o sistema quebra). Cada Expert para sozinho ao perder o seu limite e os outros seguem; a carteira "
         "inteira só para no limite da conta. O efeito abaixo é simulado nos livros conciliados desta carteira.")
ZONES = ((0, 3, "good", "Conservador"), (3, 7, "warn", "Moderado"), (7, 10, "bad", "Agressivo"))
STEP = 0.5


def _snap(value):
    return round(float(value) / STEP) * STEP


class RiskRulerView:
    def __init__(self, parent, ui, names):
        self.ui, self.names = ui, names
        self.group = self.symbol = None
        self.members, self.books, self.capital, self.baseline = [], [], 0.0, None
        self.portfolio = tk.DoubleVar(value=10.0)
        self.experts = {}           # robô → dict(var, auto, scale, value, limits)
        self.frame = ttk.Frame(parent, padding=8)
        ttk.Label(self.frame, text=INTRO, style="Page.Muted.TLabel", justify=tk.LEFT,
                  wraplength=980).pack(fill=tk.X, pady=(0, 8))
        body = ttk.Frame(self.frame)
        body.pack(fill=tk.BOTH, expand=True)
        body.columnconfigure(1, weight=1)
        body.rowconfigure(0, weight=1)
        controls = ttk.Frame(body, style="Card.TFrame", padding=10)
        controls.grid(row=0, column=0, sticky="nsw", padx=(0, 10))
        ttk.Label(controls, text="Carteira (disjuntor da conta)", style="Heading.TLabel").pack(anchor="w")
        row = ttk.Frame(controls, style="Surface.TFrame")
        row.pack(fill=tk.X, pady=(4, 0))
        ttk.Scale(row, from_=0, to=10, variable=self.portfolio, length=230,
                  command=lambda _value: self._moved()).pack(side=tk.LEFT)
        self.portfolio_value = ttk.Label(row, style="Value.TLabel", width=5, anchor="e")
        self.portfolio_value.pack(side=tk.LEFT, padx=(8, 0))
        self.ruler = tk.Canvas(controls, height=64, width=300, highlightthickness=0,
                               background=ui.theme.colors["surface"])
        self.ruler.pack(fill=tk.X, pady=(6, 2))
        self.portfolio_limits = ttk.Label(controls, style="Muted.TLabel", justify=tk.LEFT, wraplength=300)
        self.portfolio_limits.pack(anchor="w")
        ttk.Separator(controls).pack(fill=tk.X, pady=8)
        ttk.Label(controls, text="Experts (parada individual)", style="Heading.TLabel").pack(anchor="w")
        self.expert_rows = ttk.Frame(controls, style="Surface.TFrame")
        self.expert_rows.pack(fill=tk.X)
        buttons = ttk.Frame(controls, style="Surface.TFrame")
        buttons.pack(fill=tk.X, pady=(10, 0))
        self.save_button = ttk.Button(buttons, text="Gravar régua", command=self._save, state="disabled")
        self.save_button.pack(side=tk.LEFT)
        ttk.Button(buttons, text="Voltar à sugestão", command=self._suggest).pack(side=tk.LEFT, padx=(6, 0))
        self.saved = ttk.Label(controls, style="Muted.TLabel", justify=tk.LEFT, wraplength=300)
        self.saved.pack(anchor="w", pady=(6, 0))
        result = ttk.Frame(body)
        result.grid(row=0, column=1, sticky="nsew")
        cards = ttk.Frame(result)
        cards.pack(fill=tk.X)
        self.cards = {}
        for column, (key, title) in enumerate((("today", "Hoje, sem régua"), ("ruled", "Com a régua"))):
            cards.columnconfigure(column, weight=1, uniform="card")
            box = ttk.Frame(cards, style="Selected.Card.TFrame" if key == "ruled" else "Card.TFrame", padding=8)
            box.grid(row=0, column=column, sticky="nsew", padx=(0 if column == 0 else 10, 0))
            ttk.Label(box, text=title, style="Heading.TLabel").pack(anchor="w")
            value = ttk.Label(box, text="—", style="Value.TLabel")
            value.pack(anchor="w")
            detail = ttk.Label(box, style="Muted.TLabel", justify=tk.LEFT, wraplength=420)
            detail.pack(anchor="w", fill=tk.X)
            self.cards[key] = (value, detail)
        self.chart = Chart(result, ui.theme, height=1.9)
        self.chart.widget.pack(fill=tk.BOTH, expand=True, pady=(8, 4))
        self.story = tk.Text(result, height=5, wrap="word", state="disabled", relief="flat", font="TkDefaultFont",
                             background=ui.theme.colors["surface"], foreground=ui.theme.colors["ink"])
        self.story.pack(fill=tk.X)
        filters = ttk.Frame(result, style="Card.TFrame", padding=8)
        filters.pack(fill=tk.X, pady=(8, 0))
        self.lines = []
        ttk.Label(filters, text="Filtros contra quebras · passe o mouse para ver a evidência (só valem após procura, "
                                "validação e reserva)",
                  style="Heading.TLabel").pack(anchor="w")
        grid = ttk.Frame(filters, style="Surface.TFrame")
        grid.pack(fill=tk.X)
        grid.columnconfigure((0, 1), weight=1, uniform="filter")
        for index, item in enumerate(risk_policy.FILTERS):
            tone = {"adotado": "Good", "reprovado": "Bad", "observado": "Warn"}.get(item["status"], "Surface")
            line = ttk.Frame(grid, style="Surface.TFrame")
            line.grid(row=index // 2, column=index % 2, sticky="nw", pady=1, padx=(0, 10))
            ttk.Label(line, text=risk_policy.FILTER_STATUSES[item["status"]], style=f"{tone}.TLabel", width=22
                      ).pack(side=tk.LEFT, anchor="n")
            ttk.Label(line, text=item["name"], style="Surface.TLabel", wraplength=270, justify=tk.LEFT
                      ).pack(side=tk.LEFT, fill=tk.X)
            for widget in (line, *line.winfo_children()):
                widget.bind("<Enter>", lambda _event, row=item: self._story(
                    [f"{row['name']} — {risk_policy.FILTER_STATUSES[row['status']]}", row["evidence"]]))
                widget.bind("<Leave>", lambda _event: self._story(self.lines))
        self._clear("Escolha uma campanha e um ativo para usar a régua.")

    # --- dados ------------------------------------------------------------------------------------------------------

    def set_group(self, group, symbol=None):
        self.group, self.symbol = group, symbol
        if not group or len((group.get("experimental") or {}).get("members", ())) < 1:
            self._clear("Esta carteira ainda não tem Experts com livro conciliado.")
            return
        self._clear("Lendo os livros da carteira…")
        db = self.ui.app.db_manager

        def load():
            members, books, capital = campaign_presets.ruler_books(db, group)
            return members, books, capital, risk_policy.load(db, symbol) if symbol else None

        def done(result, error):
            if self.group is not group:
                return
            if error:
                self._clear(str(error))
                return
            self.members, self.books, self.capital, saved = result
            self.baseline = campaign_presets.simulate(self.members, self.books, self.capital)
            self._build_rows(saved)
            self.save_button.state(["!disabled"] if symbol else ["disabled"])
            self.saved.configure(text="Régua gravada para " + symbol + "." if saved else
                                 "Sem régua gravada: valem as sugestões.")
            self._moved()

        self.ui.run_bg(load, done)

    def _clear(self, note):
        self.members, self.books, self.baseline = [], [], None
        for child in self.expert_rows.winfo_children():
            child.destroy()
        self.experts = {}
        for value, detail in self.cards.values():
            value.configure(text="—")
            detail.configure(text="")
        self.chart.message(note)
        self._story([])
        self.save_button.state(["disabled"])

    def _robots(self):
        return list(dict.fromkeys(item["robot"] for item in self.members))

    def _build_rows(self, saved):
        for child in self.expert_rows.winfo_children():
            child.destroy()
        self.experts = {}
        if saved:
            self.portfolio.set(saved["portfolio"])
        chosen = (saved or {}).get("experts", {})
        for robot in self._robots():
            row = ttk.Frame(self.expert_rows, style="Surface.TFrame")
            row.pack(fill=tk.X, pady=(6, 0))
            head = ttk.Frame(row, style="Surface.TFrame")
            head.pack(fill=tk.X)
            ttk.Label(head, text=self._name(robot), style="Surface.TLabel", font=self.ui.theme.font_bold
                      ).pack(side=tk.LEFT)
            auto = tk.BooleanVar(value=robot not in chosen)
            ttk.Checkbutton(head, text="sugestão", variable=auto, command=self._moved).pack(side=tk.RIGHT)
            value = ttk.Label(head, style="Surface.TLabel", width=5, anchor="e", font=self.ui.theme.font_bold)
            value.pack(side=tk.RIGHT, padx=(0, 8))
            var = tk.DoubleVar(value=chosen.get(robot, 0.0))
            scale = ttk.Scale(row, from_=0, to=10, variable=var, length=290,
                              command=lambda _value, flag=auto: (flag.set(False), self._moved()))
            scale.pack(anchor="w")
            limits = ttk.Label(row, style="Muted.TLabel", justify=tk.LEFT, wraplength=300)
            limits.pack(anchor="w")
            self.experts[robot] = dict(var=var, auto=auto, scale=scale, value=value, limits=limits)

    def _levels(self):
        portfolio = _snap(self.portfolio.get())
        chosen = {robot: min(_snap(row["var"].get()), portfolio) for robot, row in self.experts.items()
                  if not row["auto"].get()}
        return dict(portfolio=portfolio, experts=chosen)

    # --- interação --------------------------------------------------------------------------------------------------

    def _moved(self):
        if not self.members:
            return
        levels = self._levels()
        self.portfolio.set(levels["portfolio"])
        result = campaign_presets.simulate(self.members, self.books, self.capital, levels)
        policy = result["policy"]
        account = policy["portfolio"]
        self.portfolio_value.configure(text=fmt_num(account["level"], 1))
        self.portfolio_limits.configure(text=(
            "Carteira parada: nenhuma entrada." if account["level"] <= 0 else
            f"Para tudo ao perder {fmt_num(account['drawdown_pct'], 1, '%')} da conta, "
            f"{fmt_num(account['daily_pct'], 1, '%')} no dia ou {fmt_num(account['weekly_pct'], 1, '%')} na semana."))
        for robot, row in self.experts.items():
            limits = policy["experts"][robot]
            row["var"].set(limits["level"])
            row["value"].configure(text=fmt_num(limits["level"], 1))
            row["limits"].configure(text=(
                "Parado." if limits["level"] <= 0 else
                f"{fmt_num(limits['risk_pct'], 2, '%')} por operação · para em "
                f"{fmt_num(limits['drawdown_pct'], 1, '%')} ({money(self.capital * limits['drawdown_pct'] / 100)}) "
                f"· dia {fmt_num(limits['daily_pct'], 1, '%')}"))
        self._draw_ruler(policy)
        self._cards(result)
        self._draw(result)
        self.lines = self._events(result)
        self._story(self.lines)

    def _suggest(self):
        for row in self.experts.values():
            row["auto"].set(True)
        self._moved()

    def _save(self):
        if not self.symbol or not self.members:
            return
        levels = self._levels()
        risk_policy.save(self.ui.app.db_manager, self.symbol, levels["portfolio"], levels["experts"])
        self.saved.configure(text=f"Régua gravada para {self.symbol}. O próximo passe nativo da carteira usa estes "
                                  "limites (laboratory champion-portfolio --risk-policy).")

    # --- desenho ----------------------------------------------------------------------------------------------------

    def _draw_ruler(self, policy):
        canvas, c = self.ruler, self.ui.theme.colors
        canvas.delete("all")
        width = max(int(canvas.winfo_width()), 300)
        left, right, top, bottom = 12, width - 12, 14, 30
        span = right - left
        x = lambda level: left + span * level / 10
        for start, end, color, label in ZONES:
            canvas.create_rectangle(x(start), top, x(end), bottom, fill=c[color], outline="", stipple="gray50")
            canvas.create_text((x(start) + x(end)) / 2, bottom + 9, text=label, fill=c["ink2"],
                               font=("TkDefaultFont", 8))
        for level in range(11):
            canvas.create_line(x(level), bottom, x(level), bottom - (6 if level % 5 else 10), fill=c["ink2"])
        canvas.create_text(left, top - 8, text="0 = parado", anchor="w", fill=c["ink2"], font=("TkDefaultFont", 8))
        canvas.create_text(right - 14, top - 8, text="10 = risco de hoje", anchor="e", fill=c["ink2"],
                           font=("TkDefaultFont", 8))
        account = policy["portfolio"]["level"]
        canvas.create_polygon(x(account) - 7, top - 9, x(account) + 7, top - 9, x(account), top,
                              fill=c["ink"], outline="")
        for row in policy["experts"].values():
            canvas.create_oval(x(row["level"]) - 4, bottom + 18, x(row["level"]) + 4, bottom + 26,
                               fill=c["accent"], outline=c["surface"])

    def _cards(self, result):
        for key, data in (("today", self.baseline), ("ruled", result)):
            value, detail = self.cards[key]
            full = data["full"]
            value.configure(text=("+" if full["net"] > 0 else "") + money(full["net"]))
            blocked = data["blocked_by_account_limits"]
            lines = [f"{fmt_int(data['accepted'])} operações · queda {fmt_num(full['max_drawdown_pct'] * 100, 1, '%')}",
                     "Reserva " + money(data["measures"]["holdout"]["net"]) + f" ({data['measures']['holdout']['n']})"]
            if blocked:
                lines.append("Bloqueios: " + " · ".join(f"{name} {count}" for name, count in sorted(blocked.items())))
            if data.get("stopped_experts"):
                lines.append("Pararam sozinhos: " + ", ".join(self._run_name(ident) for ident in data["stopped_experts"]))
            detail.configure(text="\n".join(lines))

    def _draw(self, result):
        chart, c = self.chart, self.ui.theme.colors
        chart.clear()
        ax = chart.figure.add_subplot(111)
        style_axis(ax, self.ui.theme, None, grid_axis="y")
        for data, label, color, width in ((self.baseline, "Hoje, sem régua", c["ink2"], 1.2),
                                          (result, "Com a régua", c["accent"], 2.2)):
            if data["curve"]:
                times, values = zip(*data["curve"])
                ax.plot(pd.to_datetime(list(times)), values, color=color, linewidth=width,
                        label=plain(f"{label} ({money(values[-1] - self.capital)})"))
        ax.axhline(self.capital, color=c["axis"], linewidth=0.8)
        floor = self.capital * (1 - result["policy"]["portfolio"]["drawdown_pct"] / 100)
        ax.axhline(floor, color=c["bad"], linewidth=0.8, linestyle=(0, (4, 3)))
        ax.annotate("disjuntor da carteira", (0, floor), xycoords=("axes fraction", "data"), xytext=(4, 3),
                    textcoords="offset points", color=c["bad"], fontsize=TYPOGRAPHY["chart_tick"])
        for ident, when in result.get("stopped_at", {}).items():
            moment = pd.Timestamp(when)
            ax.axvline(moment, color=c["warn"], linewidth=0.9, linestyle=(0, (2, 2)))
            ax.annotate(plain(self._run_name(ident)), (moment, 1), xycoords=("data", "axes fraction"),
                        rotation=90, va="top", ha="right", color=c["warn"], fontsize=TYPOGRAPHY["chart_tick"])
        legend = ax.legend(fontsize=TYPOGRAPHY["chart_tick"], frameon=False, loc="lower left",
                           bbox_to_anchor=(0, 1.0), ncol=2, borderaxespad=0.2)
        for text in legend.get_texts():
            text.set_color(c["ink2"])
        locator = mdates.AutoDateLocator(maxticks=8)
        ax.xaxis.set_major_locator(locator)
        ax.xaxis.set_major_formatter(mdates.ConciseDateFormatter(locator, formats=["%Y", "%m/%Y", "%d/%m", "%H:%M",
                                                                                   "%H:%M", "%S"]))
        chart.draw()

    def _events(self, result):
        """A história da régua: o que significa cada limite e o que aconteceria nos livros desta carteira."""
        lines = risk_policy.explain(result["policy"], self.capital, self._name)
        for ident, when in sorted(result.get("stopped_at", {}).items(), key=lambda item: item[1]):
            share = result["contribution"][ident]
            lines.append(f"{pd.Timestamp(when):%d/%m/%Y}: {self._run_name(ident)} atingiu a própria parada e ficou "
                         f"de fora até a liberação manual (resultado até ali {money(sum(share.values()))}); os outros "
                         "seguiram.")
        today = self.baseline["full"]["max_drawdown_pct"] * 100
        limit = result["policy"]["portfolio"]["drawdown_pct"]
        lines.append(f"Sem a régua, a pior queda destes livros foi {fmt_num(today, 1, '%')} "
                     f"({'acima' if today >= limit else 'abaixo'} do disjuntor da carteira em "
                     f"{fmt_num(limit, 1, '%')}). Livros fechados: perdas em aberto no MT5 podem antecipar as paradas.")
        return lines

    def _story(self, lines):
        self.story.configure(state="normal")
        self.story.delete("1.0", "end")
        self.story.insert("1.0", "\n".join(lines))
        self.story.configure(state="disabled")

    def _name(self, robot):
        return self.names.get(robot, robot.split(":", 1)[-1])

    def _run_name(self, ident):
        item = next((item for item in self.members if item["run_id"] == ident), None)
        return f"{self._name(item['robot'])} {item['timeframe']}" if item else ident[:8]
