"""Aba "Curadoria" do dashboard do ativo: o resultado dos Experts em faixas alinhadas com o mercado e os indicadores.

Cada faixa é um gráfico no mesmo eixo de tempo. As colunas em que a faixa sai da curva (desvio robusto em relação
aos períodos anteriores) ganham uma faixa semitransparente só naquela linha, para que as coincidências com perdas e
ganhos apareçam sem poluir. A tabela mostra as relações medidas na procura e na validação, separadas; clicar numa
linha da tabela põe aquele indicador sozinho contra o resultado. É estudo: nada aqui bloqueia entradas.
"""
import tkinter as tk
from collections import Counter
from tkinter import ttk

import matplotlib.dates as mdates
import pandas as pd

from mt5_extracao.laboratory import species_curation as curation
from mt5_extracao.ui.charts import Chart, plain, style_axis
from mt5_extracao.ui.theme import fmt_num, scrolled_tree
from mt5_extracao.ui.visual_tokens import TYPOGRAPHY

INTRO = ("Curadoria de espécies: cada Expert é uma espécie, e aqui se vê em que mercado ela ganha ou perde. As faixas "
         "dividem o mesmo tempo; uma coluna colorida marca um desvio (o valor saiu da faixa típica dos períodos "
         "anteriores). Procure colunas que se repetem nas perdas fortes. Só o período ANTERIOR pode antecipar uma "
         "entrada; uma ideia vira filtro somente depois de procura, validação e reserva.")
DEFAULT_LANES = ("price", "atr", "bb_width", "kc_width", "squeeze", "volume", "adx")
FOCUS_ALL = "Todas as faixas marcadas"
TIMEFRAMES = {"D1": "1D", "H4": "4h", "H1": "1h"}


class CurationView:
    def __init__(self, parent, ui, names):
        self.ui, self.names = ui, names
        self.group = self.symbol = None
        self.data, self.request = None, None
        self.frame = ttk.Frame(parent, padding=8)
        ttk.Label(self.frame, text=INTRO, style="Page.Muted.TLabel", justify=tk.LEFT,
                  wraplength=1000).pack(fill=tk.X, pady=(0, 6))
        controls = ttk.Frame(self.frame)
        controls.pack(fill=tk.X)
        ttk.Label(controls, text="Estudar").pack(side=tk.LEFT)
        self.choice = ttk.Combobox(controls, state="readonly", width=30)
        self.choice.pack(side=tk.LEFT, padx=(4, 12))
        ttk.Label(controls, text="Agrupar gráfico em").pack(side=tk.LEFT)
        self.timeframe = ttk.Combobox(controls, state="readonly", width=5, values=list(TIMEFRAMES))
        self.timeframe.set("H4")
        self.timeframe.pack(side=tk.LEFT, padx=(4, 12))
        ttk.Label(controls, text="Desvio a partir de").pack(side=tk.LEFT)
        self.threshold = tk.DoubleVar(value=curation.THRESHOLD)
        ttk.Spinbox(controls, from_=1.0, to=5.0, increment=0.5, width=5, textvariable=self.threshold,
                    command=self._load).pack(side=tk.LEFT, padx=(4, 12))
        ttk.Label(controls, text="Foco").pack(side=tk.LEFT)
        self.focus = ttk.Combobox(controls, state="readonly", width=30)
        self.focus.pack(side=tk.LEFT, padx=(4, 12))
        self.holdout = tk.BooleanVar(value=False)
        ttk.Checkbutton(controls, text="Mostrar reserva (gasta o teste cego)", variable=self.holdout,
                        command=self._load).pack(side=tk.LEFT)
        for box, action in ((self.choice, self._load), (self.timeframe, self._load), (self.focus, self._draw)):
            box.bind("<<ComboboxSelected>>", lambda _event, run=action: run())
        picks = ttk.Frame(self.frame)
        picks.pack(fill=tk.X, pady=(6, 0))
        ttk.Label(picks, text="Faixas").pack(side=tk.LEFT, padx=(0, 6))
        self.picked = {}
        for key in curation.ORIGINAL_LANES:
            label, _unit, hint = curation.LANES[key]
            var = tk.BooleanVar(value=key in DEFAULT_LANES)
            ttk.Checkbutton(picks, text=label.split(" (")[0], variable=var, command=self._draw).pack(side=tk.LEFT)
            self.picked[key] = var
        self.focus.configure(values=[FOCUS_ALL] + [label for label, _unit, _hint in curation.LANES.values()])
        self.focus.set(FOCUS_ALL)
        panes = ttk.Panedwindow(self.frame, orient=tk.VERTICAL)
        panes.pack(fill=tk.BOTH, expand=True, pady=(6, 0))
        top = ttk.Frame(panes)
        self.chart = Chart(top, ui.theme, height=5.2)
        self.chart.widget.pack(fill=tk.BOTH, expand=True)
        panes.add(top, weight=4)
        bottom = ttk.Frame(panes)
        self.note = ttk.Label(bottom, style="Page.Muted.TLabel", justify=tk.LEFT, wraplength=1000)
        self.note.pack(fill=tk.X, pady=(4, 4))
        columns = ("Faixa", "P: corr. mesmo", "P: corr. anterior", "P: desvio nas perdas", "V: corr. mesmo",
                   "V: corr. anterior", "V: desvio nas perdas", "Repete na procura (P) e na validação (V)")
        frame, self.table = scrolled_tree(bottom, columns, (200, 100, 110, 150, 100, 110, 150, 330), height=6,
                                          xscroll=True)
        frame.pack(fill=tk.BOTH, expand=True)
        c = ui.theme.colors
        self.table.tag_configure("consistent", background=c["select"], font=ui.theme.font_bold)
        self.table.bind("<<TreeviewSelect>>", self._pick_row)
        panes.add(bottom, weight=2)
        self.chart.message("Escolha uma campanha e um ativo para a curadoria.")

    # --- dados ------------------------------------------------------------------------------------------------------

    def set_group(self, group, symbol=None):
        self.group, self.symbol, self.data = group, symbol, None
        self.table.delete(*self.table.get_children())
        if not group or not (group.get("experimental") or {}).get("members"):
            self.choice.configure(values=[])
            self.chart.message("Esta carteira ainda não tem Experts com livro conciliado.")
            return
        self.choices = {label: key for key, label in curation.choices(group, self._name)}
        self.choices["Todos os timeframes testados"] = "todos"
        self.choice.configure(values=list(self.choices))
        self.choice.set(next(iter(self.choices)))
        self.chart.message("Lendo os livros e o M1 do ativo…")
        self._load()

    def _load(self):
        if not self.group:
            return
        group, symbol = self.group, self.symbol
        scope = self.choices.get(self.choice.get())
        members = curation.selection(group, scope)
        period, holdout = TIMEFRAMES[self.timeframe.get()], self.holdout.get()
        try:
            threshold = float(self.threshold.get())
        except (tk.TclError, ValueError):
            threshold = curation.THRESHOLD
        token = self.request = object()
        db = self.ui.app.db_manager

        def done(data, error):
            if token is not self.request or self.group is not group:
                return
            if error:
                self.data = None
                self.chart.message(str(error))
                return
            self.data = data
            self._fill_table()
            self._draw()

        def work():
            data = curation.build(db, symbol, group, members, curation.study_books(db, group, members),
                                  period=period, threshold=threshold, holdout=holdout)
            counts = Counter(item["timeframe"] for item in members)
            unit = "testes" if scope in ("vencedores", "perdedores") else "instâncias"
            data["composition"] = f"{len(members)} {unit} em " + " · ".join(
                f"{tf} × {counts[tf]}" for tf in sorted(counts, key=curation.timeframe_key))
            return data

        self.ui.run_bg(work, done)

    # --- desenho ----------------------------------------------------------------------------------------------------

    def _lanes(self):
        focus = self.focus.get()
        lanes = self.data["lanes"]
        if focus != FOCUS_ALL:
            return [lane for lane in lanes if lane["label"] == focus]
        return [lane for lane in lanes if lane["key"] in self.picked and self.picked[lane["key"]].get()]

    def _draw(self):
        if not self.data:
            return
        data, chart, c = self.data, self.chart, self.ui.theme.colors
        lanes = self._lanes()
        times = pd.to_datetime(data["times"])
        if len(times) == 0:
            chart.message("Sem períodos com negociação nesta janela.")
            return
        chart.clear()
        rows = len(lanes) + 1
        axes = chart.figure.subplots(rows, 1, sharex=True, gridspec_kw=dict(hspace=0.08))
        axes = [axes] if rows == 1 else list(axes)
        width = (times[1] - times[0]) * 0.8 if len(times) > 1 else pd.Timedelta(hours=1)
        half = width / 2 / 0.8
        result = data["result"]
        ax = axes[0]
        style_axis(ax, self.ui.theme, None, grid_axis="y")
        colors = [c["good"] if value > 0 else c["bad"] if value < 0 else c["grid"] for value in result["net"]]
        ax.bar(times, result["net"], width=width, color=colors, linewidth=0)
        for when, flag in zip(times, result["flags"]):
            if flag:
                ax.axvspan(when - half, when + half, color=c["bad"], alpha=0.12, linewidth=0)
        self._label(ax, "Resultado do Expert", f"{sum(result['wins'])} acertos · {sum(result['losses'])} perdas")
        for ax, lane in zip(axes[1:], lanes):
            style_axis(ax, self.ui.theme, None, grid_axis="y")
            values = pd.Series(lane["values"], index=times, dtype=float)
            ax.plot(times, values, color=c["ink2"], linewidth=1.0)
            for when, flag in zip(times, lane["flags"]):
                if flag:
                    ax.axvspan(when - half, when + half, color=c["warn"], alpha=0.25, linewidth=0)
            self._label(ax, lane["label"], lane["unit"])
        stages = pd.Series(data["stages"], index=times)
        for stage, label in (("validation", "validação"), ("holdout", "reserva")):
            if (stages == stage).any():
                start = stages.index[stages.eq(stage)][0]
                for ax in axes:
                    ax.axvline(start, color=c["accent"], linewidth=0.9, linestyle=(0, (4, 3)))
                axes[0].annotate(label, (start, 1), xycoords=("data", "axes fraction"), xytext=(3, -10),
                                 textcoords="offset points", color=c["accent"], fontsize=TYPOGRAPHY["chart_tick"])
        if data["holdout"] and (stages == "holdout").any():
            first = stages.index[stages.eq("holdout")][0]
            for ax in axes:
                ax.axvspan(first, times[-1] + half, color=c["muted"], alpha=0.08, linewidth=0)
        for ax in axes:
            ax.tick_params(labelsize=TYPOGRAPHY["chart_tick"])
        locator = mdates.AutoDateLocator(maxticks=10)
        axes[-1].xaxis.set_major_locator(locator)
        axes[-1].xaxis.set_major_formatter(mdates.ConciseDateFormatter(
            locator, formats=["%Y", "%m/%Y", "%d/%m", "%H:%M", "%H:%M", "%S"]))
        chart.draw()
        flagged = sum(result["flags"])
        self.note.configure(text=(
            f"{data['composition']} · gráfico agrupado em {data['timeframe']} · {len(times)} períodos · {flagged} períodos de resultado fora da curva (vermelho) · "
            f"faixas amarelas = desvio ≥ {fmt_num(data['threshold'], 1)} · {data['basis']}. "
            "Tabela: correlação da intensidade do desvio com o resultado no mesmo período e no anterior; "
            "'desvio nas perdas' = quantas vezes o desvio é mais comum nas perdas fortes (pior décimo), no mesmo "
            "período · no anterior (nº dessas perdas). Clique numa linha para ver só aquele indicador."))

    def _label(self, ax, title, unit):
        ax.set_ylabel("")
        ax.text(0.005, 0.96, plain(title + (f" · {unit}" if unit else "")), transform=ax.transAxes, va="top",
                ha="left", fontsize=TYPOGRAPHY["chart_tick"], color=self.ui.theme.colors["ink2"],
                bbox=dict(facecolor=self.ui.theme.colors["surface"], edgecolor="none", alpha=0.8, pad=1))

    def _fill_table(self):
        self.table.delete(*self.table.get_children())
        show = lambda value: "—" if value is None else fmt_num(value, 2)
        for row in self.data["relations"]:
            cells = [row["label"]]
            for stage in ("search", "validation"):
                part = row[stage]
                cells += [show(part["corr_same"]), show(part["corr_before"]),
                          f"{show(part['lift_same'])}× · {show(part['lift_before'])}× ({part['worst']})"]
            cells.append(", ".join(row["consistent"]) or "Não")
            self.table.insert("", "end", iid=row["key"], values=cells,
                              tags=("consistent",) if row["consistent"] else ())

    def _pick_row(self, _event=None):
        selected = self.table.selection()
        if selected and self.data:
            self.focus.set(curation.LANES[selected[0]][0])
            self._draw()

    def _name(self, robot):
        return self.names.get(robot, robot.split(":", 1)[-1])
