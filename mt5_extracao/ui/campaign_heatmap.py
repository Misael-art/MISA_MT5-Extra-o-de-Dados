"""Mapa interativo das operações da campanha comparável."""
import tkinter as tk
from tkinter import ttk

from mt5_extracao.laboratory.campaign_heatmap import AXES
from mt5_extracao.trade_analytics.aggregate import DAY_NAMES
from mt5_extracao.ui.theme import fmt_int, fmt_num
from mt5_extracao.ui.visual_tokens import LIGHT


PERIODS = {"Histórico": "full", "Procura": "search", "Validação": "validation", "Reserva": "holdout"}
METRICS = ("Resultado líquido", "Resultado por operação", "Operações", "Operações lucrativas (%)")
EXIT_LABELS = {"tp": "Alvo", "target": "Alvo", "sl": "Stop", "stop": "Stop", "trailing": "Trailing stop",
               "expert": "Saída pelo Expert", "fim": "Fim do teste", "manual": "Manual"}
DAYS = (-1, *range(7))


class CampaignHeatmap:
    row_height = 33
    header_height = 32
    label_width = 210

    def __init__(self, body, ui, names, detail):
        self.ui, self.names, self.detail = ui, names, detail
        self.group = None
        self.options = {}
        self.values, self.cells = [], {}
        self.index = None
        controls = ttk.Frame(body)
        controls.pack(fill=tk.X)
        self.axis = self._selector(controls, "Comparar", tuple(AXES.values()), 23)
        self.period = self._selector(controls, "Amostra", tuple(PERIODS), 11)
        self.metric = self._selector(controls, "Métrica", METRICS, 22)
        self.note = ttk.Label(body, style="Muted.TLabel", wraplength=800, justify=tk.LEFT)
        self.note.pack(fill=tk.X, pady=(6, 5))
        body.bind("<Configure>", lambda event: self.note.configure(wraplength=max(260, event.width - 20)))
        area = ttk.Frame(body)
        area.pack(fill=tk.BOTH, expand=True)
        area.columnconfigure(0, weight=1)
        area.rowconfigure(0, weight=1)
        self.canvas = tk.Canvas(area, highlightthickness=1, takefocus=True)
        self.canvas.grid(row=0, column=0, sticky="nsew")
        ybar = ttk.Scrollbar(area, orient="vertical", command=self.canvas.yview)
        ybar.grid(row=0, column=1, sticky="ns")
        xbar = ttk.Scrollbar(area, orient="horizontal", command=self.canvas.xview)
        xbar.grid(row=1, column=0, sticky="ew")
        self.canvas.configure(xscrollcommand=xbar.set, yscrollcommand=ybar.set)
        self.canvas.bind("<Configure>", lambda _event: self.render())
        self.canvas.bind("<Button-1>", self._click)
        self.canvas.bind("<MouseWheel>", self._wheel)
        self.canvas.bind("<Button-4>", lambda _event: self.canvas.yview_scroll(-3, "units"))
        self.canvas.bind("<Button-5>", lambda _event: self.canvas.yview_scroll(3, "units"))
        for key, row, col in (("Up", -1, 0), ("Down", 1, 0), ("Left", 0, -1), ("Right", 0, 1)):
            self.canvas.bind(f"<{key}>", lambda _event, r=row, c=col: self._move(r, c))

    def _selector(self, parent, label, values, width):
        ttk.Label(parent, text=label).pack(side=tk.LEFT, padx=(0, 4))
        widget = ttk.Combobox(parent, values=values, width=width, state="readonly")
        widget.current(0)
        widget.pack(side=tk.LEFT, padx=(0, 9))
        widget.bind("<<ComboboxSelected>>", self._changed)
        return widget

    def set_group(self, group):
        self.group = group
        self.options = {item["run_id"]: item for item in group["candidates"]} if group else {}
        self._changed()

    def _changed(self, _event=None):
        self.index = None
        self.canvas.xview_moveto(0)
        self.canvas.yview_moveto(0)
        self.render()

    def _row_label(self, value):
        if self.axis.get() == AXES["robot"]:
            return self.names.get(value, value.split(":", 1)[-1])
        if self.axis.get() == AXES["preset"]:
            return self.group["heatmaps"]["preset"]["labels"][value]
        return EXIT_LABELS.get(value, value) if self.axis.get() == AXES["exit"] else value

    @property
    def column_width(self):
        return max(98, (self.canvas.winfo_width() - self.label_width) // len(DAYS))

    def _value(self, measure):
        if not measure or not measure["n"]:
            return None
        if self.metric.current() == 2:
            return measure["n"]
        if self.metric.current() == 3:
            return 100 * measure["wins"] / measure["n"]
        return measure["net"] / measure["n"] if self.metric.current() == 1 else measure["net"]

    def render(self):
        canvas = self.canvas
        palette = getattr(getattr(self.ui, "theme", None), "colors", LIGHT)
        canvas.configure(background=palette["surface"], highlightbackground=palette["border"],
                         highlightcolor=palette["accent"])
        canvas.delete("all")
        self.cells, self.values = {}, []
        if not self.group:
            self.note.configure(text="Escolha uma campanha com backtests concluídos para ver o mapa.")
            canvas.configure(scrollregion=(0, 0, 0, 0))
            return
        name = next(key for key, label in AXES.items() if label == self.axis.get())
        grid = self.group["heatmaps"][name]
        self.cells = {(row["value"], row["day"]): row for row in grid["cells"]}
        self.values = grid["values"]
        period = PERIODS[self.period.get()]
        measures = {key: self._value(row["measures"].get(period)) for key, row in self.cells.items()}
        limit = max((abs(value) for value in measures.values() if value is not None), default=1) or 1
        unit = {2: "operações", 3: "%"}.get(self.metric.current(), self.group["currency"])
        self.note.configure(text=f"{unit} · Azul positivo, vermelho negativo, — sem amostra. Selecione uma célula "
                                 "para ver a configuração escolhida pela procura e validação antes da reserva.")
        column_width = self.column_width
        width = self.label_width + len(DAYS) * column_width
        height = self.header_height + len(self.values) * self.row_height
        canvas.configure(scrollregion=(0, 0, width, height))
        canvas.create_rectangle(0, 0, width, self.header_height, fill=palette["field"], outline=palette["border"])
        canvas.create_text(8, self.header_height / 2, text=self.axis.get(), fill=palette["ink"], anchor="w")
        for col, day in enumerate(DAYS):
            x = self.label_width + col * column_width
            canvas.create_text(x + column_width / 2, self.header_height / 2, fill=palette["ink"],
                               text="Todos" if day == -1 else DAY_NAMES[day][:3])
        for row, category in enumerate(self.values):
            y = self.header_height + row * self.row_height
            canvas.create_text(8, y + self.row_height / 2, text=self._row_label(category), fill=palette["ink"],
                               width=self.label_width - 16, anchor="w")
            for col, day in enumerate(DAYS):
                x = self.label_width + col * column_width
                value = measures.get((category, day))
                fill = palette["field"]
                if value:
                    tint = "#2676cc" if value > 0 else "#c04452"
                    weight = .16 + .38 * abs(value) / limit
                    fill = self._mix(palette["surface"], tint, weight)
                selected = (row, col) == self.index
                canvas.create_rectangle(x, y, x + column_width, y + self.row_height, fill=fill,
                                        outline=palette["accent"] if selected else palette["border"],
                                        width=2 if selected else 1)
                text = (fmt_int(value) if value is not None and self.metric.current() == 2 else
                        fmt_num(value, suffix="%" if self.metric.current() == 3 else ""))
                canvas.create_text(x + column_width / 2, y + self.row_height / 2, text=text, fill=palette["ink"])

    @staticmethod
    def _mix(base, tint, weight):
        rgb = [round(int(base[i:i + 2], 16) * (1 - weight) + int(tint[i:i + 2], 16) * weight)
               for i in (1, 3, 5)]
        return "#{:02x}{:02x}{:02x}".format(*rgb)

    def _wheel(self, event):
        self.canvas.yview_scroll(-3 if event.delta > 0 else 3, "units")

    def _click(self, event):
        row = int((self.canvas.canvasy(event.y) - self.header_height) // self.row_height)
        col = int((self.canvas.canvasx(event.x) - self.label_width) // self.column_width)
        self.canvas.focus_set()
        self._select(row, col)

    def _move(self, row, col):
        current = self.index or (0, 0)
        self._select(current[0] + row, current[1] + col)
        return "break"

    def _select(self, row, col):
        if not 0 <= row < len(self.values) or not 0 <= col < len(DAYS):
            return
        self.index = (row, col)
        self.render()
        label, day = self.values[row], DAYS[col]
        cell = self.cells.get((label, day))
        header = f"{self._row_label(label)} · {'Todos os dias' if day == -1 else DAY_NAMES[day]}"
        if not cell or not cell["run_id"]:
            self.detail(header + "\nSem operações selecionáveis na procura.")
            return
        run = self.options[cell["run_id"]]
        name = self.names.get(run["robot"], run["robot"].split(":", 1)[-1])
        result = cell["measures"][PERIODS[self.period.get()]]
        evidence = "Com amostra e lucro na procura e na validação." if cell["supported"] else (
            "Resultado descritivo. A célula ficou abaixo do critério de amostra ou lucro.")
        self.detail(f"{header} · {name} · {run['timeframe']} · {run['configuration']}\n"
                    f"{self.period.get()} · {result['n']} operações · {fmt_num(result['net'])} "
                    f"{self.group['currency']}. {evidence}")
