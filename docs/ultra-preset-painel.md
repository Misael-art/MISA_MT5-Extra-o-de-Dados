# Ultra Preset no painel de resultados

Abra **Painel de resultados** ao lado de **Abrir visão MT5**. O navegador abre em **Visão macro**. O seletor de ativo troca a análise inteira. **Por ativo** e **Por robô** mantêm os recortes detalhados.

## Evidência e seleção

O painel usa o último backtest gravado de cada combinação de ativo, tempo gráfico e estratégia. Registra período, origem, retorno, número de operações, fator de lucro e queda máxima. O grupo promissor exige lucro, pelo menos 30 operações e o status promissor da matriz. O grupo positivo de amostra pequena fica separado dos gatilhos candidatos. A aprovação vem da validação ou bateria usada pela matriz.

**Ultra Preset** descreve o perfil candidato do ativo. O número ao lado do nome dá a quantidade de tempos gráficos com pelo menos um gatilho promissor. Cada gatilho aparece com o identificador do backtest e a configuração conhecida. O JSON exportado descreve o perfil e preserva o vínculo com os resultados individuais. A ativação fica desabilitada.

## Calendário

Os mapas usam o instante de abertura gravado no livro de operações e o P&L líquido. A fotografia agrega por teste, data e hora. A célula abre seus robôs, tempos gráficos, contagem, resultado e datas com atividade. Há recortes por mês e ano, dia do mês, dia da semana e hora. O recorte por dia do mês informa a recorrência em meses distintos.

Moeda e relógio são filtros. O painel identifica o relógio do relatório e indica quando o deslocamento UTC não foi confirmado. Valores monetários sem moeda registrada ficam indisponíveis. Uma célula vazia tem traço. Uma célula com operações e saldo zero preserva contagem e valor zero. A ausência de entrada aparece na cobertura. As imagens de calendário do pedido demonstram a apresentação com dados simulados.

## Projeções e validação conjunta

- **Capital igual por tempo gráfico.** Cada tempo recebe 1/N do capital e divide essa parcela igualmente entre seus gatilhos. A contribuição é a média dos seus retornos dividida por N.
- **Capital igual por gatilho.** Cada gatilho recebe 1/G, em que G é a quantidade de combinações promissoras. A contribuição de um tempo é a soma dos seus retornos dividida por G.

Os saldos são calculados com pesos fixos e os valores completos dos backtests. A soma das operações conta os testes individuais e pode incluir operações simultâneas. As janelas dos testes ficam explícitas quando diferem. Os números do EURUSD fornecidos como referência foram arredondados para o cálculo ilustrativo.

O painel também cruza intervalos de posições encerradas dos testes individuais. Para o mesmo relógio registrado, mostra entradas sobrepostas e o pico de posições abertas simultaneamente. Uma posição que fecha no mesmo instante de uma nova abertura libera sua vaga nessa leitura.

## Evidências do Laboratório

Em **Estratégias → Evidências do Laboratório**, abra Procura ou Validação.
O relatório usa a mesma campanha do gráfico e a carteira experimental para
medir contexto em barras completas, spread histórico, entradas sobrepostas
da mesma família e direção, cauda de perdas e contribuição das rotas de
amostra reduzida. Métodos do preset otimizado mostram inputs e cobertura
por operação. O spread de barra é aproximado e a razão em preço exige
o ponto cadastrado do instrumento. Períodos com lacunas ficam visíveis
como evidência ausente. A reserva fica fora dessa leitura.

## Teto de spread em relação ao stop da carteira

Na janela da carteira, o campo opcional **Teto de spread/stop (bps)** atende
tanto a carteira de campeões quanto o Ultra experimental. Na CLI
`laboratory champion-portfolio`, a opção equivalente é `--spread-stop-max-bps`
(1000 significa 10% da distância do stop). Deixe o campo vazio para usar o
plano padrão. Declare o valor antes de avaliar uma hipótese.

No passe, o Expert usa bid, ask e a distância até o stop arredondado à grade
do instrumento antes do cálculo de lote. O plano congelado e o recibo
identificam o valor, e o diário informa as recusas dessa política. A unidade é
a mesma em mercados com preços e escalas diferentes. Cada passe continua
sujeito ao contrato de conta, instrumento e fonte do executor nativo.

## Admissão e saídas no passe de carteira

`laboratory champion-portfolio --context-policy caminho/do/perfil.json`
congela as regras opcionais junto dos membros e do risco. Cada campo abaixo
é opcional. Use o relógio declarado do snapshot para horas e sessões.

| Campo | Contrato |
|---|---|
| `family_per_side` | A primeira rota elegível na precedência congelada ocupa a vaga da família para a direção naquele tick. Uma solicitação aceita ou incerta conserva essa vaga. |
| `regime` | `window`, `trend_min_bps` e `compression_max_bps` definem a leitura da amplitude e da direção em barras fechadas. Rotas sem família exigem qualificação antes de usar o filtro. |
| `hours` | Lista de horas inteiras em que novas entradas são admitidas. |
| `session` | `start_minute`, `end_minute` e `flatten` definem a janela. O fim menor que o início atravessa a meia-noite. Para uma janela de 24 horas, use 0 e 1440. |
| `max_minutes` | Tempo observado desde a abertura da posição. |
| `giveback` | `trigger_r_bps` arma a regra ao alcançar avanço em relação ao stop inicial do negócio. `fraction_bps` define a parcela devolvida que pede saída. |
| `pause_days` | Dias corridos após queda máxima do Expert. Exige a régua de risco. O diário e a auditoria reconstituem o prazo pelos negócios registrados. |

Saídas do guarda da conta, stops, alvos e a gestão original têm precedência
sobre as saídas experimentais no tick. O recibo registra a identidade da
política e as causas das recusas. O passe de carteira exige DEMO em modo
hedging, precisões e especificações compatíveis com a fita. A moeda é a
mesma da campanha e da conta; o passe usa duas casas decimais para o caixa.
As espécies do laboratório continuam pesquisáveis em outros modos, com
aceite nativo próprio para execução em netting ou exchange.

## Contribuição marginal no Ultra experimental

Em `laboratory campaign-presets --experimental-marginal`, o relatório
compara o Ultra experimental completo com braços que retiram uma rota de
amostra reduzida por vez. A diferença usa os mesmos livros, janela,
capital, custos registrados e teto de risco aberto. Isso permite enxergar
quando a inclusão desloca uma operação de outra rota.

A seção marginal mostra procura e validação, com quantidade de operações,
resultado líquido e queda sobre o resultado fechado. O estudo reaproveita
fills de origem, com limites aproximados pelo saldo fechado da carteira.
A margem e o patrimônio em aberto exigem evidência do passe nativo.
A comparação mantém a reserva fora dos deltas e conserva a indicação de
amostra reduzida.

## Backtest conjunto do Ultra Preset no EURUSD

O Laboratório recebe o JSON do painel e busca na base os 14 testes nativos que sustentam o perfil. Cada gatilho tem uma identidade por **ativo × tempo gráfico × estratégia**. A tabela fixa também dá a prioridade dentro de cada tempo gráfico. Os tempos são avaliados na ordem da tabela quando vários gatilhos disputam o mesmo saldo no mesmo tick.

| Tempo gráfico | Gatilhos avaliados em ordem |
| --- | --- |
| M1 | BbRsi |
| M12 | Squeeze, Pullback |
| M15 | Donchian, EMA ATR, Pullback, Squeeze |
| M20 | Squeeze, EMA ATR, Pullback |
| M30 | Donchian, Squeeze |
| H2 | ORB |
| H6 | ORB |

Um único Expert recebe os ticks reais no gráfico M1. Cada gatilho lê as barras fechadas do próprio timeframe nativo e usa os parâmetros de sinal e gestão registrados no relatório individual. Cada combinação recebe um Magic Number próprio para que seus stops, parciais, trailing e saídas sejam aplicados às posições correspondentes. A conta virtual hedge do Tester usa saldo inicial de USD 1.000 e a alavancagem registrada na fita. A carteira usa **0,20% de risco planejado por entrada** e **0,80% de risco aberto agregado**. O executor compartilhado reserva risco e margem antes da ordem, bloqueia duplicidade e aguarda conciliação de resultados incertos. O spread máximo declarado vale nos dois passes. O risco planejado é calculado pelo stop e pelo volume no envio, enquanto gaps e deslizamentos podem alterar a perda realizada.

O mesmo `.ex5` executa dois passes independentes, cada um partindo do mesmo saldo. As ordens dos 14 gatilhos de um passe disputam a mesma margem e o mesmo orçamento. O passe com filtro limita **novas entradas** às horas de abertura declaradas. Exits, stops e demais rotinas de gestão continuam ativos fora dessas horas. As horas inteiras seguem o relógio bruto da MetaQuotes-Demo, com faixas semiabertas de uma hora. O deslocamento para UTC depende da evidência da corretora.

Exporte pelo painel o JSON do Ultra Preset 7, o perfil de sete tempos gráficos do EURUSD. Declare as horas e o teto de spread com base em informação disponível antes da reserva e mantenha a mesma política durante o comparativo. A fita deve ter ticks reais, dias completos e início igual ou posterior ao fim exclusivo do último dos 14 testes usados para selecionar os gatilhos. Este comando usa horários e teto de spread apenas como exemplo de preenchimento.

```bash
mt5x laboratory ultra-market-ultra7 \
  --profile ultra7-eurusd.json --snapshot caminho/para/fita-da-reserva \
  --hours 8 9 10 --max-spread-points 20 --out caminho/para/comparacao-ultra7
```

Use o perfil portátil autorizado da MetaQuotes-Demo e a mesma base que contém os testes exportados. A consulta de ticks para preparar uma reserva usa `mt5x laboratory ultra-market-capture`. O comando pareado tem acesso exclusivo ao Tester durante cada passe. O Expert exige que o ambiente esteja em modo Tester com conta hedge DEMO da MetaQuotes.

O diretório novo guarda `ultra7-policy.json`, os recibos e relatórios originais do Strategy Tester e `comparativo.json`. O comparativo verifica a fita, a política, o binário, o saldo, a alavancagem e a janela. Mostra o retorno líquido por passe, a queda relativa máxima de patrimônio, o pico de posições simultâneas, o pico de margem usada, a menor margem livre observada, e as entradas executadas e recusadas por motivo e gatilho. A diferença é sempre **com filtro menos sem filtro**. O relatório confirma a comparação do período, e a decisão de aprovação econômica continua sendo uma etapa separada. A projeção de pesos fixos e a execução com uma conta comum têm resultados próprios.

## Calibração e comparação de trajetórias

`laboratory trajectory-prepare` lê um passe de treino conciliado e sua fita
congelada. Para cada Expert e timeframe, mede duração, líquido, avanço e
recuo máximos em múltiplos da distância até o stop inicial, minutos até os
extremos e cruzamentos da entrada. As referências mostram médias, medianas
e amostras para todas as operações, ganhos e perdas. Usa Bid em compras e
Ask em vendas. Os extremos e cruzamentos usam apenas ticks estritamente
entre os fills. Posições com entradas múltiplas ficam sem métricas de caminho.

Escolha `giveback` para estudar devolução ou `duration` para estudar um teto
de duração. A média geral da rota na janela de treino define a referência.
`--scale-bps` declara a fração da referência, `--min-trades` fixa a amostra
mínima da métrica e `--giveback-bps` declara a parte do avanço que pode ser
devolvida após o disparo. Rota sem amostra fica com a gestão do controle.
As demais métricas permanecem no diagnóstico. Uma janela posterior explícita
e o mesmo contexto de mercado qualificam o par para medição. A preparação
lê somente o manifesto da avaliação, sem abrir suas cotações.

```sh
mt5x laboratory trajectory-prepare --training-pass passe-gravado \
  --training fita-treino --evaluation fita-posterior --out estudo \
  --rule giveback --min-trades 30 --scale-bps 10000 --giveback-bps 5000
mt5x laboratory champion-portfolio --plan estudo/controle.json \
  --snapshot fita-posterior --out passe-controle
mt5x laboratory champion-portfolio --plan estudo/candidato.json \
  --snapshot fita-posterior --out passe-candidato
mt5x laboratory trajectory-compare --study estudo/estudo.json \
  --evaluation fita-posterior --control-pass passe-controle \
  --candidate-pass passe-candidato --out comparativo.json
```

Os números acima ilustram a sintaxe. Congele os critérios do estudo antes
da avaliação. O relatório mede diferença de líquido, fator de lucro por
posição fechada, ganhos e perdas brutos, custos, drawdown de patrimônio,
margem, entradas e lotes executados nos dois sentidos. O volume financeiro
é o nocional bruto na moeda da cotação quando o modo do contrato permite
`preço × tamanho do contrato × lotes`. Em modos sem conversão comprovada,
o relatório conserva lotes e deixa o nocional ausente. O estudo não registra
confirmação operacional da carteira. O aceite por instrumento, modo de
conta e a reserva independente seguem os gates existentes.
