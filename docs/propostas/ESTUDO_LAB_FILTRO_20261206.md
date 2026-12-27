# Estudo do laboratório — filtro e saída

Registrado em 06/12/2026. **Avaliação não definitiva.** Este documento
registra uma leitura do laboratório como ele está nesta data. Outro agente
pode percorrer as mesmas funções e registrar outra oportunidade, inclusive
uma leitura em que as hipóteses abaixo ficam só como medida descritiva.

**Nada deste documento altera runtime, schema, contrato nem resultado.**
Não é fila de implementação. Não desloca a prioridade P0 de 13/11/2026
nem o aceite do combo dinâmico. O lucro de um backtest fica fora da escolha
da hipótese, do limiar e de qualquer ordem futura. O Python continua sem
`order_send`. Nenhum Expert `.mq5` entra nesta leitura. A exportação do
nome Ultra continua exigindo a tríade robô × símbolo × timeframe, com modo
de conta e custo.

A fila está em
[ROADMAP.md](../ROADMAP.md#estudo-do-laboratório--filtro-e-saída--06122026)
e no [painel](../PLANO_DE_TRABALHO.md#est-lab--leitura-do-laboratório-06122026).
O combo cujo livro esta leitura observa está em
[COMBO_ULTRA_AGENTES_20261205](COMBO_ULTRA_AGENTES_20261205.md). O código
desse combo está no App desde 05/12/2026. O teste focado
`tests/test_combo_agents.py` permanece sem execução neste host. Esta
leitura não afirma que esse teste passou.

Os identificadores abaixo servem para citar a hipótese. Eles não abrem PR,
não entram na fila P0 e não reordenam o combo.

## O que o laboratório já mostra

| Função | Onde | O que a leitura usa |
|---|---|---|
| Famílias do porteiro | `combo_book.py`: `TREND`, `RANGE`, `COMPRESSION` | Em tendência o porteiro arma seis chaves na mesma barra: `donchian`, `ema_atr`, `madrid`, `ha_hilo`, `s09_reference`, `pullback`. No lateral arma `bb_rsi`, `vwap_bands`, `stoch_ema9`. Na compressão arma `squeeze`. `orb` e `failed_breakout` ficam fora das três famílias. |
| Exposição da carteira | `laboratory/curation_evidence.py`: `portfolio_exposure` | Pico de posições conhecidas dentro do candle, em percentual do pico acumulado na janela. |
| Colinearidade | o mesmo módulo: `collinearity` | Spearman com corte \|ρ\| > 0,85 e ao menos 20 observações (`COLLINEAR_LIMIT`, `COLLINEAR_MIN`). |
| Excursão do trade fechado | o mesmo módulo: `operations` e `_excursions` | Cada operação fechada pode trazer `mae`, `mfe`, `mae_atr`, `mfe_atr` e `excursion_basis` (`Livro`, `M1 bid`, `M1 ask estimado`, ou combinação). A linha publicada é o par de extremos. A fração do MFE ainda presente no fechamento não é coluna. |
| Caudas | o mesmo módulo: `tails` | Décimo dos períodos elegíveis com ganho e décimo com perda. |
| Pausa do Expert | `laboratory/risk_policy.py`: `interpret(..., pause_days)` | Comentário do próprio código: hipótese em estudo. De 1 a 60 dias corridos. `None` permanece parada até liberação manual. |
| Soma de livros | `laboratory/campaign_presets.py`: `simulate` | Ao atingir a queda do próprio Expert, aplica a pausa nessa soma: `paused_until` e a causa "pausa do Expert". Também conta `together`, `peak` e `blocked`. É soma de livros em Python. |
| Passe nativo | `laboratory/champion_portfolio.py` | Expert novo no Tester de carteira precisa de motor em `ultra_catalog.MARKET_NATIVE`. Sem o motor, o congelamento recusa a carteira e nomeia quem falta. |
| Replay Ultra | `laboratory/ultra.py`: `capabilities` | Gestão nomeada: `fixed_stop_target` e `breakeven`. `SIGNALS` permanece `donchian`, `s09_reference`, `pattern_definition`. |
| Protocolo de seleção | `laboratory/ultra_study.py` | Objetivo `net_marked_equity`. Treino, validação e reserva em cortes cronológicos. Braços obrigatórios: caixa, cada estratégia estática e a carteira estática. Custo de troca e intervalo na reserva. |

O diagnóstico de 24/11/2026 já pedia a carteira inteira no mesmo caixa e a
suspensão de um setup após falhas ou no lucro do dia, com os ciclos em
aberto protegidos. O arquivo `DIAGNOSTICO_ULTRA_PRESET_20261124.md` continua
fora deste ramo, com as imagens e o prompt da mesma origem. Esta leitura só
o cita e não o reescreve.

## EST-LAB-01 — Uma admissão por família e por direção

Dono sugerido, se um dia virar trabalho: Laboratório. Depende, como leitura,
do porteiro AGT-REG-01 já escrito em `combo_book.py`.

O porteiro arma a família inteira. Seis chaves de tendência podem pedir a
mesma direção na mesma barra fechada. A Curadoria já mede o pico de
posições sobrepostas e o Spearman entre séries. A soma de livros já conta
quem entrou junto e quem ficou bloqueado pelo teto de risco aberto ou pelo
teto do dia.

Hipótese: na barra fechada, o livro admite no máximo uma entrada nova por
família armada e por direção. As outras chaves da família continuam
elegíveis numa barra posterior, enquanto o porteiro ainda as armar. A
precedência é uma ordem declarada no perfil, congelada antes da corrida.
Uma ordem candidata a copiar para esse perfil é a ordem de inserção do
`REGISTRY` dentro da família armada. O resultado da série não reordena a
lista.

O efeito que a leitura espera descrever, sem medi-lo nesta data: menos
perdas agrupadas no mesmo rompimento, e folga de margem e de teto diário
para a família que o porteiro armar numa barra seguinte. Contagem maior de
operações não é, por si, resultado melhor.

O primeiro produto útil é uma contagem. Por barra fechada, quantas chaves
da família armada pedem a mesma direção, e quanto isso move `together`,
`peak` e `blocked` na soma de livros. A contagem descreve o livro. Ela não
autoriza o filtro.

Em 06/12/2026 a contagem está em `combo_book.family_admission`. Ela lê a
última linha de cada série, conserva a ordem da família declarada e, se o
chamador já trouxer a soma de livros, copia `opened_together`,
`max_open_positions` e `blocked_by_cap`. Não apaga entrada e não envia
ordem. O filtro de uma admissão continua hipótese.
Em 27/12/2026 a verificação encontrou duas falhas na leitura dos sinais.
No NumPy 2.3.5 o escalar booleano tem o nome de tipo `bool`. Comparar o
nome com `bool_` rejeitava sinais reais e aceitava classes sem relação com
eles. A contagem passou a verificar `bool` e `numpy.bool_` pelo tipo.
Os 24 casos de `tests/test_family_admission.py` e os seis casos de
`tests/test_combo_agents.py` passaram em Linux. As verificações incluem
as duas direções, colunas anuláveis e valores inválidos. A contagem depende
de séries alinhadas na mesma barra fechada. A comparação financeira entre
a regra de uma admissão e o livro sem o filtro ainda está pendente.

A hipótese é um filtro sobre o livro já armado. Ela não acrescenta chave em
`SIGNALS`, não cria Expert e não muda `MARKET_NATIVE`.

## EST-LAB-02 — Devolução do excursionamento favorável

Dono sugerido, se um dia virar trabalho: Laboratório e Presets. A medida
cabe em `curation_evidence`. A saída, se vier, cabe num perfil de saída.

`operations` já pode mostrar o extremo favorável e o extremo adverso do
trade fechado. A janela M1 que `_excursions` percorre também permitiria
registrar quanto desse extremo favorável ainda estava presente no
fechamento. Essa fração não é coluna hoje. Publicá-la é medida descritiva.
Ela não escolhe regra de saída.

Hipótese de saída, separada da medida: quando a excursão favorável da
operação aberta atinge um múltiplo declarado do risco inicial (distância
entre a entrada e o stop declarado) e o preço devolve até a entrada, ou até
uma fração declarada dessa excursão, o perfil pede saída. Os dois números
nascem declarados no perfil. O resultado da série não os ajusta.

Essa saída é distinta da de AGT-SAIDA-01, que pede zeragem por tempo, fim
de sessão e teto de perda diária. Também é distinta do breakeven já nomeado
no replay Ultra. Outro agente pode preferir mover o stop para a entrada,
gestão que `capabilities()` já lista ao lado de `fixed_stop_target`, e
deixar a devolução apenas como medida.

Nesta leitura a hipótese não entra em `ultra.py`. `full_reference_execution`
permanece falso. Sem a tríade, a exportação Ultra continua recusada.

## EST-LAB-03 — A pausa do Expert já está na régua

Dono sugerido, se um dia alguém for conferir o Tester: Presets e
Laboratório. Nenhum robô novo fecha esta hipótese.

`risk_policy.interpret` já documenta `pause_days` como hipótese em estudo.
`campaign_presets.simulate` já a aplica na soma de livros: quando a queda
do próprio Expert atinge o teto, `pause is None` registra parada até
liberação manual; com prazo, grava `paused_until`, zera a referência da
queda no resultado atual e bloqueia entrada nova desse Expert com a causa
"pausa do Expert" enquanto `entry_time` for anterior a `paused_until`.

O que permanece em aberto, para outro agente: essa pausa aparece no
Strategy Tester nativo, ou só nesta soma de livros em Python. O diagnóstico
de 24/11/2026 já colocou a carteira no mesmo caixa e a suspensão do setup
como elos em aberto. Esta leitura não reescreve esse diagnóstico e não o
coloca à frente da fila P0.

O teto diário de AGT-SAIDA-01 e a pausa da régua são registros distintos.
Esta leitura não os funde.

## Leituras que ficam abertas

- `tails` marca o décimo pior dos períodos elegíveis. Um agente pode
  perguntar se a segunda chave da família cai nos mesmos períodos, antes de
  qualquer recusa de entrada.
- Qualquer comparação futura das hipóteses cabe no protocolo de
  `ultra_study.py`: objetivo `net_marked_equity`, cortes cronológicos,
  braços obrigatórios, custo de troca e intervalo na reserva. Esta leitura
  não executa esse protocolo. Uma contagem dentro da amostra usada para
  procurar a regra não é evidência.
- `failed_breakout` continua sem motor em `MARKET_NATIVE` e sem evidência
  de tríade. Esta leitura não pede o Expert correspondente.

## Fora desta leitura

Martingale, grid sem stop, scalping de poucos pontos, arbitragem de
latência e ML caixa-preta continuam na lista `AVOID` de
`strategies/__init__.py`. Conta real, ordem enviada pelo Python, segundo
motor de extração, cache, scheduler ou executor, e promoção da fila P0
ficam de fora. Limiar ajustado para melhorar um resultado também fica de
fora.

## O que permanece

- A fila P0 de 13/11/2026 (E14, IND, SA) continua na frente quando o mesmo
  arquivo ou o mesmo resultado forem tocados.
- O contrato versão 1 do robô continua fechado. Uma base, um `time_basis`.
- `SIGNALS` e a gestão do replay Ultra permanecem como estão.
- O nome Ultra continua exigindo a tríade.
- O teste focado do combo permanece pendente neste host. Windows e o
  terminal real ficam fora desta avaliação.
