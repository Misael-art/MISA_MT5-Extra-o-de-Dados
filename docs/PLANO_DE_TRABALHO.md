# Plano de trabalho detalhado

**Extração · Encerramento da janela.**

Após a revisão 817d9309dc4d, fechar a janela com trabalho em curso deve cancelar os temporizadores da fila e da barra de atividade, preservando os demais. A equipe do App deve conferir test_destroy_cancels_owned_ui_queue_and_preserves_other_timers e test_destroy_stops_busy_indicator_with_work_in_flight com display no Linux e Windows.

**Extração · Bateria de robôs.**

Na revisão 65786c2e5d91, conferir a atualização de uma bateria curta por uma longa sem redimensionar o painel. O detalhe deve mostrar a barra de rolagem e o motivo final. App acompanha test_battery_replacement_without_resize e test_long_persisted_battery_reaches_final_reason_in_small_and_large_windows em Linux com tela, CI Windows e Windows físico. A prévia depende dos aceites próprios.

**Extração · Inventário a 144 dpi.** Em 9ae2008e23af o Windows
passou nos testes de seleção, atenção e janelas maiores. No caso
980×630, o espaço de 892×228 ainda era consumido pelas barras fixas
mesmo com a jornada reduzida a um pixel. Os controles agora compartilham
a área rolável, quebram em linhas conforme a largura disponível e
acompanham o foco. O progresso da bateria permanece fixo. Conferir uma
linha inteira com clique real na região da célula e acesso ao backtest.
A promoção continua pendente do resultado Windows.

**Extração · Diagnóstico Windows.** A suíte de 2ccfbfc avançou após
aprovar os testes de Inventário e presets do PR #439. As cinco falhas
posteriores reproduzem o conjunto anterior. O incremento restaura
a leitura UTF-8 do teste de modo estudo, o estado da comparação e o
escopo do diálogo de backtests. Os testes de Inventário aguardam
layout visível e exercitam foco e seleção reais.

## Acesso à aba Robôs com fonte ampliada

O cenário de 900×620 com fonte ampliada mantém o acesso ao corpo da aba pelo
teclado. Quando as ações do cabeçalho excedem uma linha, elas ocupam duas
colunas enquanto houver largura para ambas. Os painéis roláveis oferecem
Home, End, Page Up e Page Down com foco no gráfico de rolagem.


## LAB-MULTI — Laboratório e presets multimercado

Escopo e aceites no [roadmap multimercado](ROADMAP.md#laboratório-e-presets-multimercado--06122026).
O trabalho começa com evidência de custo e trajetória no App. A promoção
para execução requer paridade com o Expert e passa pelos gates de risco
existentes. Os recortes reutilizam dados e backtests gravados. Uma reserva
usada para decidir o próximo filtro deixa de ser reserva para esse filtro.

| Frente | Ordem e dependências |
|---|---|
| LAB-MULTI-01 / LAB-MULTI-04 | Medir custo e trajetória com proveniência e cobertura. Depois ligar apenas os campos qualificados à admissão e à gestão nativas. |
| LAB-MULTI-02 / LAB-MULTI-03 | Registrar contexto causal e intenção por família. Depois comparar admissão e sobreposição usando os mesmos livros e cortes. |
| LAB-MULTI-05 / LAB-MULTI-06 | Reusar adaptadores do `.set` e contrato do Expert da carteira. Conferir os métodos disponíveis por rota e a equivalência com as opções desligadas. |
| LAB-MULTI-07 / LAB-MULTI-08 | Avaliar adições e pausas em braços pareados. Registrar intervalo de incerteza, amostra, custos, versão e causas de recusa antes de promover um candidato. |

LAB-MULTI-04A calibra uma política por vez com o treino conciliado e gera
planos de controle e candidato para uma fita posterior. A comparação assina
as sete métricas por rota e mede resultado, perdas, risco e volume a partir
dos dois recibos. O escopo nativo usa as contas e especificações já aceitas
pelo executor. [Contrato e comandos](ultra-preset-painel.md#calibração-e-comparação-de-trajetórias).

Na prévia de desenvolvimento, o painel apresenta os recortes por custo, regime,
família, método do preset e contribuição marginal com os livros da campanha.
O pacote da carteira oferece políticas opcionais com identidade própria e
recibo nativo. A conciliação valida ações de gestão encerradas ao ler o diário,
antes de persistir ações ativas que podem compactar registros antigos.

O aceite econômico segue condicionado a amostras independentes e à paridade
por Expert, símbolo e timeframe. Rompimento falho e reteste ainda exigem
implementação e aceite como sinais nativos. Contas netting e de bolsa exigem
validação específica de titularidade, margem e especificação. Os resultados do
EURUSD ficam vinculados ao símbolo e à fita da campanha.

### Contexto causal por operação

Em **Estratégias → Evidências do Laboratório**, compare ocorrências e amostra
válida por padrão entre Procura e Validação. O retorno e o reteste usam o
canal anterior ao rompimento. Cada entrada usa o candle fechado imediatamente
anterior, construído com todos os minutos do timeframe da instância. Uma lacuna
entre candles invalida a sequência de rompimento e reteste. O volume relativo
de ticks e o volume real usam separadamente a mediana das últimas observações
do mesmo horário em até 30 dias, exigindo pelo menos cinco amostras válidas.

Para auditar a seleção por operação, use um arquivo de saída novo.

```sh
./run.sh --cli laboratory multimarket-study --symbol EURUSD --matrix a647ffeb107d9e67 --out contexto-eurusd.json
```

O JSON inclui a origem, a etapa, o timeframe, a abertura da operação e o
horário em que seu candle de contexto fechou, quando disponível. O relatório
exclui a Reserva e pode ser verificado pelo SHA-256 do conteúdo canônico.

<a id="gradientes-execucao-e-aceites"></a>

### Gradientes — sequência de execução e aceites

1. Fechar o contrato de risco do ciclo (F19-PESQ-11). Conferir a grade cheia,
   margem, lote mínimo e passo, stop do conjunto, custos e execução em gaps.
2. Usar a entrada direta como controle para a grade fixa, a grade por ATR
   e a piramidação. Medir líquido, fator de lucro, queda de patrimônio,
   perdas do ciclo, exposição máxima, entradas e volume negociado.
   Isolar reposição, reancoragem e vetor de lotes em braços próprios.
3. Qualificar o harmônico à vista pelo patrimônio marcado, considerando estoque,
   caixa e custos. Usar o mesmo caixa e os mesmos fluxos nos controles.
4. Vincular o candidato à revisão do Expert e validar no Strategy Tester as
   ordens, os fills, as parciais, as proteções, o cancelamento e a retomada.
   Autorizar presets por ativo, Expert, timeframe e modo de conta após a
   conferência nativa e econômica em reserva independente (F19-PESQ-17).

[Variantes e estado no roadmap](ROADMAP.md#gradientes-no-laboratorio-e-no-hadouken)
· [Fila F19 com dependências](#fila-f19-pesquisa).

<a id="campanha-operacional"></a>

#### Campanha operacional — controle, variantes e retomada

Em **Minha base → Preparar campanha**, marque **Campanha operacional com
controle e variantes** e escolha o escopo. Sem arquivo JSON, a prévia usa
somente o controle de cada Expert, com orçamento de 100 tentativas. Para
variar uma saída, use a chave do método listada no catálogo da prévia. Os
inputs aceitos são os parâmetros de método expostos ou aqueles declarados
como ajustáveis pelo Expert. Os parâmetros de risco identificados pelo
contrato permanecem os do controle.

```json
{
  "campaign": "bb-rsi-eurusd-h4-01",
  "max_attempts": 4,
  "variants": [
    {
      "id": "sem-limite-de-tempo",
      "robot": "mql5:hdk_bbrsi",
      "symbols": ["EURUSD"],
      "timeframes": ["H4"],
      "exits": {"time_exit": false}
    }
  ]
}
```

Confirme no catálogo que a saída por tempo é configurável e está ativa no
controle da revisão instalada. Os braços também podem especificar `params`. Uma interação
entre métodos ou parâmetros exige `hypothesis`. Use um novo valor em
`campaign` para congelar outra revisão dos dados com a mesma seleção.

Para testar um calendário previamente escolhido, inclua `entry_calendar` na variante.
Em `ranges`, cada par é início e fim em minutos no horário do servidor. A faixa
`[540, 720]` permite entradas das 09:00 até antes das 12:00. Em `weekdays`, segunda é
0 e domingo é 6. Em `month_days`, informe os dias de 1 a 31 habilitados. O controle
continua sem filtro. Um calendário combinado com outra intervenção exige `hypothesis`.
O plano congela o calendário no preset e registra as séries em que falta declarar
uma variante. O Laboratório compara o calendário da sessão com o manifesto e
confere se os horários de entrada do livro respeitam as faixas declaradas.

```sh
mt5x robots campaign-matrix hdk_bbrsi --symbol EURUSD --tf H4 --campaign-plan plano.json --output previa.json
mt5x robots campaign-matrix-prepare hdk_bbrsi --symbol EURUSD --tf H4 --campaign-plan plano.json --confirm-plan ASSINATURA
mt5x robots campaign-matrix-status --matrix ID --output estado.json
mt5x robots campaign-matrix-run --matrix ID
```

A assinatura completa está em `previa.json`. A preparação fixa a cobertura
local, a janela comum e os presets e verifica o orçamento antes do passe.
A execução nativa usa um worker em DEMO. O checkpoint conserva tentativas,
recusas da preparação e resultados concluídos. A matriz antiga continua
legível. `scope_complete` indica que o checkpoint resolveu os passes da prévia.
`complete` exige resultado e nenhuma definição pendente na matriz. Na CLI,
também exige que a conferência dos inputs e do calendário não tenha divergências.
A revisão local congelada demonstra cobertura local. Falta a
identidade verificável da fita nativa, dos custos e do modo de conta para
reutilizar automaticamente resultados de outra campanha.

O incremento foi conferido no Linux com dados sintéticos e o executor de
teste. O aceite em DEMO, a grade nativa, a paridade de execução, a promoção
para preset e o aceite econômico em reserva independente seguem pendentes.

## EST-LAB — leitura do laboratório, 06/12/2026

Avaliação não definitiva. O texto está em
[ESTUDO_LAB_FILTRO_20261206](propostas/ESTUDO_LAB_FILTRO_20261206.md)
e na [seção do roadmap](ROADMAP.md#estudo-do-laboratório--filtro-e-saída--06122026).
Nada desta seção altera runtime, schema, contrato nem resultado. Não é fila
de implementação. Outro agente pode ler as mesmas funções e registrar outra
oportunidade. A fila P0 de 13/11/2026 continua na frente. O lucro de um
backtest fica fora da escolha. O teste focado do combo permanece pendente
neste host.

| ID | Leitura | O que fica em aberto |
|---|---|---|
| EST-LAB-01 | No máximo uma entrada nova por família armada e por direção. A precedência é ordem declarada no perfil, congelada antes da corrida. | Contar a sobreposição que `portfolio_exposure` e a soma de livros já conseguem mostrar. A contagem não autoriza o filtro. |
| EST-LAB-02 | Publicar a fração do MFE ainda presente no fechamento. A saída por devolução, com números declarados no perfil, é hipótese à parte. | Outro agente pode preferir o breakeven que o replay Ultra já nomeia. |
| EST-LAB-03 | A pausa `pause_days` já está na régua e na soma de livros em Python. | Conferir o Strategy Tester nativo. Nenhum Expert novo entra por esta linha. |

## COMBO-ULTRA — agentes para implementação, 05/12/2026

Registro para implementação futura. A proposta e o aceite estão em
[COMBO_ULTRA_AGENTES_20261205](propostas/COMBO_ULTRA_AGENTES_20261205.md)
e na [seção do roadmap](ROADMAP.md#combo-dinâmico-do-ultra--agentes-para-implementação--05122026).
O código está no App desde 05/12/2026 (`combo_book.py` e
`strategies/failed_breakout.py`). O contrato versão 1 permanece fechado.
Cada ID entrou no mesmo passo de código, com o teste focado em
`tests/test_combo_agents.py`. A execução desse teste ficou pendente neste
host. A fila P0 de 13/11/2026 continua na frente quando o mesmo arquivo ou
o mesmo resultado forem tocados. Lucro de backtest fica fora da escolha do
agente e da ordem.

| ID | Papel | Depende de | Aceite da implementação futura |
|---|---|---|---|
| AGT-REG-01 | Porteiro de regime. Classifica a barra fechada e arma uma família: tendência, lateral ou compressão. | PREP-AGN-01. Fila P0 no mesmo arquivo ou resultado. | Teste sem MT5 real. Em cada classe, só a família compatível fica elegível. `full_reference_execution` permanece falso. |
| AGT-CUSTO-01 | Corte de custo. Recusa entrada nova quando o spread da hora calibrada consome o stop declarado no perfil. | PREP-INS-01 e PREP-AGN-01. Paralelo com AGT-REG-01 quando os arquivos forem distintos. | Teste sem MT5 real. UTC 12 com offset declarado −3 cai na hora 9. Spread acima do limiar bloqueia. Sem offset declarado, a hora permanece UTC. Sem spread calibrado, a entrada fica recusada com motivo visível. |
| AGT-FALHO-01 | Rompimento falho. Sinal novo: o preço volta para dentro do canal e o stop fica no extremo que falhou. | AGT-REG-01. Onda 2. | Chave no `REGISTRY` e em `DETAILS` no mesmo passo. `SIGNALS` recebe a chave com a tríade exata. Exportar Ultra sem o registro levanta erro. |
| AGT-PREG-01 | Pregão do símbolo: impulso na abertura, silêncio no miolo e zeragem no fim da sessão gravada. | PREP-INS-01, AGT-REG-01 e AGT-CUSTO-01. Paralelo com AGT-SAIDA-01 na onda 3. | Sessão própria 08:00–17:00 usa a sessão gravada. Fora da sessão e no miolo a entrada permanece fechada. No fim, só zeragem. Fallback 09:00–18:30 quando o símbolo não tem sessão. |
| AGT-SAIDA-01 | Saída por N barras, `session_end` do dossiê e teto de perda diária. Perfil de saída, sem direção. | PREP-INS-01 e PREP-AGN-01. | Sem evidência da tríade, `export_name` recusa o arquivo Ultra. A gestão do replay permanece stop, alvo e breakeven até uma PR posterior ligar estas saídas. |

## DIAG-PLATAFORMA — ativo e agente genéricos, 05/12/2026

Registro do diagnóstico pedido em 05/12/2026. A leitura e as três ações de
preparação estão em
[DIAG_PLATAFORMA_ATIVO_AGENTE_20261205](propostas/DIAG_PLATAFORMA_ATIVO_AGENTE_20261205.md)
e na [seção do roadmap](ROADMAP.md#preparação-para-qualquer-ativo-e-qualquer-agente--05122026).
Implementadas no App em 05/12/2026. O contrato versão 1 permanece válido.
100 testes sem MT5 real passaram no Linux. Windows e o terminal real ficam
de fora. A fila P0 de 13/11/2026 não foi reordenada.

| ID | Preparação | Depende de | Aceite conferido |
|---|---|---|---|
| PREP-INS-01 | Dossiê por símbolo: sessão, filling, margem, moedas, vencimento, rolagem e apelidos. O pregão 09:00–18:30 permanece só como fallback. | Fila P0 de 13/11/2026 quando o mesmo arquivo ou o mesmo resultado forem tocados. Schema aditivo. | Teste sem MT5 real para sessão própria, fallback, apelido novo, especificação antiga e fato de vencimento/rolagem. `market_data_analyzer.py` não é fonte de vencimento. |
| PREP-AGN-01 | Perfil declarado pelo robô. Contrato versão 1 continua válido. Experts atuais seguem pelo caminho que já têm. | Mesma serialização com a fila P0. Independente de PREP-INS-01, sem editar os mesmos arquivos ao mesmo tempo. | Expert de teste com outro motor entra em catálogo, preset e campanha ao declarar perfil e adaptador. Os sete Experts de `NATIVE_PRESET_KEYS` continuam. O Python segue sem `order_send`. |
| PREP-ULT-01 | Ultra por tríade robô × símbolo × timeframe, com modo de conta e custo. Sem evidência, o estado é "sem evidência". | PREP-INS-01 e PREP-AGN-01. | A evidência sintética já citada de Donchian e S09 permanece rotulada como tal. Tríade sem passe não herda número de outro símbolo. |

## T19.54 · revisão do Ultra a cada 15 dias corridos

O estudo conserva a série histórica de 14 dias e calcula outra para a revisão a cada 15 dias. Cada política identifica o intervalo no resultado. A comparação usa os mesmos períodos, custos e critérios congelados. A regressão distingue a segunda revisão em 26 e 27 de outubro para o mesmo início em 12 de outubro.

## T19.52 · dados do Ultra — 24/11/2026

Incremento sobre a PR 388 (`b408f7e`). A calibração exclui cotações cruzadas e conserva
negócios no bruto. O consumidor do perfil UTC usa o relógio declarado da base/snapshot.
A leitura de uma especificação incompleta indica os campos econômicos ausentes e recusa
o dimensionamento. O ORB por pregão WIN usa o recorte nominal da PR 376. O ORB simples
conserva a referência legada. Foram aprovados 167 testes dirigidos no Linux em 73,11 s.
A validação de cotação pelo Tester e a conversão monetária com histórico de mercado seguem pendentes.

## T19.23/25 — contratos de preset no HADOUKEN fixado

Cinco perfis agora mapeiam os mesmos inputs da revisão anterior para as
identidades exatas do pin `d3dd3a5e9a68`. A revisão efetiva acompanha o Default
e o Manual. Pacotes históricos permanecem vinculados ao código de origem.
As regressões verificam seleção, exportação, importação e a recusa de fonte,
versão ou inputs incompatíveis. O aceite nativo de execução continua pendente.

## T17.22/T20.24 — regressões da candidata no CI Windows

A verificação da Análise offline separa a conclusão da carga das barras da
renderização da guia visível. A sessão ainda precisa exibir Gráfico,
Sazonalidade e Retornos sem conectar ao terminal. A verificação da interrupção
do Tester lê o recibo UTF-8 com a mesma codificação do gravador, preservando a
asserção da mensagem completa e a liberação dos recursos da sessão.
As duas verificações passaram no Linux e na etapa focada do CI Windows da
PR 350 em `ec2237aa11cd`. A prévia com esse SHA abriu a Análise offline para
600 barras e foi ativada com retorno preservado. Os seis checks terminaram
com sucesso, incluindo as suítes completas do Ubuntu e Windows.

## BD04 — avaliação de qualidade sem reconversões

Preços, volumes e spread reaproveitam a conversão numérica inicial. A seleção
de vigência retorna cedo quando a janela e o corte não oferecem candidatos.
Na medição sintética, 35 avaliações passaram de 2,069 s para 0,382 s e 24
consultas de contexto de 0,766 s para 0,169 s, com respostas idênticas.
Na repetição em ordem inversa, as avaliações passaram de 9,252 s para
3,118 s e os contextos de 3,306 s para 1,289 s. A pressão do host variou
entre as rodadas e a saída serializada permaneceu idêntica.
Passaram 96 testes. O pacote v3 legado mantém a exportação byte a byte.
O cenário de três ativos passou. No de seis, o teste atingiu 60 s. A
reabertura de uma cópia comprovou 12 execuções gravadas e 126 células.

## BD04 — gravação de OHLCV com lotes de parâmetros

O upsert reutiliza a instrução ao gravar as barras escolhidas pelos recibos.
A transação e a resolução das revisões ficam no DatabaseManager existente.
Passaram 27 testes no Linux sobre SQLite. A medição com as mesmas 753
barras registrou 9,58 s antes e 2,98 s com a instrução parametrizada.

## T20.4 — reaproveitamento do snapshot validado na captura

A captura de mercado e a captura somente de séries retornam o snapshot
reconstruído para validar o pacote. A transação confere a correspondência
dos bytes gravados. Na bancada com um ativo e dois tempos gráficos, a
fase de preparação passou de seis para quatro reconstruções de snapshot.
Passaram 36 testes, inclusive a exportação byte a byte de um snapshot v3.

## LAB-05/06 — vínculo e grade das comparações financeiras

As comparações de execuções exigem que a revisão de dados esteja vinculada
ao próprio run e confira com seu período gravado. Entre ativos, janelas com
os mesmos extremos e contagens ainda podem divergir nos horários internos.
O comparador sinaliza esse caso e o HTML permite inspecionar cada curva.
Os 24 testes anteriores ao cenário ampliado passaram no Linux. O timeout
do cenário com três ativos foi reproduzido na candidata anterior, na etapa
de preparação e antes da comparação.

## LAB-04 — calendário de expectativa por dia do mês

O Laboratório usa a agregação canônica das operações medidas em uma grade
de 31 dias. O denominador é o número de operações válidas de cada dia.
A cor acompanha a magnitude da expectativa, e o detalhe selecionável
conserva o valor, a amostra e a indicação de amostra pequena.
O viewport atualiza a altura assim que a guia é desenhada e a rolagem mantém
o gráfico completo acessível. Passaram 29 testes focados no Linux.

## T20.24 — quarentena após interrupção de preparação

O teste de falta de espaço acompanha o contrato de interrupção por orçamento.
Verifica o estado cancelado e seu motivo, a liberação do perfil, a ausência de
registro operacional e a recuperação do recibo após a quarentena.
Sete testes focados passaram no Linux, incluindo prazo e cópias interrompidas.

## LAB-02 — cancelamento e recuperação em Séries e confluências

O cálculo de cada seleção usa a própria base e o próprio cancelamento.
A captura, a leitura de vínculos e os cálculos em barras sintéticas verificam
a vigência da solicitação. A troca de base exige atualizar as fontes antes
de congelar a nova seleção. Abrir um relatório antigo preserva sua identidade.
As verificações em Tk cobrem recuperação após troca de base, cancelamento ao
abrir um relatório e comparação M7/M9 com a grade do fechamento mais curto.
O teste de cálculo confere também a ausência e a confirmação de eventos nos
pares sem observações válidas.

## T20.25 — diagnóstico de prazo do MetaEditor

Quando a compilação excede o limite, o fluxo da sessão preserva o log e
exibe o último progresso disponível. O recibo identifica a etapa em que
parou. Treze testes focados passaram no Linux.

## DASH-07 — teste de fronteira do corte gravado

O caso do Filtro C usa a data UTC persistida para testar tanto a exclusão
antes da gravação quanto a inclusão no instante declarado. O teste independe
da resolução do relógio do runner.

## LAB-07 — relação descritiva por fechamento comum

O SDK, a CLI, o HTML e o Laboratório informam o coeficiente de Pearson, a
duração comum e o número de retornos pareados por tempo gráfico. O cálculo
usa patrimônio em cotas com dados registrados, janela compatível e defasagem
zero. Lacunas e curvas constantes têm estados explícitos. O aceite preditivo
fora da amostra permanece no protocolo de pesquisa.

## T20.24 — interrupção do Tester por orçamento

A sessão histórica aplica seu fluxo de cancelamento quando o orçamento
interrompe a compilação ou o Tester. O recibo preserva o motivo e o estado
de liberação dos processos da sessão.

## T20.25 — recusa de pasta do Tester fora do Wine

Valida o caminho do perfil antes de registrar a sessão no controle de posse.
A mesma conversão de caminho serve para iniciar o Wine e identificar os
processos a encerrar. O teste cobre a recusa e a reserva válida em seguida.

## DASH-10 — vínculo da bateria e do preset à execução

O modo Robô prioriza a bateria da própria execução. A faixa nativa consulta
o recibo pelo `run_id`, respeita o corte em UTC e confere o escopo e a revisão
do Expert. A faixa mostra a revisão do preset e, quando comprovados no
recibo, os hashes do pacote e dos artefatos nativos. A qualificação do host
com sessões reais continua separada.

## DASH-07 — treino, teste e custos do Filtro C

O recibo conserva limites, amostra e tentativas por janela, configuração
econômica e contrato aplicado. O Dashboard expõe separadamente treino e
fora da amostra, inclusive quando o PF não é calculável. O corte usa o UTC
da gravação quando presente. Recibos legados mantêm a leitura conservadora.

## T7.1 — layout da Análise ao voltar à aba

A aba oculta guarda o resultado lido e aguarda sua abertura para desenhar os
gráficos. O layout usa o agendamento normal do Tk. Passaram três verificações
focadas em Linux/Xvfb, incluindo redimensionamento, rolagem e escala 2.0.
O check Windows deve ser conferido no SHA do corretivo.

## T19.33 / T20.22 — mesma estratégia entre tempos gráficos

O Laboratório, SDK e CLI aceitam seleção explícita de execuções no mesmo ativo
em tempos gráficos distintos. O comparador confere parâmetros, revisão,
snapshots e fechamento nominal de cada janela. HTML com sobreposição
selecionável, legenda e alternância de saldo e patrimônio. Serviço, CLI, Tk
em Xvfb e controles do relatório foram verificados com dados próprios.

Em Robôs, o seletor Ativo / TF lista primeiro os ativos da base. O BACKTEST
abre a revisão com todos os ativos da base e todos os timeframes marcados.
O plano mostra as exclusões e executa as combinações elegíveis no período
informado. As caixas permitem revisar um recorte. Presets nativos exportados
mantêm o ativo e o timeframe registrados no pacote.
Para Experts MQL5 sem pacote vinculado, os timeframes declarados no catálogo
orientam a pesquisa. O plano sinaliza as séries elegíveis fora dessa lista e
envia ao Strategy Tester o timeframe real de cada série.
Se houver uma conta DEMO conectada, a sessão privada do lote usa sua identidade
para selecionar a conta já salva pelo MT5.

Em Minha base, a opção de todos os timeframes usa as séries gravadas ou compõe
os alvos a partir da menor origem compatível disponível. A grade automática
vai de minuto em minuto até H1 e de hora em hora até D1. O campo adicional
aceita outros múltiplos. Cada janela começa na grade do dia da corretora e
exige todas as barras de origem. O lote congela as barras e sua procedência
nos snapshots. Estratégias Python aceitam períodos sintéticos. Experts MQL5
usam os períodos nativos e o histórico do Strategy Tester.

## T20.11 — primeira divergência do Tester e Replay

O comparador das sessões usa os instantes conhecidos do broker e confere
separadamente moeda, lucro do livro e variação de caixa do relatório. Trinta
e três testes focados passaram. O recorte cobre recibos de Tester e Replay.
A paridade integral com Python segue pendente.

## T20.9 / T13.4-P05 — atraso e validade da entrada simulada

O plano econômico congela atraso e espera máxima em milissegundos. A ordem
busca a primeira abertura disponível após ficar pronta. A espera vencida
recebe um motivo no recibo e fica sem fill. O motor existente calcula spread,
slippage, lote e PnL do preço da abertura escolhida. Quinze testes focados
cobriram o adaptador e o recibo persistido. É um cenário de preços por barra.

## T20.6 — evidência de cobertura no relatório nativo

O leitor do Tester exige um percentual único entre 0 e 100. Evidência
inválida ou ambígua mantém a cobertura inconclusiva, inclusive quando outra
linha informa 100%. Dez testes focados passaram no Linux. A cobertura da
fonte do broker segue em qualificação.

## T13.4-P07 — sessão da barra na abertura da grade

O fluxo de pesquisa vincula uma abertura H1 anterior ao início observado da
sessão somente com derivação M1 correspondente, cobertura integral no trecho
observado e uma sessão inequívoca no snapshot. A barra permanece parcial e
respeita o relógio de confirmação. O teste em SQLite cobriu abertura, falta de
derivação, cobertura incompleta e reabertura. Aceite econômico M1 pendente.

## T19.29 / SA-01-PLOT — comparação de fills entre sessões

Comparação de Tester e Replay normaliza os tickets locais mantendo os
vínculos entre ordens, posições e negócios. O perfil Triplo 1.02 usa a
conferência específica de fills e do journal. A regressão do comparador de
plot confirma igualdade com tickets diferentes e detecta vínculo alterado.
Foram aprovados 75 testes focados no Linux. O ensaio pareado, a aparência e
os estados de dados no MT5/Wine continuam em qualificação.

## T20.30-HOST1-DRIVE — campanhas e validações no pacote SQLite

Exporta campanhas de padrões quando o recorte contém todo o roster e seus
snapshots, preservando pedidos, execuções e trilha de exposição. O pacote
também preserva os resultados do Filtro C por ativo. A operação recusa uma
seleção parcial do roster. São 15 testes de pacote e campanha aprovados.


## T20.30-HOST1-DRIVE — relações persistidas no pacote SQLite

O pacote seleciona relações pelo ativo do contexto e carrega suas referências
de snapshot pelo ID canônico. Na exportação e reunião, confere se a linhagem
declarada está vinculada e se os manifestos/blocos estão presentes. O recorte
foi verificado em 44 testes de pacote, inventário e transferência de relações.


## T20.30-HOST1-DRIVE — execuções e livro no pacote SQLite

O pacote preserva o livro, execuções registradas, recibos de input, baterias,
trajetórias, enriquecimento e vínculo ao snapshot pelo ID da execução.
Uma operação de vários ativos exige que o recorte inclua todos os ativos
do run. Uma seleção parcial é recusada para preservar a amostra e o vínculo.
Regressões de pacotes, inventário e deduplicação de backtests: 37 aprovadas.


## T20.30-HOST1-DRIVE — estudos, snapshots e presets no pacote SQLite

A seleção inclui fatos e revisões analíticas, suas definições referenciadas,
snapshots e blocos compartilhados, notas e capturas de gráfico e presets com
seleções/importações associadas. O pacote falha quando faltam blocos ou revisões
selecionadas. O manifesto enumera os donos restantes. Ledger, campanhas e
relações multissímbolo continuam a exigir vínculos próprios. Regressões de
pacotes, inventário e Drive sintético: 47 aprovadas.



## T20.30-HOST1-DRIVE — reunião em coleção local de QA

`resources package-reunite PACOTE COLEÇÃO` valida o pacote e mostra o resultado
previsto. Com `--yes`, a operação verifica novamente o conteúdo e incorpora
uma base SQLite separada por origem e seleção. Repetir o mesmo pacote devolve
`already_present`. Seleções sobrepostas ou conteúdo divergente para a mesma
origem exigem resolução explícita. O banco da origem permanece intacto.
O manifesto e os dados do diretório publicado permitem consultar o resultado
após interrupção. O escopo é o transporte de séries SQLite registradas.

Launcher Linux com dados sintéticos: exportação, plano sem gravação, reunião,
repetição idempotente e resolução da tabela pelo consumidor canônico.
Os aceites de OAuth, custódia externa e famílias excluídas continuam próprios.


## T20.30-HOST1-DRIVE — transporte de séries SQLite registradas

`resources package-export --symbols ATIVO[,ATIVO] --out NOVO_DIRETÓRIO`
exporta barras, ticks e book registrados, colunas legadas, índices suportados,
logs e revisões de aquisição, calendário, barras derivadas e fatos de
instrumento disponíveis. O SQLite é criado em estágio privado e publicado após
verificar integridade, chaves e hash. O manifesto registra namespace, relógio
persistido, contagens e tabelas/views excluídas.

O recorte inclui somente famílias com seletores definidos. Views, triggers,
tabelas sem escopo registrado, snapshots, relações, estudos, presets e ledger
precisam de seus próprios seletores e dependências. O PostgreSQL tem inventário
somente leitura e ainda exige transporte próprio.


## T20.30-HOST1-DRIVE — inventário de pacotes por ativo

O comando `resources package-plan --symbols ATIVO[,ATIVO]` inventaria tabelas,
views, colunas, identidade BD03 e dependências declaradas. A abertura somente
leitura preserva o schema existente, inclusive quando faltam os controles do
App. O plano informa quais séries estão registradas, quais estão ausentes e
quais tabelas ainda dependem de qualificação pelo seu responsável. O hash
identifica o inventário, e mudanças nas linhas de mercado podem conservar o
mesmo hash de plano. A coleção de QA mantém as origens separadas.

Verificado no launcher Linux com SQLite legado sintético (hash idêntico antes e
depois), 28 testes locais e três verificações em PostgreSQL de QA. Exportação
das famílias, cópia de colunas e revisões e reunião têm incrementos próprios.


## Correções prioritárias de cálculo e confiabilidade — 13/11/2026

O proprietário definiu atuação corretiva prioritária para os achados da
análise do Stop ATR Triplo e dos vídeos complementares. Executar E14-CALC-01 →
IND-CCI-01 → IND-AGGR-01 → E14-METRIC-01 → E14-SCOPE-01 → E14-EXEC-01
em prioridade **P0**, com reprodução, regressão,
correção no caminho oficial e validação pertinente. Depois seguem
SA-01-CONTRATO e SA-01-PLOT em P1. As ampliações de presets, Expert e interface
desta demanda dependem dos aceites corretivos aplicáveis.

Os detalhes executáveis e limites de evidência ficam no
[backlog existente](propostas/LAB_SUPER_ATR_PENDENCIAS_20261024.md#correções-prioritárias).
Registrar posse, estado, branch/PR e SHA na
[fila única](../CONTINUAR_AQUI.md). Esses oito itens estão livres para assunção
após conferir o owner e a ponta atuais. A documentação registra a demanda.
A correção do produto e os aceites nativos continuam pendentes.
Os dois achados de indicadores e a análise crítica dos seis vídeos têm
[reprodução e aceites próprios](propostas/ANALYTICS_OPERACOES.md#vídeos-complementares).
O [mapa de atuação e cruzamentos](propostas/ANALYTICS_OPERACOES.md#encaminhamento-para-atuação-e-cruzamentos)
reconcilia os demais aperfeiçoamentos com as fichas F19/F20, seus responsáveis,
dependências e aceites. Conferir a fonte e registrar a posse na fila antes da
implementação de cada recorte.

## Reconferência do diagnóstico em 13/11/2026

Código composto `0e4f4c6` na PR308 com seis jobs de produto aprovados. A prévia
`2b3b274` conserva 365 hashes idênticos ao runtime publicado. A fila de 20 itens
tem 14 concluídos e seis bloqueados, com owners, evidências,
SHAs e critérios registrados. A observação de 30 min foi
aprovada sob orçamento próprio. PR302 está integrada no master `09a618c` e as
contas múltiplas da PR303 estão na composição testada. Os registros anteriores
de 07/08 de novembro representam os estados daquelas datas. [Continuidade](../CONTINUAR_AQUI.md)

Essa contagem descreve a fotografia anterior aos oito itens corretivos e de
integração acrescentados acima. A fila atual tem 28 itens, com 14 concluídos,
seis bloqueados e oito livres. Na frente independente de Recursos/Dados,
pacotes/reunião seguem após a decisão de destino, depois o consentimento e o
percurso real do proprietário. O snapshot canônico conserva
blocos tipados. O exportador OHLCV projeta oito campos e a importação grava o
store de snapshots. A preservação de todas as colunas brutas/legadas e a
reconstituição das tabelas exigem o contrato do pacote. BD03 mantém uma base
lógica por banco/schema. A proteção independente atual da base principal
possui aceite de destino/política. CI e GUI controlada possuem escopos técnicos.
Os aceites físicos, nativos e financeiros seguem seus critérios próprios.

## T20.30-HOST1-DRIVE — correção CI de 08/11/2026

Owner **Recursos/Dados**. CI anterior da PR302 (`9d55fb5`, run `42400089570`): testes Ubuntu e Windows falharam por ambiente/launcher e nome SQLite incompatível com Windows; PostgreSQL, lint e instaladores passaram. O corretivo prepara `.venv` e configuração no job de testes, usa o launcher oficial de cada plataforma e um nome SQLite portátil com conferência do conteúdo. No Linux, as duas regressões diretamente alteradas passaram em 08/11; a regressão anterior de sete módulos (`104 passed`), ShellCheck e doctor offline permanece como evidência histórica. O CI do commit corretivo e o transporte de parâmetros pelo `cmd.exe` dependem de execução no Windows CI; não inferir aceite. Preservar os demais WIPs e pins. Próxima PR após estabilização: múltiplas contas com identidade/cofre isolados e escolha explícita, somente com fixtures sintéticas.

## T20.30-HOST1-DRIVE — estado de revisão em 07/11/2026

Recursos/Dados é o dono no App; recuperação apoia a verificação. SQLite/uma conta está em revisão na PR302, com código de recuperação somente pela interface/terminal privado, snapshot consistente compartilhado com `resources.files.backup`, AES-GCM, ID remoto pré-gerado persistido e retomada após interrupção. O recibo separa snapshot, envio, checksum remoto e restauração; checksum ausente permanece pendente. Nenhuma versão remota é apagada. Download acima de 70 MB exige plano e transferência manual, mesmo em partes; ensaio valida bytes/MD5, decifração, SHA-256, contagens e `integrity_check` em QA.

Baseline 63 testes; regressão 99 aprovados, mais 28 focados no último ajuste do cofre (sobrepostos); launcher oficial Linux/Xvfb sintético aprovado, doctor 16 OK/2 avisos/0 falhas. CI do novo SHA e alvos reais têm aceites próprios.

Ordem autorizada, uma PR por incremento: estabilizar PR302 → múltiplas contas (credenciais por cliente/identidade estável, escolha explícita, verificação antes de enviar) → pacotes por ativo (inventário de todas as tabelas e dependências, namespace/relógio/revisão/hashes, catálogo protegido) → reunião (plano só leitura, QA nova, idempotência e conflitos explícitos, vínculos preservados, transação e consumidores existentes). As três últimas frentes continuam pendentes neste registro. `drive.file` permanece o único escopo. Capacidade segue observação/API, sem quota fixa.

O proprietário fará login e testes reais depois da composição sintética aprovada; até lá somente contas simuladas e dados sintéticos. PostgreSQL exige `pg_dump`/`pg_restore` e aceite separado. A recuperação privada existente permanece independente do Drive; a cópia atual do WIP neste host ainda não tem proteção externa verificada. [Continuidade](../CONTINUAR_AQUI.md) · [operação e fontes oficiais](instalacao.md#google-drive-cópia-na-nuvem-opcional).

Documento operacional para agentes (humanos ou IA, inclusive de menor capacidade)
implementarem o [ROADMAP](ROADMAP.md) **sem ambiguidade**. Antes de qualquer
tarefa, leia [AGENTS.md](../AGENTS.md) (regras obrigatórias).

## DIAG-CI-MACRO — orçamento coerente do cenário em 12/11/2026

Windows2a/131574907486 reprovou o cenário macro por RSS do processo acima de
1024MiB. Windows7df/131581528852 passou nesse cenário e reprovou somente na
verificação Node de10s. A atribuição anterior a7df foi corrigida após ler o log.
A fixture já mede RSS e declara um orçamento na coleta; a análise passava a
receber o valor padrão. O incremento propaga o orçamento existente à análise.
O serviço de produção mantém seu contrato de memória e o cenário conserva o
mesmo teto entre etapas.

Regressão com sampler controlado em1536MiB reproduziu MemoryError na primeira
análise, em3,12s. Após a correção, o cenário concluiu e recusou2048MiB, acima
do teto já declarado de1792MiB. Cinco testes de fases, relatório e limites
passaram em8,40s no Linux. Dados próprios de95 barras, um processo e um thread.
Os valores do sampler representam simulação, com memória física limitada ao
processo de teste normal. Regressão gráfica Windows e CI da ponta seguem em
validação. Integração requerida nas PR309/308; artefato2b conserva o mesmo
runtime. Logs e falhas anteriores permanecem como evidência.

## Como usar este plano

1. Pegue **a primeira tarefa não concluída** na ordem do ROADMAP cujas dependências estejam concluídas.
2. Crie um branch `tarefa/<ID>-<resumo>` (ex.: `tarefa/T1.1-upsert`).
3. Siga os **Passos** na ordem. Não pule etapas nem "melhore" coisas fora do escopo.
4. Rode **todos** os comandos da seção **Verificação**. Só continue se passarem.
5. Marque os itens de **Critérios de aceite**, faça um commit com a mensagem sugerida e abra o PR.
6. Atualize a coluna Status da tarefa na tabela abaixo (no mesmo PR).

Formato de cada tarefa: Objetivo · Depende de · Arquivos · Passos · Código de
referência · Critérios de aceite · Verificação · Armadilhas.

Comando de testes padrão (use o Python do `.venv`):

```bash
.venv/bin/python -m pytest -q          # Linux
.venv\Scripts\python -m pytest -q      # Windows
```

## Painel de status

T19.52–54 e T20.19–22 têm [marco de pesquisa com carteira concorrente, matriz e reprodução](repasse/ULTRA_PRESET_20261124.md). O histórico de planejamento abaixo conserva as dependências do aceite nativo, econômico e prospectivo.

IND-CCI-01 em validação: fórmula/consumidores/BD06/materialização2.0 e precisão
por soma compensada/centralização implementados;63 testes únicos,19 finais e
doctor16/2/0 offline aprovados. Launcher/GUI da precisão aguardam recursos.
Launcher oficial aprovou materialize/context/export em QA sintética. Prévia, CI e
paridade iCCI têm gates próprios.

E14-CALC-01 em validação: HADOUKEN PR85/569718c,169 testes portáveis em lotes,
compilação MetaEditor/Wine0/0 e25 testes App de pin/referência congelada aprovados.
Pin App em reconciliação na PR313; prévia e aceites nativos têm gates próprios.

No monitor CLI do App, a consulta exige a conta e o servidor registrados e
filtra ativo e magic. O caixa dos fills inclui comissão e taxa de entradas e
saídas observadas. Os resultados de saída continuam explícitos por fill. A
indisponibilidade de histórico ou posições é informada separadamente.

**Atualização de 03/11/2026:** a composição de desenvolvimento reconciliada é
App E14 `0993ae7`/PR279, HADOUKEN `d4d389e`/PR84 e Safety `27b8599`/PR11.
P00 e P01–P07 formam uma cadeia local de revisão; GUI C, teste LAB-10 e
regressão LAB-03 têm branches próprias. Na composição local de QA anterior,
um SQLite sintético isolado foi lido pelo launcher com entrada isolada da
branch GUI C até a guia Padrões, com recibo persistido exploratório e zero
eventos; arquivos de QA removidos. Essa composição não está instalada. A prévia do
menu segue em `57d13ee`. O guarda central compartilhado ainda impede criar
remotamente as branches de revisão; no CI de `19627c3`, Linux e os demais
jobs passaram, enquanto Windows falhou no gráfico estreito. Corretivo
`3312ea3` publicado; na ponta `0993ae7`, PostgreSQL, instaladores e lint
passaram, Ubuntu/Windows ainda executavam em 04/11 00:50 UTC.
S09 2.13 compilou e conciliou Tester/replay com pacote sintético no Linux/Wine;
DEMO ao vivo, netting, Windows físico e dado real elegível seguem gates próprios.
O registro de
fonte, testes e limite está em [continuidade](continuidade.md).

| E14-CALC-01 | P0 · Custos por fill, parciais, ciclos e métricas | Consumidor comum HADOUKEN/Analytics | em validação · HADOUKEN PR85/569718c,169 testes portáveis em lotes e compilação Wine0/0; integração App e prévia em revisão; aceites nativos/Windows próprios |
| IND-CCI-01 | P0 · Fórmula e aquecimento do CCI App | Contrato de cálculo e consumidores de Dados | livre · método atual reproduzido com27 barras sintéticas, resultado66,6667 contra referência123,8095. Corrigir e qualificar consumidores/resultados pelo plano de Analytics |
| IND-AGGR-01 | P0 · Atualização incremental do AggrVolBalance | Contrato AS_SERIES e composição HADOUKEN | livre · índices antigos selecionados em atualização intrabar/nova barra. Regressão nativa e correção pendentes. Detalhes em Analytics |
| E14-METRIC-01 | P0 · Histórico indisponível e estado das métricas | Mesmo contexto contábil de E14-CALC-01 | livre · reset antes de HistorySelect verificado no fonte, falha nativa e correção pendentes |
| E14-SCOPE-01 | P0 · Escopo de métricas, travas e zeragem | Contratos de conta/Magic/símbolo e resultados qualificados | livre · diferença de escopos observada, confirmar política e corrigir ambiguidade reproduzida |
| E14-EXEC-01 | P0 · Recuperação de operações incertas e reversão | Perfil e intenção durável existentes, escopos qualificados | livre · qualificação dirigida e correção de lacunas reproduzidas no fluxo oficial |
| SA-01-CONTRATO | P1 · Variante Triplo e compatibilidade matemática/SL/TP | Correções P0 aplicáveis e contratos de Dados/Expert/Safety | livre · fechar fórmula, seed, consenso, reentrada e saída antes de ampliar o consumidor |
| SA-01-PLOT | P1 · Plot opcional com configuração efetiva | SA-01-CONTRATO e perfil integrado | livre · comparar curvas/seed/decisões e ensaio pareado com visual ligado/desligado |
**Atualização de migração — 2026-10-24:** não haverá acesso ao host antigo **nem
ao SD**. Usar o [bootstrap e recuperação pela internet](../CONTINUAR_AQUI.md);
as verificações do pacote SD do dia21 são históricas. Código/diagnóstico no
GitHub; banco e contexto privado na página pessoal ChatGPT com manifesto próprio.

**Reteste pelo atalho — 2026-10-24:** o proprietário encontrou falhas em Séries e
confluências, catálogo restrito, desalinhamento de Horários e visões ausentes.
O Laboratório está **incompleto, com aceite funcional reaberto**. [Backlog com
todos os pontos, donos e aceites](propostas/LAB_SUPER_ATR_PENDENCIAS_20261024.md).
Prompts independentes: [Laboratório](repasse/PROMPT_LABORATORIO_GRAFICOS_20261024.md)
e [Expert Super ATR](repasse/PROMPT_EXPERT_SUPER_ATR_MTF_20261024.md).
Cálculo/persistência Super ATR são dependência da frente de dados já existente.

**Continuidade pré-formatação (2026-10-21):** clones GitHub/pins/WIP e ensaio
SQLite conferidos no host atual; [roteiro](repasse/RECUPERACAO_POS_FORMATACAO_20261021.md)
e verificador somente leitura conferidos. Complemento privado de142 MB salvo no SD
que o proprietário manterá fora da formatação: hashes,43 tabelas e leitura do histórico
verificados a partir da mídia. Preservação de desenvolvimento concluída; ambientes/caches
são recriados. Validação no novo SO e aceites operacionais permanecem pendentes.
A frente HADOUKEN49–60 está no mapa de pendências, sem integração automática.

**Repasse de 2026-10-21:** instalação consolidada até AppPR171/ac7af2c3,
Hec550d77/Safety1.8.0; fila172–177 ainda não integrada/instalada. Registro de
entregas, limites, evidências e limpeza segura no [repasse](repasse/INTEGRACAO_20261021.md).
A publicação documental não conclui T19.34, T20.12 completa, aceites nativos ou
outros itens do plano. O WIP e os dados/backups do proprietário foram preservados.

| ID | Tarefa | Depende de | Status |
|---|---|---|---|
| PREP-INS-01 | Dossiê do instrumento para qualquer símbolo futuro | Fila P0 no mesmo arquivo ou resultado; [diagnóstico](propostas/DIAG_PLATAFORMA_ATIVO_AGENTE_20261205.md) | Implementado em 05/12/2026 em `instrument_dossier.py`. Sessão própria, fallback, apelido, especificação antiga e fatos de vencimento/rolagem cobertos sem MT5 real. Não desloca a fila P0 de 13/11/2026 |
| PREP-AGN-01 | Perfil declarado do agente, com o contrato versão 1 ainda válido | Fila P0 no mesmo arquivo ou resultado; independente de PREP-INS-01 | Implementado em 05/12/2026 em `robots/agent_profile.py` e no contrato 2. O contrato 1 continua fechado. Experts da allowlist seguem pelo pacote |
| PREP-ULT-01 | Ultra como evidência da tríade robô, símbolo e timeframe | PREP-INS-01 e PREP-AGN-01 | Implementado em 05/12/2026 em `laboratory/ultra_evidence.py`. Sem a tríade, o estado é "sem evidência". `full_reference_execution` permanece falso |
| AGT-REG-01 | Porteiro de regime: uma família por barra fechada | PREP-AGN-01; fila P0 no mesmo arquivo ou resultado | Código em `combo_book.py` em 05/12/2026. Aceite em `tests/test_combo_agents.py`, execução pendente neste host. Não desloca a fila P0 de 13/11/2026 |
| AGT-CUSTO-01 | Corte de custo pelo spread da hora calibrada | PREP-INS-01 e PREP-AGN-01; paralelo com AGT-REG-01 em arquivos distintos | Código em `combo_book.py` em 05/12/2026. Aceite no mesmo teste, execução pendente neste host. Não desloca a fila P0 de 13/11/2026 |
| AGT-FALHO-01 | Rompimento falho, primeiro sinal novo do combo | AGT-REG-01; onda 2 | Código em `strategies/failed_breakout.py` em 05/12/2026. Fora de `SIGNALS` até a tríade exata. Aceite no mesmo teste, execução pendente neste host |
| AGT-PREG-01 | Pregão do símbolo em três fases da sessão gravada | PREP-INS-01, AGT-REG-01 e AGT-CUSTO-01; onda 3 | Código em `combo_book.py` em 05/12/2026. Aceite no mesmo teste, execução pendente neste host. Não desloca a fila P0 de 13/11/2026 |
| AGT-SAIDA-01 | Saída de tempo, de sessão e teto de perda diária | PREP-INS-01 e PREP-AGN-01; paralelo com AGT-PREG-01 | Código em `combo_book.py` em 05/12/2026. Exportação Ultra continua exigindo a tríade. Aceite no mesmo teste, execução pendente neste host |
| CI-PORTABILITY | CLI de pesquisa com configuração própria e recibo UTF-8 em checkout limpo | CI da PR254 | Corrigidas as fixtures de Super ATR e protocolo; diretório de trabalho isolado, igualdade e integridade do recibo preservadas.28 testes aprovados; doctor16/2/0. Timeout intermitente de retomada assíncrona no Windows é uma falha distinta, ainda em investigação; CI remoto da ponta tem estado próprio |
| MEN-00 | Registrar contrato Q/P/N, fontes, plano detalhado e prompt de menções na internet | Pedido do proprietário29/10/2026 | Planejamento registrado no [capítulo18 de Dados](dados/PLANO_ESTRUTURA_DADOS.md#18-menções-na-internet--quantidade-positivo-e-negativo); [prompt](repasse/PROMPT_MENCOES_MERCADO_20261029.md). Entrega documental, sem implementação ou aceite de fonte/classificador |
| MEN-01 | Contrato executável Q/P/N, identidade e chave de checkpoints | MEN-00 + BD03/04/06 | Implementado/validado no host:73 testes e CLI=SDK, quatro escopos/cursores isolados e classificação tardia preservada; versões por escopo completo, três definições NUMBER, contagens/ausências/tempo explícitos; sem novo store/journal. [Inventário/contrato](dados/PLANO_ESTRUTURA_DADOS.md#1811-inventário-e-contrato-executável-men-01). Captura/classificação/consumo final permanecem MEN-02…08 |
| MEN-02 | Contrato de lote, capacidades documentadas e ingestão de fixture | MEN-01 | Implementado/validado no host: deduplicação/publicações, populações e ausências explícitas, Q/P/N+checkpoint atômicos e SDK/CLI.83 testes aprovados/3 PG pendentes no host. [Contrato](dados/PLANO_ESTRUTURA_DADOS.md#1812-adaptador-de-lote-e-ingestão-canônica-men-02). Acesso real/classificador qualificado seguem MEN-03/04 |
| MEN-03 | Primeira fonte pública, painel e retomada | MEN-02 + API elegível | Implementado/validado no host:HN/F05,24 itens reais e Q1 por oráculo independente, source clock sem backdating, SIGKILL/roster retomado e SIGINT sem contagens.90 testes/3 PG pendentes no host; P/N aguardam MEN-04. [Contrato/provas](dados/PLANO_ESTRUTURA_DADOS.md#1813-primeira-captura-pública-men-03--painel-hacker-news) |
| MEN-04 | Classificação tardia por objeto | MEN-03 | Implementada e qualificada somente em44 casos próprios de inglês controlado; precisão P90,9%/N100%, recall P100%/N90%,2 erros preservados. Sem validação humana independente/representativa nas fontes. [Escopo](dados/PLANO_ESTRUTURA_DADOS.md#1814-classificação-men-04--domínio-controlado-em-inglês) |
| MEN-05 | Catálogo e snapshots sem preço | MEN-04 | Implementado: snapshot canônico v5 opt-in, mesmas definições/histórico/transporte, importação idempotente e cortes antigos preservados; sem OHLCV fictício. PR241 |
| MEN-06 | Laboratório por janela | MEN-05 | Implementado: Séries e confluências → Séries por janela, Q/P/N legíveis, abstenções, SMA canônica, espera/cancelamento/erro; relação descritiva forte e nula pelos motores existentes. PR242;99 testes no host e93 PG no CI |
| MEN-07 | Segunda fonte independente | MEN-06 | Implementado: Stack Overflow via API Stack Exchange,16 perguntas reais retomadas, Q1/P0/N0/1 abstenção, quota/cooldown persistidos, HN e preços preservados; fonte/prévia oficiais. PR243;125 testes no host e96 PG no CI |
| MEN-08 | Proteção, regressão e handoff | MEN-06/07 | Fechamento na branch codex/mencoes-aceite; corrida PG no cadastro comum corrigida, preservando imutabilidade/idempotência. Pacote privado160 arquivos/30 bases de QA restaurado por hash, sem corpus bruto/base do proprietário. [Quadro de aceite e limites](dados/PLANO_ESTRUTURA_DADOS.md#1818-aceite-integrado-proteção-e-continuidade-men-08) |
| MEN-SOCIAL | Painéis Reddit/X/YouTube no coletor canônico, com acesso oficial | MEN-08 + BD14/19 | Adaptadores implementados: IDs congelados/retomada, GET via Composio CLI, catálogo passivo e quota separada;77 testes no host/4 PG. Captura real aguarda conexões/aprovações; [contrato e limites](dados/PLANO_ESTRUTURA_DADOS.md#1820-painéis-sociais-explícitos--men-social), sem alegar cobertura geral |
| MEN-PT | Classificador português versionado e avaliação rastreável | MEN-04/08 + contratos Q/P/N | Implementado opt-in:36 casos próprios de desenvolvimento/30 avaliação, P/N precisão100%/recall87,5%,2 erros preservados.28 testes/1 PG e launcher CLI; revisão humana/amostra real continuam pendentes. [Contrato](dados/PLANO_ESTRUTURA_DADOS.md#1821-português-e-avaliação-reproduzível--men-pt) |
| BD06-MACRO | Fontes econômicas datadas, revisão e fases no candle/HTML | Feature store/journal/snapshots + vínculos explícitos | Implementado BCB SGS11/FRED USREC sem publicação retroativa.23 núcleo/6 UI/10 produtor (sobrepostos),3 PG, launcher real FRED12 meses e relatório820×680. BCB timeout conservado; sem previsão/causa ou aceite financeiro. [Contrato](dados/PLANO_ESTRUTURA_DADOS.md#1822-fontes-econômicas-e-períodos-no-candle--bd06-macro) |
| BD16-PROTOCOL | Família estatística registrada, janelas temporais e multiplicidade | Associações e ledger de experimentos existentes | Implementado:16 testes finais,1 PG,42 regressões anteriores aprovadas (sobreposição). Launcher registrou/avaliou18 testes e exportou recibo/HTML. Expurgo, Bonferroni e exposição preservados. Sem selo de reserva inédita, previsão ou rentabilidade. [Uso](sdk/laboratorio_series.md#avaliação-estatística-registrada) |
| LAB-FINANCIAL | Comparar runs no mesmo ativo ou mesmo preset entre ativos | Store/backtester/valuation existentes | Implementado:24 testes iniciais aprovados,45 regressões e3 finais UI (sobreposição),1 PG. Launcher/HTML/SDK preservam operações, PnL, saldo, patrimônio e DD completo; recibos incompatíveis separados. Sem refazer backtest ou qualificar estratégia. [Uso](sdk/laboratorio_series.md#comparação-financeira-de-execuções-gravadas) |
| LAB-INSPECTOR | Cursor/zoom temporal, tabela→candle e execução conciliada | Gráficos/estudo + ledger/trajectories/snapshots existentes | Implementado:37 regressões UI/1 skip,16 novos aprovados e3 UI finais (sobreposição),1 PG. Launcher confirmou cursores/zoom, cronologia→candle e22 observações congeladas; HTML navegável. Corrigida largura de aviso Windows pelo viewport. MT5/operacional permanecem sem aceite. [Uso](sdk/laboratorio_series.md#inspetor-temporal-e-execução-vinculada) |
| T20.30-HOST1 | Bootstrap de desenvolvimento em host limpo e recuperação remota sem SD | Fonte publicada + instaladores/verificador existentes + pacote privado conferido | Implementação e validação do wrapper/restore no host Linux atual; [roteiro e limites](repasse/NOVO_HOST_20261024.md). Git/ambiente/companions/checks/atalhos coesos; fontes fixadas e parte privada separada. Novo SO, Windows físico e aceites financeiros próprios. Não conclui LAB-01…10/SA-01/02 |
| AIA-01 | Workflows SDK/CLI para agentes: discovery completo, sessões, gráficos/indicadores, presets e recibos | BD19c1 + Session/Consent/PresetExecution + G19 visual | Implementado; CLI PLAY/REPLAY e PNG próprios validados Linux/Wine. [Contrato](agente.md), [evidência](evidencias/AIA_01_SDK_AGENTES_20261023.json). 100 dirigidos finais e2952/251 ampla (cortes descritos na evidência); prévia instalada. CI do último HEAD, causa dos timeouts herdados e Windows físico têm gates próprios; sem aceite financeiro |
| AIA-02a | Catálogo nativo de Estudo pelo SDK/CLI, mesma fábrica/ownership e espera do layout inicial | AIA-01 + HPR75 | Implementado;2994/251 suíte ampla,108 dirigidos/176 regressão (sobrepostos),38 nativos via102 pedidos CLI reais,0/0 e doctor20/1/0. [Contrato](sdk/study_cli.md), [evidência](evidencias/AIA_02A_ESTUDO_CLI_20261023.json). CI da ponta/Windows físico próprios; dados/fontes H preservados |
| AIA-02 | Extensões tipadas de Estudo/indicadores e controle da reprodução | AIA-01 + contratos específicos | Parcial: catálogo nativo entregue em AIA-02a; demais contratos pendentes, sem automação de mouse como substituto |
| T20.22-LAB1 | Laboratório de séries/confluências, comparação entre TFs, ampliação e ponte para presets | AIA-02a + snapshots/registry/estratégias/Default-Manual existentes | **Incompleto; aceite funcional reaberto após reteste do proprietário pelo atalho.** PR210 contém implementação inicial52/11/5visões, não conclusão. LAB-01…10 registram falhas/ausências e aceites. Evidência histórica preservada:16Tk; ampla3014/259 com retorno143 após resumo; seleção20/15 saída0. Prévia7c66fed; seis perfis bloqueados por pin/closure. CI/Windows/operacional próprios. [Repasse atualizado](repasse/T20_22_LABORATORIO_CONTINUIDADE_20261024.md) |
| LAB-SA-00 | Registrar reteste, backlog, fronteiras e prompts independentes | Retorno do proprietário de24/10/2026 | Registro documental concluído nesta branch; não corrige runtime nem concede aceite. [Mapa](propostas/LAB_SUPER_ATR_PENDENCIAS_20261024.md) e prompts vinculados acima |
| LAB-AUD-01 | Auditoria executada de qualidade, compatibilidade e eventos retidos | T1.8 + BD06/snapshots v3 + LAB-07 | Checker ampliado; GUI/CLI recusam preços/cronologia inválidos, distinguem métricas indefinidas de zero e mostram amostra/exclusões. Snapshots v3 preservados, eventos distintos nos pares/holdout, recarga de fontes sem cliques duplicados. Regressões finais 124+12 aprovadas; ampla 3362/59, duas falhas delimitadas, cobertura 81,34%. Relógio/cobertura e nativo/Windows seguem sem aceite. [Diagnóstico e aceite](repasse/T20_22_LABORATORIO_CONTINUIDADE_20261024.md#auditoria-executada-e-correções-de-qualidadeeventos--28102026) |
| LAB-UX-01 | Legibilidade de Volatilidade × horário e espera visível nas consultas/cálculos | Retorno do proprietário + componentes/fila existentes | Horários nas linhas e três faixas nas colunas, valores completos e n visíveis. Espera animada na área de status existente, sem reduzir a altura das páginas; contexto, tempo e concorrência. 126 regressões iniciais e 39 após o ajuste final de escala, todas aprovadas; oito estados GUI com QA sintética. Doctor offline 16/2/0; CI de cada SHA tem estado próprio. [Percurso e limites](repasse/T20_22_LABORATORIO_CONTINUIDADE_20261024.md#legibilidade-da-matriz-e-espera-visível--28102026) |
| LAB-01…04 | Catálogo real, Séries/confluências, cabeçalho Horários e modernização gráfica | T18.6/8 + T20.22-LAB1 + leitura canônica de Dados | **Parcial (27/10)**: inventário e matriz indicador × indicador reais via `relation_matrix`; indicador × alvo aguarda produtor T18.6; percurso real bloqueado pelo contrato de relógio com horário de verão (Dados) e base ativa vazia. **Pendente**: reprodução e correção no atalho; catálogo sem lista fixa, erros/indisponibilidade úteis, geometria sincronizada, gradientes/valores horizontais/amostra em detalhe |
| LAB-05…08 | Estratégias/robôs no mesmo ativo; preset idêntico entre ativos; estratégia entre TFs/predição; bancada do ativo com indicadores/anotações | T19.33 + T20.22/23 + serviços de dados/runs e protocolo estatístico | **Pendente**: quatro percursos distintos, identidades e cobertura explícitas; correlação descritiva não qualifica previsão; ferramentas reutilizáveis e SDK/CLI |
| LAB-09/10 | Presets/closure e integração CLI/SDK/atalho com monitores | F19 + AIA-02 + T20.30 | **Pendente**: qualificar perfis sem waiver de pins, publicar composição e testar pelo atalho central/menu, handheld/dock/DPI/temas/ampliar-restaurar; uma tarefa por PR |
| SA-REF-01-OPS | Preparação operacional DEMO SA-REF-01 | Reconciliação/Tester e Session existentes | Deduplicação por origem invariável à ordem; auditoria UUID/inputs/deal→posição/saída demonstrada com novembro sintético; política de encerramento individual e proposta DEMO aguardando aprovação. [Roteiro](sdk/demo_operacional.md#sa-ref-01--proposta-operacional-para-2-novembro-2026-aguarda-autorização). Preserva histórico, SA-01 e gates nativos/financeiros |
| SA-01 | Expert Super ATR com confirmação entre tempos gráficos | G19.9/13/15 + contrato de estratégia + risco/executor/host existentes | Candidato0.1 implementado no gerador App/host HADOUKEN fixado: confirmação fechada, seed/prefixo e deduplicação; entradas desligadas e gate Tester+DEMO.75 regressões/31 finais (sobrepostos),7 contratos H, corpo MQL real em shim e MetaEditor4 fontes0/0. Aceite Tester/DEMO/Windows físico e financeiro pendentes. [Uso/limites](sdk/super_atr.md#expert-de-pesquisa-sa-01) |
| SA-02 | Cálculo/persistência e coluna/projeção consultável Super ATR | EST-IND + BD06/07/18/19 + fórmula/janela/seed acordadas | Implementado no produtor/store/journal existentes:4 séries versionadas e fonte congelada; header/adaptador fixados, seed e disponibilidade local explícitos.26 testes dirigidos,2 PostgreSQL isolados; SMA/EMA240 barras versus referência Decimal50 (erro máximo1,43e-14), launcher960 fatos/221 barras válidas. Não certifica MT5/Expert/Profit. [Uso e limites](sdk/super_atr.md#persistência-sa-02) |
| EST-IND | Indicador estratégico + série em banco | Contrato matemático/dados próprio | Pendente, fora do foco atual |
| OMNI-M | Amadurecimento OMNI | Definição/contrato a consolidar | Pendente, fora do foco atual |
| EST-OP | Estratégia operacional | Indicador/dados/qualificação estatística/operacional | Pendente; disponibilidade CLI não concede aceite financeiro |
| G19.1 | PLAY do painel manual sem backtest | Painel manual revisado e controles existentes | Validado:2901 testes/52 pulados,65 dirigidos; doctor16/2/0 em perfil isolado. Sem run fictício e sem dispensar conta/stop/limites/kill. [Registro](propostas/G19_ESTUDO_NO_GRAFICO.md); instalação pendente, Windows físico pendente |
| G19.5 | Notas com fotografia imutável no gráfico | Contrato MT5/Common e registry existentes | Em validação:2911 testes/52 pulados,27 dirigidos, doctor16/2/0, nativo216/0 por96/144 DPI; instalação pendente. [Contrato](propostas/G19_5_NOTAS_E_FOTOGRAFIA.md); instalação pendente |
| G19.6 | Lápis e coloração pelo catálogo | G19.5 | Validado:2930 testes/52 pulados/3 avisos,98 dirigidos, doctor16/2/0, nativo302/0 por96/144 DPI; instalação pendente. [Contrato](propostas/G19_6_LAPIS_COLORACAO.md) |
| G19.7 | Indicadores múltiplos e agrupamento | G19.6/catálogo | Validado:2932 testes/52 pulados/3 avisos,40 dirigidos, doctor16/2/0; nativo/instalação da composição em validação. [Contrato](propostas/G19_7_INDICADORES_AGRUPADOS.md) |
| G19.8 | Composição e distribuição para teste pelo atalho | G19.1–7 | Validado Linux/Wine: App2949/52, Framework87, Safety3; nativo342/0 por96/144 DPI e pixels completos; SDK/ativos por hash; canal de desenvolvimento com retorno, Windows físico pendente. [Procedimento](propostas/G19_8_DISTRIBUICAO.md) |
| T20.30 — prévia do proprietário | Disponibilizar desenvolvimento pelo atalho habitual | Composição local172–177 +182 e continuidade178–181 | Preparação de prévia autorizada para teste; ambiente/dados compartilhados, dois atalhos coerentes e retorno preservado. [Procedimento](TESTAR_DESENVOLVIMENTO.md); não concede aceite manual/nativo |
| T19.33 — adendo TFs | Ordem crescente e Todos no backtest do card | Seletor T17.28, presets/capacidades e fila existentes | T19.33a/b implementados na UI/SDK/CLI: ordem/aliases/seleção, plano pendente com dados/parâmetros/preset congelados e exclusões, execução/cancelamento/retomada nos serviços atuais; PLAY/REPLAY individuais. Default/Manual mantêm TF interno. Validação/limites na [continuidade](continuidade.md#backtest-com-todos-os-tempos--30102026-t1933b). CI/Windows físico e aceite nativo próprios; [escopo](propostas/BACKTEST_MULTITF_COMPARACAO.md) |
| T20.24b — adendo ativos | Seleção múltipla e orçamento | BatchRunner/ResourceGovernor/Budget/contexto existentes | Implementado/validado no host: produto ativo × TF revisável na UI/SDK/CLI, dados/preset congelados, cancelamento/retomada e MQL5 serial contratual. 171 testes +2 CLI finais (sobreposição); launcher com 1/3/6 ativos e GUI com18 jobs. Medições/pausa gráfica/gates na continuidade; sem scheduler novo |
| T20.25b — adendo retenção | Preservação e limpeza dos artefatos referenciados pelo lote | Isolamento/Recursos/Budget existentes | Implementado/validado no host: pacotes e tentativas nativas vinculados no journal, limpeza serializada entre configurações e recuperação após queda comprovada. 195 testes aprovados; launcher GUI/CLI com base própria preservou pacote/sessão e restaurou quarentena. Sem expurgo novo; aceites/gates na continuidade |
| T20.22/23 — adendo comparação | Gráficos da estratégia com mesma revisão de preset em todos os TFs | Histórico/consulta por preset e escopo T19.33 | Implementado/validado no host: IDs/revisão exatos do journal na UI/SDK/CLI, matriz/curvas/inspeção e HTML; distingue configuração de cobertura temporal comum, sem executar ao abrir. 96 regressões e35 finais aprovadas (sobreposição); launcher com21/63/126 resultados, espera e paginação21TFs. Consulta126 levou72,8s; otimização canônica BD03/T20.4 e gates HTML/CI/nativo na continuidade |
| T20.4-PERF | Reconstrução dos blocos diários dos snapshots | Leitor canônico datasets, qualidade/vigência e comparação PR260 | Implementado/validado no host: blocos equivalentes de tipos primitivos/datas sem fuso usam uma conversão por coleção; tipos complexos conservam leitura progressiva por bloco e todas as verificações. Baseline126;238 finais aprovados/1 PG pulado no host. Launcher com21/63/126 resultados idênticos;126 em46,3s, com limite original120s e base de QA inalterada. Decoder3786→378 chamadas nos63 resultados; GUI com espera/paginação/detalhe. Prévia/CI e limites na continuidade |
| Continuidade 2026-10-21 | Validar host, clones e restauração preservada | Repasse App179 e SD | Validada no host encontrado: três clones/fsck, 43 tabelas e histórico reabertos em leitura; 56 testes, doctor20/1/0. [Registro](repasse/RETOMADA_VALIDADA_20261021.md); novo SO não comprovado |

| T17.28 — correção REPLAY | Exibir e operar botões do painel de gestão no Tester | Sessão própria e observador existentes | Parcial Linux/Wine: painel visível com mesmo DISPLAY na compilação/replay; 84 testes e doctor20/1/0. Cliques manuais não aprovados; adaptação experimental retirada, PR draft sem instalação. [Escopo e evidência](sdk/replay_painel_manual.md); Windows físico pendente |
| T17.28 — monitor PLAY/REPLAY | Monitor de lançamento, gráfico funcional e escolha de visibilidade | Composição G19 e sessões próprias | Correção Linux/Wine em revisão: prefixo temporário por sessão visível; replay desenhado e avançando em1280×800/1920×1080,160 dirigidos/1 exclusão prévia, doctor20/1/0. PLAY manual DEMO visível/oculto com telemetria, carteira inalterada e sem ordens. CI/Windows físico/retorno do dock próprios. [Contrato](sdk/play_replay_monitores.md) |
| B-11 | Política de versões SDK/sidecars e migração | — | ✅ política integrada M132/7e2178a e H14/d018f6c; SDK1 preservado; [política](sdk/versionamento-contratos.md); sem mudança de runtime |
| T19.3 (conexão) | Inspeção e leitura de geração na transação recebida | T19.3 | ✅ concluída, [PR130](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/130); seis checks1092762,1439Ubuntu/44PG/1541WindowsCI,38 locais compatíveis; [causa e evidência](analytics/T19.3_CONEXAO_SNAPSHOT.md); Windows físico pendente |
| T19.6 | Pivôs causais Fractals/ZigZag | T19.3 | ✅ concluída, [PR131](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/131); #130 integrada antes; seis checks6a9d580:1467Ubuntu/48PG/1569WindowsCI;117 locais compatíveis/61 caminhos finais, doctor21/1/0;720 fatos atuais+720 anteriores preservados; [contrato e rematerialização](analytics/T19.6_PIVOS_CAUSAIS.md); Windows físico pendente |
| T19.14 | Trajetórias temporais de trades e ciclos | T19.1, T16.1/2/3 | ✅ integrada no [PR113](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/113), merge bd5cb6d; evidências compatíveis reaproveitadas; Windows físico pendente |
| T0.1 | Instaladores automáticos Windows/Linux + bootstrap | — | ✅ concluída |
| T0.2 | CI (GitHub Actions) com testes e instaladores | T0.1 | ✅ concluída |
| CONN-STARTUP | Aguardar início assíncrono do MT5/ponte sem falso aviso de abertura | Conector/ciclo nativo/fila UI existentes | Corrigido: espera cooperativa de até60s, uma abertura por tentativa, backend inicialmente ausente resolvido novamente, estado neutro/progresso e diagnóstico de canal separado.71 núcleo/offline,72 recorte anterior e6 cenáriosUI (sobreposição), launcher controlado; cold start nativo/Windows físico não certificados. |
| T0.3 | Validação manual dos instaladores em máquinas limpas | T0.1 | ⏳ parcial: Linux (família Arch) validado com MT5 real; demais ambientes pendentes (docs/validacao_instaladores.md) |
| T1.1 | Upsert no banco (reextrair sem erro/duplicata) | — | ✅ concluída |
| T1.2 | Salvar por bloco + tabela de controle + retomada | T1.1 | ✅ concluída |
| T1.3 | Atualização incremental | T1.2 | ✅ concluída |
| T1.4 | M1 via `copy_rates_range` | — | ✅ concluída |
| T1.5 | Não sobrescrever o spread histórico | — | ✅ concluída |
| T1.6 | Base de tempo (fuso) explícita | T1.1 | ✅ concluída |
| T1.7 | Nomes de tabela sem colisão | T1.1 | ✅ concluída |
| T1.8 | Relatório de qualidade dos dados | T1.2 | ✅ concluída |
| EXTR-01 | Qualificar o ciclo do extrator e corrigir a primeira lacuna comprovada | Fluxo F1/F3; candidata T13.3b | ✅ concluída Linux/Wine, [PR117](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/117), merge a92cd8a; 1468/18/3 e seis checks reaproveitados; sete casos em master aprovados; DEMO CLI 2880→3600, repetição/reabertura/CSV exatos e UI Cancelar/retomada/exportação 4736 únicas; doctor 21/1/0; Windows físico pendente |
| EXTR-02 | Ponte em segundo plano, idempotência e posse do processo | EXTR-01 | validada no Linux, [PR123](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/123); 1482/18/3 saída0, cobertura77,64%; 14 focados, ShellCheck e doctor21/1/0; ciclo Wine real + consulta DEMO11barras; seis checks CI aprovados no43a4035; Windows físico pendente |
| T2.1 | `mt5_backend`: MT5 local (Windows) ou via ponte (Linux) | T0.1 | ✅ concluída |
| T2.2 | Usar o backend em todo o código (sem `import MetaTrader5` direto) | T2.1 | ✅ concluída |
| T2.3 | Tirar Tkinter do núcleo | — | ✅ concluída |
| T2.4 | Gestão de processos multiplataforma | T2.2 | ✅ concluída |
| T2.5 | `initialize()` com `windows_path` no Linux | T2.2 | ✅ concluída (validação com MT5 real: T0.3/T2.6) |
| T2.5 (corretivo) | Reutilizar ligação MT5 correspondente e preservar sessão emprestada | T2.5 | ⏳ implementado/em revisão: [contrato e limites](sdk/conexao_reutilizada.md); provedor DEMO real25→49barras em base privada, reabertura/recuperação/exportação e UI online; CI e instalação pendentes; não conclui T2.6 |
| T2.6 | Teste de paridade Windows × Linux | T2.5 | ⏳ parcial: `scripts/parity_check.py` criado e lado Linux extraído; falta o lado Windows |
| T3.1 | CLI `mt5x` | T1.3, T2.2 | ✅ concluída |
| T3.2 | Agendamento (cron/systemd/Agendador de Tarefas) | T3.1 | ✅ concluída (cron e schtasks; systemd não) |
| T3.3 | `pyproject.toml` (substitui `setup.py`) | — | ✅ concluída |
| T3.4 | Timeframes como enum próprio | T2.2 | ✅ concluída |
| T4.1 | Remover arquivos mortos e unificar pontos de entrada | T0.1 | ✅ concluída |
| T4.2 | Logging centralizado | — | ✅ concluída |
| T4.3 | Provedor MT5 falso + testes do extrator e do banco | T2.1 | ✅ concluída (cobertura: banco 70%, extrator 72%, backend 93%; mínimo de 60% verificado no CI) |
| T4.4 | Atualizar `docs/arquitetura.md` e `README.md` | F1, F2 | ✅ concluída |
| T4.5 | Remover módulos "enhanced" não usados | T4.3 | ✅ concluída (3 removidos; 2 mantidos com justificativa) |
| T5.1 | Exportação Parquet / DuckDB | T1.1 | ✅ concluída |
| T5.2 | PostgreSQL / TimescaleDB | T1.1 | ✅ concluída (hypertable conferida no host com TimescaleDB 2.30.2 em contêiner, 2026-10-12) |
| T5.3 | Coleta de ticks | T1.2 | ✅ concluída (CLI `mt5x ticks`; na GUI ainda não) |
| T5.4 | Snapshots do book (DOM) | T5.3 | ✅ concluída (CLI `mt5x book`) |
| T5.5 | Fonte externa real (importação CSV) | T1.2 | ✅ concluída |
| T5.6 | Pastas de dados por usuário (`platformdirs`) | T3.3 | ✅ concluída (sem dependência nova) |
| T6.1 | Indicadores puros (`strategies/indicators.py`) | — | ✅ concluída |
| T6.2 | Seis estratégias com interface comum (`gerar_sinais`) | T6.1 | ✅ concluída |
| T6.3 | Backtester com custos reais e dimensionamento por risco | T6.2 | ✅ concluída |
| T6.4 | Validação: walk-forward, robustez ±20%, Monte Carlo, Filtro C | T6.3 | ✅ concluída |
| T6.5 | Especificações do símbolo (`_symbol_specs`) e leitura de OHLCV do banco | T1.1 | ✅ concluída |
| T6.6 | Triagem de ativos: Filtro A (eliminatório) e Filtro B (score 0–100) | T6.1, T6.5 | ✅ concluída |
| T6.7 | CLI `strategies/specs/backtest/validate/screen/report` + relatório HTML + menu na GUI | T6.4, T6.6 | ✅ concluída |
| T6.8 | Documentação `docs/estrategias.md` | T6.7 | ✅ concluída |
| T7.1 | Interface em abas com tema, inventário da base e análise (gráficos e números de estudo) | T1.8, T6.1 | ✅ concluída (teste da janela roda só onde há display; no CI Linux ele é pulado) |
| T7.2 | Tabelas de ativos (favorito, volume, robô lucrativo, status, benchmark, seleção), ordenação e bateria de backtests em segundo plano pela interface | T7.1, T8.3, T11.5 | ✅ concluída (símbolos na tela, robô MQL5 com MT5 real e Windows não conferidos; veja a tarefa) |
| T8.0 | Plano da Fase 8 (robôs) e mudança de escopo registrada | T7.1 | ✅ concluída |
| T8.1 | Catálogo de robôs: leitura de MQL5/presets, classificação de risco, tabelas `_robots*`, CLI `mt5x robots` | T8.0 | ✅ concluída (só a tabela `_robots`; `_robot_runs` e `_robot_checks` entram nas tarefas que as usam) |
| T8.2 | Aba "Robôs": cards, filtros, importação e painel "Visão geral" | T8.1 | ✅ concluída (mini-curva de capital fica para a T8.3, que grava as execuções) |
| T8.3 | Backtest pelo card (robôs Python) e aba Backtest | T8.2 | ✅ concluída |
| T8.4 | Ferramentas MT5: instalar arquivos, compilar e ler o log do MetaEditor | T8.1 | ✅ concluída (só CLI; o botão no card fica para quando a aba ganhar ações de MT5) |
| T8.5 | Backtest MQL5 pelo Strategy Tester (ini, relatório, CSV de trades) | T8.4 + HADOUKEN v7 compilando | ✅ concluída (só CLI; o HADOUKEN v7 compila e roda no Tester, sem operações por ser um painel) |
| T8.6 | Bateria de segurança (estática + estatística) | T8.3, T8.5 | ✅ concluída (só CLI; em MQL5, robustez ±20% fica como aviso "não avaliado") |
| T8.7 | Tempo real em demo: travas, início, monitoramento, PARAR TUDO | T8.6 | ✅ concluída: os cinco itens da mecânica provados em conta demo com o MT5 real (trava da bateria dispensada só nesse teste); nenhuma operação ocorreu |
| T8.7 — complemento DEMO | Aceite próprio com operação efetiva, preservando mecânica anterior | Expert compatível, identidade/proteções/contexto e sincronização nativa | estado parcial: EMA+ATR/EURUSD/H1/Conservador, UI/backtest1posição/-250,92USD/12inputs conciliados; replay interrompido antes do Tester por falta de sincronização em90s. Ao vivo não iniciado, sem aceite operacional;14PIDs próprios ausentes/2perfis vazios, ponte/principal preservados. [Estado e próximo passo](sdk/demo_operacional.md) |
| T8.8 | Tempo real em conta real: bateria operacional e travas extras | T8.7 + período em demo | a fazer |
| T8.9 | Robôs de atuação: portar as seis estratégias para MQL5 (`TryEnter`) e checar paridade | T8.5 | ⏳ parcial: seis robôs portados e compilando (PR #2 do repositório HADOUKEN); nenhum cumpre a paridade nem passa na bateria |
| T9.1 | CLI para agentes: saída `--json`, `mt5x status`, `analyze`, `commands` e `robots backtest` | T8.3 | ✅ concluída |
| T9.2 | `mt5x audit`: segurança do projeto, do patrimônio e do capital | T9.1 | ✅ concluída |
| T9.3 | Ponte restrita: só funções de leitura, sem execução de código nem pickle | T9.2 | ✅ concluída (reinicie a ponte depois de atualizar) |
| T10.0 | Plano da Fase 10 (SDK de robôs) e regra da pendência do Windows | T8.6, T9.3 | ✅ concluída |
| T10.1 | Contrato do robô v1: especificação, esquema do `robot.json` e `mt5x robots validate` | T8.6 | ✅ concluída |
| T10.2 | Biblioteca de segurança MQL5 própria e versionada, instalada pelo SDK | T8.4 | ✅ concluída (biblioteca só compilada: nenhum robô operou com ela) |
| T10.3 | `mt5x robots new`: esqueleto de robô sobre a biblioteca de segurança | T10.1, T10.2 | ✅ concluída (validada no Strategy Tester real) |
| T10.4 | `mt5x robots check`: instalar, compilar, testar e rodar a bateria em um comando, com relatório para CI | T10.1 | ✅ concluída (executada de ponta a ponta no host) |
| T10.5 | Bateria completa para MQL5: robustez ±20% e fora da amostra repetindo o Strategy Tester | T10.4 | ✅ concluída (executada no host) |
| T10.6 | Paridade Python × MQL5: `mt5x robots parity` (absorve a parte de comparação da T8.9) | T10.3, T8.5 | ✅ concluída (um par real comparado na T10.10; a ferramenta apontou as diferenças) |
| T10.7 | API Python pública e estável (`mt5_extracao.sdk`), com versão e política de mudança | T10.4 | ✅ concluída |
| T10.8 | Documentação do desenvolvedor: tutorial, referência do contrato e robô de exemplo | T10.3, T10.7 | ✅ concluída (todas as saídas do tutorial são de uma execução real no host) |
| T10.9 | Pacote publicável: versão, extras, changelog e publicação | T10.8, **T10.W** | a fazer |
| T10.10 | **Opcional.** Geração de MQL5 a partir de uma estratégia declarada em Python (`mt5x robots generate`) | T10.3, T10.6 | ✅ concluída: paridade real dentro do critério aprovado pelo dono (97,9% casadas, 96,5% dos pares a até 5%, diferença de 0,6% do giro bruto) |
| T10.11 | **Opcional.** Preparação para o MQL5 Market: conferência e pacote (`mt5x robots market`) | T10.4 | em andamento: código e testes automáticos prontos; falta backtest no MT5 conectado |
| T10.12 | **Pendência registrada.** Custo real no backtester Python: fechar a diferença para o Strategy Tester com ticks reais | T10.10 | ✅ concluída: no cenário medido, 0,00% do giro contra os ticks reais (era 1,63%); exige calibrar o spread com ticks |
| T11.0 | Plano da Fase 11 (testes amplos e operação discreta) | T10.8 | ✅ concluída |
| T11.1 | Montar um timeframe maior a partir de uma base menor (`mt5x resample`) | T1.1 | ✅ concluída (igual ao MT5 em EURUSD; ativos da B3 não conferidos) |
| T11.2 | Backtest em vários ativos de uma vez, com quadro comparativo | T11.1, T8.5 | ✅ concluída (executada no host em dois ativos reais) |
| T11.3 | MT5 oculto: terminal e Strategy Tester sem ocupar a tela | T8.5 | ✅ concluída no Linux (conferida no host); Windows não validado |
| T11.4 | Avisos em pop-up no computador a cada ação executada, inclusive as do robô | T11.3 | ✅ concluída para as ações do programa; os avisos de operações do robô só com MT5 simulado (dependem da T8.7) |
| T11.5 | Lote de backtests: robôs × ativos × timeframes em fila, com retomada | T11.2 | ✅ concluída (executada no host) |
| T11.6 | Matriz de resultados (ativo × timeframe × robô) como camada de dados | T11.5 | ✅ concluída |
| T11.7 | Painel visual em HTML: visão por ativo e visão por robô | T11.6 | ✅ concluída (conferida com dados reais do host) |
| T11.8 | Botão na interface para abrir o painel de resultados | T11.7 | ✅ concluída |
| T11.9 | Painel vivo: servidor local, atualização sozinha e ações que não mexem no MT5 | T11.8 | ✅ concluída (conferida no host) |
| T11.10 | Painel vivo: ações que abrem ou fecham o MT5 (atualizar base, especificação, teste MQL5) | T11.9 | ✅ concluída (conferida no host, com o MT5 oculto) |
| T12.0 | Plano do HADOUKEN 2.0 registrado e diagnóstico do código atual (etapa 0) | T8.9 | ✅ concluída |
| T12.1 | Safety ampliada: permissões e operações supervisionadas com auditoria (etapa 1) | T12.0 | ⏳ parcial: compila; operação supervisionada fica para depois da T12.3 e só em demo |
| T12.2 | Carteira somente leitura: registro, sentinela da conta e `mt5x portfolio` (etapa 2) | T12.1 | ⏳ parcial: implementação F-03 em curso; conciliação demo com posições e netting pendentes |
| T12.L | Organização da janela do MT5 ao iniciar um robô (janelas laterais fechadas, perfil próprio, gráfico maximizado) | T8.7 | ✅ concluída no Linux (vista em 1280×800, ligada e desligada) |
| T12.P | Painel v7 responsivo (compacto, normal, amplo) e bateria de testes dos dois painéis | T12.2 | ✅ concluída no Linux; tema claro e disposição normal vistos na T12.6a; Windows pendente |
| T12.L3 | "Abrir visão MT5": botão na interface e `mt5x mt5 view`, que aplicam a organização quando o usuário pedir; disposição do painel nas opções | T12.L2 | ✅ concluída e testada no MT5 real do host (tela virtual); a disposição do painel com robô de verdade e o Windows não foram vistos |
| T12.L4 | Painel manual liberado para operar em conta demo, com opção de religar o bloqueio | T12.L3 | ✅ concluída (o painel operando em demo não foi exercitado) |
| T12.6a | Painel v7: conferir o que ficou sem ver (disposição normal, tema claro, tela real) e fixar o vocabulário | T12.P | ✅ concluída no Linux (2026-10-14): normal forçada, ajuste derivado em 70%, paleta clara e tela eDP-1 1280×800 vistos; linha de base sem painel registrada; tentativa de VENDA bloqueada, sem execução nem mudança de posição; Windows pendente |
| T12.3 | Guardião global: orçamentos por robô, reserva, líder, parada e auditoria (etapa 3) | T12.2 | ⏳ em implementação autorizada; operações supervisionadas serão exercitadas depois da etapa, apenas em demo |
| T12.4 | Gradiente Linear básico: ordens pendentes no executor, boleta, grade fixa (etapa 4) | T12.3 | ⏳ parcial: ordens pendentes no executor (D-02) e boleta de ordem pendente no painel (G-05, limite e stop, exercitada em conta demo) entregues; a grade não começou |
| T12.5 | Gradiente Linear dinâmico (etapa 5) | T12.4 | a fazer |
| T12.6 | Painel completo: recolhido, compacto, abas e boletas (etapa 6) | T12.6a; cada aba depende da sua etapa (veja "Revisão das etapas do painel") | ⏳ parcial: fundações H32/36/37/38/39 integradas até288063fe (host, compacto, temas, CandleTime/degradê); consumidor33 integrado422e1045, aceite visual próprio pendente; [distribuição Safety1.8](sdk/distribuicao_painel.md) com15headers/smoke0erros/0avisos, preflight completo e hashes opcionais na aplicação (15testes dirigidos); [perfis próprios do painel nativo](sdk/painel_nativo.md) S09 1.90/Pullback1.10 adicionais,125 testes dirigidos/UI e pins reais conferidos, ainda em revisão/CI; instalação app710/H422/Safety1.8 pelo atalho verificada, mesma base/preservação/retorno; promoção dos novos perfis, aceite visual, capacidades adicionais, sincronização privada e Windows físico pendentes |
| T12.6A | Estatísticas: livro por operação e por grade, KPIs, exportação e relatório no mt5x (etapa 6A) | T12.2 | a fazer |
| T12.7 | Copiloto de IA somente leitura (etapa 7) | T12.6A | a fazer |
| T12.8 | Demo controlada da operação integrada (etapa 8) | T12.3 a T12.6A | a fazer |
| T13.0 | Plano do MT5x Analytics registrado e levantamento do que já existe | T11.1 | ✅ concluída (o HADOUKEN não foi lido) |
| T13.1 | Calendário de sessões e barras derivadas do M1 por sessão, com estado de qualidade (A1) | T11.1 | ⏳ implementação pronta; 20 testes focados passaram e EURUSD teve paridade; repetição da suíte completa ficou inconclusiva nos testes Tk/conector; MT5 real e Windows pendentes |
| T13.3b | Produtores Analytics incrementais, retomáveis e medidos (checkpoint, limites e recuperação) | T13.3, T15.9 | ✅ integrada no [PR116](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/116), merge 814ded9; evidências compatíveis reaproveitadas; Windows físico pendente |
| T13.2 | Guarda de características com data de disponibilidade e consulta *as-of* (A2) | T13.1 | ✅ integrada no [PR114](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/114), merge 2efdabf; evidências compatíveis reaproveitadas; Windows físico pendente |
| T13.3 | Perfis de volume, sazonalidade e regimes (A3) | T13.2 | ✅ integrada no [PR115](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/115), merge 2ca2fc0; evidências compatíveis reaproveitadas; Windows físico pendente |
| T13.4 | Hipóteses H01 a H05 e motor amplo de descoberta/avaliação com validação temporal (A4) | T13.3; Dados/F18/F19/F20 por capacidade | Estudo P00 registrado em02/11/2026; P01–P07 implementados localmente em revisão, sem aceite M1; P08–P11 planejados no [roteiro](analytics/DESCOBERTA_PADROES.md). M1 exige quatro famílias ponta a ponta e gates reais/CI próprios; não conclui toda T13.4 |
| T13.4-P00 | Estudo de arquitetura e roadmap de descoberta de padrões | Pedido do proprietário02/11/2026 | Entrega documental: código/contratos/base em leitura inspecionados, fontes primárias verificadas e repasse pronto; sem motor ou resultado financeiro novo |
| T13.4-P01 | Catálogo e elegibilidade por família, fonte e período | BD03/04/05, T20.4/6 existentes | Implementação em revisão local: inventário por namespace, qualificação por recorte/família e snapshot compacto pelo store canônico; 57 testes de Dados/qualificação e 17 de relógio/P01 passam no Linux. Publicação/CI/launcher e validação de base real ainda pendentes; relógio variável bloqueado com motivo. |
| T13.4-P02 | Gramática tipada, referências, eventos e desfechos | P01; BD06/08/18 | Núcleo em revisão local: AST JSON limitada, hash de definição, prefixo=lote após reinício, revisões e desfechos censurados/recebidos; 9 testes sintéticos passam. Features/invalidações não suportadas são recusadas explicitamente. Persistência de campanha P03, integração com snapshots/famílias P06, CI e aceite real pendentes. |
| T13.4-P03 | Campanha, tentativas, orçamento e reserva auditável | P02; T20.12/24/25 | Implementação em revisão local: protocolo imutável com roster e janelas UTC globais, tentativas serializadas no registro de experimentos, teto agregado e acesso à reserva auditado por fonte. 57 testes de campanha/experimentos passaram no Linux; 1 PostgreSQL foi ignorado sem URL local. CI, publicação e qualificação externa da reserva pendentes. |
| T13.4-P04 | Baseline e validação temporal com seleção controlada | P03; T20.13/F18 | Implementação em revisão local: cortes UTC globais, purga por intervalo, embargo em segundos, suporte de baseline congelado no treino, inferência pareada por sessão/bloco e Bonferroni da grade inteira. Nulo autocorrelacionado e efeito conhecido testados sinteticamente; P06 ainda precisa ligar avaliação a eventos/snapshots persistidos. Sem qualificação financeira ou da reserva. |
| T13.4-P05 | Adaptador de simulação e custos explícitos | P02/03; T20.3/5/8/9 | Implementação em revisão local: eventos P02 viram sinais após disponibilidade, com mercado na abertura seguinte, uma posição, stop/alvo/prazo tipados e modelo de custo com fonte/vigência/cenário. Fills, lote, PnL e curvas vêm do backtester existente; ambiguidade stop-first e eventos sem fill são relatados. Ensaios sintéticos não qualificam custo real, portfólio ou `.set` nativo; integração P06/CI pendentes. |
| T13.4-P06 | Fluxo completo de quatro famílias e preset de pesquisa | P04/05; T19.25/T20.16/17 | Implementação em revisão local: quatro definições tipadas, snapshots por namespace, eventos/desfechos no feature_store e recibo atômico no ledger de experimentos; validação P04 e simulação P05 consomem a mesma tentativa. SDK/CLI `experiments pattern-*` expõem campanha, tentativa, avaliação e status. Preset de pesquisa registra hashes e veda `.set`/ativação. Fluxo sintético suporta zero aprovados, duas bases de mesmo símbolo e reinício. Aceite real, CI e integração de consumidores P07 pendentes. |
| T13.4-P07 | Laboratório/SDK/CLI/Dashboard e aceite M1 | P06; T13.6/T20.22/23/DASH-06 | Consumidores em revisão local: SDK/CLI, HTML, guia Padrões do Laboratório e Dashboard leem o mesmo recibo persistido com namespace e corte. Dashboard mantém exploração sem falsa aprovação. Ensaios sintéticos de isolamento, reinício e consulta dirigidos; launcher offline com SQLite de QA exibiu estado vazio e recibo persistido exploratório. Amostra real elegível, CI, PR, PostgreSQL e Windows físico ainda pendentes. M1 integral não aceito. |
| T13.4-P08 | Sequências, geometria, regimes, volume e combinações | M1; T13.4/F18/BD08/12 | Planejada; limites de complexidade, H01–H05 preservadas e sem ajuste futuro |
| T13.4-P09 | Padrões entre ativos e grupos | P08; BD16/T18.3/4/T20.13 | Planejada; sincronização as-of e validação por ativo/grupo, sem causalidade presumida |
| T13.4-P10 | Similaridade e descoberta explicável avançada | P08; P09 quando multiativo | Planejada e condicionada a ganho verificável sobre regras simples sob protocolo equivalente |
| T13.4-P11 | Observação prospectiva e suspensão sem ordens | M1; T13.8/T20.18/19 | Planejada; sinais anteriores aos resultados, retomada e alarmes calibrados; janela futura real própria |
| T13.5 | Publicador do retrato e leitor MQL5 somente leitura (A5) | T13.3, T12.1 | a fazer |
| T13.6 | Tela de pesquisa no mt5x e aba "Inteligência do Ativo" no painel do HADOUKEN (A6) | T13.4, T13.5, T12.6 | a fazer |
| DASH-00 (T13.6/App) | Plano do Dashboard Contínuo de Ativos e Robôs | Pedido do proprietário de 30/10/2026 | ✅ registro documental: [contratos, etapas DASH-01…14 e critérios de aceite](../mt5_extracao/dashboard/PROMPT_DASHBOARD.md); implementação pendente, dependências F13 e aceites MQL5 separados |
| DASH-01 (T13.6/App) | Servidor local, opener e casca visual | DASH-00 | Implementado no Linux: Flask em loopback, porta/configuração, prontidão, abertura/erro de navegador e encerramento próprios; CLI/launcher sem ponte, base ou execução. Testes HTTP/contratos e Browser real; Windows físico pendente. Próxima: DASH-02, fotografia e surpresa canônicas; nenhum aceite integral do Dashboard |
| DASH-02 (T13.6/App) | Fotografia, schema, inventário e primeira faixa | DASH-01 + contratos de Dados | Infraestrutura validada: imagem consistente, identidade/clocks/versões, digest, limites sem truncamento e indisponibilidade de surpresa. Produtor comparável de surpresa não encontrado: integração real dessa faixa pendente, sem fórmula substituta. [Contrato e medições](../mt5_extracao/dashboard/PROMPT_DASHBOARD.md#dash-02--fotografia-e-limites); faixas independentes podem prosseguir |
| DASH-03 (T13.6/App) | Renderer e primeira exportação autossuficiente | Infraestrutura DASH-02 | Infraestrutura implementada: mesmo HTML HTTP/arquivo, ECharts6 local/licenciado, hash conferido no leitor JS, JSON sem perder digest, publicação atômica. HTTP/teclado no Browser conferidos; file:// recusado pela política, aceite offline visual pendente. Surpresa real segue dependência de Dados; sparkline tem fixture identificada, sem selo integrado |
| T13.7 | Estratégia × regime e pilotos opt-in no robô (A7) | T13.5, T12.3 | a fazer |
| DASH-04/05 (T13.6/App) | Regime e volume persistidos | DASH-03 + contratos canônicos | Implementação local reconciliada em 01/11/2026: regime legível, RVOL separado por fonte/metodologia, mediana normalizada e amostra vinculada. Browser/teclado/janela estreita com QA sintética; sem cálculo concorrente. Aceites integrais, Windows físico e offline visual pendentes; próxima DASH-06 |
| PREVIA-PONTE | Harmonização da prévia e partida Linux/Wine | DASH-05 e gerenciador existente | Correção de PID obsoleto entre prévias com guards preservados; falha de partida visível e aviso após liberar callback. Código e repasse em CONTINUAR_AQUI.md; publicação/prévia/handshake registrados nos recibos existentes, sem qualificar conta ou negociação |
| DASH-06 (T13.6/App) | Faixa de hipótese | DASH-05; T13.4 | Infraestrutura validada (`865c3c9`, PR268): estado `T13_4_PENDING`, adaptador estrito do DTO de `pattern_evaluations` e anéis n/lift/IC com fixture identificada. **Integração real pendente: produtor T13.4 inexistente.** |
| DASH-07 (T13.6/App) | Faixa de validação | DASH-06; recibos canônicos | Infraestrutura validada (`4dd016f`, PR268): folds OOS de `_strategy_validation`; datas de treino e custos `NOT_RECORDED` no recibo; relógio sem fuso com margem +14 h. Base compartilhada sem recibos: integração real pendente de execução real do Filtro C. |
| DASH-08 (T13.6/App) | Vencido e invalidação retroativa | DASH-07; revisões do feature store | Implementado (`d2f061d`, PR268): alertas vermelhos de invalidação conhecida no corte e regime vencido em âmbar sem fallback. Volume mantém sua regra própria; aceite visual integral em DASH-14. |
| T13.8 | Deriva, alertas e governança das regras (A8) | T13.4, T13.7 | a fazer |
| T13.9 | PF definido, sem teto artificial e consumo coerente | T6.4, T8.3, T16.4 | ✅ integrada no PR #97; revisão própria, CI final Linux/Windows aprovado e operação no host registrada |
| T13.10 | Estudo PF19 limitado e retrospectivo, com custos modelados e inferência por blocos | T13.9, aceite UI | ✅ integrada no PR #100;963/9, CI Linux/Windows, CLI instalada e estudo8/8; zero candidatos; [relatório](pesquisa/PF19_RELATORIO_20261016.md) |
| T14.0 | Backlog integrado HADOUKEN + mt5x registrado (10 épicos, 131 tarefas, em `docs/propostas/` e no HADOUKEN) | T12.0, T13.0 | ✅ concluída (só documentação) |
| T15.0 | Plano da gestão de recursos (aba Recursos) registrado em `docs/propostas/GESTAO_RECURSOS.md` | — | ✅ concluída |
| T15.1–T15.6 | Gestão de recursos: medição, higienização, arquivo reversível, `mt5x resources`, automação opt-in e aba Recursos | T15.0 | ✅ entrega anterior no Linux; corretivo em revisão: leitura opcional de pastas limitada, backups acessíveis e limpeza parcial bloqueada. QA privado de recuperação/exportação concluído; CI/instalação próprios e Windows físico pendentes. [Contrato](sdk/recursos_leitura_parcial.md) |
| T15.7 | Cópia de segurança da base e limpeza de logs e exportações antigos (gestão de recursos) | T15.6 | ✅ concluída no Linux; Windows não visto |
| T15.8 | Gestão de recursos: arquivo em Parquet, aparar e retenção por idade, aviso por série e voltar a uma cópia pela interface | T15.7 | ✅ concluída no Linux; PostgreSQL real e Windows não vistos |
| T15.9 | Gestão de recursos: limites que bloqueiam a gravação na extração, retenção por ativo e `drop_chunks` do TimescaleDB | T15.8 | ✅ concluída no Linux; TimescaleDB real e Windows não vistos |
| T15.10 | Próximas frentes da gestão de recursos (guarda em ticks e book, indicadores no painel vivo) | T15.9 | proposta |
| T16.0 | Plano da aba Laboratório (analytics de operações: contexto, re-simulação de execução, insights, lente por robô e por ativo) em `docs/propostas/ANALYTICS_OPERACOES.md` | — | ✅ plano registrado, com as decisões do dono (seção 8) |
| T16.1 | Laboratório: livro de operações `_trade_ledger` (gravar, ler pelas lentes robô e ativo) | T16.0 | ✅ concluída |
| T16.2 | Laboratório: importadores para o livro (backtest Python, CSV do HADOUKEN nos dois formatos, runs antigos) e `mt5x trades import/runs` | T16.1 | ✅ concluída no mt5x; a T16.2b (colunas novas no CSV) é do HADOUKEN |
| T16.3a | Laboratório: calendário econômico de várias fontes (CSV e exportação do MT5 por MQL5), unido e enriquecido | T16.2 | ✅ concluída no Linux (script compilado no host; exportação com o terminal conectado não exercitada) |
| T16.3 | Laboratório: enriquecimento das operações (calendário, notícia, volume, volatilidade point-in-time, MAE/MFE) | T16.3a | Enriquecimento implementado. Correção DIAG-EXCURSOES em revisão, com MAE/MFE nas lentes, ask em vendas e cache v2. Regressões Linux e launcher CLI de QA aprovados. CI, PostgreSQL e GUI específicos pendentes |
| T16.4 | Laboratório: agregações das duas lentes e estatística (bootstrap em blocos, amostra mínima) | T16.3 | ✅ concluída |
| T16.5 | Laboratório: cache do enriquecimento por run, com assinatura (versão, configuração, operações, calendário) | T16.4 | ✅ concluída |
| T16.11a | Laboratório: aba (lentes por robô e por ativo; guias Visão geral, Tempo e calendário, Microestrutura e Comparativo) | T16.5 | ✅ concluída no Linux (tela virtual, temas claro e escuro); Windows não visto |
| T16.6 | Laboratório: motor de re-simulação de execução com paridade com o backtester (seis estratégias) | T16.5 | ✅ concluída |
| T16.7 | Laboratório: modos de saída (alvo em R, break-even, trailing por ATR e por barras) e comparação entre modos | T16.6 | ✅ concluída |
| T16.8 | Laboratório: gradientes (fixo, ATR na entrada, direcional) e martingale só para robô que o suporta, com as travas dele | T16.7 | Re-simulação disponível. O painel e a CLI mostram deltas ante o controle e identificam parciais suprimidas, a origem dos dados e o giro modelado. O orçamento comum e a execução nativa seguem na F19-PESQ-11. |
| T16.9 | Laboratório: regras de filtro e simulador, validados em walk-forward com folga e reserva final | T16.8 | ✅ concluída |
| T16.10 | Laboratório: insights automáticos (contexto e modo × contexto) validados na reserva final; ruído não gera insight validado | T16.9 | ✅ concluída |
| T16.11b | Laboratório: guias Execução (comparar modos) e Insights (simulador e exportação da proposta) | T16.10 | ✅ concluída no Linux (tela virtual); Windows não visto |
| T16.12 | Laboratório: `mt5x trades report/compare/insights/simulate` com `--json` | T16.11b | ✅ concluída (relatório HTML opcional não feito) |
| T16.13 | Laboratório: auditoria de código/base e especificação das quatro frentes (exposição, fidelidade de ticks, recuperação condicional, coesão com o Ultra) em `docs/propostas/ANALYTICS_OPERACOES.md` §11.9–11.13 | T16.12 | ✅ documental (10/11/2026); auditoria do vídeo e confronto com o Tester pendentes |
| T16.14 | Laboratório: classe de fidelidade A–E e auditoria da sequência de ticks (`analytics/tick_fidelity.py`, `mt5x trades fidelity`) | T20.6 | Auditoria v2 em revisão na PR304, com diagnóstico de flags/seq/point inválidos e certificação intrabarra condicionada à auditoria. Regressões Linux aprovadas. CI da ponta e QA CLI/GUI específicos pendentes |
| T16.15 | Laboratório: recuperação condicional H1–H4/H6 no motor, sinais causais de reversão, excursões e exposição por caso, estudo pareado com parecer (`mt5x trades recovery`) | T16.8, T16.14 | ✅ concluída no Linux (só estudo; launcher em base de QA); no host: amostra insuficiente ou reprovada, nenhum modo aprovado; H7 e margem não modeladas |
| T16.16 | Laboratório: melhor preset por robô e timeframe, melhor preset por ativo e Ultra Preset a partir da campanha | T11.2, T16.4, T19.52a | [Contrato das três visões](#t1616--presets-da-campanha) |
| F19-MET | Robôs → Preset: métodos de entrada e saída do Expert e matriz completa da campanha | T16.16, T11.2 | [Métodos e matriz](#f19-met--métodos-de-entrada-e-saída-no-preset) · em validação nativa |
| T19.52a | Ultra, primeiro recorte de estudo: política condicional sobre o livro com posição única e piso de fator de lucro 2 na validação e na reserva (`presets/conditional_policy.py`, `mt5x trades router`) | T16.4; contrato de T19.52 | ✅ recorte de estudo no Linux; no host: sem candidato elegível; não gera `.set` nem substitui T19.52–54 |
| T17.1 | Sistema visual: tokens, tipografia, temas e contraste mensurável | F7 | ✅ concluída no Linux; Windows pendente |
| T17.2 | Componentes de apresentação reutilizáveis, extraídos de usos reais | T17.1 | ✅ concluída no Linux; Windows pendente |
| T17.3 | Laboratório e gráficos: hierarquia, estados de qualidade, amostra e legibilidade | T17.1, T17.2, T16.11a, T16.11b | ✅ concluída no Linux; Windows pendente |
| T17.4 | Aplicação progressiva do sistema às abas Ativos, Minha base, Análise, Robôs, Recursos e Atividade | T17.2, T17.3, T8.2, T15.1–T15.6 | ✅ concluída no Linux; Windows pendente |
| T17.5 | Validação visual integrada, capturas comparáveis e documentação | T17.1–T17.4 | ✅ concluída no Linux; Windows pendente |
| T18.0 | Plano de relações entre indicadores e aderência temporal, com prompts coordenados | Pedido do dono | ✅ registro documental; nenhuma funcionalidade implementada |
| T18.1 | Registry de indicadores/transformações, alvos, schema e DTO | T13.2, T13.3 | ✅ PR124 integrada em master791f15c; Linux1501/26/3 cov77,64% e seis checks CI reaproveitados no ecfe057; imports do registry/DTO confirmados; Windows físico pendente |
| T18.2 | Indicador × indicador e × movimento futuro | T18.1, infraestrutura validada T13.4 | parcial: BD15a integra o cálculo canônico referencial e consulta de pares congelados no SDK/CLI, com persistência referencial BD15b; consumo completo de alvos e qualificação estatística/financeira permanecem nas frentes próprias |
| T18.3 | Indicador × resultado do Expert (compra/venda, ganho/loss) | T18.2, T16.1, T16.3b | planejada |
| T18.4 | Convergências de fatores e utilidade incremental OOS | T18.3, T13.4 | planejada |
| T18.5 | Janelas móveis, aderência temporal e jobs incrementais | T18.2, T13.3b, T15.9; T18.3/4 para trilhas de Expert/conjunto | planejada |
| T18.6 | Consulta local, CLI, projeções de colunas e DTO versionado | T18.2, T18.5; T18.3/4 para respectivos resultados | parcial: consultas BD18a e pares referenciais BD15a no SDK/CLI, DTO2 compatível com DTO1 e persistência referencial BD15b; consultas completas e consumidores continuam pendentes |
| T18.7 | Candidatos a filtros/presets para otimização, sem aplicação automática | T18.4, T18.6 | planejada |
| T18.8 | UI Relações e aderência no Laboratório | T18.1 (fixture), T18.6 (integração), T17.1–T17.5 | parcial: matrizes do relatório congelado e primeiro consumidor BD19b de pares persistidos pelo SDK/CLI; números, versões, amostra e origens explícitos; criação visual de pares referenciais em BD19b-CREATE; demais alvos/tipos e consumo completo seguem pendentes |
| T18.9 | API local opt-in, somente leitura | T18.6 | planejada |
| T19.0 | Estrutura documental dos pilares, catálogo integral dos estudos e roadmap de presets | Pedido de 2026-10-17 | ✅ documentação com adendos: presets, replay, lotes e parciais; 57 fichas; sem implementação; verificações próprias na continuidade |
| T19.1 | Reconciliar inventário, contratos, responsáveis e lacunas | T19.0 | ✅ documentação integrada no PR120; inventário original e proveniência preservados, sem runtime novo |
| T19.2 | Composição canônica e capacidades tipadas, preservando contrato 1 | T19.1, B-11/B-09/B-10 conforme recorte | ✅ aceite final PR133: [API/adaptador base](sdk/composicao.md), seis checks9b3d3f5; fechamento somente documental; modo nativo modular e Pullback indisponíveis no novo adaptador |
| T19.3 | Materialização, exportação e consumo de indicadores no store/registry canônicos | T19.1, T13.2, T18.1 | ✅ [PR125](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/125), aceite/revisão concluídos no eaec23b;1528 casos distintos CI+UI,34 PostgreSQL, cov77,64%,27 focados, doctor21/1/0 e seis checks aprovados; consumidor com avaliação exact_prefix e limites explícitos; Windows físico pendente |
| T19.4 | Alligator I06 no registry/store, deslocamento visual separado da disponibilidade | T19.3 | ✅ [PR126](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/126), aceite final70b2191 após correção127/master2d7412f; seis checks,1412 Ubuntu/36PG/1514Windows CI, cov77,64%/73,36%;291 fontes/testes idênticos;62 focados+34 composição/doctor21/1/0; custo local279/216/2ms, sem meta universal; Windows físico pendente |
| T19.5 | AO/AC I07/I09 e transformações no registry/store/CSV existente | T19.3 | ✅ [PR128](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/128), aceite final11b6c53 após129/masterd0b9c5e; seis checks,1438 Ubuntu/43PG/1540Windows CI, cov77,64%/73,36%;293 fontes/testes idênticos,88 focados/doctor21-1-0 e CLI120M5/8saídas/960fatos exatos; assinatura04f94b5b; físico pendente |
| T19.7 inicial/I10 | Donchian(20), referências atual/anterior, store/contexto/CSV | T19.3 | ✅ PR157: seis checks no fonte1b50519; Envelopes/regressão e consumidor temporal mantêm aceites separados |
| T19.6–T19.13 | Demais indicadores do TXT: pivôs, canais, osciladores e fluxo | T19.3; fontes qualificadas conforme indicador | planejadas; fichas individuais no plano F19 |
| T19.14–T19.16 | Trajetórias/estatísticas temporais e time de gain/loss, ER, Donchian e ATR | Livro F16, T19.2/3; dependências por ficha | T19.14 integrada; T19.15 inicial entregue na PR154: UI/S09/replay conciliados, seis checks no fonte8f9c36c e H27 integrada7759344. T19.16 inicial ER entregue na PR156: seis checks e replay conferidos; H28 integrada. Donchian/TM06 integrado M#157→H#29→M#158; ATR/TM07 inicial concluído na PR159: UI/35inputs/backtest/replay conciliados; H#31 integrada fe0e6e9, seis checks Mf5583f7 aprovados; relógios volumétricos/por amplitude e Pullback temporal mantêm aceites próprios |
| T19.17–T19.23 | Entradas, ganho/Fibonacci, stops, filtros, frequência, gradientes e adaptador HADOUKEN | T19.2; contratos B/Safety e dados por capacidade | recortes iniciais T19.18/19 pontos/R/SL Python integrados #136/#137 e T19.23 recibo/perfil S09 #138/#140; demais políticas/filtros/adaptadores pendentes; grades com gates próprios |
| T19.20 | Horários, dias e ciclos por sessão | T19.2, calendário observado T13.1, fills/identidade | ✅ recorte inicial na PR161: S09v1.70/43inputs, UI e replay1posição/2fills/10eventos conciliados,8recusas observadas; H34 integrada08cf58b, seis checks no runtime372b762 aprovados. Cotas3/7 e recuperação em testes do header real; cooldown/fechamento por horário, Pullback neste gate, live e Windows físico têm aceites próprios. [Contrato](sdk/sessao_entradas.md) |
| T19.20/02 | Cooldown após encerramento total confirmado | T19.20 inicial, fills/saldo/identidade | ✅ aceite dirigido PR162: UI/44inputs, backtest e replay2posições/4fills/2recusas/18USD conciliados;27PIDs próprios ausentes/5perfis vazios. H35 integrada e5f4842; seis checks existentes aprovados no runtime4517299. Catálogo nativo preparado somente no perfil isolado, sem recuperação automática universal. Live DEMO/Windows físico têm aceites próprios. [Contrato](sdk/cooldown_entradas.md) |
| T19.24 | Backtest completo de composições e lote, distinto da re-simulação | T19.2/17 e políticas/filtros usados | inicial integrado/instalado pela PR171 (ac7af2c): uma composição Python explícita percorre motor completo, persiste seleção/identidade e reabre no histórico; seis checks finais aprovados e avaliação pela instalação conferida; orçamento/cancelamento via journal existente. Lote/carteira e capacidades adicionais pendentes. [Contrato](sdk/composed_backtest.md) |
| T19.25–T19.29 | Preset manual, compilador, experimentos, objetivos defensivo/PF e reconciliação nativa | Composição/backtest/capacidades; plano F19 | recortes iniciais pacote S09 #141, Manual nomeado #144 e conferência nativa #145 integrados; experimentos/objetivos e manifesto ampliado pendentes |
| T19.30–T19.35 | Editor operacional, gráficos temporais, gerador na UI, coerência de TF, responsividade e piloto | Serviços/DTOs reais e T17.28; plano F19 | editor inicial S09 integrado #146/T20.22; T19.34 inicial em revisão corrige contexto cortado no detalhe; CI Windows detectou rótulo não mapeado em144DPI. Rodadas665/1b0 e composição173 mantiveram falha Windows de mapeamento. Corretivo atual acrescenta rolagem da página pelo componente existente após reproduzir corpo desmapeado na escala1,5;3dirigidos/4adjacentes e histórico privado sem recálculo passaram. CI dirigido Windows vem antes da suíte integral inalterada; novo CI/instalação pendentes. Demais modos/gráficos/geradores/piloto ampliado pendentes; T19.33 reaproveita seletor existente. [Recorte](sdk/robot_context_layout.md). Complemento em revisão: [navegação e status](sdk/navegacao_adaptavel.md), seletor com nomes completos e detalhe integral;10Tk finais aprovados, CI/instalação próprios pendentes. [Resumo/erro do catálogo](sdk/cabecalho_catalogo.md) em revisão: quebra pela largura real,11Tk finais aprovados; disposição da busca preservada. |
| T19.36–T19.47 | Setups S01–S11, infraestrutura/ferramentas e lacunas 37/48 do estudo | Indicadores, execução e contratos por ficha | S09/T19.37 referência mínima integrada em HADOUKEN #23/Extrator #139; demais setups e fidelidade EMA/ATR original não concluídos; regras ausentes não inventadas |
| T19.48 | Diagnóstico e plano de robustecimento posterior da gestão da conta | T12.2/T12.3 e épico F | planejada para segundo momento; travas de segurança não adiadas |
| T19.49 | Aceite integrado e reconciliação da documentação por versão | T19.35 e recorte do catálogo entregue | planejada; restante pendente permanece explícito |
| T19.50 | Nomes padronizados no Default e categorias; nome escolhido no Manual e identificação | T19.2/25 | convenção portátil inicial Default/Manual integrada na #142; legado não renomeado |
| T19.51 | Inversão experimental do sinal compra↔venda, desligada por padrão | T19.2/17/19 e adaptador H | planejada; direção efetiva e plano recalculados; distinta da reversão de posição |
| T19.52 | Ultra: descoberta limitada e contrato de regras condicionais de calendário/mercado | T19.2/21/24/27; T19.51 se usar inversão | planejada; sem escolher vencedores após conhecer o futuro |
| T19.53 | Ultra: política executável no HADOUKEN, pacote e rastro de decisões | T19.52/23/25/29/50 e capacidades usadas | planejada; prioridade/fallback/estado/compatibilidade explícitos |
| T19.54 | Ultra: backtest completo/OOS, comparação e UI de regras | T19.53/24/27/28/32/34 | planejada; quarta categoria sem promessa de máximo garantido |
| T19.55 | Default da estratégia como primeiro preset e referência versionada | T19.2/25/50, padrões efetivos conhecidos | Default versionado S09 integrado na #143; referência somente leitura, seleção preservada |
| T19.56 | Gestão de lotes/exposição: quantidade fixa ou por risco e volume maior que um | T19.2/17, especificação do símbolo, adaptador H aplicável | recorte inicial integrado H#24/M#149 (a310a5a/08c1ad5): UI S09 1.10 fixo/risco, backtest/replay e consultas conciliados, seis checks M ec398eb aprovados; uma posição, sem grids/adições ou liberação ao vivo |
| T20.0 | Incorporar as 16 sugestões aceitas, mapa Q01–Q16, fichas e prompt de robustez | Pedido de 2026-10-17 | ✅ documentação, prioridades UI e prompt único F19/F20/MT5; 30 fichas planejadas; sem implementação ou ensaio de conta |
| T20.1 | Mapa único de cobertura, donos e evidência | T19.1, T20.0 | ✅ documentação integrada no PR121; Q01–Q16 no mapa único, sem runtime novo |
| BD01 (T19.1/T20.1) | Inventário de dados, donos e lacunas da base estratégica | Diretriz 02 e [plano BD](dados/PLANO_ESTRUTURA_DADOS.md) | parcial: [inventário](dados/BD01_INVENTARIO.md) 164 itens/112 IDs, fontes primárias, legado detalhado, guarda com pin H opcional; 3 itens de fórmula inexistente; sem runtime novo |
| BD02 (F15/T20.4/24/25) | Bancada compacta, referências independentes e orçamento | BD01 | parcial: [bancada](dados/BD02_BANCADA.md) 19 cenários sintéticos, 8 saídas conferidas com oráculo puro; temporalidade corrigida (V03), métricas por escopo (V04: CSV 536 402 B, DataFrames 1 010 300 B, pico de alocação 1 130 821 B); achado de semente Wilder para BD08a |
| BD03 (T20.4/5/6) | Identidade de bases/fontes | BD01/02 | parcial: [identidade](dados/BD03_IDENTIDADE.md) identity/fork/declare_source, carimbo no store/notas/DTO; 11 casos SQLite + 2 PG (CI); escritores brutos e consumidores ainda sem a identidade |
| BD04 (T1.1/T1.2/T13.1/T20.6) | Ingestão idempotente, revisão e ausência | BD03 | parcial: [ingestão](dados/BD04_INGESTAO.md) contrato de recebimento (`_ohlcv_versions`/`_ohlcv_receipts`), precedência pelo último recebimento, as-of causal/inspect; R01–R03 corrigidos; extrator (R04) e ticks/book pendentes |
| BD05 (T13.1/T11.1/T1.6/T20.5/6) | Tempo, sessões e derivação entre TFs | BD03/04 | parcial: [tempo](dados/BD05_TEMPO.md) causalidade/sessões/W1-MN1 (7) + zona do corretor com fold 96/96, gap recusado, offset desconhecido explícito (7 + PG na CI); derivação/snapshot em base com zona recusados |
| BD06 (T18.1/T19.3) | Contrato completo do catálogo | BD01/03/05 | parcial: [contrato](dados/BD06_CONTRATO.md) 52/52 definições com contrato, categorias explícitas, 23 referências pendentes listadas; piloto com assinatura global como limitação temporária (R05) |
| BD06-NOMES | Nome imutável e compatibilidade dos metadados do catálogo | BD06 + store existente | Nome preservado em novas definições; alteração na mesma versão recusada. Marcador aditivo distingue nome declarado de legado não verificável, sem renomear o histórico nem interromper append idêntico do produtor. 115 regressões dirigidas aprovadas; CLI/inventário mostram a limitação. Branch/PR próprios sobre a composição anterior; não encerra BD06/BD18/BD19 completos |
| BD07 (T19.3/T6.1/T4.5) | Reconciliar calculadores | BD06 | parcial: [calculadores](dados/BD07_CALCULADORES.md) legado declara saídas indisponíveis sem pandas-ta; variantes de retorno nomeadas; AdvancedIndicators/privados pendentes |
| BD08a (T19.3) | Primeira família qualificada (retorno) | BD06/07 | parcial: [retorno](dados/BD08A_RETORNO.md) cadeia provedor falso→extrator→M5→store→consulta = oráculo; prefixo, lote, denominador, revisão; 1 correção → 852 revisões (BD13) |
| BD12-SNAPSHOT | Composições tipadas no contexto congelado | BD05/06/08a + BD19a-CONTEXT + grafo existente | Implementado/validado localmente: difference e absolute em dois níveis, versões fixas, mesma observação/unidade, estados e proveniência dos pais; executor existente sem leitura da base atual nem gravação de filhos. 107 testes dirigidos aprovados; launcher/CLI/SDK sintéticos iguais, snapshot96 versus197 na base atual e importação preservada. [API e limites](sdk/api.md#composições-congeladas-bd12-snapshot); fraction/price_units, 32 nós/200.000 células, sem direções inferidas. Granularidade de assinatura BD13, materialização BD14 e consumo completo BD19 permanecem abertos |
| BD13-RETURNS | Revisões limitadas às dependências dos retornos | BD12-SNAPSHOT + BD08a + materializador existente | Implementado/validado localmente: dois extremos por horizonte, aquecimento explícito e recibos da janela ordinal com remoção/restauração; 115 testes dirigidos aprovados e launcher80 barras/três horizontes150→6 revisões, valores/as-of e skip preservados. [Contrato](dados/BD08A_RETORNO.md#bd13-returns--revisões-por-dependência-29102026). Assinatura global, reavaliação do histórico e demais famílias permanecem abertos |
| BD13-SIGNATURES | Identidade por contrato/algoritmo da família qualificada | BD12-SNAPSHOT + BD13-RETURNS + registry/materializador existentes | Implementado/validado localmente: três retornos com assinaturas próprias, AST de componentes, leitura compartilhada por seleção, versão padrão por ID e legado explícito; 195 testes dirigidos aprovados. CLI/SDK preservam630 fatos anteriores e valores; A ganha versão sem revisar B. [Contrato](dados/BD06_CONTRATO.md#ordem-das-assinaturas-resposta-ao-r05). Outras49 definições e execução/materialização completas continuam abertas; compostos na ficha seguinte |
| BD13-COMPOSITION | Identidade dos operadores e contratos da cadeia congelada | BD12-SNAPSHOT + BD13-SIGNATURES + grafo/contexto existentes | Implementado/validado localmente: hash por nó e descendência, operadores nomeados, as-of/representação/tempo usados e proveniência com identidade do cálculo; envelope2 mantém receita1. 210 testes dirigidos aprovados; CLI=SDK=importação, zero fatos filhos e versões dos retornos preservadas. [Contrato](sdk/api.md#composições-congeladas-bd12-snapshot). Helpers compartilhados conservadores; BD14 e demais famílias permanecem abertos |
| BD14-OBSERVATION | Contexto de revisões de uma observação congelada | BD13-COMPOSITION + contexto canônico | Implementado/validado localmente: observação UTC explícita, recibos tardios, janela declarada e validade propagada; padrão continua na observação mais recente. CLI=SDK=importação, seis fatos pais preservados e zero filhos. Rodada ampliada274 aprovados/2 timeouts; os dois casos passaram na repetição com limite original e uma thread numérica. [API e limites](sdk/api.md#revisões-de-uma-observação-congelada-bd14-observation). Prepara materialização; não encerra BD14, concorrência ou recuperação |
| BD14-INTERRUPTION | Encerrar recursos e recuperar interrupção dos produtores | BD14-OBSERVATION + journal/store existentes | Implementado/validado localmente: BaseException encerra medidor RSS e relança erro original; CANCELLED/FAILED no journal, falha secundária de persistência diagnosticada. 230 testes aprovados; SIGINT real pelo launcher em quatro cenários, retomada igual à referência completa e repetição sem duplicatas. Quatro fatos legados preservados após avanço de assinatura. [Limites](dados/PLANO_ESTRUTURA_DADOS.md#bd14--materialização-e-recuperação): SIGKILL/runs órfãos e materialização de compostos ainda abertos |
| BD14-MATERIALIZE | Persistir a primeira cadeia congelada por observação/revisão | BD14-OBSERVATION/INTERRUPTION + grafo/store existentes | Implementado/validado em SQLite: corte UTC explícito, versões próprias e validade, histórico/origem preservados, geração conferida antes/depois dos valores e checkpoint atômico; fonte live não certificada. 349 testes aprovados/3 PostgreSQL pendentes no host. Launcher/CLI=SDK, SIGINT real, dois processos concorrentes sem duplicatas; 500 observações/1.000 saídas conferidas e versão materializada selecionada no Laboratório. [Contrato e orçamento](sdk/api.md#materialização-da-cadeia-congelada-bd14-materialize). SIGKILL/runs órfãos, avaliação em lote mais eficiente e demais famílias/aceites continuam abertos |
| BD14-ORPHAN | Recuperar recibos de processos encerrados abruptamente | BD14-MATERIALIZE + journal/propriedade existentes | Implementado/validado no host: identidade aditiva, reconciliação condicional de morte local comprovada, `INTERRUPTED` sem tocar fatos/checkpoints; ativos, legados e propriedade incerta preservados. 243 testes aprovados/5 PostgreSQL pendentes no host; seis SIGKILL reais nos três produtores, antes/depois do commit, retomada igual à referência completa e repetição sem duplicatas. Retomada pelos produtores originais; sem inferir morte por idade. [Contrato](sdk/api.md#recuperação-de-jobs-órfãos-bd14-orphan). Avaliação em lote, demais famílias e gates externos continuam abertos |
| BD14-BATCH | Avaliar eventos congelados em lotes entre observações | BD14-MATERIALIZE/ORPHAN + contexto/as-of canônicos | Implementado/validado no host: blocos256, janela por observação, ausências preservadas, estado mantido entre blocos e junção vetorizada; mesmo executor/store, duas passagens e limites. 345 testes aprovados/7 PostgreSQL pendentes no host. Na mesma entrada sintética500 observações/1.000 saídas, job66,49→7,76s, valores/estados/proveniência semântica iguais; medidas individuais, sem fator de ganho garantido. Oráculos escalar/aritmético/temporal, fronteiras e troca do operador conferidos. [Contrato](sdk/api.md#avaliação-de-eventos-em-lote-bd14-batch). Demais famílias e gates externos continuam abertos |
| BD15a | Relações referenciais de séries congeladas | BD08a/BD12 + associações T18.2/DTO existentes | Implementado/validado no host: consulta SDK/CLI de duas versões, Pearson/Spearman e defasagem nominal, calendário conhecido no corte, linhagem imutável, população/exclusões e DTO2; DTO1 preservado. 162 testes aprovados/1 PostgreSQL pendente no host; nove casos no launcher, +1/−1/zero e inconclusões coerentes, correção live999 não altera análise congelada. [Contrato](sdk/api.md#relações-referenciais-congeladas-bd15a). Persistência, UI completa, demais tipos e aceites estatísticos/financeiros/nativos permanecem abertos |
| BD15b | Persistir relações referenciais e suas origens | BD14/BD15a + feature_store/datasets existentes | Implementado/validado no host: publicação atômica de DTO/identidade/hashes e referências imutáveis; repetição preserva o primeiro recibo, conflito é recusado e leitura não recalcula. 137 testes aprovados/2 PostgreSQL pendentes no host. [Contrato](sdk/api.md#persistência-de-relações-referenciais-bd15b). UI completa, catálogo de pares, demais tipos/alvos e qualificação financeira permanecem abertos |
| BD16-WINDOWS | Janelas móveis referenciais pelo serviço existente | BD15a/b + BD19b-RELATIONS | Consulta SDK/CLI e visualização integradas; preparação compartilhada, fronteiras UTC, defasagem nominal, amostra/exclusões, família explícita e orçamento. Salvar publica somente a janela escolhida em DTO3; DTO1/2 preservados. [Contrato e limites](sdk/api.md#janelas-móveis-de-pares-congelados-bd16-windows). 183 casos pertinentes aprovados em rodadas sobrepostas; launcher Linux, GUI=SDK=CLI e doctor16/2/0. Atualização por trecho e cruzamento entre bases continuam pendentes, sem concluir BD16 integral |
| BD16-LAB-LINKS | Cruzar fontes congeladas, menções/atividade/indicadores/preço e TFs na visão do candle e no relatório | MEN-08 + BD19a-LAB + LAB-08 | Implementado e validado no host: vínculo explícito objeto→ativo, recebimento/publicação retrospectiva, matrizes0/1/3/6 entre indicadores/atividade/TFs, estabilidade/candle e HTML portátil congelado. Regressão102 aprovados, PG3, launcher próprio e doctor16/2/0; correção posterior de UTF-8, contrato v1 e geometria/foco com56 casos aprovados, novo CI Windows a conferir; [contrato e limites](dados/PLANO_ESTRUTURA_DADOS.md#1819-cruzamentos-no-candle-e-relatório--bd16-lab-links), sem merge/aceite financeiro |
| BD19b-RELATIONS | Consultar pares persistidos no Laboratório existente | BD15b + consulta/cursores/GUI existentes | Implementado/validado no host: Matriz → Relações salvas, índice SQL paginado, SDK/CLI iguais, seleção assíncrona e origem conferida. 112 testes aprovados/3 PostgreSQL pendentes no host. Coeficiente/versões/unidades/amostra em destaque, vazio/erro explícitos e selo sintético; sem cálculo nos widgets. Contexto da análise em Séries é recolhido nessa subvisão e restaurado ao sair. [Contrato](sdk/api.md#consulta-de-relações-salvas-no-laboratório-bd19b). Criação visual, demais alvos e contrato completo BD18b continuam abertos |
| BD19b-CREATE | Criar e salvar pares pelo fluxo visual | BD15b/BD19b-RELATIONS + Séries/snapshots existentes | Implementado/validado no host: capturas e versões exatas, contratos numéricos, corte/método/defasagem e amostra explícitos; cancelamento, política de escrita por operação e seleção do ID salvo. Corrige NUMBER legado com saída categórica, sem inferir medida contínua de códigos. 165 aprovados/4 PostgreSQL pendentes na ampliada;22 UI e2 apresentação em rodadas finais sobrepostas. Launcher percorreu Séries→captura→cancelamento/recusa→persistência→leitura, +1/160 pares e repetição sem duplicata. [Contrato](sdk/api.md#seleção-congelada-para-criar-pares-bd19b-create). Demais tipos/alvos, exportação e qualificação financeira/nativa permanecem abertos |
| BD18a (T18.6/T10.7) | Consulta inicial executável | BD06/08a | parcial: [consulta](dados/BD18A_CONSULTA.md) serviço + `sdk.query_series/query_catalog`, envelope com base/tempo/contrato/qualidade/revisão, cursor estável, erros estruturados; compostos/relações e paginação no banco em BD18b |
| BD18a-CATALOG | Catálogo persistido e consulta por versão | BD06-NOMES + BD18a/BD19c1 | Implementado e validado localmente: leitor único registry/store no SDK/CLI/inventário; metadados por versão, categorias preservadas, conflitos explícitos, cursor ligado à base e ao conteúdo no corte, busca com ativo/TF da mesma série e detalhes coerentes ao carregar/errar. 64 regressões de núcleo/contrato/CLI/SDK e25 Tk aprovadas; launcher oficial offline e bancada sintética conferidos. Não encerra paginação SQL, compostos nem consumo causal pelo Laboratório |
| BD18a-SQL | Paginação SQL por chave e geração com buffer limitado | BD18a-CATALOG + consistent_read existente | Implementado/validado localmente: LIMIT antes de materializar a página, fingerprint em lotes256, ordem lexical BINARY/C e mesma imagem para identidade/contratos/fatos/página; cursor3 exige reinício dos antigos. 150 testes aprovados e1 PostgreSQL pendente por falta de servidor dedicado no host. Bancada5.000 fatos/página1: alocações Python9,6→0,44MB, valores/metadados preservados. [Contrato](dados/BD18A_CONSULTA.md#paginação-sql-por-chave-bd18a-sql-29102026); teto200.000 e compostos/relações BD18b mantidos |
| BD19c1 (T18.6) | Primeiro consumo pela CLI | BD18a | parcial: [CLI](dados/BD19C1_CLI.md) `analytics features series` = envelope do serviço/SDK sobre a cadeia do piloto; demais consumidores pendentes |
| BD19c2-PERSISTED | Contexto causal e CSV de definições persistidas | BD18a-CATALOG + adaptador/exportador existentes | Implementado e validado localmente: IDs/versões canônicos no contexto e projeção; categorias/booleanos preservados no CSV, versão explícita sem fórmula local, M1/W1/MN1 legíveis, junção causal por decisão e destino anterior protegido. 119 testes distintos aprovados, doctor16/2/0 e launcher/CLI com base sintética conferidos. BD19c2 completo e snapshots no Laboratório permanecem pendentes |
| BD19c2-RELATIONS | Transferir relações com recibos e origens congeladas | BD15b/BD19b-CREATE + datasets/feature_store existentes | Implementado/validado no host: SDK/CLI exportam DTO2/recibo original e todos os snapshots declarados; validação integral e publicação transacional sem dados ativos ou catálogo atual. Arquivo atômico sem overwrite, repetição sem duplicata e conflitos recusados. Rodadas36/7/34/29/44 aprovadas, com sobreposição e4 casos PostgreSQL pendentes no host; doctor16/2/0. CLI/GUI fonte entre bases sintéticas e SIGINT/SIGKILL exercitados; recibos e1.900 fatos preservados. Prévia e checks remotos têm recibos no registro central. [Contrato](sdk/api.md#transferência-de-relações-congeladas-bd19c2-relations). Não encerra outros tipos/alvos nem BD18b/BD19 completos |
| BD19b-TRANSFER | Importar/exportar relações pela interface existente | BD19c2-RELATIONS + run_bg/seleção do Laboratório | Implementado/validado no host: linha própria de ações, seletor de arquivo, espera/cancelamento, trava de ações concorrentes e foco no ID importado; mesma transferência SDK, sem fórmulas no widget. Política vinculada ao destino e callbacks antigos descartados. 15 casos novos e40 regressões UI aprovados (55 distintos);13 iniciais sobrepostos. Launcher fonte percorreu erro/quota/cancelamento/importação/exportação/repetição; valores e botões conferidos em880×760, arquivo e sentinela preservados. Doctor16/2/0; prévia/checks têm aceite no registro central. [Contrato](sdk/api.md#transferência-visual-no-laboratório-bd19b-transfer). Demais tipos/alvos e aceites causais/financeiros/nativos continuam nas suas frentes |
| BD19a-SNAPSHOT | Congelar fatos e contratos persistidos no snapshot existente | BD18a-CATALOG + BD19c2-PERSISTED + datasets | Captura/reabertura implementadas: formato4 opt-in por pares ID/versão, padrão3 e leitura1/2/3 preservados; transação única, histórico de revisões, metadados/tipos/qualidade, limite SQL200.000 e importação verificada. 171+1 dirigidos aprovados e launcher/CLI sintético conferido; valor atual12→99 não altera snapshot12. Consumo causal e seleção desses canais na UI permanecem na próxima frente; não encerra BD19a completo |
| BD19a-CONTEXT | Contexto por decisão dos fatos congelados | BD19a-SNAPSHOT + adaptador causal existente | Implementado/validado localmente: `features context --manifest`, contratos e valores congelados, origem preservada após importação, versões ambíguas/ausentes e decisões fora da janela recusadas; mesmo asof_join, sem consulta à base/registry atuais. 153 dirigidos aprovados, launcher/CLI sintético12 congelado versus99 atual. Seletores/relatório na UI e semântica analítica por tipo continuam pendentes |
| BD19a-LAB | Seleção por versão e relatório dos indicadores congelados | BD19a-CONTEXT + catálogo canônico + Laboratório existente | Implementado e validado localmente: seletor por origem/versão/unidade, captura4 e análise causal na grade; valores numéricos nas matrizes de Spearman, categorias preservadas sem codificação e nenhuma direção inferida. 110 núcleo +54 Tk distintos aprovados, launcher oficial sintético12/13/14/15 sem antecipar revisão999 e indicação de espera conferida; assinatura trata alias do caminho do atalho. TFs sintéticos e pivôs armazenados com eventos não qualificados conservam limites explícitos. [Contrato](sdk/laboratorio_series.md#canais-armazenados-no-laboratório-bd19a-lab); não encerra BD19a completo |
| T20.2 | Referências independentes dos cálculos financeiros | T20.1 | ✅ integrada no [PR106](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/106), merge f477e43; evidências compatíveis reaproveitadas; Windows físico pendente |
| T20.3 | Patrimônio flutuante e drawdown identificado | T20.2 | ✅ integrada no [PR107](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/107), merge 9fbd5f5; evidências compatíveis reaproveitadas; Windows físico pendente |
| T20.4 | Manifestos imutáveis/snapshots consistentes de dados | T20.1 | ✅ integrada no [PR108](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/108), merge 2bd7a11; evidências compatíveis reaproveitadas; Windows físico pendente |
| T20.5 | Vigência de especificações, ajustes e transformações de séries | T20.4 | ✅ integrada no [PR109](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/109), merge 1b2cd34; evidências compatíveis reaproveitadas; Windows físico pendente |
| T20.6 | Qualidade por capacidade e cobertura efetiva de ticks | T20.4 | ✅ integrada no [PR110](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/110), merge aed0f77; evidências compatíveis reaproveitadas; Windows físico pendente |
| T20.7 | Compatibilidade por ativo/corretora/conta/versão | T20.1, T19.2/B-11 | planejada; Q04 |
| T20.8 | Margem e exposição conjunta no motor canônico | T20.3/7, interfaces do recorte | planejada; Q05, integra I-07 e preserva guardas |
| T20.9 | Custos e preenchimento em cenários adversos | T20.6/8 | planejada; Q05 |
| T20.10 | Curvas de capacidade por volume | T20.9; liquidez qualificada se usada | planejada; Q05, cenários sem certificação indevida |
| T20.11 | Paridade pela primeira divergência de evento | T20.2/7, exportação nativa integrada | planejada; Q06 |
| T20.12 | Registro único de experimentos e consultas à reserva | T20.1/4 | recorte inicial integrado/instalado pela PR170 (86ae848): protocolo, pedido explícito Python BASE e auditoria; corretivo de assinatura entre processos passou seis checks finais. Avaliação/reabertura/cache pela instalação conferidos; orçamento por pedido, reserva/livro/estatística não qualificados; demais consumidores pendentes. [Contrato](sdk/experiments.md) |
| T20.13 | Qualificação matemática do protocolo estatístico | T20.2/12 | planejada; Q01/Q07, integra I-03/04/09/11/13 |
| T20.14 | Compromissos entre presets elegíveis | T20.3/13, T19.28 | planejada; Q08, sem categoria ou objetivo PF paralelo |
| T20.15 | Ablação e contribuição incremental | T20.12/13, T19.24 e módulos usados | planejada; Q09, FRP continua futuro |
| T20.16 | Pacote reproduzível de estratégia/preset | T20.4/7/12, T19.25/50 | planejada; Q10, amplia pacote F19 |
| T20.17 | Evidências e invalidação por dependência | T20.11/16 | planejada; Q10 |
| T20.18 | Observação sem ordens e comparação prospectiva | T20.11/17, sinal integrado | planejada; Q11, virtual distinto de execução DEMO |
| T20.19 | Diagnóstico de degradação e alarmes calibrados | T20.13/18 | planejada; Q11 |
| T20.20 | Falhas, retomada e reconciliação operacional | T20.7/11, estado/ownership/guardas do recorte | planejada; Q12 |
| T20.21 | Piloto posterior de pesquisa de carteira síncrona | T20.3/8, T19.48 | planejada; Q13, segundo momento |
| T20.22 | Percurso de pesquisa na UI | T20.17, T19.26/30 e serviços do recorte | consumidor inicial S09 integrado na #146: Default → Manual → pacote → Tester → consulta; UI real em 2 temas/DPI96/144; modos/gráficos/inspetores completos pendentes |
| T20.23 | Inspetor de decisões e gráficos temporais vinculados | T20.3/11/22 | planejada; Q14/UI-A: seleção/cursor/zoom/eventos, catálogo por serviço; sem trocar renderer |
| T20.24 | Orçamento/cancelamento/retomada da fila | T20.1 | ✅ integrada no [PR111](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/111), merge 541c1c3; evidências compatíveis reaproveitadas; Windows físico pendente |
| T20.25 | Cache verificável e isolamento de execuções | T20.4/24 | ✅ integrada no [PR112](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/112), merge b7c8fd5; corretivo #148 integrado em 5e3c443: seis checks SUCCESS na fonte aa0d8fd, revisão concluída, dois Testers Wine sequenciais e consulta UI com PIDs encerrados/ponte preservada; evidências compatíveis reaproveitadas; cache nativo inelegível e Windows físico pendente |
| T20.26 | Conformidade de módulos SDK/Composer | T20.2/7 e interfaces B integradas | planejada; Q16 |
| T20.27 | Artefatos de terceiros: integridade e permissões | T20.16 | planejada; Q16 |
| T20.28 | Restauração coerente do patrimônio de pesquisa | T20.4/16, F15 | planejada; Q16 |
| T20.29 | Qualificação de release, instalação e leitores MT5 | T20.16/27/28 | planejada; Q16, Windows físico é pendência delimitada |
| T20.30 | Aceite do primeiro percurso Manual reproduzível | Piloto simples F19 e T20.3/6/8/11/16/17/22; ficha F20 | aceite funcional histórico inicial em docs/aceite/PRIMEIRO_PERCURSO_MANUAL.md; Q01–Q16 com cobertura/limites; não conclui F20/T19.35/ao vivo DEMO |
| T19.57 | Parciais simples/múltiplas, proteção e contabilização do saldo | T19.56/18/19/24, livro/eventos e suporte H | recorte inicial entregue na PR#150, com H#25 integrada47f05b1: UI/preset S09 1.20, até duas etapas, confirmação por volume/histórico antes de BE, correção legada Python/H; backtest/replay com3reduções/2posições/7fills, reinit QA e seis checks aprovados; Pullback bloqueado até aceite próprio, ao vivo DEMO/Windows físico separados |
| T17.7 | Laboratório: referência temporal e população explícitas | T16.3, T17.3 | ✅ integrada no PR #81; revisão própria, CI final Linux/Windows aprovado e operação no host registrada |
| T17.9 | Laboratório responsivo em DPI alto e área de resultados rolável | T17.1–T17.3, T17.7 | ✅ integrada no PR #82; revisão própria, CI final Linux/Windows aprovado e operação no host registrada |
| T17.12a | Tabelas: preservar ausência e distinguir zero/perda na apresentação | T17.9 | ✅ integrada no PR #83; revisão própria, CI final Linux/Windows aprovado e operação no host registrada |
| T17.12 | Atenção discreta a positivos/negativos/ausências em Horários e Minha base | T17.9, T17.12a | ✅ integrada no PR #84; revisão própria, CI final Linux/Windows aprovado e operação no host registrada |
| T17.8 | Relações: remover suavização e preservar pontos/lacunas observados | T17.12 | ✅ integrada no PR #85; revisão própria, CI final Linux/Windows aprovado e operação no host registrada |
| T17.15 | Teste de conexão: aguardar conclusão observável das tentativas | T17.8 | ✅ integrada no PR #86; revisão própria, CI final Linux/Windows aprovado e operação no host registrada |
| T17.14 | Área analítica: preencher altura disponível e preservar rolagem | T17.15 | ✅ integrada no PR #87; revisão própria, CI final Linux/Windows aprovado e operação no host registrada |
| T17.17 | Relações: detalhe legível e reflow pela largura efetiva | T17.14 | ✅ integrada no PR #88; revisão própria, CI final Linux/Windows aprovado e operação no host registrada |
| T17.16 | Backtest: contexto do resultado e controles acessíveis no detalhe | T17.17 | ✅ integrada no PR #89; revisão própria, CI final Linux/Windows aprovado e operação no host registrada |
| ORG05 | Continuidade documental da integração visual e evidências no host | T17.16 | documentação operacional atualizada; snapshot datado e validação no PR |
| T17.20 | Teste de restauração: aguardar término observável do callback | T17.16 | ✅ integrada no PR #93; revisão própria, CI final Linux/Windows aprovado e operação no host registrada |
| T17.13 | Análise: sinal do retorno zero e atenção visual coerente | T17.16 | ✅ integrada no PR #90; revisão própria, CI final Linux/Windows aprovado e operação no host registrada |
| T17.10 | Laboratório: ganhos, perdas, zeradas e resultado ausente no núcleo e gráfico | T17.13 | ✅ integrada no PR #91; revisão própria, CI final Linux/Windows aprovado e operação no host registrada |
| T17.11 | Laboratório: grade horária explícita e linha sem atravessar lacunas | T17.10 | ✅ integrada no PR #92; revisão própria, CI final Linux/Windows aprovado e operação no host registrada |
| T17.18 | Cabeçalho e Análise: reflow pela fonte e área analítica percorrível | T17.13 | ✅ integrada no PR #96; revisão própria, CI final Linux/Windows aprovado e operação no host registrada |
| T17.21 | Informação recolhível: detalhes de seleção e textos secundários | T17.17 | ✅ integrada no PR #95; revisão própria, CI final Linux/Windows aprovado e operação no host registrada |
| T17.22 | Iniciar análise local pelo lançador sem conectar o MT5 | T2.2, T17.3 | ✅ integrada no PR #98; revisão própria, CI final Linux/Windows aprovado e operação no host registrada |
| T17.23 | Contexto verificável da agregação e comprovação recolhível no Laboratório | T17.21, T17.22 | ✅ integrada no PR #99;956/9, CI Linux/Windows e lançador real conferidos; dados primários preservados |
| T17.24 | Robôs: exibir bateria persistida com PF indefinido sem encerrar a interface | T8.6, T13.9 | ✅ implementação e regressões verificadas no Linux; suíte final, CI e integração rastreados no PR; [plano e aceite](propostas/T17_24_BATERIA_PERSISTIDA.md) |
| T17.25 | Laboratório: recuperar contexto após atualizar barras e comparar execuções sem perder operações | T16.2b, T16.5, T16.11b, T17.24 | ✅ implementação, regressões e cópia real verificadas no Linux; suíte final, CI, revisão e integração rastreados no PR; [escopo e aceite](propostas/T17_25_LABORATORIO_COBERTURA.md) registrados antes do código |
| T17.26 | Robôs: ativos testados, resultados recentes por ativo e ícones de sinal | T8.2, T17.12 | ✅ contagem distinta por último teste e ícones implementados; 37 focados + regressão de UI aprovados, SQL independente e 12 capturas reais; composição, suíte final, CI e host rastreados no PR; [política e aceite](propostas/T17_26_ROBOS_ATIVOS_RESULTADOS.md) |
| T17.27 | Laboratório: recalcular layout após DPI nativo e resize da figura | T17.25 | ✅ layout segue a figura/DPI e altura não realimenta; 34 focados e 32 cenários reais DPI144, suite/CI/host rastreados no PR; [aceite](propostas/T17_27_LAYOUT_DPI_LABORATORIO.md) |
| T17.28 | Cards MT5: seletores, PLAY confirmado, REPLAY visual, BACKTEST discreto e acompanhamento | T8.5/T8.7, T11.3, T12.2/L, T17.26 | ✅ implementado; PLAY/STOP demo e REPLAY nativos, seletores e consentimento; suíte final, CI, revisão e lançador instalado rastreados no PR105; [aceite e limites](propostas/T17_28_CONTROLES_MT5.md) |
| T10.W | Validação no Windows de tudo o que foi feito só no Linux (checklist) | máquina Windows disponível | ⏳ pendência aberta; **não bloqueia as demais tarefas** |

---

Consulta T20.12 em revisão: [Registro de estudos na UI](sdk/experiments_consulta_ui.md), com metadados do store canônico, sem nova avaliação. CI/instalação e demais consumidores/qualificação continuam pendentes.

## Fase 0 — Fundação

### T0.1 — Instaladores automáticos + bootstrap ✅

Já implementado. O que existe e **não deve ser quebrado**:

| Arquivo | Papel |
|---|---|
| `install.bat` → `scripts/install/windows.ps1` | Instalador Windows (Python via winget/python.org, `.venv`, MT5 `/auto`, configuração, atalho) |
| `install.sh` → `scripts/install/linux.sh` | Instalador Linux (apt/dnf/pacman/zypper, Wine/WineHQ, MT5 no Wine, Python do Windows no Wine, ponte) |
| `run.bat`, `run.sh` | Lançadores do app |
| `scripts/mt5_bridge_server.py` | Servidor RPyC que roda **no Python do Wine** e expõe `MetaTrader5` |
| `scripts/mt5-bridge.sh` | start/stop/status da ponte |
| `mt5_extracao/bootstrap/` | `configure`, `doctor`, `locate-mt5`. **Somente biblioteca padrão** |
| `config/config.ini.example` | Referência das chaves de configuração |
| `requirements*.txt` | Dependências (runtime / opcionais / dev) |
| `tests/test_bootstrap_*.py` | Testes do bootstrap e da ponte |

Valores que precisam ficar **iguais** em mais de um arquivo (se mudar um, mude todos):

| Valor | Onde |
|---|---|
| Versão do rpyc (`6.0.2`) | `requirements.txt`, `scripts/install/linux.sh` (`RPYC_VERSION`) |
| Pasta do Python no Wine (`C:\Python311`) | `mt5_extracao/bootstrap/paths.py` (`WINE_PYTHON_WINDOWS_DIR`), `scripts/install/linux.sh` (`WIN_PYTHON_DIR_WIN`, `WIN_PYTHON_DIR_UNIX_REL`) |
| Porta da ponte (`18812`) | `paths.py` (`DEFAULT_BRIDGE_PORT`), `scripts/mt5_bridge_server.py`, `bootstrap/bridge.py` e `mt5_backend.py` (fallbacks) |
| Faixa de Python aceita (3.9–3.13) | `doctor.py` (`MIN_PYTHON`, `MAX_TESTED_PYTHON`), `linux.sh` (`MIN_PY_MINOR`), `windows.ps1` (`$PythonMinor`, `$PythonMaxMinor`) |

Validação no host Linux em 27/10/2026: o instalador aceita
`--no-demo-account` para preparar o terminal, o Python do Windows e a ponte
sem solicitar abertura de conta. O comportamento padrão permanece preservado.
Os dois caminhos têm regressão controlada; 51 testes de bootstrap/conta/atalhos e
ShellCheck passaram. A instalação nativa no prefixo próprio do usuário terminou
com 20 verificações OK, duas advertências e nenhuma falha: a ponte RPyC foi
exercitada, sem login nem negociação. `pandas-ta` permanece opcional e
indisponível para o Python 3.11 fixado; ausência de conta não qualifica Tester,
robôs ou operação financeira. O recibo local fica em `MT5X/state/native-installation.json`.

### T0.2 — CI ✅

`.github/workflows/ci.yml`: shellcheck, parse do PowerShell, pytest (Ubuntu e Windows),
execução real de `install.sh --yes --no-mt5` e `install.bat -Yes -NoMT5 -NoShortcut`.
**Regra:** todo PR deve manter o CI verde. Não desative jobs nem testes.

### T0.3 — Validação manual dos instaladores

**Objetivo:** confirmar em máquinas limpas as etapas que o CI não cobre (download e
instalação do MT5, Wine, ponte com o MT5 real).

**Passos:** para cada ambiente abaixo, em uma VM limpa, execute o instalador e preencha
a tabela em `docs/validacao_instaladores.md` (crie o arquivo):

| Ambiente | Comando | Verificar |
|---|---|---|
| Windows 11 (usuário comum) | duplo clique em `install.bat` | UAC do MT5 aparece uma vez; atalho criado; `doctor` sem FALHA |
| Windows 10 sem winget | idem | Python instalado pelo python.org |
| Windows com MT5 de corretora já instalado | idem | `locate-mt5` encontra a pasta da corretora; nada é reinstalado |
| Ubuntu 24.04 desktop | `./install.sh` | WineHQ instalado; MT5 abre; `./scripts/mt5-bridge.sh status` = ATIVA; `doctor` com "Ponte MT5 (RPyC): OK" |
| Ubuntu 22.04 servidor (sem X) | `./install.sh --yes` | Xvfb usado; instalação conclui |
| Debian 12 | `./install.sh` | idem Ubuntu |
| Fedora 40 | `./install.sh` | Wine via dnf |
| Reexecução | rodar o instalador 2× | 2ª execução pula etapas e não altera `config.ini` |

**Critérios de aceite:** tabela preenchida; cada falha vira uma issue com o log anexado
(`logs/install-*.log`).

**Armadilhas:** o `mt5setup.exe /auto` abre o terminal ao final (o instalador Linux o fecha com
`wineserver -k`). Algumas corretoras distribuem um instalador próprio; nesse caso use
`--mt5-path` / `-MT5Path`.

---

## Fase 1 — Integridade dos dados

### T1.1 — Upsert no banco (reextrair sem erro/duplicata)

**Objetivo:** hoje `DatabaseManager.save_ohlcv_data` usa `to_sql(if_exists='append')` numa
tabela com `time` como PRIMARY KEY. Reextrair qualquer período que já exista gera
`sqlite3.IntegrityError: UNIQUE constraint failed` e **o lote inteiro é descartado**
(comportamento reproduzido e confirmado). É preciso gravar com *upsert*: insere o que é
novo e atualiza o que já existe.

**Depende de:** nada. **Arquivos:** `mt5_extracao/database_manager.py`, `tests/test_database_upsert.py` (novo).

**Passos:**
1. Em `database_manager.py`, adicione os imports:
   `from sqlalchemy import MetaData, Table` e `from sqlalchemy.dialects.sqlite import insert as sqlite_insert`.
2. Adicione o método `_upsert_dataframe` (código abaixo) na classe `DatabaseManager`.
3. Em `save_ohlcv_data`, **substitua somente** a linha
   `df_to_save.to_sql(table_name, self.engine, if_exists='append', index=True, index_label='time')`
   por `self._upsert_dataframe(table_name, df_to_save)`. Mantenha todo o resto (preparação de colunas, logs, `except`).
4. Faça o mesmo em `save_data` (linha com `to_sql(..., if_exists='append', index=True)`), **somente se** a tabela tiver PK `time`; caso contrário mantenha `to_sql`. Para saber: `inspect(self.engine).get_pk_constraint(table_name)['constrained_columns'] == ['time']`.
5. Crie o teste descrito em Verificação.

**Código de referência (testado com SQLAlchemy 2.0 + SQLite):**

```python
    # Limite seguro de linhas por INSERT: SQLite aceita até 32766 parâmetros;
    # a tabela OHLCV tem ~70 colunas -> 200 linhas = ~14 mil parâmetros.
    _UPSERT_CHUNK_ROWS = 200

    def _upsert_dataframe(self, table_name, df):
        """Insere ou atualiza linhas pela chave primária 'time'. df indexado por 'time'."""
        table = Table(table_name, MetaData(), autoload_with=self.engine)
        table_cols = [c.name for c in table.columns]
        data = df.reset_index() if 'time' not in df.columns else df
        data = data[[c for c in table_cols if c in data.columns]]
        # NaN -> None (NULL) e Timestamp -> datetime (formato de gravação do SQLAlchemy)
        data = data.astype(object).where(pd.notna(data), None)
        records = data.to_dict(orient='records')
        for r in records:
            if isinstance(r['time'], pd.Timestamp):
                r['time'] = r['time'].to_pydatetime()
        with self.engine.begin() as conn:
            for i in range(0, len(records), self._UPSERT_CHUNK_ROWS):
                stmt = sqlite_insert(table).values(records[i:i + self._UPSERT_CHUNK_ROWS])
                update_cols = {c: stmt.excluded[c] for c in data.columns if c != 'time'}
                conn.execute(stmt.on_conflict_do_update(index_elements=['time'], set_=update_cols))
        return len(records)
```

O formato gravado continua `'2024-01-01 10:00:00.000000'` (texto), **idêntico** ao que o
`to_sql` já gravava, então bases existentes continuam compatíveis.

**Critérios de aceite:**
- [ ] Salvar o mesmo DataFrame 2× retorna `True` nas duas e a contagem de linhas não muda.
- [ ] Salvar de novo com um `close` alterado atualiza o valor.
- [ ] Linhas novas junto com linhas existentes: as novas são inseridas.
- [ ] Nenhuma outra linha de `save_ohlcv_data` foi alterada além da troca do `to_sql`.

**Verificação:** crie `tests/test_database_upsert.py` usando `tmp_path`:

```python
import pandas as pd
from sqlalchemy import text
from mt5_extracao.database_manager import DatabaseManager

def _df(close1=2.0):
    return pd.DataFrame({'time': pd.to_datetime(['2024-01-01 10:00', '2024-01-01 10:01']),
                         'open': [1.0, 2.0], 'high': [1.0, 2.0], 'low': [1.0, 2.0], 'close': [1.0, close1],
                         'tick_volume': [1, 2], 'spread': [1, 1], 'real_volume': [5, 6]})

def test_upsert(tmp_path):
    db = DatabaseManager(db_path=str(tmp_path / 't.db'))
    assert db.save_ohlcv_data('WIN$N', '1 minuto', _df())
    assert db.save_ohlcv_data('WIN$N', '1 minuto', _df(close1=99.0))
    with db.engine.connect() as c:
        rows = c.execute(text('SELECT close FROM win_n_1_minuto ORDER BY time')).fetchall()
    assert [r[0] for r in rows] == [1.0, 99.0]
```

Rode o pytest; todos os testes devem passar.

**Armadilhas:** `DatabaseManager` cria `logs/` no diretório atual ao ser importado (efeito
colateral conhecido; será resolvido em T4.2). Não use `INSERT OR REPLACE`: ele apaga a linha
e perde colunas de indicadores que não vieram no DataFrame. O `on_conflict_do_update`
atualiza só as colunas enviadas.

**Commit:** `fix(db): grava OHLCV com upsert para permitir reextração sem erro`

### T1.2 — Salvar por bloco + tabela de controle + retomada

**Objetivo:** hoje `HistoricalExtractor._process_symbol` acumula todos os blocos em memória
(`all_symbol_data`) e só salva no fim. Se um bloco falha, tudo é perdido (`break` +
`symbol_success = False`). Com 10 anos de M1 isso consome muita RAM. A mudança: salvar
**cada bloco** assim que chega, registrar o bloco numa tabela de controle e, numa nova
execução, pular blocos já concluídos.

**Depende de:** T1.1. **Arquivos:** `database_manager.py`, `historical_extractor.py`, `tests/test_extraction_log.py`.

**Passos:**
1. Em `DatabaseManager`, crie a tabela de controle (chamada em `_connect` após criar o engine):

   ```sql
   CREATE TABLE IF NOT EXISTS _extraction_log (
       table_name  TEXT NOT NULL,
       block_start TIMESTAMP NOT NULL,
       block_end   TIMESTAMP NOT NULL,
       rows        INTEGER NOT NULL,
       status      TEXT NOT NULL,      -- 'ok' | 'empty' | 'failed'
       source      TEXT NOT NULL,      -- 'mt5' | nome da fonte externa
       updated_at  TIMESTAMP NOT NULL,
       PRIMARY KEY (table_name, block_start, block_end)
   )
   ```
2. Adicione `record_block(table_name, start, end, rows, status, source)` (upsert via
   `INSERT ... ON CONFLICT(table_name, block_start, block_end) DO UPDATE SET ...`) e
   `completed_blocks(table_name) -> set[(start, end)]` (somente `status IN ('ok','empty')`).
3. Em `HistoricalExtractor._process_symbol`:
   - No início: `table_name = self.db_manager.get_table_name_for_symbol(symbol, timeframe_name)` e `done = self.db_manager.completed_blocks(table_name)` (se `overwrite=True`, use `done = set()`).
   - No laço `while current_start < end_date`: se `(current_start, block_end) in done`, avance para o próximo bloco **sem** chamar o MT5.
   - Após obter `block_df` com sucesso: calcule indicadores **do bloco** (ver passo 4), chame `save_ohlcv_data` e depois `record_block(..., status='ok' if len(block_df) else 'empty', source=...)`.
   - Em falha definitiva do bloco: `record_block(..., rows=0, status='failed', ...)` e **continue** para o próximo bloco (não use `break`). O símbolo termina como falha se algum bloco falhou.
   - Remova `all_symbol_data` e o `pd.concat` final.
4. Aquecimento dos indicadores: indicadores com janela (RSI 14, MA 20, etc.) precisam de barras
   anteriores. Antes de calcular os indicadores do bloco, leia as últimas `WARMUP_BARS = 500`
   linhas da tabela com `time < current_start`
   (`SELECT * FROM "<tabela>" WHERE time < :t ORDER BY time DESC LIMIT 300`), concatene antes do
   bloco, calcule e **descarte** as linhas de aquecimento antes de salvar (filtre `time >= current_start`).
   (500 e não 300: RSI e MACD usam médias exponenciais; com 300 barras a diferença para o período
   inteiro fica em ~1e-8, acima da tolerância de aceite.)
5. Os blocos devem ter limites determinísticos para a retomada funcionar: use sempre
   `block_end = min(current_start + block_delta, end_date)` e
   `current_start = block_end + timedelta(seconds=1)`, como já é feito. Não mude essa aritmética.

**Critérios de aceite:**
- [ ] Um bloco que falha não impede a gravação dos outros.
- [ ] Reexecutar a mesma extração não chama o MT5 para blocos `ok`/`empty` (teste com provedor falso contando chamadas; se T4.3 não existir, use `unittest.mock.MagicMock` no `connector`).
- [ ] Indicadores do primeiro registro de um bloco são iguais aos obtidos extraindo o período inteiro de uma vez (tolerância `1e-9`).
- [ ] Uso de memória não cresce com o número de blocos (não há mais acumulação).

**Implementado também:** tabelas internas (prefixo `_`) ficam fora de `get_all_tables`/`get_existing_symbols`;
`delete_data_periodo` passou a comparar datas no mesmo formato de texto gravado (antes a barra do limite final
não era apagada). A retomada só pula blocos com **os mesmos limites**; um período total diferente gera outros
limites e os blocos são buscados de novo (o upsert evita duplicatas).

**Armadilhas:** o `HistoricalExtractor` roda símbolos em paralelo (`ThreadPoolExecutor`). Cada
símbolo tem sua própria tabela, mas a `_extraction_log` é compartilhada: use `engine.begin()`
por gravação (transação curta). O SQLite serializa escritas. Se ocorrer `database is locked`,
adicione `connect_args={'timeout': 30}` no `create_engine` do SQLite.

**Commit:** `feat(extracao): salva por bloco com tabela de controle e retomada`

### T1.3 — Atualização incremental

**Objetivo:** botão/comando "Atualizar" que busca apenas o que falta desde o último registro.

**Depende de:** T1.2. **Arquivos:** `database_manager.py`, `historical_extractor.py`, `ui_manager.py` (botão), testes.

**Passos:**
1. `DatabaseManager.get_last_timestamp(table_name) -> datetime | None`: `SELECT MAX(time) FROM "<tabela>"` e converta com `pd.to_datetime`. Retorne `None` se a tabela não existir (`inspect(engine).has_table`).
2. `HistoricalExtractor.update_symbols(symbols, timeframe_val, timeframe_name, include_indicators, ...)`: para cada símbolo, `start = last_ts - timedelta(minutes=timeframe_minutes)` (sobreposição de 1 barra, resolvida pelo upsert) ou, se não houver dados, `start = datetime.now() - timedelta(days=30)`. `end = datetime.now()`. Reutilize `extract_data` com `overwrite=False`.
3. Adicione na aba de extração da UI um botão "Atualizar até agora" que chama `update_symbols` com os símbolos selecionados. Siga o padrão do botão existente que chama `self.app.historical_extractor.extract_data(` em `ui_manager.py`.

**Critérios de aceite:** rodar a atualização 2× seguidas não cria linhas duplicadas; a 2ª traz 0 ou 1 barra nova.

**Implementado:** `extract_data(..., start_dates={símbolo: início})` (opcional) permite um início por símbolo;
`HistoricalExtractor.TIMEFRAME_MINUTES` dá o tamanho da barra. A última barra do dia pode estar incompleta
quando a atualização roda durante o pregão; a próxima atualização a corrige (upsert).

**Commit:** `feat(extracao): atualização incremental a partir do último registro`

### T1.4 — M1 via `copy_rates_range`

**Objetivo:** hoje, para M1, o extrator pede `bars=200000` a partir de `current_start` e filtra
depois (em `historical_extractor.py`, bloco `if timeframe_val == mt5.TIMEFRAME_M1:` dentro do
laço de retry). Isso baixa muito mais dados que o bloco e esbarra no limite "Max bars in chart"
do terminal.

**Depende de:** nada. **Arquivos:** `historical_extractor.py`.

**Passos:** no laço de retry, remova o ramo especial de M1 e use para **todos** os timeframes a
chamada que hoje está no `else`:
`self.connector.get_historical_data(symbol, timeframe_val, start_dt=current_start, end_dt=block_end, bars=None)`.

**Critérios de aceite:** o bloco M1 retorna somente barras entre `current_start` e `block_end`;
nenhuma chamada usa `bars=200000`. Se o MT5 retornar vazio para períodos antigos, o log deve dizer
"sem dados no período" e não "falha".

**Armadilhas:** para históricos M1 muito antigos o terminal pode precisar baixar dados do
servidor. `copy_rates_range` retorna o que estiver disponível. Não aumente o `chunk_days_m1`
acima de 30.

**Commit:** `fix(extracao): usa copy_rates_range também para M1`

### T1.5 — Não sobrescrever o spread histórico

**Objetivo:** em `historical_extractor.py` (bloco "Calcular indicadores se solicitado"), a linha
`final_df['spread'] = symbol_info.spread` troca o spread histórico de **todas** as barras pelo
spread do momento da extração. O MT5 já retorna o spread correto por barra.

**Passos:** remova as linhas `symbol_info = self.connector.get_symbol_info(symbol)`,
`if symbol_info:` e `final_df['spread'] = symbol_info.spread`.

**Critérios de aceite:** a coluna `spread` salva é idêntica à devolvida por `copy_rates_range`.

**Commit:** `fix(extracao): preserva o spread histórico por barra`

### T1.6 — Base de tempo explícita

**Objetivo:** o MT5 devolve `time` em segundos no **horário do servidor da corretora** (na B3,
normalmente UTC−3). Hoje o valor é gravado sem nenhuma indicação disso.

**Passos:**
1. Adicione em `config_builder.DEFAULTS` a seção `("APP", OrderedDict([("time_basis", "broker")]))`
   (valores aceitos: `broker`, que é o padrão e o comportamento atual, e `utc`). Adicione a chave
   em `config/config.ini.example`.
2. Crie a tabela `_metadata(key TEXT PRIMARY KEY, value TEXT)` e grave `time_basis` na primeira
   gravação. Se a base já tiver um valor diferente do configurado, **recuse gravar** e registre um
   erro claro (misturar bases corrompe a série).
3. Se `utc`: `DatabaseManager` recebe `utc_offset_hours` (nova chave `[APP] broker_utc_offset`,
   padrão `-3`) e converte `time - offset` antes de salvar.
4. Documente em `docs/exportacao_dados.md`.

**Critérios de aceite:** o valor padrão não muda nada nas bases existentes; os testes cobrem os dois modos.

**Implementado:** conversão centralizada em `DatabaseManager._to_storage` / `_from_storage`, aplicada ao gravar
(`save_ohlcv_data`, `save_data`), ao ler (`get_last_timestamp`, `get_rows_before`) e ao apagar (`delete_data_periodo`),
de modo que extrator, retomada e atualização continuam trabalhando no horário da corretora.

### T1.7 — Nomes de tabela sem colisão

**Objetivo:** `get_table_name_for_symbol` troca tudo que não é alfanumérico por `_`, então
`WIN$N` e `WIN_N` geram a mesma tabela.

**Passos:**
1. Crie a tabela `_symbol_tables(symbol TEXT, timeframe TEXT, table_name TEXT UNIQUE, PRIMARY KEY(symbol, timeframe))`.
2. `get_table_name_for_symbol`: (a) se o par já está mapeado, retorne o nome mapeado; (b) senão,
   calcule o nome atual; se esse nome já estiver mapeado para **outro** símbolo, acrescente
   `_` + os 6 primeiros caracteres de `hashlib.sha1(symbol.encode()).hexdigest()`; (c) grave o mapeamento.
3. Migração: na inicialização, para cada tabela existente sem mapeamento, não faça nada (o
   mapeamento é criado quando o símbolo for usado). **Não renomeie tabelas existentes.**

**Critérios de aceite:** `WIN$N` e `WIN_N` geram tabelas diferentes; bases antigas continuam lendo as mesmas tabelas.

**Implementado:** a chave do mapeamento usa o timeframe **normalizado** (`1 minuto` e `1_minuto` são o mesmo),
porque o coletor em tempo real (`data_collector.py`) usa `'1_minuto'` e a interface usa `'1 minuto'`; sem isso o
mesmo símbolo ganharia duas tabelas.

### T1.8 — Relatório de qualidade dos dados

**Objetivo:** depois de cada extração, informar lacunas e inconsistências.

**Arquivos:** novo `mt5_extracao/data_quality.py` (funções puras que recebem DataFrame), testes.

**Verificações:** (1) `high < low`, `open`/`close` fora de `[low, high]`; (2) `tick_volume == 0`;
(3) `time` duplicado; (4) lacunas maiores que 1 barra **dentro do pregão** (horário configurável
em `[APP] session_start=09:00`, `session_end=18:30`; ignore fins de semana); (5) total de barras
por dia.

**Saída:** `dict` com contagens + lista das primeiras 20 ocorrências de cada tipo; o extrator grava
um resumo no log e na `_extraction_log` (coluna nova `quality_json TEXT`).

**Critérios de aceite:** testes com DataFrames sintéticos cobrindo cada verificação.

**Implementado:** `mt5_extracao/data_quality.py`; o relatório de cada bloco fica em `_extraction_log.quality_json`
(coluna criada com `ALTER TABLE` em bases antigas) e é consultado com `mt5x quality --table <tabela> [--details]`.
Horário do pregão em `[APP] session_start` / `session_end`.

---

## Fase 2 — Núcleo desacoplado e Linux funcional

### T2.1 — `mt5_backend`: MT5 local ou via ponte

**Objetivo:** um único ponto que devolve um objeto com a **mesma API** do módulo `MetaTrader5`:
no Windows, o próprio módulo; no Linux, um adaptador que chama o MT5 do Wine pela ponte RPyC.

**Depende de:** T0.1. **Arquivos:** novo `mt5_extracao/mt5_backend.py`, `tests/test_mt5_backend.py`.

**Decisões já tomadas (não mude):**
- Datas são enviadas ao MT5 como **inteiros epoch (segundos)**, tratando `datetime` sem fuso como
  UTC (`calendar.timegm`). O MT5 aceita inteiros, o que evita diferenças de fuso entre máquinas.
- No servidor, o resultado é convertido para tipos puros do Python (listas, dicts, tuplas) antes de
  voltar, porque as structs do MT5 não podem ser desserializadas no Linux (o módulo não existe lá).
- A escolha local × ponte vem de `config.ini`: `[BRIDGE] enabled = true` → ponte; senão, import local.

**Código de referência (validado contra a ponte real com um módulo MetaTrader5 falso que devolve
arrays numpy estruturados e namedtuples):**

```python
"""Acesso ao MetaTrader 5: módulo local (Windows) ou ponte RPyC (Linux/Wine)."""
import calendar
import collections
import configparser
import datetime as _dt
import threading

import numpy as np

_REMOTE_HELPER = r'''
import MetaTrader5 as _mt5
def _mt5x_encode(v):
    if hasattr(v, "dtype") and getattr(v.dtype, "names", None):
        return {"__ndarray__": True, "descr": [(n, v.dtype[n].str) for n in v.dtype.names], "rows": v.tolist()}
    if hasattr(v, "_asdict"):
        return {"__struct__": type(v).__name__, "fields": {k: _mt5x_encode(x) for k, x in v._asdict().items()}}
    if isinstance(v, (tuple, list)):
        return [_mt5x_encode(x) for x in v] if any(hasattr(x, "_asdict") for x in v) else tuple(v)
    return v
def _mt5x_call(name, args, kwargs):
    return _mt5x_encode(getattr(_mt5, name)(*args, **kwargs))
'''


def _to_epoch(v):
    if isinstance(v, _dt.datetime):
        if v.tzinfo is not None:
            v = v.astimezone(_dt.timezone.utc).replace(tzinfo=None)
        return calendar.timegm(v.timetuple())
    return v


_struct_types = {}


def _decode(v):
    if isinstance(v, dict) and v.get("__ndarray__"):
        return np.array([tuple(r) for r in v["rows"]], dtype=[tuple(d) for d in v["descr"]])
    if isinstance(v, dict) and "__struct__" in v:
        fields = {k: _decode(x) for k, x in v["fields"].items()}
        key = (v["__struct__"], tuple(fields))
        if key not in _struct_types:
            _struct_types[key] = collections.namedtuple(v["__struct__"], list(fields))
        return _struct_types[key](**fields)
    if isinstance(v, list):
        return tuple(_decode(x) for x in v)
    return v


class RemoteMT5:
    """Mesma API do módulo MetaTrader5, executada no Python do Wine via RPyC."""

    def __init__(self, host="127.0.0.1", port=18812):
        import rpyc
        self._rpyc = rpyc
        self._lock = threading.Lock()  # uma conexão RPyC não deve ser usada por várias threads ao mesmo tempo
        self._conn = rpyc.classic.connect(host, port, keepalive=True)
        self._conn._config["sync_request_timeout"] = 300
        self._conn.execute(_REMOTE_HELPER)
        self._call = self._conn.namespace["_mt5x_call"]
        self._module = self._conn.modules["MetaTrader5"]
        self._consts = {}

    def __getattr__(self, name):
        if name.startswith("_") and name != "__version__":
            raise AttributeError(name)
        if name.isupper() or name == "__version__":
            if name not in self._consts:
                with self._lock:
                    self._consts[name] = self._rpyc.classic.obtain(getattr(self._module, name))
            return self._consts[name]

        def fn(*args, **kwargs):
            args = tuple(_to_epoch(a) for a in args)
            kwargs = {k: _to_epoch(v) for k, v in kwargs.items()}
            with self._lock:
                return _decode(self._rpyc.classic.obtain(self._call(name, args, kwargs)))
        fn.__name__ = name
        return fn


_instance = None


def get_mt5(config_path="config/config.ini"):
    """Retorna o módulo MetaTrader5 (Windows) ou RemoteMT5 (Linux). None se indisponível."""
    global _instance
    if _instance is not None:
        return _instance
    cfg = configparser.ConfigParser(interpolation=None)
    cfg.read(config_path, encoding="utf-8")
    if cfg.getboolean("BRIDGE", "enabled", fallback=False):
        _instance = RemoteMT5(cfg.get("BRIDGE", "host", fallback="127.0.0.1"),
                              cfg.getint("BRIDGE", "port", fallback=18812))
    else:
        try:
            import MetaTrader5 as mt5
            _instance = mt5
        except ImportError:
            return None
    return _instance
```

**Passos:**
1. Crie `mt5_extracao/mt5_backend.py` com o código acima.
2. Crie `tests/test_mt5_backend.py`: reaproveite o padrão de `test_bridge_server_and_probe`
   (em `tests/test_bootstrap_doctor.py`) para subir `scripts/mt5_bridge_server.py` com um
   `MetaTrader5.py` falso no `PYTHONPATH` que tenha: `TIMEFRAME_M1 = 1`; `copy_rates_range` que
   faz `assert isinstance(a, int)` e devolve um `np.array` estruturado com as colunas
   `time, open, high, low, close, tick_volume, spread, real_volume`; `symbol_info` que devolve um
   `collections.namedtuple`; `last_error` que devolve `(1, "Success")`.
3. Verifique: `pd.DataFrame(r)` tem as 8 colunas com os mesmos dtypes; `symbol_info("X").spread`
   funciona; `symbol_info("X")._asdict()` funciona; `copy_rates_from_pos` que devolve `None`
   retorna `None`; `datetime` é convertido para `int`.

**Critérios de aceite:** testes passam no CI (Linux e Windows). No Windows sem ponte,
`get_mt5()` devolve o módulo `MetaTrader5`.

**Armadilhas:** não passe `numpy.datetime64` nem `pd.Timestamp` para o MT5: converta para
`datetime` antes (`ts.to_pydatetime()`). O `_decode` para `symbols_get()` com milhares de
símbolos é lento (~1 s). É aceitável, mas não chame em laço.

### T2.2 — Usar o backend em todo o código

**Objetivo:** nenhum módulo do núcleo faz `import MetaTrader5` diretamente.

**Depende de:** T2.1. **Arquivos:** `mt5_connector.py`, `historical_extractor.py`, `error_handler.py`, `security.py`, `app.py`.

**Passos:**
1. `mt5_connector.py`: substitua o bloco

   ```python
   try:
       import MetaTrader5 as mt5
   except ImportError:
       ...
       mt5 = None
   ```

   por `from mt5_extracao.mt5_backend import get_mt5` e, no `__init__` do `MT5Connector`, após
   `self.config_path = config_path`, adicione `global mt5; mt5 = get_mt5(config_path)`. O restante
   do arquivo (153 usos de `mt5.`) continua funcionando sem alterações.
2. `historical_extractor.py`: troque `import MetaTrader5 as mt5` pelas constantes do módulo
   `mt5_extracao/timeframes.py` (crie-o já nesta tarefa, com os valores numéricos oficiais):
   `TIMEFRAME_M1 = 1`, `TIMEFRAME_M5 = 5`, `TIMEFRAME_M15 = 15`, `TIMEFRAME_M30 = 30`,
   `TIMEFRAME_H1 = 16385`, `TIMEFRAME_H4 = 16388`, `TIMEFRAME_D1 = 16408`,
   `TIMEFRAME_W1 = 32769`, `TIMEFRAME_MN1 = 49153`. Use `from . import timeframes as mt5`
   para não mexer nas linhas que usam `mt5.TIMEFRAME_*`. Para `last_error`, use `self.connector`.
3. `error_handler.py` (função `check_mt5_error`) e `security.py`: troque o `import MetaTrader5 as mt5`
   local por `from mt5_extracao.mt5_backend import get_mt5; mt5 = get_mt5()` e trate `None`.
4. `app.py`: remova `import MetaTrader5 as mt5` do bloco de imports do topo e, em
   `verificar_dependencias_criticas`, troque a verificação de `MetaTrader5` por `get_mt5() is not None`.
5. Teste em Windows (CI) e no Linux com a ponte (manual, T0.3).

**Critérios de aceite:** `grep -rn "import MetaTrader5" mt5_extracao app.py` só encontra
`mt5_backend.py`; `python -c "import mt5_extracao.historical_extractor"` funciona no Linux sem MT5;
o CI fica verde.

**Armadilhas:** constantes precisam existir no objeto remoto (`RemoteMT5.__getattr__` resolve nomes
em MAIÚSCULAS). Nunca use `hasattr(mt5, 'algo')` para decidir se o MT5 está disponível: no
`RemoteMT5` todo atributo "existe". Use `mt5 is not None`.

### T2.3 — Tirar Tkinter do núcleo

**Objetivo:** `mt5_connector.py` e `error_handler.py` importam `tkinter.messagebox` no topo, então
sem interface gráfica o núcleo não importa.

**Passos:**
1. `mt5_connector.py`: remova `from tkinter import messagebox` do topo. Nas duas perguntas ao
   usuário (procure `messagebox.askquestion`), troque por um callback opcional
   `self.ask_user: Callable[[str, str], bool] | None` recebido no `__init__` (padrão `None` → responde "não").
   Em `app.py`, passe `ask_user=lambda t, m: messagebox.askyesno(t, m)`.
2. `error_handler.py`: mova `from tkinter import messagebox` para dentro das funções que mostram
   diálogos, com `try/except ImportError` → apenas logar.

**Critérios de aceite:** `python -c "import mt5_extracao.mt5_connector, mt5_extracao.error_handler"`
funciona num Python **sem** tkinter.

### T2.4 — Gestão de processos multiplataforma

**Objetivo:** trocar `tasklist`/`taskkill`/`terminal64.exe` via `subprocess` por `psutil`,
com comportamento neutro no Linux.

**Passos:** em `mt5_connector.py`, nos métodos `_is_mt5_running`, `launch_mt5_as_admin`,
`_start_mt5_if_not_running`, `_fix_ipc_error` e `is_mt5_running_as_admin`:
- Encerrar processo: `for p in psutil.process_iter(['name']): if (p.info['name'] or '').lower() == 'terminal64.exe': p.terminate()` (e depois `psutil.wait_procs(procs, timeout=10)`).
- No Linux (`os.name != 'nt'`): `launch_mt5_as_admin` e `_start_mt5_if_not_running` retornam
  `False` com log "no Linux o terminal é iniciado pela ponte (mt5.initialize)". Não tente executar `.exe`.
- `is_admin`: no Linux retorne `os.geteuid() == 0`.

**Critérios de aceite:** nenhum `subprocess.run(["tasklist"...` / `["taskkill"...` restante.

### T2.5 — `initialize()` com `windows_path` no Linux

**Objetivo:** no Linux, `[MT5] path` é um caminho do Linux (para checar existência), mas o
`mt5.initialize(path=...)` roda **dentro do Wine** e precisa de `C:\...`.

**Passos:** em `MT5Connector._load_config`, leia também `self.mt5_windows_path = config.get('MT5', 'windows_path', fallback='') or self.mt5_path`.
Em `initialize`, nas estratégias que montam `params` com `path`, use `self.mt5_windows_path`
(e `ntpath.join`/`ntpath.dirname` em vez de `os.path` para esse valor). As verificações
`os.path.exists` continuam usando `self.mt5_path`.

**Critérios de aceite:** no Linux com a ponte, `MT5Connector().initialize()` retorna `True` (validação manual).

**Implementado:** com a ponte (`RemoteMT5`), `initialize()` não verifica nem inicia o processo
`terminal64.exe` no host: o próprio `mt5.initialize(path=C:\...)` inicia o terminal dentro do Wine.
A correção de IPC (que usa `taskkill`) é pulada nesse modo. Coberto por `tests/test_linux_bridge_e2e.py`
(ponte RPyC real + MetaTrader5 falso).

### T2.6 — Teste de paridade Windows × Linux

**Objetivo:** provar que a extração pela ponte é idêntica à local.

**Passos:** script `scripts/parity_check.py` que extrai `WIN$N` M1 de um dia fixo (ex.: o último
dia útil completo) e salva em Parquet (`df.to_parquet`, requer `pyarrow`, instale só no teste).
Rode no Windows e no Linux, na mesma conta/corretora, e compare com
`pd.testing.assert_frame_equal`. Documente o resultado em `docs/validacao_instaladores.md`.

---

## Fase 3 — CLI e automação

### T3.1 — CLI `mt5x`

**Objetivo:** operar sem interface gráfica (servidores, agendamento).

**Arquivos:** novo `mt5_extracao/cli.py`; entrada `mt5x = "mt5_extracao.cli:main"` (T3.3).

**Comandos (argparse, subcomandos):**

| Comando | Faz |
|---|---|
| `mt5x doctor` | delega para `mt5_extracao.bootstrap doctor` |
| `mt5x symbols [--group "*WIN*"]` | lista símbolos do MT5 |
| `mt5x extract --symbols WIN$N,WDO$N --tf M1 --from 2024-01-01 [--to 2024-06-30] [--indicators] [--overwrite] [--workers 4]` | extração histórica (bloqueante, com barra de progresso textual) |
| `mt5x update --symbols ... --tf M1` | atualização incremental (T1.3) |
| `mt5x export --table win_n_1_minuto --format csv\|excel\|parquet --out arquivo` | usa `DataExporter` |

**Passos:** a CLI instancia `DatabaseManager`, `MT5Connector`, `IndicatorCalculator` e
`HistoricalExtractor` do mesmo jeito que `app.py` (`load_config_and_db` e a criação do extrator),
**sem Tkinter**. `extract_data` é assíncrono: passe um `finished_callback` que aciona um
`threading.Event` e aguarde com `event.wait()`. Códigos de saída: 0 sucesso, 1 alguma falha, 2 uso incorreto.

**Critérios de aceite:** `mt5x --help` e cada subcomando `--help` funcionam; teste com o provedor falso (T4.3).

**Implementado:** `mt5_extracao/cli.py` (comandos acima + `tables`), `mt5_extracao/services.py` (montagem de
banco/fonte externa/blocos/extrator compartilhada com o `app.py`), `run.sh --cli` / `run.bat --cli`.

### T3.2 — Agendamento

**Objetivo:** manter a base atualizada automaticamente.

**Passos:** comando `mt5x schedule --every 15m --symbols ... --tf M1` que **imprime** (não
instala sozinho) o comando pronto para colar:
- Linux (cron): `*/15 9-18 * * 1-5 cd <projeto> && ./run.sh --cli update ... >> logs/cron.log 2>&1`
  (acrescente em `run.sh` o repasse `--cli` → `.venv/bin/python -m mt5_extracao.cli`).
- Windows: `schtasks /Create /SC MINUTE /MO 15 /TN "MT5 Extracao Update" /TR "\"<projeto>\run.bat\" --cli update ..."`.
Documente em `docs/instalacao.md`.

### T3.3 — `pyproject.toml`

**Objetivo:** substituir `setup.py` (hoje com dependências divergentes de `requirements.txt`).

**Passos:** crie `pyproject.toml` (setuptools) com `name = "mt5-extracao"`, `requires-python = ">=3.9"`,
`dependencies` = mesmas linhas de `requirements.txt` (com os mesmos marcadores `sys_platform`),
`[project.optional-dependencies] ta = ["pandas-ta"]`, `dev = ["pytest>=7.4", "pytest-timeout>=2.2"]`,
`[project.scripts] mt5x = "mt5_extracao.cli:main"`. Apague `setup.py`. Mantenha `requirements.txt`
(usado pelos instaladores) e adicione um teste que compara as duas listas de dependências.

### T3.4 — Timeframes como enum próprio

**Objetivo:** consolidar `mt5_extracao/timeframes.py` (criado em T2.2) como fonte única: `Enum`
com nome curto (`M1`, `H1`...), valor MT5, nome legível usado nas tabelas (`"1 minuto"`...) e
minutos por barra. Substitua os mapeamentos espalhados (`MT5Connector._convert_timeframe_to_mt5`,
`get_available_timeframes`). **Não mude os nomes legíveis existentes**, pois eles compõem os nomes das tabelas.

---

## Fase 4 — Qualidade e manutenção

### T4.1 — Remover arquivos mortos e unificar pontos de entrada

**Passos:**
1. Apague: `mt5_extracao/ui_manager.py.bak`, `fix_try.py`, `mt5_diagnostico.json` (contém caminho local de um usuário).
2. Transforme em *wrappers* finos, com aviso de descontinuação:
   - `install.py` → imprime "Use install.bat (Windows) ou ./install.sh (Linux)" e chama `python -m mt5_extracao.bootstrap configure`.
   - `verificador.py`, `check_mt5_config.py`, `mt5_troubleshooter.py` → chamam `python -m mt5_extracao.bootstrap doctor`.
   - `executar_mt5.py` → executa `app.py`.
3. Mova `test_mt5_connection.py`, `test_mt5_alternative.py`, `test_historical_extraction.py` e `mt5_workaround.py` para `scripts/manual/` (exigem MT5 real; não são testes automatizados).

**Critérios de aceite:** a raiz tem só: `app.py`, `install.bat`, `install.sh`, `run.bat`, `run.sh`, wrappers, docs e configs.

### T4.2 — Logging centralizado ✅

**Objetivo:** hoje cada módulo cria `logs/` e seus próprios handlers ao ser importado, o que
duplica linhas no console e cria pastas no diretório atual.

**Passos:** crie `mt5_extracao/logging_setup.py` com `setup_logging(log_dir, level)` (um
`RotatingFileHandler` de 5 MB × 5 arquivos e um `StreamHandler`). Remova de **todos** os módulos o
bloco `if not log.handlers: ...` e o `os.makedirs("logs")`; deixe só `log = logging.getLogger(__name__)`.
Chame `setup_logging` apenas em `app.py`, na CLI e nos scripts.

**Feito:** `mt5_extracao/logging_setup.py` (`setup_logging`/`teardown_logging`, arquivo único
`logs/mt5_extracao.log` na pasta do projeto). A CLI grava INFO no arquivo e mostra no console só
avisos/erros (tudo com `-v`). Exceções mantidas de propósito: `scripts/mt5_bridge_server.py` roda no
Python do Wine sem o pacote instalado (usa `basicConfig`), e os scripts de `scripts/manual/` são
diagnósticos avulsos. Os `basicConfig` dentro de `if __name__ == "__main__"` dos módulos também ficam.

### T4.3 — Provedor MT5 falso + testes ✅

**Objetivo:** testar extrator e banco sem MT5.

**Passos:** `tests/fakes.py` com `FakeMT5` (mesma API usada pelo código: `initialize`, `shutdown`,
`last_error`, `symbols_get`, `symbol_info`, `copy_rates_range`, `copy_rates_from_pos`, constantes
`TIMEFRAME_*`) gerando barras sintéticas determinísticas (M1 das 09:00 às 18:00 em dias úteis).
Um *fixture* do pytest faz `monkeypatch` de `mt5_extracao.mt5_backend._instance = FakeMT5()`.
Escreva testes para: extração de 3 meses em blocos; retomada (T1.2); atualização (T1.3); falha
simulada num bloco.

**Critérios de aceite:** cobertura ≥ 60% em `database_manager.py`, `historical_extractor.py` e
`mt5_backend.py` (`pytest --cov`, adicione `pytest-cov` ao `requirements-dev.txt`).

### T4.4 — Documentação ✅

Atualize `docs/arquitetura.md` (diagrama com `mt5_backend`, ponte e bootstrap) e o `README.md`
(estado real das funcionalidades). Remova do README as afirmações que não forem verdade.

### T4.5 — Remover módulos "enhanced" não usados ✅

`integrated_services.py`, `enhanced_calculation_service.py`, `enhanced_indicators.py`,
`performance_optimizer.py` e `market_data_analyzer.py` somam cerca de 3 mil linhas pouco ligadas ao fluxo.
**Passos:** com `grep`, liste quem usa cada um. Remova o que não é alcançável a partir de `app.py`/CLI,
ou integre o que for útil ao `IndicatorCalculator`. Faça **um PR por módulo**.

**Resultado** (um commit por módulo):

| Módulo | Decisão | Motivo |
|---|---|---|
| `integrated_services.py` | removido | `app.py` o criava e iniciava threads de cálculo cujos resultados nada consultava |
| `enhanced_calculation_service.py` | removido | só era usado pelo `IntegratedServices` |
| `performance_optimizer.py` | removido | só importado, nunca usado |
| `enhanced_indicators.py` (+ `advanced_indicators.py`) | **mantido** | usado pela coleta em tempo real (`DataCollector`) |
| `market_data_analyzer.py` | **mantido** | API pública documentada em `docs/indicadores_avancados.md`; sem dependências internas |

---

## Fase 5 — Escala e novos dados

| ID | Resumo do que fazer | Aceite |
|---|---|---|
| T5.1 ✅ | `DataExporter`: formatos `parquet` (via `pyarrow`, opcional) e `duckdb` (arquivo `.duckdb` com uma tabela por símbolo). Dependências em `requirements-optional.txt` | Exportar 1 milhão de linhas em < 10 s |
| T5.2 ✅ | `DatabaseManager` com `db_type = postgresql`: string de conexão em `[DATABASE] url` e senha no `.env` (`DB_PASSWORD`). Upsert com `sqlalchemy.dialects.postgresql.insert`. Se a extensão TimescaleDB existir, `create_hypertable` na criação da tabela. **Registrado:** colunas de 64 bits (`time_msc`, `tick_volume`, `real_volume`) passam a `BIGINT` em tabelas novas (no PostgreSQL `INTEGER` tem 32 bits; no SQLite não muda nada) | Serviço `postgres` no CI (job "Testes PostgreSQL", `tests/test_postgresql.py`) |
| T5.3 ✅ | Ticks: `copy_ticks_range(symbol, from, to, COPY_TICKS_ALL)` em blocos de 1 dia; tabela `<símbolo>_ticks` com PK `(time_msc, seq)` — **mudança registrada:** o MT5 devolve vários ticks no mesmo milissegundo, e uma PK só em `time_msc` descartaria ticks; `seq` é a ordem dentro do milissegundo. Blocos consecutivos compartilham a borda (a ponte envia segundos inteiros); a PK evita duplicatas. Mesma `_extraction_log` | Retomada funciona como em T1.2 |
| T5.4 ✅ | Book: `market_book_add` + `market_book_get` em laço (intervalo configurável); tabela `<símbolo>_book` (`time_utc`, `time_msc`, `type`, `price`, `volume`, PK `(time_msc, type, price)`). O MT5 não informa o horário do book: usa-se o relógio do computador em UTC (`book_collector.py`) | Coleta por 1 h sem crescer memória (teste com relógio simulado: no máximo `flush_every` snapshots em memória) |
| T5.5 ✅ | `CsvExternalSource(ExternalDataSource)` (aceita também a exportação de barras do MT5, separada por tabulação): lê CSVs de uma pasta (`[FALLBACK] csv_dir`) com colunas `time,open,high,low,close,real_volume`; tipo `Csv` em `[FALLBACK] external_source_m1_type` e a fábrica em `app.py` (onde hoje escolhe `DummyExternalSource`) | Fallback M1 preenche lacuna a partir do CSV |
| T5.6 ✅ | Pastas de dados por usuário (opcional via `[APP] data_dir`: vazio, `auto` ou caminho). **Migração:** se `database/mt5_data.db` existir no projeto, continue usando-o. **Mudanças registradas:** `services.user_data_dir()` usa só a biblioteca padrão (mesmas pastas do `platformdirs`), evitando uma dependência; e caminhos relativos de config/banco passam a valer a partir da pasta do projeto, não do diretório atual (antes, `mt5x` rodado de outra pasta criava um banco vazio ali) | Instalações antigas continuam funcionando sem ação do usuário |

---

## Fase 6 — Estratégias, backtest e triagem de ativos

Objetivo: transformar a base em **ferramenta de pesquisa**. Responder, com dados e
sem promessas, "qual estratégia faz sentido em qual ativo e timeframe agora".
**Não envia ordens** (fora do escopo, ver ROADMAP). Tudo em `mt5_extracao/strategies/`,
sem MT5 e sem Tkinter (usa só o banco); testes com séries sintéticas de `tests/market_data.py`.

Pipeline: **Filtro A** (ativo apto, semanal) → **Filtro B** (oportunidade agora, diário)
→ **Filtro C** (estratégia × ativo × timeframe validada em backtest). Só o que passa
nos três aparece como "✅ apto" no relatório.

### T6.1 — Indicadores puros ✅

`strategies/indicators.py`: `sma, ema, rma, true_range, atr, rsi, adx (plus_di/minus_di/adx),
bollinger, keltner, donchian, efficiency_ratio, linreg_slope, linreg_r2, rolling_percentile,
swing_low, swing_high`. Médias de Wilder = `ewm(alpha=1/n, adjust=False)`.
**Aceite:** `tests/test_indicators.py` (valores conhecidos + teste de "sem olhar o futuro").

### T6.2 — Seis estratégias com interface comum ✅

Arquivos: `strategies/base.py` (classes `Strategy`, `StrategyInfo`, `ExitRules`, `SIGNAL_COLUMNS`),
um arquivo por estratégia, `strategies/__init__.py` com o registro `REGISTRY` e `get_strategy(chave, **params)`.

Contrato de `Strategy.gerar_sinais(df) -> DataFrame` (mesmo índice de `df`):

| Coluna | Tipo | Significado |
|---|---|---|
| `entry_long`, `entry_short` | bool | Sinal no **fechamento** da barra; o backtester entra na **abertura da próxima** |
| `exit_long`, `exit_short` | bool | Saída por sinal (executada na abertura da próxima barra) |
| `stop_long`, `stop_short` | float | Preço do stop se a entrada ocorrer a partir deste sinal |
| `target_long`, `target_short` | float/NaN | Alvo fixo em preço (NaN = usar `ExitRules.target_r`) |
| `atr` | float | ATR(14), usado no trailing e na triagem |

Regras de saída comuns ficam em `ExitRules` (`target_r`, `partial_r`, `partial_fraction`,
`breakeven_after_partial`, `trailing_atr`, `max_bars`, `eod_exit`).

| Chave | Estratégia | Regras |
|---|---|---|
| `ema_atr` | Tendência EMA + ATR | Compra no cruzamento EMA20 > EMA50 com close > EMA200; stop 2×ATR; trailing 3×ATR; sai no cruzamento contrário |
| `donchian` | Donchian / Turtle | Compra no rompimento da máxima de 20; sai no rompimento da mínima de 10; filtro ADX > 20 **ou** ATR > média(ATR, 50); stop 2×ATR |
| `bb_rsi` | Reversão BB/RSI | ADX < 20, mínima toca a banda inferior (20, 2) e RSI(2) < 10; sai na banda central; stop 1,5×ATR; máx. 10 barras |
| `orb` | Opening Range Breakout | Faixa = máx./mín. dos primeiros 30 min do dia; compra no fechamento acima da faixa; stop no lado oposto; alvo 1,5× a faixa; uma entrada por dia; **saída obrigatória no fim do dia** |
| `pullback` | Pullback em momentum | close > EMA200, ADX > 25, RSI(14) estava < 40 e vira para cima; stop abaixo da mínima de 10 barras; alvo 2R; parcial de 50% em 1R e stop no zero a zero |
| `squeeze` | Squeeze BB/Keltner | Bollinger dentro do Keltner em alguma das últimas 5 barras; rompe a banda de Bollinger a favor do momentum (close − SMA20); stop 1,5×ATR; trailing 2,5×ATR; sai quando o momentum inverte |

Vendas são simétricas. **Armadilha:** todo sinal usa apenas dados até a barra atual
(`shift(1)` nos canais de rompimento); há teste que altera o futuro e compara os sinais.

### T6.3 — Backtester ✅

`strategies/backtester.py`: `SymbolSpec` (point, tick_size, tick_value, volume_min/step/max,
spread padrão), `BacktestConfig` (capital, risco por operação = 1%, slippage em pontos,
comissão por lote por lado), `run_backtest(df, strategy, spec, config, start_index=0) -> BacktestResult`.

Regras (documente qualquer mudança):
1. Barras do MT5 são **bid**. Compra entra em `open + spread×point + slippage`; venda sai no bid.
   Spread por barra vem da coluna `spread` (pontos); se não houver, `spec.spread_points`.
2. Stop e alvo avaliados na barra; se ambos forem tocados na mesma barra, **conta o stop** (pessimista).
   Gap além do stop executa na abertura.
3. Lote = `capital × risco / (distância_do_stop / tick_size × tick_value)`, arredondado para baixo
   no `volume_step`; se ficar abaixo de `volume_min`, a operação é **pulada** e contada em `skipped_min_lot`.
4. Saídas: stop, alvo, parcial, trailing (atualizado no fechamento), tempo (`max_bars`),
   fim do dia (`eod_exit`, fecha no fechamento da última barra do dia), sinal, fim dos dados.
5. Métricas: nº de operações, taxa de acerto, profit factor, payoff, expectativa em R, lucro líquido,
   retorno %, drawdown máximo % (curva de capital fechada).

### T6.4 — Validação (Filtro C) ✅

`strategies/validation.py`:
- `walk_forward`: divide em `n_windows + 2` partes; otimiza (grade `param_grid`, objetivo = soma de R)
  em 2 partes e testa na seguinte; indicadores aquecem com os dados anteriores (`start_index`).
- `robustness`: cada parâmetro numérico × 0,8 e × 1,2; robusto se **todas** as variantes têm PF > 1.
- `monte_carlo`: 1000 reamostragens (semente fixa) dos retornos por operação → drawdown máximo no percentil 95.
- `validate(...)` → veredito com itens: PF fora da amostra > 1,3; ≥ 100 operações fora da amostra;
  > 50% das janelas positivas; robustez; DD p95 ≤ limite (padrão 20%). Grava em `_strategy_validation`
  (tabela nova, aditiva).

### T6.5 — Especificações do símbolo e leitura do banco ✅

Tabela `_symbol_specs` (símbolo, point, digits, tick_size, tick_value, volume_min/step/max,
contract_size, currency_profit, spread, updated_at) preenchida por `mt5x specs` a partir de
`symbol_info`. Sem especificação, usa-se um padrão genérico e o relatório avisa
"especificação ausente: rode mt5x specs". `DatabaseManager.load_ohlcv(símbolo, timeframe, início, fim)`.

### T6.6 — Triagem de ativos ✅

`strategies/asset_screener.py`. Configuração em `[SCREENER]` e `[STRATEGY]` (chaves com `fallback=`).

Filtro A (eliminatório; motivo em português para cada reprovação):

| Critério | Corte padrão | Chave |
|---|---|---|
| Spread / ATR(14) (medianas das últimas 100 barras) | < 10% | `max_spread_atr` |
| Liquidez (mediana do volume) | ≥ percentil 30 dos ativos analisados | `min_liquidity_percentile` |
| Barras com problema (OHLC inválido, lacunas no pregão, gaps > 5×ATR) | < 1% | `max_bad_bars` |
| Histórico | ≥ 3 anos (H4 e maiores) ou ≥ 1 ano (H1 e menores) | `min_years_daily`, `min_years_intraday` |
| Picos de spread (> 3× a média) | ≤ 2% das barras | `spike_multiple`, `max_spike_share` |
| Lote para risco de 1% com stop de 2×ATR | ≥ lote mínimo | `[STRATEGY] risk_per_trade` |

Filtro B (score 0–100): regime (ADX > 25 tendência, < 20 lateral), força (inclinação EMA50/ATR, R² de 50 barras),
volatilidade (percentil do ATR em 100 barras), custo (spread/ATR), eficiência (Kaufman),
evento (CSV `[SCREENER] events_file` com `time,symbol,impact`: evento de alto impacto nas próximas
`event_window_hours` horas bloqueia), correlação com a carteira (`[SCREENER] portfolio`, penaliza > 0,7).
Saída: `Ativo | Válido | Regime | Estratégia sugerida | Score | Observação`.

### T6.7 — CLI, relatório e GUI ✅

`mt5x strategies` (tabela-resumo + "evite no início"), `mt5x specs`, `mt5x backtest`, `mt5x validate`,
`mt5x screen`, `mt5x report` (HTML autocontido em `exports/`, matriz ativo × estratégia com
métricas e veredito). GUI: menu "Estratégias" que gera o relatório e abre no navegador.
A orquestração fica em `strategies/research.py` (sem Tkinter) e é usada pela CLI e pela GUI.
**Armadilha:** a thread de trabalho da GUI nunca chama o Tkinter; envia atualizações por uma
`queue.Queue` que a thread principal esvazia com `after()` (chamar `root.after` de outra thread
gera `RuntimeError: main thread is not in main loop`).

### T6.8 — Documentação ✅

`docs/estrategias.md` para o usuário final: o que cada filtro faz, como ler o relatório,
tabela das estratégias, lista "evite no início" e o aviso de que backtest não garante resultado futuro.

---

## Fase 7 — Interface para estudo e análise

### T7.1 — Janela principal em abas, tema e análise ✅

**Diagnóstico que motivou a tarefa** (interface anterior):

- Tudo em uma tela só, com o tema padrão do Tk, fonte fixa "Segoe UI" (não existe no Linux) e cores fixas.
- Não havia visão do que existe na base (ativo x timeframe, período, atualização).
- "Mostrar Estatísticas" lia só M1, só as últimas 1000 barras, consultava `sqlite_master` (quebrava no
  PostgreSQL) e fazia tudo na thread da interface, com gráfico de linha simples.
- `export_data` alterava o estilo global `TFrame`/`TButton`/`TLabel`, desalinhando a janela depois de aberto.
- A detecção da data mais antiga mexia em widgets a partir da thread de trabalho.
- `update_symbols_with_data` acrescentava " ✓" ao texto do símbolo, que passava a ser tratado como outro ativo.
- Ajuda > Documentação apontava para `docs/manual.html`, que não existe; a seleção não era lembrada.

**O que existe e não deve ser quebrado:**

| Arquivo | Papel |
|---|---|
| `mt5_extracao/study.py` | Núcleo (sem Tkinter): resumo do período, indicadores do gráfico, sazonalidade, agrupamento de candles, glossário |
| `DatabaseManager.data_inventory()` | Uma linha por série de barras (símbolo, timeframe, tabela, barras, início, fim); só leitura |
| `mt5_extracao/ui/theme.py` | Paleta clara/escura, estilos ttk, `Tooltip`, `card`, `scrolled_tree` |
| `mt5_extracao/ui/inventory.py` | Aba "Minha base" |
| `mt5_extracao/ui/analysis.py` | Aba "Análise" (candles + volume + IFR, sazonalidade, retornos, qualidade) |
| `mt5_extracao/ui_manager.py` | Janela principal, aba "Ativos", aba "Atividade" e os diálogos |

**Regras para mexer na interface:**

- Tkinter só em `ui_manager.py` e em `mt5_extracao/ui/`; cálculo fica em `study.py` (testável sem tela).
- Leitura do banco e do MT5 sempre por `UIManager.run_bg(trabalho, pronto)`; a thread de trabalho nunca toca em widgets.
- Nada de cor ou fonte fixa: use `ui.theme.colors` e os estilos (`Card.TFrame`, `Surface.TLabel`, `Muted.TLabel`,
  `Accent.TButton`...). `Listbox`/`Text` passam por `theme.classic()` para acompanhar o tema escuro.
- Nunca chame `ttk.Style().configure("TFrame"|"TButton"|"TLabel", ...)` dentro de um diálogo: muda o aplicativo todo.
- Preferências (tema, seleção) ficam em `config/ui_prefs.json` (não versionado); favoritos e benchmark, na tabela
  `_asset_prefs` do banco desde a T7.2 (`config/favorites.json` é a reserva sem banco).

**Verificação:** `pytest tests/test_study.py tests/test_ui_main_window.py` (no Linux sem tela:
`xvfb-run -a .venv/bin/python -m pytest tests/test_ui_main_window.py`).

**Pendências conhecidas (não fazem parte desta tarefa):** datas da extração ainda são digitadas como texto;
exportação de várias tabelas e reconexão ao MT5 ainda rodam na thread da interface; ticks e book seguem só na CLI.

### T7.2 — Tabelas de ativos, marcação em lote e bateria de backtests pela interface ✅

Pedido do dono do projeto (2026-10-13): modernizar as tabelas das abas "Ativos" e "Minha base" e rodar backtests de
vários ativos e vários robôs pela interface, em segundo plano e sem sobrecarregar o computador.

**O que foi pedido**

1. As duas tabelas com as colunas, da esquerda para a direita: Favorito (★/☆, clique alterna e grava no banco),
   Ativo, Volume, Robô Lucrativo (`🟢 +12,4%`, `🔴 Sem Lucro`, `⚪ N/A`), Status da Base (`🟢 Atualizada`,
   `🔴 Precisa de atualização`), Benchmark (`🎯 Sim`, `❌ Não`), Detalhes na Base (`M1 (6.489 barras)`) e Seleção
   (caixa por linha).
2. Ordem padrão: favoritos no topo, depois os de maior volume, depois ordem alfabética. Clique no cabeçalho ordena
   por aquela coluna, com os favoritos sempre no topo: Robô Lucrativo traz os com lucro, Status da Base os que
   precisam de atualização, Volume do maior para o menor (e o inverso no segundo clique), Benchmark os que têm.
3. Barra de ações: "Selecionar Todos" (linhas visíveis), "Deselecionar Todos" e o contador de selecionados.
4. Em "Minha base", o botão "Iniciar Backtest (N selecionados)", desabilitado enquanto nada está marcado.
5. Diálogo com todos os robôs e estratégias do catálogo, uma caixa cada, "Selecionar todos os robôs", "Limpar
   seleção" e "Executar N Backtest(s)" (séries × robôs).
6. Execução em segundo plano (`concurrent.futures`), com monitor de CPU e memória (`psutil`) que regula quantos
   testes rodam juntos; andamento na barra de status (`Executando Backtest 4/12: PETR4 + Robô (CPU: 45% | RAM: 60%)`)
   e a coluna Robô Lucrativo atualizada assim que cada teste termina.

**Registrado na entrega**

| Arquivo | Papel |
|---|---|
| `mt5_extracao/asset_table.py` (novo) | Núcleo, sem Tkinter: tabela `_asset_prefs` (favorito e benchmark), volume, resultado dos robôs por ativo, situação da base, montagem e ordenação das linhas com `pandas` |
| `mt5_extracao/robots/runner.py` (novo) | `BatchRunner` (fila em `ThreadPoolExecutor`, eventos de andamento, cancelamento) e `ResourceGovernor` (CPU e memória pelo `psutil`) |
| `mt5_extracao/ui/backtest_dialog.py` (novo) | Diálogo de escolha dos robôs |
| `mt5_extracao/ui/inventory.py` | Aba "Minha base" com as colunas novas, marcação, benchmark e a bateria |
| `mt5_extracao/ui_manager.py` | Aba "Ativos" com as colunas novas, clique na estrela e na caixa, ordenação e barra de ações |
| `mt5_extracao/ui/theme.py` | `Theme.glyphs` (texto simples quando o Tk não desenha os símbolos) e barra horizontal em `scrolled_tree` |
| `config_builder.py`, `config/config.ini.example` | `[ROBOTS] batch_max_cpu_pct` (75), `batch_max_ram_pct` (85), `batch_max_workers` (0 = núcleos menos um) |

**Decisões tomadas onde o pedido deixava em aberto (ou batia com o que já existe)**

- **"Minha base" continua com uma linha por série (ativo × timeframe).** As ações que já existiam (Analisar,
  Exportar) e o backtest precisam do timeframe. A caixa marca a série; o contador mostra os ativos e, quando
  difere, as séries. Em "Ativos" a linha é o ativo, e a caixa é a seleção que já existia (a lista da direita).
- **Volume** é a média diária dos últimos 30 dias de dados **da base** (volume real quando a corretora informa,
  senão o de ticks). Ativo sem dados na base fica com "—" e, na ordem padrão, vem em ordem alfabética depois dos
  que têm volume. Não se consulta o MT5 para o volume de todos os ativos da conta (são milhares de consultas).
- **Robô Lucrativo** segue a regra da matriz (T11.6): vale o backtest **mais recente** de cada robô em cada ativo e
  timeframe, não o melhor. Mostra o maior retorno entre os que deram lucro líquido. **Lucro em um teste não é
  aprovação** (não exige as 30 operações nem a bateria): o aviso está na dica da aba; o veredito segue no painel de
  resultados. Em "Minha base" o valor é o daquela série; em "Ativos", o do ativo em qualquer timeframe.
- **Status da Base** usa a data da última barra gravada (`study.freshness`, a mesma regra de "em dia" da T7.1), sem
  consultar o MT5. Em "Ativos", o ativo só está "Atualizada" se todas as suas séries estiverem.
- **Benchmark:** não existia no banco. Entrou como coluna `benchmark` da `_asset_prefs`, preenchida pelo botão
  "Benchmark..." de "Minha base" (texto livre; em branco desvincula). Nenhum cálculo usa o benchmark ainda.
- **Favoritos** saíram de `config/favorites.json` para a tabela `_asset_prefs`. Na primeira abertura os do arquivo
  são levados para o banco (o arquivo fica onde está e segue como reserva quando não há banco).
- **Números com vírgula** (`+12,4%`), como no resto do aplicativo, e não com ponto como no exemplo do pedido.
- **Sem CustomTkinter:** o pedido cita "CustomTkinter / Tkinter"; o projeto usa `ttk` com tema próprio e assim
  ficou. O `Treeview` não tem caixa de seleção nem cor por célula: estrela e caixa são texto clicável, e a estrela
  não fica amarela.
- **Threads, não processos:** os backtests gravam no mesmo banco e usam o catálogo carregado; um teste de
  estratégia Python leva centésimos de segundo (T11.5). Robôs MQL5 rodam **um por vez** (o MT5 não abre duas vezes
  a mesma instalação) e precisam do terminal fechado: a interface pergunta antes de fechá-lo e, com "Não", testa só
  as estratégias Python.
- **Regulagem:** começa com um teste; a cada leitura (no mínimo 0,25 s entre elas) sobe um se a CPU estiver 15
  pontos abaixo do teto e desce um se a CPU ou a memória passarem do teto. Nunca menos que um. O teto vale para a
  decisão de **começar** mais um teste: um teste já em andamento não é interrompido.
- **Tk sem Xft:** o Python deste host (distribuição do `uv`) traz um Tk que só enxerga as fontes antigas do X11 e
  não desenha emojis, estrela nem caixa. `Theme.glyphs` detecta isso (`tk::pkgconfig get fontsystem` = `x11`) e
  troca por texto: `*`/`·`, `[x]`/`[ ]` e os rótulos sem o emoji ("Sem Lucro", "Atualizada", "Sim").

**Conferido no host (Linux):** 14 testes do núcleo (`tests/test_asset_table.py`, `tests/test_robots_runner.py`, um
deles com estratégias reais, SQLite e o `psutil`) e 5 testes novos da janela (`tests/test_ui_main_window.py`): clique
na estrela e na caixa pelas coordenadas da célula, migração dos favoritos, botão que acompanha a marcação, diálogo,
bateria em segundo plano, benchmark e o modo de texto simples. Telas vistas em tela virtual (1300×780), **no modo de texto simples**.

**Não conferido:**

- Os símbolos (★, ☑, 🟢, 🔴, 🎯) desenhados na tela: o Tk do host não os desenha. Fica para um Tk com Xft ou o Windows.
- Robô MQL5 pela bateria da interface com o MT5 real (fechar o terminal, testar, religar a ponte): só com dublê.
- A regulagem com o computador de fato carregado: testada com leituras simuladas.
- Conta com milhares de ativos: o tempo de redesenho da tabela a cada clique não foi medido.
- Windows: checklist em [validacao_instaladores.md](validacao_instaladores.md).

**Verificação:** `pytest tests/test_asset_table.py tests/test_robots_runner.py tests/test_ui_main_window.py`.

---

## Fase 8 — Gestão de estratégias e robôs

Objetivo: um lugar para **importar, avaliar, testar, aprovar e colocar para operar** robôs. O catálogo
junta dois tipos: robôs MQL5 (`.mq5`/`.ex5` + presets `.set`, como o HADOUKEN v7 do repositório
`projeto-indicadores-mt5`) e as estratégias Python da Fase 6. Guia do usuário: [robos.md](robos.md).

**Decisões registradas (2026-10-12):**

| Tema | Decisão |
|---|---|
| O que é "robô" | MQL5 e Python no mesmo catálogo; cada card diz o tipo e o que está disponível |
| Tempo real | O aplicativo inicia o robô no MT5, em demo e em conta real (real com as travas abaixo) |
| HADOUKEN | Nenhum código MQL5 é copiado para este repositório: o app lê robôs das pastas de `[ROBOTS] library_dirs` |
| Backtest de MQL5 | Strategy Tester do MT5 disparado pelo app; Monte Carlo e checklist rodam aqui |

**Princípio de segurança (vale para todas as tarefas da fase):** o Python **nunca** envia ordem. Quem opera é
o robô MQL5 dentro do MT5, pela camada `Safety/`. O app instala, configura, inicia, monitora (somente leitura)
e para (kill switch). `tests/test_no_order_send.py` (criado na T8.1) falha se `order_send` aparecer em `mt5_extracao/`.

| Destino | Exigido para iniciar |
|---|---|
| Demo | Compilado sem erros + bateria estática aprovada + bateria estatística aprovada |
| Real | Tudo acima + `[ROBOTS] allow_real = true` + `min_demo_days` (padrão 20) dias em demo com resultado dentro do esperado + risco do preset ≤ `max_real_risk_pct` (padrão 1%) + confirmação digitando o número da conta |

Demo ou real vem de `MT5Connector.account_summary()["demo"]`.

**Fatos que condicionam a fase:**

- O HADOUKEN v7 ainda não foi compilado no MetaEditor (PR #1 do outro repositório, rascunho). Até compilar, o
  card fica em "não compilado" e nada além disso é liberado.
- O v7 é um painel de operação, sem entrada automática. Estratégia automática precisa chamar `TryEnter()` (T8.9).
- O MT5 não abre uma segunda instância da mesma instalação. Rodar o Strategy Tester ou iniciar um robô pelo app
  exige fechar o terminal (e a ponte) ou usar uma segunda cópia em modo `/portable`. **Não provado no Wine**: a
  T8.4 começa provando isso à mão; se falhar, a T8.5 passa a "importar o relatório gerado no MT5".

**Arquitetura:**

```
mt5_extracao/robots/            núcleo, sem Tkinter (entra em CORE_MODULES de tests/test_core_decoupling.py)
  catalog.py     Robot (dataclass); fontes: strategies.REGISTRY + pastas MQL5; estágio do ciclo de vida
  mql.py         lê #property, input (grupo, tipo, padrão, comentário), .set, #include, #import
  risk.py        classificação de risco com motivos (Baixo / Moderado / Alto / Não avaliado)
  store.py       tabelas novas (aditivas): _robots, _robot_runs, _robot_checks
  backtest.py    Python: strategies.run_backtest · MQL5: lê relatório + CSV de trades
  battery.py     bateria de segurança -> veredito por item, com motivo e o que fazer
  mt5_tools.py   pasta de dados, instalar arquivos, compilar, ini do tester/startup, kill switch
  live.py        travas de demo/real, início, monitoramento somente leitura
mt5_extracao/ui/robots.py        aba "Robôs": grade de cards, filtros, importação
mt5_extracao/ui/robot_detail.py  painel do robô (abre ao clicar no card)
```

**Reaproveitar, não reescrever:** `StrategyInfo` (`strategies/base.py`); `run_backtest`, `compute_metrics`, `Trade`
(`strategies/backtester.py`); `validate`, `walk_forward`, `robustness`, `monte_carlo` (`strategies/validation.py`);
`load_data`, `backtest_config`, `criteria` (`strategies/research.py`); `load_spec` (`strategies/specs.py`);
`Theme`, `card`, `Tooltip`, `scrolled_tree`, `fmt_num` (`ui/theme.py`); `UIManager.run_bg`/`call_in_ui`;
`MT5Installation`, `installation_from_path` (`bootstrap/mt5_locator.py`); `linux_to_wine_path`,
`wine_to_linux_path` (`bootstrap/paths.py`). Do HADOUKEN, só contratos de arquivo: `HDK_trades_<magic>.csv`
(separador `;`), `HDK_KILL.txt` em `Common\Files` e `Presets/*.set`.

**Configuração nova** (em `DEFAULTS` e em `config/config.ini.example`, na tarefa que usar cada chave):
`[ROBOTS] library_dirs`, `metaeditor_path`, `tester_model`, `allow_real = false`, `min_demo_days = 20`,
`max_real_risk_pct = 1.0`.

### T8.0 — Plano e mudança de escopo ✅

Este texto, a linha F8 do ROADMAP, a reescrita de "Fora do escopo" e `docs/robos.md`.

### T8.1 — Catálogo de robôs ✅

**Registrado na entrega:** conferido com o HADOUKEN real (commit `b3a4bef` do PR #1): versão 7.00, 6 grupos de
parâmetros, 3 presets com risco Baixo/Moderado/Alto. Quando o robô usa um perfil nomeado (`InpProfile`), os valores
de risco ficam dentro do código MQL5; sem um `robot.json`, a classe vem do **nome** do perfil (conserv/moder/agress).
`store.py` cria só `_robots`; `_robot_runs` (T8.3) e `_robot_checks` (T8.6) ficam para quem as usa.
Biblioteca de exemplo dos testes: `tests/robots_library/`.

- **Arquivos:** `mt5_extracao/robots/{__init__,catalog,mql,risk,store}.py`, `cli.py` (`mt5x robots list|import`),
  `bootstrap/config_builder.py`, `config/config.ini.example`, testes.
- **Passos:** (1) `mql.py`: ler `.mq5` em UTF-8 (com ou sem BOM) e UTF-16, extrair `#property version/description`,
  `input`/`sinput` com grupo, tipo, padrão e comentário, `#include`, `#import`; ler `.set` (`chave=valor`, `;` comenta).
  (2) `catalog.py`: `Robot` com chave estável, tipo (`mql5`/`python`), nome, versão, regime, timeframes, arquivos,
  inputs, presets, estágio; robôs Python vêm de `REGISTRY`; MQL5 de `library_dirs` (pasta `Experts/`) ou de um
  arquivo importado; `robot.json` ao lado do EA, se existir, tem prioridade sobre a heurística.
  (3) `risk.py`: classe e motivos a partir de inputs e preset (stop obrigatório, risco por trade, limite diário,
  drawdown, preço médio/martingale/grid); só `.ex5` = "Não avaliado". (4) `store.py`: tabelas aditivas e leitura/gravação.
  (5) CLI. (6) `test_no_order_send.py`.
- **Critérios de aceite:** a pasta do HADOUKEN gera um card com versão 7.00, 6 grupos de inputs e 3 presets; os três
  presets recebem classes de risco coerentes com o perfil; bases antigas abrem sem erro; `robots/*` sem Tkinter.
- **Armadilhas:** presets guardam enums como número (`InpProfile=1`); arquivos legados em UTF-16.

### T8.2 — Aba "Robôs" ✅

**Registrado na entrega:** o painel do robô fica ao lado da grade (mesma aba), não numa janela à parte. Os cards das
estratégias Python já mostram a melhor validação gravada por `mt5x validate` (`catalog.attach_validations`) e passam
a "Testado"; a mini-curva de capital depende de `_robot_runs` e fica para a T8.3. Pastas adicionadas pela interface
são gravadas em `_robots` (tipo `library`), para não reescrever o `config.ini` do usuário. O caminho da estratégia
Python tem 3 estágios (Importado → Testado → Bateria): ela não compila nem opera. Capturas conferidas nos dois temas
com o HADOUKEN real em display virtual.

- **Arquivos:** `ui/robots.py`, `ui/robot_detail.py`, `ui_manager.py` (aba e menu Exibir), `tests/test_ui_main_window.py`.
- **Card:** nome, versão e selo do tipo; regime e timeframes; classe de risco + motivo curto; estatísticas do último
  teste (profit factor, acerto, expectativa, drawdown máximo, nº de trades) e mini-curva de capital; trilha do estágio
  (Importado → Compilado → Testado → Bateria → Demo → Real). Estado sempre em texto + ícone, nunca só cor.
- **Barra superior:** Importar robô ▾ (arquivo, pasta, reler a biblioteca), busca e filtros (tipo, regime, risco, estágio).
- **Painel (clique no card):** abas Visão geral, Backtest, Bateria de segurança e Tempo real; nesta tarefa só a
  primeira tem conteúdo, as outras dizem o que falta e em qual tarefa entram.
- **Regras:** as da Fase 7 (tema, `run_bg`, nada de cor ou fonte fixa).

### T8.3 — Backtest pelo card (Python) ✅

**Registrado na entrega:** `_robot_runs` guarda métricas e a curva de capital já reduzida (até 240 pontos, mantendo
os extremos de cada trecho, para não esconder o pior drawdown). No card, a validação tem prioridade sobre o backtest
(`Robot.headline`): backtest isolado não aprova nem reprova, por isso aparece como "Último backtest", sem veredito.
A tabela de operações do backtest não entrou no painel (o `mt5x backtest --trades-out` já exporta); fica como melhoria.

`robots/backtest.py` chama `research.load_data` + `run_backtest`, grava em `_robot_runs` (métricas e curva de capital)
e a aba Backtest mostra curva, métricas e trades. O card passa a mostrar as estatísticas e o estágio "Testado".

### T8.4 — Ferramentas MT5 ✅

**Prova manual (2026-10-12, Wine 11.17, MT5 em modo portátil no prefixo do instalador):**

| Prova | Resultado |
|---|---|
| Compilar pelo MetaEditor | ✅ gera o `.ex5` e o log UTF-16; erros e avisos vêm como `arquivo(linha,coluna) : error N: texto` e a última linha é `Result: N errors, M warnings` |
| Caminho com espaço | ⚠️ só funciona com as aspas depois dos dois-pontos (`/compile:"C:\..."`). O `wine` não repassa o argumento assim, então a linha de comando vai num `.bat` rodado por `wine cmd /c` |
| Código de saída | ⚠️ invertido: 1 quando compila, 0 quando falha (ou quando não entende o caminho). O resultado vem do log |
| Abrir o terminal com `/config:` | ✅ `terminal64.exe /portable /config:"C:\x.ini"` com `[Tester]` e `ShutdownTerminal=1` rodou o Strategy Tester (EURUSD H1, 10 dias), gravou o relatório `.htm` na pasta de dados e fechou sozinho em 12 s |

Consequências: a T8.5 pode disparar o Strategy Tester pelo app (não precisa cair para "importar o relatório"),
sempre com `/portable` no Wine (sem ele o terminal abre uma pasta de dados vazia, sem conta) e com o terminal
e a ponte fechados. A segunda instância em paralelo não foi testada.

**Registrado na entrega:** `mt5x robots install <robô>` copia e `mt5x robots compile <robô>` copia e compila; a
compilação aprovada grava o estágio "Compilado" em `_robots` (a biblioteca do usuário não recebe o `.ex5`).
Presets que já existem no MT5 com outro conteúdo são mantidos, salvo `--overwrite-presets`. Sem o MT5 conectado,
a pasta de dados vem de `origin.txt` (pasta do usuário) ou da própria instalação. Chave nova:
`[ROBOTS] metaeditor_path`. Testes em `tests/test_robots_mt5_tools.py` com um MetaEditor falso; a compilação
real das duas amostras de `tests/robots_library` foi conferida à mão. Não validado no Windows.

`robots/mt5_tools.py`: localizar a pasta de dados (`terminal_info().data_path`) e o MetaEditor; copiar o EA, seus
includes e presets para `MQL5/`; compilar (`MetaEditor64.exe /compile:<arquivo> /log`, pelo Wine no Linux) e ler o log
(UTF-16) em erros e avisos. Os executáveis entram por função injetada, para testar sem MT5. **Primeiro passo:**
prova manual, no Wine do usuário, de compilar e de abrir o terminal com `/config:`; registre o resultado aqui.

### T8.5 — Backtest MQL5 ✅

**Registrado na entrega:**

- `mt5x robots backtest <robô MQL5> --symbol X --tf H1 [--from] [--to] [--preset P] [--param nome=valor]` gera o
  `.ini` e o `.set` (UTF-16), roda `terminal64.exe /config:` e grava a execução em `_robot_runs`
  (`source = "strategy tester"`). O robô passa a "Testado". Sem `--from`/`--to`: os últimos 365 dias.
- **Diferença em relação ao texto abaixo:** o app **não** fecha o MT5 por conta própria (pode haver robô operando).
  Com o terminal aberto o comando para e explica; `--close-terminal` para a ponte, fecha o terminal, testa e
  religa a ponte se ela estava ativa.
- As operações vêm da tabela de negócios do relatório `.htm`, lida pela forma das linhas (13 colunas, tipo e
  direção em inglês), porque os títulos mudam com o idioma do terminal. As métricas são calculadas aqui, com
  resultado = lucro + swap + comissão. No teste real (Moving Average, EURUSD H1, 510 operações) bateram com as do
  MT5: resultado −860,47, profit factor 0,80, acerto 21,76%, rebaixamento do saldo 10,62%.
- Contrato do HADOUKEN, conferido no fonte do v7 (`ExportTradesCsv`): `Common\Files\HDK_trades_<magic>.csv`, ANSI,
  separador `;`, colunas `time;symbol;type;volume;result`, gravado no `OnTester` só com `InpExportTrades = true`.
  Se o robô tem esse parâmetro, o teste o liga; o CSV antigo é apagado antes e, se o novo existir, as operações
  vêm dele. Validado de ponta a ponta com um EA de sonda que grava o mesmo CSV (185 operações, soma igual à do
  relatório). **Repetido com o HADOUKEN v7 (2026-10-12):** compilou sem erros nem avisos (MT5 build 6258 no Wine) e
  rodou no Strategy Tester (EURUSD H1, 2025-10-03 a 2026-09-30, ticks reais, preset `HDK_Conservador`): 0 operações,
  porque o v7 é um painel sem entrada automática. O teste levou cerca de uma hora (o robô usa temporizador de
  500 ms). A leitura do CSV do `OnTester` com operações de verdade ficou conferida pelos robôs da T8.9.
- Sem risco inicial por operação não há expectativa em R: `expectancy_r` fica vazio e `expectancy` traz o resultado
  médio em dinheiro. `bars` fica 0 (o relatório só traz esse número em campo traduzido).
- Depósito do teste: `[STRATEGY] initial_equity`. Chave nova: `[ROBOTS] tester_model` (padrão 1, OHLC de 1 minuto).
- O relatório completo e os gráficos ficam na pasta de dados do MT5 (`mt5x_<robô>.htm`), trocados a cada teste.
- O painel do robô mostra os comandos e o resumo do último teste; o botão de rodar pelo card não entrou.
- Não validado no Windows nem com o terminal aberto de verdade (`--close-terminal` só com processos simulados).
- **Defeito achado em 2026-10-12, com o MT5 aberto de verdade, e corrigido em PR próprio:** no Wine 11.17 o
  psutil mostra o terminal com o nome de processo `main` e o executável `wine-preloader`; só o primeiro item da
  linha de comando traz `terminal64.exe`. `terminal_running()` devolvia falso, o backtest tentava abrir uma
  segunda instância e terminava em "não gerou o relatório", em vez de parar e explicar. `close_terminal()` e
  `MT5Connector._kill_terminal_processes` tinham o mesmo defeito (não achariam o processo). A detecção agora é
  `paths.is_terminal_process(nome, linha de comando)`. Conferido: com o MT5 aberto, `terminal_running()` devolve
  verdadeiro. **Ainda não conferido:** fechar um terminal real com `--close-terminal`.

Gerar o `.ini` do tester (`[Tester] Expert, ExpertParameters, Symbol, Period, Model, FromDate, ToDate, Deposit,
Report, ReplaceReport=1, ShutdownTerminal=1`), parar a ponte e o terminal, rodar, religar; ler o relatório e
`HDK_trades_<magic>.csv`. Plano B (se a T8.4 mostrar que não funciona no Wine): importar relatório e CSV gerados à mão.

### T8.6 — Bateria de segurança ✅

**Registrado na entrega:**

- `robots/battery.py` e `mt5x robots battery <robô> [--preset P]`: cada item com ✓ / ⚠ / ✗, o motivo e o que fazer;
  código de saída 1 se reprovar. O resultado fica em `_robot_checks` (tabela nova) e aparece na aba Bateria do painel.
- **Regra de aprovação:** nenhum ✗ (avisos não reprovam). Vale a bateria **mais recente**: aprovada, o robô passa a
  "Bateria"; uma reprovação posterior revoga (o estágio da bateria não é gravado em `_robots`).
- **Robô só com `.ex5`:** estática "não avaliável". Interpretei a frase da tabela abaixo como: passa para demo se a
  estatística aprovar (`approved`), mas `allows_real` fica falso para sempre.
- A estatística roda sobre as operações do backtest mais recente do robô. Para isso `_robot_runs` ganhou a coluna
  `trades_json` (aditiva, criada por `ALTER TABLE` em bases antigas); execuções anteriores pedem um novo backtest.
- **Diferenças em relação à tabela abaixo:**
  - *Fora da amostra:* estratégia Python usa a validação walk-forward gravada (`mt5x validate`). Robô MQL5 não tem
    otimização aqui, então o item é "o resultado se mantém no fim do período" (profit factor > 1 nos 30% finais).
  - *Robustez ±20%:* Python usa a validação; em MQL5 fica ⚠ "não avaliado" (exigiria repetir o Strategy Tester para
    cada parâmetro). Fica como melhoria.
  - *Estresse de custo:* um spread a mais por operação (spread × valor do ponto × volume, de `_symbol_specs`); sem a
    especificação do ativo, ⚠ "não avaliado".
  - *Ordens fora da `Safety/`:* robô que envia ordem direto e não tem camada de segurança é reprovado; robô que não
    envia ordem nenhuma (painel) recebe aviso. A expressão de envio de ordem passou para `mql.ORDER_CALL`, usada
    também pela auditoria.
- Limiares fixos no código: 200 operações, ruína ≤ 1% das simulações, aviso a partir de 10 perdas seguidas. Do
  `config.ini`: `[STRATEGY] min_profit_factor` e `max_drawdown`, e a chave nova `[ROBOTS] max_real_risk_pct`.
- Não rodei a bateria com o HADOUKEN v7 (ele ainda não compila).

| Grupo | Itens | Fonte |
|---|---|---|
| Estática | compila sem erros; encoding; stop obrigatório; sem martingale/grid/preço médio; toda ordem passa pela `Safety/` (sem `OrderSend`/`CTrade` solto); sem `#import` de DLL; magic exclusivo; risco por trade, limite diário e drawdown do preset dentro dos tetos | `mql.py` |
| Estatística | ≥ 200 trades; PF > 1,3; expectativa > 0 com custos; drawdown Monte Carlo p95/p99 ≤ limite; chance de ruína; fora da amostra; robustez ±20%; estresse de custo (spread ×2); maior sequência de perdas | `validation.py` + trades |
| Operacional (T8.8) | dias em demo; desvio demo × backtest; kill switch testado; limite diário respeitado | `live.py` |

Cada item devolve ✓ / ⚠ / ✗ com o motivo e o que fazer. Robô só com `.ex5`: estática "não avaliável", não libera conta real.

### T8.7 — Tempo real em demo ✅

**Estado: implementada e testada apenas com terminal, conta e MT5 simulados** (decisão do dono do projeto em
2026-10-12). Nenhum robô foi iniciado em conta alguma. Antes de marcar como concluída, falta provar com o MT5 real,
em conta demo:

1. que `terminal64.exe /portable /config:` com `[StartUp] Expert=...` coloca o robô no gráfico e que
   `[Experts] Enabled=1`, `AllowLiveTrading=1`, `AllowDllImport=0` são as chaves certas (vieram da documentação);
2. que `[Common] Login` e `Server` mantêm a conta conferida (sem senha no `.ini`, usando a salva no terminal);
3. que `start "" ...` dentro do `.bat` deixa o terminal aberto no Wine depois que o `wine cmd /c` retorna;
4. que o HADOUKEN para ao encontrar `Common\Files\HDK_KILL.txt` (conferido só no fonte: `CheckKillSwitch`);
5. que a ponte religada enxerga o terminal reiniciado, para o `monitor`.

**Registrado na entrega:**

- `robots/live.py` e `mt5x robots start <robô> --symbol X --tf M5 [--preset P] --close-terminal`,
  `mt5x robots monitor <robô>` e `mt5x robots stop [--release] [--close-terminal]`.
- **Travas para demo** (todas mostradas, com o que fazer): robô MQL5; `.ex5` na pasta do MT5; bateria mais recente
  aprovada **e do mesmo preset** que será usado; conta conectada e de demonstração; PARAR TUDO desligado.
- **Conta real é sempre recusada** aqui, com o número e o servidor da conta na mensagem. O `.ini` fixa o login e o
  servidor conferidos, para o robô não subir em outra conta.
- Para saber se a conta é demo o terminal precisa estar aberto; para o robô entrar no gráfico ele precisa ser
  reiniciado pelo app. Por isso o `start` exige `--close-terminal` como consentimento: sem a opção ele mostra as
  travas e não mexe em nada.
- `monitor` lê posições e negócios pelo magic number (somente leitura): abertas, sem stop, resultado aberto e
  fechado desde o início; avisa se a conta conectada não é a do início.
- `stop` grava `HDK_KILL.txt` e **não fecha posições** (o Python não envia ordens). Robô sem a camada HADOUKEN não
  obedece ao arquivo: o comando diz isso e oferece `--close-terminal`. `stop --release` remove o arquivo.
- O estado do início fica em `_robots.meta_json` (`live`); o estágio "Demo" volta ao anterior depois do `stop`.
- Só CLI: a aba "Tempo real" do painel mostra os comandos.

`robots/live.py`: travas da tabela acima; início pelo `.ini` de inicialização (`[StartUp] Expert=...`); posições e
resultado por magic com `positions_get`/`history_deals_get` (somente leitura); **PARAR TUDO** grava `HDK_KILL.txt`
em `Common\Files`. Recusa com mensagem clara se a conta conectada não for demo.

**Tentativa de validação no host (2026-10-12), com autorização do dono do projeto:** a conta do terminal é de
demonstração (MetaQuotes-Demo). **Nenhum robô foi iniciado**, porque nenhum passa na trava "bateria aprovada":
o `ExemploCruzamento` do SDK (EURUSD H1, 119 operações, profit factor 0,87), o HADOUKEN v7 (painel, 0 operações) e
os três robôs da T8.9 levados à bateria foram reprovados. A trava não foi contornada. Os cinco itens acima
continuam sem prova; a T8.7 só anda quando houver um robô aprovado. A `mt5x-safety` também obedece ao
`HDK_KILL.txt` (`CHDKRiskGuard`), então um robô do SDK aprovado serve para provar o item 4.

**Validação da mecânica em demo (2026-10-12/13, host Linux, MT5 build 6258 no Wine, conta MetaQuotes-Demo), pedida
pelo dono do projeto.** Como nenhum robô tem bateria aprovada, o teste foi feito por um script à parte, rodado pelo
dono, que dispensa **só** a trava "bateria aprovada" e mantém as outras (robô compilado, conta demo, PARAR TUDO
desligado). O `mt5x robots start` não mudou e continua recusando. Robô: `HDK_EmaAtr` (T8.9), EURUSD H1, preset
conservador (0,25% por operação).

| Item | Resultado | Evidência |
|---|---|---|
| 1. `[StartUp] Expert=...` põe o robô no gráfico; chaves de `[Experts]` | ✅ | log do terminal: `successfully initialized from start config`, `5 inputs read from expert ... set file ...HDK_EmaAtr_Conservador.set`, `expert HDK_EmaAtr (EURUSD,H1) loaded successfully` |
| 2. `[Common] Login` e `Server` mantêm a conta | ✅ | `authorized on MetaQuotes-Demo`; pela ponte, a mesma conta, de demonstração |
| 3. O terminal fica aberto depois que o comando volta | ✅ | processo vivo minutos depois; o comando voltou em menos de 1 s |
| 4. O robô para com `Common\Files\HDK_KILL.txt` | ✅ | `mt5x robots stop` às 23:59:56; log do robô às 23:59:57: `BLOQUEADO: kill switch acionado` |
| 5. A ponte religada enxerga o terminal reiniciado | ✅ | `mt5x robots monitor hdk_emaatr`: 0 posições, 0 operações |

**Defeito achado e corrigido nesta validação:** na primeira tentativa o terminal abriu sem o robô, com
`cannot load config "...mt5x_startup.ini""` no log. No Wine o programa abria o terminal com `start`, que reescreve
as aspas de `/config:"C:\...ini"`. Agora `spawn_windows_command` grava a linha original num `.bat` de nome fixo e
não espera por ele. Os testes com terminal simulado não pegavam isso.

**O que não ficou provado e o que foi visto de novo:**

- **Nenhuma operação aconteceu** (não houve sinal no intervalo). Ordem de verdade, aviso de operação do robô
  (T11.4) e `monitor` com posição aberta continuam sem prova com o MT5 real.
- O `start` grava o robô como iniciado sem conferir se o terminal carregou o arquivo de início. Na tentativa que
  falhou o programa disse "iniciado" e o robô não estava no gráfico. **Falta** ler o log do terminal depois de abrir.
- Depois do `stop` o robô continua no gráfico, bloqueado; para tirá-lo é preciso removê-lo à mão. **Não há comando
  para isso.**
- **Correção (2026-10-13):** eu tinha escrito aqui que o robô ficava no perfil e voltava quando o terminal
  reabrisse. Não é o que acontece quando o programa reinicia o terminal: ao reabri-lo com outro arquivo de início
  (para carregar o `HDK_AccountGuardian`), só o robô desse arquivo foi carregado e o `HDK_EmaAtr` **sumiu do
  gráfico** (o perfil salvo tinha o gráfico EURUSD H1 sem robô). Consequências: o arquivo de início carrega **um**
  robô por vez, e cada `start` do programa derruba o robô anterior sem avisar. Causa provável, não confirmada: o
  programa encerra o terminal à força e o perfil não é salvo com o robô. **Falta** tratar isso (fechar o terminal
  de forma limpa, ou avisar e recusar quando já houver um robô iniciado) antes de operar com mais de um robô.
- Só no Linux. O caminho do Windows (`Popen` direto, sem `.bat`) não mudou e não foi validado.
- A trava da bateria não foi exercitada com um robô aprovado, porque não existe um.

### T8.8 — Tempo real em conta real

Bateria operacional, `allow_real`, `min_demo_days`, `max_real_risk_pct` e confirmação digitando o número da conta.
É a tarefa de maior risco e a última da fase.

### T8.9 — Robôs de atuação

No repositório HADOUKEN: módulo de sinais para cada uma das seis estratégias chamando `TryEnter()`, e um `robot.json`
por robô. Aqui: comparar os trades do Strategy Tester com os do backtester Python no mesmo período.

**Registrado (2026-10-12), parcial:** feito no repositório HADOUKEN (`projeto-indicadores-mt5`, branch
`tarefa/T8.9-estrategias`, PR #2 em rascunho): motor comum (`Strategies/HDK_StrategyRobot.mqh`) com as regras do
backtester Python, indicadores com as mesmas fórmulas (`HDK_StrategyMath.mqh`) e seis robôs em
`Experts/HADOUKEN/Estrategias/` (`HDK_Donchian`, `HDK_EmaAtr`, `HDK_BbRsi`, `HDK_Orb`, `HDK_Pullback`,
`HDK_Squeeze`), cada um com `robot.json` (`parity_with`) e preset. `ClosePosition` da camada de segurança ganhou um
volume opcional, para a saída parcial; a `mt5x-safety` ainda não tem essa mudança.

Os seis compilam sem erros. Paridade no host (EURUSD, "cada tick", cerca de 13 meses):

| Robô | Operações Python × MQL5 | Casadas | Pares a até 5% | Diferença sobre o giro | Mediana MQL5/Python |
|---|---|---|---|---|---|
| `HDK_EmaAtr` (H1) | 70 × 70 | 97,1% | 86,8% | 1,7% | 0,997 |
| `HDK_Donchian` (H4) | 47 × 46 | 97,9% | 78,3% | 5,7% | 0,982 |
| `HDK_BbRsi` (H1) | 188 × 185 | 96,3% | 74,0% | 2,6% | 0,978 |
| `HDK_Squeeze` (H1) | 173 × 172 | 99,4% | 79,1% | 2,2% | 0,992 |
| `HDK_Pullback` (H1) | 76 × 73 | 88,2% | 92,5% | 2,1% | 0,987 |
| `HDK_Orb` (M15) | 257 × 239 | 91,8% | 36,0% | 1,2% | 0,941 |

**Nenhum cumpre o critério** (que não foi afrouxado): as operações coincidem, o valor não, e o MQL5 rende menos
em todos. A causa conhecida é a T10.12; a parte que não vem dela não foi medida. Bateria com ticks reais
(2024-10-01 a 2026-09-30, preset Conservador): `HDK_Donchian` 81 operações e profit factor 1,19; `HDK_BbRsi` 128 e
0,74; `HDK_Squeeze` 72 e 0,51. **Todos reprovados.** Detalhes e lacunas em
`Documentation/Guides/ROBOS_DE_ESTRATEGIA.md` daquele repositório. **Falta:** achar a causa das operações sem par
no Pullback e no ORB, medir o efeito do custo (T10.12) e testar em ativos da B3.

**Paridade repetida (2026-10-13), depois da `Safety/` 7.1 e da correção do `HDK_RiskGuard`:** o lado MQL5 dos seis
robôs deu **exatamente os mesmos números** da tabela acima (mesmas operações e mesmo resultado em todos), ou seja,
as mudanças na camada de segurança não alteraram o comportamento dos robôs. O lado Python mudou porque passou a
cobrar swap (T10.12), e a distância diminuiu um pouco em cinco dos seis:

| Robô | Casadas | Pares a até 5% | Diferença sobre o giro | Mediana MQL5/Python |
|---|---|---|---|---|
| `HDK_EmaAtr` (H1) | 97,1% | 92,6% | 1,3% | 0,997 |
| `HDK_Donchian` (H4) | 97,9% | 89,1% | 4,9% | 0,984 |
| `HDK_BbRsi` (H1) | 96,3% | 78,5% | 2,4% | 0,979 |
| `HDK_Squeeze` (H1) | 99,4% | 86,6% | 1,8% | 0,995 |
| `HDK_Pullback` (H1) | 88,2% | 94,0% | 2,0% | 0,987 |
| `HDK_Orb` (M15) | 91,8% | 36,0% | 1,2% | 0,941 |

Continuam todos fora do critério. O `ExemploCruzamento` do SDK, recompilado com a `mt5x-safety` 1.1.0, continua
dentro (97,9% casadas, 96,5% dos pares, 0,3% do giro, mediana 1,001).

**Correção feita aqui por causa desta tarefa:** `parity.run` (estratégia portada à mão) não igualava os dois lados
como `run_declared` já fazia. O robô rodava com o risco padrão dele e com os limites de perda ligados, e os dois
lados não começavam juntos; na primeira medição a mediana MQL5/Python era 0,501. Agora ele usa `parity_params` e o
início comum depois do aquecimento (`min_bars` da estratégia).

**Verificação da fase:** `PYTHONPATH=. xvfb-run -a .venv/bin/python -m pytest -q` e o `doctor` antes e depois de cada
tarefa; manual, com MT5 real em demo: importar a pasta do HADOUKEN, compilar, rodar backtest e bateria, iniciar em demo
com o preset Conservador e acionar PARAR TUDO.

---

## Fase 9 — Operação por agente e segurança

### T9.1 — CLI para agentes ✅

`--json` devolve um único objeto `{ok, command, exit_code, data, messages, errors}` por comando. `mt5x status`
resume base, robôs, validações e próximas ações (`mt5_extracao/agent.py`); `mt5x analyze`, `mt5x robots backtest`
e `mt5x commands` completam a operação sem tela.

### T9.2 — Auditoria (`mt5x audit`) ✅

`mt5_extracao/audit.py`: achados de projeto (P), patrimônio (A) e capital (C), cada um com gravidade, evidência e
como corrigir. Código de saída 1 quando há achado de gravidade alta ou crítica.

### T9.3 — Ponte restrita ✅

Fecha o achado A1 da auditoria. A ponte usava o modo aberto do RPyC (`SlaveService`), em que qualquer programa do
computador podia executar código no Python do Wine e, por ele, enviar ordens pela conta logada.

**Registrado na entrega:**

- `scripts/mt5_bridge_server.py` expõe só `info`, `const` e `call`; `call` aceita apenas os nomes de `ALLOWED`
  (leitura de dados e de estado, mais `initialize`/`login`/`shutdown`). Nenhuma função `order_*` está na lista, e
  `--allow` (só para testes) recusa nomes que comecem com `order`.
- Argumentos e resultados em JSON; `allow_pickle`, `allow_public_attrs` e `allow_all_attrs` desligados.
- Protocolo `mt5x-bridge/2`, conferido pelo cliente (`mt5_backend.BRIDGE_PROTOCOL`). Com uma ponte antiga ainda em
  execução, `RemoteMT5` e o `doctor` falham com a ação de correção: `./scripts/mt5-bridge.sh restart`.
- Aviso no log quando o servidor escuta fora de `127.0.0.1`.
- Testes em `tests/test_mt5_backend.py` (recusas, ausência de execução de código, ponte antiga) e a ponte de ponta
  a ponta em `tests/test_linux_bridge_e2e.py`.

**Conferido no host (2026-10-12):** `scripts/parity_check.py extract --symbol EURUSD --date 2026-10-09` pela ponte
restrita (`mt5x-bridge/2`) trouxe as mesmas 1.440 barras M1 da extração anterior. A comparação com o lado Windows
continua na T2.6.

---

## Fase 10 — SDK para desenvolvimento de robôs

Objetivo: além de **gerenciar** robôs prontos (Fase 8), o projeto passa a servir a quem **escreve** o robô. O motor
de qualidade já existe (instalar, compilar, Strategy Tester, bateria, tempo real em demo); a Fase 10 o empacota em
um contrato escrito, um ponto de partida, um ciclo de desenvolvimento repetível e uma API estável. O aplicativo
amigável não muda: o SDK é uma camada a mais sobre o mesmo código.

**Decisões registradas (2026-10-12):**

| Tema | Decisão |
|---|---|
| Camada de segurança MQL5 | Sai do HADOUKEN e vira **biblioteca própria, em repositório próprio, com versão**. O SDK instala uma versão fixada. O HADOUKEN e os robôs novos passam a depender dela |
| Código MQL5 neste repositório | Continua valendo "nenhum código de robô é copiado para cá". Exceção única: os **modelos** de `mt5x robots new` (esqueleto, não estratégia), que são código deste projeto |
| Quem envia ordens | Só o robô MQL5, pela biblioteca de segurança. O Python nunca envia ordens (`tests/test_no_order_send.py` continua valendo) |
| Tradução Python → MQL5 | Função **opcional** (T10.10): gera MQL5 a partir de uma estratégia **declarada** (indicadores e condições suportados), que roda igual nos dois lados. Código Python livre continua sendo portado à mão; em qualquer caso o SDK confere a **paridade** (T10.6) |
| MQL5 Market | Função **opcional** (T10.11): confere as exigências e monta o pacote. O envio é feito pela pessoa no MQL5.com |
| Windows | Pendência (T10.W). O desenvolvimento segue no host atual; veja a regra abaixo |

### Regra da pendência do Windows (vale para toda a fase)

O host de desenvolvimento atual é Linux (Manjaro) com o MT5 no Wine. Não há máquina Windows disponível. Para não
parar o projeto:

1. **Desenvolva e verifique no host atual.** Uma tarefa está concluída quando passa em "Verificação" no Linux.
   Não espere o Windows.
2. **O código continua multiplataforma** (regra do AGENTS.md): `pathlib`, nada de caminho fixo, e todo ponto em que
   o comportamento muda por sistema passa por `paths.is_windows()`. Os testes exercitam os **dois** caminhos com
   `monkeypatch` de `paths.is_windows`, como em `tests/test_robots_mt5_tools.py`.
3. **Registre o que não foi provado.** Cada tarefa acrescenta ao checklist "Pendências de validação no Windows",
   em [validacao_instaladores.md](validacao_instaladores.md), uma linha por comportamento que só o Windows real
   confirma (comando exato e resultado esperado). No texto da tarefa e no PR escreva "Não validado no Windows".
4. **Não escreva "funciona no Windows" sem ter rodado lá.** Nem no README, nem em mensagem ao usuário.
5. **O que a pendência bloqueia:** só a T10.9 (publicação) e o marco M7. Nada mais.
6. **Quando houver uma máquina Windows:** execute a T10.W de uma vez, linha por linha, corrija o que falhar em PRs
   próprios e marque cada linha com a data.

### T10.0 — Plano da Fase 10 ✅

Este texto, a linha F10 e os marcos M6/M7 do ROADMAP, a regra do Windows no AGENTS.md e o checklist inicial em
`validacao_instaladores.md` (com o que as T8.4–T8.7 deixaram sem validar).

### T10.1 — Contrato do robô v1 ✅

**Registrado na entrega:** `docs/sdk/contrato.md`, `robots/contract.py`, `robots/robot.schema.json` e
`mt5x robots validate`. `Robot.manifest` guarda o `robot.json` lido. Com contrato válido, a bateria lê risco, limites,
stop e magic pelos nomes declarados e deixa de reprovar só pela classe "Alto" heurística (os números decidem); sem
contrato, tudo como antes, mais o aviso "o robô não declara contrato". O backtest usa os papéis `magic` e
`export_trades` quando declarados. Campos `tunable`, `safety_lib` e `parity_with` já são validados, para as tarefas
T10.5, T10.2 e T10.6 usarem. Um teste garante que o esquema e o validador listam os mesmos campos. Nada desta tarefa
depende do sistema operacional: sem linha nova no checklist do Windows.

- **Objetivo:** tirar o contrato do robô das expressões regulares e pô-lo em uma especificação que a bateria confere.
- **Depende de:** T8.6.
- **Arquivos:** `docs/sdk/contrato.md` (novo), `mt5_extracao/robots/robot.schema.json` (novo),
  `mt5_extracao/robots/contract.py` (novo), `robots/battery.py`, `robots/catalog.py`, `cli.py`,
  `tests/test_robots_contract.py` (novo).
- **Passos:**
  1. Escreva `docs/sdk/contrato.md` com a versão `contract = 1` e as seções: `robot.json` (campos, tipos, quais são
     obrigatórios), parâmetros obrigatórios do robô (magic number, risco por operação, limite de perda diário,
     drawdown máximo, stop, exportação de trades), arquivos trocados (`HDK_trades_<magic>.csv`, `HDK_KILL.txt`,
     com colunas e codificação, já conferidos no fonte na T8.5/T8.7) e o que o robô **não** pode fazer (DLL, ordem
     fora da biblioteca de segurança, martingale/grid/preço médio).
  2. `robot.schema.json`: esquema do `robot.json` com `"contract": 1`. Campos de hoje (`name`, `description`,
     `regime`, `timeframes`, `markets`, `risk`) mais `inputs`: o **nome do parâmetro** de cada papel
     (`magic`, `risk_pct`, `daily_loss_pct`, `max_drawdown_pct`, `stop`, `export_trades`).
  3. `contract.py`: `validate(robot) -> List[Problem]` sem dependência nova (validação escrita à mão; não adicione
     `jsonschema` ao `requirements.txt`). Confere o `robot.json` contra o esquema e se cada parâmetro declarado em
     `inputs` existe no fonte.
  4. `battery.static_items`: quando o robô declara `"contract": 1`, use os nomes de `inputs` em vez de
     `risk.find_inputs`. Sem contrato, tudo continua como hoje (robôs antigos não podem quebrar) e a bateria
     acrescenta um item ⚠ "robô sem contrato declarado".
  5. `mt5x robots validate <robô>`: lista os problemas; código de saída 1 se houver algum.
- **Critérios de aceite:** os dois robôs de `tests/robots_library` continuam com o mesmo resultado na bateria (mais
  o aviso novo); um robô de teste com `robot.json` de contrato 1 troca os itens "não foi possível conferir" por
  valores lidos; `robot.json` inválido aponta campo e motivo em português.
- **Verificação:** `pytest -q`, `doctor`.
- **Armadilhas:** não mude o significado de campos que `catalog._manifest` já lê. Não exija contrato para robô `.ex5`.

### T10.2 — Biblioteca de segurança MQL5 versionada ✅

**Registrado na entrega (parte deste repositório):** `robots/safety_lib.py`, chave `[ROBOTS] safety_lib_dir` e a opção
`--upgrade-safety`. `mt5x robots install`/`compile` instalam a biblioteca em `MQL5/Include/<include_dir>` na versão
que o robô declara em `"safety_lib"` e gravam o marcador `MQL5/Include/mt5x-safety.json`. Versão do clone diferente
da pedida, ou outra versão já instalada no MT5, dão erro com a ação de correção; nada é trocado em silêncio. A
bateria ganhou o item "biblioteca de segurança na versão declarada" e passa a aceitar como "ordens pela camada de
segurança" o robô que inclui a biblioteca e não envia ordem por fora. **Conferido no host:** um robô de sonda que
declara a 1.0.0 e inclui `HDK_RiskGuard.mqh` e `HDK_SafeExecutor.mqh` foi instalado e compilado do zero pela CLI, sem
erros. **Não feito:** download automático da biblioteca; o HADOUKEN ainda usa a própria cópia da `Safety/`.

- **Objetivo:** o desenvolvedor recebe a camada de segurança como dependência com versão, e não copiando uma pasta
  de outro projeto.
- **Depende de:** T8.4.
- **Feito em 2026-10-12, a pedido do dono do projeto:** repositório privado
  [`Misael-art/mt5x-safety`](https://github.com/Misael-art/mt5x-safety), versão `v1.0.0`, clone local em
  `~/Projects/mt5x-safety`. Contém os oito arquivos de `Include/Framework/HADOUKEN/Safety/` do
  `projeto-indicadores-mt5` (commit `b3a4bef`), sem alteração, em `Include/MT5X/Safety/`, mais `VERSION`,
  `safety.json` e `Experts/MT5X/SafetySmoke.mq5`. **Conferido:** o teste de compilação passa no MetaEditor do
  host sem erros nem avisos. **Não conferido:** nenhum robô operou com a biblioteca; o HADOUKEN ainda não foi
  alterado para depender dela (continua com a própria cópia). O passo 1 abaixo está cumprido.
- **Arquivos (neste repositório):** `mt5_extracao/robots/safety_lib.py` (novo), `cli.py`, `config_builder.py`,
  `config/config.ini.example`, `robots/battery.py`, `tests/test_robots_safety_lib.py` (novo).
- **Passos:**
  1. No repositório da biblioteca (fora daqui): os `.mqh` da `Safety/`, um `VERSION`, um `safety.json`
     (`{"version": "...", "contract": 1, "files": [...]}`) e um EA mínimo de teste que **compila** no MetaEditor.
     Confira a compilação com `mt5x robots compile` (T8.4) no host atual.
  2. Aqui: chave `[ROBOTS] safety_lib_dir` (pasta local da biblioteca; vazio = não instalada). Sem download
     automático nesta tarefa.
  3. `safety_lib.py`: `installed_version(data_dir)`, `install(lib_dir, data_dir)` (copia para
     `MQL5/Include/`, idempotente, grava `safety.json` ao lado) e `required_version(robot)` (do `robot.json`).
  4. `mt5x robots install`/`compile` instalam a biblioteca antes, se o robô a declara. Versão diferente da pedida:
     erro claro com a ação de correção; nunca troque em silêncio.
  5. Bateria: item novo "biblioteca de segurança na versão declarada".
- **Critérios de aceite:** com a pasta da biblioteca configurada, um robô que a inclui instala e compila do zero em
  uma pasta de dados limpa; a bateria reprova quando a versão instalada não é a declarada.
- **Verificação:** `pytest -q` (biblioteca falsa em `tmp_path`) e, manual no host, compilar o EA mínimo real.
- **Armadilhas:** não versione os `.mqh` aqui. Se o HADOUKEN v7 ainda não compilar, extraia só a `Safety/`: é ela que
  precisa compilar, não o painel.

### T10.3 — `mt5x robots new` ✅

**Validação real (2026-10-12, host Linux, MT5 build 6258 no Wine, conta MetaQuotes-Demo):** robô criado com
`mt5x robots new`, com um sinal de cruzamento de médias (10 × 40) escrito nos blocos marcados, rodado por
`mt5x robots check` em EURUSD M15, de 2025-10-01 a 2026-09-30. Resultado, lido do relatório do Strategy Tester:
99 entradas, **todas com stop** (coluna S/L preenchida nas 99), lote calculado pelo risco (de 1,9 a 11,67 lotes
para 0,5% de 100.000), saídas por stop e por alvo e uma saída pela própria biblioteca (`HDK close`, ao bater um
limite). As operações foram lidas do `HDK_trades_<magic>.csv` exportado pelo robô. O que está provado é o
esqueleto operando pela biblioteca no **Strategy Tester**; em conta (demo ou real) ele nunca rodou.

**Registrado na entrega:** `robots/scaffold.py`, modelos em `robots/templates/` e `mt5x robots new <Nome> --dir <pasta>`
(registra a pasta no catálogo). O esqueleto traz risco, stop pelo ATR, limites, parada de emergência e exportação de
operações; a estratégia entra nos blocos marcados `MT5X:PARAMETROS`, `GLOBAIS`, `INIT` e `SINAL`
(`scaffold.set_section` preenche um bloco, para a T10.10 usar). **Conferido no host:** o robô recém-criado passa em
`mt5x robots validate` e compila no MetaEditor com a biblioteca real 1.0.0, sem erros nem avisos, vazio e também com
um sinal de cruzamento de médias. **Não conferido:** o robô operando no Strategy Tester. A tentativa foi feita com o
MT5 do usuário aberto e o teste, corretamente, não rodou. Antes de marcar ✅: com o MT5 fechado, criar um robô,
escrever um sinal simples, rodar `mt5x robots backtest` e confirmar que há operações e que todas têm stop.

- **Objetivo:** começar um robô novo já certo: sobre a biblioteca de segurança, com contrato, presets e teste.
- **Depende de:** T10.1, T10.2.
- **Arquivos:** `mt5_extracao/robots/templates/` (novo: `Robot.mq5.tmpl`, `robot.json.tmpl`,
  `Conservador.set.tmpl`, `README.md.tmpl`), `mt5_extracao/robots/scaffold.py` (novo), `cli.py`, `pyproject.toml`
  (incluir os modelos no pacote), `tests/test_robots_scaffold.py` (novo).
- **Passos:**
  1. `mt5x robots new <Nome> --dir <pasta> [--symbol X --tf M5]` cria `Experts/<Nome>/<Nome>.mq5`,
     `<Nome>.robot.json` (contrato 1), `Presets/<Nome>_Conservador.set` e `README.md` no layout do MT5.
  2. O modelo do EA tem: os parâmetros obrigatórios do contrato, `OnInit`/`OnTick`/`OnTester` prontos, exportação
     de trades, e **um único ponto marcado** onde o desenvolvedor escreve o sinal, chamando a função de entrada da
     biblioteca. O esqueleto não tem estratégia: sem sinal, ele não opera.
  3. Magic number: gerado e conferido contra o catálogo (não repetir um existente).
  4. Recusa sobrescrever pasta que já existe.
- **Critérios de aceite:** o robô recém-criado passa em `mt5x robots validate`, compila no MetaEditor do host sem
  erros e, na bateria estática, não tem nenhum ✗.
- **Verificação:** `pytest -q` (conteúdo gerado e `contract.validate`); manual no host: `new` → `compile`.
- **Armadilhas:** modelo é texto com marcadores simples (`{{NOME}}`); não adicione motor de templates.

### T10.4 — `mt5x robots check` ✅

**Validação real (2026-10-12):** as quatro etapas rodaram de verdade no host, em 17 s: contrato (passou), instalar e
compilar (3,8 s), backtest (10,4 s, 99 operações, profit factor 0,96) e bateria, que **reprovou** como devia um
cruzamento de médias ingênuo (menos de 200 operações, profit factor abaixo de 1,3, expectativa negativa). Código de
saída 1 e relatório JUnit com 24 casos e 4 falhas. Dois achados da execução:

- `--close-terminal` fechou um terminal real pela primeira vez (duas vezes), parou e religou a ponte. Fica conferido
  no Wine o que as T8.5 e T8.7 tinham só com processos simulados.
- Na primeira tentativa havia uma atualização do MT5 pendente: o terminal leu o `.ini`, chamou o LiveUpdate, saiu
  sem testar e foi reaberto pelo atualizador. O comando terminou em "não gerou o relatório". A segunda execução
  funcionou. `run_tester` agora reconhece o caso (relatório ausente e terminal aberto) e diz para fechar e repetir.

**Registrado na entrega:** `robots/pipeline.py` e `mt5x robots check <robô> --symbol X --tf M5 [--preset] [--report
arquivo.xml] [--close-terminal]`. Quatro etapas, parando na primeira que falhar: contrato → instalar e compilar →
backtest → bateria. Situações: passou, aviso (não reprova), falhou, não executada. `--json` devolve as etapas e a
bateria; `--report` grava JUnit XML com um caso por etapa e por item da bateria. Decisões: robô **sem** contrato
declarado recebe aviso na primeira etapa e segue (robôs antigos continuam conferíveis); backtest **sem nenhuma
operação** reprova a etapa. **Não conferido:** a execução real no host (o MT5 do usuário estava aberto); junto com a
pendência da T10.3, é o mesmo teste: `new` → sinal simples → `check`.

- **Objetivo:** o ciclo do desenvolvedor em um comando, utilizável em CI.
- **Depende de:** T10.1.
- **Arquivos:** `mt5_extracao/robots/pipeline.py` (novo), `cli.py`, `tests/test_robots_pipeline.py` (novo).
- **Passos:**
  1. `pipeline.check(db, config, robot, symbol, timeframe, start, end, preset)` executa, parando no primeiro que
     falhar: `contract.validate` → `mt5_tools.compile_robot` → `backtest.run_mql5` → `battery.run_battery`.
     Devolve as etapas com situação, duração e detalhe.
  2. `mt5x robots check <robô> --symbol X --tf M5 [...]`: imprime as etapas; `--json` devolve tudo; `--report
     arquivo.xml` grava JUnit XML (uma `testcase` por etapa e por item da bateria) com a biblioteca padrão.
  3. Código de saída: 0 só se todas as etapas passarem.
  4. Mesma regra da T8.5 para o terminal aberto: para e explica, a não ser com `--close-terminal`.
- **Critérios de aceite:** com executáveis simulados, o comando percorre as quatro etapas e o XML é lido por
  `xml.etree`; uma falha de compilação interrompe antes do backtest.
- **Verificação:** `pytest -q`; manual no host com um EA de exemplo.
- **Armadilhas:** não duplique lógica: a `pipeline` só chama o que já existe.

### T10.5 — Bateria completa para MQL5 ✅

**Registrado na entrega:** `mt5x robots battery <robô> --deep [--close-terminal]`. A partir do último backtest, roda
`2 + 2 × parâmetros de "tunable"` testes: o período em 70% inicial e 30% final, e cada parâmetro em −20% e +20%
(inteiros são arredondados; variação que não muda o valor é pulada). Os itens "fora da amostra" e "robustez" da
bateria são **trocados** pelos medidos. As execuções extras ficam em `_robot_runs` com
`source = "strategy tester (bateria)"` e não viram o "último backtest" do card nem a base da próxima bateria. Antes
de rodar, o comando diz quantos testes são e o tempo estimado. Sem `tunable` no `robot.json`, a robustez fica como
aviso. `run_mql5` e `run_battery` ganharam parâmetros no fim (`source`; `deep`, `runner`, `is_running`), com o teste
da API atualizado. **Execução real (2026-10-12, host):** 10 testes em 104 s (cerca de 10 s cada) no robô de sonda
com quatro parâmetros; a robustez reprovou o cruzamento de médias, como esperado (profit factor entre 0,81 e 1,00
nas variações).

- **Objetivo:** trocar os dois itens que hoje são aviso ou aproximação em MQL5 por medidas reais.
- **Depende de:** T10.4.
- **Arquivos:** `robots/battery.py`, `robots/backtest.py`, `robots/store.py`, `cli.py`,
  `tests/test_robots_battery.py`.
- **Passos:**
  1. **Fora da amostra:** `mt5x robots battery <robô> --deep` roda o Strategy Tester em dois períodos (70% inicial e
     30% final das datas do último backtest) e exige profit factor > 1 no período final.
  2. **Robustez ±20%:** para cada parâmetro numérico do contrato marcado como `tunable` no `robot.json`, roda o
     teste com −20% e +20%; aprovado se todas as variações mantêm profit factor acima de
     `Criteria.robustness_min_pf` (1,0; o mesmo critério das estratégias Python, em `strategies/validation.py`).
  3. Grave cada execução extra em `_robot_runs` com `source = "strategy tester (bateria)"` para não virar o
     "último backtest" do card (ajuste `attach_runs`).
  4. Mostre antes quantos testes serão rodados e o tempo estimado; sem `--deep` a bateria fica como hoje.
- **Critérios de aceite:** com o terminal simulado, o número de execuções é `2 + 2 × parâmetros`; a aprovação do
  robô só muda se algum item novo reprovar.
- **Verificação:** `pytest -q`; manual no host com o EA de exemplo (anote o tempo no plano).
- **Armadilhas:** cada teste abre e fecha o terminal (~12 s no host atual); não rode em paralelo na mesma instalação.

### T10.6 — Paridade Python × MQL5 ✅

**Registrado na entrega:** `robots/parity.py` e `mt5x robots parity <robô MQL5> --strategy <chave> --symbol X --tf M5`
(ou `"parity_with"` no `robot.json`). Roda o backtest Python e o do Strategy Tester no mesmo período e mostra:
operações de cada lado, casadas, com o mesmo sinal de resultado, as sem par (com o horário) e a diferença do
resultado total. Critério original: ≥ 95% casadas e diferença ≤ 5% do resultado líquido; **trocado em 2026-10-12**
por decisão do dono (veja a T10.10): ≥ 95% casadas, ≥ 95% dos pares a até 5%, diferença ≤ 1% do giro bruto e
mediana da razão entre 0,98 e 1,02. Código de saída 1 fora dele. `sdk` ganhou
`compare_parity`, `run_parity` e `ParityReport`.

**Diferença em relação ao passo 1:** o casamento é só pelo **horário de saída** (tolerância de uma barra), não por
horário e direção, porque `_robot_runs.trades_json` guarda horário, resultado e volume, sem a direção. O relatório
conta, em troca, quantos pares têm o mesmo sinal de resultado. Guardar a direção fica como melhoria.

**Conferido na T10.10:** um par real foi comparado (robô gerado × a própria declaração) e a ferramenta fez o que
devia: apontou as 6 operações divergentes pelo horário e a diferença de resultado. Veja os números lá. Atenção ao comparar resultado em dinheiro:
o lote do Python vem de `[STRATEGY] risk_per_trade` e o do robô, do parâmetro de risco dele; use o mesmo risco e o
mesmo capital nos dois lados.

- **Objetivo:** provar que a versão MQL5 de uma estratégia faz as mesmas operações que o protótipo em Python.
- **Depende de:** T10.3, T8.5. Absorve a parte "comparar os trades" da T8.9; portar as seis estratégias continua na T8.9.
- **Arquivos:** `mt5_extracao/robots/parity.py` (novo), `cli.py`, `tests/test_robots_parity.py` (novo).
- **Passos:**
  1. `parity.compare(python_trades, mql5_trades, tolerance)` casa as operações por horário de saída e direção e
     devolve: casadas, só no Python, só no MQL5, diferença de resultado por operação.
  2. `mt5x robots parity <robô MQL5> --strategy <chave Python> --symbol X --tf M5` roda os dois backtests no mesmo
     período e mostra o relatório. O `robot.json` pode declarar `"parity_with": "<chave>"`.
  3. Critério padrão: ≥ 95% das operações casadas e diferença total de resultado ≤ 5%. Registre os números; não
     ajuste o critério para um robô passar.
- **Critérios de aceite:** listas idênticas dão 100%; uma operação a mais de um lado aparece nomeada no relatório.
- **Verificação:** `pytest -q` com listas sintéticas.
- **Armadilhas:** diferenças legítimas existem (modelo de ticks, spread por barra, horário da corretora): o
  relatório mostra, quem decide é a pessoa.

### T10.7 — API Python pública ✅

**Registrado na entrega:** `mt5_extracao/sdk.py` reexporta 27 nomes (`API_VERSION = 1`); nenhum módulo foi movido.
Como `contract.validate` e `strategies.validation.validate` têm o mesmo nome, entram como `validate_contract` e
`validate_strategy`; `scaffold.create` entra como `new_robot`. `tests/test_sdk_api.py` fixa a lista de nomes e os
parâmetros de cada função e confere que todo nome público está em `docs/sdk/api.md`. `sdk` entrou em `CORE_MODULES`
(importa sem `MetaTrader5` e sem `tkinter`). Feita antes das T10.5 e T10.6, que estão paradas à espera da execução
real: quando elas entrarem, `parity` e a bateria `--deep` são acrescentadas aqui, no fim, sem quebrar o que existe.

- **Objetivo:** quem usa o projeto como biblioteca importa de um lugar só, que não muda sem aviso.
- **Depende de:** T10.4.
- **Arquivos:** `mt5_extracao/sdk.py` (novo), `docs/sdk/api.md` (novo), `tests/test_sdk_api.py` (novo), `pyproject.toml`.
- **Passos:**
  1. `sdk.py` reexporta, com `__all__`, o que é público: catálogo (`load_catalog`, `Robot`), contrato (`validate`),
     ferramentas (`compile_robot`), backtest (`run_python`, `run_mql5`), bateria (`run_battery`, `Report`),
     `pipeline.check`, e de estratégias `Strategy`, `get_strategy`, `run_backtest`, `validate`.
  2. `tests/test_sdk_api.py` fixa a lista de nomes e as assinaturas: mudar a API passa a exigir mudar o teste.
  3. `docs/sdk/api.md`: cada nome, o que faz e um exemplo curto. Política: versão semântica; o que está em `sdk` só
     muda de forma incompatível em versão maior, com um ciclo de aviso (`DeprecationWarning`).
  4. `sdk.py` não importa `tkinter` nem `MetaTrader5` (entra em `CORE_MODULES` de `tests/test_core_decoupling.py`).
- **Critérios de aceite:** `from mt5_extracao import sdk` funciona sem MT5 e sem Tk; o teste de superfície passa.
- **Verificação:** `pytest -q`.
- **Armadilhas:** não mova módulos: só reexporte.

### T10.8 — Documentação do desenvolvedor ✅

**Registrado na entrega:** `docs/sdk/README.md` (porta de entrada), `docs/sdk/tutorial.md` e `docs/sdk/exemplo/`
(o robô gerado no passo 8 do tutorial, com a declaração `cruzamento.json`). O tutorial foi executado inteiro no
host em 2026-10-12, em uma base e uma pasta de robôs novas, e cada bloco de saída foi colado dessa execução; só os
caminhos pessoais foram encurtados. O exemplo é um cruzamento de médias que **perde no teste e é reprovado pela
bateria**, e o texto diz isso no topo: serve para mostrar o ciclo e a bateria trabalhando. O passo 9 (conta demo)
só aponta para o guia e repete que não foi validado com o MT5 real. `tests/test_sdk_docs.py` garante que o exemplo
publicado é exatamente o que `generate` produz hoje (se o esqueleto mudar, o exemplo e o tutorial têm de ser
refeitos), que os links existem e que todo `mt5x robots <ação>` citado existe.
**Diferença em relação ao texto abaixo:** o exemplo publicado vem de `robots generate`, não de `robots new`; o
caminho do `new` com o sinal escrito à mão está no tutorial (passos 1 a 7), com saídas reais.

- **Objetivo:** alguém que nunca viu o projeto vai do zero a um robô aprovado na bateria seguindo um texto.
- **Depende de:** T10.3, T10.7.
- **Arquivos:** `docs/sdk/README.md`, `docs/sdk/tutorial.md`, `docs/sdk/exemplo/` (robô completo, criado com
  `robots new`, com sinal simples), `README.md` (seção curta apontando para `docs/sdk/`).
- **Passos:** tutorial na ordem `new` → escrever o sinal → `validate` → `compile` → `backtest` → `battery` →
  `check` → `parity` → demo. Cada passo com o comando, a saída esperada e o erro mais comum.
- **Critérios de aceite:** todos os comandos do tutorial foram executados no host atual e as saídas coladas são
  reais; o robô de exemplo passa em `mt5x robots check`.
- **Verificação:** rodar o tutorial inteiro em uma pasta limpa.
- **Armadilhas:** o exemplo é didático, não uma estratégia para operar: diga isso no topo.

### T10.9 — Pacote publicável

- **Objetivo:** instalar com `pip install` e saber o que mudou a cada versão.
- **Depende de:** T10.8 e **T10.W** (não publique um pacote que nunca rodou no Windows dizendo que suporta Windows).
- **Arquivos:** `pyproject.toml`, `CHANGELOG.md` (novo), `.github/workflows/` (job de build), `README.md`.
- **Passos:** versão única lida de um lugar; extras opcionais como em `requirements-optional.txt`; `python -m
  build` no CI; `CHANGELOG.md` no formato "Keep a Changelog". A publicação em si é ação de uma pessoa.
- **Critérios de aceite:** o wheel instala em um ambiente limpo e `mt5x --help` e `from mt5_extracao import sdk`
  funcionam; os modelos de `robots new` estão dentro do wheel.
- **Verificação:** `pip install dist/*.whl` em um venv novo.

### T10.10 — Geração de MQL5 a partir de Python (opcional) ✅

**Registrado na entrega:** `strategies/declared.py` (`SignalSpec`, `DeclaredStrategy`), `robots/generate.py` e
`mt5x robots generate <declaração.json> --name <Nome> --dir <pasta>`. A declaração é um JSON: indicadores `sma`,
`ema` e `rsi` sobre o fechamento; condições `cross_above`, `cross_below`, `above`, `below` entre indicadores,
`close` ou números (todas precisam valer); `atr_period`, `stop_atr` e `target_r`. O robô gerado é o esqueleto da
T10.3 com os blocos marcados preenchidos, os padrões de stop, alvo e ATR ajustados, `tunable` e
`"parity_with": "declared"` no `robot.json`, e a declaração gravada ao lado (`<Nome>.signal.json`).
`mt5x robots parity <robô>` compara o robô com a própria declaração (`parity.run_declared`), igualando o risco por
operação ao do backtester Python e abrindo os limites de perda só nesse teste. O ATR do stop, no lado Python, é a
média simples do true range, como o `iATR` do MT5.

**Diferença em relação ao passo 3:** a entrada é um arquivo JSON, não um `.py`. No passo 4, em vez de reescrever uma
das seis estratégias (todas usam saídas que o esqueleto não tem: trailing, saída por sinal), a prova foi feita com
um cruzamento de médias simples declarado.

**Paridade real (2026-10-12, host; EURUSD H1, 2025-10-01 a 2026-09-30; médias 10 × 40, stop 1,5 × ATR(14), alvo 2R;
risco 1% sobre 100.000; modelo OHLC de 1 minuto):**

| Medida | Python | MQL5 | Critério |
|---|---|---|---|
| Operações (fora o aquecimento) | 145 | 145 | — |
| Casadas pelo horário de saída | 139 (95,9%) | | ≥ 95% ✓ |
| Pares com o mesmo sinal de resultado | 139 de 139 | | — |
| Resultado total | −10.057,34 | −10.970,90 | diferença 9,1%; máximo 5% ✗ |

**O critério não foi cumprido** (e não foi afrouxado). O que a medição mostrou:

- Sem excluir o aquecimento eram 145 × 147 operações e 94,6% casadas: o Tester tem histórico antes do início do
  período e o Python não. `parity.compare` passou a aceitar `warmup_until`, e `run_declared` deixa de fora, dos dois
  lados, o que encerrou antes de haver barras para o maior indicador (2 operações do MQL5).
- As 6 operações sem par são as mesmas dos dois lados, com a saída em barras diferentes. Causa provável, **não
  confirmada**: dentro de uma barra H1 o Python não sabe se o stop ou o alvo veio primeiro (assume o stop) e o
  Tester sabe, pelo OHLC de 1 minuto; e o stop do Python parte do fechamento da barra do sinal, enquanto o do
  robô parte do preço de entrada.
- Nos pares casados o lote do MQL5 é sistematicamente cerca de 4% menor (mediana 0,963) e o resultado acompanha
  (mediana 0,961). **Causa não identificada.**

**Atualização (2026-10-12, correção de exatidão):** as causas foram achadas e medidas. Os "4% no lote" não eram
erro de cálculo: o robô fazia duas operações (duas perdas) no aquecimento, que o Python não fazia, e o capital dele
ficava cerca de 2% menor dali em diante; o resto vinha da âncora do stop. Corrigido na origem: o esqueleto fixa o
stop no fechamento da barra do sinal (como o backtester Python) e os dois lados começam no mesmo instante. A
exclusão do aquecimento usada na primeira medição deixou de ser necessária. Números novos, causas restantes e
todas as lacunas estão em [sdk/exatidao.md](sdk/exatidao.md). Resumo: 144 × 144 operações, 97,9% casadas e 96,5%
dos pares a até 5% com "cada tick"; a diferença total é 0,59% do giro bruto, mas 12,2% do resultado líquido.

**Decisão do dono do projeto (2026-10-12): trocar o critério pelas medidas que não dependem do líquido.** O
critério de paridade passou a ser, com as quatro condições valendo juntas:

| Condição | Limite | Medido (EURUSD H1, "cada tick") |
|---|---|---|
| Operações casadas pelo horário de saída | ≥ 95% | 141 de 144 (97,9%) |
| Pares com resultado a até 5% um do outro | ≥ 95% | 136 de 141 (96,5%) |
| Diferença do resultado total sobre o giro bruto | ≤ 1% | 0,6% |
| Mediana da razão MQL5/Python entre os pares | de 0,98 a 1,02 | 1,000 |

A quarta condição não estava na recomendação: acrescentei porque as duas medidas novas deixariam passar um viés
sistemático (todo par 4% menor, como o defeito do capital achado antes), e ela o pega. A diferença sobre o
resultado líquido continua no relatório, só como informação (12,2%). A paridade passou a rodar sempre no modelo
"cada tick", qualquer que seja `[ROBOTS] tester_model`: ela compara a **lógica**; a diferença de custo para os
ticks reais é a lacuna 1 de [sdk/exatidao.md](sdk/exatidao.md) e é medida à parte. Os limites de 1% e de 2% foram
fixados por mim, antes de rodar a medição final, e não devem ser afrouxados para um robô passar.

**Texto anterior à decisão:** o critério da T10.6 mede a diferença sobre o resultado **líquido**, que
fica instável quando o líquido é pequeno perto do giro. Não o alterei. As opções são manter (e a tarefa só fecha
com uma estratégia de resultado líquido maior) ou trocar por medidas que não dependem do líquido: pares a até 5%
(hoje 96,5%) e diferença sobre o giro bruto (hoje 0,59%).

**Texto original, antes da correção:** achar a causa dos 4% no lote (comparar `CHDKRiskGuard.CalcLot` com
`SymbolSpec.lots_for_risk` em uma operação) e decidir a âncora do stop; depois repetir a medição. Enquanto isso, o
robô gerado serve para estudo: as entradas e o sinal do resultado coincidem, o valor em dinheiro não.

- **Objetivo:** escrever a estratégia uma vez, em Python, e obter o robô MQL5 correspondente, sem traduzir à mão.
- **Depende de:** T10.3 (modelo do robô) e T10.6 (paridade, que é como se prova que a geração está certa).
- **Limite, por decisão registrada:** não é um tradutor de Python. `gerar_sinais` das seis estratégias é código
  pandas livre e **não** é convertido. O que se gera é MQL5 a partir de uma **declaração**: indicadores de uma
  lista suportada e condições de entrada, saída, stop e alvo escritas como dados.
- **Arquivos:** `mt5_extracao/strategies/declared.py` (novo), `mt5_extracao/robots/generate.py` (novo),
  `mt5_extracao/robots/templates/Signal.mqh.tmpl` (novo), `cli.py`, `tests/test_robots_generate.py` (novo).
- **Passos:**
  1. `declared.py`: `SignalSpec` (dataclass) com indicadores (`sma`, `ema`, `rsi`, `atr`, `donchian`, `bollinger`:
     só os que já existem em `strategies/indicators.py`), condições (`cruza_acima`, `cruza_abaixo`, `maior`, `menor`
     entre séries ou constantes), stop e alvo em múltiplos de ATR. `DeclaredStrategy(Strategy)` executa a
     declaração no backtester Python: mesma interface `gerar_sinais`.
  2. `generate.py`: `to_mql5(spec) -> str` gera o módulo de sinal (`iMA`, `iRSI`, `iATR`... e as condições) que entra
     no ponto marcado do modelo da T10.3. Indicador ou condição fora da lista: erro dizendo o que não é suportado.
  3. `mt5x robots generate <arquivo.py ou chave> --name <Nome> --dir <pasta>`: cria o robô (como `robots new`) já com
     o sinal gerado e `"parity_with"` no `robot.json`.
  4. Reescreva **uma** das seis estratégias como declaração (a mais simples: cruzamento de médias ou Donchian) e
     prove a paridade com a T10.6 no host. As outras só entram se couberem na declaração sem gambiarra.
- **Critérios de aceite:** o robô gerado compila no MetaEditor do host; `mt5x robots parity` dele contra a própria
  declaração em Python cumpre o critério da T10.6; os números ficam registrados aqui.
- **Verificação:** `pytest -q` (texto gerado e execução Python da declaração); manual no host: `generate` →
  `compile` → `parity`.
- **Armadilhas:** barra em formação × barra fechada (gere sempre sobre a barra fechada, índice 1); `ArraySetAsSeries`;
  o MQL5 gerado nunca envia ordem direto, só chama a entrada da biblioteca de segurança.

### T10.11 — Preparação para o MQL5 Market (opcional)

- **Objetivo:** saber se um robô está pronto para ser enviado ao MQL5 Market e montar o que o vendedor precisa.
- **Depende de:** T10.4.
- **Status:** EM ANDAMENTO (2026-10-14; log isolado por execução autorizado pelo dono do projeto).
- **Limite:** o envio **não** é automatizado. Ele é feito pela pessoa na área do vendedor do MQL5.com, que também
  roda a validação automática oficial. Esta tarefa não promete aprovação no Market.
- **Regras conferidas em 2026-10-14:** [Rules of Using the Market Service](https://www.mql5.com/en/market/rules),
  [The checks a trading robot must pass](https://www.mql5.com/en/articles/2555),
  [How to publish a product](https://www.mql5.com/en/articles/385) e
  [propriedades `#property` do MQL5](https://www.mql5.com/en/book/basis/preprocessor/preprocessor_properties).
  O serviço exige cadastro de vendedor e envio manual; a regra não será automatizada. O produto não pode mudar de
  funcionamento por tipo/número de conta ou servidor; textos, nomes de entradas e mensagens do produto devem estar
  em inglês; não pode prometer lucro nem incluir links de terceiros na apresentação. A distribuição é um único
  `.ex5`, com dependências incluídas como recursos. O Market executa testes automáticos no Strategy Tester em
  condições, símbolos e timeframes diferentes; aprovação não garante lucro nem ausência de erros. Essas regras não
  substituem a bateria do mt5x. O bloqueio de `#import` de DLL continua sendo uma política local desta tarefa.
- **Versão:** a referência de `#property` descreve o formato Market `X.Y`; o MetaEditor instalado apresenta o aviso
  Market 68 para `0.10` ("must be xxx.yyy"). Testei no Wine, em arquivo temporário: `0.10` compilou com aviso 68;
  `1.000` compilou com 0 erros e 0 avisos. O pré-check seguirá o requisito mais estrito do compilador observado no
  host (`XXX.YYY`) e ainda exigirá compilação sem avisos.
- **Arquivos:** `mt5_extracao/robots/market.py` (novo), `cli.py`, `tests/test_robots_market.py` (novo).
- **Passos:**
  1. `market.check(robot, compile_result, runs) -> List[Item]` (mesmo formato da bateria): `#property version` no
     formato `xxx.yyy`; compila sem erros **e sem avisos**; sem `#import` de DLL; `#property description`
     preenchida; sem símbolo, conta ou caminho fixo no código; trata lote mínimo/passo e falta de margem sem erro;
     backtest sem erros no log em mais de um ativo e timeframe. Cada backtest grava o trecho novo do log do terminal
     e dos agentes em `Tester/mt5x_runs/<run_id>.log`; `_robot_runs.metrics_json` guarda o caminho e se a captura
     foi bem-sucedida. Bases antigas continuam abrindo; execuções sem captura não contam como evidência nova.
  2. `mt5x robots market <robô> [--pack <pasta>]`: lê o log da última compilação, mostra os itens e aceita avisos
     que ainda precisam de revisão do vendedor; com `--pack`, copia o `.ex5`, `description.txt` e um `LEIA-ME.txt`
     com o que ainda é manual (imagens, textos da página, preço, cadastro e envio).
  3. Nunca copie o `.mq5` para o pacote sem `--with-source`; por padrão ele contém só `.ex5`, descrição e leia-me.
- **Critérios de aceite:** um robô com versão `0.10` ou com DLL é reprovado com o motivo; o pacote de um robô
  aprovado contém só o que foi pedido.
- **Verificação:** `pytest -q`.
- **Decisão do dono do projeto (2026-10-14):** capturar e registrar log isolado por execução; testes da T10.11
  podem usar a conta demo. A captura mantém apenas os bytes acrescentados durante aquele backtest, sem copiar o log
  diário inteiro. O Strategy Tester continua sendo simulação e não envia ordens a uma conta.
- **Verificação no host (2026-10-14):** antes da alteração, `.venv/bin/python -m pytest -q` — 648 aprovados,
  8 ignorados (327,36 s). Depois da implementação: 656 aprovados, 8 ignorados (367,21 s); testes focados de Market
  e Tester: 18 aprovados; `doctor`: 16 OK, 2 avisos conhecidos (`pandas-ta` opcional ausente e ponte configurada
  como desativada); `git diff --check` passou.
- **Backtest real pendente:** o terminal está aberto, mas a consulta local do MT5 devolveu `account_info = None`;
  o diagnóstico confirma `[BRIDGE] enabled = false`. Não fechei o terminal nem rodei o Tester sem confirmar a demo
  e o estado da conta. Nenhuma configuração foi alterada e nenhuma ordem foi enviada.

### T10.12 — Custo real no backtester Python ✅

**Registrado na entrega (2026-10-12).** O que foi feito:

- **Swap:** `mt5x specs` passa a gravar `swap_long`, `swap_short`, `swap_mode` e `swap_rollover3days` (colunas novas
  em `_symbol_specs`, aditivas; base antiga recebe por `ALTER TABLE`). O backtester cobra o swap de cada noite que
  a posição atravessa, com a noite tripla. Só o modo "em pontos" é calculado.
- **Spread medido nos ticks:** `mt5x specs --symbols X --calibrate` lê os ticks já extraídos (`mt5x ticks`) e grava,
  por hora do dia, a média do spread ponderada pelo tempo e a média do spread no **primeiro tick da hora**. O
  backtester cobra, em cada execução, o maior entre o spread da barra e o medido. Não usa o MT5.
- **Paridade:** o lado Python da paridade continua com o spread das barras (`real_spread=False`), porque o modelo
  "cada tick" do Tester também usa. O swap vale nos dois.
- `mt5x backtest` avisa quando o ativo não tem calibração ("custo otimista").

**Medição, no mesmo cenário da tabela abaixo** (robô `ExemploCruzamento`, EURUSD H1, de 2025-10-03 a 2026-09-30,
risco de 1%, limites abertos; Tester refeito hoje: "cada tick" 144 operações e −10.255,38; ticks reais 143 e
−12.243,69). Calibração com 3.605.060 ticks de 23 dias (quatro semanas espalhadas de 2025-11 a 2026-09):

| Custo no Python | Resultado | Contra "cada tick" (dif. sobre o giro) | Contra ticks reais: casadas | pares a até 5% | dif. sobre o giro |
|---|---|---|---|---|---|
| Barra, sem swap (antes) | −9.138,67 | 0,59% | 96,5% | 95,7% | **1,63%** |
| Barra + swap (o que a paridade usa) | −9.604,25 | 0,34% | 96,5% | 96,4% | 1,39% |
| Ticks + swap (novo padrão) | −12.247,82 | 1,06% | 97,9% | 96,5% | **0,00%** |

- **Critério de aceite cumprido:** contra os ticks reais a diferença é 0,00% do giro (máximo 1%), e a paridade em
  "cada tick" melhorou (de 0,59% para 0,34%), medida de novo pela CLI.
- **A causa, conferida nos ticks:** a hipótese 1. O spread das barras desta corretora é praticamente zero (média
  de 0,57 ponto em H1 e 0,16 em M1), mas nos ticks ele é de 2 a 3 pontos na maior parte do dia, 20 na hora da
  virada do dia e 37, em média, no primeiro tick dessa hora. Em 2026-07-23 00:00 o primeiro tick tinha 21 pontos:
  a compra saiu a 1,14129 em vez de 1,14112, o alvo de 2R subiu de 1,14336 para 1,14387 e o preço só chegou a
  1,14358. A operação que dava +1.826 em "cada tick" deu −909 com ticks reais. Essa única operação valia 1,4% do
  giro.
- **O swap** explica 466 da diferença (o Python não cobrava nada).
- **Hipótese 3 (ordem stop/alvo com barras M1): medida e descartada.** Resolver o interior da barra com M1 mudou o
  resultado em 3 (−9.141 contra −9.139); além disso a corretora só entrega cerca de 100 mil barras M1 (três
  meses). O código do experimento não ficou no projeto.
- **Revalidação das seis estratégias** (`validate`, EURUSD em H1, H4 e M15, custo antigo contra o novo): as 18
  combinações já estavam reprovadas e continuam. O custo novo piorou todas; nenhum veredito mudou. Exemplos: Squeeze
  H1, profit factor fora da amostra de 1,20 para 1,14; Squeeze H4, de 1,32 para 1,00; BB/RSI H4, de 1,37 para 1,29.

**O que não foi feito ou não está provado:**

- O acerto de 0,00% é de **um** cenário. Ele depende de uma operação na virada do dia cair do mesmo lado nos dois
  modelos; em outro ativo, período ou robô a diferença pode ser maior. Não medi outros.
- A calibração é uma média por hora de uma amostra de 23 dias. O spread da primeira semana extraída (setembro de
  2026) era bem menor que o das outras três, ou seja, ele muda ao longo do ano e a amostra pesa no resultado.
- Com a calibração, o Python fica **mais longe** do modelo "cada tick" (1,06%), como esperado: são custos
  diferentes. Por isso a paridade não usa a calibração.
- Os ticks ocupam espaço: 3,6 milhões de ticks levaram a base de 209 MB para 328 MB.
- Swap em outros modos (dinheiro, juros) fica em zero, sem aviso na saída do backtest.
- Ativos da B3 não foram medidos (a conta usada não tem).
- O caminho (b) do texto abaixo não foi adotado, e os robôs da T8.9 não foram comparados de novo com ticks reais.

**Texto original da pendência (2026-10-12), mantido como registro:**

Registrada a pedido do dono do projeto para ser retomada depois. **Nada foi alterado no backtester por causa dela.**

- **O problema:** o backtester Python (`strategies/backtester.py`) dá um resultado melhor do que o Strategy Tester
  com ticks reais para a mesma lógica. Ele afeta tudo o que usa o backtester: `mt5x backtest`, `mt5x validate`
  (Filtro C), a triagem e o lado Python da paridade. Enquanto não for resolvido, **a decisão de operar se apoia no
  Strategy Tester com ticks reais**, não no Python.
- **A medição (2026-10-12):** host Linux, MT5 build 6258 no Wine, conta MetaQuotes-Demo, EURUSD H1, de 2025-10-03
  a 2026-09-30; robô gerado da declaração de cruzamento de médias simples 10 × 40, stop 1,5 × ATR(14) fixado no
  fechamento da barra do sinal, alvo 2R, risco de 1% sobre 100.000, sem limites de perda (como faz
  `parity.parity_params`). O mesmo lado Python (144 operações, resultado −9.138,67, giro bruto 190.777) contra o
  Tester em três modelos:

  | Modelo do Tester | Operações | Casadas | Pares a até 5% | Resultado MQL5 | Diferença para o Python |
  |---|---|---|---|---|---|
  | OHLC de 1 minuto | 144 | 141 | 135 (95,7%) | −7.581,30 | +1.557 (0,82% do giro); **otimista**: stop em gap preenchido no preço do stop |
  | Cada tick | 144 | 141 | 136 (96,5%) | −10.255,38 | −1.117 (0,59% do giro; 12,2% do líquido) |
  | Cada tick com ticks reais | 144 | 140 | 134 (95,7%) | −13.120,89 | **−3.982 (2,09% do giro; 43,6% do líquido)** |

  Diferença por par casado (MQL5 − Python): com "cada tick", média −7,9 e mediana −3,3; com ticks reais, média −8,9
  e mediana −1,7. Com ticks reais, só cerca de −1.250 dos −3.982 vêm dos pares casados; o resto vem das 4 operações
  de cada lado que não casam, ou seja, que saem em outro ponto.
- **Confirmado na T11.1 (2026-10-12):** a coluna `spread` de uma barra do MT5 é o **menor** spread do período (em
  2.880 barras M5, 960 M15, 240 H1, 60 H4 e 10 D1 montadas do M1, só a regra "mínimo" reproduziu o MT5 em todas).
  O backtester usa essa coluna como o custo de cada operação, ou seja, cobra sempre o melhor spread que houve na
  barra. É a hipótese 1 abaixo, agora medida: quanto maior o timeframe, mais otimista o custo.
- **O que já se sabe:**
  - O spread gravado nas barras H1 extraídas é muito baixo: média de 0,57 ponto, percentil 95 de 2 pontos, máximo
    de 38. O backtester usa esse valor (coluna `spread`) como o custo de cada operação.
  - Dentro de uma barra o Python não sabe a ordem entre stop e alvo e assume o stop.
  - As entradas coincidem em horário e preço; a lógica é a mesma (paridade dentro do critério em "cada tick").
- **Hipóteses a testar, na ordem:**
  1. O spread da barra é o do instante da abertura (ou o mínimo), e não o que a operação paga. Com ticks reais o
     spread alarga na virada do dia e em notícia, e um stop de venda pode ser atingido pelo ask sem o bid chegar lá.
     Conferir com `mt5x ticks` em uma das operações divergentes.
  2. Parte da diferença é execução (preço do primeiro tick da barra contra `abertura + spread`).
  3. A ordem stop/alvo dentro da barra H1: repetir o lado Python resolvendo a barra com dados de M1.
- **Caminhos possíveis (a escolher quando retomar):** (a) calibrar o custo por ativo e horário com os ticks reais
  extraídos e gravá-lo em `_symbol_specs`; (b) resolver a ordem stop/alvo com barras M1 quando houver; (c) passar a
  conferir stop e alvo contra o lado certo do preço usando um spread por hora, e não o da barra; (d) no mínimo,
  uma auditoria que compare o spread das barras com o dos ticks e avise quando o backtest está otimista.
- **Como reproduzir:** `mt5x extract --symbols EURUSD --tf H1 --from 2025-10-01 --to 2026-09-30` e
  `mt5x specs --symbols EURUSD`; salve a declaração acima em um JSON e rode `mt5x robots generate <json> --name X
  --dir <pasta>`, `mt5x robots compile x` e `mt5x robots parity x --symbol EURUSD --tf H1` (modelo "cada tick").
  Para os outros modelos, chame `backtest.run_mql5(..., params=parity.parity_params(robot, config), model="4")`
  (ou `"1"`) no mesmo período e compare com `parity.compare`. Os números devem bater com a tabela acima enquanto a
  corretora mantiver o mesmo histórico.
- **Critério de aceite:** no mesmo cenário, a diferença do resultado total entre o Python e o Tester com ticks
  reais fica em até 1% do giro bruto (o limite da paridade), sem piorar a paridade em "cada tick"; e a validação
  das seis estratégias é refeita e os vereditos que mudarem são registrados.

### Correção de exatidão (2026-10-12, PR próprio, depois da T10.10)

Revisão pedida pelo dono do projeto: nenhuma inexatidão pode pôr a operação em risco. O que foi medido, corrigido
e o que continua lacuna está em [sdk/exatidao.md](sdk/exatidao.md). Mudanças de comportamento que afetam tarefas
anteriores:

- **T8.5:** `[ROBOTS] tester_model` passa a ter padrão 4 (ticks reais). O backtest recusa código alterado depois da
  compilação e grava a impressão digital do código, o código do modelo e as entradas sem stop.
- **T8.6:** quatro itens novos na estatística de robôs MQL5 (código atual, mesma configuração, modelo por tick,
  stop em toda entrada). `_robot_checks` ganha a coluna `fingerprint` (aditiva). Backtests gravados antes desta
  correção reprovam no item "código atual" e precisam ser refeitos.
- **T8.7:** a trava "bateria aprovada" exige que a aprovação seja do código que está no disco.
- **T8.4/T8.5/T8.7 e conector:** fechar o terminal só atinge o desta instalação.
- **T10.3:** o esqueleto fixa o stop no fechamento da barra do sinal; robôs criados antes mantêm a regra antiga.

### T10.W — Validação no Windows (pendência)

- **Objetivo:** provar no Windows real o que foi desenvolvido e verificado só no Linux.
- **Depende de:** uma máquina Windows 10 ou 11 com o MetaTrader 5. **Não bloqueia** as tarefas T10.1–T10.8.
- **Arquivos:** `docs/validacao_instaladores.md` (seção "Pendências de validação no Windows").
- **Passos:** execute cada linha do checklist, anote data e resultado; para cada falha, abra um PR próprio com a
  correção e um teste que simule o caso (`monkeypatch` de `paths.is_windows`).
- **Critérios de aceite:** nenhuma linha "⏳ pendente" no checklist.
- **Enquanto não for feita:** siga a "Regra da pendência do Windows" no início desta fase.

**Verificação da fase:** `PYTHONPATH=. xvfb-run -a .venv/bin/python -m pytest -q` e o `doctor` antes e depois de cada
tarefa; ao fim, no host atual: `mt5x robots new` → escrever um sinal simples → `mt5x robots check` verde.

---

## Fase 11 — Testes amplos e operação discreta

Pedida pelo dono do projeto em 2026-10-12, para ser feita antes da T10.11. Quatro pontos, um PR cada:

| Pedido | Tarefa |
|---|---|
| "Montar um tempo maior com uma extração de tempo menor (um gráfico de 5 com uma base de 1, e assim por diante)" | T11.1 |
| "Backtest em vários ativos" | T11.2 |
| "Extrair e operar com o MT5 oculto, sem ocupar tela" | T11.3 |
| "Mas com pop-up de notificação no host das ações executadas" | T11.4 |

Valem as regras da Fase 10: o desenvolvimento segue no host Linux, o que só o Windows confirma vai para o checklist
de `validacao_instaladores.md`, e nada que mexa em número de backtest entra sem ser conferido contra o MT5 real.

### T11.0 — Plano da Fase 11 ✅

Este texto, a linha F11 do ROADMAP e as quatro linhas do painel.

### T11.1 — Montar um timeframe maior a partir de uma base menor ✅

**Medição que definiu as regras (2026-10-12, host, MetaQuotes-Demo, EURUSD de 2026-09-14 a 2026-09-25):** foram
extraídos do MT5 os timeframes M1 (14.396 barras), M5, M15, H1, H4 e D1. Montando cada um a partir do M1:

| Timeframe | Barras no MT5 | Barras montadas | Abertura, máxima, mínima, fechamento e volumes | `spread` = primeira / **mínimo** / máximo / última |
|---|---|---|---|---|
| M5 | 2.880 | 2.880 | iguais em todas | 2.815 / **2.880** / 2.746 / 2.795 |
| M15 | 960 | 960 | iguais em todas | 929 / **960** / 899 / 923 |
| H1 | 240 | 240 | iguais em todas | 233 / **240** / 217 / 232 |
| H4 | 60 | 60 | iguais em todas | 53 / **60** / 45 / 60 |
| D1 | 10 | 10 | iguais em todas | 3 / **10** / 0 / 10 |

Conclusão: a coluna `spread` de uma barra do MT5 é o **menor** spread do período. Com essa regra, o comando
`mt5x resample` rodado em uma base só com o M1 produziu os cinco timeframes **iguais aos do MT5 em todas as colunas
e em todas as barras**. Esse fato também confirma a primeira hipótese da T10.12 (registrado lá).

**Registrado na entrega:** `mt5_extracao/resample.py` e `mt5x resample --symbols X --base M1 --tf M5,M15,H1
[--from] [--to]` (as opções seguem as dos outros comandos: `--base` é o timeframe de origem; `--from` e `--to` são
datas). A origem fica na tabela nova `_resampled` e `mt5x tables` mostra "(montada a partir de M1)". Rodar de novo
não duplica; se a base menor cresceu, a série montada acompanha. Recusa, com o motivo, montar de maior para menor,
timeframe que não é múltiplo e semanal ou mensal.

**Não conferido:** ativos com sessão (B3: `WIN$N`, `WDO$N`, ações), porque a conta de demonstração disponível não
os tem. O alinhamento é pelo relógio da base; em H4 a corretora pode alinhar de outro jeito. Antes de usar em um
ativo da B3, repita a comparação acima com a conta da corretora. Indicadores gravados na tabela de origem não são
copiados para a montada.

- **Objetivo:** extrair uma vez o timeframe menor (por exemplo M1) e obter dele os maiores (M5, M15, H1...), sem
  nova extração e com as mesmas barras que o MT5 daria.
- **Arquivos:** `mt5_extracao/resample.py` (novo), `cli.py`, `tests/test_resample.py` (novo), `docs/`.
- **Passos:**
  1. `resample.resample_bars(df, source_tf, target_tf)`: agrupa pelo início da barra do timeframe maior (no horário
     da base): abertura da primeira, máxima, mínima, fechamento da última, soma dos volumes. Só de menor para
     maior, com o maior múltiplo do menor, até D1 (semanal e mensal dependem do calendário da corretora e ficam de
     fora). Uma barra maior com menos barras menores do que o esperado é válida (mercado parado), como no MT5.
  2. **A regra da coluna `spread` é decidida medindo**, não supondo: extraia M1 e M5 do mesmo período no MT5 real,
     monte o M5 a partir do M1 com cada regra candidata (primeira, mínimo, máximo, última) e fique com a que
     reproduz a coluna do MT5. Registre aqui a medição. Isso importa por causa da T10.12.
  3. `mt5x resample --symbols X --from M1 --to M5,M15,H1 [--from-date --to-date]` grava as tabelas dos timeframes
     maiores (upsert, como a extração) e registra a origem. Indicadores gravados na tabela menor não são copiados.
  4. Marque a origem: a tabela montada não pode passar por extraída. Registre em `_extraction_progress` ou em uma
     tabela própria aditiva, e mostre "montado a partir de M1" em `mt5x tables`.
- **Critérios de aceite:** no período medido, o M5 montado do M1 é **igual** ao M5 extraído do MT5 em abertura,
  máxima, mínima, fechamento e volume de ticks, barra a barra; a diferença na coluna `spread`, se houver, fica
  registrada com números.
- **Verificação:** `pytest -q` (dados sintéticos) e a comparação real acima no host.
- **Armadilhas:** horário da corretora × UTC (use a base como está gravada); barras de sessões que não começam em
  múltiplo do timeframe (B3 abre 09:00: M30 e H1 alinham na hora cheia, H4 depende da corretora: confira com o MT5).

### T11.2 — Backtest em vários ativos ✅

**Registrado na entrega:** `mt5x robots backtest <robô> --symbols A,B,C --tf H1` (`backtest.run_many`), para robôs
MQL5 e estratégias Python. Um teste por ativo, quadro comparativo, cada execução gravada; um ativo que falha não
interrompe os outros e o código de saída é 1 se algum falhar. Com o MT5 aberto e sem `--close-terminal`, o comando
para com um aviso só. `mt5x robots battery <robô> --symbol X` escolhe o ativo avaliado (sem a opção, vale o
backtest mais recente). A aprovação passa a guardar o ativo e o timeframe (`_robot_checks.symbol` e `.timeframe`,
colunas aditivas) e a trava de demo **recusa iniciar o robô em um ativo ou timeframe diferente do aprovado**.
Não há resultado "de carteira": cada ativo é um teste independente, e a saída diz isso.
**Execução real (2026-10-12, host, ticks reais):** o robô do tutorial em EURUSD e GBPUSD H1, de 2026-06-01 a
2026-09-30, mais um ativo inexistente: 53 e 54 operações, o terceiro com o motivo da falha, 66 s no total, código
de saída 1.

- **Objetivo:** testar o mesmo robô ou estratégia em uma lista de ativos e ver o resultado lado a lado.
- **Arquivos:** `robots/backtest.py`, `robots/battery.py`, `cli.py`, `tests/test_robots_multi.py` (novo).
- **Passos:**
  1. `mt5x robots backtest <robô> --symbols A,B,C --tf M5 [...]`: roda um ativo por vez (robô MQL5: um Strategy
     Tester por ativo, com o terminal fechado uma vez só), grava cada execução e imprime um quadro: operações,
     acerto, profit factor, resultado, queda máxima e o motivo quando um ativo falha. Um ativo que falha não
     interrompe os outros; o código de saída é 1 se algum falhar.
  2. `--json` devolve a lista de execuções e o resumo.
  3. `mt5x robots battery <robô> --symbol X` escolhe de qual ativo é o backtest avaliado (hoje vale o mais recente).
     A aprovação da bateria passa a registrar o ativo e o timeframe; a trava de demo exige que sejam os mesmos do
     início.
  4. Sem agregação "de carteira" nesta tarefa: cada ativo é um teste independente, e o texto diz isso.
- **Critérios de aceite:** três ativos, um deles sem dados: dois resultados e um motivo; a bateria aprovada em um
  ativo não libera o início em outro.
- **Verificação:** `pytest -q`; no host, um robô em dois ativos reais.

#### T11.2 · Campanha em Minha base

O botão **Preparar campanha** começa com todos os ativos que têm dados, todos os timeframes disponíveis e
deriváveis e todos os robôs do catálogo. **Ver prévia de elegibilidade** congela as revisões locais no checkpoint
existente e mostra o estado e o motivo por ativo, timeframe e robô. A confirmação explícita executa somente os
itens admitidos, com um worker. Os testes MQL5 usam o histórico do Strategy Tester em perfil isolado com conta DEMO.

Em **Campanhas salvas**, reabrir um plano atualiza a disponibilidade do ambiente. **Retomar pendentes** conserva o
identificador do plano, reutiliza resultados concluídos no checkpoint e mantém o orçamento cumulativo do lote.
Bloqueios de dados pedem uma nova prévia após a correção. Bloqueios temporários do Tester podem ser resolvidos
reabrindo a mesma campanha após conectar a DEMO. O aceite deste recorte cobre a prévia e a retomada.

#### T11.1/T11.2 · D1 conciliado e janela nativa comum

A formação do D1 na campanha consulta o histórico da corretora quando o MT5 está conectado. Cada dia exige os
mesmos horários, OHLC e volumes de ticks das barras de origem do servidor, e o agregado precisa coincidir com
o D1 nativo. O manifesto registra o servidor, o intervalo conferido, os dias recusados e o hash da referência.
A data da última barra de origem demarca o limite de dias encerrados. Sem referência do MT5, a derivação
continua aplicando a regra conservadora de todas as barras do dia.

Com **Mesma janela para os testes nativos** marcada em **Preparar campanha**, a prévia congela a interseção
dos intervalos elegíveis para os Experts MQL5. Um pregão recusado dentro dessa interseção impede a execução
do lote comparável e aparece na prévia. A retomada usa as mesmas datas e o servidor da referência.

**Aceite no Linux com Wine em 28/11/2026.** Pelo atalho, o HDK_BbRsi concluiu os 19 períodos nativos de EURUSD
com a mesma janela de 25/08 a 26/11 e 100% de ticks reais na MetaQuotes-Demo. Os 19 relatórios confirmaram
as datas do plano. O D1 teve 68 barras na derivação e no Strategy Tester. A janela excluiu o primeiro pregão
parcial e usou 27/11 como limite superior exclusivo.

### T11.3 — MT5 oculto ✅

**Registrado na entrega:** `[MT5] hidden = true` (padrão `false`) e `hidden_display = :99`; para uma execução só,
`MT5X_HIDDEN=1 mt5x ...` (e `MT5X_HIDDEN=0` desliga). `bootstrap/display.py` inicia o Xvfb quando preciso e monta o
ambiente dos processos do Wine (DISPLAY da tela virtual, sem WAYLAND_DISPLAY). Usam esse ambiente: a ponte
(`scripts/mt5-bridge.sh`, que pergunta ao próprio Python do projeto) e, por ela, o terminal aberto na extração; o
MetaEditor; o Strategy Tester; e o início do robô. `mt5x mt5 status` diz se o terminal desta instalação está aberto
e, com o modo ligado, lembra que ele está fora da vista; `mt5x mt5 show` grava uma captura da tela virtual (precisa
do ImageMagick). O `doctor` ganhou a verificação "MT5 oculto".

**Conferido no host (2026-10-12, Manjaro, sessão Wayland com XWayland, Wine 11.17):** primeiro a linha de base, com
o modo desligado: a lista de janelas da tela real (`xwininfo -display :0 -root -tree`) mostrou 62 janelas do MT5.
Com `MT5X_HIDDEN=1`: uma extração (EURUSD M15) e um backtest com ticks reais rodaram do começo ao fim com **0
janelas do MT5 na tela real** e 61 na tela virtual, amostradas a cada 4 s durante o teste; o backtest deu o mesmo
resultado do modo visível (53 operações, profit factor 0,68); a captura de `mt5x mt5 show` mostrou o terminal.

**Limites:**
- A tela virtual continua ativa depois dos comandos (processo pequeno); a ponte iniciada no modo oculto precisa ser
  reiniciada para voltar à tela real (`./scripts/mt5-bridge.sh restart` com o modo desligado).
- Diálogos do MT5 que pedem clique (login, atualização) ficam invisíveis: use `mt5x mt5 show` se algo travar.
- A interface gráfica do programa (`./run.sh`) não foi testada com o modo ligado; os comandos `mt5x` foram.
- **Windows:** o terminal é iniciado minimizado e sem tomar o foco (`STARTUPINFO`). Só simulado em teste: linha no
  checklist do Windows. Não é "oculto" de verdade: aparece na barra de tarefas.

- **Objetivo:** extrair, testar e operar sem a janela do MetaTrader 5 aparecer na tela.
- **Arquivos:** `mt5_extracao/bootstrap/display.py` (novo, só biblioteca padrão), `scripts/mt5-bridge.sh`,
  `robots/mt5_tools.py`, `config_builder.py`, `config/config.ini.example`, `doctor.py`, testes.
- **Passos:**
  1. Chave `[MT5] hidden = false` (padrão: nada muda para quem já usa).
  2. **Linux:** com `hidden = true`, o terminal, o MetaEditor e a ponte rodam em um display virtual (Xvfb) próprio
     e fixo, mesmo havendo uma tela real. `display.ensure()` inicia o Xvfb se preciso e devolve o `DISPLAY`; a
     ponte e `run_windows_command` passam a usá-lo. `mt5x doctor` diz se o modo oculto está ativo e se o Xvfb existe.
  3. **Ver o terminal quando precisar:** `mt5x mt5 show` tira uma captura da tela virtual para um arquivo (com o
     que estiver instalado: `import`/`xwd`), e a documentação explica como desligar o modo oculto.
  4. **Windows:** iniciar o terminal minimizado, sem tomar o foco. Não validado: linha no checklist do Windows.
- **Critérios de aceite:** no host, com `hidden = true`, uma extração e um backtest rodam do começo ao fim sem
  nenhuma janela do MT5 na tela real (conferido listando as janelas do display real) e com os mesmos resultados.
- **Armadilhas:** o terminal precisa de um display para abrir; diálogos que pedem clique (login, atualização)
  ficam invisíveis: por isso o passo 3 e os avisos da T11.4. Um terminal oculto operando não pode ser esquecido:
  o `doctor` e o `mt5x status` têm de dizer que ele está aberto.

### T11.4 — Avisos em pop-up das ações executadas ✅

**Registrado na entrega:** `mt5_extracao/notify.py` e a chave `[APP] notifications`. **Vem ligada nas instalações
novas; em um `config.ini` que já existe é preciso acrescentar `notifications = true`** (sem a chave, o padrão do
código é desligado, para não surgirem pop-ups em quem não pediu). No Linux usa `notify-send`; sem ferramenta, sem
sessão gráfica ou desligado, o aviso vira só uma linha de log. `send` nunca levanta erro, e um teste garante que um
notificador quebrado não derruba o comando.

- **Ações do programa que avisam ao terminar:** extração e atualização, compilação, backtest (um ou vários ativos),
  bateria (aprovada ou reprovada, com os itens), conferência (`robots check`), início em demo, PARAR TUDO (urgência
  crítica: fica na tela) e a liberação dele, e quando o MT5 é fechado para um teste.
- **Ações do robô:** `mt5x robots monitor <robô> --watch [--interval 15]` consulta posições e negócios pelo magic
  number (somente leitura) e emite um aviso por negócio novo (abertura: lado, volume, ativo e preço; fechamento:
  resultado), por posição sem stop, quando o PARAR TUDO está ativo e quando a leitura do MT5 cai ou volta. O que já
  existia quando o acompanhamento começa não gera aviso. Ctrl+C encerra só o acompanhamento.
- O número da conta aparece mascarado (`•••6000`); nenhum aviso leva senha nem saldo.

**Conferido no host (2026-10-12):** com `notifications = true`, ao fim de uma extração real o serviço de
notificações da sessão recebeu a chamada (capturada com `dbus-monitor`: aplicativo "MT5 Extração", título "Extração
concluída"). `live.watch` rodou duas consultas contra o MT5 real pela ponte restrita, sem erro.

**Não conferido:** os avisos de operações de um robô em conta (o início em demo, T8.7, ainda não foi validado); a
aparência do pop-up na tela (só a entrega ao sistema foi capturada); e o balão do Windows (PowerShell), só simulado:
linha no checklist. A interface gráfica do programa não ganhou avisos nesta tarefa, só os comandos `mt5x`.

- **Objetivo:** com o MT5 oculto, a pessoa fica sabendo do que aconteceu por avisos do próprio sistema.
- **Arquivos:** `mt5_extracao/notify.py` (novo, só biblioteca padrão), `robots/live.py`, `cli.py`,
  `config_builder.py`, `config/config.ini.example`, testes.
- **Passos:**
  1. `notify.send(título, texto, urgência)`: no Linux usa `notify-send`; no Windows, um balão pelo PowerShell (não
     validado: checklist). Sem ferramenta ou sem sessão gráfica, vira só registro em log. Nunca levanta erro: um
     aviso que falha não pode derrubar uma extração.
  2. Chave `[APP] notifications = true`. Nunca coloque senha, número de conta inteiro ou saldo em um aviso.
  3. **Ações do programa** que avisam ao terminar: extração e atualização (ok, falhas), compilação, backtest,
     bateria (aprovada ou reprovada), início em demo, PARAR TUDO, MT5 fechado e reaberto.
  4. **Ações do robô:** `mt5x robots monitor <robô> --watch [--interval 15]` consulta posições e negócios pelo
     magic number (somente leitura) e avisa a cada abertura e fechamento, com ativo, lado, volume e resultado;
     avisa também posição sem stop e quando o PARAR TUDO está ativo. Termina com Ctrl+C.
- **Critérios de aceite:** um aviso real aparece no host ao fim de uma extração; com o MT5 simulado, cada negócio
  novo gera exatamente um aviso e nenhum se repete entre consultas.
- **O que não será provado aqui:** os avisos de operações de um robô em conta, porque o início em demo (T8.7)
  ainda não foi validado com o MT5 real.

### Painel macro de resultados (T11.5 a T11.7)

Pedido do dono do projeto em 2026-10-12: ver de forma macro os ativos, seus timeframes, as estratégias aplicadas e
os resultados destacados. Duas visões: **por ativo** (todos os ativos com base, colunas por timeframe; ao escolher o
robô ou a estratégia aparece o resultado) e **por robô** (os ativos e timeframes em que ele teve resultado positivo).

**O que foi medido antes de planejar (host, 8 núcleos):** os backtests rodam em fila, um por vez. Estratégia Python:
0,04 s por combinação (um ano de H1, 6.207 barras). Robô MQL5: 10 a 12 s por teste com ticks gerados e cerca de 30 s
com um ano de ticks reais em H1; o MT5 não abre duas vezes a mesma instalação, então não há paralelismo (várias
cópias portáteis do terminal não foram testadas). Não há limite de quantidade, só de tempo.

**Três regras para o painel não enganar** (valem para as três tarefas):

1. "Positivo" não é "aprovado". Com muitas combinações, algumas dão lucro por acaso. O destaque forte é só de quem
   passou na bateria (robô MQL5) ou na validação (estratégia Python) **naquele ativo e timeframe**.
2. Poucas operações não provam nada: abaixo de 30 operações a célula é marcada como tal, qualquer que seja o lucro.
3. Cada número diz de onde veio: Python (otimista em custo, T10.12), Strategy Tester e em qual modelo.

Cada célula mostra a execução **mais recente** daquela combinação, não a melhor (escolher a melhor seria escolher o
acaso).

### T11.5 — Lote de backtests ✅

**Registrado na entrega:** `backtest.run_batch` e `mt5x robots backtest <r1,r2> --symbols A,B --tfs M15,H1 [--resume]`.
O lote é reconhecido pela vírgula no nome dos robôs ou por `--tfs`. `--param` não vale em lote (cada robô tem os
próprios parâmetros): use `--preset`. A retomada usa `backtest.already_tested`: em robô MQL5, só dispensa o teste se
o código, o preset e o modelo do Tester forem os mesmos.
**Execução real (2026-10-12, host):** 6 estratégias Python × 3 ativos × 4 timeframes (M15 extraído; H1, H4 e D1
montados pela T11.1) = 72 testes em 7 s. Dois robôs MQL5 × 3 ativos × 2 timeframes = 12 testes com ticks reais, de
2026-06-01 a 2026-09-30, com o MT5 oculto: 333 s (cerca de 28 s por teste). O robô com o sinal escrito à mão e o
gerado da declaração deram resultados idênticos nas seis combinações.

- **Objetivo:** preencher a matriz sem digitar um comando por combinação.
- **Arquivos:** `robots/backtest.py`, `cli.py`, `tests/test_robots_batch.py` (novo).
- **Passos:** `mt5x robots backtest <robô1,robô2> --symbols A,B --tfs M15,H1 [--from] [--to] [--preset] [--resume]
  [--close-terminal]`: roda as combinações em fila (`backtest.run_batch`), mostra cada uma ao terminar e o quadro no
  fim; `--resume` pula a combinação que já tem execução gravada da mesma configuração (robô MQL5: mesmo código,
  preset e modelo); uma falha não interrompe as outras; com o MT5 aberto, um aviso só; aviso do sistema ao terminar.
- **Critérios de aceite:** 2 robôs × 2 ativos × 2 timeframes = 8 execuções; interrompido e repetido com `--resume`,
  só roda o que falta.

### T11.6 — Matriz de resultados ✅

**Registrado na entrega:** `robots/matrix.py` (`build`, `cell_status`, `positives`) e, na API pública, `build_matrix` e
`matrix_positives`. Cada célula traz a execução mais recente, a origem do número e o veredito (bateria ou validação,
com a data). Uma aprovação cujo código mudou depois deixa de valer e a célula vira "reprovado", com o motivo. As três
regras têm um teste cada. Só leitura: `build` não roda teste nenhum.

- **Objetivo:** uma função única que o painel (e depois a interface) consome.
- **Arquivos:** `robots/matrix.py` (novo), `sdk.py`, `docs/sdk/api.md`, `tests/test_robots_matrix.py` (novo).
- **Passos:** `matrix.build(db, config)` devolve os ativos com base, os timeframes, os robôs e uma célula por
  (robô, ativo, timeframe) com as métricas da execução mais recente, a origem e a **situação**: `aprovado`,
  `reprovado`, `promissor` (lucro, 30 ou mais operações, ainda sem bateria ou validação), `poucas operações`,
  `negativo`; mais `sem teste` e `sem base` para o que falta. `matrix.positives(m, robô)` dá a visão por robô.
- **Critérios de aceite:** as três regras acima cobertas por teste; execuções auxiliares (bateria completa,
  paridade) não entram.

### T11.7 — Painel visual ✅

**Registrado na entrega:** `robots/panel.py` e `mt5x panel [--out arquivo.html] [--open]` (padrão:
`exports/painel_resultados.html`). Um arquivo só, com os dados embutidos, sem servidor e sem nada baixado da
internet (um teste confere que não há nenhum endereço externo). Visão **por ativo**: matriz ativo × timeframe do
robô escolhido, com o número em destaque à escolha (resultado, profit factor, operações ou queda máxima). Visão
**por robô**: um quadro de todos os robôs com quantas combinações há em cada situação e, abaixo, onde o robô
escolhido deu positivo, com os aprovados primeiro. Clicar em uma célula mostra o detalhe (período, origem do número,
veredito). Tema claro e escuro; em tela estreita a matriz rola dentro do cartão. Cada situação tem ícone e texto,
nunca só cor. A página guarda a visão, o robô e o número no endereço (`#robot/mql5:meurobo/return_pct`).

**Conferido com dados reais (2026-10-12, host):** 3 ativos, 4 timeframes, 8 robôs e 84 combinações (72 de
estratégias Python e 12 de robôs MQL5 com ticks reais), aberto em navegador sem interface nas duas visões, nos dois
temas e em largura de celular. Imagens: [por ativo](img/painel_por_ativo.png) e [por robô](img/painel_por_robo.png).

**Achado da conferência, corrigido na matriz:** as estratégias Python em GBPUSD e USDJPY apareciam com profit factor
0,00 porque esses ativos não tinham a especificação de contrato gravada (`mt5x specs`); o backtester usa valores
genéricos e o resultado em dinheiro não vale. A matriz ganhou a situação **não confiável** para esse caso (48 das 72
células Python do teste), que não entra na visão por robô. Outro defeito achado pelo teste: o texto embutido usava um
escape que o `JSON.parse` recusaria se um nome de robô tivesse `<!--`; passou a usar `\u003c`.

**Limites:** o painel é uma fotografia: gere de novo depois de novos testes. Não roda testes nem filtra por período.
A aparência foi vista em capturas de um navegador sem interface, não em uso com mouse e teclado.

- **Objetivo:** o painel que a pessoa abre e entende de relance.
- **Arquivos:** `robots/panel.py` (novo), `cli.py`, `tests/test_robots_panel.py` (novo), `docs/robos.md`.
- **Passos:** `mt5x panel [--out arquivo.html] [--open]` gera **um arquivo HTML só**, com os dados embutidos, sem
  servidor e sem nada baixado da internet. Visão por ativo (matriz ativo × timeframe do robô escolhido), visão por
  robô (onde deu positivo, do melhor para o pior), cor pela situação, tema claro e escuro, legenda fixa com o
  significado de cada cor e o aviso sobre custo. Nenhuma célula usa só cor: sempre texto ou ícone junto.
- **Critérios de aceite:** aberto no navegador com dados reais do host, mostra as duas visões e a imagem fica
  registrada na entrega; nada de senha, conta ou caminho pessoal no arquivo.
- **Fora desta tarefa:** rodar testes a partir do painel (ele é só leitura) e a aba na janela do programa.

### Painel vivo (T11.8 a T11.10)

Pedido do dono do projeto em 2026-10-12: o painel não achado pela interface precisa de um botão de lançamento, e
deve poder executar ações do projeto e se atualizar sozinho, em vez de ser só uma fotografia.

Um arquivo HTML aberto do disco não executa nada no computador. Para ter botões é preciso um servidor local do
próprio projeto. **Regras de segurança, obrigatórias nas duas tarefas do servidor:**

1. Escuta só em `127.0.0.1`; recusa qualquer pedido cujo cabeçalho `Host` não seja `127.0.0.1` ou `localhost`.
2. Uma chave aleatória por sessão; sem ela (no cabeçalho do pedido) nenhuma ação e nenhum dado saem. Impede que
   outra página aberta no navegador dispare ações.
3. Lista fechada de ações, cada uma com parâmetros conferidos contra o que existe (robô do catálogo, ativo da base,
   timeframe conhecido). Nada de comando livre, caminho de arquivo ou texto que vá para um interpretador.
4. Um trabalho por vez, com progresso e resultado visíveis; o que fecha o MT5 pede confirmação na página.
5. **Fora do painel, por decisão registrada:** iniciar robô em conta (o início em demo ainda não foi validado com o
   MT5 real), liberar o PARAR TUDO, editar configuração ou código. Acionar o PARAR TUDO entra, porque é a ação segura.
6. `mt5x audit` confere se o painel está exposto à rede, como faz com a ponte.

### T11.8 — Botão na interface ✅

**Registrado na entrega:** botão **Painel de resultados** na barra da aba Robôs e o item "Painel de resultados" nos
menus Exibir e Estratégias (`UIManager.open_results_panel`). Gera `exports/painel_resultados.html` em segundo plano
com o que há na base e abre no navegador. Conferido em teste com a janela real e em uma captura da aba Robôs.
Quando a T11.9 entrar, o mesmo botão passa a abrir o painel vivo.

### T11.9 — Painel vivo: servidor, atualização e ações sem MT5 ✅

**Registrado na entrega:** `robots/panel_server.py` (só biblioteca padrão), `mt5x panel --serve [--open] [--port N]`
e o botão **Painel de resultados** da interface, que agora sobe o painel vivo dentro do próprio programa (e cai para
o arquivo se a porta não abrir). A página consulta o servidor a cada 2 s (trabalho em curso) e 10 s (matriz) e se
redesenha quando a versão dos dados muda. Botões: **Testar o que falta** (estratégia Python escolhida, em cada ativo
e timeframe com base ainda sem teste), **Montar timeframes** (os maiores, a partir do menor que há na base),
**PARAR TUDO** (com confirmação na própria página) e, no detalhe da célula, **Rodar a bateria neste ativo** e
**Testar de novo**. O progresso e o resultado aparecem na faixa do painel e em um aviso do sistema.

As seis regras de segurança têm teste: pedido sem chave ou com chave errada (403), `Host` de fora ou de outra porta
(403), `Origin` de outra página (403), chave no endereço não vale em `POST`, ação fora da lista e parâmetro que não
existe (recusados com o motivo), segundo trabalho enquanto um roda (409). A lista de ações é `backtest`, `resample`,
`battery` e `stop_all`; o teste trava essa lista. `mt5x audit` ganhou o item P7 (painel só na própria máquina e
com chave).

**Conferido no host (2026-10-12):** `mt5x panel --serve` escutando só em `127.0.0.1`; sem chave 403, com chave 200,
com `Host` de outra máquina 403; uma bateria disparada pela API apareceu na página viva (captura em navegador sem
interface). **Não conferido:** os cliques dos botões em um navegador de verdade (a ação foi disparada pela mesma
chamada que o botão faz, não pelo clique).

**Limites:** o backtest de robô MQL5 pelo painel fica para a T11.10 (ele fecha o MetaTrader 5); o painel vivo só
existe enquanto o `mt5x panel --serve` ou a janela do programa estiverem abertos; a chave muda a cada vez.

- **Arquivos:** `robots/panel_server.py` (novo, só biblioteca padrão), `robots/panel.py`, `cli.py`, `ui_manager.py`,
  `audit.py`, `tests/test_panel_server.py` (novo).
- **Passos:** `mt5x panel --serve [--port N]` sobe o servidor em `127.0.0.1`, abre o navegador já com a chave e fica
  até Ctrl+C. Rotas: a página; `GET /api/matrix` (a matriz atual); `GET /api/job` (trabalho em curso: nome,
  progresso, mensagens, resultado); `POST /api/action` com uma ação da lista. Ações desta tarefa: montar timeframes
  (`resample`), backtest de estratégia Python (célula, linha ou lote), bateria no ativo da célula e PARAR TUDO. A
  página consulta o servidor a cada poucos segundos e redesenha quando a matriz muda; sem servidor (arquivo aberto
  do disco) os botões não aparecem e ela continua sendo a fotografia de sempre.
- **Critérios de aceite:** as seis regras acima, cada uma com teste (pedido sem chave, com `Host` de fora, ação fora
  da lista, parâmetro inexistente, segundo trabalho enquanto um roda); no host, um backtest disparado pelo painel
  aparece na matriz sem recarregar a página.

### T11.10 — Painel vivo: ações que usam o MT5 ✅

**Registrado na entrega:** três ações novas na lista (agora `backtest`, `resample`, `battery`, `stop_all`, `update` e
`specs`; um teste trava a lista e confere que não há nada de iniciar, liberar ou configurar):

- **Atualizar a base** (`update`): busca as barras novas das séries **extraídas** e refaz as **montadas** delas
  (T11.1) com as barras novas.
- **Gravar especificações** (`specs`): grava o contrato dos ativos, o que tira as estratégias Python da situação
  "não confiável".
- **Backtest de robô MQL5** (`backtest`): se o MetaTrader 5 desta instalação estiver aberto, o servidor responde
  428 e **nada roda** até a página repetir o pedido com a confirmação; aí fecha o terminal, testa e religa a ponte.
  Uma estratégia Python nunca pede confirmação nem toca no MT5.

O acesso ao MT5 chega ao painel por uma função dada por quem o abre (`mt5x panel --serve` ou a janela do programa);
sem ela, as ações que precisam do MT5 falham com a explicação.

**Conferido no host (2026-10-12), com o MT5 oculto, disparando cada ação pela mesma chamada que o botão faz:**
especificações de EURUSD, GBPUSD e USDJPY gravadas; base atualizada (3 séries M15) e 9 séries montadas refeitas; teste
MQL5 com o terminal aberto recusado sem a confirmação e executado com ela (45 operações em EURUSD H4, ponte religada);
as 72 combinações Python testadas de novo, e as células "não confiável" caíram de 48 para 0. Durante tudo, 0 janelas
do MT5 na tela real. Imagem: [painel vivo](img/painel_vivo.png).
**Não conferido:** os cliques em um navegador de verdade, e o Windows.

- **Passos:** atualizar a base (`update`) e gravar a especificação de contrato (`specs`), que abrem o terminal
  (oculto, se o modo estiver ligado); backtest de robô MQL5 (célula, linha ou lote), que fecha o terminal desta
  instalação e religa a ponte, sempre com confirmação na página.
- **Critérios de aceite:** no host, com o modo oculto, uma atualização e um teste MQL5 disparados pelo painel; a
  página mostra o progresso e o aviso do sistema chega no fim.

---

## Fase 12 — HADOUKEN 2.0: carteira, Gradiente Linear, painel e estatísticas

Especificação do dono do projeto (2026-10-13), registrada em `Documentation/HADOUKEN_2/PLANO.md` do repositório
HADOUKEN (`projeto-indicadores-mt5`); o andamento real de cada etapa, com o que não foi conferido, está em
`Documentation/HADOUKEN_2/ANDAMENTO.md` de lá. Aqui ficam o painel de status e a parte do mt5x.

### Ponto de retomada (2026-10-13, 08:00, host Linux)

Quem continuar começa aqui. Tudo o que foi feito está em commit, enviado e mesclado; nada ficou só na máquina.

**Onde está cada coisa**

- mt5x (este repositório): tudo no `master`.
- HADOUKEN (`~/Projects/projeto-indicadores-mt5`): veja `Documentation/HADOUKEN_2/ANDAMENTO.md` (estado das etapas
  e lista de pendências) e `TESTES_PAINEL_V7.md` (bateria do painel, correções e a organização da janela).
- `mt5x-safety` (`~/Projects/mt5x-safety`): 1.1.0, igual à `Safety/` 7.1 do HADOUKEN.

**Estado do host**

- `config/config.ini` (não versionado) tem `[ROBOTS] safety_lib_dir` e `library_dirs` apontando para os dois clones.
- Conta do terminal: MetaQuotes-Demo, hedging, saldo de 99.991,90 depois de três compras de teste pelo painel.
  Base com EURUSD em M1, M15, H1 e H4, ticks de 23 dias e a calibração de spread gravada.
- **Nenhum robô está rodando na demo.** O PARAR TUDO está liberado.
- O terminal ficou com a janela organizada (janelas laterais e barras escondidas) e no perfil de gráficos
  "HADOUKEN". O arranjo anterior está em `Config\terminal.ini.antes-do-mt5x`; `[MT5] manage_layout = false` (ou o
  botão TELA do painel) o devolve na próxima abertura pelo programa. O perfil Default tem os quatro gráficos originais.
- Scripts de rascunho e capturas de tela (fora dos repositórios): `~/Projects/mt5x-rascunhos-2026-10-13/`. O
  `t87_start.py` inicia o `HDK_EmaAtr` na demo **dispensando a trava da bateria**; só o dono do projeto o roda.

**Resolvido na rodada de correções de 2026-10-13**

- `mt5x-safety` 1.1.0 publicada, com a correção do bloqueio falso por drawdown; o SDK e o exemplo passaram a usá-la.
- Paridade dos seis robôs repetida com a camada nova: o lado MQL5 não mudou (seção T8.9).
- A organização da janela fecha o gráfico auxiliar (fica um só gráfico, maximizado) e a devolução do arranjo
  anterior foi vista no terminal.
- O `mt5x robots start` confere no log do terminal que o robô foi carregado e, se não foi, não o grava como iniciado.

**Pendências abertas, por ordem de importância**

1. **T8.7, o que falta:** uma operação de verdade de um robô automático em demo (ordem, aviso e `monitor` com
   posição aberta). Depende de sinal de mercado e de um robô aprovado, ou do script que dispensa a trava. A
   conferência do log pelo `start` tem teste automático, mas não foi exercitada pelo comando real, porque ele exige
   bateria aprovada. Recompilar um robô não recarrega o que já está no gráfico (é preciso reabrir o terminal).
2. **Backtester Python sem limite de margem:** resultados abaixo de −100% e entradas que a camada de segurança
   bloquearia (ORB). Sem tarefa ainda; precisa da margem por lote, que a ponte hoje não fornece.
3. **Bloqueio falso por drawdown:** corrigido no MQL5, sem teste automático (não há como rodar MQL5 no CI).
4. **Organização da janela:** identificadores lidos só do build 6258; o clique no botão TELA não foi feito no
   terminal (o arquivo de "desligado" foi criado à mão); Windows não visto.
5. **T12.2:** comparar o risco calculado no MQL5 com o do Python em mais de uma posição e em conta netting.
6. **T12.3 em diante:** guardião com orçamento por robô (dá uso às operações supervisionadas), ordens pendentes no
   executor, Gradiente Linear, abas novas do painel, estatísticas e copiloto.
7. **Não são de código:** nenhum robô passa na bateria (as seis estratégias reprovam em EURUSD); não há conta
   netting nem ativos da B3 no host; T10.W (Windows), T10.9 e T10.11 abertas; o PR #1 deste repositório está aberto
   com os commits já no `master` e pode ser fechado.

**Regras da fase:** o mt5x continua sem enviar ordens; no MQL5 só o `HDK_SafeExecutor` envia, altera ou cancela;
ver a conta não dá direito de mexer nela; a paridade dos seis robôs de estratégia não pode mudar; conta real nunca
é o padrão. Cada etapa tem o seu critério de aceite no plano de lá e só é marcada ✅ com ele cumprido.

### T12.0 — Plano e diagnóstico ✅

Plano registrado e código atual levantado (seção "Etapa 0" do andamento). Achados que mudam o caminho: o executor
não cria ordem pendente (a boleta e a grade dependem disso); não existe orçamento de risco global; a `mt5x-safety`
está desatualizada em relação à `Safety/`; não há conta netting no host, então nada de netting (B3) se prova aqui.

### T12.1 — Safety ampliada ⏳

No HADOUKEN: `ENUM_HDK_PERMISSION` e, no `HDK_SafeExecutor`, `SetMandate`, `Adopt`, `ScopeFor`, `SupervisedClose`,
`SupervisedCancel` e `SupervisedCloseAll`, todas auditadas em `MQL5\Files\HDK_Audit`. As funções antigas não
mudaram: seguem restritas ao próprio magic. **Compila** (painel, sentinela e seis robôs de estratégia). **Falta:**
executar uma operação supervisionada, que depende de o guardião da T12.3 chamar essas funções. Os outros itens foram
conferidos depois: a paridade dos seis robôs foi refeita com a `Safety/` 7.1 (T8.9) e, na validação posterior do
D-02/T12.4, as duas camadas produziram as mesmas 690 operações. A `mt5x-safety` 1.3.0 contém os nove arquivos do
manifesto; em 2026-10-14 eles foram comparados byte a byte com a pasta `Safety/` do HADOUKEN. A regra da bateria já
trata `Safety/` como camada permitida e tem testes para aceitar envio dentro dela e reprovar envio direto no robô;
nenhum ajuste adicional foi necessário. T12.1 segue parcial até haver um caminho exercitável para a operação
supervisionada; não foi feita operação em conta.

Atualização da frente F-03 (mesmo dia): `mt5x-safety` 1.4.0 inclui a consolidação de exposição. Em 2026-10-14 rodei a paridade T10.6 dos seis robôs em EURUSD no período
2025-10-01 a 2026-09-30 (Strategy Tester, cada tick). Nenhum cumpriu todos os limites existentes; essa comparação
mede Python × MQL5 e não é uma aprovação operacional:

| Robô | Python × MQL5 | Casadas | Pares até 5% | Diferença do giro | Mediana MQL5/Python |
|---|---:|---:|---:|---:|---:|
| EmaAtr H1 | 58 × 58 | 96,6% | 91,1% | 1,5% | 0,997 |
| Donchian H4 | 32 × 31 | 96,9% | 90,3% | 3,4% | 0,994 |
| BbRsi H1 | 167 × 164 | 96,4% | 77,6% | 2,6% | 0,978 |
| Squeeze H1 | 149 × 149 | 100,0% | 85,2% | 2,5% | 0,986 |
| Pullback H1 | 58 × 55 | 89,7% | 94,2% | 1,2% | 0,990 |
| Orb M15 | 257 × 239 | 91,8% | 36,0% | 1,2% | 0,941 |

**Pendente:** exercitar uma operação supervisionada depois da T12.3, apenas em demo. Nenhuma operação supervisionada
foi executada.

**Divergência de dependências registrada:** a validação restante de T12.1 exige T12.3, mas a tabela faz T12.2
depender de T12.1 e T12.3 depender de T12.2. A sequência forma um ciclo. É preciso esclarecer se T12.2 pode avançar
com a implementação da Safety enquanto a operação supervisionada fica para T12.3, ou se a ordem deve ser revista.
Até essa decisão, T12.1 permanece parcial e T12.2 não é iniciada.

*Harmonização de 2026-10-14:* na frente F-03 a T12.3 passou a constar como "em implementação autorizada", o que
indica a escolha de avançar com a T12.3 antes de fechar a T12.1. A ordem formal (T12.1 → T12.2 → T12.3) ainda
precisa da confirmação do dono do projeto; nada foi reordenado nesta harmonização.

### T12.2 — Carteira somente leitura ⏳

- HADOUKEN: `HDK_PortfolioRegistry.mqh` e o robô `HDK_AccountGuardian.mq5`, que só observa, avisa e grava
  `Common\Files\HDK_portfolio_<conta>.json`.
- mt5x: `robots/portfolio.py` e `mt5x portfolio` (pela ponte) ou `mt5x portfolio --guardian` (pelo arquivo do
  sentinela). Mostra posições e pendentes de todos os robôs e manuais, o dono de cada uma (pelo magic number do
  catálogo), o risco até o stop, os totais e os ativos com mais de um dono. Chave nova:
  `[ROBOTS] max_account_risk_pct` (0 = não compara; só muda o estado mostrado).
- **Conferido:** seis testes automáticos; leitura real da conta demo, vazia (estado NORMAL); o sentinela carregado
  no terminal real (`expert HDK_AccountGuardian (EURUSD,M5) loaded successfully`), gravando o retrato, lido por
  `mt5x portfolio --guardian` com os mesmos números da leitura pela ponte.
- **Falta para o aceite:** conciliar com o terminal uma conta **com posições, inclusive manuais** (a conta estava
  vazia, então nenhum cálculo de risco foi comparado); ver o quadro desenhado e a trava de "um sentinela por
  terminal"; comparar o risco calculado no MQL5 (`OrderCalcProfit`) com o do Python (valor do tick); conta netting.

### T12.L — Organização da janela do MT5 ✅

Pedido do dono do projeto (2026-10-13): ligada por padrão e fácil de desligar, deixar o MT5 só com o gráfico do que
está sendo operado. O MQL5 não fecha janelas do terminal e o projeto não usa DLL, então quem organiza é o mt5x, com
o terminal fechado, logo antes de abri-lo (`live.organize_window`, chamado pelo `start`):

- `robots/layout.py`: `apply` põe `IsVisible=0` nas janelas laterais e nas barras de ferramentas em
  `Config\terminal.ini` e guarda o arquivo original uma vez; `restore` o devolve; `prepare_profile` monta o perfil
  de gráficos "HADOUKEN" com um gráfico auxiliar maximizado, para o gráfico do robô também nascer maximizado.
- Liga e desliga: `[MT5] manage_layout` (padrão `true`) ou o botão TELA do painel do HADOUKEN, que grava
  `Common\Files\HDK_LAYOUT_OFF.txt`. Desligada, o arranjo anterior é devolvido na abertura seguinte.
- **`close_terminal` agora pede para o terminal fechar** (`taskkill` sem `/F`) antes de encerrar à força. Fechado à
  força ele não gravava a configuração nem o perfil; era a causa de o robô anterior sumir do gráfico (T8.7).
- Falha ao organizar nunca impede o início do robô.

**Conferido no host**, em tela virtual de 1280×800: terminal sem as quatro janelas e sem as barras, um só gráfico,
maximizado (o painel fecha o gráfico auxiliar); com a organização desligada, a abertura seguinte devolveu o arranjo
anterior. Sete testes automáticos (`tests/test_robots_layout.py`).
**Não conferido:** o caminho do `mt5x robots start` de ponta a ponta com um robô aprovado (o teste chamou as mesmas
funções por um script); o clique no botão TELA; outro build do MT5; Windows.

### T12.P — Painel responsivo e bateria de testes ✅

Bateria nos dois painéis, com os relatórios em `docs/bateria_painel_resultados.md` (navegador, quatro correções) e,
no repositório HADOUKEN, `Documentation/HADOUKEN_2/TESTES_PAINEL_V7.md` (catorze problemas, onze corrigidos). O
painel do MT5 passou a escolher sozinho entre as disposições compacta, normal e ampla e a ajustar o tamanho para
caber. **Defeito grave achado e corrigido lá:** o `HDK_RiskGuard` travava o robô por drawdown quando o terminal
abria com a conta ainda zerada.

### Revisão das etapas do painel e da organização da janela (2026-10-13)

Pedido do dono do projeto: rever as etapas do painel e a questão da organização da janela do MT5, com a
possibilidade de ajustá-la pelas opções da interface. **Só revisão e plano: nenhum código mudou.** Foram lidos
`robots/layout.py`, `robots/live.py`, o diálogo Configurações (`ui_manager.open_settings`), `config_builder.py` e,
no HADOUKEN, `PLANO.md`, `ANDAMENTO.md`, `TESTES_PAINEL_V7.md` e os parâmetros do `HDK_HADOUKEN_Painel.mq5`. Os
documentos do HADOUKEN **não foram alterados**; o que muda lá está indicado em cada item.

**Achados sobre a organização da janela (T12.L)**

1. **É tudo ou nada.** `layout.apply` esconde as quatro janelas laterais e as três barras juntas, e a única chave é
   `[MT5] manage_layout`. Não dá para manter a Observação do Mercado e fechar o resto, por exemplo.
2. **Os identificadores estão em pares.** `32843` e `32845` aparecem como "Observação do Mercado / Navegador" e
   `32841` e `32846` como "Caixa de Ferramentas / Testador": não se sabe qual número é qual janela. Escolher janela
   por janela exige descobrir isso no terminal antes.
3. **Devolver o arranjo anterior regrava o `terminal.ini` inteiro** com a cópia guardada na primeira organização.
   Tudo o que o terminal gravou nesse arquivo depois disso (não só a visibilidade das janelas) volta ao valor
   antigo. O conteúdo completo desse arquivo não foi inventariado, então o tamanho do risco não é conhecido.
4. **Só vale quando o programa abre o terminal por `mt5x robots start`.** Abrir o MT5 pela ponte, pela interface
   ou à mão não organiza nada, e o botão TELA do painel não tem efeito na hora: só grava a escolha.
5. **Há três interruptores para a mesma coisa:** a chave do `config.ini`, o parâmetro `InpManageLayout` do painel e
   o arquivo `HDK_LAYOUT_OFF.txt` (botão TELA). Hoje qualquer "desligado" vence. A regra não está escrita em lugar
   nenhum para o usuário.
6. **O diálogo Configurações da interface só mostra.** Ele exibe a conta, os caminhos e manda editar o arquivo e
   reiniciar. Não existe hoje nenhuma opção editável pela interface: a do layout seria a primeira.
7. **Gravar o `config.ini` pelo programa apaga os comentários.** `config_builder.write_config` regrava o arquivo
   pelo `configparser`. Quem partiu do `config.ini.example` (comentado) perderia as explicações na primeira
   alteração feita pela interface.
8. **Achado 12 da bateria do painel continua marcado como aberto** ("cada início acrescenta um gráfico ao
   perfil"). O perfil próprio "HADOUKEN" apaga os gráficos anteriores a cada início, o que deveria resolver, mas
   isso não foi conferido de novo depois da mudança.
9. **Seguem sem conferência:** o clique no botão TELA, outro build do MT5 e o Windows (já registrados na T12.L).

**Achados sobre as etapas do painel (T12.P e T12.6)**

1. **A etapa 6 foi feita pela metade e fora de ordem.** As três disposições (compacta, normal, ampla) entraram
   antes das etapas 3 a 5. Do que falta, uma parte não depende de nada (botão recolhido, quebra de linha no log)
   e outra depende de etapas que não começaram: a aba Boleta e a aba Gradiente precisam das ordens
   pendentes (T12.4), a aba Estatísticas completa é a T12.6A, a aba IA é a T12.7. Hoje o painel de status põe tudo
   sob "T12.6, depende de T12.4", o que trava também o que poderia andar.
2. **Vocabulário fixado na T12.6a.** "Disposição do painel" nomeia compacta, normal e ampla (`InpPanelLayout`);
   "estado do painel" nomeia expandido e recolhido (o botão `—` do v7 recolhe o painel em uma barra); "organização
   da janela do MT5" nomeia o arranjo do terminal aplicado pelo mt5x. "Compacta" não é um estado. A enumeração
   ativa é `ENUM_HDK_PANEL_LAYOUT`; `ENUM_HDK_LAYOUT_MODE` aparece somente no modelo genérico de `HDK_Config.mqh`,
   sem referência no painel v7.
3. **A lista de abas do plano tem 11 e a Fase 13 acrescenta uma** ("Inteligência do Ativo", T13.6). O painel tem
   quatro hoje (Visão geral, Posições, Estatísticas, Log). Não há decisão sobre como 12 abas cabem na disposição
   compacta, que mostra quatro linhas por aba.
4. **Construir em cima do que não foi visto.** A disposição normal, o parâmetro que a força, a paleta clara, o
   ajuste abaixo de 100% e uma tela física foram conferidos na T12.6a. Continuam pendentes Windows, testes de
   negociação em conta apropriada e duas instâncias ao mesmo tempo.
5. **Linha de base registrada em escopo menor.** A T12.6a mediu um gráfico com e sem painel no mesmo terminal;
   a CPU variou entre janelas e não permite atribuir a diferença ao painel. A amostra histórica de oito gráficos
   e painel (7,8% de um núcleo e 377 MB) segue sem par equivalente.

**Etapas revistas** (substituem a linha única "T12.6" como guia de ordem; os critérios de aceite da etapa 6 do
plano do HADOUKEN continuam valendo para o conjunto)

| Passo | O que é | Depende de |
|---|---|---|
| T12.L1 | Organização da janela configurável por partes, devolução sem regravar o arquivo inteiro | ✅ concluída; partes e devolução vistas no terminal real nos testes da T12.L3 |
| T12.L2 | Opções da organização da janela na interface (diálogo Configurações) | ✅ concluída no Linux (vista em tela virtual, temas claro e escuro); Windows não visto |
| T12.6b | Estado recolhido (botão `H`), quebra de linha do log e a aba Configuração | T12.6a, G-02 (arquitetura modular do painel) |
| T12.6c | Abas que dependem de outras etapas: Boleta e Gradiente (T12.4), Carteira (T12.2), Risco e Alertas (T12.3), Estatísticas (T12.6A), IA (T12.7), Inteligência do Ativo (T13.6) | cada aba, a sua |

A T12.L1–T12.L3 foram concluídas; a T12.6a também. As próximas tarefas devem seguir a tabela de dependências acima.

### T12.L1 — Organização da janela configurável por partes ✅

**Registrado na entrega (2026-10-13):**

- Chaves novas em `[MT5]`, todas `true` por padrão: `layout_hide_navigation` (Observação do Mercado e Navegador),
  `layout_hide_toolbox` (Caixa de Ferramentas e Testador), `layout_hide_toolbars` e `layout_own_profile`.
  `manage_layout` segue como interruptor geral. Valor inválido vale o padrão, com aviso no log.
- `layout.apply(data, toolbars, navigation, toolbox)`; uma parte desligada **depois** de já ter sido escondida volta
  como o usuário tinha (pela cópia guardada). `layout.options`, `layout.status`, `layout.has_arrangement`,
  `layout.panel_off` e `layout.set_panel_off`.
- **Devolução seletiva:** `layout.restore` repõe só o `IsVisible` das janelas e barras que o módulo conhece, com o
  valor da cópia guardada, e deixa o resto do `terminal.ini` como está. O arquivo real do host tem dezenas de
  outras seções (`Settings`, `Options`, `Common`...), que antes voltavam ao valor antigo junto. A cópia
  `terminal.ini.antes-do-mt5x` continua sendo criada uma vez e apagada na devolução.
- `mt5x mt5 layout` (estado, com `--json`) e `mt5x mt5 restore-layout` (recusa com o terminal aberto).
- Sem o perfil próprio (`layout_own_profile = false`) o gráfico do robô abre no perfil em que o terminal estava, e
  cada início acrescenta um gráfico a ele (é o achado 12 da bateria do painel; com o perfil próprio há teste de que
  fica um gráfico só).
- **Decisões tomadas sem resposta do dono do projeto** (podem ser revistas): por grupo, e não janela por janela
  (decisão 1); só ao iniciar um robô, como já era (decisão 2).
- **Conferido:** os sete testes anteriores passam sem alteração; nove testes novos em
  `tests/test_robots_layout.py`; `mt5x mt5 layout` rodado no host, lendo o `terminal.ini` real (só leitura).
- **Não feito / não conferido:** o passo 1 (descobrir no terminal qual identificador é qual janela) **não foi
  feito**, porque exige fechar e reabrir o MT5 do host, e por isso as partes são os dois pares, não as quatro
  janelas; nenhuma organização nova foi aplicada ao terminal real nem vista na tela; outro build e Windows.

**Texto original da tarefa:**

- **Objetivo:** escolher o que a organização faz, e devolver o arranjo anterior sem desfazer outras configurações
  do terminal.
- **Depende de:** T12.L.
- **Arquivos previstos:** `robots/layout.py`, `robots/live.py`, `bootstrap/config_builder.py`,
  `config/config.ini.example`, `cli.py`, `tests/test_robots_layout.py`.
- **Passos:**
  1. No terminal real, fechar uma janela por vez e comparar o `terminal.ini`, para saber qual identificador é a
     Observação do Mercado, o Navegador, a Caixa de Ferramentas e o Testador. Registrar o build.
  2. Chaves novas em `[MT5]`, todas com `fallback` igual ao comportamento de hoje (a chave `manage_layout`
     continua sendo o interruptor geral): `layout_hide_side_panes`, `layout_hide_toolbars` e `layout_own_profile`
     (perfil "HADOUKEN" com o gráfico maximizado). Se o passo 1 separar as janelas, uma lista do que esconder em vez
     de uma chave só para as laterais (decisão 1).
  3. `layout.apply` passa a receber o que esconder; `organize_window` lê as chaves.
  4. Devolução seletiva: guardar **quais seções foram alteradas e o valor anterior**, e na devolução repor só
     isso. A cópia `terminal.ini.antes-do-mt5x` de quem já usa continua sendo aceita (base antiga não quebra).
  5. `mt5x mt5` ganha o estado da organização (ligada ou desligada, por quem, o que será escondido, se há arranjo
     guardado) e a devolução sob comando, com o terminal fechado.
  6. Conferir de novo o achado 12 da bateria do painel (gráficos acumulando no perfil) e fechá-lo ou reabri-lo.
- **Critérios de aceite:** com as chaves ausentes, o resultado é idêntico ao de hoje (os sete testes atuais passam
  sem mudança); cada opção desligada deixa a sua parte intacta; depois de organizar, mudar outra configuração do
  terminal e desligar, a outra configuração **permanece**; conferido no terminal real do host em 1280×800.
- **Não conferível no host:** Windows e outro build (vão para o checklist de `validacao_instaladores.md`).

### T12.L2 — Opções da organização da janela na interface ✅

**Registrado na entrega (2026-10-13):**

- `mt5_extracao/ui/settings.py` (novo, `SettingsDialog`): Arquivo > Configurações passou de um texto fixo para dois
  blocos. "Em uso" (conta, terminal, banco, arquivo) e "Janela do MetaTrader 5": a caixa geral, uma caixa por parte
  (desabilitadas com a geral desligada), o estado (ligada, desligada, desligada pelo botão TELA, ligada sem
  nenhuma parte), o que está escondido agora e os botões "Voltar a ligar" (desfaz o desligamento do botão TELA) e
  "Devolver o arranjo anterior agora" (só com o terminal fechado).
- Cada clique grava na hora, com a confirmação na própria janela; se a gravação falha, a caixa volta e a mensagem
  diz o que conferir. A configuração em memória muda junto: não precisa reiniciar o aplicativo.
- `config_builder.set_config_value(path, seção, chave, valor)`: troca só a linha da chave (ou a acrescenta ao fim
  da seção, ou a seção ao fim do arquivo), com escrita atômica. Comentários, ordem e grafia da chave ficam. Serve
  para qualquer opção futura da interface.
- **Decisões tomadas sem resposta do dono do projeto:** a disposição do painel não entrou nesta tarefa (entrou na
  T12.L3, depois da resposta); o botão TELA continua e qualquer "desligado" vence, com a interface mostrando quem desligou (decisão 4).
- **Conferido:** seis testes novos da janela (clique real nas caixas, arquivo com comentários preservado, reabrir
  com o que foi salvo, devolução recusada com o terminal aberto, botão TELA, pasta do MT5 ausente e falha de
  gravação) e três do `set_config_value`; diálogo visto em tela virtual nos temas claro e escuro.
- **Não conferido:** o diálogo na tela real e no Windows; um início de robô de verdade obedecendo às opções (o
  teste chama `live.organize_window`, que é o que o início usa).

**Texto original da tarefa:**

- **Objetivo:** ligar, desligar e ajustar a organização da janela pelo diálogo Configurações, sem editar arquivo.
- **Depende de:** T12.L1.
- **Arquivos previstos:** `ui_manager.py` (ou um painel novo em `mt5_extracao/ui/`), `bootstrap/config_builder.py`
  (gravação de uma chave preservando comentários), `tests/test_ui_main_window.py`, `tests/test_bootstrap_config.py`.
- **Passos:**
  1. Gravar uma chave no `config.ini` **sem regravar o arquivo**: trocar só a linha da chave (ou acrescentá-la na
     seção), mantendo comentários e ordem. Escrita atômica, como as demais.
  2. No diálogo Configurações, o bloco "Janela do MT5": caixa geral "Organizar a janela ao iniciar um robô" e,
     abaixo, uma caixa por opção da T12.L1, desabilitadas quando a geral está desligada.
  3. Mostrar o estado real: se o botão TELA do painel desligou a organização (arquivo `HDK_LAYOUT_OFF.txt`), dizer
     isso e oferecer "voltar a ligar" (apaga o arquivo); se há arranjo anterior guardado, o botão "Devolver o
     arranjo anterior agora", habilitado só com o terminal fechado.
  4. Texto fixo no bloco: a mudança vale na próxima vez que o programa abrir o MT5 para um robô; com o MT5 já
     aberto nada muda na hora.
  5. Leitura do estado e gravação por `run_bg` (regra da Fase 7); o `config` em memória é atualizado junto, para
     não exigir reinício do aplicativo.
- **Critérios de aceite:** marcar e desmarcar muda o `config.ini`, com os comentários do arquivo preservados; o
  início seguinte de um robô obedece; o estado do botão TELA aparece certo; testes com a pasta do MT5 simulada (sem
  MT5 real); mensagens em português com a ação de correção.
- **Armadilhas:** é a primeira opção editável da interface, então a gravação da chave deve servir para as próximas
  (não escrever algo específico do layout); não gravar em `config.ini` nada que seja segredo.

### T12.L3 — "Abrir visão MT5" e disposição do painel nas opções ✅

Respostas do dono do projeto às decisões da revisão (2026-10-13): **1** por grupo, está bom; **2** não só ao iniciar
um robô: poder mudar a opção e aplicar a visão quando quiser; **3** incluir a disposição do painel nas opções e pôr
na interface um botão bem visível de "abrir visão MT5", que respeite as opções escolhidas.

**Registrado na entrega:**

- `robots/view.py` (novo), `open_view(config, close_terminal)`: aplica a organização escolhida e abre o terminal.
  Com ele aberto, só segue se quem chamou autorizou fechar: para a ponte, pede ao terminal que feche, grava,
  abre de novo e religa a ponte (inclusive se a abertura falhar). Com a organização desligada, devolve o arranjo
  anterior. Não coloca nem tira robô de gráfico e não envia ordem.
- **Perfil de gráficos:** a visão usa o perfil "HADOUKEN" **como está**, se ele já existe (ele nasce no primeiro
  início de robô pelo programa). Refazê-lo apagaria o gráfico em que o robô ficou. Sem ele, o terminal abre no
  perfil em que estava, sem `/config` (`mt5_tools.start_terminal` passou a aceitar isso).
- **Disposição do painel:** `[MT5] panel_layout` = `auto`, `compact`, `normal` ou `wide` (os códigos 0 a 3 de
  `ENUM_HDK_PANEL_LAYOUT`, lidos do código do HADOUKEN). No início de um robô que tem o parâmetro `InpPanelLayout`,
  `live.panel_parameters` grava `MQL5/Presets/mt5x_painel.set` (cópia do preset com esse parâmetro trocado; o preset
  do usuário não muda) e o usa. Em "Abrir visão MT5", `layout.set_panel_input` troca a linha `InpPanelLayout=N` nos
  gráficos do perfil próprio, e só nele. Com `auto` e sem perfil, nada disso muda o comportamento anterior.
- **Interface:** botão "Abrir visão MT5" no cabeçalho, com ícone desenhado pelo programa (`ui/icons.py`, Pillow),
  para não depender das fontes do Tk. Em Configurações: a lista "Disposição do painel do HADOUKEN" e o botão
  "Aplicar e abrir o MT5 agora" (a mesma ação). Com o MT5 aberto, pergunta antes de fechar e avisa do efeito sobre
  robô no gráfico, coleta e extração. O trabalho roda por `run_bg`.
- **Linha de comando:** `mt5x mt5 view [--close-terminal]`; `mt5x mt5 layout` mostra a disposição escolhida.
- **Testes automáticos:** onze em `tests/test_robots_view.py` e quatro novos da janela, com o terminal simulado.
- **Testado no MT5 real do host (2026-10-13, build 6258 no Wine, tela virtual de 1280×800 do modo oculto, conta
  MetaQuotes-Demo, sem robô no gráfico), com uma captura de tela a cada passo:**
  1. `mt5x mt5 view` com o terminal fechado e tudo ligado: abriu sem as janelas laterais e sem as barras.
  2. O mesmo com o terminal aberto: recusou sem `--close-terminal`; com ele, fechou, reabriu e religou a ponte.
  3. Perfil próprio criado pela visão (`--symbol EURUSD`): **um gráfico só, EURUSD M15, maximizado**
     ([captura](img/t12_visao_mt5/visao_organizada_1280x800.png)).
  4. Barras e parte de baixo desligadas em uma cópia do `config.ini`: voltaram a aparecer; a lateral seguiu fechada.
  5. O botão "Abrir visão MT5" clicado na interface de verdade (em outra tela virtual), com a configuração real:
     perguntou antes de fechar, reabriu organizado e liberou o botão em 2,6 s.
  6. `mt5x mt5 restore-layout` com o terminal aberto: recusou. Com a organização desligada, a visão devolveu as
     quatro janelas e as barras; a visibilidade de todas ficou igual à do arquivo guardado antes dos testes.
- **Achado no teste real e corrigido:** sem perfil próprio, o terminal abria no perfil do usuário, que no host tem
  um único gráfico salvo **minimizado** (área toda cinza). A visão passou a criar o perfil próprio com um gráfico
  maximizado do ativo em foco quando esse perfil ainda não tem gráfico (`open_view(symbol=...)`, `--symbol`/`--tf`).
- **Efeito colateral do modo oculto, não desta tarefa:** rodando na tela virtual de 1280×800, o terminal regravou
  no `terminal.ini` o tamanho da janela e das áreas laterais (medidas de uma tela 4K viraram medidas de 1280×800).
  Depois dos testes o `terminal.ini` original, guardado antes, foi devolvido. Vale para qualquer uso do modo
  oculto em máquina com tela maior que a virtual; fica como pendência para a T11.3.
- **Não conferido:**
  - **A disposição do painel com um robô de verdade.** Não há robô aprovado na bateria para iniciar pelo programa
    (o script que dispensa a trava é só do dono do projeto), então nenhum gráfico com o painel existiu nos testes.
  - **A visão na tela real do dono** (2560×1980): os testes foram na tela virtual.
  - **O formato do gráfico salvo com robô** (`<inputs>` com `InpPanelLayout=N` no `.chr`) é o que se conhece do MT5;
    no host não há nenhum gráfico com robô para conferir. Se o formato for outro, a linha não é encontrada e
    nada muda (não quebra), mas a disposição não é atualizada.
  - **Arquivo de parâmetros só com `InpPanelLayout`** (início de robô sem preset e disposição diferente de `auto`):
    não se verificou se o MT5 aceita um `.set` parcial. Se não aceitar, o início acusa que o robô não foi carregado.
  - **Depois de reabrir, este programa fica desconectado** até "Verificar conexão" (a interface avisa). A reconexão
    automática não foi feita.
  - Windows.

### Correção: o programa abria sem janela e o MT5 sem a organização (2026-10-13)

Relato do dono do projeto: erro ao iniciar o MT5; depois, só o MT5 aparecia, sem as customizações, e a janela do
programa não podia ser vista nem usada.

**O que se achou** (logs do programa, do MT5 e do sistema, no host):

1. **A causa do erro era a rede.** O Wi-Fi do host oscilou a partir das 14:56 e ficou fora das 15:01 às 15:26. O
   log do MT5 dizia `no connection to MetaQuotes-Demo`; o programa mostrava seis estratégias de conexão que
   falharam, sem dizer que faltava internet.
2. **O programa conectava ao MT5 antes de montar a janela.** Com a conexão lenta ou falhando, ficava de 30
   segundos a mais de 2 minutos sem janela (medido no log: 15:02:34 a 15:04:46), com o MT5 aberto por cima.
3. **O MT5 aberto pela conexão vinha sem a organização**, que só era aplicada ao iniciar um robô ou pelo botão
   "Abrir visão MT5".
4. **Fechar a janela durante a verificação gerava exceção não tratada**, e o encerramento chamava
   `DatabaseManager.close`, que não existia.

**O que mudou:**

- `app.py` não conecta mais na inicialização: a janela é montada e `UIManager.connect_mt5` conecta em segundo
  plano (`run_bg`), com o estado no cabeçalho e a base já extraída disponível enquanto isso. Um segundo pedido
  durante a conexão é ignorado. "Verificar conexão" usa o mesmo caminho.
- Com o terminal fechado, a conexão o abre por `view.open_view`, **já organizado**. Falha ao organizar não impede
  a conexão. Com o terminal já aberto, nada é fechado nem reorganizado.
- Sem ativo pedido, a visão cria o perfil próprio com o **gráfico que o usuário já tinha** (`layout.user_chart`: o
  primeiro gráfico do perfil em que o terminal estava), maximizado. O botão "Abrir visão MT5" usa o ativo clicado
  na lista e, sem ele, o mesmo gráfico.
- `mt5_extracao/connection_help.py` (novo, sem Tkinter): confere a internet por três endereços e escolhe entre
  "sem internet", "abriu e não entrou na conta" e "não abriu", cada um com a ação de correção.
- Depois de conectar, a janela do programa é trazida para a frente (`bring_to_front`).
- `DatabaseManager.close()` e a verificação protegida contra janela já fechada.

**Conferido no host, na tela real, com o MT5 real:** programa aberto por `./run.sh` com o terminal fechado: a janela
ficou pronta em 2 s (16:06:58 a 16:07:00), o MT5 abriu organizado com EURUSD H1 maximizado e conectou em 14 s; as
duas janelas constam na tela. Catorze testes automáticos novos.
**Defeito achado nesse teste e corrigido:** a primeira versão usava o primeiro item da seleção salva como ativo do
gráfico, e abriu "AAAC". Passou a usar o gráfico que o usuário tinha.
**Não conferido:** se a janela do programa de fato fica por cima do MT5 na tela (não há como capturar a tela real
do host, que é Wayland; conferiu-se só que as duas janelas existem); a mensagem de "sem internet" com a rede
realmente fora (só com a rede simulada); Windows.

### O painel na visão do MT5, só para visualização (2026-10-13)

Relato do dono do projeto depois da correção acima: a interface e o gráfico abriram, mas o painel e os seus modos de
visão não apareciam. A visão abria só o gráfico: o painel é um robô e ninguém o colocava lá.

**O que impedia:** `mt5x robots start` exige a bateria de segurança aprovada, e o painel **nunca passa nela**. Rodada
em 2026-10-13 para `hdk_hadouken_painel`: a leitura do código foi aprovada (stop obrigatório, toda ordem pela camada
de segurança, sem DLL, sem preço médio) e a parte estatística reprovou por ter **zero operações**, porque um painel
de operação manual não opera sozinho no Strategy Tester. A trava foi desenhada para robôs automáticos.

**O que foi feito, sem afrouxar a trava de `mt5x robots start`:**

- `view.open_view` passou a pôr o painel no gráfico pelo arquivo de início (`[MT5] view_panel`, `panel_robot`,
  `panel_preset`), na conta conferida. `live.panel_gates` decide o modo:
  - **bateria inteira aprovada:** entra como qualquer robô, com a negociação ligada;
  - **sem ela:** entra **só para visualização**. Exige o robô compilado, conta de demonstração e a leitura do
    código aprovada para o código que está no disco, e a visão **aciona o PARAR TUDO** (`HDK_KILL.txt`), que a
    camada de segurança do HADOUKEN obedece. O painel aparece bloqueado até a pessoa liberar
    (`mt5x robots stop --release`).
- Se alguma exigência falha, a visão abre só com o gráfico e diz o motivo (`panel_note`).
- A conta conferida em cada conexão é guardada em `config/ui_prefs.json`, para a abertura do programa poder pôr o
  painel com o terminal ainda fechado. Sem conta conferida, o painel não entra.
- A disposição escolhida (`panel_layout`) vai no arquivo de parâmetros do painel.

**Por que o PARAR TUDO, e não a chave `AllowLiveTrading=0`:** a primeira versão usava só essa chave do arquivo de
início. No teste real, depois de o programa conectar, `terminal_info().trade_allowed` estava **ligado**. Não se
conseguiu provar pelo Python que o robô ficou impedido de operar, então a chave continua sendo gravada, mas não é
tratada como garantia.

**Conferido no host, com o MT5 real:** `expert HDK_HADOUKEN_Painel (EURUSD,H1) loaded successfully` no log do
terminal; `HDK_KILL.txt` gravado; o programa reconectou. Doze testes automáticos novos, inclusive um de que a trava
de `mt5x robots start` não mudou.
**Não conferido:** o painel na tela (a tela real do host é Wayland e não dá para capturar) e a faixa "BLOQUEADO"
nesta abertura (o log do painel só é gravado quando o terminal fecha; ela foi vista na bateria do painel v7); a
disposição escolhida aparecendo no painel; Windows.
**Achado sem correção:** ao fechar, o terminal deixou a pasta do perfil "HADOUKEN" **vazia**, sem o gráfico do
painel. Como a visão refaz o perfil a cada abertura, o painel volta, mas o que a pessoa desenhar nesse gráfico se
perde. Causa não investigada.

**Decisão do dono do projeto, em aberto:** se um painel de operação manual pode **operar** em conta demo só com a
leitura do código aprovada (sem a parte estatística, que não se aplica a ele), ou se a bateria deve ganhar um
critério próprio para painéis. Até lá, operar exige liberar o PARAR TUDO à mão.

### T12.L4 — Painel manual liberado para operar em conta demo ✅

**Decisão do dono do projeto (2026-10-13):** em conta de demonstração o painel de operação manual pode operar sem
bloqueio, a menos que a pessoa queira religar o bloqueio; ele precisa estar liberado para os testes. Responde à
decisão em aberto da seção "O painel na visão do MT5".

**Registrado na entrega:**

- `live.panel_gates`: o painel manual em conta demo entra com a negociação ligada e **sem** o PARAR TUDO. Continuam
  exigidos o robô compilado, a conta de demonstração conferida e a leitura do código aprovada para o código que
  está no disco. Conta real nunca entra por aqui.
- **Quem é "painel manual":** `live.is_manual_panel` usa a evidência do Strategy Tester. No teste mais recente do
  código atual, o robô não fez nenhuma entrada sozinho. Um robô que opera sozinho, posto como painel em
  `[MT5] panel_robot`, ou sem teste do código atual, continua abrindo só para visualização, com o PARAR TUDO. Sem
  isso a liberação seria um atalho para pular a bateria de qualquer robô.
- **Religar o bloqueio:** `[MT5] panel_demo_blocked = true`, ou a caixa "Manter o painel bloqueado mesmo em conta
  de demonstração" em Arquivo > Configurações. Valor inválido na chave vale como bloqueado.
- **O PARAR TUDO nunca é liberado sozinho.** Se já estava acionado, a visão avisa e o painel aparece bloqueado. O
  diálogo de Configurações mostra o estado e tem o botão "Liberar o PARAR TUDO", que só age com o clique da pessoa.
- **A trava da bateria de `mt5x robots start` para robôs automáticos não mudou** (há teste).
- **Defeito achado e corrigido junto:** na bateria de backtests em paralelo (T7.2), duas gravações simultâneas em
  uma base nova tentavam criar a mesma coluna de `_robot_runs` e uma falhava (`duplicate column name`). A gravação
  passou a ter uma trava; há teste que falha sem a correção.

**Conferido:** 643 testes passando; no host, o PARAR TUDO que a visão tinha acionado foi liberado a pedido do dono
do projeto (`mt5x robots stop --release`).
**Confirmado pelo dono do projeto (2026-10-13):** o painel comprou e vendeu normalmente em conta demo depois da
liberação e da correção do horário (seção seguinte).
**Não conferido:** Windows.

### Correção: horário do painel e reabertura do MT5 sem o painel (2026-10-13)

Relato do dono do projeto, no primeiro teste do painel liberado: impressão de atraso no painel; compra e venda
recusadas por horário; "ao retirar ele continuou restringindo".

**O que os registros mostram** (registro do painel em `MQL5\Files\HDK_Logs` e log do terminal):

1. **A janela de horário do painel é contada no relógio do servidor da corretora**, que no host está 6 horas à
   frente do computador. Às 20:43 (local) o fim foi mudado para 22:30 pela janela de parâmetros do MT5; no servidor
   eram 02:43, e a compra foi recusada com "fora do horário (09:15–22:30)". A mensagem não diz que o horário é o do
   servidor nem que horas são lá.
2. **A visão recoloca o painel a cada abertura com os parâmetros de fábrica** (09:15 a 17:30, o horário da B3),
   então o que se muda pelo F7 se perde quando o programa reabre o terminal.
3. **Fechar o MT5 com o programa aberto o trazia de volta "cru".** Às 20:43:44 o terminal foi fechado; a
   reconexão automática do conector o reabriu doze segundos depois, pelo `mt5.initialize`, sem a organização da
   janela e sem o painel.

**O que mudou:**

- `[MT5] panel_any_hours` e a caixa "Painel opera em qualquer horário" em Configurações: passa `InpUseHours=false`
  ao painel a cada abertura. `live.panel_parameters` agora junta as opções (disposição e horário) em um arquivo só.
- Configurações mostra o **horário do servidor agora** e a diferença para o computador, tirados da última cotação.
  Só afirma com cotação andando (duas leituras com intervalo): com o mercado fechado, a cotação parada daria um
  fuso errado. Essa leitura chega depois, sem atrasar o diálogo.
- `MT5Connector.prepare_terminal`: gancho chamado antes de cada tentativa de conexão. A interface põe nele a
  abertura do terminal já organizado e com o painel, então a reconexão automática também passa por ela.

**Conferido no host, com o MT5 real:** com a opção ligada, o registro do painel passou de "operando 09:15–22:30" a
"operando 24h" (20:54:26). Isso também confirma que o MT5 **aceita um arquivo de parâmetros parcial** (só
`InpUseHours`), item que estava como não verificado na T12.L3. Sete testes automáticos novos; 648 no total.

**Sobre o atraso, o que se sabe e o que não se sabe:**

- Medido durante a queixa: terminal a 2,7% de um núcleo e 327 MB; o programa a 0,4%; a máquina a 24% de CPU e 72%
  de memória. Nenhum dos dois estava sobrecarregando o computador.
- No código do painel: ele se atualiza por um temporizador de **500 ms** (`HDK_TIMER_MS`), e estatísticas e linhas a
  cada segundo; o clique é tratado na hora, mas o que aparece na tela espera o ciclo seguinte. O ping até a
  corretora era de 224 ms.
- **Não medido:** o tempo entre o clique e a resposta na tela. Não há como capturar a tela real do host, então a
  causa do atraso percebido é hipótese, não medida. Reduzir o ciclo ou redesenhar logo depois do clique é mudança
  no MQL5 do HADOUKEN (G-02); depois dela a leitura do código e o teste do Strategy Tester precisam ser refeitos,
  ou o painel volta a abrir bloqueado.

**Confirmado pelo dono do projeto (2026-10-13):** depois da correção, compra e venda pelo painel funcionaram
normalmente em conta demo. É relato dele; nenhuma ordem foi enviada nos testes automáticos.
**Não conferido:** a reabertura organizada depois de fechar o MT5 à mão, no terminal real (só com dublê); Windows.

**Registrado para depois, a pedido do dono do projeto (não é urgente: o estado atual atende):**

- **Resposta do painel ao clique:** reduzir o ciclo de 500 ms ou redesenhar logo depois do clique, e a mensagem de
  recusa dizer que o horário é o do servidor e que horas são lá. É a tarefa **G-17** do backlog (no HADOUKEN).
  Depois de mexer no painel, a leitura do código e o teste do Strategy Tester precisam ser refeitos, ou ele volta
  a abrir bloqueado.
- **Notícias no histórico dos ativos:** o filtro de notícias deve popular a base, em uma coluna, para o estudo das
  estatísticas no futuro. É a tarefa **A-15** ([propostas/EPICO_A_ANALYTICS.md](propostas/EPICO_A_ANALYTICS.md)).

**Próximo passo combinado:** a abertura de ordens na instância HADOUKEN, conforme o plano (ordens pendentes no
executor: D-02 do backlog, primeiro passo da etapa 4 do HADOUKEN 2.0 e da T12.4).

### T12.4, primeiro passo — Ordens pendentes no executor (D-02) ✅

Pedido do dono do projeto (2026-10-13): tratar a abertura de ordens na instância HADOUKEN, conforme o plano, pelo
caminho mais seguro. A entrega é do repositório HADOUKEN (PR #10 de lá) e da `mt5x-safety` (1.2.0); aqui ficam o
plano seguido, a evidência e o que mudou no mt5x.

**Plano seguido, na ordem combinada:**

1. Métodos novos no `HDK_SafeExecutor` (`PlacePending`, `ModifyPending`, `CancelPending`, `CancelAllPending`,
   `CancelExpired`, `PendingCount`) e a contagem do risco das pendentes no `HDK_RiskGuard` (`CheckPendingEntry`),
   **sem alterar o que existia** e sem ligar nada ao painel nem aos robôs.
2. Teste só no Strategy Tester: o robô de teste recusa iniciar fora dele, então nenhuma ordem de teste foi para conta.
3. Paridade: os seis robôs com a camada nova e com a antiga, mesmo período, operação por operação.
4. `mt5x-safety` 1.2.0 com os mesmos arquivos.
5. Painel compilado de novo, com o teste no Strategy Tester e a leitura do código refeitos.
6. Merge.

**Decidido com o dono do projeto:** sem o guardião com orçamento (T12.3), o risco de uma pendente conta só no
limite do próprio robô, como uma posição aberta. A reserva na conta inteira (F-05) entra com o guardião.

**Evidência (host Linux, MT5 build 6259 no Wine, 2026-10-13):**

- Compila sem erros nem avisos, em pasta separada da instalação (`/include` do MetaEditor).
- Teste das pendentes: **50 de 50 conferências** (EURUSD H1, cada tick). Entre elas: recusa sem stop, do lado
  errado do mercado e com volume fora do passo; stop-limite e validade com data; cancelamento por idade; pendente
  que executa e vira **posição com stop**; o risco passa de pendente para posição; preço médio recusado.
- **Os seis robôs de estratégia fizeram as mesmas 690 operações** (horário, resultado e volume) com a camada nova e
  com a antiga: EURUSD, ticks reais, 2025-10-01 a 2026-09-30. A comparação foi direta porque o período padrão da
  paridade mudou (a base de EURUSD cresceu) e a tabela da seção T8.9 deixou de ser comparável.
- Painel: compilado com a camada nova, leitura do código aprovada, teste do código atual sem entradas sozinho: a
  visão continua abrindo-o liberado em conta demo.

**O que mudou no mt5x:** o SDK passou a declarar a `mt5x-safety` 1.2.0 (`scaffold.DEFAULT_SAFETY_VERSION`, o
exemplo e a documentação do SDK). Quem já tem a 1.1.0 instalada na pasta do MT5 troca com `--upgrade-safety`.

**Achados no caminho:**

- A corretora arredonda a validade da ordem ao minuto.
- O painel no Strategy Tester é lento: 9 dias de ticks reais levaram 4 minutos, e 3 meses passaram de 4 minutos sem
  terminar. É mais um dado para a G-17 (resposta do painel).

**Não conferido:** ordem pendente em conta de demonstração (não há quem as coloque: a boleta não existe); conta
netting; ativo da B3; Windows.
**Não faz parte desta entrega:** boleta no painel (G-05, veio no passo seguinte), cancelamento automático por sinal
ou fim de pregão (E-10), reserva de risco na conta inteira (F-05), recuperação após reinício (E-13), grade (D-06).

### T12.4, segundo passo — Boleta de ordem pendente no painel (G-05) ✅

Pedido do dono do projeto (2026-10-13): seguir com a boleta, como sugerido depois das ordens pendentes. A entrega é
do repositório HADOUKEN (PR #11 de lá) e da `mt5x-safety` (1.3.0); aqui ficam o que foi feito, a evidência e o que
mudou no mt5x.

**O que o painel ganhou:** a aba "Boleta", a quinta. Tipo (limite ou stop), direção, preço escolhido pela distância
do mercado em passos de dez ticks, prévia de lote, risco, stop e alvo, botão de envio (que mostra o motivo quando
não pode enviar) e a lista das pendentes do robô, com `×` em cada uma e "Cancelar todas". Validade pelo parâmetro
novo `InpPendingMaxMin` (240 minutos). Pausa, bloqueio, fim do horário do robô e FECHAR TUDO cancelam as pendentes.
Toda ordem sai pelo `HDK_SafeExecutor`, depois do `HDK_RiskGuard`; o Python continua sem enviar ordem nenhuma.

**Evidência (host Linux, MT5 build 6259 no Wine, conta MetaQuotes-Demo, hedging, EURUSD H1, 2026-10-13).** O teste
foi feito no terminal em tela virtual, clicando no painel e lendo a conta com `mt5x portfolio`; as ordens ficaram a
100 pips do mercado e foram todas canceladas.

- Compila sem erros nem avisos; a checagem estática do HADOUKEN passa.
- Com o robô pausado o envio é recusado, com o motivo na tela.
- Compra limite e venda stop colocadas: 1,26 lote, stop e alvo na ordem, risco de US$ 149,94 cada (0,15% do saldo),
  validade de 239 minutos gravada na ordem. `mt5x portfolio` mostrou as duas, com o risco e o dono certos.
- Terceira ordem na mesma direção recusada: "preço médio bloqueado".
- `×` cancelou só a ordem escolhida; "Cancelar todas", PAUSAR e FECHAR TUDO cancelaram o que havia.
- Depois da versão final do código: compilado pelo `mt5x robots compile`, teste no Strategy Tester (2026-09-21 a
  2026-09-30, ticks reais) sem entradas, leitura do código aprovada ("nenhum envio de ordem fora de Safety/"): a
  visão continua abrindo o painel liberado em conta demo.

**O que mudou no mt5x:** o SDK passou a declarar a `mt5x-safety` 1.3.0 (`scaffold.DEFAULT_SAFETY_VERSION`, o exemplo
e a documentação do SDK). Na biblioteca a aba só aparece para o robô que liga `pend_enabled`; o robô criado pelo
`mt5x robots new` não usa o painel, então nada muda nele além do número da versão.

**Achado no caminho:** a tela virtual do modo oculto (1280x800) é baixa para o painel com o MT5 em 192 DPI; para
ver o painel inteiro o teste usou uma tela virtual de 1920x1080 criada à mão.

**Limitações desta versão:** não se digita o preço (o painel não tem campo de edição); sem stop-limite na boleta;
tipo, direção e distância voltam ao padrão quando o robô reinicia; o risco da pendente conta só no limite do
próprio robô (sem guardião, T12.3); com pendentes nas duas direções a faixa do topo diz "PAUSADO: preço médio
bloqueado", o que é verdade mas confunde.

**Não conferido:** uma pendente executando e virando posição pela boleta (só no teste do Strategy Tester do
executor); cancelamento por fim do horário e por bloqueio de risco; disposições compacta e ampla da aba; conta
netting; ativo da B3; Windows. A paleta clara e a saída física eDP-1 1280×800 foram vistas na T12.6a.

### T12.6a — Painel v7: conferência e vocabulário ✅

- **Objetivo:** não empilhar abas novas em cima do que não foi visto, e dar um nome só a cada coisa.
- **Onde:** repositório HADOUKEN (`TESTES_PAINEL_V7.md`, `PLANO.md`); aqui só o painel de status.
- **Passos:** ver a disposição normal, o parâmetro que força a disposição, o ajuste abaixo de 100% e o tema claro;
  repetir na tela real do dono; medir o terminal sem o painel, para ter a linha de base de desempenho; fixar o
  vocabulário (proposta: "organização da janela" para o MT5, "disposição" para compacta, normal e ampla, "estado"
  para expandido e recolhido, sem um estado chamado "compacto"); verificar se o `ENUM_HDK_LAYOUT_MODE` de
  `HDK_Config.mqh` ainda é usado.
- **Critério de aceite:** a lista "O que não foi testado" do relatório do painel fica só com o que depende de
  mercado, de outra conta ou do Windows.
- **Concluída (2026-10-14):** disposição normal forçada, ajuste abaixo de 100% derivado da fórmula ativa e da
  captura, paleta clara automática e tela física eDP-1 1280×800 vistos; o painel coube também após reduzir a janela.
  A linha de base de um gráfico sem painel foi registrada. O MT5 recusou uma tentativa de VENDA por AutoTrading
  desligado; nenhuma ordem foi executada nem posição alterada. Medições e limitações em
  `Documentation/HADOUKEN_2/TESTES_PAINEL_V7.md` no repositório HADOUKEN.

### T12.6b e T12.6c

Design do painel único aprovado em 2026-10-20; [cobertura PM-00–PM-12](propostas/PAINEL_MODULAR_COBERTURA.md) documentada. G-02 continua fundação; analytics ao vivo, cestas/Close By, Monte Carlo de metas e drift têm recortes próprios. Runtime não iniciado.

Detalhadas no plano do HADOUKEN. A T12.6b depende de G-02 (arquitetura modular), conforme as dependências de
G-03/G-04 no épico; G-02 é a próxima tarefa elegível e T12.6b aguarda sua conclusão. Registro desta revisão: o
**estado recolhido** e o **minimizar**
que já existe precisam virar uma coisa só ou ter papéis declarados; a aba **Configuração** do painel deve mostrar a
organização da janela com as mesmas opções da T12.L2 (lendo o que o mt5x grava), em vez de um segundo conjunto de
interruptores; e é preciso decidir como 12 abas cabem na disposição compacta antes de criar a quinta.

**Decisões do dono do projeto** (antes da tarefa indicada)

| # | Decisão | Antes de |
|---|---|---|
| 1 | Escolher janela por janela (quatro caixas) ou por grupo (laterais, barras, perfil próprio). **Respondida: por grupo** | T12.L1 |
| 2 | A organização deve valer também quando o MT5 é aberto pela ponte ou pela interface, ou só ao iniciar um robô. **Respondida: quando o usuário pedir (T12.L3)**; abrir pela ponte continua sem organizar | T12.L1 |
| 3 | A disposição do painel (automática, compacta, normal, ampla) também entra nas opções da interface. **Respondida: sim (T12.L3)** | T12.L2 |
| 4 | O botão TELA do painel continua existindo ao lado das opções da interface, e qual vence quando divergem (hoje: qualquer "desligado" vence) | T12.L2 |
| 5 | Vocabulário do item 2 dos achados do painel | T12.6a |
| 6 | Como as abas novas cabem na disposição compacta (rolagem, menu, ou abas só nas disposições maiores) | T12.6c |

### T12.3 a T12.8 — a fazer

**Decisão do dono (2026-10-14):** avançar a implementação da Safety em T12.2/T12.3 mesmo com a validação
operacional pendente. Exercitar operações supervisionadas somente após T12.3 e somente em conta demo. A T12.3
(guardião com poder de bloquear) dá uso às operações supervisionadas da T12.1; nenhuma conta real será usada.
A T12.4 começa por ensinar o executor a criar ordens pendentes.

---

## Fase 13 — MT5x Analytics: catálogo de evidências sobre ativos

**Situação reconciliada em02/11/2026:** T13.2/3/3b integradas conforme o painel;
T13.1 e consumidores têm aceites delimitados. O motor T13.4 permanece pendente,
com estudo e recortes P00–P11 no [roteiro ampliado](analytics/DESCOBERTA_PADROES.md).
O levantamento abaixo conserva contexto histórico. Especificação do dono do projeto (2026-10-13), guardada
como veio em [analytics/ESPECIFICACAO.md](analytics/ESPECIFICACAO.md) (as seções citadas abaixo como "§" são de lá).
Esta seção é o plano de implantação: o que já existe no código, onde a especificação e o código divergem, e as
tarefas na ordem.

**Em uma frase:** o Python calcula e valida, com data de validade e amostra, fatos sobre cada ativo (volume
relativo, regime, sazonalidade, probabilidades condicionais) e os publica em um arquivo pequeno; o robô MQL5 só lê.

**Regras da fase** (valem para todas as tarefas):

1. O Python continua sem enviar ordens. Publicar um arquivo de leitura não muda isso.
2. Nenhum dado analítico dá permissão para passar por cima do `HDK_RiskGuard` ou do `HDK_SafeExecutor`.
3. Com o analytics desligado, ou com o arquivo ausente, vencido ou malformado, a decisão de cada robô é a mesma de
   hoje. A paridade dos seis robôs de estratégia não pode mudar.
4. Nenhum fato usa informação posterior ao instante em que ele é dado como disponível (regra *point-in-time*, §8).
5. Toda hipótese testada fica registrada, inclusive as rejeitadas. "Aprovada" quer dizer evidência fora da
   amostra naquele contexto, não recomendação de compra ou venda.
6. Os primeiros modos de uso no robô são só `VISUAL_ONLY` e `NO_ACTION` (§10). Bloquear ou reduzir entrada é a
   T13.7, opt-in por estratégia.
7. Mudanças de schema são aditivas (AGENTS.md): as tabelas por símbolo e timeframe de hoje não mudam.

### T13.0 — Plano e levantamento inicial ✅

Especificação guardada e plano registrado. O levantamento abaixo foi feito lendo o código do mt5x em 2026-10-13;
**o repositório HADOUKEN não foi lido nesta rodada**.

**O que já existe e a fase deve reaproveitar**

| Assunto da especificação | O que existe hoje | Onde |
|---|---|---|
| Montar timeframe maior a partir do M1 (§4.2) | `mt5x resample` (T11.1): abertura da primeira, máxima, mínima, fechamento da última, soma dos dois volumes, `spread` = o menor do período. Conferido barra a barra contra o MT5 real em EURUSD (M5, M15, H1, H4, D1) | `mt5_extracao/resample.py`, tabela `_resampled` |
| Qualidade dos dados (§4.1) | OHLC inconsistente, volume zero, horário duplicado, lacunas e barras por dia, por bloco extraído | `data_quality.py`, `_extraction_log.quality_json`, `mt5x quality` |
| Base de tempo (§4.1) | Uma coluna `time`, no horário da corretora (padrão) ou em UTC, escolhida para a base inteira | `DatabaseManager.time_basis` (T1.6) |
| Ticks e book (§2, item 6) | Extração de ticks por blocos e snapshots do book, pela CLI | `tick_extractor.py`, `book_collector.py` |
| Spread medido | Perfil de spread por hora, calculado dos ticks | `_symbol_specs.spread_profile` (T10.12) |
| Sazonalidade (§5) | Retorno e amplitude médios por hora e por dia da semana (sem volume) | `study.seasonality`, `mt5x analyze` |
| Regime (§5, H05) | "tendência", "lateral" ou "transição" pelo ADX da última barra, com eficiência, R² e percentil do ATR | `strategies/asset_screener.py` (`filter_b`) |
| Validação fora da amostra (§7.3) | Walk-forward, robustez de parâmetros e Monte Carlo, para as estratégias | `strategies/validation.py`, `mt5x validate` |
| Calendário de eventos | CSV opcional `time,symbol,impact` | `[SCREENER] events_file` |
| Pasta comum do MT5 (§9.1) | O caminho de `Common\Files` é resolvido no Windows e no Wine; o mt5x já **lê** de lá (`HDK_trades_<magic>.csv`, `HDK_portfolio_<conta>.json`) | `robots/mt5_tools.common_files_dir` |
| Resultado por robô, ativo e timeframe (§5, "saúde das estratégias") | Execução mais recente de cada combinação, com a situação | `robots/matrix.py` (T11.6) |

**Onde a especificação e o código divergem** (cada item tem a tarefa que decide)

1. **O `resample` atual agrupa pelo relógio, não pela sessão.** Uma barra H4 ou D1 pode juntar dois pregões, e não
   há estado de barra parcial, cobertura nem contagem de barras de origem. Ele também só monta timeframes que o MT5
   tem (o enum `Timeframe`) e só até D1; "qualquer múltiplo de minuto" (M7, M45...) não cabe no enum. → T13.1.
2. **O `spread` da barra montada é o mínimo do período**, porque é assim que o MT5 monta e foi isso que se conferiu.
   A especificação pede que a métrica seja declarada (§4.2). O mínimo é o melhor caso, não um custo. → T13.1: manter
   o mínimo na coluna que imita o MT5 e dar nome próprio a qualquer outra medida.
3. **A base guarda um horário só, e sem "disponível em".** Não há `time_utc` e `time_broker` lado a lado,
   `available_at`, `revision` nem `ingest_batch`: reextrair regrava a barra (upsert da T1.1) sem deixar rastro do
   valor anterior. → T13.1 e T13.2, por tabelas novas ao lado, sem mexer nas de barras.
4. **Não há calendário de sessões.** O horário de sessão do relatório de qualidade é um par fixo (09:00 a 18:30) e a
   atualização "em dia" da interface desconta três dias para o fim de semana. Feriado, pausa, fechamento antecipado
   e horário de verão não existem no código. → T13.1.
5. **Volume real zero e volume desconhecido são o mesmo valor hoje** (a coluna vem zerada do MT5 quando a corretora
   não informa). → T13.1.
6. **Não há catálogo de instrumentos nem rolagem de contrato.** O símbolo é o texto da corretora (`WIN$N`). Como a
   corretora monta a série contínua não foi verificado. → decisão em aberto 2; não entra antes de haver ativos da B3
   no host.
7. **A validação existente é de estratégia, não de hipótese:** não tem correção para múltiplos testes, *purging*,
   intervalo de confiança com dependência temporal nem taxa-base. → T13.4.
8. **O backtester Python é otimista em custo e não limita margem** (pendências registradas na T10.12 e no ponto de
   retomada da Fase 12). Qualquer "expectativa líquida" calculada com ele herda isso. → T13.4 e T13.7: a evidência
   que libera uso no robô vem do Strategy Tester com ticks reais.
9. **O nome `mt5x analytics validate` convive com `mt5x validate` e `mt5x analyze`**, que já existem e fazem outra
   coisa. → T13.2 decide os nomes antes de criar o primeiro comando.
10. **O lado MQL5 mora em outro repositório** (HADOUKEN). A T13.5 e a T13.6 têm uma parte lá, com o plano e o
    andamento de lá, como na Fase 12.

**Não levantado nesta rodada** (cada tarefa começa por conferir o que lhe diz respeito): o código do HADOUKEN
(`StrategySignal`, `StrategyRules`, painel); se um robô no Strategy Tester consegue ler um arquivo da pasta comum
(teste 14 da especificação); o tamanho real da base com M1 de vários anos e o tempo de cálculo; a qualidade do volume
real por corretora.

### T13.1 — Calendário de sessões e barras derivadas (A1)

- **Objetivo:** montar, do M1, barras de N minutos que respeitam a sessão, com estado de qualidade por barra.
- **Depende de:** T11.1.
- **Arquivos previstos:** `mt5_extracao/analytics/calendar.py` e `analytics/resampling.py` (novos), tabelas novas
  `_market_calendar` e `_bars_derived`, `cli.py`, testes novos. `resample.py` e as tabelas de barras atuais não mudam.
- **Passos:**
  1. Calendário por símbolo: sessões observadas em M1 com abertura, fechamento e segmentos, em UTC e no horário da
     corretora. Decisão do dono (2026-10-14): M1 como fonte histórica e `symbol_info` do MT5 como metadado estável;
     não importar nem enriquecer com fontes externas nesta tarefa. O dia de sessão usa `00:00` do servidor por
     padrão, com `--session-anchor HH:MM` para sessão noturna, e gap configurável para separar blocos.
  2. Agregador por sessão para qualquer N inteiro de minutos, com `bar_count`, `coverage_ratio` e `quality_status`
     (`COMPLETE`, `PARTIAL`, `NO_TRADES`, `MISSING`, `CORRECTED`) e a política `partial_last_bar`.
  3. `1D` como sessão e `1440min` como janela de 24 horas, separados.
  4. Volume real: desconhecido diferente de zero.
  5. Atualização incremental: uma ingestão nova cria revisão apenas para as barras cujo conteúdo mudou; as revisões
     anteriores permanecem.
- **Critérios de aceite:** testes 1, 2, 3, 4 (a parte das barras) e 5 da especificação (§14); para um ativo 24 horas
  (EURUSD), as barras derivadas dos timeframes do MT5 continuam iguais às do `resample` atual, que foi conferido
  contra o terminal. Detalhe de funcionamento, limitações e evidência: [T13.1_CALENDARIO_OBSERVADO.md](analytics/T13.1_CALENDARIO_OBSERVADO.md).
- **Verificação desta entrega:** 20 testes focados (11 da T13.1 + 9 legados do `resample`) passaram. Na base local
  lida em modo somente leitura, 3.133 M5, 1.044 M15, 261 H1, 65 H4 e 11 sessões diárias EURUSD tiveram OHLCV igual
  ao agregador legado. Duas repetições integrais ficaram inconclusivas: a primeira terminou aos 79% com 413
  aprovados, 8 pulados, 85 falhas e 98 erros após `OSError: [Errno 28] No space left on device` no tmpfs; a segunda
  chegou à bateria de UI/conector, emitiu marcadores `E` e encerrou com status 143 após cerca de 32 minutos, sem
  resumo final. Os temporários próprios foram removidos; o tmpfs tinha 604 MB livres quando a segunda execução
  terminou. Não há resultado global aprovado nem diagnóstico final das falhas de UI/conector. Nenhuma conexão com
  conta MT5 foi feita. O `doctor` terminou com 16 OK, 2 avisos e 0 falhas; avisos: `pandas-ta` ausente e ponte Wine
  desativada.
- **Armadilha:** não trocar o `resample` atual por este. Os backtests gravados e a paridade usam as barras de hoje.

### T13.2 — Guarda de características com data de disponibilidade (A2)

- **Objetivo:** gravar cada fato com quando foi observado, quando ficou disponível, até quando vale, de qual
  revisão dos dados saiu e com qual versão do algoritmo; e consultar "o que se sabia em tal instante".
- **Depende de:** T13.1.
- **Arquivos:** `analytics/feature_store.py`, `analytics/features.py`, tabelas internas `_feature_definitions` e
  `_feature_values`, `cli.py` e testes.
- **Passos:** registro imutável por versão de algoritmo com dependências; gravação append-only com revisão e origem;
  consulta *as-of* pelo instante em que o valor ficou disponível; execução apenas dos recálculos afetados.
- **Critérios de aceite:** testes 4, 6 e 7 da especificação. A cobertura do recorte e a integração com produtores/publicação estão discriminadas no contrato da tarefa.
- **Decisões:** SQLite para o primeiro ciclo, com SQL e tabelas portáveis pelo SQLAlchemy a PostgreSQL. A base local
  medida tem 329,6 MB e 23 tabelas; PostgreSQL fica para quando volume ou concorrência justificarem. Comandos
  decididos: `mt5x analytics features list|show|values|affected`. Detalhe e limitações:
  [T13.2_FEATURE_STORE.md](analytics/T13.2_FEATURE_STORE.md).
- **Verificação histórica da origem (2026-10-14):** testes focados — 20 aprovados, 2 pulados; suíte completa com Xvfb e `/tmp` —
  **809 aprovados, 10 pulados em 521,99 s**; `doctor` — 16 OK, 2 avisos, 0 falhas (`pandas-ta` ausente e ponte
  Wine desativada). Os dois testes de PostgreSQL desta frente foram pulados porque `MT5X_TEST_PG_URL` não está
  configurada no host; há teste de integração para o job PostgreSQL do CI. CLI `analytics features --help` e
  `git diff --check` passaram. Não foram usados MT5 real, Windows nem fontes externas. O cálculo das características
  continua fora da T13.2; os produtores entram na T13.3.

- **Integração F19/F20 (2026-10-18):** origem canônica843a85a e helper PostgreSQL80fd2f3; correção topológica com histórico preservado. Linha de base1388/12/3; final1398/13/3 em1930,28s, saída0 e cobertura77,44%. PostgreSQL17/13,73s com sentinela público preservado e schemas privados removidos; doctor16/2/0. CLI e fontes do workspace principal conferidos por hash; índice/HEAD/configuração preservados. CI no código4b3302c: Ubuntu1269/142 e Windows1381/30/5, seis checks de execução aprovados; Windows físico permanece pendência. O contrato discrimina a cobertura do store e o fluxo ponta a ponta ainda dependente de produtores/publicação.

### T13.3 — Perfis de volume, sazonalidade e regimes (A3)

- **Objetivo:** as famílias de características da §5 que só dependem de barras: retornos e gaps, volume (médias,
  inclinação, percentil), volume intradiário e RVOL no mesmo horário, volatilidade, tendência e lateralidade,
  sazonalidade e estrutura intradiária.
- **Depende de:** T13.2.
- **Arquivos previstos:** `analytics/volume_profiles.py`, `analytics/market_regimes.py`, testes com séries sintéticas.
- **Passos:** reaproveitar `strategies/indicators.py`, `study.seasonality` e a classificação da triagem em vez de
  reescrever; estados `TREND`, `RANGE`, `TRANSITION` e `UNCERTAIN` com confiança e duração mínima; cada
  característica declara o que "confiança" quer dizer para ela.
- **Critérios de aceite:** algoritmos conferidos em séries sintéticas de resposta conhecida e em pelo menos dois
  mercados diferentes da base; o regime da triagem (`mt5x screen`) e o desta tarefa ou são o mesmo cálculo ou a
  diferença fica documentada.
- **Fica de fora:** liquidez e microestrutura (precisam de ticks e book com cobertura medida) e relações entre
  ativos. Entram como tarefas próprias quando houver dados.

### T13.4 — Hipóteses H01 a H05 e o motor de avaliação (A4)

**Detalhamento solicitado em02/11/2026:** o
[estudo e roteiro P00–P11](analytics/DESCOBERTA_PADROES.md) amplia a gramática para
além de indicadores, preserva H01–H05 e vincula cada incremento aos serviços e
donos existentes. O proprietário pediu esta entrega primeiro, para outro agente
implementar. P00 não conclui o motor: M1 exige P01–P07 ponta a ponta; as famílias
adicionais, hipóteses legadas e observação têm seus aceites P08–P11. O exemplo
“Infut/5h25/1,3%/0,75%” permanece rascunho até definição de sua semântica.

- **Objetivo:** descrever uma hipótese em um arquivo (condição, janela, desfecho, universo, custos), avaliá-la e
  guardar o resultado com amostra, taxa-base, *lift*, expectativa líquida, intervalo de confiança e resultado fora
  da amostra.
- **Depende de:** T13.3.
- **Arquivos previstos:** `analytics/hypotheses.py`, `analytics/pattern_engine.py`, `analytics/validation.py`,
  tabelas `pattern_definitions` e `pattern_evaluations`, definições de H01 a H05, testes.
- **Passos:** formato declarativo; separação cronológica treino, validação e teste, com *purging* e embargo;
  correção para múltiplos testes; intervalo por *bootstrap* em blocos; sensibilidade a custo e atraso; estados
  `DRAFT → EXPLORATORY → VALIDATING → APPROVED → MONITORING → RETIRED`; busca exploratória sempre marcada como tal.
- **Critérios de aceite:** teste 8 da especificação; H01 a H05 avaliadas com dados reais e o resultado publicado em
  relatório, **qualquer que seja ele** (a tarefa não depende de as hipóteses se confirmarem); uma hipótese rejeitada
  continua no catálogo.
- **Armadilhas:** os números de H01 a H05 na especificação (1,5%, 0,5%, 1,15%, 17:25, 0,40%) são exemplos, não
  medidas; o horário de fechamento vem do calendário da T13.1; um gap que aconteceu antes da entrada não é lucro de
  quem entra na abertura.

### T13.5 — Publicador e leitor MQL5 somente leitura (A5)

- **Objetivo:** gravar o retrato das características em um arquivo que o robô lê sem risco de pegar um arquivo pela
  metade ou vencido.
- **Depende de:** T13.3 (publica características) e T12.1 (camada `Safety` do HADOUKEN).
- **Arquivos previstos:** aqui, `analytics/publisher.py`, tabela `feature_publications`, `cli.py`, testes; no
  HADOUKEN, `Include/Framework/HADOUKEN/Analytics/` (`HDK_AnalyticsTypes`, `HDK_AnalyticsReader`).
- **Passos:** CSV com os campos da §9.1 e manifesto com versão e hash; arquivo temporário, conferência e troca
  atômica; pasta resolvida por `mt5_tools.common_files_dir`; leitor que devolve `UNAVAILABLE` ou `STALE` em vez de
  um valor neutro inventado; prazo de validade por característica.
- **Critérios de aceite:** testes 9, 11 e 14 da especificação; conferido no MT5 real do host (Wine); o Windows fica
  no checklist de [validacao_instaladores.md](validacao_instaladores.md).
- **Decide antes de começar:** se o leitor funciona dentro do Strategy Tester (o Tester tem pasta de arquivos
  própria) e, se não, como um teste reproduz o que o robô veria; CSV ou a cópia em SQLite da §9.3, medindo.

### T13.6 — Tela de pesquisa no mt5x e aba no painel do HADOUKEN (A6)

**Detalhamento aditivo do App — 30/10/2026:** o
[Dashboard Contínuo de Ativos e Robôs](../mt5_extracao/dashboard/PROMPT_DASHBOARD.md)
registra seleção de ativo ou robô, faixas contínuas, leitura canônica point-in-time,
priorização, exportação HTML autossuficiente, sequência por PR e matriz de aceite.
DASH-00 conclui somente o registro do plano; DASH-01…14 ainda não implementadas.
A primeira fatia local não depende da publicação MQL5; hipóteses, governança e
integração HADOUKEN conservam suas dependências e qualificações originais.

- **Objetivo:** ver as características, as hipóteses e a origem de cada número.
- **Depende de:** T13.4 e T13.5; T7.2 (tabelas da interface) e T12.6 (abas do painel do HADOUKEN).
- **Arquivos previstos:** aqui, um painel novo em `mt5_extracao/ui/` ou uma aba no painel de resultados do
  navegador (decidir na tarefa: o painel vivo da T11.9 já tem servidor, atualização e gráficos); no HADOUKEN,
  `HDK_AnalyticsPanel`.
- **Critérios de aceite:** filtros, mapa por dia e hora, distribuição condicional, catálogo de hipóteses com
  amostra, validade e fonte; no painel do MT5, idade do dado sempre à vista e aviso de dado vencido.

### T13.7 — Estratégia × regime e pilotos opt-in (A7)

- **Objetivo:** medir o resultado de cada estratégia condicionado ao regime e permitir que uma estratégia, por
  escolha explícita, use uma evidência aprovada para bloquear a própria entrada ou reduzir o risco.
- **Depende de:** T13.5, T12.3 (guardião com orçamento) e de haver robô aprovado na bateria.
- **Arquivos previstos:** `analytics/strategy_fitness.py`, tabela `strategy_regime_stats`; no HADOUKEN,
  `HDK_AnalyticsPolicy`.
- **Critérios de aceite:** teste 10 da especificação (com o analytics desligado nada muda); bateria, paridade e
  walk-forward sem regressão; a política só reduz, nunca aumenta volume ou orçamento; evidência do Strategy Tester
  com ticks reais, não só do backtester Python.

### T13.8 — Deriva, alertas e governança das regras (A8)

- **Objetivo:** acompanhar as regras aprovadas e rebaixar sozinho a que deixar de se sustentar.
- **Depende de:** T13.4 e T13.7.
- **Arquivos previstos:** `analytics/monitoring.py`, avisos por `notify.py`.
- **Critérios de aceite:** regra instável passa de `APPROVED` para `MONITORING` ou `RETIRED` com o motivo gravado;
  trilha de quem aprovou, quando e com qual evidência; política de retenção e de cópia de segurança definida.

### Decisões em aberto (do dono do projeto, antes da tarefa indicada)

| # | Decisão | Antes de |
|---|---|---|
| 1 | De onde vem o calendário de sessões e quem mantém feriados e horários especiais | T13.1 |
| 2 | Série contínua de WIN/WDO: só para estudo ou também para características de execução (nunca executar em preço ajustado) | T13.1, quando houver ativos da B3 |
| 3 | Aceitar timeframes que o MT5 não tem (M7, M45...) ou só os do enum `Timeframe` | T13.1 |
| 4 | Nomes dos comandos `mt5x analytics ...`, dado que `validate`, `analyze` e `report` já existem | T13.2 — resolvida: `features list/show/values/affected` |
| 5 | O que "confiança" significa em cada característica publicada | T13.3 |
| 6 | SQLite ou PostgreSQL para as tabelas novas; CSV ou SQLite para o retrato lido pelo MT5 (medindo) | T13.2 — resolvida: SQLite com SQLAlchemy; formato do retrato fica para T13.5 |
| 7 | Prazo de validade do retrato por frequência e o que cada estratégia faz com dado vencido | T13.5 |
| 8 | Consentimento explícito para uma evidência alterar limite operacional | T13.7 |
| 9 | Retenção, versionamento e cópia de segurança de características e hipóteses aprovadas | T13.8 |

**Ordem com a Fase 12:** T13.1 a T13.4 são só Python e não tocam no HADOUKEN, então podem andar em paralelo com a
Fase 12. T13.5 em diante mexem no HADOUKEN e dependem das tarefas da Fase 12 indicadas em cada uma.

---

## Fase 14 — Plataforma modular HADOUKEN + mt5x (backlog integrado)

**Situação: backlog registrado. Nada implementado.** Pedido do dono do projeto (2026-10-13): registrar como
tarefas futuras, rastreáveis e na ordem de dependência, as propostas de evolução do conjunto. O backlog fica fora
deste arquivo, em [propostas/README.md](propostas/README.md), porque cruza três repositórios:

| Épico | Assunto | Onde está | Relação com tarefas deste plano |
|---|---|---|---|
| A | Base de dados e inteligência de mercado | [propostas/EPICO_A_ANALYTICS.md](propostas/EPICO_A_ANALYTICS.md) | É a Fase 13 (T13.1 a T13.8), mais Renko, liquidez e correlação entre ativos |
| B | Framework modular de estratégias | HADOUKEN | novo |
| C | Estratégias e indicadores | HADOUKEN | parte existe (seis estratégias, T6.x e T8.9) |
| D | Mecanismos de entrada e execução | HADOUKEN | Gradiente Linear é T12.4 e T12.5 |
| E | Gestão de posições e saídas | HADOUKEN | parte existe no executor |
| F | Gestão global de carteira | HADOUKEN | T12.2 e T12.3 |
| G | Painel HADOUKEN | HADOUKEN | T12.6 (T12.6a a T12.6c) |
| H | Estatísticas avançadas | HADOUKEN e mt5x | T12.6A |
| I | Pesquisa, otimização e validação | [propostas/EPICO_I_PESQUISA_VALIDACAO.md](propostas/EPICO_I_PESQUISA_VALIDACAO.md) | estende T6.4, T8.6, T10.5, T10.6 e T10.12 |
| J | IA e agentes de desenvolvimento | [propostas/EPICO_J_IA_AGENTES.md](propostas/EPICO_J_IA_AGENTES.md) | T12.7 e T9.1 |

**Como este backlog convive com o plano:** as tarefas do backlog usam identificadores próprios (`A-03`, `D-07`) e
os estados `PROPOSTO → PLANEJADO → EM DESENVOLVIMENTO → EM TESTE → VALIDADO → CONCLUÍDO`. Uma tarefa só entra no
painel de status deste arquivo, com número `T<fase>.<n>` e passos detalhados, quando for a próxima a ser feita. As
que já são tarefas daqui (Fases 12 e 13) continuam valendo como estão: o backlog aponta para elas, não as repete.

**Ordem, dependências críticas, regras de compatibilidade e segurança, lacunas do código e decisões pendentes:**
em [propostas/README.md](propostas/README.md). As referências de estudo indicadas (vídeos, não assistidos nesta
rodada) estão em [propostas/REFERENCIAS.md](propostas/REFERENCIAS.md).

### T14.0 — Backlog integrado registrado ✅

Dez épicos e 131 tarefas registrados nos repositórios mt5x e HADOUKEN, e a regra de evolução da `mt5x-safety` no
repositório dela. Só documentação: nenhum código, preset, configuração ou banco foi alterado.

## Fase 15 — Gestão de recursos (espaço, higienização e automação)

**Frente paralela ao roadmap, pedida pelo dono do projeto em 2026-10-14.** A base pode ficar muito grande: a aba "Recursos" mede a base, as tabelas e o disco; aponta séries sem benchmark positivo, não usadas em estudos, obsoletas ou vazias (favoritos, seleção, benchmarks e ativos com benchmark positivo, isto é, com algum backtest lucrativo em qualquer robô ou configuração, ficam protegidos); arquiva de forma reversível (cópia conferida antes de retirar da base) e restaura; otimiza; e tem automação programada **só com opt-in** (`[RESOURCES] auto_enabled`). O mesmo pelo terminal em `mt5x resources`. Plano, princípios, regras e chaves: [propostas/GESTAO_RECURSOS.md](propostas/GESTAO_RECURSOS.md).

Sobre a regra "nunca apague tabelas de usuários": ela vale para mudanças de schema. Aqui a retirada é ação explícita do usuário (ou da automação que ele ligou), sempre precedida do arquivo, e reversível.

## Fase 16 — Laboratório: analytics de operações (contexto, execução e otimização)

**Pedida pelo dono do projeto em 2026-10-14.** Uma aba "Laboratório" que enriquece cada operação dos robôs (dia, hora,
notícia, volume, volatilidade), mostra onde eles ganham e perdem por duas lentes (por robô e por ativo), re-simula as
mesmas entradas sob outros modos de execução e propõe regras de filtro validadas em walk-forward e numa reserva final
intocada. Calendário econômico de várias fontes (CSV e exportação do MT5). Plano completo,
tarefas T16.1 a T16.12, dependências e decisões pendentes: [propostas/ANALYTICS_OPERACOES.md](propostas/ANALYTICS_OPERACOES.md).

Convivência: o pacote é `mt5_extracao/trade_analytics/` e o comando `mt5x trades`, porque `analytics/` e
`mt5x analytics` já estão reservados para a Fase 13 (contexto do mercado, sem PnL). O livro de operações
`_trade_ledger` é o mesmo da T12.6A. Martingale e grid seguem proibidos em robô real pela bateria; no Laboratório o
martingale só aparece para robô que o suporta, com as travas de segurança dele.

### T16.16 — Presets da campanha

Abra **Presets no Laboratório** na prévia de **Minha base**, ou use **Presets da campanha** no Laboratório.
Escolha o ativo e o grupo comparável. Cada grupo usa uma janela, motor, capital e moeda comuns. O relatório
guarda os vínculos com os testes concluídos, as revisões dos dados e os parâmetros efetivamente usados.
O HDK_HADOUKEN_Painel é de operação manual e fica indisponível na seleção e na execução em lote.

**Minha base** mostra uma linha por ativo, com ticks extraídos, volume médio, status, seleção e as colunas dos
Experts. O botão **+** no cabeçalho do Expert revela o retorno do backtest mais recente por timeframe.
**Dashboard do ativo** abre as campanhas salvas do ativo selecionado diretamente no mapa de calor.

- **Melhor preset por robô** mostra a escolha para cada robô e a seleção de configuração por timeframe.
- **Melhor preset por ativo** compara os robôs, timeframes e configurações disponíveis no mesmo grupo.
- **Ultra Preset** aprende regras de dia da semana, faixa de quatro horas, direção e padrão gravado em
  `entry_pattern`. Cada regra indica Expert, timeframe, configuração e suas evidências na validação e na reserva.
  A simulação mantém uma posição por vez e mede os vetos por sobreposição ou falta de regra.
- **Mapa de calor** cruza os dias da semana com horário, Expert, timeframe, configuração, direção, padrão,
  gradiente linear, trailing stop, ordem direta, alvo, stop-limit e motivo de saída. Cada célula identifica o
  backtest escolhido antes da reserva, com prioridade para amostra e lucro na procura e na validação.
  O seletor mostra histórico, procura, validação e reserva para a mesma escolha. Resultado líquido,
  resultado por operação, operações lucrativas e tamanho da amostra são consultáveis na célula.

As escolhas usam resultado líquido e queda máxima na procura, com 60% do intervalo para procura e dois
trechos cronológicos de 20% para validação e reserva. Operações que atravessam um corte não entram na seleção.
A reserva registra a confirmação sem trocar o candidato. No Ultra, ela também compara lucro e queda máxima com
a referência estática. Horários usam o relógio gravado no livro. Rótulos de padrão ausentes aparecem na cobertura.
O registro de ordem nativa cruza o negócio de entrada do CSV com a ordem do relatório conferido por hash. O
mapa distingue observação por operação, parâmetro configurado e ausência de registro. Motivos de saída e ações
observadas depois da entrada servem à análise descritiva. O Ultra seleciona configurações e condições conhecíveis
na entrada, com as regras congeladas antes da reserva. A comparação cobre as configurações efetivamente testadas.

O [Ultra Preset do EURUSD no Tester](ultra-preset-painel.md#backtest-conjunto-do-ultra-preset-no-eurusd)
tem um executor conjunto para os 14 gatilhos em hedge, com o mesmo Expert em dois passes na mesma fita de reserva.
A geração usa os parâmetros dos backtests nativos e a comparação registra o efeito do filtro horário.
A geração foi conferida com os 14 testes gravados. Falta a prova nativa em uma fita posterior ao fim da seleção.
**Exportar as três visões** produz um JSON de pesquisa com hash. A ativação operacional depende de validação do
executor com a carteira e o risco em conjunto.

**Presets do robô e Replay.** Em **Robôs → Preset → Criar preset**, um Expert com fonte pode salvar os
inputs que expõe, agrupados conforme o código, sem reescrever o padrão. Nos perfis com pacote nativo, use
**Salvar como Manual** e edite as regras do perfil. Os dois editores permitem faixas de horário, dias da
semana e dias do mês no relógio da corretora. Uma janela que cruza meia-noite usa a data de sua abertura.
O calendário controla novas solicitações de entrada enviadas pelo Expert. A gestão das posições e das
ordens já colocadas segue o próprio Expert. O calendário adicional acompanha o pacote e o executor do App.
O Replay consulta uma conta DEMO conectada e inclui a identidade no INI privado do Tester.

**Evidência por operação.** O livro recebe `linear_gradient_applied` e `trailing_stop_applied` com três
estados. O motor de re-simulação grava o nível realmente preenchido e o stop efetivamente movido. No
Tester, o wrapper observa o trailing confirmado pelo caminho do HADOUKEN. Um produtor de gradiente pode
chamar `MT5X_RecordLinearGradientFill(deal)` sob `MT5X_OPERATION_OBSERVER` em fills de entrada pertencentes
ao gradiente. O exportador reconcilia o negócio com símbolo, magic e posição. O indicador de cobertura
`MT5X_OPERATION_LINEAR_GRADIENT_COMPLETE` cabe ao produtor que observa todos os próprios níveis.
O mapa separa aplicação, configuração sem aplicação e falta de registro em livros antigos ou sem cobertura.

### F19-MET — Métodos de entrada e saída no preset

Em **Robôs → Preset → Criar preset**, a aba **Métodos de entrada e saída** mostra o que o Expert
selecionado executa no MT5. O perfil é lido do fonte instalado: o motor `HDK_StrategyRobot` envia
ordem a mercado na abertura seguinte, então limite, stop e stop-limit aparecem indisponíveis com o
motivo. O gradiente linear aparece como capacidade de pesquisa, porque só a re-simulação do
Laboratório o executa. As saídas e proteções vêm de `StrategyRules` e `StrategySignal`:

- **Configuráveis**: alvo em R ou em pontos, trailing por ATR e saída por tempo, quando o Expert
  expõe o input. Desligar um método grava o valor neutro do Expert, como `0` em `InpTrailAtrMult`.
- **Regras do Expert**: stop inicial obrigatório, parcial, break-even após a parcial, stop guiado
  pelo sinal, saída por sinal e saída no fim da sessão. Aparecem com os parâmetros e não podem ser removidas.
- **Filtro**: o calendário de entradas do aplicativo, configurado na aba própria.

A validação explica combinações recusadas, como alvo abaixo da parcial fixa do HDK_Pullback. Salvar
grava a revisão em `__operational_methods`, com hash. Reabrir o preset recupera a combinação. Os
Experts com pacote nativo usam a revisão Manual. O Painel manual e o AccountGuardian não têm métodos.

**Matriz completa.** Em **Minha base → Preparar campanha**, a opção **Matriz completa** grava a prévia
ativo × timeframe × Expert × entrada × saída/proteção × parâmetros × filtros. As opções categóricas
compatíveis entram ligadas e desligadas. A grade numérica é a oficial da bateria: ±20% em cada
parâmetro de `tunable`, um por vez, sobre cada combinação categórica. O calendário ligado fica
pendente até haver uma grade aprovada de faixas e dias. Cada combinação gera um preset e um lote da
campanha existente, com janela comum, checkpoint por série e reaproveitamento comprovado por
identidade (fonte, janela, modelo, depósito e inputs recebidos). A CLI equivalente é
`mt5x robots campaign-matrix`, `campaign-matrix-prepare --confirm-plan`, `campaign-matrix-run --matrix`
e `campaign-matrix-status --matrix`. `mt5x laboratory campaign-presets --matrix` exporta as visões.

**Comparativo do dashboard.** No dashboard do ativo (Laboratório → Presets da campanha), a aba
**Comparativo** soma-se às visões existentes e compara quatro estratégias:

- **Expert padrão**: o resultado do Expert com sua mecânica de gatilhos original, sem otimizar o preset.
  É o preset "Padrão testado" no timeframe do preset otimizado.
- **Preset otimizado**: o preset do Expert depois da bateria de testes da campanha. Cobre todas as
  combinações de métodos de entrada e saída e a grade de ±20% dos parâmetros, em todos os timeframes.
  Vence o melhor na procura que tenha a amostra mínima (30 operações por etapa) e lucro na procura e na
  validação. O filtro de calendário (dias e horários) entra quando houver grade aprovada.
- **Ultra Preset**: o Expert Ultra executando ao mesmo tempo as entradas e saídas dos presets otimizados de
  todos os Experts, com a mesma gestão de carteira: uma conta, o `InpRiskPct` de cada preset e o teto de
  risco aberto de 1%. É a carteira de campeões descrita abaixo.
- **Ultra experimental**: o Ultra Preset mais o melhor preset dos Experts que ainda não têm a amostra
  mínima. Esse preset é o que a procura escolheria, positivo na procura e na validação com qualquer
  quantidade de operações. A gestão da carteira é a mesma. É o de maior risco: mostra o potencial sem
  amostra suficiente para ser considerado seguro, serve só para estudo e nunca é liberado para
  execução (`laboratory/campaign_presets.py::_experimental`).

Os cartões se dividem em **Por Expert** (padrão e otimizado do Expert escolhido) e **Carteira do ativo**
(Ultra e Ultra experimental). Cada cartão traz o conceito, uma etiqueta de risco ("Referência", "Com
amostra", estado da carteira ou "Maior risco"), o resultado, o acerto, o fator de lucro, a queda e a reserva.
O cartão experimental nomeia os Experts que entraram sem a amostra mínima. Clicar num cartão mostra a curva
de patrimônio daquela série; em "Só o patrimônio" as quatro curvas aparecem juntas, com a experimental
tracejada. Na carteira, o método operacional leva o nome do Expert. Uma divisória arrastável separa o gráfico
da tabela.

Os modos **Tipo de entrada** e **Tipo de saída** abrem o pilar operacional inteiro, não só a direção.
Na entrada aparecem a mercado na abertura seguinte, ordem limite, ordem stop, ordem stop-limit e gradiente
linear. Na saída aparecem stop inicial, stop guiado, break-even, alvo, trailing stop, parcial e as saídas por
sinal, tempo e fim da sessão. Os métodos com operações trazem números e a situação "Aplicado". Os demais
aparecem em tom apagado, com a situação lida do perfil do Expert e dos parâmetros do preset: "Configurado sem
aplicação", "Desativado no preset", "Só na re-simulação do Laboratório", "Indisponível no Expert" ou "Sem
registro". Um método ligado sem registro próprio por operação aparece como "Ativo no preset · sem registro
por operação". Quando o motivo gravado não separa métodos (stop inicial, guiado ou break-even; saída por sinal,
tempo ou fim da sessão), a linha diz "Aplicado · junta …". Nesses modos a divisória dá mais espaço à tabela. O título da tabela mostra quanto das operações tem registro próprio
de ordem, gradiente, trailing e motivo. A leitura é progressiva: cada teste concluído preenche o que tiver de
evidência, sem inventar o resto.

**Visão Estratégias no painel de resultados.** O painel vivo (Robôs → Painel de resultados) ganhou a
visão **Estratégias**, com as mesmas leituras do Comparativo: os quatro cartões (padrão, otimizado, Ultra e Ultra
experimental), a curva de patrimônio, a participação por robô, método, entrada e saída, a abertura qualitativa
com o pilar operacional e o melhor preset por robô e do ativo. A página lê `/api/strategies`, protegido pela
chave da sessão como as demais rotas. O cálculo vem de `laboratory/strategy_board.py`, que usa as mesmas funções
de `campaign_comparison` e `campaign_presets` do dashboard. Ele roda em segundo plano e é refeito a cada 90 s.
A página volta a ler a cada minuto, então os números crescem com a campanha sem recarregar. As curvas são
amostradas em até 90 pontos; tabelas e cartões usam os livros inteiros. O arquivo estático do painel não traz
essa visão, porque ela depende do programa aberto.

**Backtest a partir de Minha base.** Um clique no ativo ou numa coluna de Expert abre um menu com "Backtest de
<Expert> em <ativo> <timeframe>…" e "Backtest de <ativo>…". O diálogo de backtest abre só com as séries do
ativo: cada timeframe gravado vira uma caixa, o Expert clicado já vem marcado e o campo "Timeframes adicionais"
aceita outros períodos montados das séries gravadas. O timeframe clicado que não está gravado (ex.: M12 montado
do M1) entra nesse campo. Continuam valendo "Todos os timeframes disponíveis e deriváveis" e as regras do
diálogo de sempre.

**Expert do painel na aba Robôs.** O card do HDK_HADOUKEN_Painel vem primeiro e tem fundo amarelo.

**Melhor preset por robô e por ativo.** As linhas vão do melhor para o pior. Os robôs com preset confirmado vêm
primeiro, pelo resultado na procura. Dentro de cada robô aparecem o preset escolhido, os líderes por timeframe
e o restante pela procura, que é o critério de seleção. Verde marca o preset escolhido, ★ o melhor do ativo,
azul o melhor do timeframe e cinza os testes sem operações. A opção **Participação no crescimento** abre o resultado acumulado por robô, método operacional
(a combinação do preset), tipo de entrada (ordem e direção) ou tipo de saída (stop, trailing stop, alvo,
saída do Expert). A tabela de abertura qualitativa mostra trades, acerto, resultado, fator de lucro, peso no
resultado e reserva, e destaca a entrada que mais contribuiu e a saída de maior impacto. Os números vêm dos
livros conciliados (`laboratory/campaign_comparison.py`); nada é re-simulado.

**Carteira parcial.** Em **Laboratório → Presets da campanha**, a aba **Carteira parcial** junta na mesma
conta o líder de cada robô, ou seja, o preset escolhido pela procura e positivo na validação. A reserva
só mede o resultado. Os livros conciliados são percorridos em ordem de entrada. Cada membro usa seu
`InpRiskPct`, e o risco aberto somado respeita o teto da carteira nativa (`ultra_market_portfolio.CAP_PCT`,
1%). A visão mostra o resultado por etapa, a queda máxima, a contribuição de cada membro, as entradas
com outra posição aberta e as bloqueadas pelo teto. Ela é recalculada a cada leitura, então cresce à
medida que a campanha conclui testes, e fica **parcial** enquanto a cobertura não fecha. Com a cobertura
completa, ela é confirmada no estudo se tiver amostra e lucro na validação e na reserva e superar o
melhor membro isolado na reserva. A confirmação oficial vem do passe nativo de carteira no Strategy
Tester. Nada é ativado.

**Ultra experimental no MetaTrader 5.** `champion_portfolio` congela e roda também a variante experimental
(`laboratory champion-portfolio --variant experimental`, ou a escolha "Ultra experimental" na janela da carteira
no Laboratório): cada preset otimizado de cada Expert vira uma rota do Expert único de carteira, com o risco do
preset e o teto de 1%. Com `--private-root`, o Tester roda numa cópia privada do terminal, como as sessões da
campanha, sem exigir o terminal configurado fechado; `--conclude` refaz as medidas de um passe já executado. Um
Expert novo entra no passe registrando o motor nativo em `ultra_catalog.MARKET_NATIVE` e no Expert de carteira; sem
isso, o congelamento recusa a carteira e nomeia o Expert. O Expert de carteira define
`HDK_PORTFOLIO_COMPACT_JOURNAL`: o guarda do HADOUKEN compacta no diário de reservas as entradas encerradas junto com
suas ações de gestão (mais de um dia, `_SEQ` preservado). Sem isso, um passe de meses relia e regravava o diário a
cada ajuste de trailing e chegaria ao limite de 65536 linhas.

Primeiro passe no EURUSD (matriz a647ffeb107d9e67, 25/08 a 27/11, fita DEMO de 17.991.872 ticks conciliada tick a
tick): aprovado, +23.320,40 USD (+23,3%), queda de patrimônio de 9,34%, 386 entradas e até 3 posições juntas. A
projeção do estudo era +32.122,46 em 568 operações (diferença de −8.802,06). Das 1.181 barras com sinal, o guarda
bloqueou 458: 261 pelo orçamento de 0,5% por Expert (o lote arredondado passa do limite por cerca de 1%), 85 pelos
limites diário e semanal de perda, agora somados na conta da carteira, 65 pelo teto global de 1%, 25 por margem e 19
por lote acima do risco do preset.

**Resultado correto do Ultra experimental no MT5 (EURUSD, 25/08 a 27/11).** Os primeiros passes nativos tinham
dois defeitos de execução, corrigidos por correção e não pelo resultado (AGENTS.md, integridade dos resultados):
o lote era medido com o stop cru do sinal, e o executor envia o stop arredondado ao tick, então o risco passava do
orçamento do robô em até 0,9% e a entrada era recusada; e o lote era calculado sobre o patrimônio enquanto o
orçamento do guarda usa o saldo. O pacote da carteira agora mede o lote com o stop enviado (`UltraSentStop`) e
corrige só a diferença do orçamento do robô (`UltraFitLot`); sem espaço no teto global, a entrada é recusada, como na
projeção. Com a mesma carteira congelada (plano do passe 3), a mesma fita e o código corrigido, o passe 7 foi
conciliado tick a tick: **+14.841,68 (+14,8%)**, 341 entradas, queda de 9,92%, e a conta atingiu a **queda máxima de
10% em 29/10**: o guarda travou os Experts até liberação manual e a etapa de reserva não teve operação. Os
+23.320,40 do passe 3 vinham dos defeitos (recusas por arredondamento que, por acaso, mantiveram a queda abaixo de
10%) e não são o resultado da carteira. O passe 6 (+3.062,92) rodou outra carteira (a matriz tinha avançado e incluiu
o Donchian H3) e também travou na queda máxima, em 30/10.

Causas da diferença para a projeção, medidas operação a operação contra os testes individuais: os resultados de cada
operação são os mesmos (1 de 372 trocou de sinal); o que muda é a execução na conta compartilhada. Os limites diário
(2%), semanal (4%) e de queda máxima (10%) do HDK_RiskGuard são medidos no patrimônio da conta inteira, então a perda
de um Expert bloqueia os outros; a projeção dava limites próprios a cada Expert e passou a simulá-los na conta
(`_combine`), mas só com o resultado fechado, sem as perdas em aberto, e por isso ainda não enxerga a queda máxima que
travou o MT5 (projeção: 6,8%). A assimetria compra × venda se inverte entre procura e validação (Squeeze: compra
−4.904 na procura e +4.964 na validação), então filtrar o lado seria ajuste ao passado. A terça-feira foi negativa
na procura e na validação e é hipótese para o filtro de calendário, a testar com procura, validação e reserva.

**Curadoria de espécies (estudo visual, sem filtro).** `laboratory/species_curation.py` alinha, período a período
(H1, H4 ou D1, a partir do M1 gravado), o resultado fechado dos Experts com faixas do mercado: preço, amplitude, ATR,
larguras de Bollinger e Keltner, Bollinger ÷ Keltner, volume de ticks, spread médio, ADX, RSI, eficiência do movimento
e distância da EMA 50 em ATR (indicadores de `strategies/indicators.py`). Um período é desvio numa faixa quando sai da
mediana dos 20 períodos anteriores por ≥ 2 desvios robustos (IQR/1,349; passado constante → qualquer mudança é
desvio), sem olhar o futuro. Estudar: a carteira, um Expert dela, ou todos os testes do grupo que venceram ou perderam
na procura (espécies vencedoras × perdedoras). As relações são medidas na procura e na validação, separadas, no mesmo
período e no anterior (só o anterior poderia antecipar uma entrada): correlação da intensidade do desvio com o
resultado e quantas vezes o desvio é mais comum no pior décimo de períodos; "repete nas duas" marca o que aparece no
mesmo sentido nas duas etapas. A reserva fica fora por padrão (mostrar gasta o teste cego). Interface: aba
"Curadoria" no dashboard do ativo (`ui/species_curation.py`), faixas empilhadas com colunas semitransparentes só onde
há desvio e foco num indicador contra o resultado; painel HTML vivo: visão "Curadoria" (`/api/curation`,
`panel_curation.js.tmpl`), com dica por coluna. Primeira leitura no EURUSD (matriz a647ffeb, carteira, H4): só o spread
médio no período anterior repetiu nas duas etapas. Conferido na fonte: em 27 e 28/10 os próprios ticks da DEMO
(MetaQuotes-Demo) têm spread fixo de 20 pts em 100% dos ticks e ~1/5 dos ticks dos dias vizinhos (spread normal 0–1
pt); o M1 da base é fiel à fita, então a anomalia é do feed do servidor. Nesses dois dias a carteira perdeu 2.822 em 16
entradas (BbRsi −2.750, Squeeze −1.316) e todos os testes da matriz acertaram 33% contra 41% — a véspera da trava de
29/10 do passe 7. A qualificação da fita só agrega o spread da janela inteira e não sinalizou os dias
(`state/linux/ultra-experimental-eurusd/spread-27-28-10.md`). Os resultados ficam como estão; o custo existiu no Tester.

**Diagnóstico de oportunidades no painel vivo.** A Curadoria mantém a leitura clássica dos fechamentos e acrescenta
caudas de ganhos e perdas por etapa, desvio com sinal, faixas normalizadas, volume e spread comparados ao mesmo
horário da corretora e amostras por atividade. A assinatura e as confluências vinculam os períodos à linha do tempo.
Pares são ordenados na Procura e exibem frequência e quantidade de extremos na Validação. O mapa de regime e a
simulação usam o último candle completo antes da entrada de cada operação. A simulação mostra o PnL original e a
subtração dos resultados das operações que a condição bloquearia, com cobertura, ganhos e perdas retirados por etapa.
Operações sem indicador são mantidas no cenário. Excursões usam o livro ou o envelope M1 durante a operação
(ask estimado pelo spread gravado nas vendas). A reserva continua oculta por padrão e fica fora dessas análises.

**Composição por timeframe de execução.** A Curadoria permite marcar instâncias isoladas, timeframes completos
ou todas as combinações comparáveis, com um preset representativo por robô e timeframe. A carteira da campanha
continua como ponto de partida. Os totais dos livros são calculados pela janela selecionada, independentemente
da escala escolhida para o gráfico, e os fechamentos sem barra exibida são contabilizados à parte. A visão
Estratégias mostra os membros dos cartões, suas quantidades e a contribuição do timeframe para a curva da carteira.

**Âncoras e cenários de entrada.** Entrada atribui o PnL final ao candle de abertura quando abertura e fechamento
pertencem à mesma etapa. Fechamento conserva o diagnóstico de saída. O mapa compara Procura e Validação em cada
célula, com ocorrências, tamanho da cauda e destaque de consistência quando o viés tem pelo menos três ocorrências
nas duas etapas. No painel vivo, uma célula t−1 na âncora Entrada abre a hipótese e Ctrl ou ⌘ combina duas
condições. Cada condição usa o último candle completo na escala do painel ou no timeframe nativo (M1 a D1),
com indicadores calculados a partir da mesma base M1. O cenário mostra bloqueio, seleção exclusiva ou PnL
escalado em 1,5× nas operações correspondentes, junto com candles de entrada únicos, fator de lucro e drawdown
fechado em moeda. É uma leitura dos livros, com a reserva fora da simulação.

**Memória, descontinuidades e exposição na Curadoria.** O catálogo ganha autocorrelação de retornos
lag 1 com 25 pares, cruzamentos da EMA 20 em 20 candles, excesso de curtose e assimetria em 30
retornos, gap entre candles em ATR 14 e volume relativo por corpo em ATR 14 com piso de 0,05.
A faixa Carteira conta o pico intrabar de posições simultâneas das instâncias selecionadas,
em relação ao maior pico observado até o candle. O cenário de entrada consulta os livros originais e
usa o último candle completo também na escala nativa. A tabela P/V sinaliza pares com |ρ| de Spearman
acima de 0,85 em pelo menos 20 candles alinhados, na janela conjunta ou em uma das etapas. O selo
exibe sinal e amostra por etapa. A reserva fica fora dessa medição.

**Navegação e estudos na linha do tempo.** Zoom com rodinha ou teclado, seleção de área,
movimentação e ajuste de eixos operam sobre o mesmo recorte de candles para todas as faixas. A cruz
permite fixar a guia e medir preços, pontos, percentual e quantidade de candles. O valor financeiro
usa a especificação gravada e os lotes escolhidos. A árvore administra marcadores, texto, níveis e
Fibonacci. A barra flutuante guarda favoritos na sessão da aba. O menu Imagem e backup salva ou copia
o PNG e exporta ou importa o JSON de estudos do ativo.

**Tela cheia e comparação por operação.** Os gráficos do painel vivo mantêm ferramentas acessíveis
na janela expandida. A linha de preço mostra duração, gain/loss, extremos antes da saída, tempo até
cada extremo e cruzamentos da entrada para a operação escolhida. As faixas alinham os valores à saída
e mostram médias de referência da Procura e Validação, com a amostra de cada métrica. A Reserva fica
fora da referência. O diagnóstico complementa o livro com minutos completos, Bid ou Ask estimado e
mudanças de lado nos fechamentos M1. O cálculo detalhado só é solicitado ao ativar a comparação.

**Marcações manuais e calendário na linha do tempo.** Texto ancorado suporta edição
e conserva o rascunho durante renderizações do painel. Setas direcionais e linhas
verticais são estudos administrados pela árvore e pelo backup JSON. Tipos de entrada
e de saída podem ser selecionados no preço. A entrada usa lado, padrão e método
registrado no comparativo quando a identidade coincide. A saída usa o motivo do
livro. As faixas de calendário usam horas, dias, semanas do mês e meses do ano
do servidor. A faixa de horas é disponível no agrupamento H1/H4.

**Perfil diário da fita.** `ultra_market.Coverage` passou a guardar, por dia do relógio do servidor, os ticks
executáveis e o histograma do spread (`daily`: ticks, média, mediana e p90 em ticks) e aponta os dias anômalos
(`anomalous_days`) por regra fixada antes de medir: spread mediano acima de 3 × o p90 típico dos dias (mínimo 1 tick)
ou menos de 35% dos ticks de um dia típico; o primeiro e o último dia da janela, que podem ser parciais, ficam de
fora. Fitas novas trazem o perfil no manifesto; as já congeladas o recalculam sem mudar o manifesto
(`ultra_market.diagnostics` ou `laboratory ultra-market-quality --snapshot <fita>`). O passe nativo da carteira grava
`qualidade-da-fita.json` antes do Tester e registra `tape_alerts` e uma razão no resultado (a janela da carteira mostra
as razões); o veredito e o resultado não mudam, porque o custo dos dias anômalos existiu no MT5.

**Régua de risco (carteira e Expert, 0 a 10).** `laboratory/risk_policy.py` traduz dois níveis escolhidos pelo
usuário em limites. O nível da carteira é a queda máxima da conta em % (10 = o máximo usado hoje: 10% de queda, 2%
no dia, 4% na semana; acima disso o sistema quebra, então a régua não passa dele) e vira o disjuntor do
HDK_RiskGuard medido na conta. O nível de cada Expert é a sua queda própria em % do capital, medida só no resultado
fechado dele: dele saem o risco por operação (nível × 0,1%, até 0,5%) e a perda diária (nível × 0,4%, até 2%);
quando um Expert para, os outros seguem. Sem escolha manual, cada Expert recebe carteira ÷ √(nº de Experts) (com 4
Experts: carteira 10 → 5, 4 → 2, 2 → 1), nunca acima da carteira. Os níveis ficam na tabela `_risk_policy`, por
ativo.

- **Interface:** aba "Régua de risco" no dashboard do ativo (Minha base → ativo, `ui/risk_ruler.py`): réguas da
  carteira e de cada Expert, faixa conservador/moderado/agressivo, frases que traduzem cada limite em dinheiro e em
  stops seguidos, e o efeito simulado nos livros conciliados da carteira (curva hoje × com a régua, disjuntor e o dia
  em que cada Expert pararia). A mesma aba lista os filtros de mercado estudados e o estado de cada um.
- **Motor nativo:** `champion-portfolio --risk-policy` aplica a régua gravada no plano: `InpRiskPct` por rota, os
  limites da conta nos inputs do HDK_RiskGuard e `owner_rules.risk` (perda diária e `max_drawdown_cents`) por Expert.
  `UltraReadOwnerRisk` ganhou a parada por queda própria (`local_drawdown`, sobre todo o resultado fechado do dono),
  espelhada em `ultra_market_portfolio_audit._local_expected`. O Expert de carteira do passe 7 com a régua compilou
  no MetaEditor sem erros nem avisos; o passe nativo com a régua ainda não rodou (a campanha ocupa o Tester).
- **Projeção:** `campaign_presets._combine(..., policy)` escala o livro de cada Expert pelo risco da régua, troca os
  limites da conta pelos da carteira e aplica a parada de cada Expert sobre o próprio resultado fechado
  (`simulate`, `ruler_books`). Conferências: com todos os níveis em 10 o resultado é idêntico ao de hoje (+44.019 na
  janela completa da matriz a647ffeb, EURUSD). Na sugestão para 5 Experts (4,5% cada), três Experts param sozinhos
  ainda na procura, antes de recuperar, e o total cai para +5.534 com queda de 7,3%. A parada definitiva corta a
  recuperação de um Expert em queda normal; o nível de cada Expert é decisão do proprietário diante dessa troca.
- **Pausa com prazo (reprovada na validação).** `risk_policy.interpret(..., pause_days=N)` pausa o Expert por N dias
  corridos ao atingir a própria queda e o libera com a referência zerada (só na projeção, para estudo). Protocolo
  fixado antes de medir (`state/linux/ultra-experimental-eurusd/pausa-com-prazo/protocolo.md`): N ∈ {1, 3, 5, 10, 20}
  escolhido pelo líquido da procura; aprovado se a validação render mais que a parada definitiva com queda até 1 ponto
  acima. A procura escolheu N = 1 (+16.262 contra +250); na validação rendeu +5.357 contra +2.288, mas com queda de
  3,19% contra 1,42%, e a hipótese foi reprovada. A reserva, medida uma vez, deu +15.140 (queda 6,17%) contra +2.995
  (queda 1,06%) e não muda a decisão. A parada definitiva quase não opera depois da procura, então o critério de queda
  comparou contra uma carteira quase parada; um critério novo é outra hipótese e precisa de dados ainda não vistos.
  A régua da interface e o motor nativo continuam com a parada até liberação manual.
- **Filtros contra quebras:** só viram filtro ativo depois de procura → validação → reserva. Volatilidade do dia (ATR,
  largura de Bollinger, amplitude) acompanha o resultado do mesmo dia (+0,42 a +0,66), mas a medida do dia anterior não
  antecipa; volume de ticks muito baixo (27–28/10) é um caso só; BbRsi com ATR relativo ≥ 0,76 e Squeeze com
  volatilidade 4h ≤ 0,99 valeram na procura e na validação e foram reprovados na reserva; compra × venda troca de lado
  entre períodos; terça-feira é hipótese pendente; descolamento Keltner × Bollinger está a medir.

**Passe nativo da carteira de campeões.** `laboratory/champion_portfolio.py` congela as rotas da carteira:
cada membro vira uma rota do Expert único de `ultra_market_portfolio`, com Expert HADOUKEN, timeframe
(`PERIOD_<tf>` no motor) e os inputs efetivos lidos do relatório do Tester que o elegeu. Cada rota usa o
`InpRiskPct` do próprio preset, e a carteira respeita o teto de 1%. A janela é a comum da matriz, e o
depósito e a alavancagem são os do grupo comparável. A identidade da carteira cobre os membros
(teste, configuração e hash do relatório), os riscos, o teto, a janela e o capital. O passe roda pelo
`ultra_market_runner`, só sobre uma fita DEMO congelada da MetaQuotes-Demo que cubra exatamente a janela
comum, com um passe e auditoria de inputs, saldo e posições. A admissão confere só a cotação: sem teto
de spread e sem filtro de horário. O resultado vai para `_champion_portfolio_passes`, tabela aditiva.
É **aprovado** quando o Tester concilia, o líquido é positivo e há entradas. As visões trocam
`tester_confirmation` pelo resultado nativo e pelos caminhos do recibo e do relatório, mas só enquanto
a identidade não mudar; se a matriz trocar um membro, a confirmação volta a pendente. Na **Jornada do
ativo**, `portfolio_ready` exige o teste amplo completo, a carteira confirmada no estudo e o passe
aprovado. Então **Usar a carteira de campeões** abre a janela da carteira, com o passe gravado, o
relatório e uma nova execução no Tester, que pede a fita e o destino.

CLI: `mt5x laboratory champion-portfolio --matrix ID --symbol EURUSD --out DIR` congela só o plano. Para
rodar o passe, use `--snapshot FITA` com a fita de `laboratory ultra-market-capture --symbol EURUSD
--server MetaQuotes-Demo --start 2026-08-25T00:00:00 --end 2026-11-27T00:00:00`, no perfil portátil
DEMO, sob o Fôlego e um worker. Estado em 01/12/2026: o plano real congela Squeeze M12 + BbRsi M10
(identidade `68e5c082…`, estudo USD 23.724). O passe não rodou. Há uma única carga de Tester por
vez, a matriz `a647ffeb107d9e67` está em andamento, e os membros ainda podem mudar até a cobertura fechar.

## Fase 17 — Modernização visual do mt5x

**Pedida pelo dono do projeto em 2026-10-14.** Tornar a interface desktop mais legível, consistente e adaptável, preservando Tkinter/ttk, matplotlib, navegação, callbacks, cálculos, contratos e avisos de qualidade. A frente inclui tokens e temas, componentes de apresentação, Laboratório e gráficos, aplicação progressiva às outras abas e validação documentada. O plano detalhado, arquivos, critérios e limites está em [propostas/INTERFACE_VISUAL.md](propostas/INTERFACE_VISUAL.md). Cada tarefa é uma entrega separada; nenhuma altera motores analíticos ou regras operacionais.

---

## Fase 18 — Relações entre indicadores e aderência temporal dos setups

**Pedido do dono em 2026-10-15.** Pré-calcular relações indicador × indicador, indicador × movimento futuro e
indicador × resultado do Expert, por ativo/contrato/corretora, timeframe, versão/preset e direção; estudar
convergências e acompanhar estabilidade no tempo. Colunas adicionais são projeções consultáveis/exportáveis sobre
armazenamento normalizado versionado, preservando barras e tabelas de usuário.

**T18.0 registra o plano.** T18.1 está em integração canônica revisada; T18.8 tem uma apresentação local provisória;
T18.2–T18.7 e T18.9 continuam planejadas,
e a ligação da UI ao DTO/serviço real depende de T18.1/T18.6. Especificação, passos, arquivos previstos,
contratos, testes e critérios de aceite por tarefa:
[RELACOES_INDICADORES_SETUP.md](propostas/RELACOES_INDICADORES_SETUP.md).

A subaba **Relações e aderência** terá matriz, linha do tempo completa, ganhos/perdas, convergências e candidatos.
Separar presença da configuração, utilidade OOS, qualidade/frescor e autorização. Azul favorável, amarelo
deterioração e vermelho adverso são estados de evidência com critérios explícitos; cinza indica insuficiência.
Correlação baixa não prova que um Expert não funciona. Ranking escolhido usando o futuro não pode colorir replay passado.

Ordem: T18.1 → T18.2 → T18.3 → T18.4; T18.5 inicia sobre T18.2 e amplia com T18.3/4;
T18.6 → T18.7 (propostas) e T18.9 (API posterior). A UI T18.8 reutiliza componentes T17 e apresenta fixture
explicitamente sintética; adaptador/integração aguardam contrato T18.1 e serviço T18.6.
Não bloquear pesquisa local por T13.5/MQL5; consumo operacional mantém T13.7, Safety e autorizações próprias.
T13.4 pode oferecer infraestrutura sem ter suas hipóteses reais promovidas; validar a capacidade necessária,
sem dispensar custos, eventos maduros, dados suficientes ou avaliação OOS das novas relações.

Na T18.8, nenhuma estatística é recalculada pelos widgets e nenhum Expert/preset/ordem é alterado. As capturas Linux
em claro/escuro, 1280×800, 1920×1080, janela estreita 820×800 e escala simulada de 150% estão em
`docs/img/relations/T18.8/`; Windows real permanece pendente.

Prompts de continuidade:
[Analytics](analytics/PROMPT_F18_ANALYTICS.md) e [UI](analytics/PROMPT_F18_UI.md).
T18.8 reutiliza a implementação visual da F17 integrada nesta branch.

---

## Checklist de revisão (use em todo PR)

- [ ] Só os arquivos listados na tarefa foram alterados (ou justificativa no PR).
- [ ] `pytest` passa localmente; nenhum teste foi removido ou marcado como `skip` sem motivo técnico.
- [ ] Mensagens ao usuário em português, com a ação de correção.
- [ ] Nenhum segredo, caminho pessoal, `config.ini`, `.env` ou `.db` no commit.
- [ ] Windows **e** Linux considerados (caminhos com `pathlib`/`os.path`, nada de `\\` fixo fora de strings do Windows).
- [ ] Painel de status deste documento atualizado.


## Fase 19 — Pilares de dados, operação, estratégias e presets

**Execução ponta a ponta solicitada em01/11/2026:** o estado atual por capacidade,
consumidor, configuração e gate está na [matriz canônica do inventário](propostas/INVENTARIO_F19.md#9-pilar-operacional--inspeção-da-composição-em-01112026).
T20.8 recebe corretivo individual do executor H/S (margem/prechecks fechados,
sem reenvio por conexão incerta e SL monotônico). Não conclui reserva agregada,
gestão completa, gradientes ou o pilar; sequência preserva SA-REF-01 congelada.
E-13/T19.57 corrige a origem de R e o estado persistente nos dois hosts, com
parcial+BE/trailing, bloqueio de estado/configuração incompatíveis e ensaio
Tester próprio. Fonte aprovada e autorização SA-REF-01 não são transferidas.

**T19.0 documental, com adendos. T19.1 com inventário entregue para revisão local em 2026-10-17; T19.2–T19.57 planejadas.**
O pedido do proprietário integra enriquecimento do histórico extraído e de operações,
gestão temporal, composição independente de entrada/ganho/stop/filtros, geração de presets
Default primeiro e Manual nomeado/Defensivo/Maximalista(PF)/Ultra, nomes padronizados,
gestão de lotes/exposição e realização parcial com saldo protegido,
inversão experimental, setups no HADOUKEN e UI moderna/responsiva. Gestão da conta permanece
etapa posterior, preservando os pré-requisitos de segurança dos mecanismos multiordem.

- [Especificação e contratos propostos](propostas/PILARES_DADOS_OPERACAO_PRESETS.md).
- [Catálogo rastreável de todos os indicadores e setups fornecidos](propostas/CATALOGO_F19_INDICADORES_SETUPS.md).
- [Fichas individuais T19.1–T19.57, passos, dependências, testes e roteiro de retomada](propostas/PLANO_F19_PILARES_PRESETS.md).
- [Prompt único de execução](propostas/PROMPT_CONSOLIDADO_DESENVOLVIMENTO_MT5.md) e [matriz de validação com replay](propostas/VALIDACAO_F19.md).

O detalhe operacional dessas tarefas mora no plano F19, sem duplicar fichas aqui.
T19.1 registra o [inventário real e os donos](propostas/INVENTARIO_F19.md), com base documental
ainda local. Após revisão/integração, T20.1 estende esse mapa para Q01–Q16; T19.2
aguarda B-11/B-09/B-10 e T19.3 consome T13.2/T18.1 já integradas, sem duplicá-las; candidata em validação.
O primeiro ciclo completo usa S09/T19.37 e capacidades simples para gerar/conferir preset manual;
não espera todos os indicadores nem libera grades antes da política de risco correspondente.
Registry/store/contratos B e Composer mantêm os donos anteriores, conferidos antes de consumir.
T17.28 já permite selecionar timeframe em “Ativo / TF”; T19.33 verifica propagação e descoberta.


<a id="fila-f19-pesquisa"></a>

### Fila de pesquisa de sinais e operacionais — 20/11/2026

A primeira ação executável é qualificar a janela de abertura do WIN. O estado nesta tabela acompanha cada entrega. Os passos, testes e critérios ficam na [especificação das fichas](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md). Os números na coluna de pré-requisitos usam o prefixo F19-PESQ. Para a seleção de preset, basta a ficha do candidato em avaliação e as dependências da linha 17.

| Ficha e entrega | Responsável | Pré-requisitos nesta fila | Situação |
|---|---|---|---|
| [F19-PESQ-01 — Dados e sessão do WIN](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-01) | Dados/Analytics | — | Implementada em `analytics/opening_coverage.py` e verificada por SDK/CLI. Fixtures cobrem atraso, minuto ausente, sessão especial, vencimento e disponibilidade. [Aceite por barras do WINZ26 pelo launcher](dados/B3_PUBLICO.md#cobertura-da-abertura-do-win-por-pregão). [PR #374](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/374). Microestrutura e uso no Tester dependem de captura própria. |
| [F19-PESQ-02 — Livro de oportunidades e ciclos](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-02) | App/Analytics e Laboratório | 01 | Parcial. Backtest Python grava vetos, expirações e fills conciliados, preserva sessões da abertura sem sinais e consulta via `trades opportunities`. Bancada pelo launcher verificou parcial, caixa líquido e reprocessamento. [PR #375](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/375). Eventos nativos, margem e métricas complementares pendentes. |
| [F19-PESQ-03 — Protocolo de comparação](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-03) | App/Experimentos | 01, 02 | Parcial no Linux. Pré-registro congela braços, custos, capital, janelas e embargo. Consulta compara quatro livros por pregão WIN com dias sem operações e bootstrap em blocos, sensibilidade ao tamanho do bloco e média sem o maior diferencial diário. Validação prospectiva e controles pareados por contexto pendentes. |
| [F19-PESQ-04 — ORB de referência e paridade de abertura](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-04) | App/Estratégias e HADOUKEN | 01 | Parcial. Comparação Python legado × abertura qualificada no launcher e primeiros sinais coincidentes em dois pregões públicos. Fixture demonstra a divergência na abertura atrasada. Paridade no Tester DEMO, com ordens, margem, fills e caixa, pendente. |
| [F19-PESQ-05 — ORB com caixa e distância filtradas](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-05) | App/Estratégias | 02, 03, 04 | Parcial. Consulta Python testa caixa, distância e lado com bordas inclusivas e veto do primeiro rompimento. Dois vetos conferidos em barras públicas WINZ26. Comparação econômica, ATR e variante das 10h pendentes. |
| [F19-PESQ-06 — Saídas do ORB](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-06) | Laboratório/Composição e HADOUKEN | 05 | Parcial no Linux. Composição Python confere parcial em R, break-even após redução, stop prioritário e trailing 600/500/100 por fechamento, com níveis e gap conciliados. Comparação econômica em amostra qualificada pendente. |
| [F19-PESQ-07 — Open Strike e validade da pendente](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-07) | App/Estratégias e HADOUKEN | 01, 02, 03 | Parcial no Linux. Referência Python congela primeiro M15, compara bandas EMA/SMA e modela mercado e pendente por M1. Fixtures cobrem igualdade, neutralidade, gap, expiração e ausência. Custos, encerramento e paridade operacional pendentes. |
| [F19-PESQ-08 — Primeiro reteste e polaridade](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-08) | App/Analytics e Estratégias | 01, 02, 03 | Parcial no Linux. Referência causal confirma pivô e ruptura, congela o nível e numera visitas dentro do horizonte. Fixture conserva os eventos anteriores ao deslocar pivô futuro e distingue primeiro e quarto toques. Controles e estudo dos preços de entrada pendentes. |
| [F19-PESQ-09 — CHoCH em H4](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-09) | App/Analytics e Estratégias | 01, 02, 03 | Parcial no Linux. A referência H4 distingue virada do fechamento de quebra estrutural, modela abertura posterior, stop e alvo 1R. Sweep, filtros e avaliação econômica seguem pendentes. |
| [F19-PESQ-10 — Fair Value Gap como evento e entrada](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-10) | App/Analytics e Laboratório | 01, 02, 03 | Parcial no Linux. A referência causal registra zonas, visitas, violações e validade de cinco barras. Fills, custos e controles pareados seguem pendentes. |
| [F19-PESQ-11 — Contrato comum de grade e risco do ciclo](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-11) | Laboratório/Composição, HADOUKEN e Safety | 01, 02, 03 | Parcial no Linux. A projeção compara entrada direta e grade em ticks, com os mesmos stop, custos e orçamento. Calcula margem bruta de posição aberta e pendentes quando há taxas fixas declaradas. A re-simulação exclui degraus no stop ou além dele. Margem do Tester, fills parciais e qualificação por Expert seguem pendentes. |
| [F19-PESQ-12 — Médio para frente e reposição](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-12) | HADOUKEN e Laboratório | 11 | Planejada |
| [F19-PESQ-13 — Banda dinâmica com âncora congelada](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-13) | App/Estratégias, Laboratório e HADOUKEN | 11 | Planejada |
| [F19-PESQ-14 — Gradiente assimétrico](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-14) | App/Composição, Laboratório e HADOUKEN | 11 | Planejada |
| [F19-PESQ-15 — Hedge bidirecional](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-15) | HADOUKEN/Safety e Laboratório | 11 | Planejada |
| [F19-PESQ-16 — Gradiente harmônico à vista](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-16) | App/Analytics de carteira e Laboratório | 01, 02, 03 | Parcial no Linux. Fronteiras geométricas, orçamento e patrimônio nominal para grade e dois controles. Replay, liquidez e ações corporativas seguem pendentes. |
| [F19-PESQ-17 — Gerador, paridade e promoção por candidato](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-17) | App/Presets e HADOUKEN | 02, 03 e ficha candidata | Parcial no Linux. As campanhas operacionais vinculam revisão, inputs e recibo no candidato; as duas carteiras preservam o vínculo e mantêm a qualificação inconclusiva quando falta evidência de método. Aceite nativo e promoção seguem pendentes. |

## Fase 20 — Robustez da pesquisa, execução e ciclo de estratégias

**T20.0 documental entregue em 2026-10-17. T20.1–T20.30 planejadas.** Incorpora
integralmente as dezesseis sugestões aceitas pelo proprietário, com requisitos Q01–Q16,
donos, dependências, passos, critérios de aceite e verificação por tarefa.

- [Especificação e matriz de rastreabilidade](propostas/ROBUSTEZ_PESQUISA_EXECUCAO.md).
- [Trinta fichas e ordem por marcos](propostas/PLANO_F20_ROBUSTEZ.md).
- [Prompt único F19/F20/UI e validação MT5](propostas/PROMPT_CONSOLIDADO_DESENVOLVIMENTO_MT5.md).
- [Priorização específica da UI e dos gráficos](propostas/UI_ORGANIZACAO_GRAFICOS_PRIORIDADES.md).

F20 qualifica/amplia os módulos anteriores; não cria motores/registros concorrentes nem
renumera F19/A–J. T20.1 usa o mapa T19.1; tarefa anterior já responsável conserva o trabalho
base e seu ID executor é registrado. Os caminhos novos das fichas são propostas, não
declarações de API implementada. Uma tarefa por PR, com evidência da capacidade entregue.

Priorizar cálculos/patrimônio/dados, compatibilidade/margem/custos/eventos, reprodução e
protocolo, ciclo com preset/UI e acompanhamento/recuperação. T20.30 aceita o Manual simples
sem esperar seleção automática, Ultra ou todo o catálogo; T19.35 mantém o piloto ampliado.
Seleção automática exige T20.12/13; alegação defensiva exige risco patrimonial identificado.
Recursos podem antecipar lotes pesados; carteira T20.21 é posterior, sem adiar guardas
necessárias à operação multiordem. FRP e autonomia avançada permanecem futuros/P3.

Validação segue a matriz F19: cálculo/estrutura com provas próprias, pesquisa com backtest
completo/OOS, UI real e comportamento operacional no MT5 nativo por replay/DEMO disponível.
Rede/fill ao vivo só se comprovam pelo ensaio correspondente. Nenhuma operação REAL é
autorizada por esta documentação; nenhuma capacidade foi implementada nesta entrega.

**Adendo UI:** UI-A01–A10 integram as tarefas atuais, uma por PR: organizar o Laboratório
em Analisar/Compor/Validar e comparar, contexto compacto, composição recolhível por grupos,
gráfico principal e inspetor/tabela conectados, resumos/legibilidade e recuperação de
contexto. Os gráficos entram por capacidade de dados real. T20.22 é referência de
navegação/layout; T20.23 acrescenta a ligação temporal, sem depender de volta em T20.22.
Os IDs UI são requisitos, não novas fichas; continuam 30 tarefas F20 e 57 F19.

| Classificação | Itens | Estado e condição |
|---|---|---|
| Atual/P1 | UI-A01–A10 | Incorporados aos donos T19.30–34/T20.22/23, com testes/aceites; preservar Tkinter/ttk/Matplotlib |
| Posterior/P2 | UI-P01/P02: densidade alternável e perfis completos de disposição | Após o percurso básico; detalhar ficha quando selecionados; não bloqueiam o piloto |
| Experimento/P3 | UI-X01: componente financeiro especializado, candidato Lightweight Charts | Registrado, não iniciado; prova comparável e decisão arquitetural futura antes de adoção |

Não iniciar experimento nem instalar biblioteca nova ao implementar requisitos atuais.
O padrão visual é validado em uma tela de referência antes de ampliar o percurso.

**Ponto de entrada do agente:** usar somente o bloco do prompt único acima. Ele reúne
o contexto antes enviado em parcelas, sem depender do histórico do chat. Prompts F19/F20
anteriores agora apontam para ele; não concatenar versões. Replay nativo em ambiente
DEMO satisfaz o aceite funcional histórico coberto, inclusive fora de pregão, sem alegar
execução ao vivo. Pendências de rede/fill ao vivo permanecem delimitadas. Esta consolidação
é adendo documental T20.0, sem alterar contagem de tarefas nem autorizar conta REAL.

## Checklist de revisão (use em todo PR)

- [ ] Só os arquivos listados na tarefa foram alterados (ou justificativa no PR).
- [ ] `pytest` passa localmente; nenhum teste foi removido ou marcado como `skip` sem motivo técnico.
- [ ] Mensagens ao usuário em português, com a ação de correção.
- [ ] Nenhum segredo, caminho pessoal, `config.ini`, `.env` ou `.db` no commit.
- [ ] Windows **e** Linux considerados (caminhos com `pathlib`/`os.path`, nada de `\\` fixo fora de strings do Windows).
- [ ] Painel de status deste documento atualizado.

### EXTR-02 — correção de confirmação de saída (2026-10-19)

🟢 Aceite concluído na [PR127](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/127): seis checks existentes aprovados no63e717f;1395 Ubuntu/34PG/1497Windows CI.
Follow-up para o impedimento do Ubuntu da PR126: stop passa a aguardar identidade,
não perda do token.17 testes de ciclo de vida aprovados e doctor21/1/0; sem mudar prazos,
instalador, credenciais ou sessões. Ver docs/extrator/EXTR-02_CONFIRMACAO_SAIDA.md.
CI Linux/revisão ainda pendentes; caminho Windows nativo inalterado, prova física pendente.

### T19.3 — confirmação do snapshot e retries (follow-up de 2026-10-19)

🟢 Aceite concluído na [PR129](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/129), fonte1039690: seis checks,1417 Ubuntu/41PG/1519Windows CI.
Correção isolada do impedimento herdado encontrado na revisão da #128. Confirma geração
antes de cada commit/conclusão/cache; lote/checkpoint obsoleto é revertido com ação de retomada.
Escrita em lote serializa seleção de revisões em SQLite/PostgreSQL.135 casos locais distintos
compatíveis e doctor21/1/0; CI/revisão concluídos. Versionamento global conservador preservado,
com consulta explícita de versão antiga testada. Sem AO/AC, estratégia/preset ou nova campanha.
Ver [relatório](analytics/T19.3_CONSISTENCIA_SNAPSHOT.md). Windows físico pendente específico.

### Dependência B06 do primeiro percurso — em revisão (2026-10-19)

[Decisão de risco nativa e SDK1](sdk/decisao_risco_nativa.md): origem e distribuição versionada H/S, leitor/instalador atual preservado. T19.23/B08, S09 fixo, Default/Manual, preset carregado e replay com negócios reconciliados ainda pendentes. Parcial/Pullback bloqueados; Windows físico específico. Sem alteração de runtime Python ou nova campanha numérica.

### Dependência B07 do primeiro percurso — em revisão (2026-10-19)

[Resultado observado nativo](sdk/resultado_execucao_nativa.md): B06 integrado H20/S5/M134; B07 registra resposta/fill/ausência sem novo executor. CI H39347476261, QA com1operação simulada e compilação dos seis aprovados. Sem runtime Python novo ou aceite S09/preset/UI; próximo consumidor B08/T19.23. Pullback bloqueado; Windows físico específico.

### T19.18 inicial — alvo fixo pontos/R em revisão (2026-10-19)

[Políticas de ganho](sdk/politicas_ganho.md): regra opcional no backtester e módulo explícito no BaseAdapter, âncora no fill, point/tick conhecido, stop/custos/dimensionamento preservados. Referência independente long/short, gap/spread/slip, conflito, ausência, prefixo e CSV aprovados; CI obrigatório pendente. Não conclui catálogo/ UI/preset/nativo; próxima dependência fixa T19.19 e serviço T19.23/S09. Pullback bloqueado, Windows físico específico.

### T19.19 inicial — proteção fixa em revisão (2026-10-19)

[Stop no fill](sdk/protecao_inicial.md), dependente da PR136/T19.18: pontos/tick conhecidos, proteção antes do lote, sem nível futuro no sinal.142testes focados aprovados, CI obrigatório pendente. Trailing legado monotônico preservado; catálogo ampliado/BE/High-Low/UI não concluídos. Próximo: serviço T19.23/perfil S09/Default/Manual/preset/replay com negócios reconciliados. Pullback bloqueado e Windows físico específico.

### T19.37 inicial — S09 referência mínima

Em revisão: estratégia `s09_reference`, EMA20/50 fechada com aquecimento250,
SL100/TP200 pontos no fill, composição/backtester/CSV existentes; seis anteriores
preservados. Referência independente e quatro sinais iguais aos do ensaio H,
sem alegar paridade financeira, fidelidade à fonte, Default/Manual gerado/replay
visual/UI ou aceite estatístico. Ver `docs/sdk/s09_referencia.md`.
Suporte nativo do mapper ainda indisponível; Pullback bloqueado; Windows físico pendente.
### Recorte T19.23 — conferência dos inputs no Tester DEMO

Implementação inicial em revisão: [contrato e limites](sdk/inputs_nativos.md).
Reutiliza Session/compilação/isolamento, recibo opt-in tipado e persistência aditiva.
Não conclui o adaptador de composição, a adoção dos seis, S09 ou aceite operacional.
Sem mudança dos limites, PLAY, SDK 1 ou fontes dos Experts legados. Windows físico pendente.

### T19.23 — perfil nativo S09 inicial

Em revisão, dependente de #138 (recibo) e #139 (S09), com HADOUKEN #23 integrada.
Mapper explícito da composição para os dez inputs da fonte aprovada, defaults do
perfil, conversão fração→percentual e gates de modos/limites/fingerprint. Sem escrita
de preset, UI, operação ao vivo ou aceite; identidade carregada ainda deve ser
comprovada no pacote/replay. Não conclui adoção dos seis. Ver `docs/sdk/perfil_s09_nativo.md`.
Pullback bloqueado; Windows físico pendente.

### T19.25 inicial — pacote tipado do preset S09

Em revisão, dependente do perfil #140. Manifesto v1 fechado + .set UTF-16 pelo
serializador/leitor existentes; identidade/revisão/linhagem, contexto explícito e
hashes distintos de composição/pacote/execução.60 testes focados aprovados, sem
instalar/iniciar Expert ou escrever no usuário. Nome final T19.50, Default T19.55,
Manual T19.26 e replay/UI ainda pendentes. Ver `docs/sdk/pacote_preset.md`.
Pullback bloqueado; Windows físico pendente.

### T19.50 inicial — nomes portáteis de Default/Manual

Em revisão, dependente de #141. Rótulo Unicode, slug/ID/revisão/hash separados,
nome canônico estável com hash12, limites/nomes Windows e chave de colisão; legado
não é reescrito e alias Maximalista é reconhecido sem novo gerador.51 testes focados
aprovados. Persistência/exportador/UI são consumidores; ver `docs/sdk/nomes_presets.md`.
Sem estratégia/preset automático ou aceite novo; Windows físico pendente.

### T19.55 inicial — Default imutável e seleção persistida

Em revisão, dependente de #142. Snapshot dos defaults efetivos do perfil S09 por
versão/fonte/contexto, IDs estáveis, schema aditivo e criação/reabertura idempotente.
Seleção por contexto não é substituída ao criar Default.87 testes focados aprovados;
PostgreSQL pelo job existente. Ver `docs/sdk/default_versionado.md`.
Manual, exportação e UI ainda são consumidores; sem operação/aceite novo, Pullback
bloqueado e Windows físico pendente.

### T19.26 inicial — Manual nomeado, revisão e pacote preservado

Em revisão, dependente de #143. Clone Default→Manual com ID/nome/linhagem, salvar e
reabrir, revisão imutável/Salvar idempotente, rename de apresentação preservando
identidade de execução. Exportação canônica atômica sem overwrite e importação
verificada/identidade preservada; rascunho compilado sem aceite.71 testes focados
mais4 verificações pertinentes aprovados; PostgreSQL pelo job existente.
Ver `docs/sdk/manual_nomeado.md`; UI/execução/recibo e negócios reais no Tester ainda
pendentes. Nenhuma operação ao vivo; Pullback bloqueado; Windows físico pendente.

### T19.29 inicial — conferência nativa do pacote real

O recibo do Expert e o congelamento do Ultra calculam a identidade lendo o conteúdo de cada módulo selecionado. A regressão conserva o tamanho e o horário ao editar uma linha e verifica o novo hash. A normalização LF/CRLF continua produzindo a mesma identidade para o mesmo código.

Em revisão, dependente de #144. Arquivo .set/INI efetivamente enviados, recibo de
inputs e modo Visual lidos do MQL5, Session/observador/livro/saldo existentes,
evidência aditiva e primeira divergência.46 testes focados mais3 pertinentes
aprovados com fakes; não constituem aceite nativo. Jornada real com negócios e UI
segue pendente; ver `docs/sdk/conferencia_preset_nativo.md`.
Master já integra políticas iniciais #136 b976ffa e #137 cc58de4 com árvore inteira
igual aos respectivos HEADs/seis checks aprovados. H23 d60e421 integra S09 nativa.
Zero negócios/ensaio de contrato não fecha o percurso. Pullback bloqueado e Windows
físico pendente específico.


T19.29 — complemento de revisão 2026-10-20: percurso Manual nativo com dois negócios em backtest e Replay Visual conciliados; evidência `docs/evidencias/T19_29_MANUAL_NATIVO_20261020.json`. Corrigido encerramento do visualizador próprio após relatório importado; 82 testes pertinentes aprovados, aguardando CI do código final. Ao vivo DEMO/Windows físico permanecem específicos.


T19.57 — recorte Pullback próprio (2026-10-20): perfil nativo em revisão isolada,
com UI Default/Manual, swing/alvoR, lote e metade em1R com confirmação/BE compartilhados.
Legado e Python continuam com bloqueio próprio; não há desbloqueio por herança do
aceite S09. Ver `docs/sdk/pullback_nativo.md`. Aceite final do replay/checks pendente;
cache inelegível, S09 somente Tester, DEMO ao vivo/Windows físico/carteira específicos.


T19.57 Pullback — aceite dirigido Linux/Wine:5 posições vendidas encerradas,
2 parciais1→0,5 com BE confirmado e12 fills; backtest/replay/CSV/livro/saldo conciliados.
23 inputs reais, fontes/includes/executáveis identificados; UI Manual salvo/reaberto,
parcial inviável bloqueada antes de outro Tester, consulta persistente. H#26→M#151;
fonte runtime Hae07e7b/Mc33fa1e. Evidência T19_57_PULLBACK_20261020.json.
20 processos próprios ausentes, ponte/principal preservados; trabalho local preservado.
Compra nativa não exercitada neste recorte; Python/legado têm restrições próprias.
Integração aguarda o Windows CI existente de M151, sem novo workflow.
Próxima ficha prioritária: T19.15 inicial (stop temporal/time gain/loss), reutilizando
T19.14 já integrada pela PR113/bd5cb6d; falta consumo no perfil nativo/UI, sem inferir extremos entre fills.
Cache inelegível; S09 somente Tester; DEMO ao vivo, Windows físico e carteira específicos.


Fechamento T19.57 Pullback — H#26 integrada em8ee507b; M#151 com revisão concluída
e seis checks existentes aprovados no runtimec33fa1e (inclusive Windows CI).
HEAD posterior altera apenas documentação/evidência, mantendo o código exercitado.
Aceite histórico do novo perfil: entrada/swing/R, lote1, parcial1→0,5, BE após
confirmação, encerramentos SL/TP, fills/custos e caixa reconciliados; sem promover
legado/Python, cache, live, carteira ou Windows físico. Ver recibos T19_57_PULLBACK_*.
Próxima lacuna concreta: T19.15, políticas temporais no perfil nativo e na UI.
Reutilizar relógios/identidades/trajetórias de T19.14 (já integrada), sem fabricar extremos futuros.


Integrações Pullback concluídas: HADOUKEN#26 em8ee507b, seguida de Extrator#151
em9c28c35; árvores inteiras iguais aos HEADs revisados e código igual aos runtimes
Hae07e7b/Mc33fa1e, com evidências compatíveis reutilizadas. Nenhum conflito/runtime
novo no merge. Correção do próximo recorte: T19.14 já está integrada (PR113/bd5cb6d);
a próxima ficha é T19.15 inicial, consumo de política temporal pela UI e perfil
nativo. Reutilizar trajetórias/relógios existentes; não recriar T19.14 ou qualificar
cache para prosseguir. Os limites do aceite histórico permanecem os do recibo.


T19.57 — corretivo pré-T19.15 na re-simulação: parcial inviável preserva SL/estado;
BE só acompanha close_part efetivo. Corrige dois casos long/short de lote indivisível,
com controles de redução viável.19 testes pertinentes aprovados; código nativo e
backtester já aprovados preservados, sem repetir seus ensaios. Dados/resultados antigos
não são regravados. Cache permanece inelegível e modalidades mantêm aceites próprios.


T19.15 inicial em revisão isolada: política temporal tipada (segundos desde o fill),
limite absoluto/progresso e prazos gain/loss/tie; moeda e região de empate explícitas.
S09v1.30/30 inputs, UI Default/Manual e recibo de decisão/ack; usa guardas, execução,
parciais e trajetórias existentes, preservando max_bars e perfis anteriores.
Depende de MPR153 (parcial inviável na re-simulação) e HADOUKENPR27; protótipo não
concede aceite até replay próprio com saídas/fills reconciliados.176 testes pertinentes
M compatíveis e testes do controlador/header H; ver docs/sdk/saidas_temporais.md.
Cache inelegível; S09 Tester, live DEMO/Windows físico/carteira permanecem específicos.
T20.25 — scanner durante encerramento (2026-10-20): ensaio dirigido T19.15
interrompido antes do Tester ao observar cmdline vazio de processo em término.
Linux agora ignora somente zombie ou processo comprovadamente ausente; processo
vivo sem identidade mantém recusa, com PID e ação na mensagem. Windows continua
identificado pelo executável. 69 testes de isolamento/controles aprovados; nenhuma
liberação de recursos inferida, nenhuma sessão alheia encerrada. Retomar apenas os
casos temporais pendentes após incorporar este corretivo pelo Git.

Windows CI de M#153 revelou timeout em test_cli_batch: o processo falso simulava
Linux mas varria processos reais do runner. A fixture de comandos falsos agora
usa inventário vazio, substituível pelos testes explícitos de ownership. 74 testes
de lote/isolamento/controles aprovados; código de proteção real preservado.


T19.15 inicial — aceite histórico dirigido concluído: S09v1.30 permite configurar
Manual nomeado com prazo absoluto, lucro mínimo e gain/loss/empate; salvar/reabrir/
exportar e conferir decisões/confirmações na UI. Quatro recortes, oito resultados
persistidos,4 posições/8fills cada;30 inputs reais, CSV/livro/saldo reconciliados.
42 PIDs próprios observados ausentes, scanner final vazio, ponte/principal e WIP
preservados. Backtest de progresso recuperado dos artefatos após SIGTERM do coordenador
(causa não comprovada), sem reexecutar Tester; ausência de recursos conferida após
a interrupção. H#27 integrada7759344; depende de M155→M153, checks M existentes
aguardados antes de integrar M154. Fonte Mffcbb0c/H09068ad; fixture/docs posteriores
não alteram runtime. Recibo T19_15_TEMPORAL_20261020.json. Cache inelegível; S09
Tester; live DEMO, Windows físico, carteira e gradientes específicos. Próxima ficha
elegível a delimitar: T19.16 depende de T19.15 e dos contratos ER/Donchian/ATR;
confirmar dependências antes de implementar, sem qualificar cache por otimização.

Próximo recorte T19.16: ER(20) já existe no registry canônico M
(analytics/indicator_registry.py); ATR Wilder já existe em HDK_StrategyMath sobre
barras fechadas. Falta consumidor ER causal tipado no perfil nativo e contrato de
atualização do prazo, sem reiniciar idade/afastar SL. A variante com canal continua
dependente de T19.7; reutilizar Donchian existente, sem declarar essa ficha concluída.
Inspeção delimitada de dependências, sem código/campanha nova dessa próxima tarefa.

Integrações pré-T19.15 concluídas: M#155 emcec01c1 (varredura/fixture) → M#153
em133eaa6 (parcial/BE na re-simulação), ambas com seis checks no fonte final e
árvore inteira idêntica ao HEAD revisado. H#27 já em7759344. M#154 retarget para
master com runtime inalterado; aguardar o Windows existente no fonte8f9c36c.
Recursos: após todos os iniciadores saírem,42 PIDs ausentes,0zombies/0reutilizados,
oito perfis vazios e ponte/principal preservados. Cópias do cache cifrado de login
do perfil recuperado também limpas pela mesma regra da rotina de encerramento.

Fechamento T19.15 inicial: seis checks obrigatórios aprovados no fonte8f9c36c,
inclusive Windows CI; revisão técnica e aceite funcional concluídos. HEADs
posteriores só documentam evidência/dependências, mantendo código e testes idênticos.
Dependências integradas H27/7759344 → M155/cec01c1 → M153/133eaa6. M154 final
pronta para merge em master, candidato inteiro conferido contra a árvore revisada.
UI e oito resultados históricos preservados; próxima lacuna é consumidor ER causal
de T19.16, seguido da variante de canal condicionada a T19.7. Sem campanha repetida.
Cache inelegível; S09 Tester; live DEMO/Windows físico/carteira/gradientes separados.


T19.16 inicial em árvore isolada: TM05, ER(20) canônico após idade mínima explícita.
Novo perfil S09v1.40 opt-in; controlador temporal compartilhado conserva âncora,
prioridade, confirmação e congelamento. UI/32 inputs e recibo independente de21
closes fechados. Revisão, checks e aceite dirigido pendentes; sem aceite de canal/ATR,
Pullback ER ou live. Detalhes em docs/sdk/tempo_er.md.


T19.16 inicial — TM05/ER com idade: aceite funcional dirigido concluído no S09v1.40,
fingerprint24a4d21ae609d9c7, H#28 runtime994d1ba; M#156 runtime75846d1.
Manual configura idade mínima/limiar, salva/reabre/exporta; consulta mostra ER e
instante conhecido. EURUSD/M5,14→15/10/2026: um backtest e um replay,4 posições/8fills
por execução,4 saídas ER reais e32inputs conferidos; referência Decimal/canônica,
fonte/22includes/binários identificados, caixa/livro/eventos conciliados.
12PIDs próprios encerrados, zero zombies/sobras; ponte/principal preservados.
147 testes dirigidos e doctor20OK/1opcional/0falhas;26Tools no provedor.
Checks existentes do consumidor em curso; integração H#28→M#156 ainda pendente.
Recibo: docs/evidencias/T19_16_ER_20261020.json. Sem repetir campanha anterior.
Aceite restrito ao cenário; não habilita Pullback ER, canal/ATR, carteira, gradientes,
cache ou live. Próximo recorte elegível após integração: TM06, canal Donchian + tempo,
com T19.7 verificada. S09 somente Tester; Windows físico/live DEMO separados.

Integração T19.16 provedor: H#28 emc58d8ba, dois checks no runtime994d1ba;
árvore final idêntica à revisada e fonte preservado. M#156 aguarda somente
suítes Ubuntu/Windows existentes; demais quatro checks aprovados. Alinhamento
dos dois executáveis instrumentados ao fonte revisado/22includes e INI do Tester
conferido no recibo. Trabalho original preservado (HEAD/index/branch/status).


Fechamento T19.16 inicial/TM05: seis checks obrigatórios aprovados no runtime
75846d1d699010ffcf84011f7c5f4586b62dc332 (workflow39458567536). H#28 integrada
c58d8ba; M#156 entrega o consumidor revisado, com delta posterior apenas documental.
Aceite funcional ER e igualdade de contextos/livro backtest↔replay preservados,
sem nova execução/campanha. Windows físico detalhado no checklist específico;
S09 somente Tester, cache inelegível e demais limites mantidos. TM06/Donchian+tempo
é condicionado à publicação Donchian da ficha T19.7, encontrada ainda pendente; T19.16 completa não foi aceita.


T19.7 inicial/I10 — dependência concreta encontrada ao retomar TM06: função Donchian
existia, mas canal não estava publicado no registry/store. Recorte isolado adiciona
14 IDs de Donchian(20), referências atual/anterior explícitas, posição/distâncias,
materialização, consulta e CSV existentes; UI exporta valores do store com relógio
explicitamente declarado. Revisões/gaps conhecidos preservam disponibilidade/as-of.
Testes dirigidos e doctor aprovados; checks/revisão em curso. Não conclui Envelopes,
regressão ou TM06. Nenhum replay aprovado repetido; ER/M#156 preservado.
Contrato e limites: docs/analytics/T19.7_DONCHIAN.md.


Fechamento T19.7 inicial/I10 na PR157: seis checks obrigatórios aprovados no
runtime1b50519e1baf831867d1f729b9900e86a47d9ec9, workflow39469169508. Revisão
sem pendências impeditivas; delta posterior só documental. Donchian(20) publicado
em14IDs, consulta/store/CSV/ação UI conferidos. Envelopes/regressão continuam
pendentes; TM06 tem aceite separado no consumidor M158/H29. Fonte de teste controlada
não é aceite operacional MT5. Recibo T19_7_DONCHIAN_20261020.json; nenhuma campanha
histórica ou replay ER repetidos. Windows físico/cache/live mantêm seus limites.

T19.16/TM06 em revisão dependente de M#157/I10: novo perfil S09v1.50 configura
prazo desde último close favorável além do canal anterior20; exige rompimento
observado e retorno inclusivo. Idade/SL/prazos antigos preservados. UI/33inputs,
contexto/journal com instante conhecido e reconciliação; testes dirigidos e compilação
aprovados, aceite nativo/checks pendentes. H runtimeeaaa059; sem liberação live,
Pullback temporal, ATR adaptativo, gradientes ou carteira. Contrato tempo_donchian.md.

Revisão TM06 identificou falta de teto absoluto obrigatório. Guardas Python/nativo
agora recusam canal ativo sem max_seconds positivo desde primeiro fill; teste
específico aprovado. Ensaio preliminar sem teto preservado, sem aceite final.
Novo ensaio mantém janela/sizing/SL/TP e acrescenta teto3600s: nova verificação
justificada por mudança de proteção/runtime, sem busca estatística.


T19.16/TM06 — aceite dirigido final concluído: S09v1.50/b39a586b622e4713,
H runtimeeaaa059 e M runtimea9c2b66. UI configura idle30s e teto obrigatório3600s,
lote0,25/SL500/TP1000. Um backtest e um replay finais no mesmo dia EURUSD/M5:
2 posições/4fills, uma saída absoluta e uma Donchian por execução;18observações,
33inputs carregados, journal/livro/fills/caixa conciliados. Fonte/23includes/binários
conferidos;12PIDs próprios encerrados, ponte/principal e trabalho original preservados.
Consulta/reabertura/exportação UI conferidas; preliminar sem teto excluído do aceite.
H#29 tem dois checks aprovados; M#157/H#29 integradas, M#158 com seis checks aprovados.
Recibo T19_16_DONCHIAN_20261020.json; sem aceite para ATR adaptativo ou Pullback
temporal, live DEMO, carteira/gradientes/cache. Próxima dependência elegível após
fechamento: TM07, horizonte ATR limitado, mantendo os contratos e aceites próprios.

Fechamento TM06: dependências M#157 (bd11940) e H#29 (596f2c8) integradas antes
do consumidor M#158. Seis checks existentes aprovados no runtimea9c2b66:
Ubuntu1895/199 skips, Windows CI2012/82 skips, PostgreSQL52; sem novo workflow
ou repetição de campanha. Base master incorporada por merge, conflitos somente
documentais resolvidos preservando I10 e TM06; código final idêntico ao fonte
revisado/testado/nativo. Delta posterior somente docs. Windows físico segue pendente.

T19.16/TM07 — ATR limitado em implementação/revisão: novo perfil S09v1.60,
35 inputs; prazo base × ATR de entrada/ATR conhecido, mínimo e teto absoluto
obrigatórios desde primeiro fill. Base/semente250 fechadas congeladas; ATR14
canônico/Decimal, sem reset por parcial/reinício/correção. UI Manual opt-in,
consulta de contexto e recibo/replay pelo serviço existente. 180 testes focados
Python/UI/contratos/recibos, 28 Tools nativos e estática124 aprovados; compilação
isolada aprovada, 2 PIDs próprios observados encerrados. Ensaio funcional dirigido
e checks finais pendentes. H#31/runtime11d0c40; não altera painel ou Pullback.
S09 somente Tester; cache inelegível; live DEMO/Windows físico/carteira/gradientes
e relógios volumétricos mantêm aceites próprios. Contrato docs/sdk/tempo_atr.md.

Ensaio TM07 preliminar recusado: saídas ATR ocorreram, mas snapshots extensos
da fonte não apareceram no journal real; replay dependente interrompido. Fonte
agora em blocos curtos identificados; teste de tamanho reproduziu o defeito e
passou com a correção. 16 testes de recibo incluindo blocos ausentes/repetidos/
truncados aprovados. Perfil corrigido db930f548c8e10d0. Recompilação e mesmo par
funcional serão repetidos pela mudança concreta de runtime; preliminar preservado
sem aceite. CI final será o da revisão corrigida, sem reaproveitar fonte invalidada.

TM07 — aceite dirigido corrigido concluído no perfil1.60/db930f548c8e10d0,
H runtime8b40cac e M runtime295c323. Mesmo EURUSD/M5 14→15/10/2026,
base600/min60/teto3600s; lote0,25/SL500/TP1000 fixados antes do ensaio.
Backtest e replay:4 posições/8fills cada,4 saídas ATR,9 contextos e35inputs
carregados por execução; horizontes588–626s observados, contexto/livro/fills/
caixa7,75USD conciliados. Fonte/24includes/wrapper/binários conferidos.
22PIDs próprios observados encerrados,5 perfis vazios (inclui preliminar/compilações),
ponte/principal preservados. UI: Manual salvo/reaberto, consulta e exportação
conferidas sem novo ensaio. Preliminar recusado preservado sem aceite.
H#31: dois checks corrigidos aprovados; M#159: aguardar workflow39485700757
existente no código295c323. CI92d6aac cancelado após mudança concreta de runtime.
Recibo docs/evidencias/T19_16_ATR_20261020.json. Sem liberação live, Pullback
temporal, carteira/gradientes ou relógios volumétricos; Windows físico pendente.

TM07 — novo achado concreto de recuperação: base ATR perdida na reinicialização
recusava controlador inteiro. Teste real de header reproduziu e passou após correção:
só ATR inelegível, idade/teto/SL conhecidos preservados. Hash/identidade diferentes
continuam recusados. Par8b40cac/295c323 preservado para caminho normal, sem substituir
aceite do novo fonte. Novo alinhamento e checks obrigatórios necessários pela mudança
de runtime; não há busca de outra janela nem campanha histórica ampliada.

TM07 — fonte final após guarda de recuperação: H52c1001/Mf5583f7,
S09v1.60/4afcfe4bcef17c18. Compilação e novo par alinhados na mesma janela
e parâmetros:4 posições/8fills/9contextos cada,35inputs; replay/caixa7,75USD
conciliados, horizontes588–626s.24includes/wrapper/binários exatos.36PIDs
próprios observados encerrados em8 perfis no conjunto (inclui versões preservadas),
ponte/principal intactos; nenhuma sessão nativa ativa. Manual/consulta/exportação
UI reabertos no banco existente, sem novo ensaio. Falha de perda de base ATR
validada por header real/plataforma falsa; par nativo final exercitou caminho
normal, sem forçar corrupção/crash. Checks H finais aprovados; M aguarda somente
workflow39488078713 existente. Revisões substituídas canceladas pelos defeitos
concretos registrados. Recibo T19_16_ATR_20261020.json; limites permanecem.


Fechamento TM07: H#31 integrada em fe0e6e9, runtime52c1001. Os seis checks
obrigatórios existentes aprovaram Mf5583f7, workflow39488078713. Código final
revisado e ensaio funcional com negócios/35inputs conciliados; alterações
posteriores só documentais. M#159 segue essa dependência e a conferência da árvore
final. Recibo T19_16_ATR_20261020.json;36 processos próprios encerrados e8 perfis
vazios comprovados, ponte/principal preservados. Manual configura base/mínimo/teto
ATR, salva/reabre, consulta contextos conhecidos e exporta pelo serviço existente.
Próxima ficha: T19.20, intervalos/dias/ciclos por sessão com fuso e contadores
de primeiro fill explícitos; calendário observado T13.1 reutilizado sem presumir
DST ou sessões futuras. S09 somente Tester, cache inelegível; live DEMO, Windows
físico, Pullback temporal, carteira/gradientes e relógios volumétricos continuam
com aceites próprios. Não houve nova campanha histórica nem dispatch duplicado.


### T19.38 — S10/EMA, consumidor em revisão (2026-10-21)

Variante declarada e Move Guard único no Backtester; perfil nativo fechado1.30,
Default/Manual/orçamento e oito parâmetros, exportação e validação de janelas/recibo/livro.
H#30/#45 integradas; aplicação dependente dos perfis PM12/#165. Ver
[sdk/stoch_ema9_nativo.md](sdk/stoch_ema9_nativo.md). Cinco negócios Python em528 barras
reais, resultado−819,29 e reabertura reconciliados, em base copiada. Não é paridade nativa
nem aprovação financeira. Compilação isolada0/0 não é binário carregado; CI final/revisão,
instalação e aceite nativo/replay/visual seguem pendentes. Cache/live/Windows físico não
qualificados; T19.38 completa permanece aberta.


Correção T19.38 do CI39548192469/ce09fe6: contagens de catálogo atualizadas por lista
explícita, fixture exige especificação tipada nos novos níveis; projeção T16.6 recusa
Move Guard sem série/contexto, preservando paridade legada e sem gestor paralelo.
58 focados Tk/Xvfb e14 re-simulação passaram. Fonte/pin MQL e backtester intactos;
CI final, revisão do corretivo e instalação continuam pendentes.

### T19.36 — VWAP percentual, consumidor em revisão (2026-10-21)

Fundação Python48feaf8 composta por Git e perfil nativo VWAP1.20/fp7139d746ab6b2c1d
sobre Hdc789710/PR46: Default preservado, Manual/revisão/exportação, parâmetros e
orçamento fechado, TP central obrigatório quando banda0. Conferência estrita de
janelas OHLC+real/ticks e fonte efetiva; leitor compartilhado preserva S10. 152 testes
Tk/integração;110 novos Python/240 regressões compatíveis; doctor20/1/0; Expert e
wrapper de recibo compilados6276/Wine0/0. Histórico real copiado2112barras M15,
volume ticks explicitamente escolhido após recusa Auto pelo gate real_volumeunknown:
0operações/resultado0, salvo/reaberto; sem aceite financeiro/negociação.

[Contrato, evidências e limites](sdk/vwap_bands_nativo.md). Revisão/CI/instalação do
consumidor e recibo/Tester/replay real permanecem próprios. Auto Python não recebe
waiver de fonte; cache, completude, broker, Windows físico e live não qualificados.
T19.36 completa permanece aberta. S10/App166 conserva sua fila de CI separada.


### T19.39 — Madrid, variante e consumidor em revisão (2026-10-21)

Núcleo Python111ae036 composto por Git preservando d10/6981. Perfil Madrid1.20,
H6677bce1/fp870c0f8db71c3d5a,13 inputs fechados; seis parâmetros, orçamento até0,5%,
Default preservado e Manual revisionado/exportado. Recalcula cada janela observada
com sementes C0/TR0; point mode converte M1 e N×point, guard é proposta inclusive
sem entrada, TP escolhido inválido não vira TPoff. Motor/Move Guard únicos mantidos.

165 integrações Tk/service/regressões aprovadas, mais dirigidos finais; Expert e
wrapper6276Wine0/0, sem terminal/Tester; pacote real13 inputs relido em base isolada.
Histórico Python528 barras/10 trades/105,10 reconciliado e reaberto, sem paridade ou
aprovação financeira. Identidade Python pode ser frozen_reference no gate genérico;
nenhuma qualificação nova de cache nativo/live. T16.6 recusa gestão por sinal sem
contexto próprio. [Limites e evidência](sdk/madrid_nativo.md).

Tarefa integral permanece aberta: variante sem FC/FV persistente/TP móvel, CI final,
instalação correspondente, Tester/replay real, Windows físico e DEMO operacional.
S10/VWAP não perdem seus pins/guardas nem seus resultados anteriores.


### T19.40 — HA/HiLo, variante e consumidor em revisão (2026-10-21)

Núcleo515a3b9 composto por Git, somente3 runtimes e políticas compartilhadas existentes.
Perfil HA/HiLo1.20/fp5dad3bbabab0343f/H6b4f,10inputs fechados,3params e risco composto
até0,5%, Default preservado e Manual revisionado/exportado. Leitor recompõe propostas
porjanela, buffer/SLbrutos, TPzero obrigatório nesteperfil; não infere execução da
reversão pela intenção reconstruída. Fontes do observador mantêm mesmosrisk/executor.

220 testes integraçãoTk/service/regressões passaram,80próprios/432núcleo compatíveis
reutilizados. Expert/wrapper6276Wine0/0, contexto liberado/principal preservado; pacote
real10inputs relido em base isolada. HistóriaPython528barras/24trades/−382,223
reaberta/conciliada, spechistórica desconhecida; não financeira/paridade. Cachegenérico
pode reconhecer identidade, sem qualificaçãooperacional/nativa. Tarefa integral
continua aberta: variante/CI/revisão/instalação, reversão broker/Tester/replay/painel,
Windowsfísico e DEMO. [Limites](sdk/ha_hilo_nativo.md).

Dependências já instaladas: App166d6bb557/H9334 (S10) e App1679579a62/H11bb (VWAP),
checks finais verdes, mesma configuração/atalho/ponte/principal e exposição0. S10Manual
rev2/export15inputs e backtest negativo reabertos na UI do proprietário. Madrid
mantém sua fila App168; não foi promovido por este registro.


### G19.9 — Super ATR, estudo visual (2026-10-23)


## T20.30-HOST1-DRIVE

**Estado e dono.** Planejada para Recursos/Dados no App, com apoio do integrador
de recuperação. Adendo de T20.30-HOST1. Reutiliza a cópia SQLite, o ciclo de
manutenção e os contratos de verificação e recuperação existentes. O manifesto
da cópia de uma base deve distinguir seu escopo do pacote de recuperação do host.
[`resources.files.backup`](../mt5_extracao/resources/files.py) ·
[Manutenção](../mt5_extracao/resources/automation.py) ·
[Verificação](../scripts/verify_recovery.py) ·
[Recuperação](../scripts/recover_cloud_backup.py).

**Dependência.** Cliente OAuth de aplicativo instalado criado, Drive API
habilitada e consentimento com a conta autorizada testado, incluindo renovação
e revogação. Usar escopo por arquivo (`drive.file`) para a pasta dedicada
criada pelo App ou concedida explicitamente. Guardar tokens em armazenamento
seguro local. O proprietário seleciona a conta, a pasta, as bases e a frequência.
[OAuth para aplicativos desktop](https://developers.google.com/identity/protocols/oauth2/native-app) ·
[Escopos da Drive API](https://developers.google.com/workspace/drive/api/guides/api-specific-auth).

1. **Validar o destino.** Após conectar, antes de cada envio e no ciclo de
   manutenção autorizado, conferir por leitura a identidade da conta vinculada,
   o ID e tipo da pasta, sua disponibilidade, privacidade, permissões de gravação
   e espaço quando conhecido. Mudança de conta, pasta compartilhada ou privacidade
   inconclusiva bloqueiam o envio. CLI e Recursos mostram estado, horário da
   última verificação e ação para corrigir revogação, indisponibilidade ou falta
   de acesso. A validação de rotina é somente leitura.
2. **Salvar e conferir.** Com envio desativado por padrão, produzir um snapshot
   SQLite consistente pelo mecanismo existente, com conferência local. Separar
   base ativa, pesquisa e QA no destino e no manifesto. Cifrar as bases privadas
   antes da transferência, com recuperação da chave independente do Drive e do
   OAuth. Enviar com retomada e identidade estável por cópia. Conferir tamanho e
   SHA-256 remoto quando fornecido, ou por releitura dentro do orçamento. Na
   ausência de prova, registrar verificação pendente. O recibo distingue cópia
   local, envio, verificação remota e restauração ensaiada. Manter a última cópia
   boa em falha, cancelamento ou retry, sem apagar versões no Drive.
   [Envio retomável](https://developers.google.com/workspace/drive/api/guides/manage-uploads) ·
   [Metadados e checksums de arquivos](https://developers.google.com/workspace/drive/api/reference/rest/v3/files).
3. **Provar recuperação.** Em conta e pasta de QA autorizadas, verificar
   consentimento e renovação, interromper e retomar um envio, repetir a mesma
   tentativa sem duplicata e provar as recusas de acesso e destino alterado.
   Exercitar quota e indisponibilidade com falhas controladas. Recuperar a cópia
   sintética em diretório novo, conferir manifesto,
   decifração, integridade SQLite e contagens de referência. Registrar SHA do
   App, identidade da cópia e resultado em recibo privado, com estado visível
   pela CLI e por Recursos. Em outro host, reautenticar pelo fluxo oficial.
4. **Qualificar PostgreSQL separadamente.** Depois do percurso SQLite, ligar o
   mesmo transporte a um dump consistente produzido com `pg_dump` e provar
   `pg_restore` em banco de QA isolado, com versão, extensões, objetos e contagens
   conferidos. Declarar o backend pendente até passar nesse percurso.

**Limites de operação.** Aproveitar a manutenção e os limites de recursos
existentes. Medir CPU, RAM, swap, I/O, disco e volume total do pacote antes de
cópia ou restauração grande. Downloads acima de 70 MB seguem o fluxo manual do
projeto, inclusive pacotes divididos. Manter a proteção privada de recuperação
existente durante a qualificação. Excluir credenciais, tokens e configurações
sensíveis do pacote, dos logs e do Git. A ativação para uma base do proprietário
exige destino e política de backup autorizados.

Três curvas20/SMA/1×–3× pontilhadas no preço, RGB, catraca e virada estrita
implementados noH316cb6ba. App fecha ativo/matemática e pinmanual revisado,
sem ampliar automáticos/risco/executor.126App/88H/checker161/compilação0/0;
versão1.01 com diagonais inspecionadaEURUSD/M5 e instalada na prévia,
composta com correção de monitorPR204. [Contrato e pendências](sdk/super_atr.md).
50curvas/adaptação/Profit/Windowsfísico são próprios.

### G19.10 — monitor e área interna Wine (2026-10-23)

Correção do retorno do dock: preparar modos internos na cópia Wine ANTES do
primeiro processo, além da janela externa. Baseline85/final126 testes,
doctor20/1/0; prova isolada3456×1458; PLAY normal3456×1458 e REPLAY
normal1280×800 concluídos,128 testes finais e correção de corridaBadWindow;
Windows físico pendente. [Contrato e continuidade](sdk/play_replay_monitores.md#g1910--área-interna-no-retorno-do-dock).

AtualizaçãoG19.9 pelo proprietário:1.02/dez curvas20/SMA/desvios1 a10 e tema
Cinza Claro instalados/inspecionados em3456×1458,89H/126App/checker161/0-0.
Mantidas diagonais, pontilhado e futuro50/adaptação pendentes.

### G19.16 — alvo probabilístico e mostrador (2026-10-23)

Implementado no HADOUKEN7.10; App acrescenta pin exato352de5268dcd32ae mantendo
revisões antigas. Conjunto10/20/30, primeira passagem ao TP/SL existente, amostra
madura/quatro categorias e pressão separada de probabilidade. Gestão opt-in/DEMO,
padrão desligado, parcial80/final90, mesmo executor. Mostrador independente do
timer com seta neutra/verde/vermelha e fallback inline em espaço restrito.
[Uso, matemática e pendências](sdk/alvo_probabilistico.md). Calibração/resultado
financeiro, fills/Tester, concorrência/restart amplo e Windows físico pendentes.
Sem alteração no pilar de dados, banco owner, launcher/monitores ou Safety publicada.
## Recuperação de continuidade — 2026-10-26

Correção do bootstrap T20.30-HOST1: a preparação sem MT5 agora usa o diagnóstico
explícito `doctor --development`. Mantém falhas de configuração, dependências,
diretório do banco e terminal configurado inválido; ausência de terminal é aviso
somente nesse perfil. Não consulta ponte ou contas e não qualifica operação
nativa. O doctor normal conserva o contrato anterior.

Checkout único por componente em `MT5X/repos/`; o bootstrap deixa de criar uma
pasta de worktrees. Bancos privados de pesquisa/QA e WIPs resgatados continuam
separados da base ativa e não são promovidos pelo bootstrap.

Verificação neste host: baseline focado 26/26; recorte após correção 58/58
(`test_development_host`, `test_bootstrap_doctor`, `test_recovery_verification`,
`test_packaging`). A suíte ampla inicial foi interrompida após 185 pass/31 skip
em 218 s; não constitui aprovação integral. Windows e MT5 real não exercitados.


MEN-04: classificador local por objeto disponível, qualificado apenas no benchmark
controlado inglês (44 casos, precisão P90,9%/N100%; recall P100%/N90%; dois erros
preservados). Sem avaliação humana independente ou precisão geral HN.
Captura pública64itens/Q8:8 abstenções, P=N=0 com motivos; corte de Q preservado.
SDK/CLI explícitos, cancelamento real e retry sem apagar P/N. Próxima frente:
MEN-05 catálogo/store/snapshot; MEN-06 Laboratório; MEN-07 segunda fonte; MEN-08
reconciliação/proteção. [Contrato e limites](dados/PLANO_ESTRUTURA_DADOS.md#1814-classificação-men-04--domínio-controlado-em-inglês).


MEN-05: catálogo/consulta Q/P/N reutilizados e snapshot canônico v5 opt-in para
séries/temas sem OHLCV. Janela UTC explícita, todos os recibos/revisões e
transporte íntegro; nenhum preço/calendário fictício. Formatos anteriores
preservados. SDK/CLI de captura/exportação/importação; receptor não ganha fatos
atuais. [Contrato](dados/PLANO_ESTRUTURA_DADOS.md#1815-catálogo-consulta-e-snapshot-men-05).
Próximos:MEN-06 Laboratório, MEN-07 segunda fonte, MEN-08 reconciliação/proteção.


MEN-06: consumo no Laboratório existente por janela, incluindo temas sem preço,
Q/P/N legíveis com fonte/versão/estado e abstenções, SMA canônica sem preencher
lacunas, espera/cancelamento e abertura/transporte de snapshot. Relações seguem
o formulário/motor existentes; referência sintética forte+1/nula0, sem selo
financeiro ou cruzamento fora dos donos vigentes. [Contrato](dados/PLANO_ESTRUTURA_DADOS.md#1816-consumo-men-06-no-laboratório-existente).
Próximos:MEN-07 segunda fonte pelo mesmo contrato; MEN-08 proteção/regressão final.


MEN-07: segundo publicador independente pelo mesmo contrato/consumidores,
Stack Overflow via API pública Stack Exchange. Painel explícito, licença
observada/inferida por política distinguidas, quota/backoff persistidos, retomada
e cancelamento. Fonte real16 itens/Q1/P0/N0/1 abstenção preserva HN e preços no
mesmo símbolo. [Contrato](dados/PLANO_ESTRUTURA_DADOS.md#1817-men-07--segunda-fonte-stack-overflow-via-stack-exchange-api).
MEN-08: fechamento/regressão/proteção independente e handoff, sem certificar
cruzamentos ausentes, precisão geral de fonte, conta/nativo ou Expert.


**MEN-08 — aceite integrado em29/10/2026:** regressão pertinente221 aprovados/
18 casos PG não executados no host,347,57s; PG96 aprovados no SHA de código
MEN-07 pelo CI. Doctor offline16 OK/2 avisos/0 falhas. Proteção privada e restore
160 arquivos/30 bases QA conferidos, sem base do proprietário/corpus bruto.
Cadeia de PRs aberta, sem merge/release. Fontes adicionais/precisão representativa
PT/EN e cruzamentos nativos/financeiros continuam nos gates discriminados no§18.18.

Após a correção da corrida PG:98 testes do gate PostgreSQL aprovados no host
(359,48s), com dois novos casos concorrentes que falhavam antes. Os96 anteriores
são baseline do código MEN-07, sem somar as rodadas como testes distintos.

Regressão após a correção: **196 aprovados/18 PG não executados no comando
SQLite**,213,95s, cobrindo MEN, definições e materialização composta; casos PG
foram executados separadamente no gate98/0 acima. Rodadas sobrepostas, não somar
como casos distintos. Doctor repetido após o ajuste:16 OK/2 avisos/0 falhas.


### Pilar operacional — F04.1 em02/11/2026

Fundação financeira/recuperação implementada em H1f6dca03/PR78 e Safety27b8599/
PR11 candidata1.12; App reconcilia pins de desenvolvimento e leitura da carteira.
148testes H, checker170,16consumidores0/0, Smoke0/0,17headers e instalação17→0.
Tester DEMO: estado completo/truncado; B07 com entrada/saída e caixa; S09 com
13posições/39deals/9+4etapas,44inputs e53fontes físicas. Fonte e binário vinculados;
não é aceite de broker, rede/processo, netting ou Windows físico. O protótipo de
reserva não foi conectado ao envio nem distribuído. F04/05/10/11/12 continuam
abertos para journal, consumo, ator/posse, planos e margem agregada. Matriz e
sequência permanecem na seção9 do inventário; SA-REF-01/runtime33c2fa1 intactos.
App7c51bc4/PR272:182testes dirigidos, doctor16OK/2avisos/0falhas; prévia338arquivos
conferidos e CLI pelo launcher com indisponibilidade explícita. Ponte atualizada
com posse; cálculo de conta não qualificado sem conta carregada. QA F04 privada
restaurada:137arquivos/seis bancos, cinco anexos na página existente/seq21.

**F04.2:** H6c960fde/PR79 persiste reservas, contador e tombstones com SHA256;
GVs são projeção, recuperação ambígua bloqueia.149testes H/checker170, compilação
0/0 e sete checks de I/O no Tester sem ordens. Safety27b8599 não distribui esse
protótipo. Vínculo completo da intenção e consumo/reconciliação continuam abertos.

Corretivo dos testes da ponte F04.1:71aprovados e três CLI sobrepostos
revalidados; whitelist exige somente os dois cálculos nativos de leitura entre
order_*, preserva recusa de execução/check e não libera cálculo desconhecido.
Doctor16OK/2avisos/0falhas. CI integral do pai tem duas falhas de testes obsoletos
documentadas na continuidade; nova execução não é presumida verde.

**F04.3:** Hd8567f26/PR80 vincula pedido/intenção/contexto e implementa conciliação
da reserva por ordem/deals/posição/snapshot.151testes H/checker170, compilação0/0,
oito checks de I/O no Tester sem ordens; fills/conciliação só simulados. Safety
27b8599 não distribui o protótipo. Seguem abertos executor/manifesto App, limites
de ativo/grupo/plano, journal de reduções e aceites operacionais.

**F04.4:** F04.4: H178ac146/PR81 liga entradas do SafeExecutor ao journal, opt-in sóTesterDEMO.
Intenção tem uma tentativa, SENDING é durável antes do envio e resposta observada
é distinta da gravação confirmada. Consumidor sem vínculo recusa política/journal
em vigor; liderança mantém arquivo Common exclusivo, sem roubo por pulso vencido.
154testes H/checker171/17compilações0/0. Tester na fontebb4760a5d7e8e4c6 confirmou
entrada/resposta/conciliação, duplicata recusada com posição aberta e encerrada,
uma saída e zero remanescentes; caixa−0,66USD reconciliado. Nove fontes iguais por
hash. Ordem histórica a mercado pode trazer preço0; o preço real continua exigido
nos deals. Hashes de vínculo são fixtures explícitas, sem atestação de preset App.
Safety27b8599 continua detached/candidata1.12 e não distribui o protótipo.
Proteção na página privada existente, sequência24:177arquivos/oito bancos de QA,
seis partes/oito anexos; todos os hashes/linhas SQLite conferidos e325blocos
anteriores preservados. Inclui dois timeouts e três diagnósticos inválidos.
Próximo: manifesto App e journal geral de gestão, depois ativo/grupo/plano,
pendentes/consumidores e capacidades restantes. Sem aceite ao vivo/restart/Windows.

**F04.5 — em revisão:** F04.5: o SafeExecutor persiste intenções de close/parcial, proteção monotônica e
cancelamento no mesmo journal/contador/trava das entradas. Posse exige contexto e
ordem/deals/identificador estável; magic isolado não concede gestão. SENDING vem
antes do OrderSend existente, resposta bruta/request_id e efeito são distintos;
incerteza e parcial de broker não se repetem automaticamente. Sem pulso bloqueia
entrada e mantém redução comprovada. Envelope3 conserva entradas/tombstones.
157 testes Tools, checker 171 e Tester na fonte e7f7e708e66cd228: uma entrada,
parcial voluntária, avanço de SL preservando TP, fechamento do saldo e seis tipos
de pendência colocados/cancelados. Journal com 1084 linhas: sete entradas e nove ações
encerradas; R inicial de 10 USD/volume de 0,02 lote preservados e caixa −0,94 USD reconciliado.
Não é BE por gatilho financeiro nem fill parcial real do broker. Vínculo ainda
usa hashes de fixture; manifesto App e consumidores continuam em implementação.
Safety 27b8599 permanece detached/candidata 1.12, sem distribuir o protótipo.
O leitor App reconhece motivos dos logs novos sem equiparar volume executado a
posição zerada. SA-REF-01/runtime 33c2fa1 e sua autorização separada preservados.
Sem PLAY, restart real, netting ou Windows físico nesta frente.
HADOUKEN 7291d680/PR82; 17 consumidores compilados sem erros ou avisos.
App: 41 testes de paridade/reconciliação e 67 de SDK/API/docs/catálogo/Safety
aprovados; doctor offline com 16 OK, 2 avisos e nenhuma falha.

### F04.6 — pacote vinculado, S09 v2 e qualificação pendente

HADOUKEN ad880c13/PR83 acrescenta vínculo ao mesmo guardião/adaptador e exige
pacote no S09 v2.00. O App compara grafo de fontes, wrapper, binário e arquivo de
vínculo antes do lançamento. O MQL confere pacote/revisão, ator/estratégia,
sessão, ativo/timeframe e todos os 44 inputs públicos realmente lidos; o recibo
com contexto é gravado e relido. O hash do binário não é input autorreferente.
A serialização numérica preserva o double exato, sem depender de locale ou de
arredondamento decimal. UI, API e Budget usam o mesmo pacote/compilador/Session,
com atores declarados por fluxo, sem conceder mandato por nome.

O wrapper com 44 inputs e 17 consumidores compilaram sem erros ou avisos no core 484b38e4/fonte
45442cd0bcd0e67a.158 testes H e 128 casos App pertinentes passaram. O pacote Manual
real exportado confirmou ack nativo, mas excedeu 180s sem run final; não aprovado.
Recursos foram liberados; diário parcial/ack/fontes preservados. A manutenção
repetida do journal foi corrigida e158 testes offline passaram em 77,446s; essa
alteração ainda requer nova compilação/Tester. Nenhuma evidência anterior foi
promovida para a fonte alterada. Perfil App fica bloqueado enquanto a revisão
nativa não estiver qualificada. Reserva nativa da tarefa DEMO separada até 15hUTC;
continuar o trabalho independente, sem tomar seu runtime 33c2fa1 ou autorização.

Próximo: medir e qualificar o ciclo completo exportação→inputs→decisão→pedido→
posição→parcial/BE→saída→reconciliação; depois políticas comuns/SA-01 e demais
capacidades obrigatórias. O pilar continua em implementação. Safety 27b8599,
referências aceitas e SA-REF-01 permanecem preservadas.

Conferência isolada do material preservado: os44 inputs carregados e o ack do
contexto correspondem ao pacote real. Isso não aprova o ciclo interrompido.
App:254 testes pertinentes passaram em29,72s; doctor16OK/2avisos/0falhas.

### E14 — proteção comum e auditoria nativa em qualificação

LAB-10, corretivo isolado do teste Tk de monitor em 03/11/2026: o pedido de
geometria negativa é conferido separadamente do posicionamento que o gerenciador
real permite. Reproduziu 1 falha no host de um monitor; depois o módulo Séries
passou 29 testes/1 ignorado. Runtime inalterado. Monitor físico à esquerda,
atalho e demais LAB-01…10 não são aprovados por esta simulação.

Corretivo separado de inicialização da GUI, 03/11/2026: o chamador de
`verificar_dependencias_criticas` passa a consumir `(sucesso, faltantes)`,
exibir dependências ausentes e apontar para o instalador oficial sem instalar
ao abrir. Pré-voo do script antecede imports pesados; 23 testes de entrada,
offline e doctor passaram, mais ajuda pelo launcher Linux. Seleção explícita
`--offline --config` abre apenas o banco de QA indicado (cinco testes diretos);
o launcher oficial em Xvfb próprio abriu a GUI com dependências presentes e
criou somente o SQLite sintético, `quick_check` OK. Com `pandas` ausente por
simulação no processo, o mesmo launcher mostrou o diálogo e `./install.sh`,
sem abrir o banco nem iniciar instalador. Recibo público em
`docs/evidencias/GUI_DEPENDENCY_STARTUP_20261103.json`. Percurso funcional
completo da GUI, Windows físico, CI e publicação da branch própria seguem
pendentes.
Doctor offline de desenvolvimento: 16 OK, 2 avisos (pandas-ta opcional e
integração nativa não sondada), 0 falhas.

Corretivo de portabilidade do CI no App, 03/11/2026: o SHA remoto `a74f539`
teve 5 falhas Windows (lease de arquivo lido pelo teste enquanto travado,
duas decodificações UTF-8 implícitas, menu de catálogo 4 px comprimido e
gráfico de comparação 870 px em viewport 558 px). Ajustes de teste e layout
estão em revisão na mesma PR279; checks do SHA sucessor ainda não são aceite.
O teste focal local passou 5/5 antes e depois da mudança; 64/64 testes dos cinco
módulos afetados passaram no host e doctor offline deu 16/2/0. A suíte integral
foi interrompida com sinal 143 após 6%; não há alegação de gate amplo verde.
Só o novo Windows CI verifica essas regressões específicas do runner. Windows físico,
MT5/Wine e qualificação operacional permanecem separados.

S09v2.11/perfil13 compõe59 inputs no mesmo adaptador/executor/journal: SL pontos/
ATR14 fechado, TP pontos/R planejado, trailing pontos/ATR por barra, BE por gatilho,
alvo virtual ATR limitado por R real, saídas por sessão/sinal e orientação.
Prioridade: risco → sessão → tempo → alvo virtual → sinal oposto → parcial/BE →
trailing/BE. Preserva TP e média ponderada/R/volume iniciais; mudanças de preset
valem na próxima sessão. ATR usa HDK_Atr/Wilder14 nas últimas250 barras fechadas.
`planned_r_v1` pré-fill é distinto do `fixed_r` Python pós-fill, ainda pendente.

O recibo histórico agora preserva preço/volume e SL/TP do deal e da ordem em
17 dígitos científicos, vinculando tickets inteiros64, posição e estado final.
R de gestão é média ponderada dos deals menos o DEAL_SL do IN original. O CSV
arredondado e o SL pedido não substituem esse dado. Perfil13 exige histórico
completo em todos os fills e recusa o formato anterior para esse aceite.
Comparações de representação da mesma cotação mantêm o limite8ulp e menos de
meio ponto; R é calculado com os bits do histórico, nunca com o stop movido.
O teste cobre os dois casos que têm o MESMO CSV/pedido: SL normalizado pelo
broker ou preservado sem arredondamento, produzindo R inicial diferente.

Auditoria final reconcilia o diário, publica hash/contexto e cruza decisões,
pedidos imutáveis, efeitos e fills. Ações sem decisão/efeito ou intenções pendentes
não aprovam resultado. Heartbeat mantém exclusão/identidade/líder sem reprojetar
reservas; toda barreira financeira continua lendo o journal completo.

Candidato2.11 fingerprint2e0a4bf209628c86,56 fontes/SHA256
b927af079a64ea02c7429e8a1f80489916e306ece02ff0628cf2d76506f8086a.
166 testes H completos em81,069s,171 fontes inalteradas/checker171. App585 testes
em130,60s/28 módulos, incluindo consumidores de eventos anteriores; doctor offline
16OK/2avisos/0falhas.17 consumidores com compilações válidas0/0 (15 observações
idênticas reaproveitadas e dois consumidores recompilados). Wrapper59 compilado0/0.
Na fonte2.11, seis backtests cada tick conciliados: ATR com7trailing/2BE, alvo
dinâmico com2closes, saída por sessão, saída por sinal, normal e invertido com
2parciais cada. Todos com diário encerrado e recursos liberados; ticks reais
não informados. Replay ATR após o corretivo Appf8cb06f coincidiu com o MESMO
pacote/banco:3posições/6deals/7trailing/2BE, diário3entradas/9ações encerradas e
recursos liberados,153,275s. As falhas anterioresRAM85%/180s foram preservadas.
O launcher compila no perfil SDK próprio antes de inicializar o Wine visual,
com prova de saída do compilador, sem reiniciar o prefixo compartilhado.
216regressões/11módulos passaram em52,91s e doctor16OK/2avisos/0falhas sem probe.
Atalho real2.11 também criou/exportou/reabriu Manualv2/59inputs em6,49s; imagens
da própria janela conferidas. Chamada direta UI/API agora admite e finaliza
seu job no mesmo Budget configurado; runner com controle existente o conserva.
Pacote/artefatos e run_id ficam ligados à tentativa; retomada preserva backtest/
replay, recusa de recursos antecede o MQL e falha no checkpoint é explícita.
167testes/14módulos em145,31s, inclusive famílias anteriores e agentes. A chamada
real do botão Backtest no atalhoef0f429 confirmou pacote/banco originais,
59inputs,3posições/7deals/1parcial/2BE/5trailing, diário3entradas/8ações encerradas,
caixa1,46USD e recursos liberados,175,747s. Replay pelo botão atingiu180s e
liberou recursos; comparação não aprovada. A primeira janela reaberta manteve
o contexto padrão01→02nov/100000 e não teve operações: não exercitada; receita
corrigida repôs12→13out/10000 pelos widgets, sem alterar o recibo anterior.
Revisão posterior ligou o retentor já existente também à admissão tardia do
Budget, protegendo perfil que falhe antes de publicar run:347regressões/22módulos
em212,93s e doctor16OK/2avisos/0falhas sem probe. Evidência anterior na tela é
limpa após falha nova; permanece consultável no banco. Regressão reproduzida e
6casos Tk/7,83s passaram após o corretivo final de apresentação. Fonte MQL não mudou.
CI App28d: Linux passou; Windows7falhas/4522passaram/193não executados. Shim MQL
long do teste corrigido para int64 explícito;29testes/5,09s no Linux, Windows pendente.

Na fonteH989534c3/2.10/ecbff494a15d51b9: managed OHLC1min backtest/replay
coincidiram em53,411s/89,347s. Manualv2 criado/exportado/reaberto no Tk do atalho
foi consumido pelo SDK no MESMO banco/pacote: cada tick/replay coincidiram em
68,091s/170,452s;3posições/7deals/1parcial/BE2/trailing5, caixa1,46USD,
diário3entradas/8ações conciliado e recursos liberados. Ticks reais não informados.
Botões de execução da UI ainda não exercitados; houve override só no processo de
QA para editar/exportar, e recusa visual do perfil bloqueado observada.

Alvo dinâmico2.10 também confirmou dois fechamentos em cada tick e replay,
caixa−0,96USD. O ensaio ATR terminou no MT5 em69,372s, mas o auditor recusou R
calculado com SL do CSV: o SL histórico mantém bits que a formatação8 perde.
A correção ce96 da comparação decimal isolada não bastava. Recibos originais,
falhas e pares anteriores são preservados por fonte; source2.11 resolve a falta
do dado histórico, com qualificação nativa própria ainda necessária.

Perfil continua bloqueado (revisão qualificadaNone). Safety27b8599 detached,
SA-REF-01/runtime33c2fa1 e referências preservados; protótipo não distribuído.
Nenhum PLAY nem autorização DEMO transferida. Página privada canônica seq35:
último delta245arquivos/dois bancos/quatro sessões restaurados da nuvem, todos
os hashes/contagens de TODAS as tabelas conferidos. Ensaios financeiros2.11
posteriores à coleta estão no próximo delta. Credenciais/contas/configurações/logs brutos não integram o
resgate. Fatos por fonte em E14_COMMON_POSITION_20261102.json. Pilar segue em
execução: TP R pós-fill, recuperação/capacidade/pendentes, SA-01, orçamento
ativo/grupo/plano, gradientes, probabilístico e aceites DEMO/netting/Windows físico.

Encerramento por sessão sem interface (`session.pause`/`resume`/`close_out`) e
cache de indicadores/velocidade do visualizador em App57d13ee. Replay pela UI
179,3 s aprovado e 181,6 s interrompido no mesmo orçamento180: não repetível,
revisão segue None. Detalhes em continuidade, "Encerramento por sessão sem interface".
Em03/11 o painel nativo do HADOUKEN `2809938` passou a redesenhar no máximo a cada
250 ms de relógio real no Tester; replay pela UI 3/3 dentro de180 s e perfil2.11
qualificado (fingerprint527e696bdcc9f147). DEMO/netting/Windows físico seguem pendentes.

Painel em 06/11/2026 (App `550b6d5`, HADOUKEN `d4d389ee`, Safety `27b8599`, Wine 11.17/MT5 6296):
`robots compile hdk_hadouken_painel` compilou 0 erros/0 avisos. A bateria `HDK_Conservador`
aprovou o grupo estático com dois avisos (sem contrato `robot.json`; tetos de risco no código).
Com o login DEMO restaurado, o backtest cada tick com ticks reais (23/07–23/10) concluiu com
0 operações: o painel só entra pelos botões (`OnChartEvent` → `TryEnter`) ou Telegram, sem sinal
automático. A bateria estatística (≥200 operações) não se aplica a esse pacote e não o aprova;
qualificação estatística exige o pacote manual roteirizado (como no S09 2.13) ou contrato
`robot.json` de execução manual. Base de QA separada; nada ao vivo.
[Recibo](evidencias/E14_PAINEL_COMPILE_BATTERY_20261106.json). Recuperação, capacidade,
pendentes e risco agregado exigem escopo nos pins; DEMO, netting e Windows físico seguem pendentes.


## DIAG-LEASE-REBOOT — identidade e retomada em 12/11/2026

O helper comum preserva o digest legado e passa a registrar boot e namespace
Linux com a identidade de processos novos. Um boot anterior só prova término
quando o digest confirma a mesma máquina, o UUID/namespace são válidos e o
processo é anterior ao boot atual. Host estrangeiro, namespace divergente no
mesmo boot, identidade parcial, erro de leitura e registro legado sem essa
prova continuam preservados. O protocolo Windows conserva seu escopo existente.

Foram reproduzidas retomadas indevidas com identidade ausente/incompleta,
estado desconhecido e histórico de job corrompido. A fila existente agora
revalida a identidade do solicitante, estado, tempo e histórico antes do CAS,
na mesma transação. Consulta sem claim continua disponível. A recuperação do
produtor e o lease de Recursos usam o mesmo helper. Nenhum scheduler foi criado.

Validação local em Python 3.11.15, um processo e BLAS/OMP em um thread. Lotes
focados reuniram 43 casos distintos aprovados, com sobreposição entre lotes.
Os três casos finais de posse ativa, publicação interrompida e histórico de
falha passaram em 5,76 s. O launcher oficial criou uma cópia SQLite própria,
gravou evidência de boot e liberou o lease. Doctor offline teve 16 OK, dois
avisos e zero falhas. Recibos locais estão em
`state/qa-tmp/diagnostico-20261112/lease-*.xml` e `lease-launcher/proof.json`
da composição. VM alheia preservada; RAM disponível observada próxima de
6 GiB, sem ensaio de carga, alteração de serviços ou dados do proprietário.

Aceites restantes incluem CI do SHA publicado, Windows físico e reinício
físico em janela autorizada. Os metadados de boot das regressões são
controlados. A trava real inspecionada já estava liberada, sem reparo manual.
As evidências desta correção não diagnosticam a causa dos reinícios do host.


## DIAG-RETENCAO — cópias com proveniência, 12/11/2026

O expurgo global de `*.db` apagou um arquivo desconhecido no ensaio anterior
à correção. O produtor existente agora grava recibos privados `mt5x-backup/v1`
ao lado das cópias, com ID estável, identidade física da origem/artefato, bytes
e SHA-256. O nome novo inclui UUID e prefixo limitado para conservar identidade
entre solicitações. Legado sem recibo, cópia de outra base, link, conteúdo
alterado e schema ilegível/desconhecido são preservados. A leitura de cópia
recente usa a proveniência registrada. O hash integral é reconferido no expurgo.

`backup_keep` conta cópias reconhecidas da base atual. Intenções de retenção
são sincronizadas no recibo antes de cada exclusão. Resultado incerto bloqueia
novo expurgo. `resources backup-status --operation-id ID` consulta/reconcilia
presença e identidade, sem repetir exclusões. Ausência é registrada como
`absent`. Conteúdo conhecido presente recebe `not_applied`. Conteúdo alterado
continua pendente. Os recibos persistem após expirar o arquivo SQLite, mantendo
o resultado consultável. Recibos são privados, limitados a 256 KiB cada.
A GUI mostra arquivos preservados e solicita Conferir retenção pelo worker.

Validação final local teve 22 regressões novas aprovadas em 6,49 s. Um lote
anterior de 27 casos, sobreposto, passou em 7,03 s com identidade/restauração.
Dois casos existentes de cópia/CLI foram reexecutados separadamente. O lote
integrado inicial foi interrompido por orçamento após 31 aprovados em 101,74 s,
com recibo e resultados parciais preservados. O maior processo observado nesse
lote teve cerca de 155 MiB RSS, com RAM disponível acima de 6 GiB e 48 °C na
medição. A estimativa de duração desse lote foi excedida e o restante foi
dividido. Doctor offline teve 16 OK, dois avisos e zero falhas.

Launcher oficial em quatro chamadas próprias confirmou retenção, arquivo
desconhecido com valor 7 preservado, recibo conservado e consulta do ID expirado.
Outro ensaio CLI com falha controlada após excluir retornou código 1/estado
incerto e a consulta reconciliou ausência. Recibos locais em
`state/qa-tmp/diagnostico-20261112/retention-*`. Os bancos dos ensaios são
descartáveis. QA gráfico do artefato final aguarda capacidade do host, ocupado
pela VM alheia. CI do SHA publicado, Windows físico e perda de energia possuem
aceites próprios. A causa dos reinícios do host continua sem diagnóstico.


## DIAG-RETENCAO — fronteiras ampliadas em 12/11/2026

A primeira revisão deixou passar a perda de um recibo pendente. As duas
regressões seguintes reproduziram exclusão de outra cópia quando o recibo
ficou ausente ou corrompido. O produtor agora conserva todos os possíveis
alvos diante de recibo desconhecido/incompleto e de marcador de cópia sem
recibo. Recibos válidos de outras bases conservam seu isolamento. Restauração
pendente também impede expurgo. A consulta informa os recibos indisponíveis
na CLI e na GUI, com cópia nova e resultado da retenção em estados próprios.

Outra regressão reproduziu troca da identidade da origem após o snapshot com
sucesso indevido. A identidade é fixada antes do lease e reconferida depois
do snapshot/hash, incluindo a identidade do artefato. A falha conserva o ID
da solicitação e evita auditar uma base que substituiu a origem escolhida.

Quatro ensaios próprios reproduziram a limpeza genérica apagando cópia, base
ativa, arquivo e controle quando as pastas se sobrepunham. O leitor de
candidatos agora protege os diretórios de dados/controle, arquivos SQLite,
recibos e arquivos auxiliares da base ativa. Referências positivas dos recibos
de restauração conservam origem e cópia de segurança após mudar backup_dir.
O teste de mudança de pasta demonstrou preservação dessas referências e
remoção de um CSV próprio elegível. A guarda de referências continua no
serviço existente, sem catálogo ou mecanismo de limpeza paralelo.

Validação final com sete fontes registradas e hashes idênticos antes/depois
teve 44 aprovados em 9,75 s, incluindo 35 casos novos e nove de restauração/
identidade. Guardas existentes tiveram 28 aprovados e um caso gráfico sem
DISPLAY em 7,36 s. Dois casos de limpeza/CLI passaram em 2,52 s. Doctor
offline teve 16 OK, dois avisos e zero falhas. Resultados intermediários foram
repetidos após a estabilização das fontes. Nenhum gate foi afrouxado.

Quatro chamadas do launcher oficial com dados próprios produziram saídas
0/1/1/1. Após perder um recibo pendente, o ciclo conservou as cópias anteriores
e a consulta confirmou a pendência sem solicitar exclusão. Evidências em
`retention-unknown-launcher/proof.json`, `retention-frozen-final.xml`,
`retention-existing-frozen.xml` e `retention-final-frozen-sources.json`.
O artefato 2066 preparado anteriormente foi marcado como superado antes de
qualquer ativação. Publicação e composição desta revisão exigem nova
conferência de SHA, CI e QA gráfico do artefato exato.


## DIAG-RETENCAO — leitura completa do controle em 12/11/2026
## Prévia candidata conferida em 12/11/2026

PR308 `561152b` contém o runtime das correções de relógio/restauração, lease e
retenção. Os 365 hashes do artefato de 6.378.666 B foram conferidos. O launcher
do próprio artefato abriu no compositor XWayland com configuração e duas bases
SQLite próprias. Recuperação 7→99, recusa de relógio incompatível, cópia e
consulta de retenção pelo worker passaram. Foram 25 pulsos, intervalo máximo
0,571 s, pico 275,2 MiB, mínimo disponível 7,90 GiB e máximo 59 °C.

Observação contínua adicional, limitada a 180 s, teve 4.168 pulsos, seis
atualizações, três alternâncias de tema e zero erros de callback. Pico
272,6 MiB, mínimo 7,73 GiB e máximo 68 °C. Quatro hashes de preferências e
favoritos do proprietário permaneceram iguais em ambos os ensaios. Os
controladores solicitaram as ações na janela visível. Entrada física,
acessibilidade, login, maior duração, hardware nativo e energia seguem próprios.
A ponta pública da retenção `97da399` reposiciona somente recibos documentais
para liberar CI após a atualização da dependência, com merge-tree limpo. O
runtime conserva o SHA de origem `fdbe0d9` usado na composição e no artefato.
O link estável continua em `650656f` até a conferência dos gates pertinentes.



Reprodução em árvores SQLite próprias mostrou que a enumeração de arquivos podia
ocultar uma falha de leitura e esquecer uma intenção pendente. Recursos agora
materializa a leitura e propaga a falha antes de qualquer expurgo. A cópia já
conferida permanece disponível, com retenção incerta e consulta explícita.

No Linux, 45 regressões de cópia/restauração passaram em 10,15 s e 29 de
proteção, sessões e leitura parcial passaram em 13,31 s. O caso Tk antes
adiado também executou no compositor real. Sete hashes de fontes foram
conferidos antes e depois. Doctor offline teve 16 OK, 2 avisos e zero falhas.
Um processo, BLAS/OMP com um thread, sem suíte completa local. Falhas originais
foram preservadas. CI deste incremento e GUI do artefato composto seguem
pendentes. Entrada física e interrupção de energia têm aceites próprios.


## DIAG-RESTORE — contrato de relógio após a troca em 12/11/2026

## Disponibilização conferida da prévia2b

O atalho e o menu agora resolvem a composição `2b3b274`, com365 arquivos
conferidos. Linux completo, PostgreSQL, lint e os dois instaladores passaram
no SHA publicado. Windows permanece em curso. O procedimento de ativação
a674860c2d9a4d6398587a43e80513a4 registrou intenção e resultado duráveis e
revalidou destino/atalhos/estado compartilhado antes da troca atômica. O pico
do processo de ativação foi23,3MiB. A conferência pelo launcher estável teve
saída0, três cópias próprias consultadas, valor99 preservado, pico134,6MiB,
mínimo8,21GiB disponíveis e duração4,09s. Retornos650/57 estão preservados.

A primeira preparação ligava uma lista legada de símbolos do checkout. A
comparação com a prévia efetiva mostrou que esse arquivo estava ausente.
O vínculo novo foi retirado antes da ativação e o arquivo legado foi preservado.
O método de produção `load_symbols` tem o mesmo conteúdo nas duas versões;
executado com objeto controlado e ausência real do arquivo, devolveu os mesmos
cinco símbolos e configuração de tempos. Essa validação foi controlada. A GUI
XWayland2b foi exercitada antes da reconciliação desse vínculo, no mesmo código.
A comprovação de hash/existência de preferências cobre os ensaios finais
isolados; o estado anterior aos primeiros ensaios permanece sem comprovação.

A admissão inicial de carga pesada foi aplicada à troca de metadados e adiou
a tentativa. A operação final foi dimensionada como leve, com128MiB previstos,
32MiB de leitura,256KiB de gravação e reserva mínima de4GiB. A GUI, builds e
suítes locais ficaram adiados durante a pressão de I/O. Foi observado copiador
de outra tarefa,13MiB lidos e13MiB gravados em3s, preservado em execução.
Kernel sem avisos nos30min consultados e Btrfs com6.741 corrupções acumuladas,
sem mudança dos contadores. Essas observações mantêm a causa dos reinícios
indeterminada. Recibos completos em state/qa-tmp/diagnostico-20261112/.


## DIAG-CI-MACRO — orçamento coerente do cenário em 12/11/2026

Windows2a/131574907486 reprovou o cenário macro por RSS do processo acima de
1024MiB. Windows7df/131581528852 passou nesse cenário e reprovou somente na
verificação Node de10s. A atribuição anterior a7df foi corrigida após ler o log.
A fixture já mede RSS e declara um orçamento na coleta; a análise passava a
receber o valor padrão. O incremento propaga o orçamento existente à análise.
O serviço de produção mantém seu contrato de memória e o cenário conserva o
mesmo teto entre etapas.

Regressão com sampler controlado em1536MiB reproduziu MemoryError na primeira
análise, em3,12s. Após a correção, o cenário concluiu e recusou2048MiB, acima
do teto já declarado de1792MiB. Cinco testes de fases, relatório e limites
passaram em8,40s no Linux. Dados próprios de95 barras, um processo e um thread.
Os valores do sampler representam simulação, com memória física limitada ao
processo de teste normal. Regressão gráfica Windows e CI da ponta seguem em
validação. Integração requerida nas PR309/308; artefato2b conserva o mesmo
runtime. Logs e falhas anteriores permanecem como evidência.


Duas falhas reproduzidas mostraram que a validação de relógio da sessão anterior
continuava em cache após restaurar uma base UTC ou com outro fuso. A restauração
agora invalida essa validação junto ao cache de tabelas, inclusive se o efeito
terminar incerto. A próxima gravação passa pelo validador canônico existente.

Seis casos cobrem relógio e fuso divergentes, compatibilidade e resultado
interrompido após a cópia. O lote integrado de restauração e tempo teve 39
aprovados em 14,20 s no Linux, com dados próprios, um processo e um thread.
A reprodução anterior teve duas falhas e um caso compatível aprovado. CI deste
SHA e QA do artefato composto permanecem em validação.


## DIAG-LEASE — leitura do teste sob bloqueio em 12/11/2026

A tentativa Windows1 foi cancelada prematuramente por esta tarefa após mais
de duas horas. O log arquivado mostrou avanço até98% e uma falha anterior no
caso de reconciliação do lease. A tentativa2 no mesmo SHA foi solicitada antes
da leitura dessa falha. O teste abria outro descritor para ler o byte que
mantinha bloqueado. O contrato do Windows recusa esse acesso pelo segundo
descritor no mesmo processo. [Fonte primária](https://learn.microsoft.com/en-us/windows/win32/fileio/locking-and-unlocking-byte-ranges-in-files).

Uma reprodução local com leitura externa recusada teve1 falha/1 aprovado.
O teste passou a observar o descritor que adquiriu o lease e conserva as
assertivas de estado ativo/liberado. Também prova a recusa do leitor externo.
O bloqueio real e a produção conservam seu fluxo.66 casos locais passaram
em39,14s, um processo e BLAS/OMP com um thread. O novo Windows CI ainda
precisa confirmar a portabilidade. Os logs anteriores permanecem preservados.


### IND-AGGR-01 · integração de 14/11/2026

Em validação na branch `codex/ind-aggr-integracao`, HADOUKEN PR86.
A versão 1.21 atualiza AS_SERIES de rates_total−prev_calculated até zero,
refaz revisões e preserva a diferença entre ausência e zero observado.
CI da implementação 461a067: 174 testes e 171 fontes aprovados; pin438e49e
inclui somente o recibo adicional. Safety27b8599 preservado.
MetaEditor, CopyBuffer e prévia dependem da admissão de recursos; Windows
físico aguarda host qualificado. Não há aceite operacional implícito.


### E14-METRIC-01 · integração de 14/11/2026

Em validação: HADOUKEN PR87 e App `codex/e14-metric-integracao`. Snapshot válido
é publicado somente após conciliação completa; falha preserva os últimos totais.
Disponibilidade, idade, recorte e motivo chegam ao painel e ao leitor de marcas.
A implementação68bb6b1 passou181 testes/171 fontes em CI Linux; pin231343f inclui
o follow-up de sentinelas, com CI próprio aprovado. MetaEditor/GUI/prévia seguem
admissão do host. Safety27b8599 preservado; nenhum aceite operacional implícito.


### E14-SCOPE-01 · integração de 14/11/2026

Em validação: HADOUKEN PR88/4982259 e App `codex/e14-scope-integracao`.
CI do pin final aprovou184 testes/171 fontes. Conta/servidor/moeda qualificam
histórico; âncoras e variação patrimonial são explícitas; consultas desconhecidas
não certificam zeragem, e efeitos revalidam o alcance no executor existente.
Estado financeiro persistido não foi migrado ou apagado. Safety27b8599 e
SA-REF-01 preservados. MetaEditor/GUI/prévia aguardam admissão; Windows físico
aguarda host qualificado. A qualificação da execução durável é o próximo P0.


### E14-EXEC-01 · integração de 14/11/2026

Em validação: HADOUKEN PR89/95af71a e App `codex/e14-exec-integracao`.
185 testes/checker171 passaram, incluindo recuperação, parciais e incerteza.
A nova barreira consulta o journal existente antes de reentrar na barra da saída;
o caminho sem vínculo fica restrito a pesquisa Tester DEMO. S09 2.14/perfil16
possui fingerprint/pin próprios e mantém aceite operacional falso. Fonte exata
passou gate leve local; pytest/doctor completos, GUI e replay nativo continuam
sujeitos à admissão de recursos. CCI final passou seis checks App. Safety27b8599
e referências históricas preservados. Windows físico aguarda host qualificado.
Avançar SA-01-CONTRATO enquanto os aceites próprios continuam em validação.


### SA-01-CONTRATO · integração de 14/11/2026

Em validação: HADOUKEN PR90/42793107 e App `codex/sa01-triplo-integracao`.
192 testes framework passaram. Pacote Default/Manual com seed explícita, binding


### Parecer consolidado para retomada — 14/11/2026

Relatório local completo: state/qa-tmp/corretivos-20261113/PARECER_CONTINUIDADE_20261114.md
na raiz MT5X. Checkpoints e fontes estão identificados no próprio parecer.
Nova validação local:101 testes focados (inclui15 do WIP pacotes),195 do framework,
checker174,27 CCI/SA-REF e doctor16OK/2avisos. Não certifica MT5/MetaEditor, prévia
final ou Windows físico. Fonte publicada App18fd5a76/PR320, H566c8e32/PR91,
Safety27b8599; runtime habitual continua2b. CI319/320 tem cinco jobs aprovados e
Windows em curso no corte20:18UTC. WIP de pacotes segue sem commit/PR e exige
CLI/PostgreSQL/abertura legada/exportação integral e recuperação antes de concluir.
completo e conferência pelo kernel original/journal/fills existentes; não há
backtest Python substituto. CI App, QA nativa/GUI/doctor e prévia coerente ainda
pendentes. O host recusou suíte local por reserva de RAM. SA-REF-01 e produtor
antigo preservados; sem aceite operacional ou equivalência externa. Avançar
SA-01-PLOT após conferir a integração; Windows físico aguarda host futuro.


### SA-01-CONTRATO · correção da fixture gráfica

O CI43610229517 de45186fd1 aprovou cinco checks, incluindo Linux e PostgreSQL.
Windows concluiu4953 testes/205 skips com uma falha na fixture nova de layout:
a última entrada da lista era orçamento em outro contêiner, gerenciado por pack,
e não o checkbox do formulário. A conferência agora exige o mesmo contêiner e
compara o botão Salvar com TODOS os campos da estratégia em grid. O gate e o
formulário permanecem íntegros. A nova revisão exige CI por SHA próprio; não
qualifica Windows físico, MT5, GUI local ou replay nativo. Admissão local repetida
recusou pytest por reserva medida de RAM, sem iniciar a suíte.


### SA-01-PLOT · integração de 14/11/2026

Em validação: HADOUKEN PR91/566c8e32 e App `codex/sa01-plot-integracao`.
195 testes e174 arquivos MQL5 passaram. Renderer usa os pontos confirmados do
Expert e alterna pelo painel, limitado a768 objetos próprios. App versiona
perfil14 inputs sem migrar o anterior, confere trace e compara pares de recibos
DEMO ativos/conciliados. App CI, GUI/doctor, compilação/replay nativos e prévia
coerente permanecem pendentes; host recusou pytest por RAM. Windows físico
aguarda host futuro. Prosseguir recortes Linux independentes de pacotes/reunião,
Drive sintético, M1 e UI conforme contratos e bloqueios comprovados.

### T19.53 · primeiro replay conjunto no Laboratório (24/11/2026)

O modelo Python de hedging em M1 executa sinais do catálogo Donchian e S09 no mesmo
snapshot de ticks. O ensaio em `scripts/demo_ultra.py` produz a definição congelada,
o snapshot e uma base sintética separada. `tests/test_ultra_portfolio.py` verifica o
livro, custos, veto por margem, limite local, transição de proteção e a retomada por
recibo em processos separados. A política perdeu US$ 29,40 frente à referência neste
ensaio. Qualificação econômica, executor nativo multi-estratégia e conta netting estão
pendentes. A demonstração usa margem e liquidez declaradas pelo cenário.

### T19.54 · avaliação de pesquisa do Ultra — 24/11/2026

O protocolo congela objetivo, candidatos, teto de tentativas, três janelas, limites de
seleção e custo da revisão. A avaliação mantém históricos por alternativa e testa as
políticas fixa, semanal e de 14 dias. Cada decisão de revisão lê sessões já encerradas.
Há controles em caixa, estratégia individual escolhida no treino e carteira estática.
O pacote de reprodução referencia a fonte, a revisão do motor, o livro e a conta.

### T19.52 · hipóteses exploratórias no livro conjunto

O módulo `pattern_definition` aceita a definição M1 direcional do Laboratório, sua população de símbolos, requisitos de dados e regra de invalidação. O evento conserva a identidade da hipótese, referência, predicados e disponibilidade da observação. A mesma oportunidade pode ser reexecutada com a regra desligada. Em QA, uma hipótese nova vetou as entradas do candidato e o controle encerrou ciclos no mesmo snapshot. A comprovação em mercado exige cobertura observada.

### T19.53 · conferência do livro e da margem

A carteira reserva também o custo das intenções pendentes e reavalia a margem antes de preencher.
A CLI e o SDK localizam o primeiro campo divergente do livro normalizado do Strategy Tester
e verificam o hash do journal fornecido. O teste com alteração de um fill no tick 198
exercita o comparador. O Expert concorrente vinculado e a execução no Tester seguem pendentes.

### T20.22 · trilhas sincronizadas de ciclos

O relatório da carteira desenha uma linha por dono para pendência e posição. O seletor de estratégia e as setas percorrem a mesma cotação nos gráficos e no livro. Vetos de margem e de sequência mostram os valores observados. A demonstração no navegador conserva as capturas estreita e larga.

### T19.54 · controle da transição de gestão

A comparação reexecuta a mesma carteira e as mesmas condições de entrada preservando o stop original. Cada transição de breakeven aponta o ciclo correspondente pelo dono e instante elegível, os resultados encerrados dos dois braços e o atraso desde o sinal. Um ciclo aberto ou sem par mantém o desfecho desconhecido.

### T19.53 · livro concorrente em MQL5

O Laboratório exporta um Expert para o Strategy Tester, um importador de ticks para símbolo personalizado e uma sonda de histórico do terminal. Donchian e S09 calculam os sinais em barras bid M1 fechadas e passam pelo mesmo livro de ordens modeladas em MQL5. O confronto verifica a prioridade dos donos, reservas, fills parciais, proteção, custos e patrimônio a cada evento e cotação. O ensaio com ticks sintéticos está descrito no [repasse Ultra](repasse/ULTRA_PRESET_20261124.md#livro-concorrente-em-mql5). Tickets de negociação, recuperação nativa após reinício e qualificação econômica seguem abertos.

### T19.53 · percurso nativo pelo launcher

A referência do SDK e a suíte de contrato cobrem descoberta, exportação do Expert, execução e conferência pela API Python. A regressão de rotação do journal verifica a preservação byte a byte com fim de linha LF e CRLF.

`robots ultra-test` qualifica o pacote, compila os fontes no MetaEditor, verifica a importação e confere o journal com o Python. No modo Strategy Tester, o terminal precisa observar uma conta DEMO conectada antes do ensaio. Cada tentativa cria um recibo e guarda hashes dos binários e o trecho novo dos journals. O terminal de outro trabalho e seus arquivos preexistentes são preservados.

### T20.20 · retomada nativa após fill parcial

Dois processos MT5 no Linux gravaram e restauraram o livro modelado no primeiro fill parcial de A. O comparador confronta cursor, dono, quantidade executada e pendente com a campanha congelada. Os 80 eventos e o patrimônio de USD 934,40 coincidiram com a referência nas 372 cotações. O caminho pelo launcher e os critérios para repetir a partir de um recibo estão no [repasse Ultra](repasse/ULTRA_PRESET_20261124.md#reinício-do-terminal-após-um-fill-parcial).

### T19.53 · preparação verificável do contrato do Tester

O segundo símbolo personalizado conserva os ticks do pacote e acrescenta histórico M1 sintético antes do início do teste. O terminal confere as unidades econômicas e as barras de preparação antes de abrir o agente. Os recibos dos dois perfis de QA e os comandos do launcher estão no [repasse Ultra](repasse/ULTRA_PRESET_20261124.md#preparação-do-símbolo-para-o-strategy-tester).

### T19.53 · Execução de ordens no Strategy Tester

O Expert de pesquisa solicita pendentes com proteção no símbolo personalizado, observa as respostas e grava negócios e estado da conta em cada tick. O launcher compara o livro, o journal do agente e a tabela de negócios do relatório. A interface abre a trilha por ciclo pelo mesmo comparador da CLI. O aceite físico depende da execução no agente de uma conta DEMO e dos recibos específicos de cada cenário.

O ensaio de paridade por fatias executou ordens físicas FOK nos controles inteiro e fracionário em hedging, com 372 ticks por controle. A conferência do primeiro preenchimento no tick 199 inclui o ticket, a proteção e a comissão. O checkpoint reabre o estado dentro da mesma passagem do Tester e a troca mantém a proteção e a regra de origem dos ciclos abertos. A liquidação do Tester após o último tick tem conferência própria. [Repasse e comandos](repasse/ULTRA_PRESET_20261124.md#fatias-físicas-checkpoint-e-troca-de-preset-no-tester)

### T19.54 · Métricas da reserva temporal por alternativa

O estudo calcula patrimônio marcado desde o início da reserva, drawdown, fator de lucro dos ciclos encerrados, custos, exposição e margem máxima para cada cadência e tentativa. A seleção final por política e o intervalo por blocos da média líquida por sessão integram o recibo. A identidade do avaliador muda em novos registros e os recibos concluídos preservam seus resultados.

### T19.54 · Consulta por ciclo na interface e por tick na CLI

O relatório permite escolher o ciclo por dono, abre a regra congelada e o orçamento do instante. A CLI consulta um tick usando o índice persistido. O lote segue para o próximo ativo depois de identificar falta de dados ou ausência de candidato. A integração exercita uma terceira intenção vetada por margem no tick em que B atingiu o limite local e A recebeu a reserva.

### T19.54 · Experimento de entrada direta e gradiente sob risco idêntico

A alternativa linear compartilha capital e capacidade por tick, reserva todos os passos no preço inicial e conserva os níveis de proteção do ciclo. O controle direto precisa reproduzir o livro original por evento. O recibo também registra a primeira perda da referência observada na posição e a confirmação de um novo ciclo após descaracterização.

### T19.53 · Quantidade de donos no Expert de pesquisa

O exportador do Expert de ordens instancia o indicador e a política de cada dono Donchian/S09. Os identificadores de ordem, as reservas e as proteções incluem o índice de precedência. Há controles para um, dois e três donos e um período sem sinais. A retomada de referência mantém o contrato original para dois donos.

### T19.53 · Inventário operacional e fita MetaQuotes-Demo

O Laboratório congela a seleção técnica da carteira EURUSD M1 com
`ultra-market-preset-freeze`. A CLI e a interface abrem o mesmo JSON para
gerar um único Expert. O pacote e o journal vinculam preset, valores
efetivos por módulo, fita e binário. O recorte exclui promoção econômica.

O catálogo deriva do registro Python, dos contratos nativos e da via declarativa. A UI, a CLI e o
exportador consultam as permissões do mesmo módulo. O teste de inventário acusa chaves novas
sem representação. A geração concorrente continua limitada ao recorte explicitado no catálogo.
A CLI congela os ticks originais em blocos com SHA-256 e exporta um Expert passivo que compara
o fluxo efetivamente recebido pelo Tester com a fita do broker. O protocolo econômico foi
congelado em [Ultra EURUSD](repasse/ULTRA_EURUSD_PROTOCOLO_20261125.md).

Foi integrado o modo `portfolio` do Tester no EURUSD M1 da MetaQuotes-Demo. As 11
referências do Laboratório, o Super ATR Triplo e uma hipótese direcional M1 selecionada
podem compartilhar conta hedging, orçamento e journal no mesmo Expert. As estratégias
mantêm as regras nativas de gestão de suas referências. A primeira execução com as 11
referências conciliou 260.178 cotações, duas posições simultâneas e dez negócios. O
[repasse da carteira](repasse/ULTRA_CARTEIRA_EURUSD_20261125.md) registra os controles e
o alcance da paridade.

### T19.53 · Pesquisa nativa e política portátil (26/11/2026)

O Laboratório compara alternativas dos módulos de mercado no histórico
de treino do Tester e congela a seleção para fitas posteriores. Cada
execução comprova a combinação de política, fita, especificações e EX5.
O Expert reconstrói os limites realizados de cada módulo pelos negócios
do MT5, sob os limites globais da carteira. O controle de revisão retém
a gestão de origem nas posições abertas e só adota a versão seguinte
para novas entradas daquele módulo após conciliar o livro.

O [guia da carteira](ultra-preset-mercado.md) descreve o fluxo da CLI e da
interface, os parâmetros e os recibos. O ensaio econômico depende de
sessões e custos vigentes no período a pesquisar. A semana já examinada
permanece como regressão técnica.

### T19.53 · Conciliação do Pullback e ablação da reversão

O diagnóstico reproduziu os 24 vetos na fita de 16/11 e isolou o resíduo de volume da proteção 10. O protocolo EURUSD congela a hipótese de reversão, sua invalidação, o caixa e os cinco braços para medir a contribuição conjunta no Tester. A entrega posterior de uma revisão técnica usa o recibo do Expert em execução. [Operação e reprodução](repasse/ULTRA_EURUSD_CONCILIACAO.md)

A campanha histórica de T19.53 motivou a retomada de relatório da mesma tentativa depois do prazo do observador. O botão de pesquisa e a CLI reutilizam o recibo, a fita, o EX5 e o journal do agente. O roteiro de EURUSD registra o comando, a ablação dos 13 módulos e as amostras de treino e validação. [Roteiro e resultados](repasse/ULTRA_EURUSD_CONCILIACAO.md)

### T19.53 · Segunda família no plano pareado

O plano do Laboratório aceita falha de rompimento vendida com máxima de referência do prefixo fechado, janela explícita e invalidação selecionável. A conciliação da família compara todas as barras elegíveis em EURUSD M1. O plano de pesquisa e o aceite econômico têm estados independentes. [Plano e reprodução](repasse/ULTRA_EURUSD_CONCILIACAO.md#pesquisa-pareada)
