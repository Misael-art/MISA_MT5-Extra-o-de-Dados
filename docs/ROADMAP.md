# Roadmap: construtor de bases MT5 completo (Windows + Linux)

## Prioridade vigente de correções — 13/11/2026

Por determinação do proprietário, **investigação, correção e validação dos
achados de cálculo e confiabilidade têm prioridade P0**. A sequência desta
frente começa pelas correções abaixo, antes da otimização de presets, da
ampliação do Expert e das novas interfaces. Cada aceite depende da evidência
do caminho afetado. As frentes independentes de proteção de dados e diagnóstico
do host conservam sua continuidade.

| Ordem | ID / responsável | Ação prioritária |
|---|---|---|
| P0 · 1 | E14-CALC-01 / HADOUKEN-E14 e Analytics | Reproduzir e corrigir atribuição de comissões, fills, parciais e contagem de ciclos, reconciliando resultado líquido e métricas derivadas. |
| P0 · 2 | IND-CCI-01 / Dados e indicadores App | Corrigir o desvio absoluto médio do CCI, com regressão, revisão dos consumidores e identificação dos resultados afetados. Ensaio no método atual produziu66,6667 contra123,8095 na referência de14 barras. |
| P0 · 3 | IND-AGGR-01 / indicadores HADOUKEN | Corrigir a seleção incremental de índices do AggrVolBalance com arrays AS_SERIES, qualificando barra corrente, nova barra e revisão de histórico. |
| P0 · 4 | E14-METRIC-01 / painel HADOUKEN e Analytics | Corrigir o caminho que zera estatísticas antes de consultar o histórico e qualificar indisponibilidade, frescor e cobertura. |
| P0 · 5 | E14-SCOPE-01 / Safety, painel e Analytics | Qualificar escopos de conta/Magic/símbolo nas métricas, travas e zeragem, corrigindo ambiguidades reproduzidas. |
| P0 · 6 | E14-EXEC-01 / Expert-HADOUKEN e Safety | Qualificar intenção durável, resultado incerto, parcial, reinício e reversão no perfil escolhido, corrigindo lacunas reproduzidas. |
| P1 · 7 | SA-01-CONTRATO / Expert, Dados e integração | Fechar o contrato da variante Triplo, a matemática, a reentrada e a compatibilidade SL/TP. |
| P1 · 8 | SA-01-PLOT / Expert e painel | Vincular as três curvas e o plot opcional aos parâmetros, seed e decisões efetivos. |

A análise de seis vídeos complementares acrescentou IND-CCI-01 e IND-AGGR-01.
Reprodução, alcance, aceites e propostas de CCI, fluxo, setup sequencial,
gradiente, Renko e zonas de volume ficam em
[Analytics de operações](propostas/ANALYTICS_OPERACOES.md#vídeos-complementares).
Os dois novos itens são corretivos. As novas estratégias e representações
continuam propostas sujeitas aos contratos e gates existentes.

A [auditoria do relatório de 28 vídeos](propostas/ANALYTICS_OPERACOES.md#triagem-de-canais-e-auditoria-do-relatório)
reconcilia as propostas com os componentes vigentes e preserva os IDs desta
fila. Ela registra erros nos exemplos externos de lote, parcial e validação,
o bloqueio atual de netting/exchange por posse sem qualificação e os aceites
propostos para pesquisa, painel e operação. As evoluções dependentes seguem
a ordem corretiva acima.

O [mapa de atuação e cruzamentos](propostas/ANALYTICS_OPERACOES.md#encaminhamento-para-atuação-e-cruzamentos)
vincula todos os temas às fichas existentes, com responsáveis por área,
próxima investigação e critérios de aceite. Inclui os cruzamentos de gestão,
custos, dados, regimes, sinal, execução e interface necessários às comparações.

Estado, owner atuante, branch/PR e último SHA ficam na
[fila única de continuidade](../CONTINUAR_AQUI.md). Reprodução, arquivos,
dependências e critérios de aceite ficam no
[backlog existente](propostas/LAB_SUPER_ATR_PENDENCIAS_20261024.md#correções-prioritárias).
Os achados estão em análise e aguardam correção/qualificação. O exemplo de
comissão foi reproduzido aritmeticamente, com aceite nativo pendente.
Configurador guiado e dashboard consolidado mantêm prioridade **Alta**, depois
das correções aplicáveis e das operações funcionais do Expert.

## Laboratório e presets multimercado — 06/12/2026

A mesma cadeia de pesquisa, geração e verificação de presets atende futuros,
forex, ações e índices, cripto e novos instrumentos. O EURUSD é um caso de
regressão. Cada política lê metadados do instrumento, da fonte e da conta.
Sessão e fuso, tick e ponto, moedas, tamanho do contrato, tipo de cotação,
custos, calendário, vencimento e rolagem vêm do contexto efetivo. A pesquisa
indica cobertura ausente e a execução exige as capacidades que a regra usa.
As fichas abaixo aproveitam o dossiê, o contrato 2 e os executores existentes.
A prioridade P0 continua valendo para código ou resultados em comum.

| ID | Entrega | Aceite |
|---|---|---|
| LAB-MULTI-01 | Custo e qualidade da cotação. Mostrar spread/stop e spread/ATR, com distribuição por sessão, cobertura e fonte. Levar a decisão de custo de entrada às rotas nativas compatíveis. | Política por instrumento e estratégia, com spread bid/ask no instante da decisão nativa e stop efetivamente enviado. Comparar cotação observada e aproximação de barra. Tratar ticks e relógios ausentes, custos extras, mercado 24h e sessões que atravessam meia-noite. |
| LAB-MULTI-02 | Regime e padrões causais. Reusar eficiência, Bollinger/Keltner, Donchian e atividade relativa para reconhecer compressão/expansão, rompimento falho e continuação no reteste. Persistir padrão e instante observável. | Aquecimento, barras fechadas, confirmação causal entre tempos gráficos e suporte explícito a volume de ticks ou de negócios. Amostra e efeito por regime nas fases de procura e validação. |
| LAB-MULTI-03 | Concorrência por exposição. Medir sinais da mesma família e direção, coincidência nas piores sessões e impacto sobre risco, margem e ordens recusadas. Oferecer precedência declarada no Ultra. | Ordenar rotas de forma estável, conferir limites globais, testar simultaneidade e preservar a gestão de posições abertas. Comparação pareada da política de admissão com a referência. |
| LAB-MULTI-04 | Trajetória e saídas. Complementar duração, MAE/MFE, tempo até extremos e cruzamentos com retenção e devolução do avanço. Estudar breakeven, devolução, tempo e fim de sessão. | Comparar por Expert, timeframe e motivo da saída. Registrar fonte, unidade, amostra e resolução temporal. Uma regra usa só a trajetória disponível no tick da decisão e tem precedência explícita com SL/TP, parciais e guardas. |
| LAB-MULTI-05 | Preset individual. Mostrar método configurável, parâmetro nativo e evidência de aplicação no Tester. Comparar métodos com execuções já gravadas. | Pacotes antigos reabrem. Cada método declara capacidades e explica a falta de evidência. Paridade de inputs, ordens e eventos de risco com a extensão desligada. |
| LAB-MULTI-06 | Ultrapreset. Ligar contextos qualificados ao Expert da carteira, incluindo custo, regime, prioridade, calendário e proteção. Ampliar a cobertura de moedas, fontes, modos de conta e instrumentos. | Validar a tríade Expert × símbolo × timeframe com fonte, modo de conta e custos efetivos. Comparar configuração desligada e ligada no mesmo executor. Usuário consegue inspecionar a causa dos vetos e a evidência de cada rota. |
| LAB-MULTI-07 | Ultrapreset experimental. Medir contribuição marginal com e sem cada rota extra, sensibilidade a custos e exposição, e hipóteses de pausa. | Preservar a indicação de amostra insuficiente. Caixa, fita, custos, limites e margem iguais entre braços. Pausa com prazo exige paridade nativa e validação própria. |
| LAB-MULTI-08 | Protocolo de seleção e proteção contra regressões. Reusar livros e fitas gravados para triagem e congelar os candidatos e critérios antes da avaliação. | Comparabilidade, embargo entre fases, estabilidade em blocos temporais, múltiplas tentativas registradas, custos completos e reserva intocada. Fixtures com escalas, moedas, horários, modos de negociação e fontes diferentes. |
| LAB-MULTI-04A | Calibrar duração ou devolução por rota com as sete métricas da trajetória. Gerar os dois planos congelados do Ultra e do Ultra experimental. | Treino e avaliação cronologicamente separados, controles com mesma fita, fontes, conta e risco. Medir líquido, fator de lucro, perdas, drawdown, entradas, lotes e valor negociado quando a unidade monetária for verificável. Nenhuma promoção a partir de um comparativo. |

Cada incremento tem commit e PR próprios. O pacote de pesquisa mantém
proveniência e identidade até o manifesto e o Strategy Tester. A ativação
depende da evidência do caminho executável e da avaliação econômica
fora da amostra. [Acompanhar execução e dependências](PLANO_DE_TRABALHO.md#lab-multi--laboratório-e-presets-multimercado).
As variantes de montagem de posição seguem o [roteiro de gradientes](#gradientes-no-laboratorio-e-no-hadouken).

## Preparação para qualquer ativo e qualquer agente — 05/12/2026

Diagnóstico registrado em
[DIAG_PLATAFORMA_ATIVO_AGENTE_20261205](propostas/DIAG_PLATAFORMA_ATIVO_AGENTE_20261205.md).
A plataforma extrai pelo símbolo informado e descobre Experts em
`library_dirs`. Sessão, identidade, preset, campanha e Ultra ainda passam por
listas e por um pregão único. As três ações abaixo preparam o encaixe de um
ativo ou de um agente que ainda não existe. **Não reordenam a fila P0 de
13/11/2026** quando compartilharem arquivo ou resultado. As três ações
estão no App desde 05/12/2026 (`instrument_dossier`, contrato 2 com
`agent_profile`, `ultra_evidence`). Os testes sem MT5 real passaram no
Linux. Windows e o terminal real não entram nesta entrega.

| Ordem | ID / responsável | Ação de preparação |
|---|---|---|
| 1 | PREP-INS-01 / Dados | Dossiê do instrumento: sessão, filling, margem, moedas, vencimento, rolagem e apelidos por símbolo. O horário 09:00–18:30 fica só como fallback de quem não tem sessão própria. |
| 2 | PREP-AGN-01 / SDK e Robôs | Perfil declarado pelo robô (motor, entradas, saídas, filtros e papéis). O contrato versão 1 continua válido. Allowlist e o motor `HDK_StrategyRobot` cobrem os Experts já instalados. |
| 3 | PREP-ULT-01 / Presets e Laboratório | Ultra como evidência da tríade robô × símbolo × timeframe, com modo de conta e custo. Sem evidência, o estado é "sem evidência". Depende das duas ações anteriores. |

As três preparações estão no App e são a porta para o ativo e o agente que
ainda não existem. Os cinco agentes do combo dinâmico do Ultra estão
registrados na seção seguinte, para implementação. Detalhe, consumidores e
aceite da preparação estão no diagnóstico. O painel está em
[PLANO_DE_TRABALHO.md](PLANO_DE_TRABALHO.md#diag-plataforma--ativo-e-agente-genéricos-05122026).

## Combo dinâmico do Ultra — agentes para implementação — 05/12/2026

Registro para implementação futura. **Nada desta seção altera runtime,
schema, contrato nem resultado.** O livro atual arma tendência por média ou
rompimento de canal na maior parte das chaves, e reversão à banda em
`bb_rsi`, `vwap_bands` e `stoch_ema9`. O resultado deste plano é um livro
que arma uma família por vez, recusa entrada quando o spread da hora consome
o stop declarado, e exporta o nome Ultra com evidência da tríade
robô × símbolo × timeframe, modo de conta e custo. Lucro de backtest fica
fora da escolha de agente e da ordem. Cada ID é uma PR. A fila P0 de
13/11/2026 continua na frente quando o mesmo arquivo ou o mesmo resultado
forem tocados. Contrato e aceite estão em
[COMBO_ULTRA_AGENTES_20261205](propostas/COMBO_ULTRA_AGENTES_20261205.md).
O painel está em
[PLANO_DE_TRABALHO.md](PLANO_DE_TRABALHO.md#combo-ultra--agentes-para-implementação-05122026).

| Onda | ID / responsável | Ação |
|---|---|---|
| 1 | AGT-REG-01 / Estratégias e Laboratório | Porteiro de regime. Classifica a barra fechada em tendência, lateral ou compressão e arma só a família compatível. Filtro e seletor. Depende de PREP-AGN-01. |
| 1 | AGT-CUSTO-01 / Dados e Presets | Corte de custo. Recusa entrada nova quando o spread da hora calibrada consome o stop declarado no perfil. Depende de PREP-INS-01 e PREP-AGN-01. Pode seguir em paralelo com AGT-REG-01 quando os arquivos forem distintos. |
| 2 | AGT-FALHO-01 / Estratégias | Rompimento falho. Novo sinal no `REGISTRY` e em `ultra_catalog.DETAILS` no mesmo passo. Entra em `SIGNALS` quando houver evidência da tríade exata. Depende de AGT-REG-01. |
| 3 | AGT-PREG-01 / Dados e Estratégias | Pregão do símbolo em três fases dentro da sessão do dossiê: impulso na abertura, silêncio no miolo e zeragem no fim. Depende de PREP-INS-01, AGT-REG-01 e AGT-CUSTO-01. |
| 3 | AGT-SAIDA-01 / Presets e Laboratório | Saída por tempo, fim de sessão e teto de perda diária. Perfil de saída, sem direção. Pode seguir em paralelo com AGT-PREG-01. Depende de PREP-INS-01 e PREP-AGN-01. |

O código está no App: `combo_book.py` e `strategies/failed_breakout.py`,
com a chave `failed_breakout` no `REGISTRY` e em `ultra_catalog.DETAILS`.
`SIGNALS` e a gestão do replay Ultra permanecem como estavam. O teste focado
está em `tests/test_combo_agents.py`. A execução desse teste ficou pendente
neste host. Windows e o terminal real ficam fora desta entrega.

## Estudo do laboratório — filtro e saída — 06/12/2026

Avaliação não definitiva, registrada em 06/12/2026. **Nada desta seção
altera runtime, schema, contrato nem resultado.** Não é fila de
implementação. Outro agente pode ler as mesmas funções e registrar outra
oportunidade. A fila P0 de 13/11/2026 continua na frente. O lucro de um
backtest fica fora da escolha. A contagem e os agentes do combo foram
verificados em Linux em 27/12/2026. O texto está em
[ESTUDO_LAB_FILTRO_20261206](propostas/ESTUDO_LAB_FILTRO_20261206.md).
O painel está em
[PLANO_DE_TRABALHO.md](PLANO_DE_TRABALHO.md#est-lab--leitura-do-laboratório-06122026).

| ID | Leitura | O que outro agente ainda pode fazer |
|---|---|---|
| EST-LAB-01 | Uma admissão por família armada e por direção, com precedência declarada e congelada antes da corrida. O porteiro hoje arma a família inteira. | A contagem está em `combo_book.family_admission` desde 06/12/2026. Ela descreve a barra e copia a soma de livros já calculada. O teste `tests/test_family_admission.py` cobre os sinais booleanos e a rejeição de valores ambíguos. O filtro continua hipótese. |
| EST-LAB-02 | A fração do MFE ainda presente no fechamento, na janela que `operations` já percorre. A saída por devolução é hipótese separada, com múltiplo e fração declarados no perfil. | Publicar a fração como medida. Pode preferir o breakeven que o replay Ultra já nomeia. |
| EST-LAB-03 | `pause_days` já é hipótese em estudo na régua de risco e já atua na soma de livros em Python. | Conferir se a mesma pausa aparece no Strategy Tester nativo. Nenhum robô novo fecha essa conferência. |

## Drive — revisão sintética de 07/11/2026

SQLite/uma conta: PR302 com entrada privada de recuperação, retry sem duplicata e restauração isolada. 99 testes integrados e 28 focados no ajuste final do cofre (sobrepostos), launcher Linux/Xvfb e doctor offline aprovados. Múltiplas contas, pacotes por ativo e reunião serão PRs próprias dependentes, ainda pendentes. Teste real do proprietário só depois da composição sintética completa. [Contrato e aceites](PLANO_DE_TRABALHO.md#t2030-host1-drive--estado-de-revisão-em-07112026).

**Atualização de 03/11/2026:** P00 foi reconciliado com App E14 `0993ae7`,
HADOUKEN `d4d389e` e Safety `27b8599`. P01–P07 estão implementados em branches
locais encadeadas até o consumo de recibos persistidos em SDK, CLI, Laboratório,
GUI e Dashboard. Os testes sintéticos e o launcher offline de QA passaram nos
recortes registrados em [continuidade](continuidade.md). Publicação das PRs,
Windows CI/físico, PostgreSQL da campanha, fonte real elegível e seus gates nativos
permanecem abertos; o marco T13.4-M1 não está aceito. P08–P11 seguem planejados.
A prévia instalada é `784a252` desde 04/11/2026; o retorno conferido é `57d13ee`.
Em LAB-03, a matriz já alinhava cabeçalho e corpo nesta fonte e uma regressão
de rolagem/resize passou; em LAB-04, os testes existentes de cores por magnitude,
zero/ausência e amostra no detalhe passaram (3 casos). LAB-01…10 ainda têm os
critérios físicos/funcionais declarados abaixo.

**Descoberta de padrões — estudo de 02/11/2026:** o proprietário pediu primeiro
o estudo e o roadmap para outro agente implementar. A
[especificação de execução T13.4-P00](analytics/DESCOBERTA_PADROES.md) confronta
o código e organiza P01–P11 nos donos F13/Dados/F18/F19/F20. Primeiro marco:
catálogo → regras/eventos → validação temporal → simulação → evidências/preset,
com reversão, continuação por horário, gaps e rompimento/falha. Implementação
pendente naquele lote documental; nenhuma negociação foi autorizada pelo estudo.

**Dashboard Contínuo — plano registrado em 30/10/2026:**
[Inteligência de Ativos e Robôs](../mt5_extracao/dashboard/PROMPT_DASHBOARD.md)
detalha a apresentação aditiva da T13.6: narrativa visual contínua, evidências
temporais, HTML offline e entregas DASH-00…14. DASH-00 é somente documentação;
implementação e aceites do Dashboard permanecem pendentes, sem promover as
dependências T13.4/T13.5/T13.8 a concluídas.

**Fechamento em 2026-10-19:** cadeia #108–#117 integrada em master; EXTR-01
concluída no Linux/Wine com DEMO CLI/UI, recuperação e Cancelar conferidos em
master. [Evidência e limites](extrator/EXTR-01_VALIDACAO_NATIVA.md). Persistência
da ponte em segundo plano e Windows físico continuam pendências delimitadas.

**BD16-LAB-LINKS (30/10/2026):** fontes explícitas, menções/atividade/indicadores/TFs
na visão do candle e relatório local implementados sobre MEN-08, com relógios
e indisponibilidade preservados. [Contrato e aceite do recorte](dados/PLANO_ESTRUTURA_DADOS.md#1819-cruzamentos-no-candle-e-relatório--bd16-lab-links).
Demais aceites LAB/Dados/Expert permanecem separados.

Visão: com um duplo clique (Windows) ou `./install.sh` (Linux), o usuário instala
tudo e constrói e mantém bases históricas confiáveis (OHLCV, indicadores, ticks)
do MetaTrader 5, pela interface gráfica ou por linha de comando agendada.

A partir da Fase 10 o projeto é também um **SDK para desenvolver robôs MQL5 de alto padrão**: um contrato
escrito, um ponto de partida (`mt5x robots new`), um ciclo de desenvolvimento em um comando e uma API estável.
O aplicativo amigável (automação, análise e gestão) continua sendo o mesmo; o SDK é uma camada a mais.

O detalhamento de cada tarefa (arquivos, passos, código de referência, critérios
de aceite e testes) está em [PLANO_DE_TRABALHO.md](PLANO_DE_TRABALHO.md).
As regras para agentes estão em [../AGENTS.md](../AGENTS.md).

**Prioridade do proprietário (2026-10-18):** fechar T13.3b/PR116 sem duplicar
suíte; depois EXTR-01, ciclo de extração/atualização/persistência/consulta/exportação
e recuperação. [Diretriz e limites](propostas/PROMPT_RETOMADA_EXTRATOR.md).

**G19.5 — Estudo:** notas no gráfico com texto em coluna própria e fotografia imutável de buffers nativos/cálculos do extrator. [Contrato e validação](propostas/G19_5_NOTAS_E_FOTOGRAFIA.md). Implementação em validação; lápis, coloração e indicadores múltiplos permanecem G19.6/7, com entregas próprias.
**Pedido G-19 (2026-10-22):** Play do painel manual independente de backtest, etiquetas compactas com fonte ajustável, proveniência A/B, sinais ignorados amarelos e ferramentas de Estudo (notas/fotografia, lápis, coloração e indicadores agrupáveis). [Tarefas e aceites](propostas/G19_ESTUDO_NO_GRAFICO.md). G19.1 validado no Linux/Wine; demais tarefas com entregas próprias.

## Prioridade SDK para agentes — 2026-10-23

AIA-01 fecha o percurso por CLI/SDK para descoberta, sessões, gráficos/indicadores,
presets e os serviços existentes de dados/laboratório/backtest/implantação local.
[Contrato, matriz de capacidades e pendências](agente.md). UI é cliente dos mesmos
serviços; um workflow não cria scheduler, executor, cache ou journal financeiro.
Indicador estratégico/armazenamento, OMNI e estratégia ficam em frentes próprias,
sem antecipar sua implementação nesta tarefa.

## Reteste do Laboratório e próximas frentes — 2026-10-24

**Laboratório incompleto; aceite funcional reaberto pelo proprietário após o
teste no atalho central.** A implementação inicial da PR210 não encerrou os
percursos. [Backlog completo, donos e critérios de aceite](propostas/LAB_SUPER_ATR_PENDENCIAS_20261024.md).

| Frente | Pendências registradas | Dono / sequência |
|---|---|---|
| LAB-01/02 | Indicador × indicador e Indicador × alvo com inventário real completo; corrigir geração de Séries/confluências e estado vazio/NaN | Laboratório; começar por reprodução no atalho e integração ao serviço de Dados |
| LAB-03/04 | Sincronizar cabeçalho de Horários; modernizar Dia do mês e demais visões com valores horizontais, amostra contextual e gradientes intensos→claros | Laboratório; componentes/tema comuns, sem alterar métricas |
| LAB-05/06 | Mesmo ativo com estratégias/robôs diferentes; mesmo robô e revisão exata de preset em diferentes ativos | Laboratório; runs/contextos comparáveis, sem backtest automático ao abrir |
| LAB-07/08 | Mesma estratégia entre TFs com relação preditiva distinguida de correlação; gráfico do ativo com todos os indicadores qualificados e ferramentas de estudo | Laboratório; T20.22/23 e contratos de Dados/G19, método temporal próprio |
| LAB-09/10 | Presets integrados/closure qualificada, SDK/CLI completo, monitores/ampliação e teste real pela entrada central | Laboratório + integrador; preservar pins, config/dados/rollback |
| SA-01 | Expert Super ATR com confirmação causal entre TFs | Agente paralelo do Expert; contrato versionado antes das regras de operação, risco/executor existentes, primeiro Tester+DEMO |
| SA-02 | Cálculo e coluna/projeção Super ATR na base, consulta e disponibilidade/revisão | **Agente de Dados já existente**; consumidores não criam storage/cálculo concorrentes |

LAB-SA-00 entrega somente este registro e dois prompts prontos:
[agente Laboratório](repasse/PROMPT_LABORATORIO_GRAFICOS_20261024.md) e
[agente Expert Super ATR](repasse/PROMPT_EXPERT_SUPER_ATR_MTF_20261024.md).
Essa divisão de frentes foi registrada em 24/10; neste host a raiz MT5X é um
checkout único por componente, sem worktrees. Arquivos compartilhados e prévia
são compostos serialmente. Cada correção/capacidade tem PR e aceite próprios.
Super ATR indicador, estratégia e persistência mantêm contratos distintos.

## Menções na internet — implementação e aceite delimitado

Extensão MEN do pilar de dados: **Quantidade, Positivo e Negativo** por objeto,
fonte e intervalo. Médias, derivações e correlações permanecem nos indicadores,
Analytics/Strator e Laboratório existentes; menções não validam uma estratégia
isoladamente. Fontes, contratos, donos, incrementos MEN-00…08 e aceites ficam no
[capítulo18 do plano canônico de dados](dados/PLANO_ESTRUTURA_DADOS.md#18-menções-na-internet--quantidade-positivo-e-negativo).
[Prompt de implementação](repasse/PROMPT_MENCOES_MERCADO_20261029.md).
**Núcleo MEN implementado em PRs236…243, com fechamento MEN-08 na branch
`codex/mencoes-aceite`; cadeia aberta, sem merge em master.** Duas APIs públicas
exercitadas, Q/P/N versionados, snapshot/Laboratório e médias/relações existentes.
Classificador qualificado somente no benchmark inglês controlado, sem precisão
geral nas fontes/português ou utilidade financeira. Proteção/restore e pendências
por fornecedor/cruzamento ficam no [aceite MEN-08](dados/PLANO_ESTRUTURA_DADOS.md#1818-aceite-integrado-proteção-e-continuidade-men-08).
Não cria outro motor/store/scheduler nem altera as posses LAB/Expert/Dados.

## Retomada em host limpo sem SD — T20.30-HOST1

Por instrução posterior de24/10/2026, o SD e o host antigo não estarão disponíveis.
[Entrada única](../CONTINUAR_AQUI.md): wrappers de bootstrap Linux/Windows,
manifesto de fontes, recuperação privada pela conta ChatGPT e prompt completo
do novo agente. Reutiliza instaladores/shortcuts e `.venv` do projeto; não cria
outro stack de instalação ou automação financeira. O novo host precisa validar
seu ambiente e os dados restaurados antes da sequência LAB/Expert/Dados acima.
Instalação/preparação não altera o aceite reaberto nem remove gates operacionais.

**T20.30-HOST1-DRIVE — validação automática do Google Drive e backup das bases
(planejado).** Depois de criar o cliente OAuth do MT5X, habilitar a Drive API e
validar o consentimento, o App deve verificar automaticamente a conta autorizada,
a pasta privada e a capacidade de gravar antes de enviar uma cópia. Recursos/Dados
reutiliza o backup consistente, a manutenção e a verificação de recuperação do
projeto. A ativação é por base, começando com SQLite. PostgreSQL tem aceite
próprio de dump e restauração. A entrega exige integridade remota e restauração
comprovada em destino isolado.
[Dependências, sequência e aceite](PLANO_DE_TRABALHO.md#t2030-host1-drive).

## Fases

**Pedido do proprietário — 2026-10-21:** planejar TFs em ordem crescente nos
cards, opção **Todos** para backtest do ativo, seleção de vários ativos e uma
visão gráfica limpa da estratégia com a mesma revisão de preset em todos os TFs.
[Escopo e aceites](propostas/BACKTEST_MULTITF_COMPARACAO.md): T19.33 (seleção),
T20.24/25 (fila, orçamento e isolamento) e T20.22/23 (comparação). Reutilizar os
serviços existentes. Três ou seis ativos são tamanhos de seleção; simultaneidade
depende de medição no host e MQL5 continua serial até qualificação específica.
Recursos planejados, sem implementação neste registro; correção do painel no
REPLAY tem prioridade imediata e entrega própria.

```
F0 Fundação ──► F1 Integridade dos dados ──► F3 CLI/automação ──► F5 Escala e novos dados
    │                                             ▲
    └─────────► F2 Núcleo desacoplado + Linux ────┘   F6 Estratégias e triagem (usa a base de F1)
                         │
                         └────────► F4 Qualidade e manutenção (contínua)
```

| Fase | Objetivo | Tarefas | Depende de | Status |
|---|---|---|---|---|
| **F0** Fundação | Instalação automática Win/Linux, configuração inicial, diagnóstico, CI | T0.1–T0.3 | — | T0.1 ✅, T0.2 ✅, T0.3 ⏳ (validação manual) |
| **F1** Integridade | Reextrair sem erro, retomar extrações, atualização incremental, dados corretos | T1.1–T1.8 | F0 | ✅ |
| **F2** Núcleo + Linux | Núcleo sem MetaTrader5/Tkinter no import; o app funciona no Linux via ponte | T2.1–T2.6 | F0 | T2.1–T2.5 ✅, T2.6 ⏳ (paridade com MT5 real) |
| **F3** CLI e automação | `mt5x extract/update/export/doctor`, agendamento, `pyproject.toml` | T3.1–T3.4 | F1, F2 | ✅ (agendamento: cron e schtasks) |
| **F4** Qualidade | Limpeza de arquivos, logging central, testes com provedor falso, docs | T4.1–T4.5 | F0 (pode ir em paralelo) | ✅ |
| **F5** Escala | Parquet/DuckDB, PostgreSQL/TimescaleDB, ticks, book, fonte externa real | T5.1–T5.6 | F1, F3 | ✅ (TimescaleDB: hypertable automática, conferida em servidor com a extensão) |
| **F6** Estratégias | Seis estratégias, backtest com custos, walk-forward/Monte Carlo (Filtro C), triagem de ativos (Filtros A e B), relatório HTML, menu na GUI | T6.1–T6.8 | F1, F3 | ✅ |
| **F7** Interface | Janela principal em abas (Ativos, Minha base, Análise, Atividade), tema claro/escuro, gráficos e números de estudo; tabelas de ativos com favorito, volume, resultado dos robôs, status e benchmark, e bateria de backtests em segundo plano | T7.1–T7.2 | F1, F6 | ✅ |
| **F8** Robôs | Catálogo de robôs (MQL5 e Python) em cards, backtest, bateria de segurança e operação em demo/real pelo robô MQL5 | T8.0–T8.9 | F6, F7 | T8.0–T8.6 ✅; T8.7 ⏳ (só simulada, falta validar com o MT5 real em demo); demais a fazer |
| **F9** Agentes e segurança | Operação sem tela (`--json`, `status`, `analyze`), auditoria `mt5x audit` e ponte do Linux restrita a funções de leitura | T9.1–T9.3 | F3, F8 (T8.3) | ✅ |
| **F10** SDK de robôs | Contrato do robô, biblioteca de segurança MQL5 versionada, `robots new`, ciclo `robots check`, bateria completa para MQL5, paridade Python × MQL5, API pública, documentação e pacote; como funções opcionais, geração de MQL5 a partir de uma estratégia declarada em Python e preparação para o MQL5 Market | T10.0–T10.12 + T10.W | F8 (T8.4–T8.6), F9 | T10.0–T10.8 e T10.10 ✅; demais a fazer (T10.9 pacote, T10.11 Market, T10.12 custo do backtester, T10.W Windows). Lacunas conhecidas em docs/sdk/exatidao.md; a do custo do backtester Python foi resolvida na T10.12 (swap e spread medido nos ticks). Opcionais: T10.10 (gerar MQL5 a partir de Python) e T10.11 (preparar para o MQL5 Market). **T10.W (validação no Windows) é pendência: não bloqueia o desenvolvimento no host atual** |
| **F11** Testes amplos e operação discreta | Montar um timeframe maior a partir de uma base menor (M5 de M1...), backtest em vários ativos de uma vez, MT5 oculto (sem ocupar a tela) e avisos em pop-up no computador a cada ação executada | T11.0–T11.10 | F1, F8, F10 | T11.0–T11.4 ✅ (T11.3 e T11.4 só validadas no Linux; avisos de operações do robô só com MT5 simulado); T11.5–T11.8 (lote, matriz, painel visual e botão na interface) ✅; T11.9–T11.10 (painel vivo, com ações) ✅ |
| **F12** HADOUKEN 2.0 | Carteira da conta, guardião global, Gradiente Linear, painel recolhível com abas, estatísticas e copiloto de IA só de leitura | T12.0–T12.8 | F8, F10 | T12.0, T12.L (janela organizada) e T12.P (painel responsivo) ✅; T12.1 e T12.2 ⏳; T12.6a ✅ (normal, tema claro, ajuste abaixo de 100%, tela física, vocabulário e linha de base de um gráfico); G-02 (arquitetura modular do painel) é a próxima tarefa elegível; T12.6b aguarda G-02, e T12.3 e demais etapas aguardam suas dependências. T12.L1–T12.L3 ✅ |
| **F13** MT5x Analytics | Catálogo de evidências sobre ativos: barras por sessão, características point-in-time e hipóteses com validação temporal. [Especificação](analytics/ESPECIFICACAO.md) e [roteiro ampliado de padrões](analytics/DESCOBERTA_PADROES.md) | T13.0–T13.8; recortes T13.4-P00–P11 | F11; Dados/F18/F19/F20 por capacidade; F12 para integração nativa | T13.2/3/3b integradas conforme painel central; T13.1 tem aceite delimitado. T13.4-P00 documental concluída; P01–P07 implementados localmente em revisão, sem PR/CI nem aceite M1; P08–P11 planejados. T13.5/7/8 não concluídas; T13.6 tem consumidores parciais |
| **F14** Plataforma modular | Backlog integrado do HADOUKEN e do mt5x: framework modular de estratégias, mecanismos de execução, gestão de posições e de carteira, painel, estatísticas, pesquisa e validação, IA. Índice em [propostas/README.md](propostas/README.md) | T14.0 (registro); as tarefas têm identificador próprio (`A-01` a `J-09`) | F12, F13 | T14.0 ✅ (backlog registrado). **Nada implementado**: cada tarefa entra no plano quando for a próxima |
| **F17** Modernização visual do mt5x | Sistema visual e tipográfico, componentes reutilizáveis, Laboratório e gráficos, aplicação progressiva às abas e validação visual | T17.1–T17.5 | F7, F8, F15, F16 | T17.1–T17.5 ✅ Linux; validação Windows pendente |
| **F18** Relações e aderência | Indicador × indicador, movimentos futuros, ganhos/perdas, convergências e estabilidade temporal; UI, candidatos e API de leitura | T18.0–T18.9 | F13, F16, F15; F17 para UI | T18.0 documental; T18.1 integrada em master791f15c pela PR124, Linux e seis checks CI aprovados; T18.8 sintética; BD15a integra pares referenciais congelados no SDK/CLI, BD15b acrescenta persistência referencial e BD19b consulta/cria/transfere pares referenciais no Laboratório e BD19c2 transfere seus recibos/origens congelados por SDK/CLI; BD16-WINDOWS acrescenta janelas referenciais e seleção de recorte em DTO3; atualização por trecho, cruzamento entre bases, demais tipos/alvos e consumo completo continuam pendentes |
| **F19** Pilares e presets | Dados de mercado/operações; entrada/orientação, lotes/parciais, ganho, stop e filtros; Default primeiro, Manual nomeado/Defensivo/Maximalista(PF)/Ultra; setups HADOUKEN e UI coerente | T19.0–T19.57 | F13/F16/F18 conforme capacidade; contratos B e Safety para consumo MQL5; F17 para UI | T19.0 documental com adendos; T19.1 integrada pela PR120 ([inventário](propostas/INVENTARIO_F19.md)); T19.3 aceita na PR125 sobre master791f15c, com materialização/contexto/CSV do registry; demais capacidades runtime seguem por ficha. Gestão da conta posterior, sem adiar travas |
| **F20** Robustez transversal | Cálculos certificados, dados/experimentos reproduzíveis, fidelidade econômica/eventos, evidências/presets, observação/recuperação, UI investigativa, recursos/SDK/restore e carteira posterior | T20.0–T20.30 | F19 e donos F1/F5/F12–18/B–J por capacidade; não espera todas as fases | T20.0 documental; T20.1 em revisão local no mapa único; T20.2–30 planejadas, sem capacidade nova implementada |

## Fase 18 — Relações entre indicadores e aderência dos setups

**Planejada em 2026-10-15; execução parcial.** T18.0 registra a especificação e os prompts. T18.8 já tem uma apresentação
local para validação, com fixture identificada como sintética e componentes da F17. Registry/DTO T18.1 integrados pela PR124;
associações entre indicadores e movimentos/resultados, convergências, janelas temporais, serviço local, candidatos a
presets e API somente leitura permanecem pendentes das tarefas de Analytics.

Plano completo: [Relações e aderência](propostas/RELACOES_INDICADORES_SETUP.md).
Ordem: T18.1 → T18.2 → T18.3 → T18.4; T18.5 → T18.6 → T18.7/T18.9;
T18.8 em paralelo com fixture após T18.1; o DTO T18.1 está disponível; a apresentação local aguarda o serviço T18.6.
Ver dependências detalhadas no plano.
Dados insuficientes não são incompatibilidade; associação não implica causalidade ou lucro.
Primeiro consumo na base/CLI e Laboratório; depois propostas de pesquisa para presets/agentes e API opt-in.
Nenhuma mudança automática de risco, preset ou ordem.

## Marcos (cada marco = versão publicável)

| Marco | Versão | Critério de pronto |
|---|---|---|
| M0 — Instala sozinho | 0.2.0 | `install.bat` e `install.sh` concluem em máquinas limpas (checklist T0.3); CI verde |
| M1 — Base confiável | 0.3.0 | T1.1–T1.6 concluídas; reextrair o mesmo período não duplica nem falha; extração interrompida retoma de onde parou |
| M2 — Linux de verdade | 0.4.0 | T2.1–T2.5; extração M1 de 1 mês no Linux gera o mesmo resultado que no Windows (teste de paridade) |
| M3 — Sem cliques | 0.5.0 | T3.1–T3.3; `mt5x update` agendado via cron / Agendador de Tarefas mantém a base em dia |
| M4 — Manutenível | 0.6.0 | T4.1–T4.4; cobertura de testes ≥ 60% no núcleo (`database_manager`, `historical_extractor`, `mt5_backend`) |
| M5 — Escala | 1.0.0 | T5.1–T5.4; exportação Parquet, TimescaleDB opcional, ticks |
| M6 — SDK no host atual | 1.1.0 | T10.1–T10.8 concluídas e verificadas no Linux (Wine); um robô criado com `mt5x robots new` passa por `mt5x robots check` do zero |
| M7 — SDK publicado | 1.2.0 | M6 + T10.W (checklist do Windows cumprido) + T10.9 (pacote publicado) |

## Ordem recomendada de execução (uma tarefa = um PR)

1. T0.3 (validação manual dos instaladores; pode ser feita por um humano)
2. T1.1 → T1.5 → T1.4 → T1.2 → T1.3 → T1.6 → T1.7 → T1.8
3. T2.1 → T2.2 → T2.3 → T2.4 → T2.5 → T2.6
4. T4.3 (provedor falso; facilita testar as fases seguintes) → T4.1 → T4.2
5. T3.3 → T3.1 → T3.2 → T3.4
6. T4.4, T4.5
7. T5.x conforme a necessidade
8. F6 (T6.1 → T6.8) já concluída; novas estratégias seguem o roteiro em docs/estrategias.md ("Para desenvolvedores")
9. F7 (T7.1 → T7.2) já concluída; novos painéis entram em `mt5_extracao/ui/`
10. F8: T8.0 → T8.1 → T8.2 → T8.3 → T8.4 → T8.5 → T8.6 → T8.7 → T8.8 (T8.9 em paralelo depois da T8.5)
11. F9 (T9.1 → T9.3) já concluída
12. F10, em três trilhas que podem andar em paralelo (arquivos diferentes):
    - ciclo e qualidade: T10.1 → T10.4 → T10.5
    - lado MQL5: T10.2 → T10.3 → T10.6
    - superfície pública: T10.7 → T10.8 → T10.9 (a T10.9 só depois da T10.W)
    - opcionais, depois das trilhas: T10.10 (depende de T10.3 e T10.6) e T10.11 (depende de T10.4)
    - F11, pedida pelo dono do projeto antes da T10.11: T11.1 → T11.2 → T11.3 → T11.4
    - T10.W quando houver uma máquina Windows; até lá, cada tarefa acrescenta o que falta conferir ao
      checklist em [validacao_instaladores.md](validacao_instaladores.md)
13. F13 (MT5x Analytics), planejada: T13.1 → T13.2 → T13.3 → T13.4 só em Python, em paralelo com a F12; T13.5 → T13.6 → T13.7 → T13.8
    mexem no HADOUKEN e dependem da F12 (veja as dependências de cada tarefa)
14. F14 (plataforma modular), backlog: a ordem em dez etapas está em [propostas/README.md](propostas/README.md); começa pelas decisões e travas
    (etapa 0) e pelos dados (etapa 1, que é a F13)
15. F17 (modernização visual): T17.1 → T17.2 → T17.3 → T17.4 → T17.5; apresentação somente, sem alterar cálculos, contratos ou regras operacionais

As fases F1 e F2 são independentes e podem ser executadas em paralelo por
agentes diferentes, **desde que não editem os mesmos arquivos ao mesmo tempo**
(conflitos esperados: `mt5_connector.py`, `historical_extractor.py`).

## Fora do escopo (por ora)

- macOS: o pacote MetaTrader5 não existe e o Wine no macOS é instável. A arquitetura da ponte (F2) permitiria suportá-lo no futuro.
- Envio de ordens **pelo Python**: o código deste projeto nunca chama `order_send`. A partir da F8 o aplicativo
  instala, inicia, monitora e para robôs MQL5, e quem opera é o robô dentro do MT5, pela camada `Safety/` do
  HADOUKEN (veja [robos.md](robos.md)). Conta real fica desligada por padrão. O SDK (F10) não muda isso:
  ele ajuda a escrever o robô MQL5; o envio de ordens continua sendo só do robô.
- Tradução de código Python **livre** para MQL5: a T10.10 gera MQL5 só a partir de estratégias **declaradas**
  (indicadores e condições de um conjunto suportado). `gerar_sinais` escrito à mão continua sendo portado por quem
  desenvolve.
- Envio automático ao MQL5 Market e licenciamento: a T10.11 confere e empacota; o envio é feito pela pessoa, na
  área do vendedor do MQL5.com.
- Bases em nuvem gerenciadas (AWS RDS etc.): basta apontar T5.2 para o host.
- Otimização de parâmetros por ativo, a partir das características do backtest: ideia registrada pelo dono do
  projeto em 2026-10-12, para pensar depois. Sem tarefa nem desenho ainda; hoje os parâmetros só variam na
  grade pequena do walk-forward (`param_grid`).


## Fase 19 — Dados, operação, estratégias e presets

Pedido do proprietário em 2026-10-17. **T19.0 documental; T19.1 com
[inventário reconciliado](propostas/INVENTARIO_F19.md) em revisão local, sem runtime novo.**
A publicação depende da base documental preexistente. T20.1 estende o mesmo mapa
após integração; store/registry localizados em branches não são dependências integradas.
Integra as frentes já existentes, com dois ramos de dados (histórico extraído e operações de
backtest/demo/real), blocos operacionais de entrada/orientação, lotes/parciais, ganho,
stop e filtros, e módulos
de estratégia compatíveis com o HADOUKEN. O resultado é um preset manual ou selecionado
automaticamente por objetivo defensivo/fator de lucro ou uma política **Ultra** condicional,
com composição e evidência reproduzíveis. Default vem primeiro como referência da estratégia;
as quatro categorias de trabalho têm nome padronizado, incluindo o nome escolhido no Manual.

- [Especificação funcional e técnica](propostas/PILARES_DADOS_OPERACAO_PRESETS.md).
- [Catálogo integral dos indicadores, gestão temporal e setups](propostas/CATALOGO_F19_INDICADORES_SETUPS.md).
- [Tarefas, dependências, marcos e critérios de aceite](propostas/PLANO_F19_PILARES_PRESETS.md).

Começar por T19.1 (reconciliação), contratos e um percurso simples completo com S09/T19.37
e preset manual. Depois gestão temporal, objetivos automáticos e ampliação do catálogo.
Não exigir fluxo/Renko para o piloto nem presumir contratos F13/F18/B implementados.
A T17.28 já oferece timeframe em “Ativo / TF”; T19.33 verifica descoberta e coerência
em Play/Replay/Backtest e presets. Gestão global da conta fica para etapa posterior;
grades/scale-in mantêm os pré-requisitos próprios de risco, reserva e política.

Re-simulação das entradas antigas e backtest completo são evidências diferentes.
Geração de preset não inicia operação nem altera os critérios de bateria/autorização.
Sem dados/regras/candidato elegível, o resultado registra a limitação; não inventa capacidade.
O catálogo cobre os 18 indicadores distintos do TXT, métricas temporais e os 11 itens
detalhados do Markdown; os alegados 37/48 setups não enumerados permanecem lacuna explícita.
A ideia de otimização por ativo, registrada em 2026-10-12 como futura, passa a este escopo
planejado. A grade atual do walk-forward (`param_grid`) não equivale ao gerador novo.

**Adendo de 2026-10-17:** T19.50 define nomes claros e portáveis; T19.51 acrescenta a flag
experimental de inversão compra↔venda, desligada por padrão. T19.52–54 entregam o Ultra:
regras por hora/dia/semana/mês e contexto causal, que escolhem configurações suportadas
com prioridade, fallback e rastreio. Avaliar a política inteira em backtest completo/OOS;
não concatenar vencedores escolhidos retrospectivamente. Inversão de intenção não é
reversão de posição aberta. O primeiro preset manual não depende da conclusão do Ultra.

**Complemento:** T19.55 entrega o Default versionado e prioritário; T19.26/50 incluem Nome do
preset informado pelo usuário e identificação automática por metadados. Maximalista é o
rótulo do perfil FatorLucro. [Prompt único F19/F20/UI](propostas/PROMPT_CONSOLIDADO_DESENVOLVIMENTO_MT5.md) e
[matriz de validação](propostas/VALIDACAO_F19.md) aceitam replay operacional nativo MT5/DEMO
com recorte histórico ágil quando o ativo estiver indisponível online, sem exigir operação
ao vivo para cálculos/estrutura e sem substituir backtest estatístico por replay de QA.

**Lotes e parciais:** T19.56/57 estruturam volume fixo/por risco, entrada com mais de um
lote e agenda de reduções por quantidade/% com saldo e proteção explícitos. Reaproveitar
dimensionamento e parcial simples existentes; validar parciais múltiplas/gradiente antes
de declarar suporte. Implementação inclui UI/preset/Expert e reconciliação de custos/PnL,
sem inflar contagem de operações a partir das parcelas. Detalhe na especificação §6.3.

### Métodos de entrada e saída no preset do Expert

**Status: implementado no Linux; aceite nativo em DEMO em andamento ([F19-MET](PLANO_DE_TRABALHO.md#f19-met--métodos-de-entrada-e-saída-no-preset)).** Em **Robôs → Preset**, oferecer a escolha dos métodos de
entrada e saída do Pilar Operacional que o Expert selecionado suporta. Mostrar
os parâmetros de cada método e explicar combinações incompatíveis antes de salvar.
Reutilizar o [catálogo do pilar operacional](propostas/PILARES_DADOS_OPERACAO_PRESETS.md#6-composição-operacional)
e os contratos de capacidade e presets existentes.

- Exibir as entradas disponíveis, como mercado, limite, stop, stop-limit ou
  gradiente, conforme as capacidades do Expert e do executor nativo.
- Aceitar calendário de entradas declarado por variante da campanha. Congelar
  as faixas e os dias no preset e manter a definição pendente nas séries sem
  uma variante aprovada.
- Exibir as saídas e proteções disponíveis, como alvo, stop, trailing,
  break-even, parciais e saídas por sinal, tempo ou sessão. Permitir combinar
  regras compatíveis e conservar os parâmetros no preset salvo.
- Executar a combinação salva no **Strategy Tester** para o ativo, timeframe e
  janela escolhidos. Vincular o resultado à versão do Expert, à revisão do preset
  e aos parâmetros efetivamente recebidos pelo Tester.
- Aceitar a entrega quando o fluxo completo for conferido no Strategy Tester em
  DEMO, da escolha e reabertura do preset até o resultado. Conferir no livro de
  operações quais métodos foram aplicados quando houver evidência por operação.

<a id="roteiro-f19-pesquisa"></a>

### Pesquisa de sinais de abertura, padrões e gestão de ciclos — 20/11/2026

Os três pilares convergem em uma campanha por candidato: dados com sessão e disponibilidade conhecidas, sinal comparado a um controle e gestão com risco total equivalente. As ações abaixo detalham F13/F16/F19/F20. Os aceites corretivos prioritários da composição continuam no início deste roadmap. Acompanhar o estado de cada ficha no [painel de trabalho](PLANO_DE_TRABALHO.md#fila-f19-pesquisa) e executar pelo [plano detalhado](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md).

| Etapa | Ações previstas | Resultado que permite avançar |
|---|---|---|
| Dados e método | [F19-PESQ-01](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-01) qualificar sessão e ticks do WIN, [F19-PESQ-02](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-02) rastrear oportunidades e ciclos, [F19-PESQ-03](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-03) congelar teste e reserva. | Cobertura por pregão, denominador auditável, custos e comparação pré-registrada. |
| Abertura | [F19-PESQ-04](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-04) reconciliar ORB Python/MQL5, [F19-PESQ-05](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-05) isolar largura e distância, [F19-PESQ-06](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-06) comparar as saídas, [F19-PESQ-07](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-07) comparar entrada direta e pendente no Open Strike. | Veredito por variante com ganhos descartados, perdas evitadas e diferença líquida por sessão. |
| Price Action e zonas | [F19-PESQ-08](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-08) medir o primeiro reteste, [F19-PESQ-09](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-09) testar as definições de CHoCH H4, [F19-PESQ-10](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-10) validar zona, meio e expiração do FVG. | Eventos com relógio causal e diferença medida contra controles pareados. |
| Gestão de ciclos | [F19-PESQ-11](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-11) qualificar risco, estado e parciais das grades, [F19-PESQ-12](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-12) isolar reposição na piramidação, [F19-PESQ-13](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-13) congelar a âncora de Bollinger, [F19-PESQ-14](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-14) comparar lotes assimétricos. | Posição e caixa conciliados, pior perda e margem do conjunto sob exposição comparável. |
| Carteira e presets | [F19-PESQ-15](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-15) avaliar as duas pernas do hedge, [F19-PESQ-16](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-16) comparar o harmônico à vista por patrimônio, [F19-PESQ-17](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-17) qualificar Default, Manual, Defensivo, Fator de lucro e Ultra por candidato. | Pacote compatível com a revisão do Expert e decisão registrada, inclusive pesquisa inconclusiva ou reprovada. |

<a id="gradientes-no-laboratorio-e-no-hadouken"></a>

### Gradientes no Laboratório e no HADOUKEN

As campanhas operacionais de **Minha base** partem dos parâmetros efetivos
de cada Expert. Acrescente braços ao plano explicitamente e registre a
hipótese para combinar intervenções. A prévia conta os passes por ativo,
Expert, período e configuração, informa recusas, destino e teto de tentativas
e mostra o progresso do checkpoint. A revisão da cobertura local e a janela
do controle acompanham os braços pareados no preparo. A equivalência de fita
e execução nativas entre campanhas exige evidência do Tester.
[Configuração e estado](PLANO_DE_TRABALHO.md#campanha-operacional).

Na re-simulação, o Laboratório mostra as diferenças contra a entrada direta
e identifica a origem da fita, a precisão OHLC e as parciais suprimidas na
grade. O catálogo distingue as re-simulações e projeções dos métodos que o
Expert pode executar no Tester.

| Variante | Estado atual | Direcionamento |
|---|---|---|
| **Linear fixo** | Re-simulação no Laboratório e comparação com entrada direta no Ultra de pesquisa. A projeção pareada calcula o risco total e, com taxas declaradas, a margem de posição e pendentes. Executor e boleta já aceitam pendentes compatíveis. | Qualificar a gestão nativa da grade e do ciclo em T12.4 após o [contrato comum de risco](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-11). [Comparação existente](repasse/ULTRA_PRESET_20261124.md#entrada-direta-e-gradiente-linear-no-laboratório). |
| **Dinâmico por ATR** | Re-simulação com o ATR anterior à entrada e espaçamento fixado para o ciclo. | Qualificar a referência de volatilidade por instrumento e tratar a [âncora congelada](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-13) em estudo próprio. A reancoragem e a reposição nativas são verificadas em T12.5. |
| **Direcional** | Re-simulação de adições a favor do movimento. | Comparar piramidação simples e [piramidação com reposição](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-12), com a entrada direta como controle. |
| **Assimétrico** | Vetor explícito de lotes por nível planejado. | Comparar vetor uniforme e escalonado com o mesmo teto de perda e margem. [F19-PESQ-14](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-14). |
| **Harmônico à vista** | Projeção geométrica nominal na B3, com caixa, estoque e dois controles. | Qualificar o replay com liquidez, preenchimentos, calendário e ações corporativas. Comparar o patrimônio com compra única e aportes parcelados. [F19-PESQ-16](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-16). |

Cada estudo usa a especificação vigente do instrumento, pré-registra custos,
teto de risco, margem, métricas e janela de reserva. A passagem ao gerador
de presets exige conciliação nativa dos fills, volumes, proteções e pendentes
por modo de conta, além de avaliação econômica fora da amostra.
[Sequência e aceites](PLANO_DE_TRABALHO.md#gradientes-execucao-e-aceites).

As novas campanhas de preset conferem o recibo e os inputs do Expert. Ultra
e Ultra experimental mantêm a revisão e as observações por método na
carteira congelada. A confirmação da carteira exige os eventos que ainda
faltarem para comprovar aplicação. [Evidência por candidato](propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-17).

### Pesquisa futura — FRP, Fluxo Relativo do Preço

Registrar grupos de 3/4 indicadores correlacionados entre si e com movimento do preço,
com concordância direcional e possível utilidade no Expert. Coeficientes exemplificativos
0,60/0,70/0,80/0,90 serão estudados; não representam taxa de acerto ou segurança operacional.
[Conceito e etapas FRP-00–04](pesquisa/FRP_FLUXO_RELATIVO_PRECO.md).
**ESTUDO FUTURO/P3, após consolidação da base F13/F18.** Sem implementação ou fórmula
definitiva e sem bloquear F19/presets/Ultra; primeiro avaliar redundância e contribuição OOS.

### Pesquisa futura — Expert de força relativa entre moedas

**Backlog P3 · despriorizado.** Retomar após as prioridades vigentes, quando
houver histórico sincronizado para testar a hipótese no Laboratório.

- **Piloto proposto.** No EURUSD M15, medir o movimento das últimas quatro horas
  com barras fechadas. Sinalizar compra quando EUR ganhar força e USD perder
  força frente a pelo menos duas entre GBP, JPY e CHF. Inverter para venda.
  Emitir sinal ao entrar na condição e simular ordens somente em EURUSD.
- **Dados para retomada.** Qualificar a cobertura de EURUSD e GBPUSD e completar
  EURGBP, EURJPY, USDJPY, EURCHF e USDCHF na mesma fonte e janela. Exigir
  fechamentos sincronizados dos seis pares auxiliares para formar o sinal.
- **Critério para implementar.** Comparar com o momentum do próprio EURUSD
  sob a mesma gestão de saída, risco e custos. Congelar a regra antes da reserva
  inédita. Avançar ao Expert nativo se a cesta melhorar a expectativa líquida
  fora da amostra e acrescentar valor à carteira, inclusive nas sessões de perda
  dos Experts existentes.


## Fase 20 — Robustez da pesquisa, execução e ciclo de estratégias

**Todas as dezesseis sugestões da avaliação foram aceitas pelo proprietário em
2026-10-17. Entrega atual: documentação T20.0, sem implementação.**
F20 qualifica as frentes existentes, com mapa de cobertura Q01–Q16 e trinta fichas
T20.1–T20.30. Não cria outros backtester/store/ledger/registro de presets/executor/fila.
Cada extensão tem dono único e consome a base anterior integrada; o backlog A–J conserva
sua identidade. As 57 fichas F19 não foram renumeradas nem substituídas.

- [Requisitos, contratos, rastreabilidade e marcos](propostas/ROBUSTEZ_PESQUISA_EXECUCAO.md).
- [Fichas de implementação e verificação](propostas/PLANO_F20_ROBUSTEZ.md).
- [Prompt único para o agente executor](propostas/PROMPT_CONSOLIDADO_DESENVOLVIMENTO_MT5.md).
- [UI: requisitos atuais, refinamentos posteriores e experimento gráfico](propostas/UI_ORGANIZACAO_GRAFICOS_PRIORIDADES.md).

Ordem de investimento: referências de cálculo/patrimônio flutuante e dados identificáveis;
compatibilidade/margem/custos/paridade por evento; reprodução e protocolo de pesquisa;
percurso completo até preset validado/UI; acompanhamento/recuperação; carteira no segundo
momento. Recursos podem antecipar lotes pesados. Primeiro passo T19.1 se pendente; T20.1
estende seu mesmo mapa. Inventário já comprovado não é refeito.

T20.3 distingue drawdown patrimonial de saldo encerrado; T20.6 registra qualidade efetiva
e cobertura desconhecida de ticks; T20.12/13 controlam tentativas/reserva e revisam
critérios estatísticos sem prometer zero falso positivo ou uma ordenação universal de
Monte Carlo. T20.14/15 expõem compromissos e contribuição incremental, preservando as
categorias/objetivos F19. Pacotes e evidências T20.16/17 são versionados e invalidados
por dependência; aprovação não equivale a autorização operacional.

O piloto Manual T20.30 não espera Ultra, carteira, FRP ou todo o catálogo; não conclui
o piloto ampliado T19.35, que também exige seleção automática. Seleção automática só é
aceita com protocolo/registro qualificados, e alegação defensiva exige risco patrimonial
explicitado. T20.18–29 tratam acompanhamento, falhas, UI investigativa, recursos, módulos,
terceiros, restauração e release conforme o recorte e suas dependências.

Replay MT5 nativo continua aceito para QA operacional quando o ativo estiver fora de
pregão; rede/fill ao vivo mantêm prova DEMO própria quando necessária. Sem testes REAL.
FRP, agentes autônomos de criação/promoção, aprendizado por reforço, reotimização contínua,
alta frequência e expansão indiscriminada de indicadores permanecem posteriores/P3.

**Priorização da UI:** UI-A01–A10 entram em T19.30–34/T20.22/23 com seus serviços:
modos Analisar/Compor/Validar e comparar, contexto compacto, editor operacional por grupos,
gráfico principal, tabela/inspetor ligados, hierarquia visual, estados/seleção preservados
e adaptação/teclado/performance. A primeira tela de referência usa o percurso simples;
gráficos de sensibilidade, comparação e relações entram quando suas análises existirem.
T20.22 define o padrão de layout e T20.23 conecta inspeção temporal, sem ciclo de dependência.
Continuam Tkinter/ttk/Matplotlib. Densidade alternável e perfis completos de disposição
(UI-P01/P02) são refinamentos P2; Lightweight Charts (UI-X01) é experimento P3 não iniciado,
com futura prova comparável/decisão arquitetural. Nenhum desses itens futuros bloqueia
o aceite atual ou autoriza migração de tecnologia agora.

**Execução consolidada:** enviar somente o bloco do prompt único, sem concatenar os
antigos prompts F19/F20 ou mensagens do chat. Inclui Default/Manual nomeado/lotes/parciais,
Q01–Q16/UI e a retificação de validação: replay nativo pode concluir aceite funcional
histórico fora do pregão; só aspectos específicos de execução ao vivo ficam pendentes.
Prompts parciais mantêm seus caminhos como referências para o documento único.

## Marcos (cada marco = versão publicável)

| Marco | Versão | Critério de pronto |
|---|---|---|
| M0 — Instala sozinho | 0.2.0 | `install.bat` e `install.sh` concluem em máquinas limpas (checklist T0.3); CI verde |
| M1 — Base confiável | 0.3.0 | T1.1–T1.6 concluídas; reextrair o mesmo período não duplica nem falha; extração interrompida retoma de onde parou |
| M2 — Linux de verdade | 0.4.0 | T2.1–T2.5; extração M1 de 1 mês no Linux gera o mesmo resultado que no Windows (teste de paridade) |
| M3 — Sem cliques | 0.5.0 | T3.1–T3.3; `mt5x update` agendado via cron / Agendador de Tarefas mantém a base em dia |
| M4 — Manutenível | 0.6.0 | T4.1–T4.4; cobertura de testes ≥ 60% no núcleo (`database_manager`, `historical_extractor`, `mt5_backend`) |
| M5 — Escala | 1.0.0 | T5.1–T5.4; exportação Parquet, TimescaleDB opcional, ticks |
| M6 — SDK no host atual | 1.1.0 | T10.1–T10.8 concluídas e verificadas no Linux (Wine); um robô criado com `mt5x robots new` passa por `mt5x robots check` do zero |
| M7 — SDK publicado | 1.2.0 | M6 + T10.W (checklist do Windows cumprido) + T10.9 (pacote publicado) |

## Ordem recomendada de execução (uma tarefa = um PR)

1. T0.3 (validação manual dos instaladores; pode ser feita por um humano)
2. T1.1 → T1.5 → T1.4 → T1.2 → T1.3 → T1.6 → T1.7 → T1.8
3. T2.1 → T2.2 → T2.3 → T2.4 → T2.5 → T2.6
4. T4.3 (provedor falso; facilita testar as fases seguintes) → T4.1 → T4.2
5. T3.3 → T3.1 → T3.2 → T3.4
6. T4.4, T4.5
7. T5.x conforme a necessidade
8. F6 (T6.1 → T6.8) já concluída; novas estratégias seguem o roteiro em docs/estrategias.md ("Para desenvolvedores")
9. F7 (T7.1 → T7.2) já concluída; novos painéis entram em `mt5_extracao/ui/`
10. F8: T8.0 → T8.1 → T8.2 → T8.3 → T8.4 → T8.5 → T8.6 → T8.7 → T8.8 (T8.9 em paralelo depois da T8.5)
11. F9 (T9.1 → T9.3) já concluída
12. F10, em três trilhas que podem andar em paralelo (arquivos diferentes):
    - ciclo e qualidade: T10.1 → T10.4 → T10.5
    - lado MQL5: T10.2 → T10.3 → T10.6
    - superfície pública: T10.7 → T10.8 → T10.9 (a T10.9 só depois da T10.W)
    - opcionais, depois das trilhas: T10.10 (depende de T10.3 e T10.6) e T10.11 (depende de T10.4)
    - F11, pedida pelo dono do projeto antes da T10.11: T11.1 → T11.2 → T11.3 → T11.4
    - T10.W quando houver uma máquina Windows; até lá, cada tarefa acrescenta o que falta conferir ao
      checklist em [validacao_instaladores.md](validacao_instaladores.md)
13. F13 (MT5x Analytics), planejada: T13.1 → T13.2 → T13.3 → T13.4 só em Python, em paralelo com a F12; T13.5 → T13.6 → T13.7 → T13.8
    mexem no HADOUKEN e dependem da F12 (veja as dependências de cada tarefa)
14. F14 (plataforma modular), backlog: a ordem em dez etapas está em [propostas/README.md](propostas/README.md); começa pelas decisões e travas
    (etapa 0) e pelos dados (etapa 1, que é a F13)
15. F17 (modernização visual): T17.1 → T17.2 → T17.3 → T17.4 → T17.5; apresentação somente, sem alterar cálculos, contratos ou regras operacionais
16. F19, evolução pedida em 2026-10-17: T19.1 → contratos/dados → piloto manual → gestão temporal
    e geração defensiva/PF → catálogo completo e UI integrada. A ordem por capacidade e os
    gates entre repositórios estão no [plano F19](propostas/PLANO_F19_PILARES_PRESETS.md).
17. F20, qualificação transversal aceita em 2026-10-17: mapa T20.1 sobre T19.1 → cálculos/
    dados/fidelidade → protocolo/reprodução → percurso Manual com UI/replay → observação/
    recuperação; carteira posterior. Não esperar toda F19 para iniciar referências e
    recursos; seguir [as dependências por ficha](propostas/PLANO_F20_ROBUSTEZ.md).
18. Preparação de plataforma, registrada em 05/12/2026: PREP-INS-01 e PREP-AGN-01
    em paralelo quando não editarem o mesmo arquivo, depois PREP-ULT-01. As três
    estão no App desde 05/12/2026 e permaneceram atrás da fila P0 de 13/11/2026
    no arquivo ou no resultado que compartilharam.
    [Diagnóstico](propostas/DIAG_PLATAFORMA_ATIVO_AGENTE_20261205.md).
19. Combo dinâmico do Ultra, registrado em 05/12/2026 para implementação:
    onda 1, AGT-REG-01 e AGT-CUSTO-01 em paralelo quando os arquivos forem
    distintos; onda 2, AGT-FALHO-01; onda 3, AGT-PREG-01 e AGT-SAIDA-01 em
    paralelo entre si. Cada ID é uma PR. A fila P0 de 13/11/2026 continua na
    frente no arquivo ou no resultado compartilhado.
    [Proposta](propostas/COMBO_ULTRA_AGENTES_20261205.md).
20. Estudo do laboratório, registrado em 06/12/2026 como avaliação não
    definitiva. EST-LAB-01, EST-LAB-02 e EST-LAB-03 citam hipóteses. Não são
    ordem de implementação e não deslocam a fila P0 nem o aceite pendente do
    combo. Outro agente pode explorar as mesmas funções.
    [Estudo](propostas/ESTUDO_LAB_FILTRO_20261206.md).

As fases F1 e F2 são independentes e podem ser executadas em paralelo por
agentes diferentes, **desde que não editem os mesmos arquivos ao mesmo tempo**
(conflitos esperados: `mt5_connector.py`, `historical_extractor.py`).

## Fora do escopo (por ora)

- macOS: o pacote MetaTrader5 não existe e o Wine no macOS é instável. A arquitetura da ponte (F2) permitiria suportá-lo no futuro.
- Envio de ordens **pelo Python**: o código deste projeto nunca chama `order_send`. A partir da F8 o aplicativo
  instala, inicia, monitora e para robôs MQL5, e quem opera é o robô dentro do MT5, pela camada `Safety/` do
  HADOUKEN (veja [robos.md](robos.md)). Conta real fica desligada por padrão. O SDK (F10) não muda isso:
  ele ajuda a escrever o robô MQL5; o envio de ordens continua sendo só do robô.
- Tradução de código Python **livre** para MQL5: a T10.10 gera MQL5 só a partir de estratégias **declaradas**
  (indicadores e condições de um conjunto suportado). `gerar_sinais` escrito à mão continua sendo portado por quem
  desenvolve.
- Envio automático ao MQL5 Market e licenciamento: a T10.11 confere e empacota; o envio é feito pela pessoa, na
  área do vendedor do MQL5.com.
- Bases em nuvem gerenciadas (AWS RDS etc.): basta apontar T5.2 para o host.

**G19.6 — Lápis/coloração:** catálogo prioritário do extrator, séries reais e dependência MQL5 instalada/compilada pelo SDK. [Contrato e evidências](propostas/G19_6_LAPIS_COLORACAO.md). Indicadores múltiplos/agrupamento permanecem G19.7.

**G19.7 — Indicadores múltiplos:** dependência de séries revisada e compilada junto ao Expert, conservando bibliotecas anteriores. [Contrato](propostas/G19_7_INDICADORES_AGRUPADOS.md); composição e validação nativa em andamento.

**G19.8 — Distribuição:** composição identificada para o atalho habitual, com ativos gráficos, fingerprint manual e preservação do canal aceito/dados. [Procedimento e evidências](propostas/G19_8_DISTRIBUICAO.md). Validação final em andamento.
## Laboratório — extensão inicial solicitada em24/10/2026

**Atualização após o reteste:** implementação parcial, correções e expansões
pendentes conforme LAB-01…10 acima. T20.22-LAB1 acrescentou a exploração de séries
reais no Laboratório existente:
mesma estratégia entre TFs, preço/indicador, matriz direcional, defasagens e
cobertura, com CLI/SDK e ampliação por monitor. Acesso ao gerador Default/Manual
reutiliza os contratos operacionais; correlações não aplicam regras automaticamente.
[Contrato, inventário e próximas frentes](sdk/laboratorio_series.md).
Comparação financeira da mesma revisão de preset, inspetor temporal vinculado,
convergência dos catálogos nativo/histórico e gerador automático mantêm seus donos,
dependências e aceites próprios. O pilar de dados não é reimplementado nesta frente.


## Reconferência de composição em12/11/2026

Composição revisável na branch `codex/composicao-diagnostico-20261112`,
com as fontes publicadas PR293–300,303–307. Estado, owners, SHAs, evidências
e próximos passos estão na fila de [continuidade](../CONTINUAR_AQUI.md). Prévia identificada
pelo manifesto e com retorno preservado. Integração financeira, Windows físico,
OAuth real, entrada física e observação prolongada conservam aceites próprios.
