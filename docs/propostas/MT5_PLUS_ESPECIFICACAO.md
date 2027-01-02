# MT5 Plus — especificação do centro de controle

**Registro:** 07/12/2026, a pedido do proprietário. **Estado:** especificação e planejamento.
Nada aqui foi implementado por causa deste documento. Cada requisito começa em `PROPOSTO` e só muda
de estado com evidência verificável, como no restante do [roadmap](../ROADMAP.md).

**Vínculo com o plano existente.** Este documento é a realização do marco já registrado de
"avaliação da arquitetura gráfica" ([LAB-10, LAB-05/06, T20.22/23](LAB_SUPER_ATR_PENDENCIAS_20261024.md#prioridade-e-sequência-solicitadas)),
do "configurador guiado" (LAB-09) e do "dashboard consolidado"
([DASH](../../mt5_extracao/dashboard/PROMPT_DASHBOARD.md)). Não cria fila concorrente: os IDs `MP-*`
abaixo são requisitos e marcos do produto; as correções P0 de 13/11/2026 continuam na frente sempre
que o mesmo arquivo ou o mesmo resultado for tocado (decisão D1).

**Referência externa.** Vídeo público de demonstração de um painel comercial para MT5
(`youtube.com/watch?v=VFXgbDGnL7g`), transcrito por outro agente a pedido do proprietário. Ele serve
como inventário de capacidades e de pontos de atrito. O MT5 Plus não copia nome, marca, layout
nem identidade visual daquele produto; usa a própria identidade e os contratos deste projeto.

**Revisão técnica.** Um parecer de 07/12/2026 sobre esta especificação foi conferido no código e
incorporado na [seção 18.1](#181-revisão-técnica-implementação-do-código-e-das-ações). Ele acrescenta
Profit Pro e BlackArrow como segunda referência, por edição e feed (18.1.9), e reordena a F0.

---

## Sumário

1. [Visão e objetivos](#1-visão-e-objetivos)
2. [O que já existe e não pode ser perdido](#2-o-que-já-existe-e-não-pode-ser-perdido)
3. [Invariantes do projeto que o MT5 Plus herda](#3-invariantes-do-projeto-que-o-mt5-plus-herda)
4. [Análise de lacunas: referência × MT5X atual](#4-análise-de-lacunas-referência--mt5x-atual)
5. [Arquitetura alvo](#5-arquitetura-alvo)
6. [Contrato de execução: planos de posição](#6-contrato-de-execução-planos-de-posição)
7. [Extensibilidade: manifesto de capacidades](#7-extensibilidade-manifesto-de-capacidades)
8. [Operação dos robôs](#8-operação-dos-robôs)
9. [Fluxo de dados em tempo real](#9-fluxo-de-dados-em-tempo-real)
10. [Modelo de dados](#10-modelo-de-dados)
11. [Arquitetura de informação e telas](#11-arquitetura-de-informação-e-telas)
12. [Catálogo de requisitos funcionais](#12-catálogo-de-requisitos-funcionais)
13. [Requisitos não funcionais e orçamentos](#13-requisitos-não-funcionais-e-orçamentos)
14. [Definições de métricas](#14-definições-de-métricas)
15. [Stack tecnológica e decisões de arquitetura](#15-stack-tecnológica-e-decisões-de-arquitetura)
16. [Estrutura no repositório](#16-estrutura-no-repositório)
17. [Migração a partir do Tkinter](#17-migração-a-partir-do-tkinter)
18. [Fases, entregas e aceites](#18-fases-entregas-e-aceites)
19. [Estratégia de verificação](#19-estratégia-de-verificação)
20. [Riscos](#20-riscos)
21. [Decisões pendentes do proprietário](#21-decisões-pendentes-do-proprietário)
22. [Glossário](#22-glossário)

---

## 1. Visão e objetivos

O MT5X nasceu como extrator de dados do MetaTrader 5 e cresceu em quatro pilares: **Dados**
(extração, qualidade, base), **Estratégias** (catálogo, presets, HADOUKEN), **Operacional**
(execução dos Experts com a biblioteca Safety) e **Laboratório** (pesquisa, campanhas, validação
temporal, Ultra). A interface Tkinter acompanhou esse crescimento, mas não oferece a fluidez, a
densidade visual nem a interação em tempo real necessárias para operar.

**MT5 Plus** é o nome do produto reformulado: um centro de controle único, rápido e organizado,
que reúne tudo o que a interface atual faz e acrescenta operação manual assistida, analytics da
conta em tempo real, gráfico interativo e gestão de várias instâncias do MT5.

### 1.1 Objetivos mensuráveis

| ID | Objetivo | Medida de sucesso |
|---|---|---|
| OBJ-1 | Paridade funcional | Toda ação alcançável hoje no Tkinter, na CLI de uso interativo e nos painéis HTML tem caminho no MT5 Plus (matriz da seção 17.2 100% verde) |
| OBJ-2 | Fluidez | Orçamentos da seção 13.1 atendidos no host Jupiter e em um Windows real |
| OBJ-3 | Operar com segurança | Ordens manuais passam pelo mesmo executor com Safety dos Experts, com intenção durável, auditoria e reconciliação; zero ordem enviada sem trava |
| OBJ-4 | Números fiéis | Resultado, custos e métricas da tela batem com o histórico do MT5 (conferência da seção 14.4) |
| OBJ-5 | Um só lugar | Laboratório, backtests, robôs, dados, operação e analytics acessíveis no mesmo app, com contexto compartilhado (instância, ativo, período, carteira) |
| OBJ-6 | Extensível | Método novo (gradiente, saída, filtro, agente) entra pelo manifesto sem tela nova nem mudança do contrato do executor (seção 7), verificado no CI |
| OBJ-7 | Robôs sob controle | Iniciar, pausar, zerar, parar e acompanhar cada robô de cada instância pelo MT5 Plus, sem reiniciar o terminal e com as travas existentes (seção 8) |

### 1.2 Fora do escopo

- Licenciamento comercial, chave por máquina e período de teste. O produto é de uso do
  proprietário; reabrir só por decisão explícita (D8).
- Acesso remoto pela internet, nuvem própria ou multiusuário (D6).
- Substituir o MT5 como roteador de ordens. O MT5 continua sendo a ponte com a corretora.
- Alterar critérios estatísticos, custos ou regras de integridade para melhorar números.

---

## 2. O que já existe e não pode ser perdido

Inventário do checkout `tarefa/pilar-operacional-evidencia-presets` em 07/12/2026 (`831f8ba`).
Fonte: [arquitetura](../arquitetura.md), código em `mt5_extracao/`.

| Pilar | Capacidade atual | Onde está |
|---|---|---|
| Acesso ao MT5 | Backend único do pacote `MetaTrader5`; no Linux, ponte RPyC somente leitura para o MT5 no Wine | `mt5_backend.py`, `mt5_connector.py`, `scripts/mt5_bridge_server.py` |
| Instalação | Instaladores idempotentes Windows/Linux, `doctor`, localização do terminal | `bootstrap/`, `install.*`, `scripts/install/` |
| Dados | Extração em blocos com retomada, atualização incremental, ticks, book, qualidade, resample, B3 e cripto públicos, exportação CSV/Excel/Parquet/DuckDB, SQLite/PostgreSQL | `historical_extractor.py`, `tick_extractor.py`, `book_collector.py`, `data_quality.py`, `resample.py`, `b3_public.py`, `data_exporter.py`, `database_manager.py` |
| Instrumentos | Dossiê do instrumento (sessão, filling, margem, moedas, vencimento, rolagem) | `instrument_dossier.py` |
| Analytics de mercado | Feature store, regimes, perfis de volume, sessão, padrões causais, Super ATR, FVG, CHoCH, ORB, relações | `analytics/` |
| Estratégias | 12 estratégias Python no `REGISTRY`, backtester com custos, validação (walk-forward, robustez, Monte Carlo), triagem A/B/C | `strategies/` |
| Presets | Default, Manual, Defensivo, Maximalista, Ultra; compilador e protocolo | `presets/`, `composition/` |
| Robôs | Catálogo MQL5, contrato v1/v2, perfil do agente, bateria de segurança, pipeline, paridade, Strategy Tester, demo com travas, PARAR TUDO | `robots/` |
| Laboratório | Campanhas, heatmaps, comparação, carteira de campeões, curadoria, Ultra, trajetórias, risco | `laboratory/` |
| Analytics de operações | Ledger, MFE/MAE, ciclos, trajetórias, execução simulada, calendário com exportador MQL5 | `trade_analytics/` |
| Estudo no gráfico | Séries, snapshots e automação de gráficos nativos do MT5 | `chart_study/`, `automation/` |
| Recursos | Backup no Drive cifrado, armazenamento, higiene, guarda | `resources/` |
| Interface | Tkinter: Ativos, Minha base (Jornada do ativo), Análise, Robôs, Laboratório, Recursos, Atividade; menus Arquivo/Exibir/Estratégias/Ajuda | `ui_manager.py`, `ui/` (cerca de 40 módulos) |
| Painéis HTML | Painel vivo com ações (loopback, chave por sessão, catálogo fechado de ações); Dashboard Flask somente leitura | `robots/panel_server.py`, `dashboard/` |
| CLI | `mt5x` com dados, estratégias, robôs, laboratório, trades | `cli.py` |
| MQL5 | HADOUKEN (Experts, painel manual `HDK_HADOUKEN_Painel`, AccountGuardian) e Safety (`HDK_SafeExecutor`, `HDK_RiskGuard`, `HDK_PortfolioRiskGuard`) | `repos/hadouken`, `repos/safety` |
| Testes | 474 arquivos de teste, `FakeMT5`, CI Linux e Windows | `tests/`, `.github/` |

**Conclusão:** o MT5 Plus é sobretudo uma nova camada de apresentação e de serviço em tempo real
sobre motores maduros. A maior parte do valor já está nos serviços; o trabalho novo concentra-se em
API, streaming, gráfico, boleta, coletor residente e no executor MQL5 de ordens manuais.

---

## 3. Invariantes do projeto que o MT5 Plus herda

Estas regras vêm do [AGENTS.md](../../AGENTS.md) e da política do proprietário. Valem para todo
requisito deste documento.

| ID | Invariante | Consequência no MT5 Plus |
|---|---|---|
| INV-1 | **O Python nunca envia ordens** (`tests/test_no_order_send.py`) | A boleta grava uma *intenção*; quem envia é um executor MQL5 sobre a Safety (seção 6) |
| INV-2 | `MetaTrader5` só é importado em `mt5_backend.py` | A API e o coletor usam o backend existente |
| INV-3 | A ponte Linux é restrita a funções de leitura | Nenhuma função de ordem entra na ponte |
| INV-4 | Integridade dos resultados: o número é o que o código fará na conta | Telas mostram custos, amostra, fase (procura/validação/reserva) e o ruim com o mesmo destaque |
| INV-5 | Conta real desligada de fábrica; liberação por T8.8 | Boleta opera DEMO até as travas T8.8 serem cumpridas (D3) |
| INV-6 | Schema aditivo; bases antigas continuam abrindo | Tabelas novas com prefixo `_mt5p_`; nada é renomeado |
| INV-7 | Segredos só no `.env` | Nenhuma senha na API, nos logs ou no frontend |
| INV-8 | Windows e Linux de primeira classe | Toda fase valida Linux (Wine) e registra a pendência Windows real |
| INV-9 | Uma fonte de verdade por cálculo | O frontend não recalcula indicadores, métricas ou custos; recebe valores dos serviços |
| INV-10 | Recursos do host | Coletor, API e app respeitam orçamento de RAM/CPU (seção 13.3) |

---

## 4. Análise de lacunas: referência × MT5X atual

Legenda: **Tem** = existe e é reutilizável; **Parcial** = existe motor, falta interface ou tempo
real; **Falta** = capacidade nova. "Ref." aponta a seção da transcrição do vídeo.

### 4.1 Gestão e infraestrutura

| Capacidade da referência | Ref. | MT5X | Lacuna e direção |
|---|---|---|---|
| Detecção automática do terminal | §1, 01:55 | **Tem** (`bootstrap/mt5_locator.py`) | Expor no assistente de primeira execução |
| Várias instâncias (corretoras) com nome amigável | §1, 13:12 | **Falta** | Hoje há um terminal por config. Criar cadastro de instâncias, um worker de leitura por terminal e uma ponte por prefixo/porta no Linux (MP-INS) |
| Coletor residente segundo a segundo | §1, 08:55 | **Falta** | Novo daemon com retenção e pausa global/por instância (MP-COL) |
| Persistência local, backup e importação | §1, 15:13 | **Parcial** (ledger, Drive cifrado) | Juntar histórico de deals por instância e exportar/importar pacote local (MP-BKP) |
| Rótulo por Magic Number | §1, 10:46 | **Parcial** (catálogo conhece magic dos robôs próprios) | Tabela de rótulos para qualquer magic, inclusive de robôs de terceiros (MP-TAG) |
| Custos por mercado (fixo por contrato ou percentual) | §1, 12:25 | **Parcial** (`[STRATEGY]`, especificações) | Estender a fonte de custos existente; não criar outra (MP-CST) |
| Licença por máquina | §1, 15:36 | — | Fora do escopo (D8) |

### 4.2 Organização

| Capacidade | Ref. | MT5X | Lacuna e direção |
|---|---|---|---|
| Carteiras por instância (nome, cor, capital inicial) | §2, 17:17 | **Falta** para operação manual; carteira de campeões existe no Laboratório | Carteira operacional com magic próprio (MP-CAR). Não confundir com a carteira de campeões |
| Carimbo na ordem (magic + comentário) | §2, 19:29 | **Tem** o padrão nos Experts | Executor manual usa faixa de magic reservada e comentário `MT5P:<carteira>` (seção 6.6) |
| Biblioteca de presets OCO/BE/trailing | §2, 21:38 | **Falta** para ordens manuais; presets de Expert existem | Presets de plano de posição, de qualquer método, separados dos presets de estratégia (MP-POR) |
| Configurações em seções | §2, 15:13 | **Parcial** (`ui/settings.py`) | Tela de Configurações com seções da seção 11.12 |

### 4.3 Execução

| Capacidade | Ref. | MT5X | Lacuna e direção |
|---|---|---|---|
| Boleta: comprar/vender a mercado, zerar, pendentes | §3, 19:23 | **Parcial** (painel MQL5 `HDK_HADOUKEN_Painel` dentro do MT5) | Boleta no MT5 Plus → intenção → executor MQL5 (MP-BOL) |
| Retorno imediato (aceita/recusada) | §3 | **Parcial** (`HDK_ExecutionResult`) | Eventos de intenção transmitidos à UI (seção 6.4) |
| Shift+clique no gráfico para ordem limite/stop | §3, 19:00 | **Falta** | MP-CHT-T |
| OCO com até 5 saídas parciais | §3, 20:17 | **Parcial** (T19.57 parciais nos Experts) | Caso particular do plano de posição (seção 6.5), reutilizando o contrato de parciais (MP-OCO) |
| BE e trailing independentes por parcial | §3, 21:52 | **Parcial** (gestão nos Experts) | Regras por perna no executor (MP-OCO) |
| Gradientes (linear, dinâmico, direcional, vetor de lotes, harmônico) | — (não está na referência) | **Parcial**: re-simulação e projeção no Laboratório; nenhum Expert nativo envia os níveis | Planos de várias entradas com envelope de risco do conjunto, pelo manifesto (seções 6.5 e 7; MP-PLN) |
| Travas pré-envio (lote × parciais, 1ª ordem real) | §3, 19:14 | **Parcial** (Safety, travas demo) | Validação na UI **e** no executor (MP-BOL-07..10) |
| Arrastar ordens, SL e alvos no gráfico | §3, 23:55 | **Falta** | MP-CHT-T |

### 4.4 Analytics e visualização

| Capacidade | Ref. | MT5X | Lacuna e direção |
|---|---|---|---|
| Curva de patrimônio intradiária (segundo a segundo) | §4A, 03:14 | **Falta** (depende do coletor) | MP-PERF-01 |
| Curva consolidada × comparação por robô | §4A, 04:37 | **Parcial** (curvas no Laboratório para backtests) | Mesma visão para a conta real/demo (MP-PERF-02) |
| Resultado diário e taxa de acerto | §4A, 03:23 | **Parcial** (`trade_analytics`) | MP-PERF-03 |
| Cards de status (melhor/pior robô, abertas, pendentes) | §4A, 05:46 | **Falta** ao vivo | MP-PERF-04 |
| Ranking ordenável, colunas, tela cheia, CSV | §4A, 06:01 | **Parcial** (tabelas Tk) | MP-PERF-05 |
| Lucro × prejuízo e matriz estatística | §4A, 06:49 | **Parcial** (`trade_analytics/stats.py`, `profit_factor.py`) | MP-PERF-06 |
| MFE/MAE por operação e conferência no formato MT5 | §4A, 07:35 | **Tem** MFE/MAE (`trade_analytics`) | Tabela + conferência (MP-PERF-07/08) |
| Calendário mensal/anual com detalhe por dia | §4A, 09:25 | **Falta** (`trade_analytics/calendar` é o calendário econômico) | MP-CAL, com as definições da 18.1.7 |
| TF por digitação, Renko | §4B, 24:49 | **Parcial** (Renko proposto em T19.41) | Renko só após o contrato T19.41 (MP-CHT-05) |
| Indicadores no gráfico | §4B, 25:44 | **Tem** registro de indicadores (atenção a IND-CCI-01) | Indicadores vêm do registro Python, não de código JS (INV-9) |
| Ferramentas de desenho, modo cruz | §4B, 27:07 | **Parcial** (`HDK_StudyPencil`, `chart_study`) | MP-CHT-D |

### 4.5 Atritos da referência que o MT5 Plus deve evitar

| Atrito observado | Ref. | Requisito de resposta |
|---|---|---|
| "Pensando" ao filtrar muitos robôs | §5, 04:08 | Agregados pré-calculados e incrementais; meta de 300 ms para refiltro (NFR-P6) |
| Arraste exige segurar antes de soltar | §5, 23:55 | Arraste imediato com linha fantasma, preço com *snap* ao tick e confirmação ao soltar (MP-CHT-T-04) |
| Troca de corretora pelo seletor do cabeçalho | §5, 32:08 | Visões multi-instância e boleta presa à instância do gráfico; cor e rótulo da instância em toda tela operacional (MP-INS-06) |
| Digitar número muda TF e pode colidir com campos | §5 | Atalho só com o gráfico em foco, com sobreposição visível do valor digitado e Esc para cancelar (MP-CHT-03) |

### 4.6 O que é "Plus" (além da referência)

| ID | Capacidade | Por que |
|---|---|---|
| PLUS-1 | Laboratório, backtests, campanhas, Ultra e robôs no mesmo app | Já existe no MT5X; a referência não tem |
| PLUS-2 | Painel de risco ao vivo: exposição por ativo/carteira, limite diário, margem, distância ao stop global | Safety já calcula; falta mostrar |
| PLUS-3 | Trilha de auditoria da ordem: intenção → pedido → resposta → fills → posição | Integridade e diagnóstico (LAB-08) |
| PLUS-4 | Divergência projeção × MT5 com causa medida | Regra de integridade INV-4 |
| PLUS-5 | Selos de integridade: amostra, fase, custos incluídos, cobertura | Evita leitura otimista |
| PLUS-6 | Layouts salvos, painéis acopláveis, várias janelas e monitores | Fluidez |
| PLUS-7 | Paleta de comandos (Ctrl+K) e atalhos configuráveis | Velocidade |
| PLUS-8 | Alertas (preço, indicador, eventos de robô, travas) com notificação do sistema | `notify.py` existente |
| PLUS-9 | Diário de operações: notas e etiquetas por trade | `laboratory/annotations.py` |
| PLUS-10 | Replay do dia no gráfico, a partir de ticks gravados | Estudo e revisão |
| PLUS-11 | Dossiê de ativo ou robô (narrativa DASH) | Plano DASH existente |
| PLUS-12 | PARAR TUDO sempre visível, por instância e global | `HDK_KILL.txt` existente |

---

## 5. Arquitetura alvo

### 5.1 Visão geral

```mermaid
graph LR
    subgraph Cliente["Cliente (MT5 Plus)"]
        SHELL["Shell desktop<br/>(janelas, bandeja, atalhos)"]
        WEB["Frontend web<br/>TypeScript + React"]
    end

    subgraph Local["Serviço local (Python)"]
        API["API MT5 Plus<br/>HTTP + WebSocket, 127.0.0.1"]
        SVC["Serviços existentes<br/>services · analytics · laboratory · robots · trade_analytics"]
        BUS["Barramento interno<br/>(eventos por tópico)"]
        JOBS["Fila de trabalhos<br/>(runner existente)"]
    end

    subgraph Daemon["Coletor residente"]
        COL["Coletor por instância<br/>conta · posições · deals · patrimônio"]
    end

    subgraph Dados["Armazenamento"]
        DB[("SQLite/PostgreSQL<br/>base existente + _mt5p_*")]
    end

    subgraph MT5["Cada instância MT5"]
        TERM["terminal64.exe"]
        GW["Executor MT5 Plus (MQL5)<br/>sobre HDK_SafeExecutor"]
        EA["Experts HADOUKEN"]
    end

    SHELL --- WEB
    WEB <-->|HTTP/WS + chave de sessão| API
    API --> SVC
    API --> BUS
    API --> JOBS
    SVC --> DB
    COL --> DB
    COL --> BUS
    COL -->|leitura: mt5_backend / ponte| TERM
    API -->|intenções| CMD[["Canal de comandos<br/>(arquivo comum ou socket)"]]
    CMD --> GW
    GW -->|eventos de execução| EVT[["Canal de eventos"]]
    EVT --> COL
    GW --> TERM
    EA --> TERM
```

### 5.2 Componentes

| Componente | Responsabilidade | Não faz |
|---|---|---|
| **Shell desktop** | Janela principal, janelas destacadas, bandeja, início com o sistema (opcional), atalhos globais, ciclo de vida da API | Lógica de negócio |
| **Frontend** | Renderização, interação, estado de tela, cache de visualização | Cálculo financeiro, indicadores, custos (INV-9) |
| **API MT5 Plus** | Contratos tipados, autenticação de sessão, consultas, comandos, streaming, orquestração de trabalhos | Enviar ordens (INV-1) |
| **Serviços existentes** | Todos os cálculos atuais | Conhecer HTTP |
| **Coletor residente** | Ler cada instância (conta, posições, ordens, deals, patrimônio), gravar e publicar eventos; ingerir eventos do executor | Decidir ou enviar ordens |
| **Manifesto de capacidades** | Projetar os registros de métodos existentes num catálogo único com parâmetros, estágio, capacidades e primitivas visuais (seção 7) | Calcular ou validar com autoridade; isso fica nos serviços |
| **Executor MT5 Plus (MQL5)** | Ler intenções, validar com Safety, executar planos de posição por primitivas e manipuladores versionados, emitir eventos | Aceitar comando sem chave/conta/servidor corretos ou plano sem manipulador da versão |
| **Canais** | Transporte de intenções e eventos com envelope versionado | — |

### 5.3 Princípios

1. **Serviços primeiro.** Cada tela consome uma operação da API, que chama um serviço existente.
   Capacidade nova nasce no serviço, com teste, antes de ganhar tela (LAB-10: "todas as capacidades
   por serviço/SDK/CLI e UI cliente").
2. **UI descartável, proteção residente.** Fechar o app não afeta posições, stops, parciais, BE,
   trailing ou PARAR TUDO. A gestão vive no executor MQL5.
3. **Leitura e escrita separadas.** Consultas e streaming pelo coletor/backend; escrita na conta
   só pelo executor.
4. **Estado observado vence estado presumido.** A tela mostra o que o MT5 confirmou; intenções
   pendentes aparecem como pendentes.
5. **Um servidor local.** A API absorve o Dashboard Flask e o painel vivo (seção 17.3); nada de três
   servidores concorrentes.

---

## 6. Contrato de execução: planos de posição

### 6.1 Por que um executor MQL5

O invariante INV-1 proíbe `order_send` no Python, e a ponte Linux só lê. Além disso, gestão de
parciais, BE e trailing precisa continuar quando a interface fecha ou cai. Um Expert (ou Serviço
MQL5, a confirmar no spike S4) dentro de cada terminal, construído sobre `HDK_SafeExecutor` e
`HDK_RiskGuard`, cumpre os dois requisitos e reaproveita a Safety já auditada.

### 6.2 Ciclo de vida da intenção

```mermaid
stateDiagram-v2
    [*] --> CRIADA: boleta/gráfico
    CRIADA --> RECUSADA_UI: validação local falhou
    CRIADA --> GRAVADA: persistida em _mt5p_intents
    GRAVADA --> ENTREGUE: publicada no canal
    ENTREGUE --> RECUSADA_SAFETY: trava Safety
    ENTREGUE --> EXPIRADA: prazo de validade vencido
    ENTREGUE --> ENVIADA: OrderSend chamado
    ENVIADA --> ACEITA: retcode de sucesso
    ENVIADA --> RECUSADA_CORRETORA: retcode de recusa
    ENVIADA --> INCERTA: sem resposta / contraditória
    INCERTA --> ACEITA: reconciliação encontrou ordem/deal
    INCERTA --> RECUSADA_CORRETORA: evidência conclusiva de recusa
    ACEITA --> PARCIAL: fill parcial
    ACEITA --> EXECUTADA: fill total
    PARCIAL --> EXECUTADA
    ACEITA --> CANCELADA
    EXECUTADA --> [*]
```

Regras:

- **Idempotência.** Cada intenção tem `intent_id` (UUID) e `seq` monotônico por instância. O
  executor grava os IDs processados; reentrega não gera segunda ordem.
- **Validade.** `expires_at` curto (padrão 5 s para mercado, configurável). Intenção vencida não é
  enviada, mesmo se chegar depois.
- **Vínculo.** Cada intenção traz `login`, `server`, `instance_id` e `chave_da_sessão`. O executor
  recusa divergência (mesma regra da Safety 1.12 para troca de conta/servidor).
- **Resultado incerto** é estado próprio (E14-EXEC-01). A UI nunca o mostra como sucesso. Ausência
  numa leitura de histórico não é evidência conclusiva: INCERTA persiste e nunca autoriza novo envio
  automático (18.1.5).
- **Reinício.** Ao subir, o executor reconcilia intenções `ENTREGUE/ENVIADA/INCERTA` com ordens,
  deals e posições antes de aceitar novas.

### 6.3 Tipos de intenção

Toda ordem manual é um **plano de posição** (6.5). Uma compra simples a mercado é o plano mais
curto: uma perna de entrada, sem saídas. A OCO, os gradientes e qualquer método futuro usam o mesmo
envelope; o que muda é o método declarado e as pernas.

| Tipo | Campos principais |
|---|---|
| `plan.submit` | plano completo (6.5.1): método e versão, símbolo, lado, âncora, pernas, regras, envelope de risco, carteira, validade |
| `plan.modify` | `plan_id`, `leg_id` ou regra, novo valor, versão observada do plano (recusa se a versão mudou) |
| `plan.cancel` | `plan_id` ou `leg_id`; pernas de entrada ainda não executadas são canceladas; posição existente fica com a proteção vigente |
| `plan.close` | `plan_id`: cancela pendentes do plano e encerra o volume aberto do plano |
| `modify` | ticket avulso (ordem ou posição fora de plano): preço, SL, TP |
| `cancel` | ticket(s) avulsos |
| `flatten` | escopo: posição, símbolo, carteira, instância |
| `cancel_all` | escopo: símbolo, carteira, instância |
| `kill` | instância ou global (grava o PARAR TUDO existente e cancela pendentes do escopo) |
| `attach_protection` | posição sem plano: cria SL/TP ou adota um plano de saída |
| `robot.*` | start, pause, resume, flatten, stop, kill, status de uma implantação (seção 8.5) |

### 6.4 Eventos emitidos pelo executor

`intent.received`, `intent.rejected{motivo, trava}`, `plan.armed`, `plan.leg_armed`,
`plan.leg_filled{volume, preço}`, `plan.rule_applied{regra, antes, depois}`, `plan.envelope_breach`,
`plan.closed{motivo}`, `order.sent{request}`, `order.result{retcode, order, deal?}`,
`order.uncertain`, `fill{deal, volume, price, commission, fee}`, `position.closed`,
`guard.triggered{trava}`, `kill.applied`, `heartbeat{t, seq_processado, saúde}`. Todos com
`instance_id`, `intent_id` e `plan_id`/`leg_id` quando houver, relógio do servidor e relógio local.

### 6.5 Planos de posição

#### 6.5.1 Estrutura

| Campo | Conteúdo |
|---|---|
| `plan_id`, `method`, `method_version` | Identidade; o método vem do manifesto de capacidades (seção 7) |
| `instance_id`, `symbol`, `side`, `portfolio_id` | Vínculo |
| `anchor` | Referência congelada no armamento: preço de entrada, horário, valor de ATR ou outro dado de mercado declarado pelo método, com o instante em que ficou disponível |
| `entry_legs[]` | Pernas de entrada |
| `exit_legs[]` | Pernas de saída (alvos parciais, saídas por tempo, sessão ou sinal) |
| `protections[]` | Stop por perna ou do conjunto, BE, trailing, stop guiado |
| `rules[]` | Regras reativas declaradas pelo método (reposição, reancoragem, adição a favor) |
| `risk_envelope` | Perda máxima do conjunto, margem máxima, volume máximo, número máximo de níveis, prazo do ciclo |
| `validity` | Expiração das entradas não executadas e do ciclo |
| `origin` | Manual (boleta/gráfico), preset de plano ou Expert |

Cada perna tem `leg_id`, papel (entrada ou saída), regra de preço (mercado, preço absoluto ou
deslocamento da âncora em pontos, ticks, ATR ou R), volume (absoluto, percentual ou posição num
vetor de lotes), gatilho (imediato, após o fill de outra perna, após uma condição declarada),
grupo OCO opcional e expiração.

#### 6.5.2 Primitivas do executor

O executor não conhece "gradiente harmônico" nem "OCO de 5 saídas". Ele executa primitivas:
enviar a mercado, colocar pendente, modificar preço/SL/TP, cancelar, encerrar volume parcial,
mover o stop do conjunto, armar ou desarmar uma perna por evento e encerrar o ciclo. Cada método
é traduzido para essas primitivas. Um método novo que caiba nelas não muda o executor nem o
contrato.

#### 6.5.3 Métodos estáticos e reativos

| Classe | Definição | Onde a lógica vive | Exemplos |
|---|---|---|---|
| **Estático** | Todo o plano é conhecido no armamento; depois só reage a fills e preços já declarados | Um **compilador de plano** por método, no serviço Python, o mesmo usado pela re-simulação do Laboratório. O executor recebe as pernas prontas | OCO com parciais, gradiente linear fixo, vetor de lotes, gradiente dinâmico com ATR congelado na entrada |
| **Reativo** | O plano muda depois da entrada em função do mercado | Um **manipulador nativo MQL5** registrado com a mesma chave e versão do método, com teste de paridade contra o motor Python | Trailing, BE, reposição na piramidação, reancoragem, direcional com stop móvel do conjunto |

Sem manipulador nativo qualificado, um método reativo fica em "somente pesquisa" e não aparece na
boleta (seção 7.4). Para os Experts, a composição nativa do HADOUKEN continua dona do cálculo; a
paridade entre o compilador Python e a composição nativa é teste obrigatório.

#### 6.5.4 Envelope de risco do conjunto

- Antes de armar, o serviço de risco calcula o pior caso do plano inteiro: todas as entradas
  executadas e todas as proteções atingidas, com custos e margem de posição e pendentes.
- A Safety (`HDK_RiskGuard`, `HDK_PortfolioRiskGuard`) valida o envelope contra os limites da
  carteira e da conta. Excedeu, o plano é recusado com o valor e o limite.
- O executor acompanha o envelope durante o ciclo e emite `plan.envelope_breach` antes de
  qualquer ação que o ultrapasse.
- **Preço médio.** A Safety bloqueia hoje o aumento de posição perdedora. Gradientes contra o
  movimento só entram com a política de grade qualificada que declara o teto de perda do conjunto
  ([F19-PESQ-11](PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-11), T12.4, T12.5). Martingale e
  recuperações marcadas como estudo nunca saem do Laboratório.

#### 6.5.5 Contas hedging, netting e exchange

- **Hedging.** Cada perna de entrada pode virar posição própria; saídas por posição.
- **Netting/exchange (B3).** As pernas se fundem numa posição única. O executor mantém a **posse
  virtual** de cada perna (quanto volume e a que preço pertence a cada uma) para aplicar saídas,
  BE e trailing por perna. Saídas parciais viram ordens limite opostas; o stop do conjunto é
  reajustado a cada fill. Há corrida entre fill de alvo, fill de nova entrada e disparo do stop, e a
  ordem de chegada de `OnTradeTransaction` não é garantida: o executor reconcilia pelo estado
  (posições, ordens e deals) depois de cada evento, e posse ambígua bloqueia ação automática. A
  primeira qualificação em B3 é a de ordem simples (18.1.5).
- **Dependência crítica:** a Safety bloqueia hoje netting/exchange sem qualificação (E14-SCOPE-01,
  E14-EXEC-01). Planos com mais de uma perna em B3 só entram depois dessa qualificação.

#### 6.5.6 Distribuição de volume

Validada na UI (prévia) e no executor (autoridade):

- Percentuais: `volume_i = arredondar_para_baixo(V × p_i, volume_step)`; a última perna de saída
  recebe o saldo `V − Σ volume_1..N−1`.
- Vetor de lotes: cada valor precisa ser múltiplo de `volume_step` e ≥ `volume_min`.
- Recusa se qualquer perna ficar abaixo de `volume_min`, se o volume total exceder o envelope ou
  `volume_max` do símbolo, ou se o saldo não for múltiplo de `volume_step`. A mensagem diz o menor
  e o maior volume viáveis para o plano.

#### 6.5.7 Planos previstos

| Método | Entradas | Saídas e proteções | Classe | Estado atual no MT5X |
|---|---|---|---|---|
| Ordem simples | 1 (mercado ou pendente) | SL/TP opcionais | Estático | Executor e boleta a construir |
| OCO com até 5 parciais | 1 | 1–5 alvos por %, stop, BE e trailing por perna | Estático + regras reativas (BE, trailing) | Parciais T19.56/57 nos Experts |
| Gradiente linear fixo | N níveis equidistantes | Stop e alvo do conjunto | Estático | Re-simulação; nativo em T12.4 |
| Gradiente dinâmico por ATR | N níveis com espaçamento pelo ATR congelado | Do conjunto | Estático (âncora congelada); reancoragem é reativa | Re-simulação; reancoragem em T12.5 |
| Gradiente direcional | Adições a favor | Stop móvel do conjunto | Reativo | Re-simulação; F19-PESQ-12 |
| Gradiente com vetor de lotes | N níveis com lote por nível | Do conjunto | Estático | Projeção; F19-PESQ-14 |
| Gradiente harmônico à vista | Aportes geométricos ao longo de dias | Estoque e caixa | Reativo, ciclo de vários pregões | Projeção; F19-PESQ-16 |

O estado de cada linha é lido do manifesto; a tabela é só a fotografia de 07/12/2026.

#### 6.5.8 Persistência e reinício

Cada plano tem máquina de estados por perna (planejada, armada, executada, parcial, cancelada,
expirada), gravada no terminal (arquivo do executor) e na base (`_mt5p_plans`, `_mt5p_plan_legs`).
Ao reiniciar, o executor reconcilia pernas com ordens, posições e deals antes de aceitar novas
intenções. Planos de vários pregões (harmônico) sobrevivem a fechamento do terminal e do app.

### 6.6 Identidade das ordens manuais

- Faixa de magic reservada ao MT5 Plus, uma por carteira (ex.: `MT5P_BASE + id_carteira`),
  registrada em `_mt5p_portfolios`. Não colide com magics dos Experts (verificação na criação).
- Comentário: `MT5P:<sigla>:<plano>:<perna>` com o plano em base 36 curta, dentro do limite de
  31 caracteres do MT5; o vínculo completo fica em `_mt5p_plan_legs`.
- Ordens de Experts continuam com seus magics; analytics separa manual × automático por magic.

### 6.7 Travas (camadas)

| Camada | Exemplos |
|---|---|
| UI | Campos do método validados pelo esquema do manifesto, distribuição de volume, preço do lado certo do mercado, prévia do envelope, confirmação na primeira ordem da sessão em conta real, modo "um clique" desligado por padrão |
| API | Sessão autenticada, instância conectada, conta conferida, carteira existente, tipo de conta permitido (DEMO até T8.8), estágio do método compatível com o destino (seção 7.4), capacidades da conta exigidas pelo método, limite de taxa de intenções |
| Executor + Safety | Envelope do conjunto, stop obrigatório (política por carteira), perda diária/semanal, drawdown, exposição agregada, margem, filtros de mercado, PARAR TUDO, conta/servidor, versão do manipulador igual à do método, orçamento agregado de robôs e manual (seção 8.8) |

### 6.8 Canal de comandos

Spike S3 decide entre:

| Opção | Prós | Contras |
|---|---|---|
| **Arquivo em `Common\Files`** (jornal com append + rename atômico; executor lê no `OnTimer` 20–50 ms) | Funciona no Wine e no Windows, sem allowlist, auditável, simples | Latência de 1 ciclo de timer; cuidado com escrita parcial |
| **Socket TCP local** (executor como cliente de `SocketConnect` para a API) | Latência menor, eventos em push | Endereço precisa estar liberado nas opções do terminal; reconexão; mais estados de erro |

O envelope é o mesmo nas duas opções: `{v, instance_id, seq, intent_id, type, payload, created_at,
expires_at, mac}`, com `mac` HMAC-SHA256 pela chave da instância guardada fora do Git. Meta de
latência na seção 13.1.

---

## 7. Extensibilidade: manifesto de capacidades

### 7.1 Objetivo

Uma capacidade nova (método de entrada, saída, gradiente, filtro, política condicional, indicador,
agente do Ultra) deve entrar no MT5 Plus **sem tela nova, sem mudar o contrato do executor e sem
quebrar presets salvos**. A interface não traz listas fixas de métodos: ela lê o que existe, em que
estágio está e o que exige.

Nenhuma arquitetura elimina o trabalho de cada capacidade. A matemática em Python, a implementação
nativa em MQL5, as regras da Safety e a qualificação no Tester e em DEMO continuam sendo o custo
principal (7.10). O que este desenho garante é que a parte de interface e de integração seja pequena,
previsível e verificada pelo CI.

### 7.2 Registros que já existem

O projeto já declara métodos em três lugares, com papéis diferentes e nomes nem sempre iguais:

| Registro | Papel | Exemplo de chave |
|---|---|---|
| `composition/registry.py` (`MODULE_PARAMETERS`) | Tipos, unidades e faixas dos módulos da composição nativa | `entry.limit`, `profit_exit.dynamic_atr_v1`, `partial_exit_plan` |
| `robots/operational_methods.py` | Perfil do Expert: o que ele executa, com estado (disponível, regra do Expert, indisponível, somente pesquisa) e motivo | `linear_gradient`, `gradiente_dinamico`, `harmonic_cash` |
| `trade_analytics/execution/modes.py` (`MODES`) | Modos da re-simulação do Laboratório: saída, dimensionamento, recuperação | `gradiente_fixo`, `gradiente_dinamico`, `martingale` (só estudo) |

O mesmo método aparece com chaves diferentes (`linear_gradient` × `gradiente_fixo`). Sem
reconciliação, cada tela teria de saber esses mapeamentos à mão, e é aí que nasceria o retrabalho.

### 7.3 Manifesto federado

O manifesto é uma **projeção** desses registros, não um quarto registro. Um módulo do núcleo
(sem HTTP, sem Tkinter) monta o manifesto a partir das fontes existentes e a API o expõe. Cada
entrada tem:

| Campo | Fonte |
|---|---|
| `key` canônica, `aliases` por registro, `method_version` | Tabela de correspondência versionada (MP-EXT-02) |
| `family`: entrada, saída/proteção, dimensionamento/grade, recuperação, filtro, política condicional, indicador, estratégia, agente | Registros |
| `params[]`: tipo, unidade, mínimo, máximo, padrão, rótulo, ajuda, grupo, dependências condicionais | `composition.Parameter` + rótulos e ajuda já existentes |
| `requires`: hedging/netting/exchange, pendentes, ticks, book, volume real, sessão do instrumento | Perfil do Expert, dossiê do instrumento |
| `implementations`: compilador Python, modo da re-simulação, módulo nativo da composição, manipulador do executor | Registros + verificação da instalação |
| `stage` por destino (7.4) com a evidência que sustenta o estágio | Recibos de Tester/DEMO existentes |
| `class`: estático ou reativo (6.5.3) | Declaração do método |
| `risk`: como calcular o pior caso do conjunto | Serviço de risco |
| `conflicts[]`: combinações incompatíveis com outros métodos | Validação já existente em `operational_methods.validate` |
| `visual[]`: primitivas de desenho e os campos do plano que alimentam cada uma (7.6) | Declaração do método |

As regras de validação continuam nos serviços: o esquema do manifesto serve para a UI validar
cedo; a validação autoritativa é a do serviço e a do executor.

### 7.4 Estágios de maturidade

| Estágio | Onde o método aparece | Para avançar |
|---|---|---|
| Proposto | Em lugar nenhum da operação; só na documentação | Implementação Python com testes |
| Pesquisa | Laboratório (re-simulação, campanhas), com o selo "somente pesquisa" | Implementação nativa e paridade |
| Tester | Presets de Expert e campanhas nativas no Strategy Tester | Recibos do Tester por modo de conta |
| DEMO | Boleta e gráfico em instância DEMO | Sessões DEMO com injeção de falha e conciliação |
| Real | Boleta em conta real | Gates T8.8 e decisão do proprietário |

O estágio é lido do manifesto em tempo de execução; nenhuma tela mantém lista própria. Métodos
marcados como estudo (martingale, recuperações H1–H6, quando assim declarados) ficam presos em
Pesquisa. Rebaixar o estágio (por regressão ou evidência invalidada) retira o método dos destinos
na hora, sem nova versão do app.

### 7.5 Telas geradas pelo manifesto

- **Formulário do método**: grupos, unidades, faixas, campos condicionais, ajuda e mensagens de
  conflito vindas do manifesto. Atende o configurador guiado (LAB-09): comparação com a revisão
  anterior e resumo antes de salvar.
- **Prévia no gráfico**: o compilador do plano devolve as pernas; o gráfico desenha pelas
  primitivas declaradas, com volumes e o envelope de risco.
- **Boleta**: lista de métodos filtrada por estágio, destino e capacidades da conta conectada.
  Um método indisponível aparece com o motivo, como o perfil do Expert já faz.
- **Laboratório**: os mesmos formulários para montar braços de campanha.
- **Exceção documentada**: quando um método precisar de interação que o esquema não descreve (por
  exemplo, calendário de aportes do harmônico), ele registra um componente especializado pela
  chave. A exceção fica listada no manifesto e tem teste próprio.

### 7.6 Primitivas visuais

Nível horizontal (preço, com rótulo e volume), faixa/zona, grade de níveis, marcador de evento,
segmento e raio, curva derivada (indicador), área de exposição do conjunto e anotação de texto.
Cada método declara quais usa e de que campos do plano saem. O gráfico só conhece primitivas;
um método novo não exige código de gráfico.

### 7.7 Definição de pronto verificada no CI

Testes de consistência do manifesto (MP-EXT-05) falham o build quando:

- uma chave de qualquer registro não está no manifesto, ou um alias aponta para duas chaves;
- parâmetros do mesmo método divergem entre registros (tipo, unidade, faixa);
- um método em Tester ou acima não tem implementação nativa e teste de paridade identificado;
- um método em DEMO ou acima não tem manipulador ou compilador no executor e testes no Tester;
- o formulário gerado não renderiza para algum método (teste de componente por método);
- o compilador de um método estático não reproduz o plano esperado na fixture;
- uma revisão antiga de preset deixa de abrir.

### 7.8 Versionamento

O plano guarda `method` e `method_version`; o executor recusa plano cuja versão não tenha
manipulador correspondente. Presets guardam a revisão usada. Mudança de parâmetro é aditiva, com
valor padrão para revisões antigas; remoção de método passa por estágio "descontinuado", que só
permite reabrir e consultar.

### 7.9 Frentes ainda em implementação

| Frente | Como entra no MT5 Plus |
|---|---|
| Correções P0 (E14, IND-CCI, IND-AGGR) | Mudam números, não contratos; as telas mostram o valor corrigido sem alteração. Mudança de contrato aparece como erro de compilação dos tipos gerados |
| Gradientes (linear, dinâmico, direcional, vetor, harmônico) | Entradas do manifesto; sobem de estágio conforme T12.4/T12.5 e F19-PESQ-11..16 |
| Agentes do combo Ultra (AGT-*) | Família "agente" no manifesto, com estágio e evidência da tríade |
| Novos indicadores | Pelo registro de indicadores existente, com o mesmo tratamento de estágio e paridade |
| Novos Experts e ativos | Contrato 2 (`agent_profile`) e dossiê do instrumento; o manifesto lê as capacidades declaradas |
| Renko e séries derivadas | Contrato T19.41; entram como tipo de série do gráfico quando o contrato existir |

### 7.10 O que continua custando trabalho por capacidade

| Parte | Custo | Observação |
|---|---|---|
| Matemática e testes em Python | Alto | Inevitável; é a fonte de verdade |
| Implementação nativa MQL5 e paridade | Alto | Só para métodos que vão além de Pesquisa |
| Regras da Safety (envelope, posse, netting) | Médio a alto | Uma vez por classe de risco, não por método |
| Qualificação no Tester e em DEMO | Médio | Exigida pela regra de integridade |
| Entrada no manifesto | Baixo | Chave, parâmetros, estágio, primitivas |
| Tela | Quase nenhum | Exceto componente especializado (7.5) |

---

## 8. Operação dos robôs

Esta seção define como os Experts (HADOUKEN e outros com contrato) são iniciados, controlados,
exibidos e encerrados pelo MT5 Plus. Ela reaproveita as salvaguardas que o código já tem e
fecha as lacunas que impediriam operar vários robôs ao vivo com desempenho e segurança.

### 8.1 O que já existe e é reaproveitado

| Aspecto | Fonte | Comportamento mantido |
|---|---|---|
| Travas de início (PLAY) | `robots/controls.py` (`play_issues`) | Stop obrigatório comprovado, limites de risco, bateria estática, PARAR TUDO, e para REAL: `allow_real`, bateria completa aprovada, teto de risco e dias comprovados em DEMO |
| Consentimento | `controls.Consent` | Preso ao resumo do contexto (robô, ativo, TF, preset, conta), expira em 180 s; REAL exige autorização por lançamento |
| Sessão isolada | `robots/sessions.py` (`Session`) | Terminal portátil próprio para play, replay e backtest; telemetria, fills, recibo de inputs e lease de posse; STOP não alcança outros terminais |
| Controle em execução | `robots/session_control.py` | PAUSE, RESUME, FLATTEN (só exposição própria; ambígua nunca tocada), STATUS, com confirmação |
| Parada de emergência | `HDK_KILL.txt`, variáveis `HDK_KILL_ALL` e `HDK_KILL_<magic>` lidas pelo `HDK_RiskGuard` | Independe da interface e do Python |
| Acompanhamento | `live.status/watch`, `controls.activity_state` | Leitura por magic com conferência de conta; sem telemetria atual o estado é "aguardando telemetria" |
| Orçamento de execução | `robots/budget.py`, `[ROBOTS] batch_max_*` | Limita sessões simultâneas pelo uso de CPU e memória |
| Sentinela da conta | `HDK_AccountGuardian.mq5` | Leitura de todas as posições e do risco; o bloqueio global é etapa posterior |
| Janelas de atividade | Filtro `entry_calendar` do Pilar Operacional | Faixas e dias congelados no preset |

### 8.2 Modos de hospedagem

| Modo | Uso | Como funciona | Custo |
|---|---|---|---|
| **Anfitrião na instância** (padrão para DEMO e REAL) | Robôs ao vivo na conta da instância | O executor do MT5 Plus abre um gráfico do ativo/TF e aplica um template gerado com o Expert e os inputs da revisão do preset; para remover, retira o Expert do gráfico ou fecha o gráfico. O terminal não reinicia | Vários robôs num só terminal: o custo é o do Expert, não de um terminal |
| **Sessão portátil** (existente) | Tester, replay e PLAY experimental isolado | Cópia do terminal por sessão, como hoje | Um terminal inteiro por sessão; limitado pelo orçamento |
| **Reinício com `.ini`** (existente em `live.start_demo`) | Somente reserva, quando o anfitrião não estiver disponível | Fecha e reabre o terminal com o Expert no gráfico | Interrompe tudo que roda no terminal; exige confirmação explícita e lista do que será interrompido |

**Spike S6** (F0) confirma o anfitrião antes de qualquer implementação: aplicar template com
Expert num gráfico aberto pelo próprio executor, carga dos inputs do template, permissão de
negociação algorítmica (global do terminal e por Expert), tempo de anexação, comportamento no Wine
e no Windows, e detecção de falha (Expert não carregou). `ChartApplyTemplate` só enfileira a
aplicação: o estado ATIVO exige o recibo `robot.loaded` e a permissão conferida. Se o anfitrião falhar, a sessão portátil
fica como modo ao vivo, com limite menor de robôs por orçamento.

### 8.3 Implantação

Uma **implantação** é um robô em execução numa instância. Fica em `_mt5p_deployments` com:
instância, conta e servidor, robô e assinatura (`catalog.fingerprint`), arquivo compilado e seu
hash, ativo, TF, revisão do preset e recibo dos inputs recebidos, magic, modo de hospedagem, gráfico
(id), janela de atividade, orçamento de risco, estado e instante do último sinal de vida.

Regras:

- **Magic único** por conta entre implantações ativas e carteiras manuais; colisão recusa o início.
- **Assinatura conferida.** O código no terminal precisa bater com a assinatura avaliada pela
  bateria; mudou o fonte, a implantação não inicia (mesma regra do painel manual reconhecido).
- **Parâmetros imutáveis em execução.** Trocar parâmetro cria nova revisão do preset; aplicar a
  revisão é parar e iniciar de novo (8.6), com novo recibo de inputs.
- **Um dono por posição.** A posse segue o lease e as regras de `session_control`: próprio,
  ambíguo ou alheio. Ambíguo nunca é tocado e bloqueia o estado "zerado".

### 8.4 Estados

```mermaid
stateDiagram-v2
    [*] --> PARADO
    PARADO --> INICIANDO: robot.start (travas + consentimento)
    INICIANDO --> ATIVO: Expert carregado + recibo de inputs + 1º sinal de vida
    INICIANDO --> ERRO: não carregou / inputs divergentes / prazo
    ATIVO --> PAUSADO: robot.pause
    PAUSADO --> ATIVO: robot.resume
    ATIVO --> FORA_DA_JANELA: janela de atividade fechou
    FORA_DA_JANELA --> ATIVO: janela abriu
    ATIVO --> ZERANDO: robot.flatten
    PAUSADO --> ZERANDO: robot.flatten
    ZERANDO --> PAUSADO: exposição própria zerada
    ATIVO --> TRAVADO: trava da Safety / PARAR TUDO
    PAUSADO --> TRAVADO: PARAR TUDO
    TRAVADO --> PAUSADO: liberação explícita
    ATIVO --> DESCONHECIDO: sem sinal de vida no prazo
    DESCONHECIDO --> ATIVO: sinal de vida volta e conta confere
    ATIVO --> PARANDO: robot.stop
    PAUSADO --> PARANDO: robot.stop
    PARANDO --> PARADO: Expert removido e política de posições aplicada
    ERRO --> PARADO
```

- **DESCONHECIDO** nunca aparece como ativo. Gera alerta; as ações oferecidas são pausar, zerar
  ou acionar a parada do magic. O Expert continua protegido pela Safety mesmo sem a interface.
- **TRAVADO** mostra a trava e a fonte (`m_kill_source`). Liberar exige decisão explícita, como
  hoje no PARAR TUDO.
- **FORA_DA_JANELA** recusa novas entradas e mantém a gestão, igual à pausa.

### 8.5 Comandos

Os comandos de robô usam **o mesmo canal e o mesmo envelope** das intenções da boleta (seção 6.8):
versão, sequência, `intent_id`, validade, conta, servidor e assinatura HMAC. O canal de controle de
sessão atual (`session_control`) passa a ser uma forma desse envelope, sem dois protocolos ativos;
a compatibilidade com sessões antigas fica documentada até a migração.

| Comando | Efeito | Confirmação |
|---|---|---|
| `robot.start` | Implanta com a revisão do preset e o modo de hospedagem | Travas `play_issues` + consentimento preso ao contexto; REAL com autorização do lançamento |
| `robot.pause` / `robot.resume` | Bloqueia/libera novas entradas; a gestão continua | Simples |
| `robot.flatten` | Pausa, remove pendentes e fecha só a exposição própria | Mostra o que será fechado |
| `robot.stop` | Remove o Expert, aplicando a política de posições (8.6) | Mostra a política escolhida |
| `robot.kill` | Liga `HDK_KILL_<magic>` | Simples; liberar exige decisão explícita |
| `kill` (global ou instância) | `HDK_KILL_ALL` / PARAR TUDO | Lista robôs e planos afetados |
| `robot.status` | Pede publicação imediata da exposição | — |

Eventos do Expert para o MT5 Plus: `robot.loaded{inputs_recibo}`, `robot.heartbeat{t, posições,
ordens, estado}`, `robot.decision{sinal, filtros, resultado}` (base do inspetor LAB-08),
`robot.guard{trava}`, `robot.paused`, `robot.flat`, `robot.unloaded`. O wrapper de telemetria
de `sessions.telemetry_source` é o ponto de partida.

### 8.6 Encerrar e trocar de revisão

Ao parar, o usuário escolhe uma política, mostrada antes da confirmação:

| Política | Efeito |
|---|---|
| **Manter gestão** (padrão) | O robô pausa e continua gerindo as posições até zerarem; depois é removido |
| **Zerar e parar** | FLATTEN da exposição própria; removido quando zerado |
| **Parar e deixar a posição** | Só com stop no servidor confirmado; a posição passa a "sem dono" e aparece em destaque na Visão geral |

Trocar de revisão = parar com a política escolhida + iniciar com a revisão nova. Nada de mudar
inputs de um Expert em execução.

### 8.7 Reinício do terminal e da interface

- O executor grava as implantações ativas. Ao reiniciar o terminal, reaplica cada implantação
  no estado em que estava (pausada continua pausada), confere assinatura e inputs, e reconcilia a
  posse antes de liberar entradas.
- Fechar ou reiniciar a interface não altera nada nos robôs.
- O coletor lê `terminal_info().trade_allowed`. Com a negociação algorítmica desligada no
  terminal, todas as implantações da instância aparecem como bloqueadas pela plataforma, com a
  ação para religar no MT5.

### 8.8 Risco agregado

Robôs e ordens manuais dividem a mesma conta. Antes de operar os dois juntos:

- O `HDK_PortfolioRiskGuard` precisa estar integrado ao executor e aos Experts (hoje não está,
  segundo a Safety 1.12), com orçamento por implantação, por carteira e por conta.
- O painel de risco ao vivo (MP-RSK-01) soma robôs e manual por ativo e por conta, na moeda da
  conta.
- Um início (`robot.start` ou `plan.submit`) que estoure o orçamento agregado é recusado, com o
  valor e o limite. A recusa vem de uma reserva atômica antes da admissão, não da soma depois do
  fill, para que duas admissões concorrentes não passem juntas (18.1.5, D19).

### 8.9 Exibição

**Robôs em operação** (dentro de Robôs e resumida na Visão geral): grade de cartões, um por
implantação, com:

- estado (texto, ícone e cor) e idade do sinal de vida;
- instância, conta e o selo DEMO/REAL;
- robô, ativo, TF, revisão do preset e assinatura curta; estágio da evidência (bateria, Tester,
  DEMO);
- posição, ordens, resultado do dia e exposição em relação ao orçamento;
- última decisão e última trava;
- somente as ações válidas para o estado atual.

Detalhe da implantação: linha do tempo de comandos e eventos, diário do Expert (log do terminal
filtrado), recibo dos inputs, decisões (LAB-08), operações e curva da implantação. Filtros por
instância, estado, carteira e robô. Ações em lote (pausar todos da instância, zerar todos) com a
mesma confirmação dos comandos individuais.

### 8.10 Desempenho

- Robôs ao vivo no anfitrião da instância, não um terminal por robô.
- Uma leitura de posições, ordens e deals por instância (coletor), filtrada por magic para cada
  implantação; nenhum leitor por robô.
- Sinal de vida a cada 1 s por arquivo comum ou pelo canal escolhido no spike S3; a interface
  recebe só mudanças.
- Orçamento de implantações por instância (padrão configurável, inicialmente 10) e de sessões
  portáteis pelo `budget.py`; acima do limite, o início é recusado com o motivo.
- Medir no Jupiter: CPU e RAM do terminal com 1, 5 e 10 implantações, latência do sinal de vida e
  tempo de anexação (registrado no spike S6 e no aceite da fase F8).

### 8.11 Segurança

- O Python continua sem enviar ordens (INV-1); comandos de robô só pausam, zeram a exposição
  própria, removem ou acionam travas, sempre pelo Expert/Safety.
- Início depende das travas e do consentimento preso ao contexto; REAL tem trava própria (T8.8).
- Comandos autenticados e presos à conta e ao servidor; ação vencida não executa.
- A parada de emergência funciona com a interface, a API e o coletor desligados.
- Toda ação fica na trilha de auditoria com quem pediu, o que foi feito e o resultado.

---

## 9. Fluxo de dados em tempo real

### 9.1 Fontes

| Dado | Fonte | Frequência alvo |
|---|---|---|
| Ticks do símbolo do gráfico | `copy_ticks_from` incremental (sequência) e `symbol_info_tick` (último estado) | 50–100 ms de varredura, só para símbolos com tela aberta |
| Barra em formação | Montada a partir dos ticks no backend, conferida com `copy_rates_from_pos` a cada fechamento | por tick |
| Conta (saldo, patrimônio, margem) | `account_info` | 1 s (coletor), configurável 1–60 s |
| Posições e ordens | `positions_get`, `orders_get` | 250 ms com tela operacional aberta; 1 s sem tela |
| Deals | `history_deals_get` incremental por `time_msc` | 1 s + evento do executor |
| Book (opcional) | `market_book_get` | sob demanda (componente existente) |
| Eventos de execução | Executor MQL5 | push / timer |

### 9.2 Streaming para a UI

- WebSocket único por janela, com assinaturas por tópico: `ticks:<inst>:<sym>`,
  `bars:<inst>:<sym>:<tf>`, `account:<inst>`, `positions:<inst>`, `orders:<inst>`,
  `intents:<inst>`, `equity:<inst>`, `jobs`, `alerts`.
- **Classes de tópico.** Conflação e descarte valem só para tópicos de estado conflável;
  sequência de mercado e trilha durável seguem a seção 18.1.3.
- **Conflação.** Para cada tópico conflável, a UI recebe no máximo o último estado a cada quadro
  (16 ms) ou a cada 100 ms para tabelas; ticks antigos não enfileiram.
- **Retomada.** Cada mensagem tem `seq` por tópico; ao reconectar, a UI pede o estado completo
  (*snapshot*) e depois os deltas.
- **Formato.** JSON com números em tipos nativos; MessagePack fica como otimização se o perfil
  medido mostrar gargalo de serialização.
- **Backpressure.** Se o cliente atrasar, o servidor descarta deltas intermediários do tópico e
  envia o último estado com indicação de salto.

### 9.3 Várias instâncias

- O pacote `MetaTrader5` conecta um terminal por processo. O coletor roda **um processo de leitura
  por instância**, supervisionado.
- No Linux, cada terminal no Wine precisa da própria ponte (porta e prefixo próprios). A ponte
  atual usa uma porta fixa (`[BRIDGE] port`); o cadastro de instâncias passa a definir porta,
  prefixo e Python do Wine por instância, com a porta atual como padrão da primeira.
- Orçamento: cada worker de leitura conta no orçamento de RAM (seção 13.3). Limite configurável de
  instâncias ativas.

---

## 10. Modelo de dados

Todas as tabelas são novas, com prefixo `_mt5p_`, criadas sob demanda e aditivas (INV-6). Onde já
existe tabela equivalente, ela é estendida em vez de duplicada.

| Tabela | Conteúdo | Observação |
|---|---|---|
| `_mt5p_instances` | id, nome, cor, caminho do terminal, prefixo Wine, porta da ponte, login, servidor, tipo de conta observado, ativo, coletor ligado | Sem senha (INV-7) |
| `_mt5p_equity_samples` | instance_id, t (ms UTC), t_servidor, saldo, patrimônio, margem, margem livre, lucro flutuante | Retenção na 10.1 |
| `_mt5p_equity_rollup` | instance_id, intervalo (1 min, 1 h, 1 d), OHLC do patrimônio, mínimo de margem livre | Gerado pelo coletor |
| `_mt5p_magic_tags` | instance_id?, magic, rótulo, cor, origem (Expert, manual, terceiro), notas | Índice por texto para filtros |
| `_mt5p_portfolios` | id, instance_id, nome, sigla, cor, capital inicial, magic, política de stop, criada_em, arquivada | Carteira operacional |
| `_mt5p_plan_presets` | id, nome, método, versão do método, parâmetros, revisão | Revisões imutáveis; editar cria revisão |
| `_mt5p_plans` | plan_id, instance_id, carteira, método, versão, âncora congelada, envelope, estado, origem | Um por plano armado |
| `_mt5p_plan_legs` | plan_id, leg_id, papel, regra de preço, volume, gatilho, grupo OCO, estado, tickets vinculados, posse virtual | Reconciliação no reinício |
| `_mt5p_intents` | intent_id, instance_id, seq, tipo, payload, estado, timestamps, motivo | Jornal durável |
| `_mt5p_intent_events` | intent_id, evento, dados, t_servidor, t_local | Auditoria |
| `_mt5p_layouts` | id, nome, JSON do layout, padrão | Janelas, painéis, abas |
| `_mt5p_drawings` | instance_id?, símbolo, tf, tipo, pontos, estilo | Desenhos por ativo |
| `_mt5p_alerts` | id, condição, escopo, ação, estado, última disparada | — |
| `_mt5p_deployments` | Implantação de robô (seção 8.3): instância, conta, robô, assinatura, hash do compilado, ativo, TF, revisão do preset, recibo de inputs, magic, hospedagem, gráfico, janela, orçamento, estado, último sinal de vida | Complementa `_robots`/`_robot_runs` do `robots/store.py`, sem duplicá-los |
| `_mt5p_deployment_events` | implantação, comando ou evento, dados, t_servidor, t_local | Linha do tempo e auditoria |
| `_mt5p_account_deals`, `_mt5p_account_orders`, `_mt5p_cash_flows` | Fatos nativos da conta com chave `login + servidor + ticket`, campos originais e proveniência; operações e ciclos projetados a partir deles (18.1.4) | O `_trade_ledger` é chaveado por execução e continua só para pesquisa |
| Custos | **Estender a fonte de custos existente** (`[STRATEGY]` + especificações do símbolo) com regras por mercado/contrato | Uma fonte (INV-9) |

### 10.1 Retenção do patrimônio

Uma amostra por segundo gera 86.400 linhas por instância por dia (≈ 3–4 MB/dia em SQLite com
índice). Política proposta, configurável:

| Faixa | Resolução |
|---|---|
| Últimos 30 dias | 1 s |
| 30 dias – 2 anos | 1 min (OHLC) |
| Mais de 2 anos | 1 h (OHLC) |

Com essa política, uma instância ocupa algo da ordem de 150 MB no primeiro ano. Fora do pregão e
sem posição, o coletor grava só quando o valor muda (com batimento a cada 60 s) para não acumular
linhas idênticas. A compactação é idempotente e retomável.

### 10.2 Backup e migração (MP-BKP)

- Exportar: pacote único com as tabelas `_mt5p_*`, ledger, rótulos, carteiras, presets e layouts,
  com manifesto (versão do schema, contagens, hash). Reaproveita o mecanismo de pacotes de
  `resources/` e o Drive cifrado existentes.
- Importar: validar manifesto, mesclar sem duplicar (chaves naturais: `deal ticket + login +
  servidor`), relatar conflitos.

---

## 11. Arquitetura de informação e telas

### 11.1 Estrutura da janela

```
┌──────────────────────────────────────────────────────────────────────────────┐
│ Barra global: [Instância ● DEMO XP ▾] [Conta] [Período ▾] [Ctrl+K]  [Coletor●] [⚠] [PARAR TUDO] │
├────┬─────────────────────────────────────────────────────────────────────────┤
│Nav │ Área de trabalho (abas e painéis acopláveis)                            │
│    │                                                                         │
│ ◉  │                                                                         │
│ ▤  │                                                                         │
│ ▦  │                                                                         │
│ …  │                                                                         │
├────┴─────────────────────────────────────────────────────────────────────────┤
│ Rodapé: latência MT5 · relógio do servidor · trabalhos em andamento · uso de RAM/CPU do app │
└──────────────────────────────────────────────────────────────────────────────┘
```

- **Instância** mostra cor, nome, tipo de conta (DEMO em azul, REAL em vermelho com texto, não só
  cor), estado da conexão e latência.
- **Período** global com atalhos (hoje, 7 d, 30 d, mês, ano, tudo, personalizado), aplicado sem
  botão "Aplicar" quando a consulta for barata; consultas caras mostram progresso.
- **PARAR TUDO** abre confirmação com escopo (instância/global) e lista o que será feito.

### 11.2 Navegação principal

| Seção | Conteúdo | Origem atual |
|---|---|---|
| **Visão geral** | Cockpit: patrimônio do dia, risco ao vivo, posições, robôs ativos, alertas, trabalhos, próximo passo da Jornada | Novo + Minha base |
| **Operar** | Gráfico + boleta + posições/ordens + trilha de auditoria | Novo (substitui painel MQL5 para uso pelo app) |
| **Performance** | Analytics da conta e dos robôs (seção 11.5) | Novo + `trade_analytics` |
| **Calendário** | Resultado por dia/mês/ano, detalhe por robô/ativo | Novo (o `trade_analytics/calendar` atual é o calendário econômico) |
| **Dados** | Ativos, Minha base, extração, atualização, qualidade, ticks, book, exportação, dossiê do instrumento | Abas Ativos e Minha base |
| **Laboratório** | Séries, relações, padrões, campanhas, heatmaps, comparação, carteira de campeões, curadoria, Ultra, trajetórias | Aba Laboratório + Análise |
| **Backtests** | Fila, execução Python e Strategy Tester, resultados, comparação, paridade, relatórios | Robôs/Minha base/menus |
| **Robôs** | Catálogo, detalhe, contrato, pipeline, bateria, presets, Robôs em operação (seção 8.9), monitor | Aba Robôs |
| **Dossiê** | Narrativa contínua de um ativo ou robô (plano DASH) | `dashboard/` |
| **Atividade** | Trabalhos, logs, eventos de execução, notificações | Aba Atividade |
| **Configurações** | Seção 11.12 | `ui/settings.py`, `config.ini` |

### 11.3 Visão geral (cockpit)

Faixas, de cima para baixo: (1) patrimônio do dia por instância com curva de 1 s; (2) cartões de
risco (perda do dia × limite, exposição, margem livre, distância ao stop global); (3) posições e
ordens abertas por carteira/robô; (4) robôs: estado, último sinal, resultado do dia; (5) alertas e
travas disparadas; (6) Jornada do ativo selecionado (Dados → Teste amplo → Resultados → Decidir).

### 11.4 Operar

Layout padrão assimétrico, com painéis redimensionáveis e salváveis:

- **Gráfico (≈ 75–80%)**: barra superior (ativo com busca, TF, quantidade de candles, indicadores,
  tipo de gráfico, destacar, captura), paleta de estudos (linha, linha horizontal, raio, seta,
  Fibonacci, caneta, texto, retângulo, medir), canvas com ordens, SL, alvos e posição como linhas
  interativas; painéis inferiores de indicadores.
- **Boleta (≈ 20–25%)**: instância (travada à do gráfico), carteira com cor, método e preset de plano (lista vinda do manifesto, filtrada por estágio e conta),
  lote com validação, SL/TP rápidos (em pontos, preço ou R), botões Comprar, Vender, Zerar,
  Cancelar pendentes, Inverter (opcional, com confirmação), resumo de risco da ordem em moeda e em
  % do capital da carteira **antes** do envio.
- **Faixa inferior**: Posições, Ordens, Intenções (com estado), Histórico do dia, Trilha de
  auditoria.

### 11.5 Performance

Blocos (ordem sugerida, todos colapsáveis e reordenáveis):

1. Filtros multisseleção: instâncias, carteiras, robôs/magic (rótulo + número), ativos, manual ×
   automático; seleção rápida e limpeza.
2. Curva intradiária de 1 s (janela 24 h ou período).
3. Resultado diário (barras) + distribuição ganho/perda/zero (rosca) + maiores sequências.
4. Curva consolidada × comparação por robô (alternância), com eixo em moeda e em % do capital.
5. Cartões: melhor robô, pior robô, abertas, pendentes, resultado do dia, drawdown atual.
6. Ranking por robô: resultado líquido, bruto, custos, DD, nº trades, acerto, fator de lucro,
   payoff, expectativa, último trade; colunas escolhíveis, tela cheia, CSV.
7. Lucro × prejuízo por robô (contribuição).
8. Matriz estatística (seção 14).
9. Operações com MFE/MAE, duração, custos, motivo de saída; CSV.
10. Conferência no formato do relatório do MT5 (seção 14.4).

Cada bloco mostra o recorte efetivo, a amostra e se custos estão incluídos (PLUS-5).

### 11.6 Calendário

Grade mensal e visão anual, navegação por ano, valor e cor por dia (escala divergente com texto,
não só cor). Clique abre o dia: resultado por robô/ativo, número de execuções, curva do dia e
operações. Dia de pregão definido pelo calendário do instrumento/servidor (decisão de fuso na
seção 13.6).

### 11.7 Dados, Laboratório, Backtests e Robôs

Reproduzem as capacidades das abas atuais (matriz da seção 17.2), reorganizadas pelos modos
já aprovados em [UI-A01](UI_ORGANIZACAO_GRAFICOS_PRIORIDADES.md#2-o-que-entra-agora-no-contexto-das-implementações)
(Analisar, Compor, Validar e comparar). Requisitos específicos já registrados (F19, F20, UI-A/P,
LAB-05/06/08/09, DASH) continuam válidos e são atendidos nessas telas, sem renumerar.

### 11.8 Dossiê

Implementa o plano DASH sem alterar seu contrato: página contínua por ativo ou robô, com
surpresa, contexto, evidência, validação e validade, e exportação HTML reabrível.

### 11.9 Atividade

Trabalhos com progresso e cancelamento, logs filtráveis por módulo e nível, eventos de execução
por instância, notificações recentes.

### 11.10 Janelas destacadas

Qualquer painel (gráfico, boleta, posições, curva) pode ser destacado para janela própria. Fechar a
janela devolve o painel à posição de origem. A posição de cada janela é salva no layout, com
tratamento de monitor desconectado (coordenadas fora da área visível voltam para o monitor
principal; requisito LAB-10).

### 11.11 Atalhos padrão (configuráveis)

| Atalho | Ação | Contexto |
|---|---|---|
| Ctrl+K | Paleta de comandos | Global |
| Dígitos + Enter | Trocar TF (`5`, `15`, `60`, `D`, `20R` para Renko quando houver) | Gráfico em foco |
| Shift+clique | Ordem pendente no preço (limit/stop pelo lado do mercado) | Gráfico, modo trading |
| Botão do meio | Modo cruz com distância em pontos e % | Gráfico |
| Esc | Sai da ferramenta / cancela digitação | Gráfico |
| Alt+B / Alt+S | Comprar / Vender a mercado (desligado por padrão; liga por carteira) | Operar |
| Alt+Z | Zerar posição do ativo | Operar |
| Ctrl+Shift+K | PARAR TUDO (abre confirmação) | Global |
| Ctrl+1..9 | Seções da navegação | Global |

### 11.12 Configurações

Seções: **Instâncias** (cadastro, detecção, teste de conexão, coletor por instância), **Robôs e
Magic** (rótulos), **Custos** (por mercado/contrato), **Carteiras**, **Presets de plano**,
**Coletor** (intervalo, pausa global, início com o sistema), **Dados locais** (base, retenção,
backup/importação, Drive), **Aparência** (tema claro/escuro, escala, densidade, fonte), **Atalhos**,
**Segurança** (modo um clique, confirmações, contas reais permitidas, limites), **Diagnóstico**
(`doctor`, versões, logs).

### 11.13 Identidade visual

- Tokens próprios (cor, tipografia, espaçamento, raio, elevação) derivados de
  `ui/visual_tokens.py`, para manter coerência na transição.
- Tema escuro e claro desde o início, contraste 4,5:1 para texto e 3:1 para elementos gráficos
  (mesmos aceites da F17).
- Cores semânticas: ganho, perda, neutro, alerta, DEMO, REAL. Estado nunca comunicado só por cor.
- Densidade "confortável" e "compacta". Números em fonte tabular.
- Animações curtas (≤ 150 ms) e desligáveis; nada que atrase dado.

---

## 12. Catálogo de requisitos funcionais

Requisitos acrescentados pela revisão técnica (MP-FLX, MP-WL, MP-RPL, MP-CHT-13, MP-DAT) estão na
seção 18.1.6, com código e aceite.

Prioridade: **P1** = necessário à fase indicada; **P2** = refinamento após o percurso básico;
**P3** = experimento. Origem: **R** = referência (vídeo), **A** = MT5X atual, **+** = Plus.

### 12.1 Instâncias (MP-INS)

| ID | Requisito | Pri. | Orig. | Aceite |
|---|---|---|---|---|
| MP-INS-01 | Detectar terminais instalados (Windows e prefixos Wine) e sugerir cadastro | P1 | R/A | Lista com caminho, corretora e versão; nada é cadastrado sem confirmação |
| MP-INS-02 | Cadastrar instância com nome, cor, caminho, prefixo e porta da ponte | P1 | R | Validação de caminho; porta única; edição sem perder histórico |
| MP-INS-03 | Testar conexão e mostrar conta, servidor, tipo (DEMO/REAL), modo (netting/hedging/exchange) | P1 | + | Dados vindos do terminal, não digitados |
| MP-INS-04 | Várias instâncias conectadas ao mesmo tempo | P1 | R | Dois terminais lidos em paralelo sem misturar dados (teste com FakeMT5 duplo e Wine real) |
| MP-INS-05 | Visão consolidada entre instâncias em Performance e Visão geral | P2 | + | Somas apenas na mesma moeda; moedas diferentes ficam separadas ou convertidas com fonte declarada |
| MP-INS-06 | Boleta e gráfico presos a uma instância, com cor e rótulo visíveis | P1 | + | Impossível enviar para instância diferente da exibida |
| MP-INS-07 | Ponte Linux por instância (porta/prefixo) | P1 | A | Duas pontes simultâneas no Wine; `doctor` verifica cada uma |

### 12.2 Coletor residente (MP-COL)

| ID | Requisito | Pri. | Orig. | Aceite |
|---|---|---|---|---|
| MP-COL-01 | Processo independente da UI, um worker por instância, supervisionado | P1 | R | Fechar a UI não interrompe; worker caído reinicia com recuo exponencial |
| MP-COL-02 | Amostra de patrimônio com intervalo configurável (1–60 s) | P1 | R | Intervalo efetivo medido e exibido |
| MP-COL-03 | Pausa global, pausa por instância | P1 | R | Estado persistido; retomada sem duplicar |
| MP-COL-04 | Início com o sistema opcional (unidade systemd de usuário no Linux, tarefa agendada no Windows) | P2 | R | Desligado por padrão; instalação/remoção pela tela; idempotente |
| MP-COL-05 | Ingestão incremental de deals e ordens no ledger | P1 | R/A | Sem duplicata por `ticket+login+servidor`; lacuna de conexão recuperada pelo histórico |
| MP-COL-06 | Compactação e retenção (seção 10.1) | P1 | + | Retomável; consultas antes/depois dão o mesmo resultado na resolução agregada |
| MP-COL-07 | Saúde: último dado, atraso, erros, uso de RAM/CPU | P1 | + | Visível no rodapé e em Atividade |
| MP-COL-08 | Respeitar orçamento de recursos (seção 13.3) | P1 | + | Teste de consumo em 8 h com 2 instâncias |

### 12.3 Rótulos, custos e carteiras

| ID | Requisito | Pri. | Orig. | Aceite |
|---|---|---|---|---|
| MP-TAG-01 | Listar todo magic com operação registrada, por instância | P1 | R | Inclui magics de terceiros |
| MP-TAG-02 | Rótulo, cor e notas por magic; busca por texto nos filtros | P1 | R | Filtro mostra `Rótulo (magic)` |
| MP-TAG-03 | Magics de Experts do catálogo rotulados automaticamente pelo contrato | P2 | A | Sem sobrescrever rótulo manual |
| MP-CST-01 | Regras de custo por mercado: fixo por contrato, percentual do financeiro, por série contínua ou vencimento | P1 | R | Estende a fonte existente; backtest e analytics leem a mesma regra |
| MP-CST-02 | Indicar por operação se o custo veio do broker (deal) ou da regra | P1 | + | Coluna de origem; divergência destacada |
| MP-CAR-01 | Criar carteira: instância, nome, sigla, cor, capital inicial opcional, magic reservado | P1 | R | Magic único verificado |
| MP-CAR-02 | Retorno em % sobre capital inicial quando informado | P1 | R | Sem capital, só valores em moeda |
| MP-CAR-03 | Arquivar carteira sem apagar histórico | P2 | + | Histórico consultável |
| MP-CAR-04 | Limites por carteira (perda diária, lote máximo, stop obrigatório) aplicados no executor | P1 | + | Teste no Strategy Tester e DEMO |

### 12.4 Boleta e execução (MP-BOL)

| ID | Requisito | Pri. | Orig. | Aceite |
|---|---|---|---|---|
| MP-BOL-01 | Comprar/Vender a mercado | P1 | R | Intenção → executor → resultado em ≤ orçamento; auditoria completa |
| MP-BOL-02 | Ordens pendentes limit/stop/stop-limit com validade | P1 | R | Lado do mercado validado |
| MP-BOL-03 | Zerar posição, símbolo, carteira ou instância | P1 | R | Escopo explícito na confirmação |
| MP-BOL-04 | Cancelar pendentes por escopo | P1 | R | — |
| MP-BOL-05 | Notificação do retorno (aceita, recusada com motivo, incerta) | P1 | R | Motivo em português com retcode |
| MP-BOL-06 | Resumo de risco antes do envio (moeda, % da carteira, distância do stop) | P1 | + | Calculado pelo serviço de risco existente |
| MP-BOL-07 | Recusar lote incompatível com o plano escolhido | P1 | R | Regra da seção 6.5.6; mensagem com o menor e o maior lote viáveis |
| MP-BOL-08 | Confirmação explícita na primeira ordem da sessão em conta real por carteira | P1 | R | Só após T8.8 |
| MP-BOL-09 | Modo um clique desligado por padrão, ligável por carteira | P1 | + | Estado visível na boleta |
| MP-BOL-10 | Validade curta e idempotência da intenção | P1 | + | Reentrega não duplica (teste de injeção) |
| MP-BOL-11 | Inverter posição (opcional) | P3 | + | Volume calculado da posição reconciliada e do alvo desejado; em hedging, fechar + abrir (18.1.5) |

### 12.5 Planos de posição, OCO, gradientes e presets de plano (MP-PLN, MP-OCO, MP-POR)

| ID | Requisito | Pri. | Orig. | Aceite |
|---|---|---|---|---|
| MP-PLN-01 | Toda ordem manual é um plano de posição com método e versão do manifesto | P1 | + | Contrato da seção 6.5.1; ordem simples é o plano mais curto |
| MP-PLN-02 | Boleta lista só métodos no estágio do destino e compatíveis com a conta | P1 | + | Método fora do estágio aparece indisponível, com motivo |
| MP-PLN-03 | Prévia do plano inteiro no gráfico: pernas, volumes e envelope de risco | P1 | + | Mesmo compilador da re-simulação |
| MP-PLN-04 | Envelope de risco do conjunto validado pela Safety antes de armar | P1 | + | Recusa mostra valor e limite; teste com grade no Tester |
| MP-PLN-05 | Estado do plano e de cada perna visível e auditável | P1 | + | Eventos da seção 6.4 na trilha de auditoria |
| MP-PLN-06 | Cancelar ou encerrar o plano inteiro ou uma perna | P1 | + | Intenções `plan.cancel` e `plan.close` |
| MP-PLN-07 | Posse virtual das pernas em netting/exchange | P1 | + | Depende de E14-SCOPE/EXEC; teste de corrida entre fills |
| MP-PLN-08 | Gradientes estáticos (linear fixo, vetor de lotes, dinâmico com ATR congelado) | P2 | A | Quando o método atingir o estágio DEMO (T12.4, F19-PESQ-11/14) |
| MP-PLN-09 | Métodos reativos (direcional, reancoragem, harmônico) por manipulador nativo com paridade | P2 | A | Estágio DEMO com teste de paridade (T12.5, F19-PESQ-12/16) |
| MP-PLN-10 | Planos de vários pregões sobrevivem a fechamento do terminal e do app | P2 | + | Reinício reconcilia pernas antes de novas intenções |
| MP-OCO-01 | Até 5 saídas parciais por percentual; saldo na última | P1 | R | Regra da seção 6.5.6; testes com `volume_step` 1, 0,01 e 5 |
| MP-OCO-02 | Stop único ou por perna | P1 | R | — |
| MP-OCO-03 | BE por perna: gatilho e trava | P1 | R | Executado no MQL5; sobrevive ao fechamento da UI |
| MP-OCO-04 | Trailing por perna: disparo, distância, passo | P1 | R | Nunca afrouxa SL |
| MP-OCO-05 | Netting/exchange: ajuste do stop a cada fill de alvo | P1 | + | Depende de E14-SCOPE/EXEC; teste de corrida no Tester |
| MP-OCO-06 | Proteção posterior: posição sem OCO recebe SL/TP ou plano por arraste ou formulário | P1 | R | — |
| MP-POR-01 | Biblioteca nomeada de presets de plano (qualquer método) com revisões | P1 | R | Editar cria revisão; ordens antigas apontam a revisão usada |
| MP-POR-02 | Presets em unidades de pontos, ticks, preço ou R | P2 | + | Conversão pelo dossiê do instrumento |
| MP-POR-03 | Pré-visualizar o plano no gráfico antes do envio | P2 | + | Linhas fantasmas com volumes |

### 12.6 Gráfico (MP-CHT)

| ID | Requisito | Pri. | Orig. | Aceite |
|---|---|---|---|---|
| MP-CHT-01 | Candles, barras e linha; 1.000 candles padrão, ajustável | P1 | R | Orçamento NFR-P2 |
| MP-CHT-02 | Rolagem para trás carrega histórico da base e do terminal | P1 | + | Sem travar a UI |
| MP-CHT-03 | Troca de TF por digitação e por menu | P1 | R | Seção 4.5 |
| MP-CHT-04 | Barra em formação atualizada por tick | P1 | R | Orçamento NFR-P1 |
| MP-CHT-05 | Renko derivado de ticks | P2 | R/A | Só após contrato T19.41 (box, reversão, seed, gaps) |
| MP-CHT-06 | Indicadores do registro Python: Bollinger, Keltner, ATR, Donchian, ADX, volume de agressão (quando o feed tiver), e os do catálogo F19 | P1 | R/A | Paridade numérica com o registro e com o MQL5 de referência; CCI só após IND-CCI-01 |
| MP-CHT-07 | Parâmetros e cores com prévia ao vivo antes de confirmar | P1 | R | — |
| MP-CHT-08 | Painéis inferiores para osciladores | P1 | + | — |
| MP-CHT-09 | Destacar o gráfico para janela; voltar ao fechar | P1 | R | Seção 11.10 |
| MP-CHT-10 | Vários gráficos em grade (2, 4, 6) sincronizáveis por ativo/TF/cruz | P2 | + | — |
| MP-CHT-11 | Marcas de operações históricas (entrada, saída, motivo) | P1 | + | Da base de deals |
| MP-CHT-12 | Replay do dia a partir de ticks gravados | P3 | + | Sem enviar ordens no replay |
| MP-CHT-D-01 | Desenho: linha, horizontal, raio, seta, Fibonacci, caneta, texto, retângulo, régua | P1 | R | Modo contínuo; Esc encerra |
| MP-CHT-D-02 | Editar cor, espessura, tamanho do texto | P1 | R | — |
| MP-CHT-D-03 | Limpar todos os estudos (com desfazer) | P1 | R | Ctrl+Z |
| MP-CHT-D-04 | Modo cruz com distância em pontos e % | P1 | R | — |
| MP-CHT-D-05 | Desenhos persistidos por ativo e opcionalmente por TF | P1 | + | `_mt5p_drawings` |
| MP-CHT-T-01 | Ordens, SL, alvos e posição como linhas interativas | P1 | R | Estado observado; pendente diferenciado de confirmado |
| MP-CHT-T-02 | Shift+clique cria pendente no preço | P1 | R | Tipo inferido e mostrado antes de confirmar |
| MP-CHT-T-03 | Arrastar linha para modificar | P1 | R | Intenção `modify`; linha volta se recusada |
| MP-CHT-T-04 | Arraste imediato com fantasma e *snap* ao tick | P1 | + | Seção 4.5 |
| MP-CHT-T-05 | Arrastar da linha da posição para criar SL/TP | P1 | R | Lado define SL ou TP |

### 12.7 Performance, calendário e auditoria

| ID | Requisito | Pri. | Orig. | Aceite |
|---|---|---|---|---|
| MP-PERF-01 | Curva intradiária de 1 s, janela 24 h ou período | P1 | R | Amostras do coletor; lacunas visíveis |
| MP-PERF-02 | Consolidada × comparação por robô | P1 | R | Curvas por magic somam a consolidada (teste) |
| MP-PERF-03 | Resultado diário, distribuição ganho/perda/zero, sequências | P1 | R | Definições da seção 14 |
| MP-PERF-04 | Cartões ao vivo | P1 | R | Atualização ≤ 1 s |
| MP-PERF-05 | Ranking com colunas escolhíveis, tela cheia e CSV | P1 | R | CSV com cabeçalho e unidade |
| MP-PERF-06 | Lucro × prejuízo e matriz estatística | P1 | R | Seção 14 |
| MP-PERF-07 | Operações com MFE/MAE, duração, custos, motivo | P1 | R/A | Fonte e resolução do MFE/MAE declaradas (tick, M1) |
| MP-PERF-08 | Conferência no formato do relatório do MT5 | P1 | R | Seção 14.4 |
| MP-PERF-09 | Manual × automático separados | P1 | + | Por magic |
| MP-CAL-01 | Calendário mensal e anual com navegação por ano | P1 | R | — |
| MP-CAL-02 | Detalhe do dia por robô e ativo | P1 | R | — |
| MP-AUD-01 | Trilha de auditoria por intenção | P1 | + | Todos os eventos da seção 6.4 |
| MP-AUD-02 | Divergência projeção × MT5 com causa | P2 | A | Regra INV-4 |

### 12.8 Paridade com o app atual (MP-PAR)

| ID | Requisito | Pri. | Aceite |
|---|---|---|---|
| MP-PAR-01 | Dados: extrair, atualizar, ticks, book, qualidade, resample, exportar, dossiê | P1 | Matriz 17.2 |
| MP-PAR-02 | Jornada do ativo | P1 | Quatro passos com próximo passo destacado |
| MP-PAR-03 | Análise e Laboratório | P1 | Matriz 17.2 |
| MP-PAR-04 | Backtests Python e Strategy Tester, campanhas, retomada por checkpoint | P1 | Matriz 17.2 |
| MP-PAR-05 | Robôs: catálogo, importação, contrato, pipeline, bateria, presets, demo, monitor, controles | P1 | Matriz 17.2 |
| MP-PAR-06 | Recursos: Drive, backup, armazenamento, higiene | P1 | Matriz 17.2 |
| MP-PAR-07 | Atividade e notificações | P1 | Matriz 17.2 |
| MP-PAR-08 | Dossiê (DASH) | P2 | Aceites do plano DASH |
| MP-PAR-09 | Configurador guiado de presets (LAB-09) | P2 | Aceites LAB-09 |

### 12.9 Plus transversal

| ID | Requisito | Pri. | Aceite |
|---|---|---|---|
| MP-RSK-01 | Painel de risco ao vivo (PLUS-2) | P1 | Valores vindos da Safety/serviço de risco |
| MP-LAY-01 | Layouts salvos e restaurados (PLUS-6) | P1 | Restaura janelas, painéis, abas e filtros |
| MP-CMD-01 | Paleta de comandos (PLUS-7) | P2 | Todas as navegações e ações seguras |
| MP-ALR-01 | Alertas com notificação do sistema (PLUS-8) | P2 | Disparo ≤ 1 s após a condição |
| MP-JRN-01 | Notas e etiquetas por operação (PLUS-9) | P2 | — |
| MP-KIL-01 | PARAR TUDO global e por instância (PLUS-12) | P1 | Aplica sem a UI depender do executor responder |

### 12.10 Extensibilidade (MP-EXT)

| ID | Requisito | Pri. | Aceite |
|---|---|---|---|
| MP-EXT-01 | Manifesto federado montado a partir dos registros existentes e exposto pela API | P1 | Nenhum quarto registro; seção 7.3 |
| MP-EXT-02 | Tabela versionada de correspondência de chaves entre registros (ex.: `linear_gradient` × `gradiente_fixo`) | P1 | Teste falha com chave órfã ou ambígua |
| MP-EXT-03 | Formulários, ajuda, conflitos e comparação de revisão gerados do manifesto | P1 | Teste de componente renderiza todos os métodos |
| MP-EXT-04 | Estágio de maturidade por destino lido em execução | P1 | Rebaixar o estágio retira o método da boleta sem nova versão |
| MP-EXT-05 | Definição de pronto verificada no CI (seção 7.7) | P1 | Build falha nos casos listados |
| MP-EXT-06 | Gráfico desenha planos e estudos só por primitivas declaradas | P1 | Método novo sem código de gráfico |
| MP-EXT-07 | Versão do método no plano e no preset; revisões antigas reabrem | P1 | Fixture com revisão anterior |
| MP-EXT-08 | Componente especializado como exceção registrada por chave | P2 | Listado no manifesto, com teste próprio |

### 12.11 Operação dos robôs (MP-ROB)

| ID | Requisito | Pri. | Aceite |
|---|---|---|---|
| MP-ROB-01 | Anfitrião na instância: anexar e remover Expert sem reiniciar o terminal | P1 | Spike S6 aprovado; teste no Wine e no Windows; falha de carga detectada |
| MP-ROB-02 | Implantação registrada com assinatura, hash, revisão do preset, recibo de inputs e magic | P1 | Seção 8.3; assinatura divergente recusa o início |
| MP-ROB-03 | Magic único por conta entre implantações e carteiras | P1 | Colisão recusa com o nome do conflito |
| MP-ROB-04 | Máquina de estados da seção 8.4 com sinal de vida | P1 | Sem sinal no prazo → DESCONHECIDO e alerta; nunca exibido como ativo |
| MP-ROB-05 | Comandos `robot.*` no envelope único das intenções | P1 | `session_control` migrado sem dois protocolos ativos; testes de reentrega e validade |
| MP-ROB-06 | Início com `play_issues` e consentimento preso ao contexto | P1 | Mesmo resultado das travas atuais; REAL só com T8.8 |
| MP-ROB-07 | Política de posições ao parar (manter gestão, zerar, deixar com stop no servidor) | P1 | Seção 8.6; testada no Tester e em DEMO |
| MP-ROB-08 | Trocar revisão = parar + iniciar, nunca inputs a quente | P1 | Novo recibo de inputs registrado |
| MP-ROB-09 | Reaplicar implantações após reinício do terminal e reconciliar posse | P1 | Pausada continua pausada; ambígua nunca tocada |
| MP-ROB-10 | Janela de atividade pelo `entry_calendar` | P2 | Fora da janela recusa entradas e mantém gestão |
| MP-ROB-11 | Negociação algorítmica desligada no terminal visível como bloqueio da plataforma | P1 | Leitura de `trade_allowed` pelo coletor |
| MP-ROB-12 | Orçamento agregado de risco entre robôs e manual | P1 | `HDK_PortfolioRiskGuard` integrado; início que estoura é recusado |
| MP-ROB-13 | Tela Robôs em operação e detalhe da implantação | P1 | Seção 8.9; só ações válidas para o estado |
| MP-ROB-14 | Ações em lote por instância | P2 | Mesma confirmação dos comandos individuais |
| MP-ROB-15 | Limite de implantações por instância e de sessões portáteis | P1 | Acima do limite, recusa com o motivo; consumo medido com 1, 5 e 10 robôs |
| MP-ROB-16 | Inspetor de decisões (LAB-08) a partir de `robot.decision` | P2 | Distingue decisão, pedido, fills e posição |

---

## 13. Requisitos não funcionais e orçamentos

Os números abaixo são metas a medir nos spikes e confirmar no aceite. Medição no host Jupiter
(Linux, MT5 no Wine) e em um Windows real; cada resultado registra host, carga e versão.

### 13.1 Desempenho e latência

| ID | Métrica | Meta (p95) | Limite (p99) |
|---|---|---|---|
| NFR-P1 | Tick no terminal → pixel no gráfico, medido por parcelas (18.1.3) | 100 ms | 250 ms |
| NFR-P2 | Tempo de quadro em pan/zoom com 5.000 candles e 3 indicadores | 16,7 ms | 33 ms |
| NFR-P3 | Troca de TF com dados em cache | 150 ms | 300 ms |
| NFR-P4 | Clique em Comprar → intenção gravada e entregue ao executor | 100 ms | 200 ms |
| NFR-P5 | Intenção entregue → `OrderSend` chamado, com o ciclo real do timer medido inclusive com fila ocupada | 50 ms + ciclo medido | 150 ms |
| NFR-P6 | Refiltrar Performance com 50 robôs × 10.000 trades | 300 ms | 800 ms |
| NFR-P7 | Abrir o app até cockpit utilizável (API já ativa) | 1,5 s | 3 s |
| NFR-P8 | Curva de 1 s de 30 dias (2,6 M pontos) visível | 500 ms (com redução LTTB no servidor) | 1 s |
| NFR-P9 | Tabelas com 100.000 linhas roláveis | quadro ≤ 16,7 ms (virtualização) | — |
| NFR-P10 | Gesto (cruz, zoom, pan, foco, linha fantasma) → resposta visual | próximo quadro | 2 quadros |
| NFR-P11 | `OrderSend` → retcode e retcode → fill | medido e registrado | — |

Quadros perdidos e travamentos acima de 50 ms são registrados junto com o tempo de quadro.
NFR-P11 não tem meta: depende do feed, da corretora, da rede e do mercado.

### 13.2 Confiabilidade

- Nenhuma intenção perdida ou duplicada (teste de injeção de falha: queda da API, do terminal, da
  rede da corretora, reinício do executor).
- Coletor reinicia sozinho; lacunas de amostra são registradas, nunca interpoladas como dado.
- UI tolera desconexão: indica estado "desatualizado" com idade do dado.
- Gravação em SQLite com WAL; escritor único por base; leituras concorrentes.

### 13.3 Recursos do host

Conforme a política de recursos do projeto e do host:

| Processo | RAM alvo | CPU ocioso |
|---|---|---|
| Frontend + shell | ≤ 500 MB | < 2% |
| API | ≤ 400 MB (sem trabalhos pesados) | < 2% |
| Coletor (por instância) | ≤ 120 MB | < 1% |

Trabalhos pesados (backtests, campanhas) continuam no runner existente, que regula concorrência
por CPU e memória (`[ROBOTS] batch_max_*`). O app mostra o próprio consumo no rodapé.

### 13.4 Segurança

- API só em `127.0.0.1`, chave aleatória por sessão, verificação de `Host` e `Origin` (mesmas
  regras do painel vivo, cobertas por teste).
- Comandos por catálogo fechado e parâmetros validados contra base/catálogo (padrão do painel
  vivo); nada de caminho de arquivo livre nem texto interpretado.
- Ações destrutivas ou de conta (zerar, PARAR TUDO, liberar REAL) exigem confirmação explícita
  (HTTP 428 + reenvio confirmado).
- Envelope de intenção com HMAC por instância; chave fora do Git.
- Logs sem segredo e sem a chave de sessão (o painel já não grava URLs).
- Frontend com CSP restritiva, sem scripts remotos em execução.

### 13.5 Acessibilidade e ergonomia

Contraste da F17, foco visível, navegação por teclado em toda tela, rótulos para leitor de tela nos
controles, estados nunca só por cor, escala de fonte, testes em 1280×800 (handheld) e monitor
amplo, DPI alto (LAB-10).

### 13.6 Tempo, fuso e números

- Três relógios explícitos: servidor (corretora), local e UTC. Gráfico e calendário em horário do
  servidor por padrão; base em `time_basis` configurado. O relógio usado aparece no eixo.
- "Dia" do calendário = sessão de negociação do instrumento (dossiê), não meia-noite local.
- Formatos pt-BR (vírgula decimal, R$), com moeda da conta em cada valor monetário.

### 13.7 Observabilidade

Logs estruturados (JSON) por componente, com `instance_id`, `intent_id`, `job_id`; métricas
internas (latências NFR-P1/P4/P5, filas, quedas de WebSocket); tela de diagnóstico.

### 13.8 Manutenibilidade

Contratos da API tipados no servidor (Pydantic) e tipos TypeScript gerados a partir do esquema
OpenAPI, verificados no CI (sem divergência manual). Componentes de UI documentados com exemplos.

---

## 14. Definições de métricas

Todas calculadas nos serviços existentes (`trade_analytics/stats.py`, `profit_factor.py`), por
operação fechada, com custos incluídos e explicitados. Uma "operação" é projetada dos fatos nativos
da conta (entrada até zerar, seção 18.1.4), corrigida por E14-CALC-01. Cada resultado traz a
versão das fórmulas (`METRIC_VERSION`, 18.1.7).

| Métrica | Definição |
|---|---|
| Resultado bruto | Σ lucro das operações sem comissão, taxa e swap |
| Resultado líquido | Σ (lucro + swap − comissão − taxa) |
| Taxa de acerto | `win_rate` = ganhadoras / total (contrato atual do código); `win_rate_decided` = ganhadoras / (ganhadoras + perdedoras). Zero pelo sinal do PnL; limiar de 1 tick só como classificação nova versionada (D16) |
| Fator de lucro | Σ ganhos líquidos / |Σ perdas líquidas|, com o status de `profit_factor.fields` exibido (sem perdas, sem operações, PnL inválido, legado sem denominador), nunca só "—" |
| Payoff | média de ganho / |média de perda| |
| Expectativa | resultado líquido / nº de operações |
| Drawdown topo a fundo | maior queda da curva de patrimônio (amostras do coletor) desde o topo anterior |
| Drawdown trade a trade | maior queda da curva de resultado acumulado por operação fechada |
| Tempo médio posicionado | média de (saída − entrada) para ganhadoras, perdedoras e total |
| Exposição de tempo | tempo com posição aberta / tempo de pregão do período |
| Maiores sequências | maior número consecutivo de ganhadoras e de perdedoras |
| MFE / MAE | maior excursão favorável e adversa durante a operação, com fonte (tick ou M1) declarada |

### 14.1 Consolidação

Curva consolidada = soma das curvas por magic **na mesma moeda**. Instâncias com moedas distintas
não se somam sem conversão declarada (fonte e horário da taxa).

### 14.2 Capital e percentuais

Percentuais só com capital inicial informado (carteira) ou saldo de referência explícito.

### 14.3 Amostra

Métricas com menos operações que o mínimo configurado recebem selo "amostra insuficiente"
(regra existente do Laboratório).

### 14.4 Conferência com o MT5

Quadro com os mesmos rótulos do relatório nativo (resultado, fator de lucro, nº de negociações,
ganhos/perdas, maiores, médias, sequências). Cada linha mostra valor MT5 Plus, valor do relatório
MT5 importado ou lido do terminal, e diferença. Diferença ≠ 0 exige causa medida (INV-4).

---

## 15. Stack tecnológica e decisões de arquitetura

Cada decisão abaixo vira um registro (ADR) no próprio documento ou em seção dedicada do plano,
com critério, spike e resultado medido.

### 15.1 Recomendação

| Camada | Escolha recomendada | Alternativas | Critério de decisão |
|---|---|---|---|
| Frontend | **TypeScript + React + Vite** | Svelte, Solid | Ecossistema de gráficos, tabelas e acoplamento; manutenção por agentes |
| Estado | **Zustand** (tela) + **TanStack Query** (dados do servidor) | Redux Toolkit | Simplicidade, assinaturas granulares |
| Gráfico de preço | **TradingView Lightweight Charts v5** (Apache-2.0, exige atribuição) com primitivas próprias para ordens e desenhos | KLineChart (Apache-2.0, desenhos prontos) | Spike S2: fps, primitivas de arraste, desenho |
| Gráficos analíticos | **Apache ECharts** (barras, rosca, calendário, curvas com LTTB) | uPlot para séries muito densas | NFR-P8 |
| Tabelas | **TanStack Table + TanStack Virtual** | AG Grid Community | NFR-P9, colunas escolhíveis, CSV |
| Layout acoplável | **Dockview** ou FlexLayout | golden-layout | Destacar/reacoplar, salvar layout |
| Componentes base | Radix UI (acessível) + CSS próprio com tokens | MUI, Mantine | Acessibilidade, identidade própria |
| Shell desktop | **Decidir no spike S1** entre **Tauri 2** e **Electron** | PySide6 + QtWebEngine | Ver 15.2 |
| API | **FastAPI + Uvicorn** (ASGI, WebSocket, Pydantic) | Flask + flask-sock; Starlette pura | WebSocket nativo, contratos tipados, OpenAPI |
| Tipos | `openapi-typescript` no build | — | Sem tipos à mão |
| Executor | **MQL5** em HADOUKEN, sobre Safety | — | INV-1 |
| Testes frontend | Vitest, Testing Library, Playwright (E2E e componente), axe | — | — |

### 15.2 Shell desktop (spike S1)

| Critério | Tauri 2 | Electron |
|---|---|---|
| Renderização no Linux | WebKitGTK (desempenho de canvas/WebGL varia por versão e GPU) | Chromium embutido, previsível |
| Renderização no Windows | WebView2 (Chromium) | Chromium |
| RAM típica | Menor | Maior (≈ 150–300 MB a mais; hipótese a medir) |
| Janelas múltiplas, bandeja, atalhos globais | Sim | Sim |
| Toolchain | Rust (rustup, cargo) | Node |
| Tamanho dos downloads de toolchain | Rust > 70 MB (download manual pela política) | Binário Electron ≈ 100 MB (download manual pela política) |

**Medir no Jupiter:** NFR-P1, P2, P8 e P9 com o mesmo frontend nas duas cascas, RAM em 1 h e
estabilidade com dois monitores. Escolher a de melhor resultado dentro dos orçamentos; empate
favorece Tauri pelo consumo. O frontend fica independente da casca (só fala HTTP/WS com a API),
então a casca pode ser trocada sem reescrever telas. Na F0, o frontend roda também no navegador
do sistema apontando para a API, o que permite desenvolver antes da decisão.

### 15.3 Por que não continuar no Tkinter ou ir para Qt

- Tkinter não tem aceleração de renderização para gráficos de preço com dezenas de milhares de
  pontos e arraste interativo; Matplotlib não é motor de tempo real.
- PySide6/Qt resolveria desempenho, mas o ecossistema de gráficos financeiros interativos,
  tabelas virtualizadas e layouts acopláveis é mais maduro na web, e o projeto já tem painéis HTML
  e servidor local com o modelo de segurança pronto. Qt fica como alternativa registrada.

### 15.4 Dependências novas

- Python (`requirements.txt`, só quando o código usar): `fastapi`, `uvicorn`, `pydantic` (já
  transitiva), `websockets` ou `uvicorn[standard]`. Flask permanece até a consolidação (15.3).
- Frontend: lockfile próprio do gerenciador escolhido (pnpm recomendado) na pasta do frontend.
- **Downloads acima de 70 MB** (Node, Rust ou Electron, caches de pacotes) seguem a regra manual da
  coleção: origem, versão, tamanho, hash e destino registrados antes; executados pelo proprietário.
- Nada instalado globalmente; toolchains em local gerenciado do projeto ou do usuário, registrados.

---

## 16. Estrutura no repositório

Proposta mínima, a confirmar na F0 e registrar no README:

| Caminho | Conteúdo |
|---|---|
| `mt5_extracao/api/` | Aplicação FastAPI: rotas por domínio, WebSocket, sessão, esquemas Pydantic |
| `mt5_extracao/collector/` | Coletor residente: supervisor, worker por instância, compactação |
| `mt5_extracao/execution_intents/` | Jornal de intenções, envelope, canal, compiladores de plano, reconciliação (sem `order_send`) |
| `mt5_extracao/capabilities/` | Manifesto federado e tabela de correspondência de chaves; lê os registros existentes, sem duplicá-los |
| `frontend/` | Aplicação TypeScript (Vite), com `src/`, testes e lockfile |
| `desktop/` | Casca escolhida (Tauri ou Electron) e empacotamento |
| `repos/hadouken/Experts/HADOUKEN/MT5Plus/` | Executor MQL5, primitivas, máquina de estados das pernas e manipuladores de métodos reativos, no repositório HADOUKEN |
| `docs/propostas/MT5_PLUS_ESPECIFICACAO.md` | Este documento |

Regras: `tkinter` continua proibido no núcleo; `api/` e `collector/` não importam `ui/`;
`MetaTrader5` só via `mt5_backend.py`. Builds do frontend (`frontend/dist`, `node_modules`) e da
casca ficam fora do Git.

**Nome do produto.** "MT5 Plus" no app, launcher, atalho e documentação. Renomear o pacote Python
(`mt5_extracao`), o comando `mt5x` ou o repositório GitHub é mudança de contrato público com custo
alto e fica para decisão própria (D5).

---

## 17. Migração a partir do Tkinter

### 17.1 Estratégia

Substituição gradual (*strangler*): o Tkinter continua sendo a interface oficial até cada área
atingir paridade comprovada no MT5 Plus. As duas interfaces usam os mesmos serviços e a mesma base;
nenhuma lógica é copiada. Durante a convivência, o launcher oferece as duas, com o MT5 Plus marcado
como prévia.

### 17.2 Matriz de paridade (a preencher na F0)

Cada linha é uma ação alcançável hoje. Colunas: ação, módulo Tk atual, serviço chamado, rota da API,
tela MT5 Plus, teste E2E, estado. Fontes do levantamento: `ui_manager.py` (abas Ativos e Atividade,
menus), `ui/*.py` (cerca de 40 módulos), comandos interativos da CLI, ações do painel vivo
(`robots/panel_server.py: ACTIONS`) e seções do Dashboard. A F0 gera a lista automaticamente
(varredura de callbacks e de `ACTIONS`) e a completa à mão.

### 17.3 Consolidação de servidores locais

| Hoje | Destino | Critério de remoção |
|---|---|---|
| `robots/panel_server.py` (painel vivo, stdlib) | Rotas de ação da API com o mesmo catálogo fechado | Todas as ações com teste equivalente na API |
| `dashboard/server.py` (Flask, somente leitura) | Seção Dossiê da API/frontend | Aceites DASH atendidos |
| Templates HTML/JS dos painéis | Telas do frontend | Paridade visual e funcional |

A remoção segue a regra de compatibilidade: motivo, comportamento e critério documentados; até lá,
os servidores antigos continuam funcionando.

### 17.4 Desativação do Tkinter

Em 15/12/2026 o proprietário orientou congelar a evolução do cliente legado e arquivá-lo para descarte posterior.
O [registro dos dois acervos](../repasse/MT5_PLUS_PARECER_20261215.md) identifica as versões preservadas.
As novas telas pertencem ao Plus. O congelamento mantém os testes compartilhados e o funcionamento de transição.
A retirada definitiva depende dos critérios abaixo.

Só com: matriz 100% verde, uso do MT5 Plus como interface principal por período definido pelo
proprietário, Windows real validado, as condições adicionais da seção 18.1.10 e decisão explícita (D9). Até lá, mudanças nos serviços
continuam testadas pelos dois clientes.

---

## 18. Fases, entregas e aceites

Cada fase é dividida em PRs pequenos (uma tarefa por PR, regra do projeto). Ordem condicionada à
fila P0 (D1).

| Fase | Entrega | Depende de | Aceite |
|---|---|---|---|
| **F0 · Fundação e decisões** | ADRs; spikes S1 (casca), S2 (gráfico), S3 (canal de comandos), S4 (Serviço MQL5 pode operar?), S5 (duas pontes no Wine), S6 (anfitrião de robôs sem reiniciar o terminal); matriz de paridade; tabela de correspondência de chaves e esquema do manifesto (MP-EXT-01/02); esqueleto de `api/` com sessão e saúde; frontend mínimo no navegador; matriz de paridade verificável no CI, catálogo competitivo e marco profissional (18.1.2) | — | Relatório de spikes com números medidos no Jupiter; as três provas do marco; decisões registradas; nenhuma mudança de comportamento do app atual |
| **F1 · API de leitura e streaming** | Rotas de instâncias, símbolos, barras, ticks, conta, posições, ordens, deals, robôs, resultados do Laboratório, manifesto de capacidades; WebSocket com tópicos; tipos gerados; testes de consistência do manifesto no CI (MP-EXT-05) | F0 | Testes de contrato; NFR-P1 no navegador com FakeMT5 e com Wine real |
| **F2 · Casca, design system e cockpit** | Casca escolhida, tokens, componentes, navegação, barra global, Visão geral, Atividade, Configurações básicas | F1 | Acessibilidade (axe sem violações sérias), temas, 1280×800, layouts salvos |
| **F3 · Coletor e multi-instância** | MP-INS, MP-COL, retenção, backup/importação, chave multi-instância até a base (MP-DAT-01), fatos nativos da conta (18.1.4) | F1 | 8 h com 2 instâncias dentro do orçamento; reinícios sem perda; pacote importado igual ao exportado |
| **F4 · Performance e Calendário** | MP-PERF, MP-CAL, MP-TAG, MP-CST, conferência MT5, métricas versionadas (18.1.7) | F3, E14-CALC-01, E14-METRIC-01 | Conferência com relatório MT5 sem diferença não explicada em conta DEMO com operações reais de teste |
| **F5 · Gráfico** | MP-CHT (sem trading) e MP-CHT-13, inventário de indicadores (18.1.8), desenhos, destacar, grade, grade de cotações (MP-WL), fita e fluxo de leitura (MP-FLX-02, 03, 05) | F1 | NFR-P2/P3; paridade de indicadores; IND-CCI-01 antes do CCI |
| **F6 · Executor e boleta (DEMO)** | Ordem simples em DEMO nos modos de conta alvo antes de planos de várias pernas (18.1.5); executor MQL5 com as primitivas e a máquina de estados de pernas completas (seção 6.5), jornal de intenções, canal, planos de uma perna, MP-BOL-01..10, MP-PLN-01..06, MP-AUD, MP-KIL, carteiras, formulários gerados (MP-EXT-03) | F3, F4 (fatos da conta e métricas), F5, Safety qualificada para o modo da conta; em netting/exchange, E14-SCOPE/EXEC já no primeiro envio | Strategy Tester com intenções simuladas; DEMO com injeção de falhas; zero duplicata; NFR-P4/P5 |
| **F7 · OCO, BE, trailing, gradientes e chart trading** | MP-OCO, MP-POR, MP-CHT-T, DOM negociável (MP-FLX-01), MP-PLN-07; gradientes estáticos e reativos (MP-PLN-08..10) à medida que cada método atinge o estágio DEMO | F6, E14-SCOPE-01, E14-EXEC-01 (netting); por gradiente: T12.4, T12.5, F19-PESQ-11..16 | Testes de corrida no Tester; DEMO hedging e netting; proteções seguem com UI fechada; cada gradiente entra sem mudar o contrato do executor |
| **F8 · Robôs em operação (DEMO)** | MP-ROB-01..16: anfitrião, implantações, estados, comandos no envelope único, políticas de parada, reinício, risco agregado, tela Robôs em operação | F3, F6, spike S6, `HDK_PortfolioRiskGuard` integrado | Tester e DEMO com 1, 5 e 10 implantações dentro do orçamento; reinício do terminal reaplica e reconcilia; DESCONHECIDO detectado; parada de emergência com a interface desligada |
| **F9 · Paridade do Laboratório, Backtests e Robôs** | MP-PAR-01..09, quatro percursos do Laboratório (18.1.8), MP-DAT-02/03, replay de mesa (MP-RPL, após D18) | F2; MP-RPL-02 após F7 | Matriz de paridade verde nessas áreas; percursos de ponta a ponta |
| **F10 · Conta real, endurecimento e decisão sobre o Tkinter** | Gates T8.8 na boleta e nos robôs, Windows real, desempenho final, desativação proposta | F4–F9, período DEMO definido | Benchmark de tarefas registrado (18.1.9); checklist T8.8; aceite Windows; decisão D9 |

Paralelismo possível (sem conflito de arquivos): F4 e F5 depois de F3/F1; F9 a partir de F2; F8 depois de F6, em paralelo com F7 quando não tocarem os mesmos arquivos do executor.
Cada fase atualiza o [plano de trabalho](../PLANO_DE_TRABALHO.md) e a continuidade quando for
iniciada; este documento não altera o painel de status.

### 18.1 Revisão técnica: implementação do código e das ações

Parecer técnico de 07/12/2026, feito por outro agente a pedido do proprietário, sobre o commit
`ce6fbb2` desta especificação contra o App em `831f8ba`, HADOUKEN e Safety locais. A avaliação foi
estática. A conclusão: aprovar uma **F0 revisada** e devolver o restante para revisão. Esta
subseção converte o parecer em código, ações e aceites. Onde ela muda um ponto do corpo, o corpo
foi corrigido e aponta para cá.

#### 18.1.1 Conferência das afirmações

Cada afirmação factual foi conferida no código antes de entrar aqui.

| Afirmação do parecer | Evidência | Resultado |
|---|---|---|
| `_trade_ledger` é chaveado por execução e regravado por inteiro | `trade_analytics/ledger.py`: `PRIMARY KEY (run_id, seq)`; `save_trades` apaga as linhas do `run_id` antes de inserir | Confirmado; a seção 10 foi corrigida (18.1.4) |
| Taxa de acerto do código difere da seção 14 | `trade_analytics/stats.metrics`: `len(wins) / n`, com ganho/perda pelo sinal do PnL; a seção 14 excluía zeradas do denominador e usava limiar de 1 tick | Confirmado; 4 ganhos, 4 perdas e 2 zeros dão 40% no código e 50% na seção 14 (18.1.7) |
| São 12 estratégias Python, não "15+" | `strategies/__init__.py`: `REGISTRY` com 12 classes | Confirmado; a seção 2 foi corrigida |
| O dossiê usa o símbolo como chave | `instrument_dossier.py`: `symbol TEXT PRIMARY KEY` | Confirmado; dois servidores com o mesmo símbolo se sobrescrevem (18.1.6) |
| O book é amostrado com relógio local | `book_collector.py`: "O MT5 não informa o horário do book: usa-se o relógio do computador" | Confirmado (18.1.6) |
| A re-simulação tem 15 modos | `trade_analytics/execution/modes.py`: 15 `Mode(` | Confirmado (18.1.8) |
| ADX fica fora do registro de indicadores | `strategies/indicators.py: adx` | Confirmado (18.1.8) |
| Interação manual no Tester visual é lacuna documentada | [replay_painel_manual](../sdk/replay_painel_manual.md#lacuna-manual-comprovada-e-preservada) | Confirmado (18.1.6) |
| Ordem de chegada de `OnTradeTransaction` não é garantida; `ChartApplyTemplate` só enfileira | Documentação oficial do MQL5 | Aceito como premissa; a seção 6.5.5 e a 8.2 foram corrigidas |

Correção encontrada na mesma conferência: `trade_analytics/calendar` é o **calendário econômico**
(eventos e notícias), não um calendário de resultados. O Calendário de resultados é capacidade nova
(seções 4.4 e 11.2 corrigidas).

#### 18.1.2 F0 revisada e marco profissional

A F0 passa a terminar num **marco profissional** com três provas na mesma prévia:

1. **Gráfico responsivo sob carga.** Uma e duas instâncias, grade de até seis gráficos, book e
   fita em rajada, janela destacada, base sendo gravada e uma campanha concorrente dentro do
   orçamento do host.
2. **Ordem simulada rastreável do clique ao fill.** Jornada cotação → boleta → evento de execução →
   posição → Performance, primeiro com dados gravados e executor simulado.
3. **Estudo real do MT5X reaberto.** Jornada Dados → gráfico → estudo → campanha ou resultado →
   preset com evidência, com os mesmos dados, filtros e resultados do app atual.

| Item | Código | Ações | Aceite |
|---|---|---|---|
| Matriz de paridade verificável | Gerador em `mt5_extracao/api/parity.py`, que varre callbacks do Tk (`ui_manager.py`, `ui/*.py`), `robots/panel_server.py: ACTIONS` e comandos da CLI; dados em `tests/fixtures/mt5_plus_parity.json` | Uma linha por ação, modo, indicador ou métrica, com dependência, origem de dados, tela, estados de erro e evidência | Teste no CI falha com ação existente sem linha ou linha sem destino; inclui favoritos, benchmark, Registro de estudos, exportação múltipla, restauro do estudo, presets antigos e ações do painel HTML |
| Jornada de pesquisa | `api/` rotas de leitura do Laboratório; `frontend/` gráfico + estudo | Abrir ativo → estudo → campanha → preset | Resultados e filtros iguais aos do Tk na mesma base |
| Jornada operacional | `execution_intents/` com executor simulado; `collector/` reproduzindo fatos gravados | Clique em Comprar → evento → posição → linha em Performance | Os quatro instantes da 18.1.3 medidos e registrados |
| Prova de carga | `scripts/mt5_plus_bench.py` (medição, sem estresse) | Cenários da prova 1 | Tempo de quadro e RAM da composição inteira (terminal, Wine, WebView, GPU, workers) registrados com host e versão |
| Catálogo competitivo | Documento de referência na F0 (18.1.9) | Levantamento por produto, edição, mercado e feed com fonte oficial | Cada item da mesa escolhida tem origem; nada é atribuído a concorrente sem fonte |
| Casca desktop | Mesmo protótipo nas duas cascas (spike S1) | Monitores, escala, Wine, consumo total | A diferença de RAM da seção 15.2 é tratada como hipótese até a medição |

#### 18.1.3 Streaming e medição de latência

O descarte de deltas intermediários da seção 9.2 vale só para estado de tela. Os tópicos passam a
ter **classe**, declarada num registro único em `mt5_extracao/api/topics.py`:

| Classe | Tópicos | Regra |
|---|---|---|
| **Estado conflável** | cotação corrente, conta, preço visível, cartões | Último estado por quadro, depois de atualizar os cálculos que dependem da sequência |
| **Sequência de mercado** | ticks, barras em formação, fita, volume, extremos de candle, indicadores dependentes da sequência | O backend consome toda a sequência disponível; a redução acontece só no desenho. `symbol_info_tick` dá o último estado; `copy_ticks_from` é o histórico incremental, com contrato próprio |
| **Trilha durável** | intenções, ordens, fills, decisões, travas, eventos de robô, auditoria | Sequência por tópico, gravação antes da publicação e retomada por `seq` sem lacuna; nunca descartada |

Medição em parcelas, cada uma com instrumento próprio (`api/metrics.py` e eventos do executor):

| Percurso | Instantes medidos | Aceite |
|---|---|---|
| Gesto → resposta visual (NFR-P10) | evento de entrada → quadro desenhado | Próximo quadro; tempo de quadro p95/p99, quadros perdidos e travamentos durante interação |
| Tick → pixel (NFR-P1) | tick no terminal → leitura → ponte → cálculo → transporte → quadro | Cada parcela registrada. Com varredura de 100 ms e chegada uniforme, só a espera consome ≈ 95 ms no p95; a meta de 100 ms exige varredura mais curta ou eventos empurrados pelo executor, provado no spike S5 |
| Clique → fill (NFR-P4, P5, P11) | UI reconhece → intenção gravada → `OrderSend` chamado → retcode → fill | Ciclo real do timer medido inclusive com a fila do executor ocupada; aceite e fill são estados diferentes |
| Filtros e histórico (NFR-P6, P8) | consulta fria e quente; troca rápida de filtro | Consultas antigas canceladas; a redução da série preserva extremos; estatísticas vêm da resolução contratada, não da série reduzida |

#### 18.1.4 Fatos nativos da conta

Acrescentar `instance_id` ao `_trade_ledger` não o transforma em diário vivo. A conta passa a ter
fatos próprios, com identidade e proveniência, e as operações são **projetadas** a partir deles:

| Item | Código | Ações | Aceite |
|---|---|---|---|
| Fatos da conta | `collector/account_facts.py`; tabelas `_mt5p_account_deals`, `_mt5p_account_orders`, `_mt5p_cash_flows` (depósito, saque, correção, crédito), chave natural `login + servidor + ticket`, campos originais do MT5 preservados | Ingestão incremental por `time_msc`; recuperação de lacuna pelo histórico | Reingestão idempotente; nenhum campo original descartado |
| Projeção de operações e ciclos | `collector/projection.py`, usando os reconciliadores e cálculos comuns de `trade_analytics` | Recalcular quando chega deal atrasado ou correção | Cada operação aponta para os deals que a compõem; Performance explica o resultado até o fill |
| Separação da pesquisa | `_trade_ledger` intocado | — | Histórico de pesquisa legível como hoje |
| Mesma conta vista por dois terminais | Deduplicação por `login + servidor` no coletor | Segundo terminal marcado como leitor da mesma conta | Sem dupla contagem (teste com FakeMT5 duplo) |
| Restauro de backup | `MP-BKP` | Importar histórico | Implantações e intenções restauradas ficam inativas até nova decisão operacional |

#### 18.1.5 Execução: casos que decidem a operação em B3

| Item | Código | Ações | Aceite |
|---|---|---|---|
| **Ordem simples primeiro em netting/exchange** | Executor (`MT5Plus/`), estado por símbolo | Primeira demonstração em B3 só com ordem simples | Qualificação por corretora × instrumento × modo de conta antes de OCO, gradientes e concorrência manual × robô |
| **Reconciliação por estado** | `execution_intents/reconcile.py` e manipulador no executor | Após cada evento, ler posições, ordens e deals e recalcular a posse | Teste com eventos fora de ordem, saída limite × stop × nova entrada concorrentes e ordem residual que reabriria ou inverteria a posição; posse ambígua bloqueia ação automática e alerta |
| **Resultado incerto** | Executor + `reconcile.py` | Queda do terminal entre `OrderSend` e a gravação do desfecho | Recuperação por ordens, deals e posições; INCERTA persiste quando a evidência é inconclusiva; ausência numa leitura de histórico nunca autoriza novo envio |
| **Reserva de risco antes da admissão** | `HDK_PortfolioRiskGuard` com reserva atômica por conta (arquivo com trava ou variável global do terminal), consultada pela boleta e pelos Experts | `plan.submit` e `robot.start` reservam; fill consome; cancelamento libera | Duas admissões concorrentes não ultrapassam o orçamento; com dois terminais na mesma conta vale a decisão D19 |
| **PARAR TUDO verificável** | Executor + `HDK_RiskGuard` + coletor | Bloquear entradas, cancelar pendentes, zerar o escopo | Três resultados mostrados separadamente, cada um confirmado no terminal; o alcance do arquivo comum por instância e prefixo Wine é testado |
| **Stop obrigatório na ordem simples** | Validação da intenção (API) e executor | Comprar sem SL numa carteira com stop obrigatório | Recusa com a política efetiva, mesmo que o formulário aceite SL/TP opcionais |
| **Pendentes por instrumento** | Executor e dossiê | Mercado, limite, stop, stop-limit | Aceite por instrumento com validade, tick de preço, passo de lote, política de preenchimento e restrições vigentes |
| **Arraste com versão observada** | `plan.modify`/`modify` com versão; gráfico | Arrastar SL, alvo ou pendente | Recusa volta ao preço confirmado; fill durante o gesto cancela a modificação e mostra o novo estado |
| **Gestão da posição** | Primitivas do executor (6.5.2) | Aumentar, reduzir, fechar parcial, cancelar saldo, zerar por escopo, anexar proteção, BE, trailing por ATR ou barras, stop guiado, saída por sinal, tempo ou fim de sessão | Cada ação disponível conforme o manifesto e o modo da conta |
| **Inverter** | Executor | Inverter posição | Volume calculado da posição reconciliada e do alvo desejado; "2×" só na inversão simétrica de volume conhecido |
| **OCO e parciais** | Plano de posição | Entrada parcial, meta parcial, recusa do broker, reinício | Origem do volume definida em cada momento; ordens irmãs canceladas; saldo residual e ajuste de stop provados; a tela distingue proteção **confirmada no servidor** de proteção que **depende do terminal em execução** |
| **Gradientes** | Compiladores e manipuladores (6.5.3) | Linear fixo, ATR congelado, direcional com reposição, vetor de lotes, harmônico; reancoragem como política própria; hedge bidirecional com destino na matriz | Pior caso considera sequência de fills, exposição, margem, custos e gap; limite projetado e perda realizada em gap aparecem como valores distintos |
| **Anfitrião de robôs** | Executor | `robot.start` | `ChartApplyTemplate` só enfileira: ATIVO exige `robot.loaded` com recibo de inputs e permissão de negociação conferida |
| **Robôs ao vivo** | `robot.*` (8.5) | PLAY, PAUSE, RESUME, STATUS, FLATTEN, STOP | Bloquear entradas, manter gestão, cancelar pendentes, zerar e remover o Expert são ações distintas, cada uma com resultado observado |

#### 18.1.6 Mesa de operação, dados e multi-instância

Requisitos novos. Fluxo de mercado é a maior lacuna competitiva; cada item declara a capacidade do
feed conectado (feed atrasado, volume de ticks ou real, agressor informado, estimado ou ausente,
profundidade efetiva).

| ID | Requisito | Código | Ações | Aceite |
|---|---|---|---|---|
| MP-FLX-01 | Escada negociável (DOM) com ordens próprias, clique para enviar e arrastar | Componente do frontend + intenções existentes | Clique por lado, arraste de ordem | Mesmos aceites da boleta e do arraste (18.1.5) |
| MP-FLX-02 | Times & Trades com filtros por lado e lote | `collector/` leitura de ticks com flags | Filtrar, pausar, destacar grandes negócios | Sequência completa (classe "sequência de mercado") |
| MP-FLX-03 | Volume at Price, delta, CVD e velocidade da fita | Serviço Python novo, não JS (INV-9) | Ativar no gráfico | Unidade e cobertura declaradas; proxy por candle rotulado como exploratório |
| MP-FLX-04 | Footprint e identificação de agentes | — | — | Só se a edição e o feed fornecerem; decisão D17 |
| MP-FLX-05 | Histórico de book com resolução declarada | `book_collector.py` (relógio local hoje) | — | A tela informa que é amostra periódica com relógio local; histórico de cada alteração exige fonte própria |
| MP-WL-01 | Grade de cotações ao vivo com listas, colunas, ordenação e alertas | `frontend/` + tópico de estado conflável | Vincular à seleção do gráfico e da boleta | Troca de ativo propaga aos painéis vinculados |
| MP-WL-02 | Triagem A/B/C acessível pela lista | Serviço de triagem existente | Abrir triagem do ativo | Mesmo resultado da triagem atual |
| MP-RPL-01 | Replay de mesa com relógio virtual, pausa, passo e velocidade | Serviço de replay novo sobre ticks gravados | Controles de replay | Isolamento: nenhuma intenção real sai durante o replay |
| MP-RPL-02 | Boleta simulada isolada no replay | Simulador de ordens (decisão D18) | Operar no replay | Fidelidade declarada: ticks, negócios ou book; liquidez do livro ao vivo não é reproduzida |
| MP-CHT-13 | Presets de gráfico, vínculo configurável entre painéis, restauração por monitor e DPI, múltiplas escalas, navegação histórica contínua, volume por preço | `frontend/` + `_mt5p_layouts` | Salvar e aplicar preset; vincular painéis | Restauração correta com monitor removido e DPI diferente |
| MP-DAT-01 | Chave multi-instância até a base | Dossiê com chave `(servidor ou origem do feed, símbolo)`; caches, streaming, filtros e exportações com `instance_id` | — | Dois servidores com EURUSD mantêm calendário, margem e preenchimento próprios (migração aditiva) |
| MP-DAT-02 | Percursos de dados recuperáveis | Serviços de extração existentes | Primeira carga, incremental, retomada por bloco, cancelamento, lacunas e duplicidades, fallback M1, resample, ticks, book, fontes públicas B3/cripto, especificações | Origem, relógio, intervalo, qualidade e motivo de cobertura parcial exibidos; Jornada funciona com terminal indisponível |
| MP-DAT-03 | Exportação e gestão local | `data_exporter.py`, `resources/` | CSV, XLSX, Parquet, DuckDB, exportação múltipla, destino, backup cifrado, restauro e mesclagem | SQLite e PostgreSQL; leitura durante escrita; trabalhos reabertos entre versões |

#### 18.1.7 Métricas versionadas

| Item | Código | Aceite |
|---|---|---|
| Versão das fórmulas | `trade_analytics/stats.py` ganha `METRIC_VERSION`; cada resultado exibido traz a versão | Mudança de fórmula muda a versão e nunca reescreve resultado antigo |
| Taxa de acerto | Manter `win_rate` = ganhadoras ÷ total (contrato atual) e acrescentar `win_rate_decided` = ganhadoras ÷ (ganhadoras + perdedoras); zero pelo sinal do PnL, e o limiar de 1 tick só como classificação nova, versionada | As duas aparecem com nome distinto; decisão D16 |
| Sequências | Ordenação por saída e depois por ticket; empate documentado | Teste com saídas no mesmo milissegundo |
| Fator de lucro | `profit_factor.fields` com status | A tela mostra o status (sem perdas, sem operações, PnL inválido, legado sem denominador) em vez de "—" |
| Payoff e expectativa | `stats.py` | Declaram vazio, unidade, população e custos; a expectativa do Laboratório mantém intervalo por blocos de dias e amostra |
| Custos | Normalização única dos sinais de comissão, taxa e swap, com os campos originais | Rateio nas parciais e reversões, inclusive com entrada anterior ao filtro; valor do broker, estimado e divergência separados |
| Patrimônio e drawdown | Projeção de 18.1.4 | Saldo realizado, flutuante, aportes, retiradas e margem separados; drawdown intradiário observado, por operação fechada e percentual com bases declaradas; amostra de 1 s marcada como sujeita a perder extremos |
| Consolidação | Projeção de 18.1.4 | Soma por magic mostra resíduo: manual, terceiros e parcela sem atribuição comprovada; atribuição parcial em netting declarada |
| MFE/MAE e duração | Reaproveita as métricas de trajetória do Laboratório | Instante dos extremos, tempo até limiares, cruzamentos da entrada, retenção e devolução; fonte (tick, M1 ou ausente) e preço executável declarados; operações abertas tratadas como censura; exposição de carteira pela união dos intervalos |
| Calendário | Serviço novo | Sessão do instrumento, dia contábil e fuso exibido distintos; agrupamento por entrada ou saída declarado; célula com n, resultado, custo, dispersão e cobertura; conferência com o MT5 desce da diferença total às operações que a explicam |

#### 18.1.8 Indicadores, estratégias e Laboratório

| Item | Código | Aceite |
|---|---|---|
| Inventário de indicadores | Manifesto (seção 7) ganha família "indicador" lida de `analytics/indicator_registry.py`, `strategies/indicators.py` e do catálogo F19 | Uma linha por indicador e variante: produtor, parâmetros, aquecimento, fonte, barra em formação, valor confirmado, painel e evidência por destino |
| Medida × nível | Registro expõe séries de nível quando o gráfico desenha | Largura de banda é medida de contexto; desenhar a banda exige a série de níveis |
| Causalidade | Campo `available_at` por valor | Pivô visual desenhado no candle de origem; sinal causal só a partir da confirmação (fractais, ZigZag, Fibonacci, CHoCH, FVG, Super ATR simples e triplo) |
| Estágio individual | Manifesto | Envelopes, Regressão Linear, McGinley, Ultimate Oscillator, TRIX e KST com estágio próprio; CCI e agressão presos às correções registradas |
| Estratégias | Inventário lido do `REGISTRY` (12 hoje) | Cada chave aponta para parâmetros, relatório, preset, Expert correspondente e evidência em Python, Tester e DEMO |
| Modos da re-simulação e do Expert | Manifesto | Os 15 modos da re-simulação e os tipos de entrada, saídas e calendário do perfil do Expert aparecem com estado (disponível, regra do Expert, indisponível, somente pesquisa) |

Quatro percursos do Laboratório entram no aceite, com casos de ponta a ponta:

1. **Analisar.** Lentes por robô e por ativo, período, exclusão de notícias de alto impacto, execuções
   repetidas, horários, calendário, microestrutura, comparativo, execução, insights, relações e
   séries; no gráfico, seleção coordenada, confluências, defasagens, cobertura, regiões e notas;
   exportar e reabrir estudo. O recorte temporário da tela se distingue da janela gravada no preset.
2. **Compor.** Presets Default, Manual, Defensivo, Maximalista e Ultra, pacote e revisão, comparação
   antes de aplicar e elegibilidade por Expert; o configurador preserva composição, filtros e
   evidência até o preset aplicado.
3. **Validar e comparar.** Triagem A/B/C, registro de experimentos, campanhas com prévia e checkpoint,
   matriz ativo × TF × robô, resultados com falha e bloqueio, comparação entre Expert padrão, preset
   otimizado, Ultra e Ultra experimental, carteira de campeões e curadoria, com fonte e revisão
   congeladas, custo, amostra, walk-forward, robustez, Monte Carlo e lacunas. A seleção é congelada
   antes da reserva, com embargo e registro de tentativas.
4. **Qualificar para execução.** Ultra rastreável por Expert × símbolo × TF, fonte, modo de conta,
   custo e revisão; separar configurado, aplicado no Tester e exploratório; filtro horário candidato
   passa por procura → validação → reserva antes de virar política.

#### 18.1.9 Referência competitiva e critério de "superior"

- O vídeo continua como inventário de gestos. A segunda referência é um catálogo de Profit Pro e
  BlackArrow com **produto, edição, mercado e feed por item**, a partir da documentação oficial,
  preparado na F0.
- "Paridade" com um concorrente exige a cobertura de mesa escolhida por edição e feed, a
  qualificação das operações em B3 e a comparação medida.
- "Superior" só com comparação de **tarefas inteiras** nas mesmas condições (Windows, monitor,
  instrumento, horário, dados): abrir e sincronizar gráficos, trocar ativo/TF, enviar ou alterar
  ordem em ambiente de teste, achar um fill e reconstruir uma operação. Mede latência, cliques,
  perda de foco e esforço para confirmar o estado. O benchmark entra no aceite da F10.
- O diferencial a provar é o percurso completo: encontrar uma condição de mercado, testá-la fora da
  amostra, materializá-la num preset e explicar o que o robô fez.
- Editores de automação, ecossistema de extensões, controle remoto e aplicativo móvel dos
  concorrentes ficam fora do escopo até decisão explícita (D6, D17).

#### 18.1.10 Nova ordem das fases

| Mudança | Antes | Agora |
|---|---|---|
| Matriz de paridade | Preenchida na F0 e cobrada na F9 | Verificável no CI desde a F0 e usada no desenho de cada tela |
| Marco da F0 | Spikes e esqueleto | Marco profissional com as três provas de 18.1.2 |
| Dados e conta antes da boleta | F6 após F3 e F5 | DOM, fita e fluxo ligados à capacidade do feed; fatos da conta, métricas versionadas e correções E14 aplicáveis antes do aceite financeiro (F4) |
| Gate de netting/exchange | D1 citava F6–F8; a tabela citava F7 | Gate por capacidade: o primeiro envio em netting/exchange já exige a qualificação daquele modo; ordem simples em DEMO nos modos alvo antes de OCO, gradientes e concorrência manual × robô |
| Substituição do Tkinter | Matriz verde e Windows real | Também bases e presets anteriores, escrita concorrente controlada, restauração de contexto, Linux/Wine e a mesma composição de App, HADOUKEN e Safety identificada por versão |

---

### 18.2 Registro de implementação

#### Operar · mesa de negociação em 30/12/2026

O [guia da mesa](../MESA_DE_NEGOCIACAO_PLUS.md) descreve a origem dos preços, a ativação e
os cenários reproduzíveis. As verificações do App ficam em `test_plus_market_flow.py`,
`test_plus_market_flow_browser.py`, `test_plus_chart_drawings.py`, `test_mt5_plus_api.py`
e `test_mt5_plus_launcher.py`.

| Recorte | Disponível para conferência | Limite de aceite |
|---|---|---|
| F1/F5 · MP-CHT-02, MP-CHT-04, MP-CHT-09, MP-CHT-10, MP-CHT-D, MP-CHT-13 | Histórico adicional sob pedido na borda esquerda, janela destacada de consulta, bid, ask, última barra, dados da cruz, grade de 2/4/6 gráficos vinculáveis, desenhos, perfil de volume e zoom. Até oito configurações em `_mt5p_layouts` com origem e revisão | Até 5.000 velas no gráfico principal. O estado de preço não preserva todos os ticks. Grade de leitura com até 180 velas do terminal por painel. Tamanhos limitados à janela disponível. A aferição de NFR-P1 termina no callback de animação. |
| MP-FLX-01..03, MP-FLX-05 e MP-WL-01 | Escada com volume por preço ou acumulado, mapa do livro gravado, fita por janela de negócios, totais por preço, lista vinculada e alertas | O livro exige ofertas do provedor. O mapa usa até 60 fotografias por página da base local e 20 níveis por lado. A fita suspende os totais de um recorte truncado. Sem identificação de agentes. |
| MP-CHT-T, MP-BOL-01..06, 09 e 11 | Boleta rápida, arraste, revisão, recibos, gestão por carteira e inversão no diário SIM | Saldos SIM em ticks. A margem e o risco em moeda são consultas separadas ao terminal. A movimentação da escada e da boleta permanece local. |
| Treino B3 local | Diários independentes para seis cenários M1 fictícios de WIN e WDO, com revisão, escada e fita | Spread fixo de um tick e liquidação por fechamento. Sem cadastro ou consulta ao terminal. Exercita a interface e o diário. A paridade com dados de bolsa exige validação separada. |

F6–F8, NFR-P4/P5 e T8.8 seguem com seus gates de executor, Safety, modo de conta e ambiente.
O ensaio de consulta em DEMO não constitui aceite de execução.

#### Experiência do Plus · revisão da auditoria de 20/12/2026

Os recortes abaixo têm [histórico e evidência por revisão](../continuidade.md#experiencia-plus). A paridade de produto conserva os próprios gates.

- **UX-01** · [#592](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/592) · Interface e serviços · F2/F4 · MP-CAL-01, MP-PERF-03. O serviço interpreta Hoje e Ano até hoje no relógio do servidor e identifica a ausência do fuso. As demais janelas são móveis. A seleção usa a saída das fechadas ou a entrada das abertas. O agrupamento redistribui a seleção. A referência integral conserva o histórico. O recibo de revisão protege o detalhe e o CSV. QA de plataforma deve conferir fuso e sessão com o terminal nativo e repetir em Windows físico. O ensaio local não comprova a sessão do instrumento.
- **UX-02** · [#593](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/593) · Dados e Backtests · F9 · MP-PAR-01, MP-PAR-04. A revisão do lote usa os mesmos parâmetros da execução e informa a fonte de cada combinação. O serviço confere a matriz e os limites das séries recebidas, preserva clientes anteriores e continua usando os executores oficiais. A checagem de limites não verifica o conteúdo de cada barra. O histórico de qualidade vem dos blocos já gravados. QA de plataforma deve repetir o percurso com terminal nativo e Windows físico. Em UX-11, conferir aquecimento e qualidade de séries sem relatório.
- **UX-03** · [#594](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/594) · Performance e Calendário · F4 · MP-PERF-02, MP-PERF-09. As projeções da conta e o diário SIM permanecem separados. A leitura por posição exige conta, filtros e revisão idênticos. O motivo vem do código DEAL_REASON do último negócio ([MQL5](https://www.mql5.com/en/docs/constants/tradingconstants/dealproperties)). Para compras simples fechadas, o serviço de trajetórias usa Bid M1 com origem, recibos, conteúdo e deslocamento UTC conferidos. MFE e MAE medem variações observadas de preço. Uma venda exige Ask. O serviço recusa dados sem procedência, empates de recebimento, pernas ambíguas e consultas acima de dez mil barras. Os valores não entram nas métricas da conta. F3/F4 e E14 dependem de relatório nativo comparável, sessões históricas do instrumento, Ask e validação dos relógios em ambiente nativo. QA de plataforma deve repetir os testes no Windows físico.
- **UX-04** · [#595](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/595) · Design e interface · F2/F4 · MP-CAL-02, §11.13. As cores de leitura são específicas do Plus. A escala e os perfis ficam no navegador por endereço. A inclusão de filtros de conta é opcional e vinculada à aba. O painel da curva pode ser destacado por ação explícita. A janela recebe o mesmo elemento e o devolve quando fechada. Uma posição salva que não cabe na área atual volta ao centro. O perfil recupera agrupamento, colunas, gráfico principal, abas e período. Não armazena ordens ou parâmetros de execução. MP-LAY-01 permanece parcial para outros painéis e persistência entre endereços. A retirada de um monitor foi simulada por coordenadas indisponíveis. QA de plataforma deve testar monitores e DPI físicos no Windows. Atalhos configuráveis entram em UX-09.
- **UX-05** · [#596](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/596) · Navegação e conexão · F1–F3 · MP-INS-03, MP-DAT-02. Uma aba indicada na navegação prevalece sobre a aba salva e recebe foco. A carteira mantém a origem e o limite da consulta oficial. Risco parcial não recebe um total. A consulta de patrimônio usa a identidade confirmada da principal e uma janela ancorada em UTC, em até 24 trechos de uma hora. A marca de 24 h em Ordens sinaliza idade, sem mudar a janela de coleta ou a validade do recibo. O diagnóstico de precisão considera apenas o prefixo examinado pelo replay. Nenhuma ação corretiva envia comandos ao terminal. Integração com terminal e Wine reais, múltiplas instalações físicas, limite diário da Safety e travas externas exigem validação dos responsáveis pela plataforma. O cadastro de outra instância não muda a fonte da sessão. A proteção SIM permanece local.
- **UX-06** · [#597](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/597) · Operar e simulação · F2/F5 · MP-INS-06, MP-CHT-08. Consulta somente leitura e diário local SIM; nenhuma mudança em preços, fórmulas, orçamento, limites ou contratos do terminal. A promoção reutiliza a mesma instância e reaplica a janela lógica. A prévia não cria reserva. Cancelar pendências não encerra posições; bloquear entradas não altera proteções existentes. Integração de cotação real, MT5/Wine nativo, Windows físico e verificação de acessibilidade integral continuam pendentes. Não qualifica negociação. Testar mais resoluções e fullscreen no percurso integrado; a preservação de janela lógica foi coberta em teste de componente, não em ensaio físico.
- **UX-07** · [#598](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/598) · Dossiê e navegação · F2/F9 · MP-PAR-08. Consulta somente leitura da base, catálogos e execuções persistidas, sem iniciar coleta, cálculo ou backtest. O documento portátil canônico mantém o mesmo conteúdo e assinatura; a nova apresentação distingue documento gerado de campos editados. Revisão do diário SIM permanece imutável; nenhuma ação de negociação. Conferências físicas em Windows e integração com terminal real ficam pendentes. O painel usa a base sintética sem fatos elegíveis para as capturas de ativo; execução conhecida e documento portátil foram testados separadamente pelo serviço. Não qualifica negociação. As três falhas de texto/disclosure nos checks Ubuntu dos PRs 596/597 passaram localmente com asserções alinhadas à interface, porém CI acumulado precisa confirmar. Nem todos os campos foram editados separadamente no navegador, nem leitor de tela físico testado.
- **UX-08** · [#599](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/599) · Interface e serviço SIM · F2 · SIM · MP-PLN-05, MP-RSK-01. Somente diário local SIM. A decisão de expirar usa o relógio do serviço e o mesmo estado transacional/revisão/ID; não há aceite automático. GET do relógio não grava nem integra o hash do dossiê, e o recibo novo é selado como os demais. A incerteza bloqueia novas ações até conferência. Painéis de leitura não gravam; a expiração é reconciliada na boleta aberta ou ao reabri-la. Sem comandos reais. Ambiente sintético Linux/Brave, sem terminal real. Não qualifica negociação, Windows físico ou acessibilidade integral. O cliente usa aproximação de tempo; sem relógio/recebimento confirmado, não libera risco. A expiração não é uma rotina que escreve no diário quando a boleta está fechada. A edição de stop/saídas de cada perna, outras resoluções e jornada integrada completa precisam da qualificação final.
- **UX-09** · [#600](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/600) · Design e interface · F2 · MP-CMD-01, §13.5. Navegação, foco e apresentação. Nenhum comando da paleta inicia backtest, coleta, configuração ou negociação; período global não altera revisão congelada. Retorno ao catálogo mantém estado de leitura da sessão; nenhuma mudança na base. Leitor de tela físico, Windows e navegação integral por teclado em todos os diálogos não foram verificados. O menu ainda acompanha a rolagem geral em telas longas; o título do detalhe está visível e Voltar acessível. A qualificação acumulada e jornadas finais continuam necessárias.
- **UX-10** · [#601](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/601) · Laboratório e Dados · F9 · MP-PAR-03, MP-PAR-09. Preserva módulos e serviços, parâmetros e fotografias. Sem gravação por trocar tarefa, usar contexto ou abrir presets. A criação explícita usa o serviço canônico. Os resultados de triagem não são equiparados à janela congelada; sem autorização de operação. Dados e Expert sintéticos; no cenário visual não há biblioteca nativa, e a indisponibilidade é explícita. Qualificar permanece F9 sem implantação autorizada. Ainda não foi conferida paridade nativa, Windows físico, estação real ou todos os métodos/fluxos em execução integrada. Os parâmetros tipados têm validação de tipo local; o serviço valida limites específicos. Não houve tentativa de transferir a janela de triagem como se fosse a fotografia.
- **UX-11** · [#602](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/602) · Pesquisa e Backtests · F3/F9 · MP-DAT-02, MP-PAR-04. Prévia GET somente leitura, sem capturar snapshot ou iniciar coleta/backtest; aceite do backtest existente congela a janela e recusa cobertura divergente. Serviço e CLI de cálculo conservam o contrato. A amostra local não certifica calendário, origem ou validade de estratégia. Histórico de teste anterior não comprova mesmo período. Amostra até 2000 barras: acima disso não demonstra elegibilidade da janela inteira; lacunas de sessão dependem de calendário/origem. Especificação disponível atualmente não prova vigência histórica; spread da barra e dinheiro podem ser aproximados. A revisão compara contagem/extremos e o motor congela a identidade na execução, sem afirmar equivalência por transação. Windows físico, MT5 nativo e jornadas finais continuam pendentes.
- **UX-12** · [#603](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/603) · Resultados e catálogo · F4/F5/F9 · MP-PERF-05, MP-PAR-05. Nenhuma ordem nem alteração de conta; deltas são diferenças entre pontos existentes, não projeções. Seleção de evento não muda a simulação. Exportação congelada mantém digest e sequência. Windows físico, MT5 nativo, leitor de tela e validação cumulativa seguem pendentes. Quantias do ambiente sintético não são resultados reais. Comparação usa apenas pontos observados.
- **UX-13** · [PR da UX-13](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pulls?q=is%3Apr+head%3Atarefa%2Fmt5-plus-ux-13-retomada) · Atividade e Performance · F2/F9 · MP-PAR-07, MP-PAR-04. A trilha de eventos é da sessão. Fotografia usa o snapshot identificado, não recria um documento se estiver ausente; estudo/resultados preservam identidade. Cancelar não desfaz gravações; monitor distingue recuperação, pausa e retomada. Livro usa a fonte canônica de análises da CLI. Relatórios de saída podem incluir população parcial com ressalva; modos dependem de entradas/direção, barras e suporte. Consulta de pré-requisitos não dispara backtest, não envia ordem e não grava resultado. Eventos anteriores à versão não contêm referência exata. O cache da fotografia pode expirar, o histórico de estudos e individuais depende da base salva. Sem teste físico Windows/MT5 nativo ou leitor de tela real; validação integrada da pilha e atualização qualificada do atalho continuam separadas. A pré-revisão não garante execução futura se dados/recursos mudarem.
<!-- ux-contratos -->

#### 18.2.1 Primeira entrega utilizável (07/12/2026), somente leitura

Avanço de F0–F5 sem gate do proprietário, em leitura. Nada envia, altera ou cancela ordens; robôs não são
controlados; conta real continua desligada. Atalho: `mt5-plus.desktop` → `run.sh --plus`.

| Item | Onde | Estado |
|---|---|---|
| API local (FastAPI + Uvicorn, 127.0.0.1, chave por sessão, Host/Origin, CSP, cookie HttpOnly) | `mt5_extracao/api/session.py`, `server.py`, `__main__.py` | Feito, com teste |
| Registro de tópicos com classe (18.1.3) | `mt5_extracao/api/topics.py` | Feito; publicados: `health`, `terminal`, `account`, `positions`, `orders`, `activity` |
| Leitura do terminal sem abrir o terminal; conectar só com confirmação (HTTP 428) | `mt5_extracao/api/terminal.py` | Feito; FakeMT5 e "terminal indisponível" testados |
| Manifesto federado e tabela de correspondência (MP-EXT-01/02/05) | `mt5_extracao/capabilities/` | Feito; consistência no teste. Estágio acima de Pesquisa exige recibos ainda não lidos |
| Matriz de paridade verificável (18.1.2) | `mt5_extracao/api/parity.py`, `tests/fixtures/mt5_plus_parity.json` | Feito; linhas com destino e estado "pendente" geradas automaticamente, a completar à mão |
| Fatos nativos da conta (18.1.4) | `mt5_extracao/collector/account_facts.py` (`_mt5p_account_deals`, `_mt5p_account_deal_revisions`, `_mt5p_account_deal_resolutions`) | Deals feitos (sincronização explícita). Ticket já gravado que chega diferente vira revisão: metadado fica registrado; correção financeira fica pendente, tira a operação dos totais (`fato_em_revisao`) e só vale após `aplicar` com motivo (também `rejeitar` e `reabrir`), preservando o fato original. Leitura incremental só dos tickets do lote. Ordens e fluxos de caixa como tabelas próprias pendentes |
| Projeção, Performance e Calendário com `METRIC_VERSION` | `mt5_extracao/collector/projection.py`, `trade_analytics/stats.py` | D16 em Performance, ranking e detalhe diário. Métricas v2 trazem `win_rate` e `win_rate_decided`. Fatos exigem login e servidor quando há mais de uma conta gravada e o terminal está desconectado. Conferência com relatório MT5 pendente |
| Gráfico com indicadores do registro Python | `api/context.py`, `web/js/views/operate.js` | Feito; CCI bloqueado (IND-CCI-01); pivôs e códigos de estado pendentes (F5) |
| Frontend: navegação 11.2, barra global, Visão geral, Atividade, Configurações, temas a partir de `ui/visual_tokens.py` | `mt5_extracao/api/web/` | Feito; demais telas mostram "em breve" sem botões de ação |
| Coletor residente, multi-instância, executor, boleta, robôs em operação, conta real | — | Fora desta entrega (F3 residente, F6+) |
| Spikes S1–S6, catálogo competitivo, benchmark | — | Dependem do proprietário ou de ambiente; não iniciados |

#### 18.2.1a Correções da auditoria da prévia (08/12/2026)

A prévia não é somente leitura: a sincronização grava deals na base local. Passa a ser descrita como **sem
negociação**.

- **Projeção (P0).** Cada posição é percorrida com o saldo de volume assinado e classificada como `fechada`,
  `aberta` ou `incompleta` com motivo: saída sem entrada na janela, saída maior que a entrada, reversão INOUT
  com saldo novo aberto, lucro ou custo ausente (nunca somado como zero), magics distintos. Só `fechada` entra
  em totais, ranking, curva, sequências e Calendário; o resto fica contado à parte. Reversão completa é uma
  operação com duas pernas. `METRIC_VERSION` e `win_rate` inalterados (D16).
- **Base temporal do dia.** O Calendário usa o `time` do deal como o MT5 entrega. Pela convenção do projeto
  (`robots.layout.server_offset_hours`) é o relógio do servidor escrito como UTC; isso não foi conferido num
  terminal real e a sessão do instrumento não é usada. A tela diz as duas coisas.
- **Proveniência (P0).** A sincronização lê login e servidor antes e depois do histórico e não grava se a
  identidade mudar ou ficar indeterminada. Estados: `falha`, `indisponivel` (None do terminal, com
  `last_error`), `vazio`, `parcial` (saídas sem entrada na janela) e `ok`. Campos nativos extras do MT5 vão
  para `raw_json`; sincronizações simultâneas são serializadas; `days` validado (422).
- **Gráfico (P1).** Resposta antiga é descartada e a instância do gráfico é única por tela.
- **Paridade.** Estados `pendente` e `verde`; `verde` exige rota, caminho no MT5 Plus e evidência E2E na
  linha. Verdes: "Atualizar lista", "Atualizar a base (F5)" e "Sair", pelo QA do `run.sh --plus` com base
  sintética. O relatório roda da release (`tests/fixtures/` vai junto); de um pacote instalado por pip, não.
- **Pendente.** Conferência com o relatório do MT5 (14.4), base temporal num terminal real, PostgreSQL (CI).

#### 18.2.1b Analisar: estudo persistido e verificável (08/12/2026)

Percurso **Dados → gráfico → estudo persistido → resultado verificável → reabertura**, sem negociação. Estudo
escolhido: **Analisar** do Laboratório (T20.22-LAB1, §18.1.8 item 1), servido por `laboratory.service`
(`capture_selection` + `analyze`), o mesmo do MT5 Extração (`ui/laboratory_series.py`), da CLI
(`laboratory freeze/analyze`) e do SDK (`sdk.analyze_laboratory`). Nenhum indicador é calculado na API nem no
navegador.

| Item | Onde | Estado |
|---|---|---|
| Pedido validado, janela explícita das últimas N barras da série gravada, cálculo em segundo plano com etapa e cancelamento; pedido novo interrompe o anterior | `mt5_extracao/api/studies.py` (`validate_request`, `plan_window`, `compute`, `Jobs`) | Feito, com teste |
| Persistência: tabela aditiva `_mt5p_studies` (`study_id` + revisão); relatório gravado exatamente como `analyze --out`; snapshot no store existente (`_dataset_manifests`) | `api/studies.py` (`save`, `load`) | Feito; mesmo `analysis_id` não cria revisão; resultado diferente vira a revisão seguinte; outro ativo/TF é recusado (409) |
| Reabertura sem recalcular por `service.load_report`, com estado explícito: `integro`, `fonte_ampliada`, `fonte_revisada`, `fonte_removida`, `formulas_alteradas`, `incompativel` | `api/studies.py` (`reopen`), `analytics/datasets.py` (`bars_revision`, leitura sem gravar) | Feito, com teste |
| Conferência: recalcula pelo serviço canônico com os mesmos snapshots, indicadores e corte e compara relatório e valores | `POST /api/studies/{id}/verify` | Feito |
| Interface: Dados › Estudar no Laboratório; Laboratório › Analisar com série, cobertura, parâmetros, versão, aquecimento, fonte, relógio, qualidade, estados por canal e faixa por barra (confirmado, aquecimento, falta de dado, inelegível; barras depois do corte fora) | `web/js/views/study.js`, `data.js`, `laboratory.js` | Feito; preferências (série, indicadores, último estudo aberto) no navegador, estudo na base |

Evidência (08/12/2026). Testes focados: 117 aprovados (Plus, guarda sem ordens, snapshots, séries e anotações do
Laboratório). QA pelo `run.sh --plus` da release `plus-2caf42b4f331` com configuração e SQLite sintéticas
privadas e terminal ausente: estudo QAWIN M5 (500 barras, RSI 14 e ATR/close 14) calculado em 0,44 s no
servidor, salvo (`est_6db543a97eeab95f`), reaberto após recarregar e após encerrar e relançar a API; seis barras
novas gravadas com a API parada → `fonte_ampliada`. A conferência pela tela deu igual, e o relatório exportado é
byte a byte igual ao de `laboratory analyze --out` com o mesmo manifesto e o mesmo corte (`analysis_id`
`e181088915e8…`, SHA-256 canônico `e2571c68…`). Cobertura insuficiente, série lembrada ausente, troca rápida
de série e Interromper verificados. Matriz: 11 de 538 linhas verdes.

Limites. Uma série/TF e indicadores do registro por estudo; vários TFs, estratégias, fatos persistidos, vínculos,
notas e regiões (LAB-08) seguem no MT5 Extração. O eixo do estudo é o fechamento nominal em UTC; o da prévia da
base é a abertura no relógio da base. Tempo de quadro e clique até pixel não foram medidos (painel do navegador
oculto durante o QA). PostgreSQL só pelo CI; Windows físico, terminal real e benchmark pendentes.

#### 18.2.1c Analisar: vários TFs, estratégia, anotações e abrir análise (08/12/2026)

Incremento sobre 18.2.1b ([PR443](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/443), base PR442), mesmo
serviço `laboratory.service`. Sem negociação.

| Item | Onde | Estado |
|---|---|---|
| Vários TFs gravados do mesmo ativo na mesma janela (grade = menor TF) e uma estratégia do `REGISTRY` com parâmetros validados pelo Laboratório (`_resolve_strategies` → `base_composition`); intenções como canal, não trades | `api/studies.py` (`validate_request`, `plan_window`, `compute`) | Feito; limite de 32 canais e de 8 TFs antes de calcular |
| Anotações LAB-08 (linha horizontal/vertical, região, nota, ocultar série, desfazer) no formato de `laboratory.annotations.Study`, validadas por `Study.from_json` contra o `analysis_id` da revisão; tabela aditiva `_mt5p_study_annotations`; revisão nova começa sem anotações | `api/studies.py`, `web/js/views/study_notes.js` | Feito; mover/redimensionar arrastando e zoom gravado pendentes |
| "Abrir análise…": JSON do Tk, da CLI ou da prévia vira estudo novo após `service.load_report`; snapshot ausente aparece como fonte ausente e a conferência é recusada (`fonte_removida`, 409) | `POST /api/studies/import` | Feito |
| Conferência com estratégia e séries persistidas; vínculos recusados com estado `nao_verificavel` (seguem na CLI) | `api/studies.py` (`verify`) | Feito |
| `/assets` com `Cache-Control: no-cache` (revalidação por ETag) e mensagens de erro da API na tela | `api/server.py`, `web/js/core.js` | Feito; antes, o navegador reaproveitava módulos velhos depois de trocar a prévia |

Evidência: 121 testes focados no Jupiter; testes PostgreSQL novos executados contra SQLite localmente e entregues ao job PG
do CI. QA pelo `run.sh --plus` da release `plus-1b7732a96617` (configuração e SQLite sintéticas privadas, terminal ausente):
QAWIN M5+M15 com RSI, ATR/close e `ema_atr` (`est_abb6f09e08ed1ba1`), quatro anotações por clique (inclusive cliques
rápidos) e uma série oculta, reabertura após relançar a API, Conferir igual nos 6 canais. O relatório é byte a byte igual ao
de `laboratory analyze --strategy ema_atr --out` (`analysis_id` `3f1c1e964c0d…`); as anotações passaram em
`laboratory study`; o relatório da CLI foi importado com o mesmo `analysis_id`. Defeitos achados e corrigidos no QA: o
gráfico descartava o segundo de dois cliques próximos (fim de região perdido); módulos JS velhos vinham do cache.

Tempo de quadro (primeira medição, 08/12/2026). `scripts/benchmark_plus_quadros.py`, Chromium 158 headless (Brave,
`--headless=new`, perfil temporário) no Jupiter, janela 1600×1000, estudo M5+M15 com 6 canais e 4 anotações, interações
reais por CDP:

| Cenário | Quadros | p95 | p99 | Máximo | > 25 ms |
|---|---|---|---|---|---|
| Repouso, 3 s | 182 | 16,8 ms | 16,8 ms | 16,8 ms | 0 |
| Zoom pela roda, 60 passos | 515 | 16,7 ms | 33,3 ms | 49,9 ms | 6 |
| Arrasto (pan), 60 passos | 124 | 16,8 ms | 33,4 ms | 33,4 ms | 5 |
| Calcular (servidor 1,9 s) e desenhar o resultado | 263 | 16,7 ms | 16,8 ms | 100,1 ms | 2 |
| Trocar de série (prévia da base, 137 ms até o desenho) | 7 | 66,7 ms | 66,7 ms | 66,7 ms | 1 |

Clique → próximo quadro: 0,8 ms (o retorno "Enviando o pedido…" sai no mesmo quadro). Reabrir até desenhado: 777 ms. Os
picos de 100 ms (desenho do resultado com tabela) e 67 ms (troca de série) são o próximo alvo. Headless não é a mesa do
proprietário, nem Windows, nem GPU de referência; paridade com Profit Pro/BlackArrow não se declara com estes números.

#### 18.2.1d Redução dos picos de desenho do Analisar (08/12/2026)

Diagnóstico por Long Animation Frames (LoAF, com atribuição) e perfil de CPU do CDP, Chromium 158 headless no Jupiter,
estudo M5+M15 com RSI, ATR/close e `ema_atr` (6 canais). O quadro do resultado de 211 ms somava:
- 47 ms de layout forçado: identidade e tabelas de canais, com faixa por barra, eram montadas no mesmo quadro do gráfico;
- 50 ms de `ResizeObserver`: a altura do gráfico mudava depois dos dados e repintava todos os painéis;
- 28 ms de JSON com campos que a tela não usa (`pairs`, `source_ends`, `directions`: 60% de 269 KB).

Correção (PR443, `e9c8a3d`):
- o gráfico recebe o tamanho final antes dos dados (sem `autoSize`, com `ResizeObserver` próprio em rAF);
- as tabelas entram no quadro seguinte;
- a paleta é lida uma vez por desenho;
- `.chart-box` passa a usar `contain: strict`;
- `GET …?view=tela` serve uma projeção de exibição feita depois de `load_report`. O padrão, o `report.json` e a conferência continuam com o relatório completo, e um teste garante valores idênticos.

| Quadro mais longo (LoAF) | Antes | Depois (release `plus-e9c8a3d62477`) |
|---|---|---|
| Calcular e desenhar o resultado | 211 ms (layout forçado 60 ms) | 75–79 ms (layout forçado 4 ms) |
| Salvar e reabrir | 111 ms | 66–68 ms |
| Trocar de série | 66 ms | nenhum quadro acima de 50 ms; troca completa de 144 ms para 77–84 ms |

No `scripts/benchmark_plus_quadros.py`, repouso e zoom ficam em p95 16,7 ms e p99 16,8 ms (antes, zoom p99 33,3 ms). O
arrasto variou entre rodadas (p95 de 16,7 a 33,3 ms; p99 de 33,3 a 50 ms) e não melhorou de forma demonstrável. Clique →
próximo quadro: 0,4–14,7 ms, sempre dentro do quadro seguinte. O resto do quadro do resultado (≈ 55 ms) é o desenho da
biblioteca para 7 painéis. Mesmos limites de 18.2.1c: headless, uma máquina, sem mesa do proprietário nem Windows.

#### 18.2.1e Painéis por indicador e tabela interna do gráfico (08/12/2026)

Mesmo cenário de 18.2.1d (Chromium 158 headless no Jupiter, estudo M5+M15 com RSI, ATR/close e `ema_atr`, 6 canais).
O quadro restante do resultado era o desenho da biblioteca: um callback de quadro do Lightweight Charts de 59–92 ms,
com 9–15 ms de layout forçado ao medir 7 painéis recém-criados. Correções (PR443):
- **Um painel por indicador:** o mesmo indicador em vários TFs divide painel e escala (RSI M5 e M15 juntos), e
  indicadores diferentes nunca dividem escala, mesmo com unidade igual. No cenário, 7 painéis passam a 4.
- **Reaproveitamento:** reabrir, outra revisão ou recalcular com a mesma disposição de canais troca só os dados, sem
  recriar painéis e séries.
- **Tabela interna do gráfico:** `td`/`tr:hover` globais do app (padding, altura de linha, borda, hover) atingiam a
  tabela interna do gráfico. Cada separador de 1 px virava uma faixa de ~34 px, os painéis de indicador ficavam com
  53 px e o eixo do tempo do Analisar saía cortado. Isso também afetava o gráfico do Operar. `.chart-box` agora zera
  essas regras. Os painéis de indicador ficam com 136 px e o eixo do tempo volta a aparecer.
- **Casas decimais por painel**, pela magnitude dos valores: ATR/close (≈ 0,00002) aparecia como `0.00`. Só exibição;
  os valores do relatório não mudam. Canais em unidade de preço mantêm o formato do candle.

A/B alternado, 3 rodadas por versão, mesmo estudo e mesmos scripts, host com carga de outras sessões (load 2,4–4,6):

| Quadro mais longo (LoAF) | `197ec83` | Com a correção |
|---|---|---|
| Calcular e desenhar o resultado | 111 / <50 / 83 ms (biblioteca 75 / — / 59 ms) | 52 / <50 / 57 ms (biblioteca 34 / — / 41 ms) |
| Salvar e reabrir | 85 / 53 / 75 ms | nenhum quadro acima de 50 ms nas 3 rodadas |
| Reabrir até pintar (benchmark) | 624 / 644 / 681 ms | 499 / 721 / 495 ms |

**Arrasto e roda:** o script por quadro do gráfico, medido cronometrando os callbacks de `requestAnimationFrame`,
fica em p50 de 4–5 ms e p95 de 6–14 ms, antes e depois, bem abaixo dos 16,7 ms de um quadro. Os quadros de 33 ms no
arrasto, portanto, não vêm do JavaScript da página. Vêm da rasterização, que no headless roda por SwiftShader (GL por
software). Medir o arrasto exige um navegador com GPU. Aqui o headless com Vulkan derrubou o processo de GPU (saída
139). Troca de série: sem diferença demonstrável entre as versões. Mesmos limites de 18.2.1c: headless, uma máquina,
sem mesa do proprietário nem Windows.

Release `plus-9313dec59c88` pelo `run.sh --plus`, com base sintética privada: na 1ª rodada com página fria, o resultado
teve um quadro de 79 ms e reabrir um de 61 ms; na 2ª e na 3ª, nenhum quadro passou de 50 ms. Arrasto, roda e repouso
ficaram em p95/p99 16,7/16,8 ms nas duas rodadas do benchmark, e a troca completa de série levou 68–80 ms. Anotação por
clique só no painel de preço, Operar e 1100 px conferidos.

#### 18.2.1f Anotações editáveis e vista gravada no Analisar (09/12/2026)

O Analisar passa a ter as operações do modelo LAB-08 (`laboratory/annotations.Study`), no mesmo formato de
`laboratory study`:
- **Selecionar, mover e redimensionar:** sem ferramenta ativa, um clique seleciona com a precedência de `Study.hit`
  (linhas e bordas vencem o interior de uma região). Arrastar move a geometria inteira; arrastar a borda redimensiona
  a região, que nunca fica com largura zero. O tempo fica preso às barras do estudo, o preço ao painel de preço, e
  cada arrasto é um passo do Desfazer.
- **O gráfico continua respondendo:** o `mousedown` sobre uma anotação é tratado na fase de captura e não chega ao
  gráfico; fora das anotações, o gráfico arrasta e dá zoom como antes.
- **Teclado** (gráfico focável): setas movem (Shift: 10 barras ou 10% da escala); Alt+←/→ muda o fim da região e
  Shift+Alt o início; Delete exclui; Esc solta; `[` e `]` trocam a seleção; Ctrl+Z desfaz. Na lista de anotações,
  **Selecionar** leva o foco ao gráfico.
- **Vista:** o zoom (`view.xlim`) é gravado com as anotações e reaplicado ao reabrir; não entra no Desfazer.
- **Séries:** remover da vista (`removed_series`, fora do desenho e da legenda) e **Restaurar séries**, além de
  ocultar.
- **Arquivos:** **Exportar estudo** (`GET /api/studies/{id}/study.json`, o arquivo gravado) e **Abrir estudo**
  (validado por `Study.from_json` contra a análise da revisão; recusado com mudanças não salvas ou de outra análise).
- **Matriz:** passa a descobrir botões criados em laço sobre tupla literal. Entram as 7 ações do estudo do Tk, sai a
  linha-fantasma `…:command`, e as 7 ficam verdes com o QA abaixo (20/544).

QA pelo `run.sh --plus` da release `plus-2b424251b926` (base sintética privada, terminal ausente, Chromium 158
headless, 1600×1000):
- região criada por dois cliques, movida +80 px e redimensionada +38 px pela borda final sem mover o gráfico; linha
  arrastada de 124960,08 para 124957,74;
- arrasto fora das anotações continua movendo o gráfico;
- teclado: → uma barra, ↑ 1% da escala, Ctrl+Z, `]` e Alt+→;
- **Usar texto do campo**, Delete e **Desfazer** pelo botão;
- depois de **Salvar** e de relançar a API, as 3 anotações, a série removida e a vista voltam iguais;
- o arquivo exportado é aceito por `laboratory study` (rc 0, 3 itens, `removed_series`, `view.xlim`);
- **Abrir estudo** restaura uma versão anterior e recusa arquivo de outra análise;
- a revisão 2 abre sem anotações e a revisão 1 reabre pela lista com as suas, `integro`;
- 1280×800 e 1100 px sem transbordo.

Desenho incremental das anotações (`2b42425`). Antes, cada quadro de arrasto reaplicava `visible` em todas as séries
e recriava as linhas de preço, o que redesenha o gráfico inteiro. No A/B headless com a mesma carga (load 0,7–0,9),
arrastar uma região passou de p95 33,4 ms e 12–69 quadros acima de 25 ms por rodada para p95/p99 16,7/16,8 ms e 0–2
quadros. Na release, repouso, zoom e arrasto do gráfico ficaram em 16,7/16,8 ms, e reabrir levou 465–471 ms.

Pan do gráfico com anotações abertas (`7cd93a6`): o primeiro arrasto perdia 19–28 de ~85 quadros (p95 33,4 ms). O
script por quadro era igual ao do gráfico sem anotações (~4 ms); o custo era repintar a região translúcida, da altura do
gráfico, que mudava de `left` a cada quadro. Linhas, regiões e notas passam a ser posicionadas por `transform`, e
regiões e linhas verticais ganham camada própria do compositor. Com a mesma carga, o primeiro arrasto passou a perder
4 quadros. Na release `plus-69ce58e6f071` com carga 2,1–2,6, perdeu 10. O benchmark oficial com anotações abertas foi de
p95 33,4 ms e 14–19 quadros perdidos para 16,7–16,8 ms e 0–4.

Pendente: toque (só mouse e teclado), arrastar a nota de texto fora do painel de preço, cursor (`view.cursor`) e
medição em navegador visível com GPU.

#### 18.2.1g Comparação de estratégias no Analisar (09/12/2026)

O pedido do estudo aceita `compare: [chaves]` ao lado de `strategy` e monta para `service.analyze` a mesma lista que
`laboratory analyze --strategy K --params P --compare K2 …` (e o `comparison_arguments` do Tk) monta: a principal com os
parâmetros editados e as marcadas no padrão canônico. Repetir a principal não conta, e só comparação, sem principal,
também vale.
- **Cobertura:** o aquecimento das comparadas entra na cobertura exigida. Série curta para a estratégia comparada dá
  `cobertura_insuficiente`, com o aquecimento dela.
- **Revisões:** outro parâmetro na principal é outra análise, gravada como revisão nova.
- **Título e importação:** o título padrão cita a comparação; importar o JSON da CLI preserva `selection.strategies`.
- **Tela:** marcar as estratégias, ver parâmetros, aquecimento, intenções de compra/venda, valores, cobertura,
  elegibilidade e diagnóstico por estratégia e TF. Os avisos do relatório aparecem junto: intenções, não trades, fills,
  custos nem PnL. Mostra também a concordância sem defasagem entre estratégias do mesmo TF (descritiva). Esses pares vão
  em `strategy_pairs` na projeção de tela, sem alterar valores; o relatório completo continua em `report.json`.

QA pelo `run.sh --plus` da release `plus-69ce58e6f071` (código igual ao de `22a415d`), base sintética privada,
QAWIN M5+M15, RSI+ATR/close, `ema_atr {"fast":10}` comparada com `donchian` e `bb_rsi`:
- **CLI:** relatório byte a byte igual ao de `laboratory analyze … --compare donchian --compare bb_rsi --out`
  (`analysis_id` c6ffe1e14ad9; no snapshot, a11e50d51ffb e e108c400d399), e **Conferir** igual nos 10 canais.
- **Pares:** três pares M5 com concordância de 82–92%. Os três pares M15 aparecem como `UNAVAILABLE ·
  INSUFFICIENT_PAIRS`, porque 500 barras de M5 cobrem ~166 de M15 e o aquecimento é de 250; a tela diz isso, sem
  esconder.
- **Reabertura:** depois de relançar a API, reabriu com principal, parâmetros e comparadas.
- **Abrir análise…:** reabriu o arquivo da própria CLI com o mesmo `analysis_id`.

Os testes cobrem paridade com a lista da CLI, pares, revisão, só comparação, importação, recusas, cobertura
insuficiente, fonte revisada e cálculo cancelado.

Pendente: parâmetros editáveis por comparada (a CLI e o Tk usam o padrão), fatos persistidos e fontes vinculadas na
mesma tela.

#### 18.2.1h Primeiro desenho: onde vai o tempo (09/12/2026)

`scripts/benchmark_plus_quadros.py` ganhou o cenário 0: primeiro desenho do estudo numa página nova, sem reabertura
automática, com cache HTTP limpo e quente, e o segundo desenho na mesma página. Para cada um registra a espera do
servidor, a transferência e o maior quadro, com o script da página, o desenho da biblioteca e o layout forçado. Grava
também o renderizador e a carga do host no início e no fim. Para medir num navegador visível com GPU, basta abrir esse
navegador com `--remote-debugging-port` e um perfil próprio e apontar a porta.

Release `plus-69ce58e6f071`, Chromium 158 headless com SwiftShader, Jupiter com carga 0,4–0,8:

| | Estudo QA final (6 canais, 4 painéis) | Comparação (10 canais, 7 painéis) |
|---|---|---|
| Espera do servidor na reabertura | 308–377 ms | 320–405 ms |
| Transferência | ~1 ms, 113 KB | ~1 ms, 130 KB |
| Maior quadro, 1º desenho na página | 81–93 ms (página 20–25, biblioteca 53–62, layout forçado 7–13) | 127–144 ms (página 24–50, biblioteca 75–107) |
| Maior quadro, 2º desenho na mesma página | 57–67 ms | 68–79 ms |
| Clique → pintado | 447–512 ms | 547–658 ms |

Conclusões:
- **Cache:** cache limpo e quente não diferem de forma consistente, então o pico do primeiro desenho não vem de
  download nem de cache de código. Vem de criar os painéis e os canvas da biblioteca pela primeira vez na página; no
  segundo desenho eles são reaproveitados (§18.2.1e).
- **Rasterização:** neste ambiente ela é por software. A parte que resta precisa ser medida num navegador com GPU antes
  de qualquer troca de motor (S2).
- **Servidor:** a maior parte do clique → pintado é a reabertura no servidor. O perfil (cProfile) da reabertura da
  comparação dá ~595 ms em frio e ~290 ms quente; `datasets.load` dos snapshots, a conferência canônica de
  integridade, ocupa ~450 ms do frio. Dentro dela, `data_eligibility._finite` gasta ~156 ms em `pandas.apply`/`map`
  por coluna.
- **Candidata a otimização:** vetorizar essa verificação no serviço canônico (dono: Dados/analytics), com o mesmo
  resultado nos testes do serviço. Ela não muda nada na interface e fica fora deste incremento.

#### 18.2.1i Fatos gravados no Analisar e título de estudo novo (09/12/2026)

O pedido do estudo aceita `stored_features: [[id, versão]]`, os mesmos pares de `laboratory freeze/analyze
--stored-feature ID VERSAO`:
- **Congelamento:** `capture_selection` congela o fato no snapshot com a disponibilidade declarada de cada decisão, e
  `service.analyze` o junta à grade sem recálculo. Fatos não têm aquecimento; o título padrão e a importação os
  preservam.
- **Catálogo:** `GET /api/studies/stored-catalog` lista as versões gravadas pelo catálogo canônico
  (`service.catalog(db)`, a mesma origem "Armazenados" do Tk).
- **Tela:** os fatos aparecem ao lado dos indicadores do registro. A tela mostra o aviso dos canais armazenados (o
  mesmo do Tk) e os fatos na identidade e nas revisões.

Defeito corrigido (`74b4f5e`), presente desde o PR442: depois de abrir um estudo, **Salvar estudo** de outra análise
gravava o estudo novo com o título do estudo aberto. Agora, sem edição do usuário, o estudo novo recebe o título
descritivo. Título digitado continua valendo, e **Salvar como revisão** mantém o título do estudo.

QA pelo `run.sh --plus` da release `plus-74b4f5e3cbcf`, base sintética privada. O fato sintético `qa.fluxo v1` foi
gravado pela API do store, como nos testes do serviço; o percurso M1 → sessão → `analytics features materialize` não foi
exercido, porque a base de QA não tem M1.
- **Fato:** 500/500 disponível; reabriu `integro` com a seleção.
- **Paridade:** relatório byte a byte igual a `laboratory analyze --feature … --stored-feature qa.fluxo v1 --out`
  (`analysis_id` 63a8c24fa125; no snapshot, bfa03a2fba3b), e **Conferir** igual nos 3 canais.
- **M5+M15:** com fato gravado só em M5, o cálculo conclui e mostra a disponibilidade do canal de M15.
- **Título:** os três casos (sem edição, digitado e revisão) conferidos.
- **Regressões na mesma release:** comparação, anotações e benchmark (primeiro desenho 70–84 ms; repouso, zoom e
  arrasto p95 16,7–16,8 ms).

#### 18.2.1j Fontes vinculadas no Analisar (09/12/2026)

A aba **Fontes** de "Fontes, candle e relatório…" do Tk e `laboratory analyze --links` chegam ao Analisar pelo mesmo
caminho canônico:
- **Pedido:** aceita `linked_sources` na forma de `service.capture_linked_sources` (fonte com symbol, timeframe,
  janela, versões e associação, ou snapshot congelado por `manifest_id`) e `timeline_basis` (recebimento no candle ou
  publicação retrospectiva). O cálculo congela as fontes e chama `service.analyze(linked_sources=…)`.
- **Conferir:** deixa de recusar análises vinculadas e refaz pelos manifests congelados das fontes, como `--links`, que
  só aceita `manifest_id`.
- **Inventário:** `GET /api/studies/link-sources` lista as séries armazenadas vinculáveis (`laboratory.inventory`), em
  páginas de 50, com a janela padrão do Tk (da primeira observação ao fim exclusivo da última).
- **Tela:**
  - busca e paginação;
  - vincula as marcadas agrupando por objeto e TF;
  - lista e retira vínculos;
  - recusa calcular para outro ativo;
  - mostra o aviso da associação declarada e da perspectiva, e a identidade das fontes congeladas.

  Os pulsos da fonte, um por observação e sem carregar valor entre candles, aparecem como pontos, sem linha entre
  observações.
- **Fonte sem fatos na janela:** o serviço congela vazia, e o canal mostra 0 disponível com diagnóstico, sem recusa
  inventada pela tela.

QA pelo `run.sh --plus` da release `plus-ce21fa0d778e` (base sintética privada; fonte MACRO:QA M15 `qa.macro v1` com
240 observações, vinculada a QAWIN M5):
- **Cálculo:** 167/500 pulsos na janela, aviso e identidade.
- **Persistência:** reaberto depois de recarregar e de relançar a API (`integro`, perspectiva mantida).
- **Conferir:** igual em todos os canais, inclusive o vinculado.
- **CLI:** relatório byte a byte igual a `laboratory analyze --feature … --links <arquivo> --timeline-basis received
  --out` (`analysis_id` 8d65a1dffda8; no snapshot, 058b176895c9).
- **Inventário:** 60 séries em 2 páginas; Retirar; outro ativo recusado.

Matriz: Vincular, Retirar e as duas páginas ficam verdes (24/544).

Continuam no MT5 Extração: Importar e vincular snapshot, Coletar fonte econômica, Materializar Super ATR, a matriz de
pares com protocolo e avaliação, a aba Candle e o relatório HTML.

#### 18.2.1k Pares da análise, relatório HTML e snapshot importado (09/12/2026)

Mais três ações do diálogo "Fontes, candle e relatório…" do Tk chegam ao Analisar, pelos produtores canônicos:
- **Pares da análise:** `GET /api/studies/{id}/crossings` roda `service.crossings` sobre o relatório gravado, como
  `laboratory crossings --analysis`. A tela mostra todos os pares por defasagem (0/1/3/6), em páginas de 100, com
  Spearman, pares e motivo ("—" não é zero), e a estabilidade do par escolhido em quatro blocos cronológicos.
- **Relatório HTML:** `GET /api/studies/{id}/report.html` usa o mesmo renderizador de `laboratory report --out`,
  portátil e sem rede, como download.
- **Importar e vincular snapshot:** `POST /api/studies/link-snapshot` importa um snapshot exportado (pacote íntegro, até
  64 MiB) no store e o vincula congelado por `manifest_id`. `datasets.import_snapshot` passa a delegar a
  `import_snapshot_text`, a mesma validação para conteúdo já lido, sem arquivo temporário. As 16 suítes que usam a
  importação passaram (344 testes).
- **Escopo:** pares e HTML valem para o estudo gravado que está desenhado; um resultado novo não salvo os desativa.

QA pelo `run.sh --plus` da release `plus-eefa4d674c1d`, base sintética privada:
- **Snapshot:** o da fonte MACRO:QA M15, exportado de outra base, foi importado pelo seletor de arquivo e vinculado.
- **Pares:** 9 pares por defasagem e a estabilidade em 4 blocos. O JSON é igual ao de `laboratory crossings`, e o HTML
  é byte a byte igual ao de `laboratory report --out` (383 246 bytes).
- **Paginação:** um estudo de 16 canais deu 256 pares em páginas de 100/100/56.
- **Persistência:** depois de relançar a API, o estudo reabre `integro` e os cruzamentos e o Conferir continuam
  iguais.
- **Benchmark:** primeiro desenho de 50–57 ms; repouso, zoom e arrasto com p95 de 16,7 ms.

Matriz: 31/544 verdes (+7):
- Calcular pares, as duas páginas de pares, Exportar HTML e Importar snapshot;
- `laboratory crossings` e `laboratory report`.

Continuam no MT5 Extração:
- Registrar e avaliar protocolo, que gravam no ledger;
- a aba Candle e a execução vinculada;
- coleta econômica e Super ATR;
- recibos de avaliação e execução no HTML.

#### 18.2.1l Protocolo registrado, recibo no HTML e candle (09/12/2026)

O registro e a avaliação de protocolo e a aba Candle do diálogo de fontes do Tk chegam ao Analisar pelo SDK:
- **Modelo:** `GET /api/studies/{id}/protocol-template` gera um ponto de partida editável: terços cronológicos,
  horizontes 1 e 6, até 24 hipóteses, e `utc_day_exploratory`, a menos que o estudo tenha calendário congelado
  completo. A tela também aceita JSON de arquivo, até 1 MiB.
- **Registro:** `POST …/protocols` registra pelo SDK, com o mesmo `protocol_id` de `laboratory protocol-register`.
- **Avaliação:** `POST …/protocols/{pid}/evaluate` avalia com uma chave (`protocol-evaluate`). Admissão e acesso às
  janelas vão para o ledger antes do cálculo, com o mesmo orçamento de memória do Tk; a mesma chave devolve o recibo
  sem novo acesso. A tela mostra efeito, IC, p ajustado (Bonferroni), pares, expurgo e estado por canal, horizonte e
  janela, a estabilidade nas três janelas e as limitações do recibo. Não há reserva intocada nem qualificação de
  previsão.
- **Recibo no HTML:** `GET …/receipts/{key}` lê o recibo validado, e `report.html?protocol=&key=` o embute, como
  `laboratory report --evaluation`.
- **Candle:** `GET …/candle/{index}` usa `laboratory candle`. O duplo clique no gráfico leva ao candle (fora de
  ferramenta de anotação e só no estudo gravado desenhado), com preço, valores, disponibilidade, recebimentos e
  publicação.
- **Matriz:** o scanner passa a descobrir comandos da CLI criados em laço sobre tupla literal. Entram quatro:
  `laboratory protocol-register/-evaluate` e `analytics features context/export`.

QA pelo `run.sh --plus` da release `plus-4e38e417111b` (base sintética privada, QAWIN M5 com RSI e ATR/close):
- **Registro:** modelo registrado; chave inválida recusada.
- **Avaliação:** 12 testes gravados no ledger. Todos `INSUFFICIENT · MINIMUM_SESSIONS_NOT_MET`, porque 500 barras de
  M5 cobrem só dois dias UTC; o serviço diz isso, e a tela mostra.
- **Paridade com a CLI:**
  - `protocol_id` igual ao de `protocol-register`;
  - resultados e estabilidade iguais aos de `protocol-evaluate` com outra chave;
  - HTML com recibo byte a byte igual a `report --evaluation` (175 091 bytes);
  - candle #272, aberto por duplo clique, igual a `laboratory candle`.
- **Persistência:** depois de relançar a API, o recibo é lido e a mesma chave o devolve.
- **Benchmark:** primeiro desenho de 59–67 ms; repouso, zoom e arrasto com p95 de 16,7–16,8 ms.

Matriz: 37/548 verdes:
- Registrar, Avaliar e Inspecionar do Tk;
- `laboratory protocol-register`, `protocol-evaluate` e `candle`.

Continuam no MT5 Extração:
- execução vinculada ao candle (Listar/Vincular execução e recibos paginados);
- coleta econômica e Super ATR;
- cancelar avaliação ou pares pela tela; o serviço limita a 120 s.

#### 18.2.1m Execução vinculada ao candle (09/12/2026)

A execução vinculada da aba Candle do Tk e `laboratory execution-link` chegam ao Analisar:
- **Listar execuções:** `GET /api/studies/runs` traz as 50 execuções mais recentes (`robots.store.run_index`), só
  metadados; nenhum backtest é executado.
- **Analisar o snapshot desta execução:** o pedido aceita `run_snapshot` e analisa o snapshot congelado do run, como
  `laboratory analyze --manifest <data_manifest_id>`, sem capturar outro. O vínculo exige a mesma grade e o mesmo
  snapshot; por isso esse caminho existe. Recusa TF adicional, fato gravado, ativo diferente e run inexistente, cada um
  com estado próprio.
- **Vincular execução selecionada:** `GET /api/studies/{id}/execution?run=` resume o recibo observacional
  (`laboratory.execution.link`), recalculado do run e guardado por 120 s; `execution.json` o entrega inteiro
  (`execution-link --out`). O candle e o `report.html` aceitam `run` e trazem a execução (`--execution`): eventos do
  motor, SL/TP iniciais do ledger e capital gravado. Fills ausentes não são inferidos de intenções ou preços, e não há
  aceite operacional.
- **Cronologia das fontes:** os recibos dos canais vinculados aparecem em páginas de 50; a linha leva ao candle.

QA pelo `run.sh --plus` da release `plus-a794ea45b920`. A base sintética privada tem um backtest real do motor
`python:ema_atr` em QAWIN M5 (3 trades, 13 observações conciliadas) e a fonte MACRO:QA vinculada.
- **Análise:** o snapshot do run foi analisado; o relatório é byte a byte igual a `analyze --manifest … --links`.
- **Vínculo:** recusado antes de salvar. Depois de salvar: 13 observações em 10 candles; o candle #399 mostra entrada,
  marcação e capital em BRL.
- **Paridade com a CLI:**
  - recibo igual ao de `execution-link --out`;
  - candle igual ao de `candle --execution`;
  - HTML byte a byte igual ao de `report --execution` (908 447 bytes).
- **Persistência:** depois de relançar a API, mesmo recibo.
- **Recibos:** 400 recibos em 8 páginas.
- **Benchmark:** primeiro desenho sem quadro acima de 50 ms nesse estudo leve; repouso, zoom e arrasto com p95 de
  16,7–16,8 ms.

Matriz: 42/548 verdes:
- Listar e Vincular execução;
- ← Recibos e Recibos →;
- `laboratory execution-link`.

Do diálogo de fontes do Tk ficam a coleta econômica e o Super ATR.

#### 18.2.1n Compor: presets Default e Manual (09/12/2026)

Primeiro recorte do percurso **Compor** (§18.1.8, item 2), pelos serviços do percurso de presets do Tk:
- **Robôs:** `GET /api/presets/robots` lista os Experts MQL5 do catálogo (`[ROBOTS] library_dirs`) e diz se o perfil
  nativo aprovado aceita a fonte encontrada. Quando não aceita, mostra a mensagem do próprio perfil e não abre.
- **Abrir:** `POST /api/presets/open` cria o Default imutável do perfil efetivo quando ainda não existe
  (`defaults.ensure_default`, como o Tk ao abrir) e traz os Manuais e a seleção gravada.
- **Detalhe:** `GET /api/presets/{id}` mostra composição, contexto de teste, `.set` e compatibilidade da fonte (revisão
  de outra fonte é só consulta).
- **Comparação:** `GET /api/presets/compare` compara antes de aplicar, campo a campo, na composição e nos parâmetros
  nativos; "ausente" não é zero.
- **Pacote:** `GET /api/presets/{id}/package.zip` entrega o pacote de "Exportar pacote" (`.set` UTF-16 e manifesto, com
  contexto de teste opcional), pelos mesmos bytes de `manual.export_preset`, sem gravar na máquina.
- **Uma fonte por regra:** `native_adapter_profile` sai da UI Tk para `composition/profiles.py`, e
  `manual.export_preset` passa a delegar a `export_package`. As suítes de preset e do percurso Tk passaram (186
  testes).
- **Desempenho:** o catálogo fica guardado 30 s no módulo, porque ler a biblioteca custa ~1 s. As chamadas caíram de
  1,1–2,2 s para 56–151 ms.

QA pelo `run.sh --plus` da release `plus-706019dcff20`. A base sintética privada usa a biblioteca HADOUKEN `51358a16`
(revisão aprovada do S09 2.13), extraída por `git archive` sem tocar o checkout.
- **Elegibilidade:** os Experts fora do perfil aparecem com o motivo.
- **Abertura:** o S09 abriu Default v1 e o Manual "QA rápido".
- **Comparação:** 4 diferenças.
- **Pacote:** `.set`, manifesto e pasta byte a byte iguais aos de "Exportar pacote" do Tk.
- **Benchmark:** sem regressão.

Achado de ambiente: o checkout compartilhado do HADOUKEN (`1146fdc`) não corresponde a nenhuma revisão aprovada dos
perfis nativos. Com ele, todos os Experts ficam fora do perfil, e a biblioteca de uso precisa estar numa revisão
aprovada.

Matriz: 44/548 verdes (Reabrir e Exportar pacote do percurso de presets).

Continuam no MT5 Extração:
- editar campos;
- Salvar revisão e Salvar como Manual;
- Renomear e Importar Manual;
- Backtest e Replay nativos, que exigem o terminal;
- consultar resultados salvos.

Validar e comparar e Qualificar seguem como próximos recortes.

#### 18.2.1o Validar e comparar: triagem A/B/C (09/12/2026)

Primeiro recorte do percurso **Validar e comparar** (§18.1.8, item 3), pelos serviços de `strategies.research`, os
mesmos de `mt5x screen/validate/report` e do diálogo de estratégias do Tk:
- **Triagem:** `GET /api/validation/screen` roda os Filtros A (aptidão: histórico, liquidez, custo, especificação) e B
  (regime, estratégia sugerida, score). Devolve o mesmo objeto `data` de `mt5x --json screen`, com o detalhe dos
  critérios por ativo.
- **Filtro C:** `POST /api/validation/jobs` roda walk-forward, robustez ±20 % e Monte Carlo em segundo plano e grava o
  veredito em `_strategy_validation` como `mt5x validate`. Uma validação por vez (409 se houver outra); `DELETE` para
  entre combinações, e as já validadas ficam gravadas, como na CLI interrompida.
- **Vereditos:** `GET /api/validation/verdicts` e `/verdicts/{símbolo}/{estratégia}` mostram a matriz ativo ×
  estratégia gravada e o detalhe (critérios, métricas fora da amostra, Monte Carlo, janelas, parâmetros, período).
- **Relatório:** `GET /api/validation/report.html` entrega o HTML de `mt5x report` como download, sem gravar em
  `exports/`. `research.report_html` saiu de `build_report` para CLI, Tk e API usarem a mesma fonte.

QA pelo `run.sh --plus` da release `plus-f9ad2a0762e0` (base sintética privada QAWIN/QAWDO/QAPETR M5, Brave headless):
- triagem igual a `mt5x --json screen --tf M5`;
- 6 combinações do Filtro C em 3,3 s, iguais a `mt5x --json validate`; pela tela, 6 em 3,7 s com matriz e detalhe;
- Parar validação interrompeu após a 1ª de 33 combinações (0,7 s);
- relatório igual ao de `mt5x report --out`, exceto o minuto de geração.

O recorte não mexe no gráfico do Analisar; o benchmark de quadros não foi repetido.

Matriz: 51/548 verdes (`screen`, `validate`, `report` e os três itens do menu de estratégias do Tk com o Executar).

Continuam no MT5 Extração: registro de experimentos com reserva e embargo, campanhas com prévia e checkpoint, matriz
ativo × TF × robô, carteira de campeões e curadoria, e Qualificar. O atalho "Validar estratégias..." do detalhe do robô
segue pendente (outra tela de entrada).

#### 18.2.1p Validar e comparar: experimentos no journal canônico (09/12/2026)

Segundo recorte de **Validar e comparar**, pelos serviços de `mt5_extracao.experiments`, os mesmos de
`mt5x experiments` e do diálogo "Registro de estudos" do Tk:
- **Consulta:** `GET /api/experiments` e `/api/experiments/{id}` mostram protocolos e, por protocolo, pedidos,
  padrões persistidos, dados e reserva (exposição por papel), protocolo congelado e eventos. O status é o objeto de
  `experiments status`; nada aqui aprova estatística ou qualifica reserva final.
- **Novo protocolo:** `GET /api/experiments/split-suggestion` propõe treino/validação/reserva 60/20/20, com intervalos
  de avaliação ordenados e sem sobreposição. `POST /api/experiments/protocol-draft` congela um snapshot por papel
  (início comum, fim do papel) pelo `laboratory freeze` e devolve a definição para revisar. `POST /api/experiments`
  registra como `experiments create --file`; a revisão registrada fica imutável.
- **Pedido:** `POST /api/experiments/{id}/requests` como `experiments request`, com a composição BASE de
  `base_composition`; composição não mapeável vira pedido `rejected` com o motivo, como na CLI.
- **Avaliar:** `POST /api/experiments/requests/{id}/evaluate` como `experiments evaluate`, uma por vez (409); o journal
  registra o acesso antes do cálculo e reavaliar entrega o run gravado sem recalcular.
- **Acesso à reserva:** `POST /api/experiments/{id}/access` como `experiments holdout_access`, depois de confirmar na
  tela; a exposição passa a contar em todos os protocolos da mesma origem.

QA pelo `run.sh --plus` da release `plus-c71761ee3be3` (base sintética privada QAWIN H1 × 1500, Brave headless):
- rascunho com três snapshots em 1,3 s; o snapshot do treino é o mesmo de `laboratory freeze`;
- protocolo, pedido e status iguais aos de `experiments create/request/status`;
- avaliação gravada em 1,0 s; `experiments evaluate` entregou o mesmo run;
- acesso à reserva para ajuste mudou a exposição para "Usada para ajuste".

Matriz: 58/548 verdes (`experiments create/request/evaluate/status/holdout_access`, Registro de estudos e Atualizar).

Continuam no MT5 Extração: campanhas de padrões T13.4 (`pattern-*`), pares de preset (`paired-*`), campanhas com
prévia e checkpoint, matriz ativo × TF × robô, carteira de campeões e curadoria, e Qualificar.

#### 18.2.1q Validar e comparar: campanhas por ativos × TFs com prévia e checkpoint (09/12/2026)

Terceiro recorte de **Validar e comparar**, pelos serviços de `robots.backtest_scope` e `robots.matrix.compare_scope`,
os mesmos de `mt5x robots backtest-plan/-show/-run/-compare` e do diálogo "Ativos e tempos gráficos" do Tk:
- **Prévia:** `POST /api/campaigns/preview` congela um snapshot por ativo × TF elegível e grava o plano pendente, com
  motivo explícito para cada exclusão; nada é executado. `GET /api/campaigns` lista os planos salvos
  (`backtest_scope.list_plans`, leitura do checkpoint) e `GET /api/campaigns/{lote}` reabre como `backtest-plan-show`.
- **Executar e retomar:** `POST /api/campaigns/runs` exige a assinatura exata do plano revisado, como
  `--confirm-plan`. O executor confere código, capital, custos e dados e retoma pelo checkpoint do lote: o que já foi
  gravado não é recalculado. Uma campanha por vez; `DELETE` para sem começar novos testes.
- **Comparar:** `GET /api/campaigns/{lote}/comparison` devolve a matriz do lote com as métricas gravadas e os motivos
  de não comparabilidade, sem escolher melhor run; `comparison.html` é o HTML de `--report`.
- Só robôs Python executam aqui; planos MQL5 têm prévia e comparação, e o Tester nativo segue no MT5 Extração.

A campanha "operacional" com variantes, a matriz de lotes e os mapas de calor do Tk (`robots/campaign*.py`,
`laboratory/campaign_*`) vivem na linha do Pilar Operacional (#435) e ainda não estão em `master`; entram no Plus
quando aquela linha for integrada.

QA pelo `run.sh --plus` da release `plus-75de201cee1b` (base sintética privada QAWIN/QAWDO M5 e H1, Brave headless,
`python:ema_atr`):
- prévia em 2,1 s com 4 elegíveis e 38 excluídas, plano igual ao de `backtest-plan-show`;
- execução confirmada pela assinatura, 4/4 em 2,3 s; `backtest-plan-run` da CLI retomou e entregou os mesmos runs;
- comparação igual à de `backtest-plan-compare` (mesmo `comparison_sha256`) e HTML idêntico ao `--report`;
- parar e retomar sem recalcular cobertos no teste automatizado.

Matriz: 64/548 verdes (Preparar, Executar e Comparar do plano de TFs, Todos os timeframes, Atualizar e Exportar HTML
da comparação).

#### 18.2.1r Validar e comparar: matriz de resultados ativo × TF × robô (09/12/2026)

Quarto recorte de **Validar e comparar**, pela `robots.matrix`, a mesma de `mt5x panel` e do "Painel de resultados" do
Tk:
- `GET /api/results-matrix` devolve a matriz de `matrix.build` com as contagens de `panel --json`. Cada célula é a
  execução mais recente da combinação (não a melhor), com situação, origem do número e veredito da bateria ou da
  validação. Sem execução, a tela mostra "sem teste" quando há barras e "sem base" quando não há.
- `GET /api/results-matrix/positives` é a visão por robô (`matrix.positives`): aprovadas e promissoras, aprovadas
  primeiro.
- `GET /api/results-matrix/panel.html` é a fotografia de `panel.render`, a mesma que `panel --out` grava.
- O catálogo é lido na hora, como a CLI: o cache de 30 s do Compor deixaria o estágio dos robôs defasado depois de um
  teste novo (achado no teste de paridade).
- Só leitura. As ações do painel vivo (backtest, bateria, resample, especificações, atualizar, parar tudo) seguem no MT5
  Extração.

QA pelo `run.sh --plus` da release `plus-a730c36fe889` (base sintética privada com 12 backtests Python e vereditos do
Filtro C gravados pela CLI, Brave headless): matriz, detalhe e visão por robô pela tela; matriz igual a `matrix.build`,
contagens iguais a `panel --json` e HTML igual ao de `panel --out` exceto o minuto de geração.

Matriz de paridade: 69/548 verdes (`panel` e os quatro atalhos "Painel de resultados" do Tk).

#### 18.2.1s Validar e comparar: campanhas de padrões T13.4 (09/12/2026)

Quinto recorte de **Validar e comparar**, pelos mesmos serviços do SDK de `mt5x laboratory pattern-*` e
`mt5x experiments pattern-*`:
- **Recorte:** fontes locais com namespace e relógio (`pattern-sources`), elegibilidade por família (`pattern-qualify`,
  só leitura) e congelamento no store de snapshots (`pattern-freeze`).
- **Campanha:** rascunho com o roster dos recortes congelados e janelas globais 60/20/20 em UTC (só leitura), revisado
  em JSON e registrado como `pattern-create`; a revisão fica imutável.
- **Tentativa:** a família e os parâmetros viram a definição tipada de `compile_family`, reservada como `pattern-request`;
  toda tentativa nova conta no orçamento da campanha.
- **Avaliação:** `pattern-evaluate` contra um snapshot do roster, uma por vez; o acesso ao papel é registrado antes de
  abrir o snapshot. "Dia UTC sintético" fica marcado como só QA.
- **Consulta:** status da campanha (`pattern-status`), recibos persistidos (`pattern-evaluations`) e recibo com fatos
  (`pattern-evaluation`), com o HTML de `--html`.
- Os pares de preset (`experiments paired-*`) não estão na base desta pilha: vivem na linha do Pilar Operacional (#435).

Achado no QA: o journal conta exposição com comparação inclusiva (`store.overlapping`, `<=`), mas as janelas da
campanha são semiabertas. Com o fim do treino igual ao início da validação, avaliar no treino também marca a validação
como "acesso registrado". O efeito é conservador (superestima a exposição, nunca a esconde) e igual na CLI; a correção
cabe ao dono do journal de experimentos.

QA pelo `run.sh --plus` da release `plus-a390842b020a` (base sintética privada QAWIN M5, relógio −3 h, Brave headless):
fontes, qualificar, congelar, campanha, tentativa e avaliação (1,0 s, 124 eventos) pela tela; fontes, campanha,
tentativa, status, recibos e os dois HTML iguais aos da CLI.

Matriz de paridade: 76/548 verdes (`pattern-create/-request/-evaluate/-status` e `pattern-sources/-evaluations/-evaluation`).

#### 18.2.1t Compor completo: editar, revisão, Manual, renomear, importar e consultar (09/12/2026)

Conclui o percurso **Compor** (§18.1.8, item 2) pelos serviços do percurso de presets do Tk:
- **Editar por grupos:** parâmetros da estratégia, lotes (modo, risco %, volume) e os grupos da composição (orientação,
  proteção, saída de lucro, parciais, política temporal, filtros de sessão e cooldown). `POST /api/presets/check` confere
  com `Composition` e `native.native_adapter`, como a prévia do Tk, e lista o que muda; nada é gravado.
- **Salvar revisão:** `POST /api/presets/{id}/revision`, como `manual.save_revision`: só Manual, revisão esperada
  obrigatória (conflito → 409) e repetição sem mudança não cria revisão. A revisão salva fica selecionada, como no Tk.
- **Salvar como Manual e Renomear:** `manual.save_as_manual` e `manual.rename_manual`, com a prévia do nome de arquivo do
  diálogo do Tk (`GET /api/presets/name-preview`).
- **Importar Manual:** `POST /api/presets/import` recebe o pacote `.zip` do Compor, extrai num diretório temporário
  privado e chama `manual.import_manual`.
- **Consultar resultados salvos:** `GET /api/presets/{id}/evidence`, a mesma busca do Tk (`execution.load_evidence` pela
  execução do contexto de teste; revisão de outra fonte consulta a prova anterior).
- Duas correções achadas no QA: o detalhe passou a mostrar o nome atual do Manual (antes, o rótulo gravado na revisão,
  defasado após Renomear); números `float` voltam ao tipo da revisão de origem quando o valor é igual, porque o JSON
  do navegador perde `2.0` e criaria revisões espúrias.
- Backtest e Replay nativos continuam no MT5 Extração (exigem o terminal).

QA pelo `run.sh --plus` da release `plus-2984e3829e44` (base sintética privada, HADOUKEN S09 2.13 aprovado extraído
por `git archive`, Brave headless): Manual criado, `fast` 20 → 12 conferido e salvo como v2, conferência sem mudança,
renomeado, e o pacote v2 importado pela tela numa segunda base (outro launcher) igual ao `import_manual` do Tk.
Consultar resultados salvos exercitou o caminho sem prova; exibir uma prova exige backtest nativo.

Matriz de paridade: 81/548 verdes (Salvar como Manual, Salvar, Salvar revisão, Renomear e Importar Manual).

#### 18.2.1u Dados: tabelas, qualidade, resample offline e exportação (09/12/2026)

Primeiro recorte de **Dados** na F9 (MP-PAR-01, MP-DAT-03), pelos serviços da CLI e do Tk:
- **Tabelas e qualidade:** `GET /api/data/tables` é o objeto de `mt5x tables`. `GET /api/data/quality` devolve os blocos
  extraídos com resumo, problemas e exemplos; as linhas são as que `mt5x quality --all --details` imprime.
- **Resample offline:** `POST /api/data/resample` é `mt5x resample` sem `--session-aware` (que exige o terminal):
  monta timeframes maiores a partir do menor já extraído, com as regras do MT5.
- **Exportar:** `GET /api/data/export` (CSV, Excel, Parquet, DuckDB) e `GET /api/data/export-many` (.xlsx com uma aba
  por tabela, CSV em .zip com `index.json`, ou .duckdb), pelo `DataExporter`. O arquivo é gerado numa pasta temporária
  em `exports/` (o destino do exportador, em disco; `/tmp` pode ser RAM) e entregue por streaming; a pasta é apagada
  depois do envio.
- **Diferença deliberada:** o Tk aceita uma cláusula WHERE livre, que o exportador concatena no SQL. Pela API local o
  filtro é um intervalo de datas validado sobre `time` (o exemplo do próprio diálogo), e a tabela precisa estar na lista
  da base, como a CLI exige.
- Extração, atualização, ticks, book e especificações exigem o terminal e seguem no MT5 Extração.

QA pelo `run.sh --plus` da release `plus-ab6809abb3fd` (base sintética privada QAWIN/QAWDO M5 com blocos de qualidade e
uma lacuna, Brave headless): qualidade com o gap, quatro formatos e a janela de um dia, resample M5 → M15/H1 em 2,8 s e
exportação múltipla nos três formatos; tabelas, qualidade, resample, CSV (bytes) e Parquet (conteúdo) iguais aos da CLI;
nenhum temporário ficou em `exports/`.

Matriz de paridade: 93/548 verdes (`tables`, `quality`, `resample`, `export`, resample do painel e as exportações do Tk).

#### 18.2.1v Configurações › Recursos: espaço, higienização, arquivo e cópias (09/12/2026)

Primeiro recorte de **Configurações** (MP-PAR-06), pelos serviços de `mt5x resources`:
- **Leitura:**
  - `status`: base, disco, pastas, crescimento e alertas. Grava a medição, como a CLI.
  - `scan`: candidatas com motivo e protegidas.
  - `archives`, `backups` e `history`.
  - `files`: só a lista de logs e exportações mais velhos que a retenção.
  - Os objetos são os de `mt5x --json resources ...`.
- **Ações com confirmação explícita:** HTTP 428 com a pergunta, que a tela mostra e repete com `confirm`, como o `--yes`.
  - `backup`: cópia conferida.
  - `vacuum`: otimizar.
  - `archive`: arquiva e retira a tabela da base; é reversível.
  - `restore`: aceita só caminhos da lista de arquivos.
  - Origem registrada no histórico: `plus`.
- **Continuam no MT5 Extração:** as ações irreversíveis ou de risco maior (voltar a base inteira a uma cópia, aparar
  séries, apagar arquivos e registros órfãos), a automação, a quarentena de sessões e o Google Drive.

QA pelo `run.sh --plus` da release `plus-d2d0501eca85` (base sintética privada com três séries, Brave headless):
- medição, higienização com 3 candidatas, cópia de 5,2 MB e otimizar (5,2 → 5,0 MB);
- arquivar e restaurar `qavelho_5_minutos` com as 500 linhas, cada ação com a pergunta de confirmação e registrada no
  histórico, mais novo primeiro;
- status (séries, disco, pastas), scan, archives, backups, files e history iguais aos da CLI.

Matriz de paridade: 107/548 verdes (`resources status/scan/archive/archives/restore/vacuum/backup/backups/history` e os
botões equivalentes da aba Recursos do Tk).

#### 18.2.1w Robôs: detalhe, backtest Python, reler e importar (09/12/2026)

Primeiro recorte da tela **Robôs** na F9 (MP-PAR-05), pelos serviços de `mt5x robots` e do painel do robô do Tk:
- **Detalhe:** `GET /api/robots/{chave}` traz fatos, descrição, avisos, parâmetros agrupados com os valores do código ou
  de um preset (marcando o que muda) e o risco correspondente, validações, backtests e baterias gravados. O catálogo é
  lido na hora; "Reler o catálogo" (`GET /api/robots?fresh=true`) ignora o cache de 60 s.
- **Rodar backtest:** `POST /api/robots/{chave}/backtest` só para estratégias Python, com o período do Tk; é o mesmo run de
  `mt5x robots backtest` (métricas, curva e as notas do resultado). Robôs MQL5 rodam no Strategy Tester, que segue no
  MT5 Extração.
- **Importar:** `POST /api/robots/import` com o caminho de um `.mq5`/`.ex5` ou de uma pasta deste computador, como
  `mt5x robots import`; caminho inexistente ou de outro tipo é recusado.
- **Ligações:** Validar estratégias leva ao Laboratório › Validar e comparar; Comparar lote desta revisão aparece para runs
  de um plano de TFs.
- Nada aqui inicia, pausa ou para robôs: Robôs em operação, bateria, Tester e PLAY DEMO seguem na F8 e no MT5 Extração.

QA pelo `run.sh --plus` da release `plus-88562fa976b6` (base sintética privada, um `.mq5` avulso e uma pasta de teste,
Brave headless):
- importar o arquivo e a pasta;
- detalhe MQL5 com os parâmetros agrupados e o risco;
- backtest Python e Reler o catálogo;
- backtest igual ao de `mt5x robots backtest` e catálogo com as mesmas chaves de `mt5x robots list`.

O backtest do QA não teve operações. A curva com operações está coberta no teste automatizado (38 operações).

Matriz de paridade: 113/548 verdes (Reler, Importar arquivo e pasta, Rodar backtest, Validar estratégias e a tela Robôs).

#### 18.2.1x Atividade: trabalhos, retrato, auditoria e comandos (09/12/2026)

A tela **Atividade** (§11.9, MP-PAR-07 em parte) deixa de ser só eventos e logs:
- **Trabalhos:** `GET /api/activity/jobs` reúne os trabalhos desta sessão da API que já tinham progresso e
  cancelamento na tela de origem (estudo do Laboratório › Analisar, Filtro C de Validar e execução de plano de Campanhas),
  ativos primeiro. `DELETE /api/activity/jobs/{tipo}/{id}` cancela pelo mesmo registro da tela de origem, com a mesma
  regra (o que já foi gravado fica). `GET /api/activity` passa a trazer a mesma lista no lugar do aviso "chega com
  Backtests". A tela consulta a fila a cada 1 s com trabalho ativo (4 s sem) e relê o retrato quando um trabalho termina.
- **Retrato do projeto:** `GET /api/activity/status` é `mt5x status` (`agent.status`), com o mesmo objeto `data`.
- **Auditoria:** `GET /api/activity/audit?fail_on=&mt5=` é `mt5x audit [--mt5] [--fail-on]` (`audit.run_audit`), com o
  mesmo `data` mais `fail_on` e `account_note`. Com `mt5=true` a conta é lida pela ponte somente leitura
  (`TerminalGateway.status`); sem terminal, a tela diz por que a conta não foi consultada.
- **Comandos da CLI:** `GET /api/activity/commands` é `mt5x commands` (`automation.catalog.command_tree`), filtrável por
  comando, ajuda ou argumento.
- Nada aqui envia ordem. A única rota de escrita nova é o cancelamento de trabalho.

QA pelo `run.sh --plus` da release `plus-c6be28e90516` (base sintética privada, terminal ausente, Brave headless):
- retrato, auditoria (`--fail-on médio`) e comandos iguais à CLI, objeto `data` inteiro;
- validação de 33 combinações em Executando (3/33 com a etapa atual) e cancelada pela fila em 3,8 s, com as 3 combinações
  já validadas gravadas e o retrato relido em seguida;
- auditoria com consulta da conta e terminal ausente, com o motivo na tela;
- nenhum erro no console, e as tabelas novas sem rolagem lateral a 1600 px.

Matriz de paridade: 117/548 verdes (`mt5x status`, `mt5x audit`, `mt5x commands` e o menu Atividade).
Seguem pendentes nesta tela:
- extração (Iniciar, Atualizar até agora e Cancelar), que precisa do terminal;
- atalhos na área de trabalho e no menu;
- notificações;
- eventos por instância (F6/F8).

#### 18.2.1y Backtests: estratégia, lote e guia das estratégias (09/12/2026)

A tela **Backtests** (§11.7, MP-PAR-04) deixa de ser "em breve":
- **Backtest de estratégia:** `POST /api/backtests/strategy` é `mt5x backtest --symbol --tf --strategy [--param] [--from]
  [--to]` (`strategies.backtester.run_backtest`), com o mesmo objeto `data`. A tela mostra os parâmetros padrão da
  estratégia para editar, as métricas, a curva, as saídas, as notas da CLI e as últimas 500 operações. "Baixar operações
  (CSV)" entrega o mesmo arquivo de `--trades-out`. Um backtest de estratégia por vez.
- **Lote robôs × ativos × TFs:** `POST /api/backtests/batches` é o diálogo "Iniciar backtest" do Tk, a ação Backtest do
  painel e `mt5x robots backtest r1,r2 --symbols --tfs [--from] [--to] [--resume]` (`robots.backtest.run_batch` com
  orçamento e checkpoint), com o mesmo `data` da CLI.
  - Um lote por vez, até 200 testes pela tela.
  - Cancelar (na tela ou na fila da Atividade, tipo `lote`) para entre testes e deixa o lote `interrupted`, retomável
    por `--batch-id`.
  - Série que não existe na base fica "não testado", como na CLI.
  - Só robôs Python; robôs MQL5 aparecem desabilitados e são recusados com 409, porque o Strategy Tester segue no MT5
    Extração.
- **Estratégias:** `GET /api/backtests/strategies` é `mt5x strategies` (no Tk, Ajuda › Sobre as estratégias): regime,
  acerto típico, risco:retorno, complexidade, TFs, mercados, parâmetros padrão e o que evitar.
- Nada aqui envia ordem.

QA pelo `run.sh --plus` da release `plus-b77c525fff50` (base sintética privada com três ativos em M5 e dois montados em
M15, terminal ausente, Brave headless):
- `donchian` em QAPETR M5 com `stop_atr=2.5`: 14 operações, `data` igual ao da CLI e CSV byte a byte igual ao de
  `--trades-out`;
- lote 2 robôs × 3 ativos × 2 TFs com as mesmas 12 linhas da CLI (10 testados, 2 sem série);
- lote de 33 cancelado depois de 2 a 4 testes, com a dica de retomada;
- Selecionar todos e Limpar seleção conferidos pelo total do botão;
- nenhum erro no console, e as tabelas sem rolagem lateral a 1600 px.

Os números do QA vêm de dados sintéticos e não dizem nada sobre as estratégias.

Matriz de paridade: 125/548 verdes. Seguem pendentes nesta tela:
- `mt5x portfolio` (terminal, Operar);
- Strategy Tester e replay MQL5;
- os controles de janela do Tk;
- as campanhas operacionais e planos JSON da linha #429 → #435.

#### 18.2.1z Visão geral: carteira com risco até o stop, alertas e trava PARAR TUDO (09/12/2026)

A **Visão geral** (§11.3) ganha as faixas 2, 4 e 5 com serviços que já existem, sempre em leitura:
- **Carteira e risco até o stop:** `GET /api/cockpit` traz `mt5x portfolio` (`robots.portfolio.snapshot`), lido pela
  mesma ponte somente leitura da API quando o terminal está conectado. Um adaptador só expõe `account_info`,
  `positions_get`, `orders_get`, `symbol_info` e `order_calc_profit`. Sem terminal, vale o retrato do HDK_AccountGuardian
  (`mt5x portfolio --guardian`). A tela mostra estado, risco até o stop (posições e ordens), flutuante, posições e
  ordens sem stop e, pela ponte, a tabela por dono.
- **Alertas e travas:**
  - a trava PARAR TUDO, quando o arquivo de parada lido por `mt5_tools.kill_file` existe (ligar e desligar seguem no MT5
    Extração e na F6);
  - carteira em ALERTA, posições sem stop, risco incompleto, ativo com mais de um dono e retrato vindo do guardião;
  - séries desatualizadas e ativos sem especificação (`mt5x status`), com ligação para a auditoria da Atividade.
- **Robôs** por estágio e validações (`mt5x status`), relidos quando um trabalho termina.
- **Trabalhos** em andamento, da fila da Atividade.
- A tela relê carteira, trava e trabalhos a cada 5 s.
- Seguem por vir:
  - patrimônio do dia (F3) e perda do dia × limite e stop global (Safety, F3/F6);
  - robôs em operação (F8);
  - a Jornada do ativo, que existe só na linha #429 → #435.

QA pelo `run.sh --plus` da release `plus-49f6f645f3b9` (base sintética privada, terminal ausente, prefixo Wine de QA com
`Common\Files` vazio, Brave headless):
- sem retrato, a carteira diz por que está indisponível;
- com um retrato sintético do guardião, risco 400 (320 + 80) e estado ALERTA, objeto igual a
  `mt5x --json portfolio --guardian`;
- criar o arquivo de parada virou o alerta "PARAR TUDO está ligado" em até 5 s;
- uma validação de 33 apareceu em Trabalhos com o progresso, e o cartão de robôs foi relido quando ela terminou;
- nenhum erro no console.

O modo pela ponte é igual a `mt5x --json portfolio` com terminal simulado no teste automatizado, sem `order_send`; falta
QA com terminal real, por isso `cli:portfolio` segue pendente na matriz (125/548).

#### 18.2.1aa Dossiê: fotografia do Dashboard Contínuo de ativo ou robô (09/12/2026)

O **Dossiê** (§11.8) passa a gerar e mostrar a fotografia do plano DASH, sem mudar o contrato:
- **Gerar:** `POST /api/dossier` é `mt5x dashboard`, com as mesmas regras de `dashboard/commands.run`:
  - modo ativo: `--symbol --tf --as-of [--from] [--to]`, por `generator.generate`;
  - modo robô: `--robot --as-of [--run]`, por `generate_robot`;
  - corte e janela exigem fuso, e a tela usa o do navegador por padrão.
  A fotografia fica na memória da sessão da API (as últimas 12), para que resumo, Abrir e Baixar mostrem a mesma.
- **Resumo:** assunto, corte, dados até, erros, seções (estado e se ficam ocultas por padrão, com o motivo) e
  capacidades.
- **Abrir o dossiê e Baixar HTML:** `GET /api/dossier/{id}.html` é o documento de `--html`
  (`dashboard.document.render`). Ele vai com a CSP do próprio documento mais `frame-ancestors 'none'`, como no servidor
  do Dashboard: sem rede, só o script embutido com hash.
- **Proteção da API:** a `GuardMiddleware` passa a manter a CSP de uma rota que já traz a sua. As demais respostas
  continuam com a CSP da casca, e `nosniff`, `no-referrer` e `X-Frame-Options: DENY` valem para todas.
- Nada aqui coleta, calcula ou envia ordem.

QA pelo `run.sh --plus` da release `plus-3b895a3726d6` (base sintética privada, um backtest Python gravado, terminal
ausente, Brave headless):
- modo ativo e modo robô com as fotografias embutidas iguais às de `mt5x dashboard --html` (só `generated_at_utc`
  difere);
- os dois documentos abertos no navegador com "Fotografia conferida", o gráfico do robô desenhado e o `fetch` bloqueado
  dentro deles;
- a troca de modo esconde a linha certa;
- nenhum erro no console.

Matriz de paridade: 126/548 verdes (`mt5x dashboard`). Seguem pendentes:
- a seção de surpresa, que depende do produtor DASH;
- a consolidação do Dashboard Flask e do painel vivo como rotas desta API (§17.3).

#### 18.2.1ab Configurações: aparar, órfãos, apagar arquivos, voltar a uma cópia e diagnóstico (09/12/2026)

**Configurações › Recursos** ganha as ações de risco maior de `mt5x resources`. Todas pedem confirmação, como o `--yes`
(HTTP 428 com a pergunta), e ficam no histórico com origem `plus`:
- **Aparar séries** (`POST /api/resources/trim`): sem confirmação devolve o plano de `resources trim` sem `--yes`, e a
  pergunta mostra o plano. Funciona para uma tabela com os dias a manter ou pela retenção de [RESOURCES]. As linhas
  velhas vão para o arquivo, e Restaurar devolve.
- **Registros órfãos** (`GET/POST /api/resources/orphans`): lista e remove os registros de controle de tabelas que não
  existem mais.
- **Apagar arquivos antigos** (`POST /api/resources/files`): logs e exportações além da retenção.
- **Voltar a esta cópia** (`POST /api/resources/restore-backup`): só uma cópia da lista. A troca é recusada (409) com
  trabalho em andamento na fila da Atividade ou um backtest, resample, prévia ou avaliação em curso. O serviço guarda
  antes o estado atual, e a API limpa os caches depois.
- **Higienização:** Marcar todas, Desmarcar todas e Mostrar protegidas.

**Configurações › Diagnóstico** ganha **Diagnóstico do ambiente** (`GET /api/doctor`), o `mt5x doctor`: Python,
ambiente, dependências, configuração, ponte e conta, só leitura.

QA pelo `run.sh --plus` da release `plus-13561027c361` (base sintética privada com um órfão, arquivo e cópias numa pasta
privada de QA, limpeza de logs e exportações desligada, Brave headless):
- órfão removido, igual a `resources orphans`;
- aparar 962 linhas com o plano igual ao da CLI;
- cópia, aparar 1500 → 538 e Voltar a esta cópia → 1500, com a cópia do estado anterior;
- marcar e desmarcar todas;
- diagnóstico igual a `mt5x --json doctor` (22 verificações);
- nenhum erro no console.

"Apagar arquivos antigos" não teve QA ponta a ponta, porque `logs/` e `exports/` da release são as pastas reais do
projeto. Ela está coberta no teste com pastas temporárias e segue pendente na matriz, como "Mostrar protegidas" (a base
de QA não tinha protegidas).

Matriz de paridade: 136/548 verdes. Seguem no MT5 Extração:
- salvar limites e a automação opt-in;
- sessões e Google Drive;
- arranjo da janela do MT5 e PARAR TUDO (F6);
- atalhos e tema do Tk.

#### 18.2.1ac Operar em leitura: tipo de gráfico, captura, atalhos de TF, régua e histórico do dia (09/12/2026)

**Operar** (§11.4) avança só na parte de leitura. A boleta (comprar, vender, zerar, cancelar, inverter), as intenções e a
trilha de auditoria seguem para o executor MQL5 sobre a Safety (F6): nada aqui envia, altera ou cancela ordens.
- **Gráfico:**
  - tipo velas, barras ou linha (lembrado na janela);
  - **Captura (PNG)** pelo `takeScreenshot` da biblioteca do gráfico;
  - **dígitos + Enter** com o gráfico em foco trocam o TF (`5`, `15`, `60`, `240`, `D`, `W`, `MN`), e um TF que não
    existe é avisado (§11.11);
  - o **botão do meio** abre a régua (variação em preço, em pontos nas casas do preço, em % e em barras), e o segundo
    clique ou **Esc** fecha.
- **Histórico do dia:** `GET /api/operate/history` usa os fatos da conta já gravados (`collector.account_facts`) e a
  mesma projeção de operações de Performance (`projection.operations`). Entram as operações com entrada ou saída no dia
  do servidor, que é calculado com `[APP] broker_utc_offset`, porque o MT5 grava o horário do servidor como se fosse UTC.
  Sem o relógio declarado, o dia é contado em UTC e a resposta avisa.
- Operar não tem linhas próprias na matriz de paridade, que segue com 136/548.

QA pelo `run.sh --plus` da release `plus-c163c02ab928` (base sintética privada com M5 e M15 montado, fatos sintéticos de
uma conta QA-Demo com operações de ontem e de hoje, terminal ausente, Brave headless):
- velas, barras e linha;
- captura PNG baixada;
- `1`, `5`, Enter levou ao M15, e `99` foi avisado;
- a régua com a linha tracejada some com Esc, e a etiqueta fica dentro do gráfico;
- o histórico mostrou as 2 operações de hoje (líquido −39,00), sem a de ontem;
- nenhum erro no console.

Com preços sintéticos de 6 casas, a régua conta pontos de 0,000001; com dados do terminal, as casas são as do ativo.

Em **Indicadores**, **Carregar** aplica a seleção. **Carregar automaticamente** aplica as mudanças da lista e
desabilita o botão manual. **Carregar todos** aplica o catálogo plotável e pode limpar a seleção. Séries sem
valores ficam identificadas em **Estado dos indicadores**. O cálculo continua no registro Python.

**Plotar agrupado** mantém as sobreposições (como as médias do Alligator) no preço. Indicadores comparáveis
dividem o mesmo eixo. RSI e MACD podem ocupar o mesmo painel, com o RSI à esquerda em 0–100 e o MACD à direita
em unidades de preço. As legendas identificam a linha ou o histograma e seu último valor disponível.
**Tela cheia** amplia a área rolável dos painéis e mantém o gráfico atual.

Nos seis grupos de preço, momentum, inclinação, amplitude, volatilidade relativa e
posição no canal, a forma distingue séries com funções diferentes. Donchian usa
degraus, faixa translúcida na janela atual e menor opacidade na anterior. O MACD
mostra histograma centrado em zero. RSI e MACD usam cores próprias nos eixos.
A inclinação, a compressão Bollinger × Keltner e os limites do RSI têm mudanças
de cor no cruzamento desenhado. A cor de amplitude do ATR compara o valor com a
média das 20 barras válidas consecutivas anteriores. Focar uma etiqueta da
legenda destaca a série e atenua as outras do painel.

O agrupamento é o padrão de uma sessão nova e pode ser desligado. Larguras e
distâncias dos canais dividem o eixo em unidades de preço. As larguras relativas
e a posição no canal usam escalas próprias. O MACD clássico conserva suas três
séries em unidades de preço e o MACD por ATR usa o painel normalizado. Retornos
de 1, 5 e 20 barras dividem um eixo. Em painéis com duas unidades, cada unidade
tem seu próprio eixo.

O distintivo colorido do eixo mostra a série de referência e acompanha o foco
da legenda. O zero se destaca no grid e as faixas de RSI e posição identificam
os extremos. A referência anterior do Donchian usa traço interrompido com 56%
de opacidade. O volume real sem amostras ou composto apenas de zeros no recorte
fica indicado no cartão de indicadores. Zeros numa série com volume informado
continuam no gráfico.

Sem agrupamento, cada indicador de painel inferior tem cabeçalho com nome e
unidade em uma faixa reservada acima do desenho. Donchian identifica a janela
atual ou anterior no cabeçalho e reforça o contraste da referência anterior
quando ela tem o próprio painel. O controle **Ir para painel** funciona no
gráfico normal e em tela cheia.

O cartão **Indicadores** organiza a seleção pela escala em que o gráfico
agrupado desenha cada série. Eixos independentes aparecem em subconjuntos
distintos, mesmo quando compartilham o painel. A caixa de cada subconjunto
seleciona somente suas séries e indica seleção parcial. A seleção por escala
funciona também no modo sem agrupamento, com o carregamento manual ou
automático já escolhido na janela.

##### Revisão visual por indicador em Operar

O recorte abaixo cobre os 42 indicadores plotáveis do catálogo. O volume de
ticks continua sendo uma contagem. A cor usa a abertura e o fechamento do
candle de mesmo horário. Os marcadores de distância, posição e RSI assinalam
entradas em zonas e exigem duas amostras consecutivas.

| Indicador | Tratamento visual |
| --- | --- |
| RSI (14) | Escala 0–100, zonas de 30 e 70 e ponto na entrada em cada extremo. |
| RSI slope (3) | Área bicolor centrada no zero, com mudança de cor no cruzamento. |
| ATR (14) | Linha âmbar e preenchimento leve, com destaque acima da média móvel visual de referência. |
| ATR / close (14) | Faixa âmbar de base em fração do preço. |
| Bollinger width (20, 2) | Linha sólida em fração e faixa de compressão quando fica abaixo de Keltner. |
| Bollinger position (20, 2) | Linha sólida na referência 0–1 e ponto de entrada fora da faixa. |
| Keltner width (20, 1.5) | Linha intercalada em fração com a mesma faixa de comparação. |
| Keltner position (20, 1.5) | Linha intercalada na referência 0–1 e ponto de entrada fora da faixa. |
| MACD line (12, 26, 9) | Linha clara contínua e zero na escala de preço do painel. |
| MACD signal (12, 26, 9) | Linha âmbar tracejada na mesma escala do MACD. |
| MACD histogram (12, 26, 9) | Barras em torno do zero com cor de polaridade e intensidade de aceleração. |
| MACD histogram / ATR (14) | Mesma codificação de barras em escala de múltiplos do ATR. |
| Return (1 bar) | Histograma fino centrado em zero com cor de sinal. |
| Return (5 bars) | Linha contínua com mudança de cor no zero. |
| Return (20 bars) | Linha tracejada de cor estável para distinguir o horizonte longo. |
| EMA (20) distance / ATR (14) | Linha bicolor centrada em zero, em múltiplos do ATR. |
| Kaufman ER (20) | Linha pontilhada neutra na referência 0–1. |
| Real volume | Barras lilás, em unidades negociadas, com aviso no recorte sem volume informado. |
| Tick volume | Barras verdes, vermelhas ou cinza pela direção do candle. O valor no eixo repete a cor. |
| Alligator jaw (13) | Linha azul sobre o preço. |
| Alligator teeth (8) | Linha vermelha tracejada sobre o preço. |
| Alligator lips (5) | Linha verde mais espessa sobre o preço. |
| Alligator separation | Linha tracejada em unidades de preço no painel de amplitudes. |
| AO (5, 34) | Histograma de impulso centrado em zero. |
| AO slope (1) | Linha contínua bicolor em unidades de preço por barra. |
| AO second difference | Barras estreitas centradas em zero e deslocadas ao lado das barras do AO no modo agrupado. |
| AC (5, 34, 5) | Linha bicolor tracejada ao lado do AO e histograma na visão individual. |
| AC slope (1) | Linha tracejada bicolor na escala das inclinações em preço. |
| Donchian atual, limite superior | Borda azul em degraus na faixa sobre o preço. |
| Donchian atual, limite inferior | Borda ciano em degraus na faixa sobre o preço. |
| Donchian atual, centro | Degrau fino pontilhado no centro do canal. |
| Donchian atual, largura | Degrau sólido em unidades de preço, junto às demais amplitudes. |
| Donchian atual, posição | Degrau sólido na referência 0–1 com ponto na entrada fora da faixa. |
| Donchian atual, distância superior | Distância assinada ao limite superior, em azul e com guia de zero. |
| Donchian atual, distância inferior | Distância assinada ao limite inferior, em ciano e com guia de zero. |
| Donchian anterior, limite superior | Degrau azul tracejado de menor opacidade sobre o preço. |
| Donchian anterior, limite inferior | Degrau ciano tracejado de menor opacidade sobre o preço. |
| Donchian anterior, centro | Degrau tracejado de baixa ênfase no centro da referência anterior. |
| Donchian anterior, largura | Degrau tracejado em preço, com violeta mais forte na visão individual. |
| Donchian anterior, posição | Degrau tracejado na referência 0–1, com ponto na entrada fora da faixa. |
| Donchian anterior, distância superior | Ponto na primeira passagem acima do limite anterior, com zero visível. |
| Donchian anterior, distância inferior | Ponto na primeira passagem abaixo do limite anterior, com zero visível. |

##### Controles de gráfico nas outras áreas do Plus

| Área | Controles e desenho |
| --- | --- |
| Laboratório → Analisar | O cartão agrupa os indicadores pelos eixos de Operar. A prévia da série gravada tem carga manual, automática e completa, limitada à janela gráfica de até 5.000 barras. O cálculo do estudo continua explícito, com até oito indicadores. O relatório fechado mantém sua grade UTC, proveniência e valores. |
| Laboratório → Preset × ativos | A seleção do robô pode carregar automaticamente as curvas gravadas. Cada ativo pode ser ocultado e as curvas podem dividir o eixo percentual ou ficar em painéis próprios. Vale a mesma prova de composição da revisão e a referência de 100% de cada curva. |
| Performance | Tela cheia no acumulado e no diário. A vista por robô permite escolher as curvas e separar em painéis até doze simultaneamente. |
| Calendário | Tela cheia na curva acumulada de operações fechadas do dia. A data, a ordem das operações e o recorte vêm do mesmo serviço. |
| Backtests e Robôs | Curva de patrimônio com zoom, tela cheia e valores no eixo, na ordem dos pontos gravados. Rodar um backtest continua uma ação explícita. |

Analisar compartilha com Operar as cores, os tipos de traço, os limites por
indicador, as legendas, o foco e a separação de eixos. Timeframes aparecem no
rótulo quando o estudo combina mais de um. Os volumes de outro timeframe têm
cor neutra quando o candle correspondente está fora da grade do gráfico.
A prévia usa a abertura no relógio da base. O estudo congelado usa fechamento
UTC. Trocar agrupamento ou tema e abrir tela cheia atua sobre o resultado já
carregado, inclusive as escolhas de visibilidade da revisão. Fatos armazenados,
pulsos de fontes vinculadas e intenções mantêm a semântica e a unidade próprias.

A carga automática de indicadores e de curvas gravadas começa ligada em
Operar, Analisar e Preset × ativos. A preferência manual do usuário é lembrada.
As telas de resultado carregam os dados do recorte selecionado. Calcular um
estudo ou rodar um backtest continua uma ação explícita.

Quando há mais de um painel, o seletor à esquerda promove o escolhido ao topo
e aumenta sua altura, com o anterior logo abaixo. Operar e Analisar começam no
preço. Comparações em painéis separados começam na primeira curva visível.
Em Performance, a curva acumulada começa em destaque e pode trocar de lugar
com o resultado diário. A troca reaproveita séries, eixos e janela visível.
A régua e as anotações seguem o preço quando ele está em outro painel.

Dados abre os gráficos de Operar e Analisar no contexto da série. As tabelas,
matrizes e recibos de consulta conservam a leitura tabular. A abertura do
Dossiê pelo Plus desenha a fotografia automaticamente e permite ampliar e
subir um gráfico da narrativa. O download HTML e a identidade da fotografia
continuam sendo os da linha de comando.

##### Piloto de angulação em EURUSD M15

Operar → Indicadores → **Angulação na base** usa a série EURUSD M15 da base.
Laboratório → Analisar → **Selecionar piloto de angulação** seleciona os
ângulos e os desvios de RSI (14), histograma MACD (12, 26, 9) e ATR / close (14).
As seis saídas são exploratórias e ficam em dois grupos por escala.

- A inclinação é a diferença em três barras consecutivas dividida por três.
  A escala é a mediana das 100 inclinações absolutas anteriores. O ângulo é
  `degrees(arctan(inclinação / escala))`.
- O desvio subtrai a média dos 100 ângulos anteriores. A mesma janela fornece
  P05 e P95, com interpolação linear. O marcador identifica a entrada acima de
  P95 ou abaixo de P05, com banda anterior conhecida. Persistência na mesma
  cauda mantém o valor sem repetir a marca.
- O cálculo usa o fechamento nominal UTC e reinicia as janelas após lacunas
  na grade. A barra em formação, o aquecimento e a escala zerada têm estado
  explícito. O timestamp de abertura em Operar conserva o eixo da base.
- O estudo congela os canais e as referências, e registra um hash de
  integridade dos valores e eventos. A conferência recalcula do mesmo snapshot
  e compara as séries e os eventos. A prova usa a disponibilidade nominal da
  barra. Amostra, relógio e origem ficam no relatório.
- O piloto reutiliza o registro nativo como fonte das três séries e tem
  versão própria. As definições, hashes e materializações dos indicadores
  anteriores conservam seus contratos. O piloto não grava as séries
  derivadas no feature store nem inicia backtests ou ordens.

###### Inspeção visual dos eventos de angulação

- No gráfico, **Foco** identifica a série dona da faixa P05–P95 e da média.
  Com um indicador em foco, as demais linhas angulares ficam atenuadas e o
  painel de desvio mostra a série escolhida. **Todos** devolve a comparação.
- **Mostrar eventos no preço** é opcional. As marcas identificam a entrada
  acima de P95 ou abaixo de P05 pelo formato e pela posição. É possível
  localizar a barra clicando na marca ou pelos botões de navegação. No
  Laboratório, a tabela destaca o evento e também permite localizar a barra.
- **Vista de investigação** mantém preço, indicador de origem, ângulo, desvio
  e indicador comparado no mesmo eixo de tempo e com escalas próprias. As
  séries derivadas da evidência congelada conservam as lacunas de origem.
  A seleção muda a apresentação. Os dados e a identidade do estudo são
  preservados.
- A inspeção do candle apresenta uma linha de evidência visual por indicador
  com ângulo, desvio, média e estado do evento. O OHLC usa a precisão do gráfico.

###### Vínculos entre painéis de angulação

Com **Plotar agrupado** desmarcado, **Vínculos angulares** mostra um círculo
em torno da marca de cada indicador participante e um traço pontilhado entre
os painéis. Cada combinação de dois indicadores tem uma cor estável. A
participação dos três usa uma cor comum. A legenda identifica a combinação.
Quando ângulo e desvio estão visíveis, o desenho usa o ângulo para representar
o evento uma vez. A captura PNG de Operar inclui os vínculos.

- **Eventos na mesma barra** liga entradas em P05 ou P95 no mesmo candle,
  inclusive quando as duas entradas têm sentidos opostos.
- **Defasagens do estudo** usa pares de direção angular avaliados que o
  relatório congelado marcou consistentes no próprio corte temporal. A
  apresentação exige a distância nominal exata e sinais compatíveis com a
  direção da associação. Exibe defasagem, correlação e suporte fora da amostra.
  O vínculo é exploratório e o gráfico conserva o cálculo e o relatório
  gravados. Operar oferece as coincidências de barra.

A seta e a cor da marca indicam a inclinação do indicador. **▲ Aclive**
usa verde-água e **▼ Declive** usa rosa. Uma inclinação nula recebe um
ponto neutro. P05 e P95 continuam visíveis nos detalhes como posição na
faixa histórica. Um aclive pode entrar abaixo de P05 se as inclinações
anteriores eram mais altas. A cor do círculo continua identificando o
conjunto de indicadores. O filtro deixa isolar vínculos em que todos
sobem, todos descem ou as direções são diferentes.

**Resposta histórica do preço por direção angular**, em Analisar, compara
RSI, histograma MACD, ATR/close e barras com dois ou mais indicadores em
evento. Mostra tamanho da amostra, frequência de alta, retorno mediano e
frequência de viradas em 15, 60 e 120 minutos. A referência usa barras
elegíveis sem evento. Na comparação conjunta, todos os indicadores
selecionados precisam ter direção e estado do evento disponíveis. As
janelas de preço usam barras fechadas e contínuas no mesmo dia UTC.
A frequência de viradas usa o subconjunto que também tem retorno anterior
de mesma duração e diferente de zero. A leitura é descritiva e começa do
relatório congelado, sem mudar sua identidade. Os horizontes podem
sobrepor barras. O protocolo registrado conduz a validação temporal
separada antes de uma hipótese de filtro ou saída.

#### 18.2.1ad Performance: recortes da conta e o livro de operações dos robôs (09/12/2026)

**Performance** (§11.5) ganha duas abas, sem negociação e sem recálculo na tela (INV-9).
- **Conta** (fatos nativos gravados, `collector.projection`):
  - filtros de origem manual × automático por magic (MP-PERF-09) e multisseleção de magics e ativos, com "Todos" e
    "Limpar"; o selo mostra o recorte efetivo;
  - curva por operação fechada consolidada ou por magic; as curvas por magic somam a consolidada em cada saída
    (MP-PERF-02, conferido em teste);
  - resultado diário (o mesmo agrupamento do Calendário sobre o recorte), distribuição ganho/perda/zero com números e
    sequências (MP-PERF-03);
  - cartões de melhor e pior robô, resultado do dia do servidor (`[APP] broker_utc_offset`, como em Operar) e drawdown
    atual (do pico à última operação fechada);
  - lucro × prejuízo por robô, ranking com colunas escolhíveis (lembradas), tela cheia e CSV das colunas visíveis
    (MP-PERF-05/06, parte);
  - operações com duração e CSV (MP-PERF-07, parte).
- **Livro dos robôs** (`mt5x trades`): importar backtests gravados, runs, trajetória, relatório, insights e simulação de
  regras por robô ou ativo, comparação de modos de execução, e status e importação do calendário econômico. As partes de
  dados de `report`, `insights`, `simulate` e `compare` saíram de `trade_analytics/commands.py` para funções que a CLI e
  a API chamam (`report_data`, `insights_data`, `simulate_rules`/`simulate_data`, `compare_data`); a saída da CLI não
  mudou (`tests/test_trade_cli.py`). Uma análise do livro por vez (409); a trava entra na lista que impede voltar a uma
  cópia. A importação do calendário lê só o caminho padrão; `calendar install|export` abrem o terminal e seguem na CLI.

Matriz de paridade: 144/548 (+8: `trades`, `trades import|runs|trajectory|compare`, `trades calendar` e
`trades calendar status|import`). `trades report|insights|simulate` também estão na tela, mas não têm linha (o
varredor não expande aquele laço). Continuam pendentes `trades calendar install|export` (terminal real) e
`trades fidelity|opportunities|recovery|router`, ausentes desta composição.

QA pelo `run.sh --plus` na árvore de `c7fbf16`, publicada sem diferença como `plus-c7fbf16cbc55` (base sintética
privada, três backtests Python, um run retirado do livro para a importação, fatos sintéticos de uma conta QA-Demo com
magics 0, 111 e 222 em sete dias, CSV de eventos sintético, terminal ausente, Brave headless):
- conta: 10 operações, líquido +87,00, dia −24,00, drawdown atual 24,00, melhor Magic 111 e pior Magic 222; origem
  manual, Magic 111 e "Limpar" refiltraram; coluna escondida e os dois CSVs baixados;
- livro: importação de 1 run (30 operações, parcial); relatório, simulação e comparação iguais à CLI na mesma base; a
  trajetória do run reimportado recusa com a mesma mensagem da CLI; calendário com 3 eventos;
- nenhum erro no console.

Ficam para as fases com coletor (F3/F4): curva intradiária de 1 s, cartões ao vivo com pendentes, MFE/MAE e motivo de
saída das operações da conta, e a conferência no formato do relatório do MT5 (§14.4).

**Leitura parcial e zero (13/12/2026).** A sincronização enumera os motivos e o número de operações incompletas na leitura,
incluindo ausência de lucro ou custo. Em Performance, totais sem operação fechada
elegível ficam ausentes. Um total apurado de zero aparece como valor monetário.
A janela solicitada e os deals recebidos registram a leitura observada. A cobertura
do provedor, o frescor e a reconciliação com relatório DEMO seguem pendentes.

**Recibo de sincronização (13/12/2026).** A leitura confirmada de deals
registra a identidade da conta, a instância configurada, o instante observado
em UTC e a janela pedida. O recibo e os deals entram juntos numa transação.
Performance e Calendário recuperam o último recibo, inclusive quando a consulta
retornou zero deals. A janela descreve a consulta ao terminal. A ingestão de
ordens, a retenção do coletor e a cobertura do provedor continuam pendentes.

#### 18.2.1ae Calendário: visão anual, agrupamento declarado e o dia por robô e ativo (09/12/2026)

**Calendário** (§11.6, MP-CAL-01/02), em leitura sobre os fatos nativos gravados:
- **Mês e ano:**
  - grade mensal e visão anual dia a dia, com navegação por mês e por ano;
  - cor em escala divergente (intensidade pelo |líquido| frente ao maior dia do ano) e o valor sempre escrito;
  - cada dia traz n, ganhos, perdas, zeradas e a dispersão (pior a melhor operação);
  - totais do mês e do ano com dias positivos e negativos e custos.
- **Agrupamento declarado:** pela saída (padrão) ou pela entrada, na resposta (`grouping`), no selo e na nota do
  relógio. O dia continua sendo a data do `time` do deal no relógio do servidor; a sessão do instrumento não é usada.
- **Recorte de Performance:** origem manual × automático, magics e ativos (`projection.select`).
- **Dia aberto** (`GET /api/calendar/day`):
  - métricas do dia;
  - resultado por robô (magic) e por ativo;
  - curva por operação fechada na ordem de saída;
  - as operações e as abertas ou incompletas que tocam o dia, contadas fora.

  A soma por robô, a soma por ativo e o fim da curva fecham com a célula (teste).
- `projection.calendar` ganha agrupamento, dispersão e totais por ano, e `projection.calendar_day` é nova. Performance
  continua lendo o resultado diário da mesma função.

Calendário não tem linhas próprias na matriz de paridade, que segue com 144/548.

QA pelo `run.sh --plus` na árvore de `6375c55`, publicada sem diferença como `plus-6375c5579f97` (fatos sintéticos de
uma conta QA-Demo com 250 operações em dois anos, uma que atravessa a meia-noite e uma aberta, Brave headless):
- dezembro de 2026 com três dias e o mês em +22,00, ano em +736,00 (59 dias positivos e 55 negativos);
- o dia 02/12 com +13,00, um robô manual e um Magic 222, um ativo, curva e operações;
- no agrupamento pela entrada só a operação que atravessa a meia-noite muda de dia (08/12 → 07/12) e o total segue 250;
- visão anual com os doze meses, ano anterior (2025: +83,00 em 18 dias), filtro manual e clique no mês;
- nenhum erro no console. O primeiro QA mostrou a nota do relógio dizendo "saída" no agrupamento pela entrada; foi
  corrigida antes do commit.

Ficam para o coletor (F3): curva de 1 s do dia e a sessão do instrumento como dia de pregão (§13.6).

#### 18.2.1af Dados › Minha base: colunas do Tk, favoritos, benchmark e a bateria de backtests (09/12/2026)

A tabela de **Dados** passa a ser a "Minha base" do MT5 Extração (`ui/inventory.py`), pelos mesmos serviços:
- **Linhas e textos:** `asset_table.build_rows` por série, `sort_rows` e `display`, com:
  - volume médio diário dos últimos 30 dias de dados (`asset_table.volumes`);
  - o robô lucrativo do backtest mais recente de cada robô (`profit_cells`);
  - a situação da base e o benchmark;
  - os favoritos sempre no topo.
- **Ordenação:** pelo cabeçalho, com o segundo clique invertendo, como no Tk; a ordem sai da API.
- **Marcação e preferências:**
  - marcar e desmarcar todos, com a contagem de ativos e séries;
  - favoritar pela estrela e editar o benchmark, gravados em `_asset_prefs`;
  - sem a tabela, os favoritos do `config/favorites.json` antigo aparecem e vão para o banco na primeira gravação, como
    o Tk faz ao abrir.
- **Bateria "Iniciar backtest":**
  - cada robô escolhido em cada série marcada (séries, não o produto ativos × TFs), pelo `robots.runner.BatchRunner`;
  - testes simultâneos limitados por `[ROBOTS] batch_max_cpu_pct|batch_max_ram_pct|batch_max_workers`;
  - andamento, cancelar (nenhum teste novo começa) e checkpoint para retomar pela CLI;
  - a bateria aparece em Atividade e bloqueia "voltar a uma cópia";
  - robôs MQL5 seguem no Strategy Tester do MT5 Extração (409).
- **Ações de cada série:** gráfico, Laboratório, qualidade, exportação e **Dossiê**, que chega com o ativo e o TF
  escolhidos (`#/dossie?symbol=&tf=`).

Matriz de paridade: 153/548 (+9 da Minha base: selecionar e desmarcar todos, ordenar, benchmark, iniciar e cancelar a
bateria, exportar e os dois "Dashboard do ativo"). Seguem pendentes em Dados:
- o que precisa do terminal: extrair, atualizar, ticks, book, símbolos do servidor, especificações, agendamento, coleta
  em tempo real, controle do MT5 e a aba Ativos com sua seleção e favoritos;
- "Preparar campanha", backtest pela célula e as colunas de Experts da Minha base.

QA pelo `run.sh --plus` na árvore de `b8900e3`, publicada sem diferença como `plus-b8900e3a5268` (base sintética
privada com volume de ticks e um backtest anterior, `batch_max_workers = 1`, terminal ausente, Brave headless):
- favorito QAWDO no topo; Volume ordenado e invertido; IBOV em QAWIN;
- marcar todos e duas séries;
- bateria de 2 séries × 2 robôs com os números de `mt5x robots backtest` e a coluna Robô Lucrativo relida;
- bateria de 33 testes cancelada (33 cancelados) e listada em Atividade;
- exportação CSV da série (1501 linhas); Dossiê com QAWDO M5 escolhido;
- nenhum erro no console.

#### 18.2.1ag Laboratório › Características: o store de `mt5x analytics features` (09/12/2026)

**Laboratório** ganha a seção **Características**, com os mesmos serviços e o mesmo `data` da CLI:
- catálogo canônico (`query_service.catalog`) e definições registradas, inclusive todas as versões
  (`features.list_features`), com o detalhe de cada uma (`get_feature`);
- dependentes de uma fonte alterada (`features.affected_by`, ex.: `bars_derived:M5`);
- consultas no corte, sempre com fuso e sem recálculo:
  - valores (`feature_store.query_as_of`; a tela recebe os primeiros 2.000 e o total);
  - série paginada por cursor (`query_service.series`);
  - contexto de uma decisão (`indicator_context.context`);
  - exportação CSV (`DataExporter.export_indicator_values`);
- séries com fatos gravados (`sdk.stored_series_sources`) e fontes econômicas sem rede (`sdk.macro_source_capabilities`);
- **materializar** o registry (`indicator_materializer.materialize`) sobre barras derivadas fechadas:
  - em segundo plano, uma por vez, com a guarda de escrita de Recursos;
  - cancelável entre lotes (os lotes confirmados ficam para retomada);
  - listada em Atividade.

As barras derivadas por sessão continuam vindo de `mt5x resample --session-aware`, que usa o `symbol_info` do
terminal. Materializar custa memória e disco proporcionais à série: no QA, 540 barras × 52 características levaram
13 s, com pico de 210 MiB e 31,8 MiB a mais na base.

Matriz de paridade: 165/548 (+12: `analytics features` e `list|catalog|show|materialize|values|series|context|export|
affected|stored-sources|macro-sources`). Seguem pendentes em `analytics features`:
- `compute` (famílias de sessão);
- relações (`relation*`), snapshots (`snapshot-*`) e menções (`mention*`);
- `define-composite`, `materialize-composite` e `compose`;
- `macro-collect` (rede), `super-atr-*` e `recover-jobs`.

QA pelo `run.sh --plus` na árvore de `e9b2207`, publicada sem diferença como `plus-e9b22076bd29` (base sintética privada
com M1 de cinco pregões e M5 derivado por sessão com `symbol_info` sintético, como nos testes do projeto; terminal
ausente; Brave headless):
- materializou QAWIN M5 (28.080 valores);
- catálogo com 104 definições e 52 registradas, e a definição em JSON;
- `bars_derived:M5` com 52 dependentes;
- valores, série paginada e contexto iguais à CLI na mesma base, e CSV com 325 linhas;
- a materialização de QAWDO M5 foi cancelada e aparece em Atividade;
- nenhum erro no console. O título da definição saía em maiúsculas pelo estilo de `h3` e distorcia o identificador; foi
  corrigido antes do commit.

#### 18.2.1ah Robôs: bateria de segurança, contrato, arquivos e Dossiê do robô (09/12/2026)

No detalhe do robô, em leitura ou com gravação local como a CLI:
- **Bateria de segurança:** `mt5x robots battery <robô> [--preset] [--symbol]` sem `--deep` (`battery.run_battery`).
  - Itens estáticos (código, risco, stop) e estatísticos sobre o backtest gravado escolhido, com "o que fazer".
  - Gravada em `_robot_checks` e mostrada no histórico de baterias do robô.
  - A bateria completa (`--deep`) repete o Strategy Tester e segue no MT5 Extração.
- **Contrato do SDK:** `mt5x robots validate` para robôs MQL5, com os problemas encontrados.
- **Arquivos do robô:** os arquivos que o catálogo conhece (fonte, includes, presets), com tamanho e data. Equivale ao
  "Abrir a pasta do robô" do Tk, mas lista em vez de abrir o gerenciador de arquivos.
- **Dossiê do robô:** abre o Dossiê já no modo robô (`#/dossie?robot=`), o "Dashboard" do Tk.
- O "Comparar lote desta revisão", que já existia, ganhou E2E com um plano de TFs gravado.

Nada aqui inicia, pausa ou para robôs; `start`, `stop`, `monitor` e os controles de sessão do Tk seguem fora do Plus sem
negociação (F8). Matriz de paridade: 169/548 (+4: `panel:battery`, Comparar lote, Abrir a pasta e Dashboard).
`cli:robots` segue pendente como comando inteiro, com nota do que já está no Plus.

QA pelo `run.sh --plus` na árvore de `b91c4a4`, publicada sem diferença como `plus-b91c4a4f0888`. Ambiente: base
sintética privada, um plano de TFs de `python:donchian` gravado pelos mesmos serviços de
`mt5x robots backtest-plan-run`, a biblioteca MQL5 de teste do repositório em `[ROBOTS] library_dirs`, terminal
ausente e Brave headless.
- **Comparação do plano:** "completed 2 · excluded 19", com o motivo de não ser comparável, e o HTML baixado.
- **Bateria do Donchian:** reprovada (estatística), com os itens e o histórico.
- **DemoGuard:**
  - contrato com 1 problema;
  - 5 arquivos listados;
  - bateria igual à da CLI na mesma base.
- **Dossiê:** abriu no modo robô.
- **Console:** nenhum erro.
- **Correção antes do commit:** o teste rápido da release mostrou a pasta "." para robô Python (o caminho é um módulo).

#### 18.2.1ai Configurações › Recursos: limites, automação, pastas e espaço ordenável (09/12/2026)

**Recursos** ganha o que faltava das guias Espaço, Automação, Arquivo e Cópias do Tk:
- **Salvar limites:** parar extrações por disco livre ou pelo tamanho da base, e retenção por ativo (`ATIVO:dias`).
- **Automação (opt-in):**
  - liga e desliga o ciclo, com as ações e as regras travadas enquanto o opt-in está desligado;
  - ações, regras de arquivamento, formato e os doze números;
  - **Salvar** e **Rodar um ciclo agora**.
- As duas gravações vão para `[RESOURCES]` do `config.ini` em uso:
  - por `config_builder.set_config_value`, trocando só a linha da chave, pelo caminho real, como o Tk;
  - um `config.ini` por link continua link (a release de prévia usa link para o arquivo do projeto).
- **Fonte única:** as opções e a validação saíram do módulo Tk para `resources.policy` (`AUTO_FLAGS`, `AUTO_NUMBERS`,
  `limits_values`, `automation_values`, `num_text`), usadas pelo Tk e pela API.
- **Rodar um ciclo agora:** é o `automation.run_cycle` de origem `ui`. Com a automação desligada só mede e avalia os
  alertas, como `mt5x resources auto`. Os avisos vão para os eventos da sessão em vez de pop-ups do sistema. O
  agendamento sem a interface segue no cron ou Agendador com `mt5x resources auto`.
- **Pastas e espaço:**
  - as pastas do arquivo e das cópias aparecem listadas (o Tk abria o gerenciador de arquivos);
  - a tabela de espaço ordena pelo cabeçalho.
- **Pendências do lote anterior:** "Apagar arquivos antigos" e "Mostrar protegidas" ganharam E2E. O QA rodou do snapshot
  de revisão, com `logs/` e `exports/` isolados, nunca nas pastas do usuário.

Matriz de paridade: 182/548 (+13: `resources files|auto`, Apagar arquivos antigos, Mostrar protegidas, Ligar automação,
Salvar, Rodar um ciclo agora, Salvar limites, ordenar o espaço, as duas pastas, Tema escuro e o menu Configurações).
Seguem pendentes:
- sessões e Google Drive;
- pacotes de migração e conferência de cópia e restauração (ausentes desta composição);
- arranjo da janela do MT5 e PARAR TUDO (F6/F8);
- atalhos do sistema.

QA pelo `run.sh --plus` na árvore de `a81b093`, publicada sem diferença como `plus-a81b0938a91e`. Ambiente: base
sintética privada com séries de outubro e QAWDO favorito, retenção de 30 dias e dois arquivos sintéticos de 60 dias em
`logs/` e `exports/` do snapshot, terminal ausente, Brave headless.
- **Espaço:** tabela ordenada e invertida.
- **Limites:** 150% recusado; 5 / 0,5 / `QAWIN:30` gravados.
- **Automação:** travada sem opt-in; intervalo 15 gravado; ciclo sem ações.
- **Mostrar protegidas:** QAWDO aparece protegida por favorito.
- **Pastas:** listadas.
- **Apagar arquivos antigos:** os 2 arquivos sintéticos apagados com confirmação; os logs atuais ficaram.
- **Tema:** escuro e claro aplicados.
- **Console:** nenhum erro.

Testes:
- API, guardas, matriz e `resources` (87), os testes do Plus ligados ao lote (7) e o da tela de Recursos do Tk passaram.
- Os métodos "Salvar" do Tk foram exercitados sem janela, com a validação compartilhada.
- A suíte inteira do Plus não foi repetida neste lote: a memória disponível do host estava no limite da reserva de 4 GiB
  (apps do usuário). Fica com o CI.

#### 18.2.1aj Laboratório › Consultas da base e matrizes do estudo salvo (10/12/2026)

**Laboratório** ganha a seção **Consultas da base**, com as consultas de `mt5x laboratory` pelos mesmos serviços e o
mesmo `data` da CLI:
- **Catálogo:** indicadores, estratégias e limites (`laboratory.service.catalog`).
- **Inventário:** paginado por cursor, com busca, família, estado, ativo e TF (`laboratory.inventory.search`).
- **Fontes:** as tabelas de barras que a captura aceita (`service.sources`).
- **Derivadas de dia exato** (`laboratory.derived`): índice, resumo e comparação sincronizada na grade do tempo mais
  curto. Não cria candles nem congela snapshot.
- **Execuções gravadas:** páginas de 50, só metadados (`robots.store.run_index`). Comparação de 2 a 8 execuções pelo
  mesmo ativo ou pelo mesmo preset, com o HTML de `--html` (`sdk.compare_laboratory_runs`/`export_laboratory_runs`).
- **Preset × ativos:** prova só com a composição gravada, sem o ativo no hash (`laboratory.preset_assets.compare`).

No **Analisar**, o estudo aberto ganha a **matriz de relação** (`laboratory matrix --lag`, defasagens 0, 1, 3 e 6) e a
**matriz-alvo** (`laboratory target --horizon`, 1, 3 e 6), calculadas sobre o relatório congelado do estudo salvo.

Matriz de paridade: 191/548 (+9: `laboratory catalog|inventory|sources|derived|runs|compare-runs|preset-assets|matrix|
target`).

QA pelo `run.sh --plus` na árvore de `d0d69d7`, publicada sem diferença como `plus-d0d69d737b52`. Ambiente: base
sintética privada com M7/M9 de dia exato, dois backtests do donchian e um estudo salvo pelos serviços do Plus, terminal
ausente, Brave headless.
- **Catálogo:** lido.
- **Inventário:** página 2 e filtro momentum.
- **Fontes:** 3 tabelas de barras.
- **Derivadas:** índice M7/M9, resumo e comparação sincronizada (427 fechamentos, cerca de 3,5 s).
- **Execuções:** as duas comparadas, com os motivos de não serem comparáveis, e o HTML baixado.
- **Preset × ativos:** sem composição gravada.
- **Matrizes do estudo:** relação com defasagem 1 (9 pares) e alvo com horizonte 3.
- **Console:** nenhum erro.

A suíte inteira do Plus, com guardas, `test_resources.py` e a tela de Recursos do Tk, passou: 144 testes. Isso cobre
também o lote anterior, que tinha ficado com o CI.

#### 18.2.1ak Laboratório › Relações salvas (11/12/2026)

**Laboratório** ganha a seção **Relações e aderência › Relações salvas**. Ela lista e abre recibos já gravados.
A lista é `sdk.query_saved_relations` (`analytics features relation-list`, o `data.query` da CLI). O detalhe é
`sdk.load_feature_relation` (`relation-result`, o `data.relation`). A tela mostra proveniência, estado, suporte
temporal, cobertura e o motivo quando o coeficiente não existe. Filtros de ativo e timeframe são exatos. A página tem
25 recibos, como no Tk. Selecionar uma linha e voltar à tela reabre o mesmo recibo.

A consulta não recalcula o par, não abre backtest, não grava fato e não exporta. Criar par, janelas e transferência
continuam no Laboratório do Tk.

Matriz de paridade: 193/548 (+2: `analytics features relation-list|relation-result`).

QA pelo `run.sh --plus` no snapshot de `3d20e1a` com o código `0bb2d73`. Ambiente: base sintética privada com três
relações QA/M1 e os backtests do caso positivo de Preset × ativos, terminal ausente, Brave headless sem GPU.
- **Lista:** 3 recibos, página única.
- **Seleção:** qa.positive, coeficiente +1,0000, 160 pares e 20 sessões.
- **Ausência:** ativo OTHER explica que não há relação no recorte.
- **Identidade:** identificador curto recusado; identificador desconhecido de 64 hex recusado no detalhe.
- **Reabertura:** sair para Dados e voltar trouxe o mesmo recibo; o filtro pelo identificador isolou uma linha.
- **Preset × ativos:** revisão `a075b97d47f1` com EURUSD e GBPUSD M5 no gráfico; a execução mais nova, em
  `09c6ed2200a9`, não autorizou a comparação; Donchian sem composição ficou fora do gráfico.
- **Console:** nenhum erro.

Testes focados no snapshot: relações salvas, consultas já existentes de relações, preset × ativos, guarda de ordens e
matriz de paridade (24 passaram). A suíte inteira fica com o CI.

#### 18.2.1al Laboratório › Séries congeladas no corte (11/12/2026)

**Características** consulta `analytics features stored-observations` por snapshot gravado, corte com fuso e período
da SMA. A rota `GET /api/features/stored-observations` devolve o mesmo `observations` da CLI por
`sdk.query_stored_observations`. A tela usa os valores de apresentação do serviço, exibe um canal por vez e limita
cada página a 100 janelas. Identidade, versão, unidade, qualidade, revisão e disponibilidades da observação e da SMA
acompanham os valores. O eixo é a janela de publicação vista retrospectivamente no corte.

Em **Relações salvas**, cada resposta de detalhe pertence ao recorte apresentado quando a linha foi aberta. Durante
a troca, os controles da lista anterior ficam indisponíveis. Um erro de transporte mantém visível o aviso do recorte
novo após a chegada de um detalhe antigo. O último recibo válido continua disponível ao voltar à tela.

Evidência do [PR #476](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/476) em `89db821`: 26 testes focados e QA pelo launcher no Brave visível com SQLite sintético separado. Foram observadas páginas de 100/100/5 janelas, categoria, zero, lacuna e indisponibilidade, reabertura e entradas inválidas. A invalidação está coberta no teste da API. O QA de relações simulou atraso e erro HTTP e forçou uma segunda página com limite menor. EURUSD e GBPUSD M5 apareceram em curvas distintas na revisão `a075b97d47f1`.

Paridade: 194/548 (+1). A inspeção de Super ATR aguarda a composição HADOUKEN fixada. A reconciliação de jobs continua
em lote de escrita porque altera o journal.

#### 18.2.1am Laboratório › Capacidades do Super ATR (11/12/2026)

**Características → Capacidades do Super ATR** usa `GET /api/features/super-atr-capabilities`. O servidor identifica a
biblioteca HADOUKEN pela origem Git fixada no manifesto do App, a partir de `[ROBOTS] library_dirs`. A inspeção lê o
header e o adaptador pelos objetos locais do commit, com busca de rede e substituições de objetos desativadas.
O manifesto da composição acompanha a prévia. A CLI oferece `analytics features super-atr-capabilities --framework
<raiz> --pinned-revision` para o mesmo DTO. O fluxo padrão da CLI e a materialização conservam a validação do checkout.

A tela mostra a revisão, SHA-256, quatro saídas, limite do produtor, versão do compilador disponível e qualificação
nativa. A consulta é passiva e mantém a compilação e a materialização como etapas próprias.

Evidência do [PR #477](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/477) em `3a8f163`: QA no Brave visível pelo launcher, com SQLite sintético separado.
Pin `d4d389ee`, dois hashes, GCC 16.2.1 e quatro saídas. O checkout compartilhado do HADOUKEN permaneceu em `1146fdc6`.
Passaram 15 testes focados. A prova é de leitura de capacidades. Paridade: 195/548 (+1).

#### 18.2.1an Dados › Atualização incremental e estudo de EURUSD M1 (11/12/2026)

Primeiro percurso real de MP-DAT-02. **Dados → Atualizar EURUSD M1** exige uma série existente, símbolo nativo e
servidor correspondente à origem declarada da base. A extração usa `HistoricalExtractor.update_symbols` para
retomar blocos, gravar com sobreposição idempotente e registrar qualidade e origem. O limite é a última barra
fechada retornada pelo MT5. O trabalho fica em **Atividade**. O gráfico respeita as três origens: **Base**
lê as últimas barras da série SQL, **Terminal** exige resposta do MT5 e **Automática** tenta o terminal e a base.

QA no Brave visível em Linux/Wine com MetaQuotes-Demo e cópia privada da base real: 14.283 barras novas,
114.283 timestamps distintos e último candle igual no gráfico e no SQLite. O Analisar recusou a configuração
original sem fuso. Com UTC+2 observado em ticks recentes contra o relógio UTC sincronizado, declaramos o
offset só no perfil de QA e exercitamos as 500 barras de 11/12/2026. RSI(14) e ATR/close(14) foram salvos,
reabertos depois da recarga e reproduzidos pelo serviço canônico com o mesmo identificador de análise.

O piloto mantém MP-DAT-02 em aberto para primeira carga, demais séries, cobertura de outros períodos, fontes
externas, ticks e book. Antes de habilitar estudos em um histórico longo, é preciso validar as regras de fuso
do servidor durante toda a janela e tratar histórico com transições de horário no fluxo canônico de snapshots.

#### 18.2.1ao Laboratório › Relógio sazonal no EURUSD M1 da MetaQuotes-Demo (11/12/2026)

O Analisar usa `Europe/Athens` para a série EURUSD M1 com origem declarada `mt5 / MetaQuotes-Demo` e base
legada gravada em horário de servidor, quando o offset está vazio. O perfil se baseia nos recibos e horários
de mercado do [percurso real do Laboratório](../continuidade.md#laboratório-percurso-real-relógio-do-servidor-e-matriz-real--2026-10-27-pr-212).
No outono de 2026 a troca europeia ocorreu em 25 de outubro às 01:00 UTC.
[Calendário da Comissão Europeia](https://eur-lex.europa.eu/legal-content/EN/TXT/?uri=OJ%3AJOC_2021_149_R_0001).

O manifesto de snapshot v6 mantém a abertura no relógio do servidor e congela a abertura correspondente em
UTC para cada barra. O cálculo adiciona um minuto em UTC para obter o fechamento nominal. A verificação de
reprodução usa os horários do snapshot gravado. Os indicadores e as estratégias que leem o horário local
continuam recebendo a coluna de tempo da corretora. O banco e o INI habituais permanecem no mesmo formato.

Janelas com horários locais inexistentes ou repetidos são recusadas com diagnóstico. No retorno do horário de
verão, a chave de tempo antiga já pode ter perdido uma das ocorrências. Recuperar esse intervalo exige uma
fonte que preserve os instantes UTC. A conversão automática deste perfil exige o servidor, ativo, timeframe e
base de tempo comprovados. Os demais consumidores de dados mantêm seus contratos.

#### 18.2.1ap Dados e Laboratório › Extração e estudo por ativo e timeframe (11/12/2026)

**Extração por período (13/12/2026).** Dados aceita datas de
início e fim inclusivas no relógio do servidor. A extração usa os
blocos, origem e cancelamento do extrator canônico, com corte na
última barra fechada de cada ativo. O lote aceita vários ativos do
mesmo timeframe e apresenta o resultado de cada série. A fila cancela
o lote e encerra o bloco em curso antes de sair. As demais modalidades
legadas permanecem na matriz.


Em **Dados → Histórico de barras do MT5**, selecione o símbolo nativo e o timeframe. O Plus usa o
extrator canônico para carregar uma série nova ou retomar a série existente. Cada trabalho fixa o
servidor e a última barra fechada. As séries montadas pelo resample offline mantêm sua fonte de origem.

Em **Laboratório → Analisar**, o perfil sazonal Europe/Athens vale para a origem
`mt5 / MetaQuotes-Demo` em armazenamento legado no relógio da corretora. O snapshot registra as
aberturas UTC nos timeframes nativos de duração fixa de M1 até H1. A duração em UTC conserva o
fechamento nominal durante as mudanças de uma hora. Em H4/D1, o perfil sazonal legado informa
que faltam calendário de sessão, fechamento em UTC e primeiro recebimento da barra finalizada.
As leituras de EURUSD e GBPUSD de março e outubro confirmam as aberturas no relógio civil do
servidor. O [registro BD05](../dados/BD05_TEMPO.md) descreve o que falta para usar H4/D1 no
alinhamento causal. Históricos e gráficos continuam disponíveis nas origens que já os fornecem.

Em cópia privada de SQLite e Brave visível, o MT5 real acrescentou 12 barras a GBPUSD M5 e 11 a
EURUSD M15. A primeira carga de GBPUSD H1 gravou 241 barras. O último OHLCV de cada série coincidiu
com a consulta ao terminal. Os três estudos reabriram e reproduziram o resultado pelo serviço
canônico. Dois recortes reais, GBPUSD M5 e EURUSD M15, atravessaram a troca de 25/10/2026 e
confirmaram conversão de UTC+3 para UTC+2 e sua reprodução a partir dos snapshots.

#### 18.2.1aq Dados › Lacunas e duplicidades na extração (12/12/2026)

**Dados → Qualidade** e `mt5x quality --details` mostram os horários repetidos que o extrator recebeu e
registrou em `duplicate_bar_times`, mesmo quando a série persistida tem timestamps únicos. A ocorrência
na origem sinaliza o bloco, inclusive quando é o único problema detectado. Relatórios antigos continuam
legíveis com os campos que gravaram.

O diagnóstico de lacunas usa a janela de sessão configurada para a coleta, dentro de cada bloco.
Completude da série, limites entre blocos e calendário efetivo da corretora seguem com aceite próprio.
A prova dirigida iniciou a extração canônica com um terminal simulado e conferiu o diário, o resumo,
os exemplos e a igualdade da API com a CLI, com e sem lacuna intradiária, em SQLite isolado.

#### 18.2.1ar Robôs · Continuidade da leitura Super ATR M1

O monitor comum do Plus e do Extração publica sinais a partir de barras
fechadas. Exige que a resposta de histórico alcance a barra aberta
vista na consulta curta e contenha pelo menos uma barra fechada. Lotes
parciais ou atrasados mantêm a indicação de espera até uma nova consulta.

A origem «ao vivo» exige observar a transição para o próximo minuto com
a mesma conta e uma leitura contínua. Os sinais recompostos após uma
lacuna ou reconexão são apresentados como histórico do terminal. A
regressão do serviço cobre entrada e saída nos dois sentidos, troca de
conta durante a leitura e retomada. A rota HTTP foi testada com terminal
simulado para resposta parcial, lote atrasado e recuperação. O aceite
com cruzamentos em avanço de cotações segue no [handoff][super-atr-handoff].

[super-atr-handoff]: ../../CONTINUAR_AQUI.md#mt5-plus--fila-de-retomada

#### 18.2.1as Atividade · Retomada após lacuna

Na F1, a reabertura do WebSocket retoma a Atividade pela última
sequência recebida. Uma nova assinatura do mesmo tópico na mesma
conexão mantém o cursor. Se o cursor estiver fora do histórico da
sessão, o servidor entrega o trecho disponível com indicação de
lacuna e retoma a partir da sequência atual. A Visão geral e a
Atividade exibem a lacuna e os eventos que ainda podem ser lidos.
Mensagens duplicadas ou anteriores são descartadas pelo cliente.

Os testes de contrato exercitaram retenção, cursor adiantado em
sessão vazia, nova assinatura duplicada e valores inválidos. Pelo
launcher com SQLite isolado, o navegador exibiu os dois eventos
retidos depois de uma rajada de quatro, junto ao aviso de lacuna.
O teste foi sintético. A janela de retomada continua limitada aos
eventos mantidos pela API. Recuperação integral entre processos e
publicação dos tópicos de mercado continuam pendentes na F1/F5.

#### 18.2.1at Operar e Analisar · CCI versionado

O Plus incorpora o contrato de IND-CCI-01 do App #314 em
MP-CHT-06. O registro canônico calcula o CCI de 20 barras com preço
típico e desvio absoluto médio da mesma janela, versão 2.0.
Operar e Analisar apresentam a série em pontos CCI, com escala
própria e referências −100, 0 e +100. As referências são visuais.

A validação cobre o primeiro valor elegível, janela plana, lacunas,
deslocamento de preços, extremos, respeito ao corte e reprodução do
estudo salvo. O materializador registra a revisão 2.0 de forma
aditiva e distingue dados ausentes do zero. No Brave visível pelo
launcher, Operar desenhou o painel CCI. Em Analisar, a base SQLite
sintética QACCI M5 teve 301 de 320 valores disponíveis e 19 em
aquecimento. A revisão 1 foi reaberta íntegra, com CCI 2.0.
A validação nativa com iCCI e o aceite em Windows físico continuam
pendentes.

#### 18.2.1au F0/F2 · Identidade da prévia no atalho

A API do Plus publica o commit instalado do manifesto no campo
`app_sha` da rota de saúde autenticada. O rodapé exibe essa versão.
O launcher usa arquivos de sessão privados por instalação e
configuração. A mudança de destino do atalho inicia outra API e
preserva a sessão anterior até seu encerramento normal. O ensaio
com duas árvores de instalação e SQLite isolado confirmou
portas distintas, reabertura da nova sessão pela mesma configuração
e o commit visível no rodapé.

#### 18.2.1av F1 · Estado inicial e reconexão do terminal

Cada assinatura de estado conflável começa com um snapshot e
numera as publicações seguintes naquela conexão. Uma reconexão
restaura um snapshot fresco antes de novas publicações. O cliente
descarta mensagens duplicadas, antigas ou da conexão anterior.
A Visão geral sinaliza a espera por dados atuais nos quadros de
conta, posições e ordens durante a reconexão. Instâncias desconhecidas
recebem indisponibilidade sem consultar a conta principal.

Os orçamentos de latência e os ensaios com mais de uma instância
seguem abertos. O caminho de sequência de mercado tem qualificação
própria na F5.

#### 18.2.1aw Dados · Cancelamento e retomada de uma série

Dados oferece cancelamento da extração de barras pelo mesmo
registro de trabalhos da Atividade. O pedido se aplica ao trabalho
identificado pela API. O extrator preserva as gravações confirmadas
e pode concluir o bloco em curso. A interface acompanha o estado
final e reabilita a atualização da série.

No launcher com Brave visível, terminal simulado e SQLite isolado,
EURUSD M1 começou com 15 barras. O bloco em curso terminou após o
cancelamento e gravou quatro barras. A retomada encontrou as mesmas
19 barras e acrescentou zero. A regressão também verificou o pedido
duplicado. A extração por seleção múltipla e por intervalo livre
continua pendente na matriz.

#### 18.2.2 ADR MP-ADR-01: frontend sem toolchain Node nesta fase

- **Contexto.** A seção 15.1 recomenda TypeScript + React + Vite. O host não tem Node; a toolchain passa de
  70 MB e, pela regra da coleção, o download é manual pelo proprietário. A casca desktop (S1) ainda não foi
  decidida.
- **Decisão.** Até o proprietário baixar a toolchain, o frontend é feito de módulos ES estáticos (sem build)
  servidos pela própria API em `mt5_extracao/api/web/`. Bibliotecas de terceiros ficam vendorizadas em
  `web/vendor/` com manifesto (`VENDOR.json`: origem, versão, licença, integridade do pacote e SHA-256 de cada
  arquivo). Hoje: TradingView Lightweight Charts 5.3.0 (Apache-2.0, 627 KB de pacote, 199 KB usados), com NOTICE
  e o logotipo de atribuição no gráfico. CSP `script-src 'self'`: nada carregado da rede em execução.
- **Consequências.** Sem tipos gerados do OpenAPI (13.8) nem testes de componente (Vitest) até a migração; os
  contratos ficam cobertos pelos testes Python da API. A migração para `frontend/` (Vite) reaproveita a API e as
  telas como referência; a pasta `web/` sai quando a nova build cobrir as mesmas telas.
- **Reverter quando.** Toolchain Node baixada e registrada pelo proprietário, ou decisão do spike S1.

## 19. Estratégia de verificação

| Nível | O que cobre | Ferramenta |
|---|---|---|
| Unidade Python | Serviços novos, envelope, jornal, distribuição de pernas, retenção | pytest, `FakeMT5` |
| Contrato | Esquemas da API, tipos gerados sem divergência, versões do envelope | pytest + verificação no CI |
| Unidade frontend | Componentes, formatação, estado | Vitest, Testing Library |
| E2E sem MT5 | Fluxos completos com API + FakeMT5 + executor simulado | Playwright |
| Manifesto | Correspondência de chaves, esquemas iguais entre registros, estágios com evidência, formulário por método (seção 7.7) | pytest + teste de componente |
| Compiladores de plano | O mesmo plano na re-simulação e na boleta; paridade com a composição nativa | pytest com fixtures por método |
| Implantações de robôs | Anfitrião, estados, sinal de vida, comandos, políticas de parada, reinício, orçamento | Tester, sessão DEMO própria e medição de consumo com 1, 5 e 10 robôs |
| Executor MQL5 | Intenções, planos, pernas, envelope, BE, trailing, posse virtual em netting, corridas, reinício, paridade dos manipuladores | Strategy Tester (visual e não visual), Expert de sonda como os `Ultra*Probe` existentes |
| DEMO | Ordens reais em conta demo, injeção de falha (matar API, terminal, desconectar rede) | Sessão de teste própria, nunca conta real |
| Desempenho | NFR-P1..P9 | Scripts de medição registrados em `scripts/`, com host e carga |
| Acessibilidade | Contraste, teclado, leitor de tela | axe, revisão manual |
| Plataforma | Linux (Wine) e Windows real | Checklist de `docs/validacao_instaladores.md` |
| Fatos da conta e métricas | Reingestão idempotente, projeção até o fill, `METRIC_VERSION`, conferência com o MT5 (18.1.4, 18.1.7) | pytest com fixtures de deals reais anonimizados e FakeMT5 |
| Benchmark de tarefas | Tarefas inteiras nas mesmas condições contra a referência competitiva (18.1.9) | Roteiro registrado com host, monitor, instrumento e horário |

Regras do projeto valem: teste para todo comportamento novo; nenhum teste exige o MT5 real;
nenhum gate é afrouxado; níveis de evidência (mock, Tester, DEMO, Windows) registrados
separadamente; suítes pesadas em sequência, respeitando os recursos do host.

---

## 20. Riscos

| Risco | Impacto | Mitigação |
|---|---|---|
| Netting/exchange sem qualificação na Safety | Boleta inutilizável em B3 | Dependência explícita de E14-SCOPE/EXEC antes da F7; DEMO hedging primeiro |
| Latência da ponte RPyC no Wine | NFR-P1 não atingido | Spike S5; conflação; leitura em lote; se necessário, eventos de tick pelo executor |
| WebKitGTK lento no Linux | Gráfico travando | Spike S1 com alternativa Electron |
| Serviço MQL5 sem permissão de operar | Executor precisa de gráfico | Spike S4; alternativa: Expert num gráfico dedicado (prática atual do `live.py`) |
| Escopo grande competindo com P0 | Atraso das correções | D1; fases F0–F2 são leitura e não tocam cálculos |
| Downloads grandes de toolchain | Bloqueio de ambiente | Plano de download manual na F0 |
| Duas UIs divergindo | Comportamentos diferentes | Serviços únicos; testes por serviço; matriz de paridade |
| Crescimento da base com 1 s | Disco e lentidão | Retenção 10.1, rollups, índices |
| Corrida de arraste × fill | Ordem modificada após execução | Intenção `modify` com versão da ordem; executor recusa versão vencida |
| Três registros de métodos com chaves divergentes | Telas com mapeamentos à mão; métodos fantasmas | Manifesto federado e tabela de correspondência testada (MP-EXT-01/02) |
| Safety bloqueia aumento de posição perdedora | Gradientes contra o movimento não executam | Política de grade com teto do conjunto (F19-PESQ-11, T12.4/T12.5) antes do estágio DEMO |
| Método reativo sem paridade nativa | Boleta faz algo diferente do Laboratório | Estágio preso em Pesquisa até o teste de paridade existir (seção 7.4) |
| Esquema do manifesto insuficiente para um método | Tela especial ad hoc | Exceção registrada por chave, com teste (MP-EXT-08) |
| Anfitrião de robôs não funciona como esperado no Wine | Robôs ao vivo exigem terminal por robô ou reinício | Spike S6 antes da F8; sessão portátil com limite menor como alternativa |
| Robô silencioso exibido como ativo | Operação sem acompanhamento | Estado DESCONHECIDO por sinal de vida; alerta e ações de pausa/parada |
| Robôs e manual somam risco sem controle | Perda além do orçamento da conta | `HDK_PortfolioRiskGuard` integrado antes da F8 (MP-ROB-12) |
| Dois protocolos de comando em paralelo | Divergência de comportamento | Envelope único; `session_control` migrado com critério de remoção (MP-ROB-05) |
| Fuso/sessão errados no calendário | Resultado diário errado | Dossiê do instrumento; testes com sessões que cruzam meia-noite |
| Uso acidental em conta real | Perda financeira | INV-5, cor/rótulo REAL, confirmações, T8.8 |
| Eventos de trade fora de ordem em netting | Ordem residual reabre ou inverte a posição | Reconciliação por estado; posse ambígua bloqueia; ordem simples qualificada antes de OCO (18.1.5) |
| Terminal cai entre envio e gravação do desfecho | Reenvio duplica a ordem | INCERTA persistente; recuperação por ordens, deals e posições (18.1.5) |
| Duas admissões concorrentes de risco | Orçamento da conta ultrapassado | Reserva atômica antes da admissão; um escritor por conta (D19) |
| Fórmulas de métricas divergentes entre código e tela | Números diferentes para a mesma amostra | `METRIC_VERSION` e nomes distintos (18.1.7, D16) |
| Mesa aquém dos concorrentes em fluxo de mercado | Paridade não alcançada | Requisitos MP-FLX com capacidade do feed declarada; catálogo competitivo por edição (18.1.6, 18.1.9) |
| Funções do MT5X perdidas na troca de UI | Regressão de capacidades | Matriz de paridade verificável no CI desde a F0 (18.1.2) |

---

## 21. Decisões pendentes do proprietário

| ID | Decisão | Recomendação |
|---|---|---|
| D1 | Posição do MT5 Plus em relação à fila P0 | F0–F3 podem seguir em paralelo por serem leitura e infraestrutura; F4 em diante espera E14-CALC/METRIC; o gate E14-SCOPE/EXEC vale por capacidade e já se aplica ao primeiro envio em netting/exchange (18.1.10) |
| D2 | Manter "o Python nunca envia ordens" | Manter; executor MQL5 sobre Safety |
| D3 | Conta real pela boleta | Só após T8.8, com período DEMO mínimo definido pelo proprietário |
| D4 | Casca desktop | Decidir pelo spike S1; frontend independente da casca |
| D5 | Renomear pacote, comando e repositório | Não renomear agora; "MT5 Plus" como nome do produto |
| D6 | Acesso fora do computador (celular, rede local) | Não; somente loopback |
| D7 | Coletor iniciando com o sistema | Opcional, desligado por padrão, ligado pela tela |
| D8 | Licenciamento | Fora do escopo |
| D9 | Quando desativar o Tkinter | Após matriz verde, Windows real e período de uso definido |
| D10 | Período padrão do gráfico e do coletor | 1.000 candles; amostra de 1 s com retenção da seção 10.1 |
| D11 | Gradientes contra o movimento na boleta manual | Só com a política de grade qualificada e envelope do conjunto; martingale e recuperações de estudo nunca na boleta |
| D12 | Chave canônica quando os registros divergem | Usar a chave do perfil do Expert (`operational_methods`) como canônica e as demais como aliases, sem renomear as existentes |
| D13 | Hospedagem padrão dos robôs ao vivo | Anfitrião na instância, se o spike S6 aprovar; sessão portátil como alternativa; reinício com `.ini` só com confirmação |
| D14 | Política padrão ao parar um robô | Manter gestão até zerar; zerar ou deixar a posição exigem escolha explícita |
| D15 | Limite inicial de implantações por instância | 10, revisto pela medição da F8 |
| D16 | Definição da taxa de acerto e do zero | Manter `win_rate` (sobre o total) e acrescentar `win_rate_decided`, com nomes distintos e `METRIC_VERSION`; o limiar de 1 tick só como classificação nova |
| D17 | Escopo de mesa e de ecossistema | DOM negociável, Times & Trades, Volume at Price, delta e CVD com a capacidade do feed declarada; footprint e agentes só com feed que forneça; editores, extensões, controle remoto e móvel fora |
| D18 | Simulador de ordens no replay de mesa | Simulador próprio isolado, com fidelidade declarada, depois da F7; até lá, replay só visual |
| D19 | Dois terminais na mesma conta | Um terminal escritor por conta; os demais só leitura até existir reserva de risco compartilhada e qualificada |

---

## 22. Glossário

| Termo | Significado |
|---|---|
| Instância | Um terminal MT5 instalado (uma corretora/conta) cadastrado no MT5 Plus |
| Carteira | Agrupamento operacional de ordens manuais com magic próprio, cor e capital opcional |
| Intenção | Pedido de ação gravado pelo MT5 Plus e executado pelo executor MQL5 |
| Executor | Programa MQL5 que lê intenções, aplica a Safety e executa planos de posição por primitivas |
| Plano de posição | Conjunto de pernas de entrada e saída, proteções, regras e envelope de risco de um método; a OCO e os gradientes são planos |
| Perna | Uma entrada ou saída de um plano, com preço, volume, gatilho e regras próprias |
| Envelope de risco | Pior caso do plano inteiro (perda, margem, volume, níveis), validado pela Safety antes de armar |
| Posse virtual | Registro de quanto volume de uma posição netting pertence a cada perna |
| Manifesto de capacidades | Catálogo único, projetado dos registros existentes, com parâmetros, estágio, capacidades e primitivas de cada método |
| Estágio de maturidade | Proposto, Pesquisa, Tester, DEMO ou Real; define onde o método aparece |
| Primitiva | Operação elementar do executor (enviar, pendente, modificar…) ou do gráfico (nível, zona, grade…) |
| Método estático / reativo | Plano conhecido inteiro no armamento / plano que muda com o mercado depois da entrada |
| Implantação | Um robô em execução numa instância, com revisão do preset, magic e estado próprios |
| Anfitrião | Modo em que o executor anexa e remove Experts em gráficos do terminal da instância, sem reiniciá-lo |
| Sinal de vida | Batimento periódico do Expert; sem ele, a implantação fica DESCONHECIDA |
| Política de parada | O que acontece com as posições quando um robô é parado |
| Coletor | Processo residente que lê as instâncias e grava patrimônio, deals e eventos |
| MFE / MAE | Maior excursão favorável / adversa durante a operação |
| Procura / validação / reserva | Fases da regra de integridade para escolher e confirmar estratégias |
| Paridade | Mesma capacidade alcançável na interface nova, com teste |
| Fato nativo da conta | Deal, ordem ou fluxo de caixa como o MT5 registrou, com chave e proveniência próprias; operações são projeções |
| Classe de tópico | Estado conflável, sequência de mercado ou trilha durável; define se o streaming pode descartar deltas |
| Reserva de risco | Parcela do orçamento travada antes de admitir uma ordem ou robô, liberada ao cancelar |
| Proteção confirmada no servidor | SL/TP ou pendente que existe na corretora, ao contrário de regra que depende do terminal em execução |
