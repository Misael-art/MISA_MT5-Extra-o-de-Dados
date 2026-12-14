# Do gráfico ao Expert — metodologia de pesquisa de estratégias

**Quando usar.** Sempre que o pedido envolver descobrir ou aprimorar indicadores,
métricas, padrões, estratégias, filtros, entradas, saídas ou Experts, comece por
este roteiro. Ele vale para o MT5 Plus, o MT5 Extração e o trabalho com o MT5.
Retome a evidência já produzida, proponha também uma abordagem complementar e
explique o que cada uma permite testar. Se o problema pedir outro método,
justifique a escolha e preserve os mesmos cuidados de validação.

**A pergunta que deu origem ao método** foi se o mesmo indicador, calculado em
um tempo menor e desenhado sobre o preço do tempo maior, revela uma mudança
cedo o bastante para melhorar uma decisão. Trate separadamente três perguntas.

1. O aviso chega antes de qual evento, por quantos minutos e com que frequência?
2. Quando o aviso aparece, o que muda no preço ou em outro indicador em relação
   a oportunidades comparáveis sem aviso?
3. Depois dos custos, agir sobre essa informação reduz perdas, preserva ganhos
   ou melhora a relação entre retorno e risco? O que se perde em troca?

Um cruzamento pode ser mais cedo e pior. Um aviso sem valor de entrada pode
servir para evitar operações ou estudar uma saída. Registre cada uso como uma
hipótese própria. A metodologia orienta pesquisa sob demanda e preserva as
prioridades do [roadmap](../ROADMAP.md).

## 1. Comece pela observação no preço

Escolha uma janela de **procura** e mantenha as mesmas velas, o relógio, o zoom
e os limites de preço ao comparar versões. Registre ativo, fonte, intervalo,
fuso e transições de horário. Guarde a referência do recorte reproduzível.

| Vista | Pergunta que ela ajuda a responder |
|---|---|
| Preço sem marcações | Onde há tendência, lateralização, reversão e falso rompimento? |
| Indicador no tempo principal, depois no menor, depois ambos | Qual linha muda primeiro? Qual permanece estável? |
| Só os eventos sobre as mesmas velas | O primeiro instante conhecido coincide com a impressão visual? |
| Séries em painéis sincronizados | Há coincidência, atraso, desacordo ou informação repetida entre indicadores? |
| Regra candidata e referência, incluindo falhas | Quais perdas teriam sido evitadas e quais ganhos teriam sido abandonados? |

Sobreponha apenas grandezas compatíveis. O **nível do Super ATR** acompanha a
escala do preço. A amplitude ATR, o RSI e o ângulo em graus pedem escalas
próprias. Use cor, forma e legenda para distinguir direção, origem e estado.
Marque no horário exato do evento mesmo quando vários caem na mesma vela maior.

Na exploração original, variamos os períodos pares de 2 a 60, isolamos os
cruzamentos e ligamos concentrações de pontos. Para repetir essa exploração,
defina a tolerância em tempo e preço, o mínimo de períodos distintos e quando
o agrupamento se torna conhecido. Conte cada escolha feita ao olhar o gráfico.
Uma linha suavizada que depende do próximo ponto só serve à inspeção histórica.
Setas desenhadas à mão e pivôs confirmados depois servem como rótulos. Separe
o horário do extremo do instante em que foi possível reconhecê-lo.

Procure contraexemplos deliberadamente. Inclua janelas sem viradas claras,
vários regimes e sentidos, outros ativos elegíveis e períodos em que as linhas
se cruzam muitas vezes sem deslocamento útil. Todo recorte visto pertence ao
desenvolvimento da hipótese.

## 2. Escreva a regra que o gráfico sugere

### Exemplo de referência — Super ATR em dois tempos

O caso reproduzível é `super_atr_cross` (catálogo `python:super_atr_cross`).
No gráfico EURUSD M15, compare o nível do Super ATR M5 com o M15. Os dois usam
período 2, média simples e multiplicador 1×. A ideia de um terço foi traduzida
em pares explícitos. Para outros pares, abra uma variante de pesquisa.

| Tempo principal | H1 | M30 | M15 | M10 | M5 | M3 |
|---|---|---|---|---|---|---|
| Tempo menor | M20 | M10 | M5 | M3 | M2 | M1 |

1. Parta do mesmo histórico M1 nativo, ordenado, sem duplicações, com
   aquecimento suficiente. Reconstrua cada tempo separadamente na grade da
   fonte. M5/M2 e M10/M3 têm fechamentos que nem sempre coincidem.
2. A cada fechamento M1, use o último fechamento nominal devido em cada grade.
   Exija blocos completos. Se o bloco devido faltar, invalide a comparação.
   Usar o último M15 fechado enquanto o próximo se forma é intencional.
3. Calcule `D = nível_menor − nível_maior`. De negativo para positivo, sinalize
   **compra** e saída de eventual venda. De positivo para negativo, sinalize
   **venda** e saída de eventual compra. Igualdade conserva o último lado
   conhecido. O primeiro lado válido e não nulo no início ou após descontinuidade
   apenas inicializa a comparação. Persistência do lado não gera nova entrada.
4. Separe o instante do sinal da execução. A simulação usa a abertura M1
   seguinte, uma posição por vez, lote fixo e inversão no sinal contrário.
   Separe a avaliação residual por fim dos dados das saídas efetivas da regra.
   No monitor, a saída se refere à posição sinalizada pela estratégia.

**Exemplo sintético, em horário do servidor.** Os sinais abaixo dependem só do
lado relativo dos dois níveis. A última coluna descreve a regra de cruzamento.

| Fechamento observado | M5 usado | M15 usado | Sinal de D | Evento |
|---|---|---|---|---|
| 10:00 | 10:00 | 10:00 | − | Fixa a referência |
| 10:05 | 10:05 | 10:00 | + | Compra |
| 10:10 | 10:10 | 10:00 | 0 | Mantém o lado positivo |
| 10:15 | 10:15 | 10:15 | − | Saída da compra e venda |

Às 10:05 faltavam dez minutos para fechar o M15. Às 10:15 o lado já era
contrário. Houve tempo de aviso, mas a compra não se sustentou até o fechamento.
Um gráfico que retenha só o último valor por M15 esconderia o episódio.
Se o cruzamento acontecer apenas porque a linha maior mudou no fechamento,
registre esse caso à parte. Ele não demonstra antecipação pela linha menor.

**Como conferir.** Na composição que inclui o cruzamento, selecione EURUSD e
M15 em **Robôs → Super ATR · Cruzamento → Backtests** com M1 e especificação
do ativo disponíveis. Compare os eventos com os de **Sinais em tempo real**
no Plus e **Tempo real** no MT5 Extração, mantendo a mesma origem, o mesmo
início de cálculo e o mesmo corte. A barra em formação só indica que a anterior
fechou. O histórico carregado ao abrir a tela não comprova um novo sinal ao vivo.

No [ensaio de EURUSD de 12/10 a 27/11/2026](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/blob/57d07c05f9431798c21dbc07c5676812a1aea856/CONTINUAR_AQUI.md?plain=1#L44-L63),
M15/M5 e H1/M20 fecharam positivos, enquanto M30/M10 e M5/M2 fecharam
negativos. A simulação usou o spread da barra com comissão e slippage zerados.
Essa janela já foi examinada. Ela serve para reprodução e diagnóstico.
Ainda é preciso medir o efeito específico de antecipar o sinal.

### Segundo exemplo — angulação e relações entre séries

O piloto EURUSD M15 usa RSI(14), histograma MACD(12, 26, 9) e ATR/close(14).
Meça a inclinação da série pelos seus valores para que o zoom não altere o ângulo.
Na revisão de referência, para cada indicador `x`, a conta é a seguinte.

```text
s(t) = [x(t) − x(t−3)] / 3
escala(t) = mediana dos valores absolutos das 100 inclinações anteriores
ângulo(t) = arctan[s(t) / escala(t)] em graus
desvio(t) = ângulo(t) − média dos 100 ângulos anteriores
```

As referências terminam em `t−1`. Com escala nula, lacuna ou histórico
insuficiente, respeite o estado de indisponibilidade e o novo aquecimento.
O evento é a primeira entrada estritamente abaixo de P05 ou acima de P95 dos
100 ângulos anteriores, vindo de uma faixa conhecida e diferente. Registre
separadamente a cauda, o sinal do ângulo (aclive, declive ou plano) e o desvio.
Uma cauda superior pode até conter ângulos negativos.

No piloto, use **Operar** com origem **Base** e os painéis de angulação.
Em **Laboratório → Analisar**, localize o mesmo evento no preço, na série de
origem, no ângulo e na tabela do estudo salvo. Confira o horário e o sentido
antes de ligar as marcas. Compare os desfechos em 1, 4 e 8 barras M15
(15, 60 e 120 minutos), tratando-os como leituras descritivas do piloto.

Exemplo de investigação complementar — após um evento de RSI, a frequência
de expansão de ATR/close nas próximas barras muda? Defina antes o que conta
como expansão. Compare com barras elegíveis sem evento em contexto semelhante.
Separe simultaneidade de defasagem, teste a ordem inversa e investigue o preço
separadamente. Um vínculo traçado entre dois painéis descreve uma associação.
Para usar o segundo evento como confirmação, a decisão precisa esperar por ele.

## 3. Meça o valor da antecipação

Fixe o evento de referência antes de comparar. Uma opção é a primeira inversão
do próprio Super ATR maior na direção do aviso dentro de um horizonte H.
Outra é exigir que o novo lado de D ainda esteja presente no fechamento maior.
São alvos diferentes. Declare a regra de empate, expiração e pareamento, por
exemplo um aviso por episódio, sem reutilizar a mesma confirmação.

| Comparação sob as mesmas oportunidades, custos e risco | O que se procura isolar |
|---|---|
| A · Regra original só no tempo maior | Referência de desempenho sem a informação menor |
| B · Cruzamento assim que os dois níveis fechados permitem | Efeito de agir cedo |
| C · Mesmo cruzamento, aguardando o fechamento maior e exigindo persistência | Custo de esperar e quantidade de avisos desfeitos |
| D · Entradas de A com um filtro do tempo menor | Perdas evitadas, ganhos recusados e cobertura |
| E · Mesmas entradas com saída antecipada pelo tempo menor | Perda limitada, ganho devolvido e ganho interrompido |

Estas são comparações propostas. O cruzamento descrito acima corresponde a B.
Congele quais variantes serão testadas. Compare B com C para estudar o tempo
de decisão. A troca de A por B também muda a regra. Para isolar a saída,
compare oportunidades com entradas fixas e depois simule a carteira com
capital, bloqueios e exposições reais do modelo.

- **Tempo.** Guarde hora de fechamento, disponibilidade, observação, decisão
  e primeira execução possível. Calcule `antecedência = t_confirmação − t_aviso`
  para pares válidos. Informe distribuição e casos simultâneos ou atrasados.
  O tempo até o próximo fechamento é outra medida.
- **Cobertura.** Conte avisos confirmados, expirados, cancelados, confirmações
  sem aviso e eventos sem horizonte observável. Informe a fração de avisos
  confirmados e a fração de confirmações antecipadas com seus denominadores.
  Trate fim de série e lacunas como censura quando impedirem observar o alvo.
- **Utilidade.** Compare retorno líquido por oportunidade e operação, perdas
  extremas, queda máxima do capital, giro, exposição, excursões adversa e
  favorável (MAE/MFE) e incerteza. Inclua spread, comissão, taxas, slippage e
  swap aplicáveis. Registre custos desconhecidos. Meça separadamente compras,
  vendas, horários e regimes pré-definidos. Um acerto de direção pode ter
  resultado líquido negativo.

## 4. Amplie a pesquisa sem perder a referência

Escolha um mecanismo complementar que possa refutar ou explicar o observado.
Mantenha uma versão sem o novo componente e avalie sua contribuição isolada.

| Se a dificuldade for… | Compare também… | Evidência que enfraquece a hipótese |
|---|---|---|
| Cruzamentos repetidos em lateralização | Distância entre níveis em unidades de volatilidade ou persistência por fechamentos | A espera consome o movimento útil |
| Identificar viradas sem enxergar o futuro | Rompimento e retorno ao canal anterior ou pivô com confirmação datada | O resultado só aparece quando a marca volta ao extremo passado |
| Distinguir força e ruído | Desvio angular, compressão de canais ou contexto de volume disponível | O ganho desaparece ao controlar horário e regime |
| Mitigar perdas de um Expert existente | Examinar trajetórias antes e depois da entrada, veto e saída em ensaios separados | Os ganhos sacrificados ou os custos superam as perdas evitadas |

Pesquise ainda alternativas fora dessa lista quando pertinentes. Registre a
fonte, a hipótese concorrente, as limitações, as tentativas descartadas e o
que merece ser incorporado ao método. Evite contar derivados do mesmo preço
como confirmações independentes.

## 5. Do Laboratório ao Expert

1. **Procura.** Reutilize Dados, o registro de indicadores e os serviços do
   [Laboratório](../sdk/laboratorio_series.md). Use uma cópia isolada para
   ensaios e congele fonte, versão das fórmulas, calendário, parâmetros e dados.
   Grave o estudo, reabra e compare horários, valores, eventos e motivos de
   ausência pelo serviço canônico. Não altere as barras de origem.
2. **Protocolo.** Antes da confirmação, fixe alvo, referência, janelas,
   horizontes, amostra mínima, orçamento de tentativas, custos, limiares de
   risco e critério de rejeição. Registre inclusive escolhas manuais no
   histórico de experimentos. Siga o [protocolo de padrões, §6](../analytics/DESCOBERTA_PADROES.md)
   para dependência entre sessões, intervalos de confiança e testes múltiplos.
3. **Validação cronológica.** Oculte os dados posteriores a cada corte e confira
   se os eventos anteriores se mantêm. Teste igualdade, aquecimento, relógio,
   lacuna, reconexão e mudança de conta. Separe janelas por data, remova
   desfechos que atravessem cortes e ajuste parâmetros só no passado. Reproduza
   também casos desfavoráveis. Amostra insuficiente deixa a questão em aberto.
4. **Reserva inédita.** Avalie a regra congelada uma vez. Consultar o gráfico
   da reserva para ajustar a regra consome essa reserva. Qualquer nova escolha
   exige outra janela inédita. Relate resultados adversos com o mesmo destaque.
5. **Implementação quando demandada.** Use a mesma definição no gráfico, estudo,
   [backtest](../estrategias.md) e monitor. Confira a sequência de sinais,
   saídas e custos contra o Tester e o Expert quando houver implementação nativa.
   Diferencie histórico carregado, replay, evento novo com cotações avançando
   e execução confirmada. Preserve os [critérios de Robôs](../robos.md), as
   proteções e as autorizações existentes. Pesquisa e sinal não autorizam ordens.

## 6. Deixe a próxima pesquisa reproduzível

Preencha a ficha no registro de experimento ou estudo existente. Vincule a
evidência no repasse do projeto, sem publicar bases ou dados de conta.

```text
Pergunta, hipótese concorrente e observação que refutaria a ideia
Uso pretendido (entrada, veto, confirmação, saída ou gestão)
Ativo, fonte, calendário, versões, recorte visto e ID do estudo congelado
Séries, unidades, tempos, fórmula, aquecimento e instante de disponibilidade
Definição do evento, direção, alvo, horizonte, empates, lacunas e expiração
Referência, variantes, método complementar e tentativas descartadas
Procura, validação, reserva, exposições anteriores e critérios congelados
Amostra, cobertura, antecedência, custos, risco, incerteza e contraexemplos
Como reproduzir, verificações de paridade, limites e evidências
Decisão (descartar, inconclusivo, replicar ou avançar) e próximo teste
```

A cada rodada, registre o que mudou em relação à anterior. Se descobrir uma
melhoria geral, incorpore-a aqui com motivação, exemplo e limite de aplicação.
Preserve a definição usada nos estudos anteriores para permitir reprodução.

### Onde conferir as implementações estudadas

São revisões identificadas para consulta. Confira a composição instalada antes
de presumir que a funcionalidade está disponível em uma branch ou no terminal.

- [Angulação, PR #484](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/484) ·
  [fórmula](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/blob/7523216bc4dd626456a0adac18d24cbf409f64d0/mt5_extracao/laboratory/angular.py)
  e [testes de reprodução](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/blob/7523216bc4dd626456a0adac18d24cbf409f64d0/tests/test_mt5_plus_angular.py).
- [MT5 Plus, PR #485](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/485) ·
  [estratégia](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/blob/57d07c05f9431798c21dbc07c5676812a1aea856/mt5_extracao/strategies/super_atr_cross.py),
  [testes de cruzamento](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/blob/57d07c05f9431798c21dbc07c5676812a1aea856/tests/test_super_atr_cross.py)
  e [percurso de backtest](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/blob/57d07c05f9431798c21dbc07c5676812a1aea856/docs/estrategias.md?plain=1#L40-L82).
- [MT5 Extração, PR #486](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/486) ·
  [monitor de sinais](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/blob/839c0d1a8e49af11513d843cc3ec1e694986cd12/mt5_extracao/robots/super_atr_signals.py)
  e [testes de continuidade](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/blob/839c0d1a8e49af11513d843cc3ec1e694986cd12/tests/test_super_atr_signals.py).
