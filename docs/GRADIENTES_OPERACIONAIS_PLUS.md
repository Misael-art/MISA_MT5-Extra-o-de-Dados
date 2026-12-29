# Gradientes operacionais do MT5 Plus

## Comparar entradas registradas

Em **Backtests → Ver livro → Comparar modos nas mesmas entradas** ou em
**Performance**, selecione os modos e abra **Ajustar os Gradientes**. O catálogo
oferece seis Gradientes e cinco modos de saída. A disponibilidade de martingale
e anti-martingale depende de suporte explícito do robô e continua restrita à
pesquisa. O livro confirma o ensaio Python pelo recibo, pelos negócios, pelo
saldo e pelo patrimônio da revisão original antes de calcular as variantes.

| Gradiente | Adições | Particularidade |
| --- | --- | --- |
| Fixo | Contra, em pontos | Mantém o stop do conjunto |
| Dinâmico ATR | Contra, em múltiplos do ATR | Congela o ATR da barra fechada anterior à entrada |
| Direcional | A favor, em pontos | Avança o stop à entrada anterior quando a proteção é admissível |
| Vetor | Contra, em pontos | Aplica os pesos informados e recalcula o alvo pelo preço médio ponderado |
| Reancorado | Contra, em ATR | Desloca níveis e proteção em passos inteiros favoráveis até a primeira adição |
| Reposição | A favor e no retorno | Cada avanço confirmado habilita um retorno ao nível anterior, uma única vez |

O contrato `mt5x-ultra-gradient/1` representa uma raiz e de uma a quatro
adições. Em Reposição há uma reserva por retorno, até nove posições. A mesa
SIM conserva seu limite de cinco unidades. A geometria de níveis, o passo,
a média arredondada contra o ganho e a reancoragem usam as funções do
[contrato de Gradientes](../mt5_extracao/composition/ultra_gradients.py).
A unidade de distância é o ponto do ativo ou o milésimo de ATR, convertida
em ticks inteiros. Na mesa manual, a distância de preço é expressa no
incremento da fonte.

### Interpretação dos resultados

- Na comparação, cada entrada é independente. O primeiro volume e o horário
  vêm do livro. Teto zero desliga apenas o teto adicional de lotes.
  Combinar ciclos de várias estratégias exige avaliar a carteira em conjunto.
- O motor testa o Ask nas compras e o Bid nas vendas. Cada fill conserva o
  preço, volume e índice da abertura para a comissão e o swap. A parcial
  confirmada encerra o acúmulo. O prazo observa o resultado da cesta.
- Na abertura, um gap que já atravessou o stop ou o alvo fecha a posição antes
  de adicionar. Dentro da barra, o stop prevalece sobre o alvo. Consideram-se
  adições adversas antes do stop e pirâmides depois de descartar o stop.
  A Reposição só admite o retorno a partir da barra seguinte ao avanço.
  Não há inferência da ordem real de máximas e mínimas.
- A simulação por barras é uma estimativa. A comparação não autoriza uma
  execução no terminal, não valida os custos de uma corretora e não demonstra
  ganho futuro.

### Verificação em 28/12/2026

A referência anterior passou em 230 testes. O primeiro incremento passou em
425 testes no Linux em ambiente gerenciado, incluindo navegador, simulação
manual, livro, custos, prazos, trajetórias e catálogo de capacidades.
Os cenários de [preenchimento e custo](../tests/test_gradient_execution.py)
e de [comparação](../tests/test_plus_execution_modes.py) usam séries sintéticas.

```sh
.venv/bin/python -m pytest -q tests/test_gradient_execution.py tests/test_plus_execution_modes.py tests/test_plus_execution_modes_browser.py tests/test_mt5_plus_capabilities.py
```

## Backtest convencional

1. Em **Backtests**, selecione estratégias Python, ativos e períodos. Confira a janela sugerida. O intervalo completo usa a cobertura de cada série. **Comum** usa a interseção. Uma série ausente ou incompatível aparece na revisão com a causa.
2. Clique em **Marcar os seis Gradientes** ou marque opções individuais. Em **Ajustar os Gradientes**, informe o número de adições, distância e proporção de lotes. Em Vetor preencha um peso por entrada e o alvo coletivo em R. O teto em lotes cobre a cesta inteira. Zero desliga somente esse teto adicional.
3. Para comparar cada alternativa também com os métodos marcados, use **Combinar cada Gradiente com cada método marcado**. Isso gera execuções separadas. Métodos exclusivos de uma estratégia não são aplicados às demais em silêncio.
4. Em **Revisar lote**, abra a ficha de uma linha. Confira o sentido da entrada, regra do sinal, proteção, saída e tamanho do ciclo. Uma estratégia, um ativo, um período e os seis Gradientes produzem sete linhas antes das exclusões, incluindo o controle.
5. Confirme o lote e consulte **Ver livro**. O andamento diferencia cálculo, reaproveitamento e exclusão. Uma alteração na regra, na janela ou nos dados muda a identidade de reprodução do ensaio.

O lote reexecuta a estratégia. O dimensionamento usa o risco da sequência
inteira, incluindo os retornos de Reposição. O cálculo arredonda a perda
de cada perna para cima em centavos e o volume para baixo no passo do ativo.
O limite técnico de volume e a margem são verificados conforme os dados
disponíveis. Uma grade sem espaço entre o stop e o alvo, sem ATR suficiente
ou acima do limite pode terminar sem entradas. Confira os vetos. O lote
não converte a grade em uma operação isolada para produzir resultados.

Na estratégia Super ATR, a resolução de origem exigida continua sendo M1.
A referência mantém o comportamento anterior. A grade precisa de stop
inicial e usa 100 pontos na ausência de outro parâmetro explícito.
O livro distingue volume inicial, pico e reserva. A comparação nas mesmas
entradas preserva o horário e o lote inicial confirmados no livro.

A [regressão do lote](../tests/test_plus_gradient_batch.py) cobre catálogo,
reserva, referência, persistência, comparação e retomada.

**Verificação em 29/12/2026** · 121 testes aprovados no Linux, incluindo Brave em base isolada. O teste com lote mínimo inteiro comprova o veto da Reposição acima do orçamento. O teste com passo de 0,01 lote comprova os seis ciclos de pesquisa, a conciliação do livro e a retomada sem duplicar revisões.
