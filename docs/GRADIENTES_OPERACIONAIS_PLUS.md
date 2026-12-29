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
