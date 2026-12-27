# MT5X · Registro das frentes locais

**Finalidade** · Preservar o estado das pesquisas encontrado sobre o [pilar operacional #435](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/435). A base era `831f8babd3a887e7d59b1b3ea26c93d00ca8f700`. O ponto de restauração exato dos arquivos de trabalho é `adab277abb13dabb17b304280c638b2b7c4e69c7`. Ele contém os 40 arquivos modificados e os 11 arquivos novos, conferidos individualmente com o inventário anterior.

Este é um registro de continuidade. Para abrir o produto web, use a [linha da prévia do Plus](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/blob/d015d3e4b0921d5e94d90a9ba8446a1d1350aea9/docs/ESTADO_MT5_PLUS_BACKTESTS.md). Nesta base antiga, os argumentos de abertura e o empacotamento do Plus foram iniciados, mas a aplicação web correspondente pertence à outra linha. Não implante este registro como prévia. A referência aceita e as versões fixadas dos componentes permanecem as anteriores.

## O que está preservado

| Grupo | Arquivos | Uso na retomada |
|---|---:|---|
| Admissão por família | 3 | EST-LAB-01 conta sinais de entrada no fechamento e registra medidas concorrentes. É um diagnóstico. A admissão efetiva e a direção continuam sujeitas aos motores e aos critérios do plano. |
| Painel, laboratório, monitor e regressões | 27 | Inventário, viewport com fonte ampliada, contexto causal, curadoria, caixa, disponibilidade e testes. Compare com as outras linhas já publicadas antes de portar uma mudança. |
| Preparação da interface | 4 | Lançador, dependências e empacotamento. A opção do Plus precisa da versão correspondente da API. |
| Pesquisa e continuidade | 17 | Metodologia, propostas, contexto, histórico do plano e quatro imagens sintéticas identificadas no estudo. Os textos de proposta são referências históricas. |

Antes deste registro, 32 dos 51 arquivos tinham cópias idênticas nas pontas remotas examinadas. Preservar a composição permite distinguir o trabalho individual das mudanças já publicadas. O commit de restauração mantém inclusive o texto dos documentos antes desta nota.

## Verificações

Na bateria local de 129 casos, 126 passaram, dois falharam em `tests/test_family_admission.py` ao interpretar os booleanos das séries e um foi pulado por falta de um navegador reconhecido pelo teste. Esse resultado caracteriza o ponto preservado. O verificador de ambiente indicou 16 itens em ordem e dois avisos. A sintaxe dos modelos JavaScript examinados e as verificações de shell passaram. A correção dos sinais será rastreada em incremento independente.

A linha herda a pendência de Windows do PR #435. Compare os controles pelo SHA do incremento e trate os resultados separadamente. Este registro não comprova comportamento de terminal, validade de resultados financeiros ou equivalência de estratégias. A integração funcional deve considerar cada tarefa, sua base, seus testes e o risco de duplicar alterações da Extração ou do Plus.

## Ensaio histórico isolado de margem

O ensaio experimental partiu de `0f073a35997111c4e7c0565cf9bbf8210aec7685`. A variação declara margem coberta de duas vezes a margem inicial em símbolo sintético, desliga o cálculo pela maior perna e escreve um diagnóstico. Está registrada abaixo como material de reprodução. Não foi aplicada ao código operacional nem interpretada como condição de corretora. Os identificadores de conteúdo permitem verificar os dois arquivos. A conferência do trecho usou a verificação inversa do Git sem alterar o experimento.

```diff
diff --git a/mt5_extracao/robots/templates/UltraTesterContract.mq5.tmpl b/mt5_extracao/robots/templates/UltraTesterContract.mq5.tmpl
index 5c2ce0ad91dcce73687c12317cb6a824d05166e1..9fe3349664a2a409897a9a8a5e3c5d9e321ddb40 100644
--- a/mt5_extracao/robots/templates/UltraTesterContract.mq5.tmpl
+++ b/mt5_extracao/robots/templates/UltraTesterContract.mq5.tmpl
@@ -33 +33,3 @@ bool Contract()
-      && CloseValue(SymbolInfoDouble(target,SYMBOL_MARGIN_MAINTENANCE),margin);
+      && CloseValue(SymbolInfoDouble(target,SYMBOL_MARGIN_MAINTENANCE),margin)
+      && SymbolInfoInteger(target,SYMBOL_MARGIN_HEDGED_USE_LEG)==0
+      && CloseValue(SymbolInfoDouble(target,SYMBOL_MARGIN_HEDGED),2.0*margin);
@@ -70 +72,3 @@ bool Configure()
-      && SetDouble(SYMBOL_MARGIN_MAINTENANCE,margin);
+      && SetDouble(SYMBOL_MARGIN_MAINTENANCE,margin)
+      && SetInteger(SYMBOL_MARGIN_HEDGED_USE_LEG,0)
+      && SetDouble(SYMBOL_MARGIN_HEDGED,2.0*margin);
@@ -131,0 +136 @@ void OnStart()
+      PrintFormat("MT5X_ULTRA_QA_MARGIN|%.8f|%.8f",margin,SymbolInfoDouble(target,SYMBOL_MARGIN_HEDGED));
```

Para prosseguir, reproduza essa hipótese apenas em bancada sintética autorizada e compare a margem projetada com a medida. O uso do Tester e qualquer promoção exigem evidência própria.
