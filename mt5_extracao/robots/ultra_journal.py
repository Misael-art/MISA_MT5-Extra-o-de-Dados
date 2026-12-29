"""Especialização do diário apenas na cópia isolada do Strategy Tester."""
from ._journal_fragments import MERGE_KEYS, REMEMBER, SAME_ENTRY


def optimize(source, replace):
    """Preserva o formato canônico. Divergência da referência interrompe a montagem."""
    marker='      bool stored=PutId(base+".O",ticket) && PutId(base+".z",order.position_id) &&'
    source=replace(source,marker,SAME_ENTRY+marker)
    start='      // Heap sort de strings: custo O(n log n), inclusive com tombstones antigos.'
    stop='      string identity=Digest(g_hdk_portfolio_identity);if(identity=="")return "";'
    i=source.index(start)
    j=source.index(stop,i)
    original=source[i:j]
    if original.count("JournalSift(")!=2:
        raise ValueError("Mudou a ordenação do diário de reservas.")
    source=replace(source,original,MERGE_KEYS)
    source=replace(source,'double ultra_journal_values[];', 'double ultra_journal_values[];\nstring ultra_journal_lines[];')
    source=replace(source,'      ultra_journal_identity=g_hdk_portfolio_identity;',REMEMBER+
                   '      ultra_journal_identity=g_hdk_portfolio_identity;')
    line='         string value=JournalNumber(numbers[i]);if(value=="")return "";'
    return replace(source,line,'''         int prior=prior_index[i];
         if(prior>=0 && numbers[i]==ultra_journal_values[prior])
         {
            if(!StringAdd(payload,ultra_journal_lines[prior]))return "";
            continue;
         }
'''+line)
