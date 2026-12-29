"""Trechos do gerador MQL5. Executados sob a trava do guarda da carteira."""

# ReconcileOne já leu duas vezes ordem e cadeia e validou o snapshot corrente.
# Nenhuma decisão ou estado novo pode passar pelo atalho.
SAME_ENTRY = """      ulong known_order=0,known_position=0;
      double known_entered=0,known_remaining=0,known_state=0;
      if(state==HDK_RESERVATION_REFLECTED && GetId(base+".O",known_order) && known_order==ticket &&
         GetId(base+".z",known_position) && known_position==order.position_id &&
         GlobalVariableGet(base+".u",known_entered) && known_entered==entered &&
         GlobalVariableGet(base+".r",known_remaining) && known_remaining==(order.active ? order.remaining_volume : 0) &&
         GlobalVariableGet(base+".S",known_state) && known_state==state &&
         g_hdk_portfolio_journal!="" && TransactionIdentity())return true;
"""

REMEMBER = r'''      if(ArrayResize(ultra_journal_lines,count)!=count)return;
      int offset=0;
      for(int n=0;n<3;n++)
      {
         offset=StringFind(text,"\n",offset)+1;
         if(offset<=0)return;
      }
      for(int i=0;i<count;i++)
      {
         int next=StringFind(text,"\n",offset)+1;
         if(next<=offset)return;
         ultra_journal_lines[i]=StringSubstr(text,offset,next-offset);
         offset=next;
      }
'''

# Filtra as chaves removidas, ordena apenas as novas e mescla duas listas ordenadas.
MERGE_KEYS = """      int prior_index[],kept[],prior_count=0;
      if(ultra_journal_text!="" && ultra_journal_text==g_hdk_portfolio_journal &&
         ultra_journal_identity==g_hdk_portfolio_identity)prior_count=ArraySize(ultra_journal_names);
      if(ArrayResize(prior_index,count)!=count || ArrayResize(kept,prior_count)!=prior_count)return "";
      int nk=0;
      for(int i=0;i<prior_count;i++)
         if(GlobalVariableCheck(ultra_journal_names[i]))kept[nk++]=i;
      int fresh=count-nk;
      if(fresh<0)return "";
      if(fresh>0)
      {
         int added=0;
         for(int i=0;i<count;i++)
         {
            int left=0,right=nk;
            while(left<right)
            {
               int mid=(left+right)/2;
               if(StringCompare(ultra_journal_names[kept[mid]],names[i])<0)left=mid+1;
               else right=mid;
            }
            if(left<nk && ultra_journal_names[kept[left]]==names[i])continue;
            if(added>=fresh)return "";
            names[added++]=names[i];
         }
         if(added!=fresh)return "";
         for(int start=fresh/2-1;start>=0;start--)JournalSift(names,start,fresh);
         for(int end=fresh-1;end>0;end--)
         {
            string name=names[0];names[0]=names[end];names[end]=name;
            JournalSift(names,0,end);
         }
      }
      for(int i=count-1;i>=0;i--)
      {
         if(nk>0 && (fresh==0 || StringCompare(ultra_journal_names[kept[nk-1]],names[fresh-1])>0))
         {
            prior_index[i]=kept[--nk];
            names[i]=ultra_journal_names[prior_index[i]];
         }
         else
         {
            if(fresh<=0)return "";
            names[i]=names[--fresh];prior_index[i]=-1;
         }
         if(i<count-1 && StringCompare(names[i],names[i+1])>=0)return "";
      }
      if(nk!=0 || fresh!=0)return "";
"""
