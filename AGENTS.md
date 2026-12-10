---
project: "Importação de Dados do Mapa das Organizações da Sociedade Civil - IPEA"
language: "R"
editor_options: 
  markdown: 
    wrap: 72
---

# Project Context

Esse projeto serve para atualizar os dados do 'Mapa das Organizações da
Sociedade Civil' nos servidores do IPEA (governo federal do Brasil)

- Comentários e respostas em português. Quando o usuário diz só 'Mapa',
  é o Mapa das OSC (MOSC).

- Bancos: 'psql10-df/rais_2019' (leitura: RFB e RAIS) e
  'psql12/portal_osc' (produção). Schema 'osc'; prefixos de campos: tx\_
  texto, cd\_ código, nr\_ número, dt\_ data, bo\_ lógico, ft\_ fonte do
  dado.

- O que pode ficar em tabela não fica no código: links, nomes de
  arquivos, tabelas e campos ficam em
  'tab_auxiliares/CamposAtualizacao.csv'.

- Pastas: 'backup_files/' (uma por atualização), 'development_zone/'
  (testes e demandas avulsas), 'tab_auxiliares/',
  'src/generalFunctions/', 'src/specificFunctions/' (etapas numeradas) e
  'src/uso_unico/'.

- Conceitos:

  - 'att_teste' (TRUE = não grava nas tabelas de controle; não define o
    ambiente);

  - 'salva_backup' (TRUE = salva arquivos em 'backup_files/<código>/');

  - 'find_OSC' (exclui não-OSCs); 'AreaAtuacaoOSC' (estima área de
    atuação);

  - OSC 'ativa' no MOSC = situação RFB 2, 3 ou 4.

# Tech Stack & Standards

- Use the `tidyverse` library for all data manipulation.
- O script @src/atualiza_dados_OSC.R coordena atualização. Através dele
  todos os demais scripts e funções são chamados, cada um com um
  objetivo específico, para completar a atualização.
- Sempre limpre da memória, usando a função 'rm', os objetos criados no
  script. Essa limpeza deve ser feita no final do código. Se já houver
  uma função rm para aquele objeto, manter a função como está e não
  propor nova remoção de objeto.
- Nunca deixe que uma linha de código ou comentário tenha mais de 81
  caracteres.
- Sempre carregue as bibliotecas necessárias para o código na seção \#
  Setup ####.
- Desfaça as conexões a bancos de dados, usando a função 'dbDisconnect'
  (pacote DBI), sempre que não for mais necessário mais nenhuma
  requisição de dados ao banco. Essa desconexão deve ser feita no final
  do script.

# Coding Requirements

- Mantenha o pipe `%>%` (magrittr) no código existente do MOSC. O `|>`
  só em código novo e separado.
- Em código novo, use `dbplyr` ao máximo:
  `tbl(con, "tabela") %>% filter(...) %>% collect()` para ler e
  `rows_update(..., in_place = TRUE)` para atualizar. Use DBI só para
  conexão (`dbConnect`, `dbDisconnect`).
- Leia csv/tsv com `data.table::fread`.
- Use `stringr` no lugar de grep, grepl, sub, gsub, substr, nchar,
  toupper e tolower. Use `purrr` (map\_\*, walk) no lugar da família
  apply. Use paste/paste0 para concatenações simples e `glue` para as
  complexas.
- Preserve comentários existentes se a linha não mudou. Nunca apague
  comentários `# debug` nem blocos contínuos `# debug:`.
- Abra cada arquivo com um bloco explicando o objetivo do script e de
  cada seção. Comente cada bloco com objetivo específico, em nível 6 de
  10 (0 = nenhum comentário, 10 = um por linha) em código novo.
- Chame `rm()` também ao fim de cada `if` ou loop (quando o objeto não
  for mais usado) e ao fim de funções, mesmo depois do `return`.

# Explicit Boundaries

- Me responda sempre em português brasileiro (pt-br). Os comentários e
  as mensagens impressas na tela (incluindo as mensagens de erro) também
  devem estar em português brasileiro (pt-br).
- Não altere o que está funcionando, salvo se estritamente necessário.
  Vale para código, SQL (`dbGetQuery`, `dbExecute`), tabelas auxiliares
  e estrutura do projeto. Padronização de estilo se aplica só a código
  novo.
- Nunca altere 'backup_files/<código>/att_files'.
- Nunca delete dados do banco: OSCs inativas ficam com
  `bo_osc_ativa = FALSE`.
- Nunca imprima nem grave credenciais da pasta 'keys/'.
- O ambiente (dev, homologação, produção) é definido só pelo JSON de
  credenciais do 'portal_osc'. Teste em homologação antes da produção.
