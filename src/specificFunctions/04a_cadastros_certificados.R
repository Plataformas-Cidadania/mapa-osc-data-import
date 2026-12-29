# Instituto de Economia Aplicada - IPEA

#> Objetivo do Script: processa cadastros e certificados utilizados pelo MOSC
#> como CEBAS, CNES, OSCIP, CENAS etc.

# Autor do Script: Murilo Junqueira 
# (m.junqueira@yahoo.com.br; murilo.junqueira@ipea.gov.br)

# Data de Criação do Scrip: 2026-11-05
 
# Referência geral de dados abertos do governo federal:
#   https://centralpaineis.cgu.gov.br/visualizar/dadosabertos
#~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
# DOCUMENTAÇÃO GERAL ####
#~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

#> OBJETIVO
#> Atualizar a tb_certificado do MOSC com os cadastros e certificados das
#> OSCs: CNEAS (cd 11), CNES (cd 10), CEBAS-Saúde (cd 3) e OSCIP (cd 4).
#> CEBAS-Educação e CEBAS-Assistência Social aguardam a liberação dos
#> dados (ver TODO).
#> O script não grava nas tabelas: devolve objetos em memória (ver SAÍDAS).
#>
#> O script tem DOIS PAPÉIS:
#> 1. Atualizar a tb_certificado (como descrito acima).
#> 2. Fornecer o CNPJ (cd_identificador_osc) de todas as organizações e
#>    estabelecimentos que constam nos cadastros e certificados tratados
#>    aqui. Por regra de negócio, todos eles são considerados OSCs. A
#>    identificação das OSCs é feita no script seguinte, que reaproveita
#>    a variável do CNPJ de tb_certificado.
#>
#> FONTES DE DADOS
#> - CNEAS: consulta pública do MDS (arquivo em input_files_next/).
#> - CNES: dados abertos do Ministério da Saúde (link em
#>   CamposAtualizacao.csv).
#> - CEBAS-Saúde: SISCEBAS, Ministério da Saúde (arquivo em
#>   input_files_next/).
#> - OSCIP: planilhas do Ministério da Justiça (input_files_next/) e
#>   consolidado de 2026-03 (eventos de 2023 e 2024).
#>
#> ENTRADAS
#> - conexao_mosc: conexão com o 'portal_osc'; lê tb_osc (id_osc),
#>   tb_certificado e syst.dc_certificado.
#> - tb_certificado_old: tb_certificado atual do banco, lida no início.
#> - dc_certificado: syst.dc_certificado + variável tx_tipo_certificado
#>   (Cadastro ou Certificado), criada no script logo após a leitura.
#> - idControl: id_osc e CNPJ (14 dígitos) das organizações que já estão em
#>   tb_osc. Só recupera o id_osc; NÃO define quem é OSC.
#> - input_files_next/: arquivos baixados manualmente (CNEAS, CEBAS-Saúde).
#> - definicoes, diretorio_att, codigo_presente_att, id_presente_att.
#>
#> SAÍDAS (objetos em memória; nada é gravado nas tabelas do banco)
#> - tb_certificado: linhas novas e linhas existentes que mudam. Linha com
#>   id_certificado já existente = atualização; id novo = inserção.
#>   Salva em output_files/tb_certificado.RDS se salva_backup = TRUE.
#>   Tem a coluna TEMPORÁRIA cd_identificador_osc (CNPJ, 14 dígitos), que não
#>   existe na tb_certificado do banco: deve ser descartada só no upload; o
#>   objeto em memória e o backup mantêm o CNPJ. id_osc é NA para quem ainda
#>   não existe em tb_osc (o id é criado depois; linha sem id_osc não sobe).
#> - tb_certificado_proposta_delecao: linhas de tb_certificado_old que a
#>   regra manda deletar, com todas as colunas originais e o motivo
#>   (tx_motivo). NADA é deletado: a deleção depende de discussão interna.
#> - tb_certificado_pendencias: linhas deixadas como estão, à espera de
#>   decisão (ver PENDENTE).
#> - tb_cebas_saude_pendencias: períodos do CEBAS-Saúde sem regra definida.
#> - tb_oscip_pendencias: eventos das OSCIPs sem regra definida (ver
#>   seção OSCIP).
#>
#> CONCEITOS CENTRAIS
#> - Regra de negócio: toda organização e todo estabelecimento que consta nos
#>   cadastros e certificados deste script é considerado OSC; não há filtro
#>   por id_osc. O CNPJ (cd_identificador_osc) é a chave de identificação
#>   aqui e vai até a saída. O id_osc só é recuperado, via idControl, se a
#>   organização já existe em tb_osc; senão fica NA.
#> - Cadastro e certificado são conceitos diferentes. A classificação de cada
#>   código está em tx_tipo_certificado (dc_certificado), e não na estrutura
#>   do banco.
#> - CADASTRO (CNEAS, CNES): a organização fica até ser retirada. A data de
#>   fim é quando ela deixou de constar na carga. Não há prazo de fim.
#> - CERTIFICADO (CEBAS etc.): vale até a data de validade do ato legal. Se
#>   não for renovado, perde a vigência nessa data. A data de fim é a data
#>   final da vigência legal, e NÃO a data em que o CNPJ deixou de aparecer.
#>
#> REGRAS DE DUPLICAÇÃO E VIGÊNCIA
#> - A mesma OSC pode ter várias linhas do mesmo cadastro ou certificado,
#>   desde que os períodos não se sobreponham (obteve, perdeu, obteve).
#> - Prorrogação não cria linha: edita a data de fim da linha existente.
#> - Aceita-se linha antiga com início e fim seguida de linha nova só com
#>   início, se o fim da antiga for anterior ao início da nova.
#> - Casos problemáticos: A (várias linhas sem início e sem fim); B (fim sem
#>   início); C (várias linhas só com início, sem fim); D (sobreposição).
#>
#> REGRAS GERAIS DE TRATAMENTO DE tb_certificado_old
#> (função trata_certificado_old, em generalFunctions/trata_certificado.R)
#> - Nenhuma linha é deletada. Vão para a proposta de deleção, com motivo.
#> - Ao escolher uma linha entre várias, fica a de menor id_certificado.
#> - Linha cujo ft_ indica inserção pelo usuário nunca vai para a proposta.
#> - Repetição exata: fica a de menor id_certificado; as demais vão para a
#>   proposta ("repetição exata").
#> - Caso A: fica como está (pendência).
#> - Caso B: proposta de deleção.
#> - Caso C: fica a linha mais recente; as antigas vão para a proposta.
#> - Caso D: períodos unidos em uma linha (menor início, maior fim); as
#>   absorvidas vão para a proposta.
#> - Linha só com início + linha só com fim: não são mescladas.
#> - Fim inválido (0001-01-01, 0025): proposta de deleção.
#> - Fim anterior ao início: fica se ft_ indica usuário; senão, proposta.
#>
#> PENDENTE (decisão em aberto; as linhas não são alteradas)
#> - 5 ids com conteúdo divergente (inclui a colisão do id 45006).
#> - CEBAS-Saúde: CONCESSÃO sobreposta a linha antiga.
#>
#> DIVERGÊNCIAS ENTRE O CÓDIGO E AS REGRAS (registradas, não corrigidas)
#> - Repetição exata também alcança linhas do usuário (mantém-se a cópia de
#>   menor id); pela regra, linha do usuário nunca iria para a proposta.
#> - Caso D: a linha unificada (corrigido) existe só em memória; não entra
#>   em tb_certificado nem em objeto próprio.
#> - Proposta de deleção e pendências não entram no backup em RDS.
#> - CEBAS-Saúde: "SIM" sem datas de vigência é descartado (ver seção).
#> - CEBAS-Saúde: pendência da CONCESSÃO vale para sobreposição com
#>   qualquer linha antiga, e não só com linha aberta.
#> - Caso D com linha sem fim vira pendência (sem regra definida).
#>
#> IDs NOVOS: máximo de tb_certificado_old (calculado ANTES do tratamento,
#> para não reaproveitar id de linha da proposta) + 1, em sequência.

#~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
# Cadastros e Certificados ####
#~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

# Executa o processo se não foi feito
# "131": Processo 13 (Processamento de Cadastros e Certificados) e 1 (completo)
if( !(131 %in% processos_att_atual) ) {
  
  
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  # Setup ####
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  
  # bibliotecas necessárias:
  library(magrittr)
  library(jsonlite)
  library(rvest)
  library(dplyr)
  library(dbplyr)
  library(glue)
  library(stringr)
  library(lubridate)
  library(assertthat)
  library(readxl)
  library(purrr)
  library(httr2)
  
  # Funções necessárias:
  source("src/generalFunctions/baixa_arquivo.R")
  source("src/generalFunctions/extrai_info_pagina.R")
  source("src/generalFunctions/cria_novos_ids.R")
  source("src/generalFunctions/trata_certificado.R")
  
  
  
  message("Processamento de Cadastros e Certificados")
  message("Início : ", format(now(), "%Y-%m-%d %H:%M:%S"))
  
  Sys.sleep(2) # Dar um tempo apenas para o usuário ler as mensagens da atualização
  
  ## Início do processo ####
  processos_att_atual <- unique(
    c(processos_att_atual[processos_att_atual != 131], 130)
    )
  
  # Atualiza controle de processos (tb_processos_atualizacao)  
  if(!definicoes$att_teste) atualiza_processos_att(
    TipoAtt = "inicio", 
    id_att = id_presente_att, 
    id_processo = 13, 
    processo_nome = "Cadastros e Certificados")
  
  
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  # Dados Básicos para o Processamento ####
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  
  conflicts_prefer(purrr::set_names)
  
  # Tabela de conversão de nomes de variáveis
  
  ConversaoCamposImport <- fread("tab_auxiliares/ConversaoCamposImport.csv")
  
  # Resgata o ID já existente das OSC
  # (só recupera o id_osc; NÃO define quem é OSC, ver regra no início)
  idControl <- tbl(conexao_mosc, "tb_osc") %>% 
    select(id_osc, cd_identificador_osc) %>% 
    collect() %>% 
    mutate(cd_identificador_osc = str_pad(as.character(cd_identificador_osc), 
                                          width = 14, 
                                          side = "left", 
                                          pad = "0"))
  
  # Códigos dos Cadastros e certificados
  dc_certificado <- tbl(conexao_mosc, 
                        dbplyr::in_schema("syst", "dc_certificado")) %>% 
    collect() |> 
    mutate(
      tx_tipo_certificado = case_when(
        tx_nome_certificado == "Entidade Ambientalista" ~ "Certificado",
        tx_nome_certificado == "CEBAS - Educação" ~ "Certificado",
        tx_nome_certificado == "CEBAS - Saúde" ~ "Certificado",
        tx_nome_certificado == "OSCIP" ~ "Certificado",
        tx_nome_certificado == "Utilidade Pública Federal" ~ "Certificado",
        tx_nome_certificado == "CEBAS - Assistência Social" ~ "Certificado",
        tx_nome_certificado == "Utilidade Pública Estadual" ~ "Certificado",
        tx_nome_certificado == "Utilidade Pública Municipal" ~ "Certificado",
        tx_nome_certificado == "CNES" ~ "Cadastro",
        tx_nome_certificado == "CNEAS" ~ "Cadastro",
        tx_nome_certificado == "SALIC" ~ "Cadastro",
      )
    )
  
  # Dados Existes dos certificados
  tb_certificado_old <- tbl(conexao_mosc, "tb_certificado") %>% 
    collect()
  
  # Tratamento de tb_certificado_old (regras de vigência) ####
  
  #> REGRAS: ver 'DOCUMENTAÇÃO GERAL' no início do script (casos A a D,
  #> repetição exata, datas de fim inválidas, linhas do usuário) e
  #> generalFunctions/trata_certificado.R (lógica em cada função).
  #> LÓGICA
  #> 1. Ids com conteúdo divergente: linhas ficam de fora (pendência).
  #> 2. Repetições exatas: fica o menor id; as demais vão para a proposta.
  #> 3. Caso A: pendência. Linhas do usuário não entram nos passos 4 a 8.
  #> 4. Fim inválido, fim anterior ao início e caso B: proposta de deleção.
  #> 5. Caso D: blocos de períodos sobrepostos são unidos na linha de menor
  #>    id (menor início, maior fim); as absorvidas vão para a proposta.
  #> 6. Caso C: fica a linha de início mais recente (empate: menor id).
  #> 7. Saída: corrigido (em memória), proposta_delecao e pendencias.

  # Nada é deletado. As linhas que a regra manda deletar (repetições exatas,
  # casos B, C e D, datas de fim inválidas) vão para
  # 'tb_certificado_proposta_delecao', para discussão interna, e saem da
  # tb_certificado_old em memória. As linhas deixadas como estão, para
  # decisão (caso A, ids divergentes), ficam em 'tb_certificado_pendencias'.
  resultado_trata_old <- trata_certificado_old(tb_certificado_old, 
                                               dc_certificado)
  
  # Maior id existente, calculado antes do tratamento para não reaproveitar
  # o id de linhas da proposta de deleção
  id_max_certificado_old <- max(tb_certificado_old$id_certificado, na.rm = TRUE)
  
  tb_certificado_proposta_delecao <- resultado_trata_old$proposta_delecao
  tb_certificado_pendencias <- resultado_trata_old$pendencias
  tb_certificado_old <- resultado_trata_old$corrigido
  
  # Acrescenta o CNPJ às linhas antigas (tb_certificado não tem CNPJ): ele é
  # necessário nos perdidos, nas edições e nos encerramentos
  tb_certificado_old <- tb_certificado_old %>% 
    left_join(idControl, by = "id_osc")
  
  assert_that(
    !anyNA(tb_certificado_old$cd_identificador_osc),
    msg = "tb_certificado antiga com id_osc sem CNPJ em tb_osc"
  )
  
  rm(resultado_trata_old)
  
  # Função auxiliar de validação de CNPJ (usada no CNES e no SALIC):
  # Valida o CNPJ pelos dois dígitos verificadores (módulo 11). Devolve um
  # lógico por elemento; FALSE para formato diferente de 14 dígitos ou para
  # sequências de um único dígito (ex.: 00000000000000)
  cnpj_valido_salic <- function(x) {
    pesos1 <- c(5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2)
    pesos2 <- c(6, pesos1)
    resultado <- map_lgl(x, function(cnpj) {
      if (is.na(cnpj) || !str_detect(cnpj, "^\\d{14}$")) return(FALSE)
      d <- as.integer(str_split_fixed(cnpj, "", 14))
      if (length(unique(d)) == 1) return(FALSE)
      r1 <- sum(d[1:12] * pesos1) %% 11
      r2 <- sum(d[1:13] * pesos2) %% 11
      ok <- d[13] == ifelse(r1 < 2, 0, 11 - r1) &&
        d[14] == ifelse(r2 < 2, 0, 11 - r2)
      rm(d, r1, r2)
      return(ok)
    })
    rm(pesos1, pesos2)
    return(resultado)
  }
  
  # Arquivos na pasta "input_files_next"
  input_files <- list.files("input_files_next/") |> 
    str_subset("^~", negate = TRUE)
  
  # Banco de dados para agregar dados dos cadastros e certificados
  tb_certificado <- tibble()
  
  
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  ## CNEAS ####
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  
  #> TIPO: cadastro (cd 11). Fim = quando a OSC deixou de constar na carga.
  #>
  #> FONTE: consulta pública do CNEAS (MDS), download manual
  #> (link abaixo, nos comentários originais)
  #> Arquivo com "cneas" no nome, em input_files_next/ (xls, xlsx ou csv;
  #> usa a 1ª planilha). Ao final, é movido para input_files/ da atualização.
  #>
  #> ESTRUTURA DO ARQUIVO: uma linha por entidade e município (o CNPJ se
  #> repete). Colunas renomeadas por ConversaoCamposImport.csv (tabela
  #> 'cneas'); a data de início vem como texto com dd/mm/aaaa. A data da carga
  #> (dt_dados_certificado) vem do nome do arquivo (AAAA-MM-DD ou DD-MM-AAAA).
  #>
  #> REGRAS DESTA FONTE
  #> - Cada CNPJ aparece uma vez, com a data de início mais antiga (empate: a
  #>   primeira linha do arquivo).
  #> - Todos os CNPJs da carga entram (id_osc NA se ainda não existir).
  #> - Linha do arquivo: ativa, sem data de fim, bo_oficial = TRUE.
  #> - Perdidos: cd 11 ativo no banco (sem fim e não FALSE) e ausente na nova
  #>   carga recebe bo_certificado_ativo = FALSE e fim = data da carga.
  #> - Cadastro: se a OSC tem linha aberta no banco, a linha continua (mesmo
  #>   id e mesmo início). Sem linha aberta (nova ou que voltou), é período
  #>   novo, com id novo.
  #> - cd_municipio e cd_uf: NA. ft_*: paste0("MDS/", codigo_presente_att).
  #>
  #> LÓGICA
  #> 1. Lê o arquivo, extrai a data da carga e padroniza nomes de colunas.
  #> 2. Padroniza o CNPJ e deduplica por CNPJ (início mais antigo).
  #> 3. Monta as linhas no formato de tb_certificado e associa o id_osc.
  #> 4. Acrescenta os perdidos (encerrados na data da carga).
  #> 5. retoma_linha_aberta e atribui_novos_ids definem o id_certificado.
  #> 6. Acrescenta a tb_certificado e move o arquivo para input_files/.

  # Estou usanda a tabela do site abaixo:
  # https://aplicacoes.mds.gov.br/cneas/publico/xhtml/consultapublica/pesquisar.jsf
  
  # TODO :
  #> Atualizar para os dados do portal de dados abertos do MDS, assim que ele
  #> voltar ao ar:
  #> https://dados.gov.br/dados/conjuntos-dados/cneas--cadastro-nacional-de-entidades-de-assistencia-social
  
  
  if( any(str_detect(tolower(input_files), "cneas")) ) {
    
    message("Inserindo dados CNEAS")
   
    # Le o arquivo de dados:
    cneas_input_file <- paste0(
      "input_files_next/", 
      input_files[str_detect(tolower(input_files), "cneas")][1]
      )
    
    cneas_data_raw <- if( str_detect(cneas_input_file, "xlsx$|xlsm$|xls$") ) {
      
      readxl::read_xlsx(cneas_input_file, sheet = 1)
      
    } else if(str_detect(cneas_input_file, "csv$")) { 
      
      fread(cneas_input_file)
      
    } else {
      stop("Formato do arquivo do cneas desconhecido")
    }
    
    # Extrai a data dos dados
    # (aceita AAAA-MM-DD ou DD-MM-AAAA no nome do arquivo)
    padrao_data <- "\\d{4}-\\d{2}-\\d{2}|\\d{2}-\\d{2}-\\d{4}"
    
    assert_that(
      str_detect(cneas_input_file, padrao_data),
      msg = "Não há data no nome do arquivo do CNEAS"
    )
    
    dt_dados_certificado <- cneas_input_file |> 
      str_extract(padrao_data) |> 
      parse_date_time(orders = c("Ymd", "dmY")) |> 
      as_date()
    
    rm(padrao_data)

    # Código da fonte de dados CNEAS
    FonteCNEAS <- paste0("MDS/", codigo_presente_att)
    
    
    # Padroniza nomes de variáveis:
    names(cneas_data_raw) <- tolower(names(cneas_data_raw))
    
    campos_cneas <- ConversaoCamposImport |> 
      filter(tabela == "cneas")
    
    for (i in seq_len(nrow(campos_cneas))) {
      # i <- 1
      names(cneas_data_raw)[
        str_detect(names(cneas_data_raw), campos_cneas$referencia_original[i])
      ] <- campos_cneas$nome_padrao[i]
    }
    rm(i, campos_cneas)
    
    # Deduplicação do CNEAS (regra de negócio) 
    
    # O CNEAS repete a linha quando a mesma organização tem cadastro em mais
    # de um município. Para o MOSC, cada CNPJ aparece uma única vez, com a
    # data de início mais antiga (primeira vez em que entrou no cadastro).
    n_linhas_cneas_antes <- nrow(cneas_data_raw)
    
    cneas_data_raw <- cneas_data_raw %>% 
      mutate(
        # Padroniza o CNPJ: só dígitos, 14 caracteres (zeros à esquerda)
        cd_identificador_osc = str_remove_all(cd_identificador_osc, "\\D"),
        cd_identificador_osc = str_pad(cd_identificador_osc, 
                                       width = 14, 
                                       side = "left", 
                                       pad = "0"),
        
        # Data auxiliar só para ordenar (o texto original é mantido)
        dt_ordem = dmy(str_extract(dt_inicio_certificado, 
                                   "\\d{2}/\\d{2}/\\d{4}"))
      ) %>% 
      # Data mais antiga primeiro (NA por último). Em caso de empate,
      # vale a primeira linha do arquivo, o que evita duplicata
      arrange(cd_identificador_osc, dt_ordem) %>% 
      distinct(cd_identificador_osc, .keep_all = TRUE) %>% 
      select(-dt_ordem)
    
    # Checagem: linhas antes e depois, e nenhum CNPJ repetido
    message(glue(
      "CNEAS: {n_linhas_cneas_antes} linhas antes e {nrow(cneas_data_raw)} ",
      "depois da deduplicação por CNPJ"
    ))
    
    assert_that(
      !anyDuplicated(cneas_data_raw$cd_identificador_osc),
      msg = "CNEAS: ainda há CNPJ repetido após a deduplicação"
    )
    
    rm(n_linhas_cneas_antes)
    
    # Arruma os dados
    cneas_data_tidy <- cneas_data_raw |> 
      mutate(
        
        # Formata o CNPJ
        cd_identificador_osc = str_remove_all(cd_identificador_osc, fixed(".")),
        cd_identificador_osc = str_remove_all(cd_identificador_osc, fixed("/")),
        cd_identificador_osc = str_remove_all(cd_identificador_osc, fixed("-")),
        cd_identificador_osc = str_pad(cd_identificador_osc, 
                                       width = 14,
                                       side = "left", 
                                       pad = "0"),
        
        # Formata 'dt_inicio_certificado'
        dt_inicio_certificado = str_extract(dt_inicio_certificado, 
                                            "\\d{2}/\\d{2}/\\d{4}"), 
        dt_inicio_certificado = dmy(dt_inicio_certificado), 
        dt_dados_certificado = dt_dados_certificado,
        dt_status_certificado = definicoes$data_dados_referencia[[1]],
        
        cd_certificado = 11,
        bo_oficial = TRUE,
        bo_certificado_ativo = TRUE,
        
        ft_certificado = FonteCNEAS,
        ft_inicio_certificado = FonteCNEAS,
        ft_fim_certificado = FonteCNEAS,
        ft_municipio = FonteCNEAS,
        ft_uf = FonteCNEAS,
        
        cd_municipio = NA_real_,
        cd_uf = NA_real_,
        id_certificado = NA_integer_,
        dt_fim_certificado = as.Date(NA),
        
      ) |> 
      
      # Insere o id_osc
      left_join(
        idControl, by = "cd_identificador_osc"
      ) |> 
      
      # Mantém todos os CNPJs do CNEAS: id_osc fica NA se ainda não existir
      
      select(
        id_certificado,
        id_osc,
        cd_identificador_osc,
        cd_certificado,
        ft_certificado,
        dt_inicio_certificado,
        ft_inicio_certificado,
        dt_fim_certificado,
        ft_fim_certificado,
        bo_oficial,
        cd_municipio,
        cd_uf,
        ft_municipio,
        ft_uf,
        bo_certificado_ativo,
        dt_status_certificado,
        dt_dados_certificado
      )
    
    # Certificados CNEAS perdidos
    
    # Certificados CNEAS (cd 11) que ainda constam como ativos no MOSC.
    # "Ativo" = sem data de fim e não marcado como inativo (FALSE). No banco
    # bo_certificado_ativo pode vir NA, por isso não se exige TRUE.
    cneas_ativos_old <- tb_certificado_old %>% 
      filter(
        cd_certificado == 11,
        is.na(dt_fim_certificado),
        !(bo_certificado_ativo %in% FALSE)
      )
    
    # CNPJs presentes no novo carregamento (a comparação é por CNPJ, pois
    # id_osc pode ser NA)
    cnpj_cneas_novo <- cneas_data_tidy %>% 
      pull(cd_identificador_osc) %>% 
      unique()
    
    # Registros de atualização: mantém id_certificado e demais campos do
    # banco, e encerra o certificado na data de referência do carregamento.
    # '.env$' é necessário porque tb_certificado_old também tem uma coluna
    # chamada dt_dados_certificado (que sobrescreveria o objeto do ambiente).
    # Regra (cadastro): fim = data da carga em que deixou de constar
    cneas_perdidos <- cneas_ativos_old %>% 
      filter(!cd_identificador_osc %in% cnpj_cneas_novo) %>% 
      mutate(
        bo_certificado_ativo = FALSE,
        dt_fim_certificado = .env$dt_dados_certificado
      ) %>% 
      select(all_of(names(cneas_data_tidy)))
    
    # Checagem: quantas organizações perderam o certificado CNEAS
    message(glue(
      "CNEAS: {n_distinct(cneas_perdidos$id_osc)} organizações perderam o ",
      "certificado (de {n_distinct(cneas_ativos_old$id_osc)} ativas no MOSC)"
    ))
    
    # Acrescenta as perdas ao cneas_data_tidy (linhas com id_certificado
    # preenchido são tratadas como atualização; NA, como inserção)
    cneas_data_tidy <- bind_rows(cneas_data_tidy, cneas_perdidos)
    
    rm(cneas_ativos_old, cnpj_cneas_novo, cneas_perdidos)
    
    
    # Chave de identificação ('id_certificado') 
    
    # Checagem: uma linha por organização e certificado antes de criar os ids
    assert_that(
      nrow(distinct(cneas_data_tidy, cd_identificador_osc,
                    cd_certificado)) == nrow(cneas_data_tidy),
      msg = "CNEAS: CNPJ repetido antes de criar o id_certificado"
    )
    
    # Cadastro: se a organização tem linha aberta no banco, a linha continua
    # (mesmo id e início). Sem linha aberta (nova, ou que voltou depois de
    # encerrada), é período novo e recebe id novo (máximo + 1). A chave
    # id_osc + cd_certificado não serve, pois a organização pode ter vários
    # períodos do cadastro.
    assert_that(
      tipo_certificado(11, dc_certificado) == "Cadastro",
      msg = "CNEAS (cd 11) não está classificado como cadastro"
    )
    
    cneas_data_tidy <- cneas_data_tidy %>% 
      retoma_linha_aberta(tb_certificado_old, cd = 11) %>% 
      atribui_novos_ids(
        c(id_max_certificado_old, tb_certificado[["id_certificado"]])
      ) %>% 
      select(id_certificado, everything())
    
    # Checagem: id_certificado completo e único
    assert_that(
      !anyNA(cneas_data_tidy$id_certificado),
      !anyDuplicated(cneas_data_tidy$id_certificado),
      msg = "id_certificado do CNEAS com NA ou duplicado"
    )
    
    # Insere dados novos dos certificados
    tb_certificado <- bind_rows(tb_certificado, cneas_data_tidy)

    # Limpa Memória
    # Remove os objetos do CNEAS (os dados já estão em tb_certificado)
    rm(cneas_input_file, cneas_data_raw, cneas_data_tidy,
       dt_dados_certificado, FonteCNEAS)
    
  }
  
  
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  ## CNES ####
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  
  #> TIPO: cadastro (cd 10). Fim = quando a OSC deixou de constar na carga.
  #>
  #> FONTE: dados abertos do CNES (Ministério da Saúde). Links, página de
  #> metadados e nome do ZIP em CamposAtualizacao.csv (url_cnes, referer_cnes,
  #> url_pagina_cnes, zip_cnes). O ZIP é baixado, se ainda não existir, para
  #> input_files/ da atualização e lido sem descompactar em disco.
  #>
  #> ESTRUTURA DO ARQUIVO: JSON único (array), uma linha por estabelecimento.
  #> Usa NU_CNPJ, NU_CNPJ_MANTENEDORA, CO_MOTIVO_DESAB e CO_NATUREZA_JUR. Não
  #> tem datas.
  #>
  #> REGRAS DESTA FONTE
  #> - Estabelecimento desabilitado (CO_MOTIVO_DESAB preenchido) não entra.
  #> - Um CNPJ por estabelecimento: o do estabelecimento tem prioridade; o da
  #>   mantenedora só vale se o do estabelecimento estiver ausente ou for
  #>   inválido (dígito verificador). Nunca se mantêm os dois.
  #> - Natureza jurídica (CO_NATUREZA_JUR, do estabelecimento): com CNPJ
  #>   próprio, só entra direito privado sem fins lucrativos (parâmetro
  #>   natjur_nao_lucarivo, em CamposAtualizacao.csv). Com CNPJ da mantenedora
  #>   não há filtro aqui, pois a coluna não descreve a mantenedora: o
  #>   filtro é feito no script seguinte.
  #> - Cada CNPJ de OSC aparece uma vez.
  #> - Início (REGRA PROVISÓRIA, a rediscutir): data da carga (hoje), na
  #>   primeira vez ou quando a OSC volta. Linha aberta no banco continua
  #>   (mesmo id e início).
  #> - Perdidos: cd 10 ativo no banco e ausente na carga recebe
  #>   bo_certificado_ativo = FALSE e fim = data da carga (hoje).
  #> - dt_dados_certificado: data de atualização dos metadados da página.
  #> - cd_municipio e cd_uf: NA. ft_*: "Dados Abertos/CNES".
  #>
  #> LÓGICA
  #> 1. Baixa (se preciso) e lê o ZIP; confere campos esperados.
  #> 2. Remove desabilitados e escolhe o CNPJ de cada estabelecimento.
  #> 3. Filtra a natureza jurídica (só CNPJ próprio); um CNPJ por linha.
  #> 4. Monta as linhas no formato de tb_certificado e acrescenta os perdidos.
  #> 5. retoma_linha_aberta e atribui_novos_ids definem o id_certificado.
  #> 6. Acrescenta a tb_certificado.
  
  message("Inserindo dados CNES")

  # Parâmetros (links e nomes de arquivos ficam em CamposAtualizacao.csv):
  CamposAtualizacao <- fread("tab_auxiliares/CamposAtualizacao.csv") %>% 
    filter(schema_receita == definicoes$schema_receita)
  
  url_cnes <- CamposAtualizacao %>% 
    filter(campos == "url_cnes") %>% 
    pull(nomes)
  
  referer_cnes <- CamposAtualizacao %>% 
    filter(campos == "referer_cnes") %>% 
    pull(nomes)
  
  url_pagina_cnes <- CamposAtualizacao %>% 
    filter(campos == "url_pagina_cnes") %>% 
    pull(nomes)
  
  path_destino <- CamposAtualizacao %>% 
    filter(campos == "zip_cnes") %>% 
    pull(nomes) %>% 
    paste0(diretorio_att, "input_files/", .)
  
  # Garante que todas as referências são únicas:
  assert_that(
    c(url_cnes, referer_cnes, url_pagina_cnes, path_destino) %>% 
      map_int(length) %>% 
      magrittr::equals(1) %>% 
      all(),
    msg = "Parâmetros do CNES ausentes ou repetidos em CamposAtualizacao.csv"
  )
  
  # Evita baixar de novo arquivos já baixados nos testes de homologação:
  if(  CamposAtualizacao |> 
       filter(campos == "zip_cnes") |> 
       pull(nomes) %>% 
       paste0("input_files_next/", .) |> 
       file.exists()
  ) {
    
    file_input_next <- CamposAtualizacao |> 
      filter(campos == "zip_cnes") |> 
      pull(nomes) %>% 
      paste0("input_files_next/", .) 
    
    if (definicoes$Banco_Atualização == "Homologação") {
      file.copy(from = file_input_next, 
                  to = path_destino)
    }
    
    if (definicoes$Banco_Atualização == "Produção") {
      file.rename(from = file_input_next, 
                  to = path_destino)
    }
    
    rm(file_input_next)
  }
  
  # Download do arquivo (caso não tiver sido baixado). O ZIP fica guardado
  # na pasta de backup da atualização. A baixa_arquivo só grava o destino
  # depois de validar o ZIP, então uma falha não deixa arquivo parcial.
  if( !file.exists(path_destino) ) {
    
    message("Baixando arquivo CNES")
    
    tryCatch(
      baixa_arquivo(url_cnes, path_destino, referer = referer_cnes),
      error = function(e) {
        stop(glue("Falha no download do CNES ({url_cnes}): ",
                  "{conditionMessage(e)}"), call. = FALSE)
      }
    )
  } else {
    message("Aproveitando dados já baixados CNES")
  }
  
  assert_that(file.exists(path_destino))
  
  message("Carregando CNES...")
  
  # Leitura direta do ZIP para a memória (sem descompactar em disco):
  # o JSON é um único array de objetos (~650 MB descompactado)
  dados_cnes <- tryCatch({
    json_cnes <- unzip(path_destino, list = TRUE)$Name[1]
    con_cnes <- unz(path_destino, json_cnes, encoding = "UTF-8")
    as_tibble(fromJSON(con_cnes, simplifyVector = TRUE))
    # fromJSON abre e fecha a conexão sozinho
  }, error = function(e) {
    stop(glue("Falha ao ler o CNES em {path_destino} (arquivo corrompido? ",
              "apague-o para baixar de novo): {conditionMessage(e)}"), 
         call. = FALSE)
  })
  
  assert_that(
    nrow(dados_cnes) > 0,
    all(c("NU_CNPJ", "NU_CNPJ_MANTENEDORA", "CO_MOTIVO_DESAB") %in% 
          names(dados_cnes)),
    msg = "O arquivo do CNES está vazio ou sem os campos esperados"
  )
  
  # Data da última atualização do CNES (via metadados JSON da página, em UTC):
  dt_att_cnes <- extrai_info_pagina(
    url_pagina_cnes,
    campo_json = c("props", "pageProps", "metadata_modified")) |> 
    ymd_hms(tz = "UTC") |> 
    with_tz("America/Sao_Paulo")
  
  # Data de referência dos dados: o CNES é de dados abertos, atualizado
  # constantemente, então vale a data do download (hoje)
  dt_hoje_cnes <- today(tzone = "America/Sao_Paulo")
  
  # Processa dados:
  
  message("Processando dados CNES...")
  
  # Deduplicação do CNES (regra de negócio
  
  # O CNES tem uma linha por estabelecimento, e a mesma organização aparece
  # em vários. Para o MOSC, cada CNPJ aparece uma única vez. O arquivo não
  # tem datas, então não há critério de data para escolher a linha.
  
  # Estabelecimentos desabilitados (CO_MOTIVO_DESAB preenchido) não entram
  n_cnes_total <- nrow(dados_cnes)
  n_cnes_desab <- sum(str_squish(coalesce(dados_cnes$CO_MOTIVO_DESAB, "")) 
                      != "")
  
  # Parâmetro: naturezas jurídicas de direito privado sem fins lucrativos
  # (códigos separados por '|' em CamposAtualizacao.csv)
  natjur_nao_lucrativo <- CamposAtualizacao %>% 
    filter(campos == "natjur_nao_lucarivo") %>% 
    pull(nomes) %>% 
    str_split("\\|") %>% 
    unlist()
  
  assert_that(
    length(natjur_nao_lucrativo) > 0,
    msg = "Parâmetro natjur_nao_lucarivo ausente em CamposAtualizacao.csv"
  )
  
  cnes_data_raw <- dados_cnes %>% 
    select(NU_CNPJ, NU_CNPJ_MANTENEDORA, CO_MOTIVO_DESAB, CO_NATUREZA_JUR) %>% 
    filter(str_squish(coalesce(CO_MOTIVO_DESAB, "")) == "") %>% 
    mutate(
      # Padroniza o CNPJ: só dígitos, 14 caracteres (zeros à esquerda)
      across(c(NU_CNPJ, NU_CNPJ_MANTENEDORA), 
             ~ str_remove_all(.x, "\\D")),
      across(c(NU_CNPJ, NU_CNPJ_MANTENEDORA), 
             ~ if_else(str_length(.x) > 0, 
                       str_pad(.x, width = 14, side = "left", pad = "0"),
                       NA_character_)),
      
      # Natureza jurídica do estabelecimento (código de 4 dígitos)
      CO_NATUREZA_JUR = str_squish(CO_NATUREZA_JUR)
    )
  
  # CNPJs válidos (14 dígitos e dígitos verificadores corretos). A validação
  # é feita só nos valores distintos, pois é lenta
  cnpjs_cnes <- unique(c(cnes_data_raw$NU_CNPJ, 
                         cnes_data_raw$NU_CNPJ_MANTENEDORA))
  cnpjs_cnes <- cnpjs_cnes[!is.na(cnpjs_cnes)]
  cnpjs_validos_cnes <- cnpjs_cnes[cnpj_valido_salic(cnpjs_cnes)]
  
  cnes_data_raw <- cnes_data_raw %>% 
    mutate(
      bo_cnpj_proprio = NU_CNPJ %in% cnpjs_validos_cnes,
      
      # Um CNPJ por estabelecimento: o do estabelecimento tem prioridade; o
      # da mantenedora só vale se o do estabelecimento estiver ausente ou
      # for inválido. Não há filtro por id_osc (todos são considerados OSC).
      cd_identificador_osc = case_when(
        bo_cnpj_proprio ~ NU_CNPJ,
        NU_CNPJ_MANTENEDORA %in% cnpjs_validos_cnes ~ NU_CNPJ_MANTENEDORA,
        TRUE ~ NA_character_
      )
    ) %>% 
    # Descarta o estabelecimento sem nenhum CNPJ válido
    filter(!is.na(cd_identificador_osc)) %>% 
    # Natureza jurídica: só vale para o CNPJ próprio (a coluna descreve o
    # estabelecimento, não a mantenedora). Com CNPJ da mantenedora, o filtro
    # de direito privado sem fins lucrativos é feito no script seguinte
    filter(!bo_cnpj_proprio | CO_NATUREZA_JUR %in% natjur_nao_lucrativo) %>% 
    # Deixa uma linha por CNPJ
    distinct(cd_identificador_osc)
  
  # Checagem: contagens e nenhum CNPJ repetido
  message(glue(
    "CNES: {n_cnes_total} estabelecimentos no arquivo, {n_cnes_desab} ",
    "desabilitados removidos e {nrow(cnes_data_raw)} CNPJs distintos"
  ))
  
  assert_that(
    !anyDuplicated(cnes_data_raw$cd_identificador_osc),
    msg = "CNES: ainda há CNPJ repetido após a deduplicação"
  )
  
  # Data de início do certificado (REGRA PROVISÓRIA, a ser rediscutida
  # internamente): o CNES não traz datas, pois é um cadastro e não um
  # certificado. Na primeira vez que a OSC aparece, ou quando volta depois de
  # ter saído do cadastro, vale a data da carga (hoje). Se a linha continua
  # aberta no banco, mantém-se a data que já está lá (retoma_linha_aberta).
  
  # Arruma os dados (mesmo formato do cneas_data_tidy)
  cnes_data_tidy <- cnes_data_raw %>% 
    # Recupera o id_osc (NA se a organização ainda não existir no MOSC)
    left_join(idControl, by = "cd_identificador_osc") %>% 
    mutate(
      id_certificado = NA_integer_,
      cd_certificado = 10,
      dt_inicio_certificado = dt_hoje_cnes,
      dt_fim_certificado = as.Date(NA),
      bo_oficial = TRUE,
      # CNES é nacional: UF e município só valem para certificados locais
      cd_municipio = NA_integer_,
      cd_uf = NA_integer_,
      bo_certificado_ativo = TRUE,
      dt_status_certificado = dt_hoje_cnes,
      dt_dados_certificado = as_date(dt_att_cnes),
      
      ft_certificado = "Dados Abertos/CNES",
      ft_inicio_certificado = "Dados Abertos/CNES",
      ft_fim_certificado = "Dados Abertos/CNES",
      ft_municipio = "Dados Abertos/CNES",
      ft_uf = "Dados Abertos/CNES"
    ) %>% 
    select(
      id_certificado,
      id_osc,
      cd_identificador_osc,
      cd_certificado,
      ft_certificado,
      dt_inicio_certificado,
      ft_inicio_certificado,
      dt_fim_certificado,
      ft_fim_certificado,
      bo_oficial,
      cd_municipio,
      cd_uf,
      ft_municipio,
      ft_uf,
      bo_certificado_ativo,
      dt_status_certificado,
      dt_dados_certificado
    )
  
  # Certificados CNES perdidos 
  
  # Certificados CNES (cd 10) ainda ativos no MOSC e ausentes no novo
  # carregamento: são encerrados na data de referência dos dados (hoje).
  cnes_ativos_old <- tb_certificado_old %>% 
    filter(
      cd_certificado == 10,
      is.na(dt_fim_certificado),
      !(bo_certificado_ativo %in% FALSE)
    )
  
  # Regra (cadastro): fim = data da carga em que deixou de constar
  cnes_perdidos <- cnes_ativos_old %>% 
    filter(!cd_identificador_osc %in% 
             cnes_data_tidy$cd_identificador_osc) %>% 
    mutate(
      bo_certificado_ativo = FALSE,
      dt_fim_certificado = dt_hoje_cnes
    ) %>% 
    select(all_of(names(cnes_data_tidy)))
  
  # Checagem: quantas organizações perderam o certificado CNES
  message(glue(
    "CNES: {n_distinct(cnes_perdidos$id_osc)} organizações perderam o ",
    "certificado (de {n_distinct(cnes_ativos_old$id_osc)} ativas no MOSC)"
  ))
  
  cnes_data_tidy <- bind_rows(cnes_data_tidy, cnes_perdidos)
  
  # Chave de identificação ('id_certificado')
  
  assert_that(
    nrow(distinct(cnes_data_tidy, cd_identificador_osc,
                  cd_certificado)) == nrow(cnes_data_tidy),
    msg = "CNES: CNPJ repetido antes de criar o id_certificado"
  )
  
  # Cadastro: se a organização tem linha aberta no banco, a linha continua
  # (mesmo id e início). Sem linha aberta (nova, ou que voltou depois de
  # encerrada), é período novo: início hoje e id novo (máximo + 1).
  assert_that(
    tipo_certificado(10, dc_certificado) == "Cadastro",
    msg = "CNES (cd 10) não está classificado como cadastro"
  )
  
  cnes_data_tidy <- cnes_data_tidy %>% 
    retoma_linha_aberta(tb_certificado_old, cd = 10) %>% 
    atribui_novos_ids(
      c(id_max_certificado_old, tb_certificado[["id_certificado"]])
    ) %>% 
    select(id_certificado, everything())
  
  # Insere dados novos dos certificados
  tb_certificado <- bind_rows(tb_certificado, cnes_data_tidy)
  
  # Checagem: id_certificado completo e único em todo o tb_certificado
  assert_that(
    !anyNA(tb_certificado$id_certificado),
    !anyDuplicated(tb_certificado$id_certificado),
    msg = "id_certificado com NA ou duplicado após inserir o CNES"
  )
  
  # Limpa Memória
  rm(CamposAtualizacao, referer_cnes, url_pagina_cnes, dados_cnes, 
     dt_hoje_cnes, n_cnes_total, n_cnes_desab, cnes_data_raw, 
     cnes_data_tidy, cnes_ativos_old, cnes_perdidos,
     natjur_nao_lucrativo, cnpjs_cnes, cnpjs_validos_cnes)

  rm(url_cnes, path_destino, json_cnes, con_cnes, dt_att_cnes)
  gc()
  
  
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  ## CEBAS - Educação ####
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  
  #> TIPO: certificado. NÃO IMPLEMENTADO: aguarda a divulgação dos dados.
  #> Ao implementar, seguir as regras de certificado do CEBAS-Saúde (fim = fim
  #> da vigência legal; RENOVAÇÃO edita o fim; CONCESSÃO cria linha).

  # TODO : colocar os dados quando eles forem divulgados.
  
  #> Parece que o MEC está atrasado na divulgação desses dados, ver na central
  #> de dados abertos da CGU:
  # https://centralpaineis.cgu.gov.br/visualizar/dadosabertos
  
  # Links interessantes:
  #> https://dados.gov.br/dados/organizacoes/visualizar/ministerio-da-educacao
  #> https://www.gov.br/mec/pt-br/acesso-a-informacao/dados-abertos
  #> https://www.gov.br/mec/pt-br/cebas
  
  
  
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  ## CEBAS - Saúde ####
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  
  #> TIPO: certificado (cd 3). Fim = data final da vigência legal.
  #>
  #> FONTE: SISCEBAS, Ministério da Saúde (download manual):
  #> https://siscebas.saude.gov.br/siscebas/consulta-publica-por-cnpj
  #> Arquivo com "cebas" e "saude" no nome, em input_files_next/ (xls, xlsx
  #> ou csv). Ao final, é movido para input_files/ da atualização.
  # TODO : verificar se a base irá para o portal de dados abertos da saúde.
  #>
  #> ESTRUTURA DO ARQUIVO: uma linha por CNPJ. Colunas renomeadas por
  #> ConversaoCamposImport.csv (tabela 'cebas_saude'): CNPJ, CEBAS (SIM/NÃO),
  #> ASSUNTO (RENOVAÇÃO/CONCESSÃO), data de publicação (vira
  #> dt_inicio_certificado), início da vigência, fim da vigência e DATA
  #> ATUALIZAÇÃO. Datas em dd/mm/aaaa; "-" = ausente.
  #>
  #> REGRAS DESTA FONTE
  #> - Ativo: CEBAS = "SIM", início da vigência <= hoje e fim da vigência >=
  #>   hoje. Data ausente = não ativo.
  #> - Vencido que está no arquivo e não no banco: entra como linha histórica
  #>   (bo_certificado_ativo = FALSE), com início e fim.
  #> - "SIM" sem datas de vigência: dt_inicio_certificado = DATA DA
  #>   PUBLICAÇÃO. PENDENTE: o código atual descarta essas linhas (filtra por
  #>   vigência preenchida).
  #> - ASSUNTO = RENOVAÇÃO: edita o fim da linha existente (a de início mais
  #>   recente). ASSUNTO = CONCESSÃO: cria linha nova.
  #> - RENOVAÇÃO sem linha no banco: cria linha nova (o CNPJ entra mesmo sem
  #>   id_osc no MOSC).
  #> - CONCESSÃO sobreposta a linha antiga: PENDENTE (vai para
  #>   tb_cebas_saude_pendencias; nada é alterado). Hoje a pendência vale
  #>   para sobreposição com qualquer linha antiga.
  #> - CONCESSÃO com o mesmo fim de linha do banco: só atualiza o status.
  #> - Linhas antigas do cd 3 são atualizadas pela nova carga (status e
  #>   datas). As que eram ativas e deixaram de ser recebem
  #>   bo_certificado_ativo = FALSE (o fim não muda).
  #> - dt_dados_certificado: DATA ATUALIZAÇÃO (o código usa o máximo do
  #>   arquivo, igual para todas as linhas).
  #> - cd_municipio e cd_uf: NA (certificado federal; as colunas só valem
  #>   para certificados estaduais ou municipais).
  #> - ft_*: paste0("Ministério da Saúde/SISCEBAS/", codigo_presente_att).
  #>
  #> LÓGICA
  #> 1. Lê o arquivo (todas as colunas como texto) e padroniza nomes.
  #> 2. Padroniza CNPJ (14 dígitos), converte datas e calcula o status ativo.
  #> 3. Recupera o id_osc (idControl; NA se não existir) e fica só quem tem
  #>    vigência.
  #> 4. Classifica cada período: ativo, vencido ou outro (fora das regras).
  #> 5. Compara com o cd 3 já tratado de tb_certificado_old e define a ação:
  #>    edita fim | atualiza status | nova | pendência.
  #> 6. Linhas do banco não tocadas e ainda ativas são encerradas.
  #> 7. Atribui id (máximo + 1) às novas e acrescenta tudo a tb_certificado.
  
  if( any(
    str_detect(tolower(input_files), "cebas") &
    str_detect(tolower(input_files), "saude")
  ) ) {
    
    # Le o arquivo de dados:
    cebas_saude_input_file <- input_files |> 
      str_subset(regex("cebas", ignore_case = TRUE)) |> 
      str_subset(regex("saude", ignore_case = TRUE)) %>%
      magrittr::extract2(1) %>%
      paste0("input_files_next/", .)
    
    cebas_saude_data_raw <- if( 
      str_detect(cebas_saude_input_file, "xlsx$|xlsm$|xls$") 
      ) {
      
      # Todas as colunas como texto (datas vêm como dd/mm/aaaa e "-")
      readxl::read_excel(cebas_saude_input_file, sheet = 1, 
                         col_types = "text")
      
    } else if(str_detect(cebas_saude_input_file, "csv$")) { 
      
      fread(cebas_saude_input_file, colClasses = "character")
      
    } else {
      stop("Formato do arquivo do CEBAS-Saúde desconhecido")
    }
    
    # Data de referência do processamento (para vigência do certificado)
    dt_hoje_cebas_saude <- today(tzone = "America/Sao_Paulo")
    
    # Código da fonte de dados CEBAS-Saúde
    FonteCEBASSaude <- paste0("Ministério da Saúde/SISCEBAS/", 
                              codigo_presente_att)
    
    
    # Padroniza nomes de variáveis:
    names(cebas_saude_data_raw) <- tolower(names(cebas_saude_data_raw))
    
    campos_cebas_saude <- ConversaoCamposImport |> 
      filter(tabela == "cebas_saude")
    
    for (i in seq_len(nrow(campos_cebas_saude))) {
      names(cebas_saude_data_raw)[
        str_detect(names(cebas_saude_data_raw), 
                   campos_cebas_saude$referencia_original[i])
      ] <- campos_cebas_saude$nome_padrao[i]
    }
    rm(i)
    
    assert_that(
      all(campos_cebas_saude$nome_padrao %in% names(cebas_saude_data_raw)),
      msg = "CEBAS-Saúde: colunas esperadas ausentes no arquivo"
    )
    
    rm(campos_cebas_saude)
    
    # Arruma os dados brutos
    n_linhas_cebas_saude <- nrow(cebas_saude_data_raw)
    
    cebas_saude_data_raw <- cebas_saude_data_raw %>% 
      mutate(
        # Padroniza o CNPJ: só dígitos, 14 caracteres (zeros à esquerda)
        cd_identificador_osc = str_remove_all(cd_identificador_osc, "\\D"),
        cd_identificador_osc = str_pad(cd_identificador_osc, 
                                       width = 14, 
                                       side = "left", 
                                       pad = "0"),
        
        # Datas: "-" (ausente) vira NA
        across(
          c(dt_inicio_certificado, dt_inicio_vigencia, 
            dt_fim_certificado, dt_atualizacao),
          ~ dmy(str_extract(.x, "\\d{2}/\\d{2}/\\d{4}"))
        ),
        
        # Certificado ativo (regra do MOSC): CEBAS = "SIM", vigência já
        # iniciada e data final da vigência ainda não passou. Data ausente
        # (NA) significa que não está ativo.
        bo_certificado_ativo = coalesce(
          str_to_upper(str_squish(tx_cebas)) == "SIM" &
            dt_inicio_vigencia <= dt_hoje_cebas_saude &
            dt_fim_certificado >= dt_hoje_cebas_saude, 
          FALSE)
      )
    
    # Checagem: linhas, CNPJs válidos (14 dígitos, não zerados) e duplicados
    n_cnpj_validos_cebas_saude <- sum(
      str_detect(cebas_saude_data_raw$cd_identificador_osc, "^\\d{14}$") &
        cebas_saude_data_raw$cd_identificador_osc != strrep("0", 14)
    )
    
    message(glue(
      "CEBAS-Saúde: {n_linhas_cebas_saude} linhas lidas, ",
      "{n_cnpj_validos_cebas_saude} CNPJs válidos, ",
      "{sum(duplicated(cebas_saude_data_raw$cd_identificador_osc))} ",
      "CNPJs duplicados e {sum(cebas_saude_data_raw$bo_certificado_ativo)} ",
      "certificados ativos"
    ))
    
    # O arquivo traz uma linha por CNPJ; não há deduplicação a fazer
    assert_that(
      !anyDuplicated(cebas_saude_data_raw$cd_identificador_osc),
      msg = "CEBAS-Saúde: há CNPJ repetido no arquivo"
    )
    
    # Data dos dados: coluna 'DATA ATUALIZAÇÃO' do arquivo
    dt_dados_certificado <- max(cebas_saude_data_raw$dt_atualizacao, 
                                na.rm = TRUE)
    
    assert_that(is.finite(dt_dados_certificado),
                msg = "CEBAS-Saúde: sem data de atualização no arquivo")
    
    rm(n_linhas_cebas_saude, n_cnpj_validos_cebas_saude)
    
    # O CEBAS-Saúde é certificado: a data de fim é a data final da vigência
    # legal (e não a data em que o CNPJ deixou de aparecer no arquivo)
    assert_that(
      tipo_certificado(3, dc_certificado) == "Certificado",
      msg = "CEBAS-Saúde (cd 3) não está classificado como certificado"
    )
    
    # Diferença entre datas, tratando NA (TRUE se só um dos lados é NA)
    dif_data <- function(a, b) coalesce(a != b, xor(is.na(a), is.na(b)))
    
    # Períodos de vigência do arquivo (um por CNPJ de OSC do MOSC). O início
    # é a data de publicação do ato e o fim, a data final da vigência.
    # ASSUNTO: RENOVAÇÃO prorroga o certificado (edita o fim da linha que já
    # existe); CONCESSÃO é um período novo (linha nova).
    cebas_saude_periodos <- cebas_saude_data_raw %>% 
      # Todos os CNPJs entram; id_osc fica NA se ainda não existir no MOSC
      left_join(idControl, by = "cd_identificador_osc") %>% 
      filter(!is.na(dt_inicio_vigencia), !is.na(dt_fim_certificado)) %>% 
      mutate(
        tx_assunto = case_when(
          str_detect(str_to_upper(tx_assunto), "RENOVA") ~ "RENOVAÇÃO",
          str_detect(str_to_upper(tx_assunto), "CONCESS") ~ "CONCESSÃO",
          TRUE ~ NA_character_
        ),
        # Vencidos entram como históricos (bo_certificado_ativo = FALSE)
        tx_situacao = case_when(
          bo_certificado_ativo ~ "ativo",
          dt_fim_certificado < dt_hoje_cebas_saude ~ "vencido",
          TRUE ~ "outro"
        )
      )
    
    assert_that(
      !anyDuplicated(na.omit(cebas_saude_periodos$id_osc)),
      msg = "CEBAS-Saúde: mais de um CNPJ com o mesmo id_osc no arquivo"
    )
    
    # Certificados já existentes no banco (cd 3), já tratados
    cebas_saude_old <- tb_certificado_old %>% 
      filter(cd_certificado == 3)
    
    # Linha mais recente de cada organização (alvo da prorrogação)
    cebas_saude_ultima <- cebas_saude_old %>% 
      arrange(desc(coalesce(dt_inicio_certificado, as.Date("0001-01-01"))), 
              id_certificado) %>% 
      distinct(id_osc, .keep_all = TRUE) %>% 
      select(id_osc, id_ultima = id_certificado)
    
    # Relação entre o período do arquivo e as linhas do banco: mesma data
    # final (o período já está no banco) ou sobreposição
    cebas_saude_cruza <- cebas_saude_periodos %>% 
      filter(tx_situacao != "outro", !is.na(tx_assunto)) %>% 
      select(id_osc, dt_ini_arq = dt_inicio_certificado, 
             dt_fim_arq = dt_fim_certificado) %>% 
      inner_join(
        select(cebas_saude_old, id_certificado, id_osc, 
               dt_inicio_certificado, dt_fim_certificado),
        by = "id_osc") %>% 
      mutate(
        igual = coalesce(dt_fim_certificado == dt_fim_arq, FALSE),
        sobrepoe = !igual & 
          coalesce(dt_fim_certificado, as.Date("9999-12-31")) > dt_ini_arq &
          dt_fim_arq > coalesce(dt_inicio_certificado, as.Date("0001-01-01"))
      ) %>% 
      group_by(id_osc) %>% 
      summarise(
        id_igual = suppressWarnings(min(id_certificado[igual])),
        tem_sobrepoe = any(sobrepoe),
        .groups = "drop"
      ) %>% 
      mutate(id_igual = as.integer(if_else(is.finite(id_igual), id_igual,
                                           NA_real_)))
    
    # Ação de cada período do arquivo
    cebas_saude_acoes <- cebas_saude_periodos %>% 
      filter(tx_situacao != "outro", !is.na(tx_assunto)) %>% 
      left_join(cebas_saude_ultima, by = "id_osc") %>% 
      left_join(cebas_saude_cruza, by = "id_osc") %>% 
      mutate(
        # Regra: RENOVAÇÃO edita fim; CONCESSÃO cria linha; sobreposta = pendente
        acao = case_when(
          tx_assunto == "RENOVAÇÃO" & !is.na(id_ultima) ~ "edita fim",
          tx_assunto == "RENOVAÇÃO" ~ "nova",
          !is.na(id_igual) ~ "atualiza status",
          coalesce(tem_sobrepoe, FALSE) ~ "pendência",
          TRUE ~ "nova"
        ),
        id_alvo = case_when(
          acao == "edita fim" ~ id_ultima,
          acao == "atualiza status" ~ id_igual,
          TRUE ~ NA_integer_
        )
      )
    
    # Pendências (não alteradas): CONCESSÃO sobreposta a linha antiga, e
    # períodos fora das regras (vigência futura sem CEBAS = SIM, ou
    # ASSUNTO desconhecido). Ficam em 'tb_cebas_saude_pendencias'.
    tb_cebas_saude_pendencias <- bind_rows(
      cebas_saude_acoes %>% 
        filter(acao == "pendência") %>% 
        mutate(tx_pendencia = "CONCESSÃO sobreposta a linha antiga"),
      cebas_saude_periodos %>% 
        filter(tx_situacao == "outro" | is.na(tx_assunto)) %>% 
        mutate(tx_pendencia = paste0(
          "período fora das regras (vigência futura sem CEBAS = SIM ",
          "ou assunto ignorado)"))
    ) %>% 
      left_join(
        select(cebas_saude_old, id_osc, id_certificado_banco = id_certificado,
               dt_inicio_banco = dt_inicio_certificado, 
               dt_fim_banco = dt_fim_certificado),
        by = "id_osc") %>% 
      select(id_osc, cd_identificador_osc, tx_pendencia, tx_assunto, tx_cebas,
             dt_publicacao = dt_inicio_certificado, dt_inicio_vigencia, 
             dt_fim_arquivo = dt_fim_certificado, id_certificado_banco, 
             dt_inicio_banco, dt_fim_banco)
    
    # Períodos novos (mesmo formato do cneas_data_tidy)
    cebas_saude_novas <- cebas_saude_acoes %>% 
      filter(acao == "nova") %>% 
      mutate(
        dt_dados_certificado = dt_dados_certificado,
        dt_status_certificado = as_date(definicoes$data_dados_referencia[[1]]),
        
        cd_certificado = 3,
        bo_oficial = TRUE,
        
        # Regra: fonte = Ministério da Saúde/SISCEBAS/<código da atualização>
        ft_certificado = FonteCEBASSaude,
        ft_inicio_certificado = FonteCEBASSaude,
        ft_fim_certificado = FonteCEBASSaude,
        ft_municipio = FonteCEBASSaude,
        ft_uf = FonteCEBASSaude,
        
        # Certificado federal: UF e município ficam em branco
        cd_municipio = NA_real_,
        cd_uf = NA_real_,
        id_certificado = NA_integer_
      ) %>% 
      select(
        id_certificado,
        id_osc,
        cd_identificador_osc,
        cd_certificado,
        ft_certificado,
        dt_inicio_certificado,
        ft_inicio_certificado,
        dt_fim_certificado,
        ft_fim_certificado,
        bo_oficial,
        cd_municipio,
        cd_uf,
        ft_municipio,
        ft_uf,
        bo_certificado_ativo,
        dt_status_certificado,
        dt_dados_certificado
      )
    
    # Linhas existentes que mudam: RENOVAÇÃO edita o fim da linha mais
    # recente (o início não muda); período já no banco só atualiza o status.
    # '.env$' é necessário porque tb_certificado_old também tem a coluna
    # dt_dados_certificado.
    cebas_saude_edita <- cebas_saude_old %>% 
      inner_join(
        cebas_saude_acoes %>% 
          filter(acao %in% c("edita fim", "atualiza status")) %>% 
          select(id_alvo, acao, dt_fim_arq = dt_fim_certificado, 
                 bo_arq = bo_certificado_ativo),
        by = c("id_certificado" = "id_alvo")) %>% 
      mutate(
        fim_mudou = acao == "edita fim" & 
          dif_data(dt_fim_arq, dt_fim_certificado),
        ft_fim_certificado = if_else(fim_mudou, FonteCEBASSaude, 
                                     ft_fim_certificado),
        dt_fim_certificado = if_else(acao == "edita fim", dt_fim_arq, 
                                     dt_fim_certificado),
        bo_certificado_ativo = bo_arq,
        dt_status_certificado = as_date(definicoes$data_dados_referencia[[1]]),
        dt_dados_certificado = .env$dt_dados_certificado
      )
    
    # Demais linhas do banco que ainda constavam como ativas: o período não
    # está ativo na nova carga, então deixam de ser ativas. As datas não
    # mudam. As organizações com pendência não são alteradas.
    cebas_saude_encerra <- cebas_saude_old %>% 
      filter(
        !id_certificado %in% cebas_saude_edita$id_certificado,
        !id_osc %in% filter(cebas_saude_acoes, acao == "pendência")$id_osc,
        !(bo_certificado_ativo %in% FALSE)
      ) %>% 
      mutate(
        bo_certificado_ativo = FALSE,
        dt_status_certificado = as_date(definicoes$data_dados_referencia[[1]]),
        dt_dados_certificado = .env$dt_dados_certificado
      )
    
    # Checagem: o que foi feito com o banco antigo e com o arquivo
    message(glue(
      "CEBAS-Saúde: {nrow(cebas_saude_periodos)} períodos de OSC no arquivo ",
      "(com vigência); {sum(cebas_saude_novas$bo_certificado_ativo)} novos ",
      "ativos e {sum(!cebas_saude_novas$bo_certificado_ativo)} novos ",
      "históricos; {sum(cebas_saude_edita$fim_mudou)} fins editados ",
      "(prorrogação); {sum(cebas_saude_edita$acao == 'atualiza status')} ",
      "períodos já no banco; {nrow(cebas_saude_encerra)} linhas do banco ",
      "deixaram de ser ativas; {nrow(tb_cebas_saude_pendencias)} pendências"
    ))
    
    cebas_saude_data_tidy <- bind_rows(
      cebas_saude_novas,
      select(cebas_saude_edita, all_of(names(cebas_saude_novas))),
      select(cebas_saude_encerra, all_of(names(cebas_saude_novas)))
    )
    
    rm(cebas_saude_old, cebas_saude_ultima, cebas_saude_cruza, 
       cebas_saude_acoes, cebas_saude_periodos, cebas_saude_novas, 
       cebas_saude_edita, cebas_saude_encerra, dif_data)
    
    
    # Chave de identificação ('id_certificado')
    
    # A organização pode ter vários períodos do certificado, então o id não
    # é resgatado pela chave id_osc + cd_certificado: as linhas que já
    # existem trazem o próprio id, e as novas recebem id novo (máximo + 1).
    cebas_saude_data_tidy <- cebas_saude_data_tidy %>% 
      atribui_novos_ids(
        c(id_max_certificado_old, tb_certificado[["id_certificado"]])
      ) %>% 
      select(id_certificado, everything())
    
    # Insere dados novos dos certificados
    tb_certificado <- bind_rows(tb_certificado, cebas_saude_data_tidy)
    
    # Checagem: id_certificado completo e único em todo o tb_certificado
    assert_that(
      !anyNA(tb_certificado$id_certificado),
      !anyDuplicated(tb_certificado$id_certificado),
      msg = "id_certificado com NA ou duplicado após inserir o CEBAS-Saúde"
    )
    
    message(glue(
      "CEBAS-Saúde: {nrow(cebas_saude_data_tidy)} registros incluídos em ",
      "tb_certificado"
    ))

    # Limpa Memória
    rm(cebas_saude_input_file, cebas_saude_data_raw, cebas_saude_data_tidy,
       dt_dados_certificado, dt_hoje_cebas_saude, FonteCEBASSaude)
    
  }
  
  
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  ## CEBAS - Assistência Social ####
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  
  #> TIPO: certificado. NÃO IMPLEMENTADO: portal de dados abertos bloqueado.
  #> Ao implementar, seguir as regras de certificado do CEBAS-Saúde (fim = fim
  #> da vigência legal; RENOVAÇÃO edita o fim; CONCESSÃO cria linha).

  # O portal de dados abertos está bloqueado:
  # TODO : usar os dados aqui quando os dados forem liberados.
  #> https://dados.gov.br/dados/conjuntos-dados/certificacao-de-entidades-beneficentes-de-assistencia-social---cebas
  #> https://www.gov.br/pt-br/servicos/certificar-se-como-entidade-beneficente-de-assistencia-social
  
  
  
  
  
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  ## SALIC - Ministério da Cultura ####
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  
  # Estou aqui !!!! ####
  
  # Dados e documentação:
  # https://dados.cultura.gov.br/dataset/incentivos-da-lei-rouanet 
  # https://api.salic.cultura.gov.br/docs#proponentes
  
  #> TIPO: cadastro (cd 12). Fim = quando a OSC deixou de constar na carga.
  #>
  #> FONTE: API pública do SALIC (Lei Rouanet, Ministério da Cultura),
  #> endpoint 'proponentes' com tipo_pessoa = juridica. O download é feito
  #> pela função baixa_salic (generalFunctions/baixa_salic.R), que particiona
  #> a busca por UF, município e pares de dígitos do CNPJ. O resultado bruto
  #> fica em cache, em input_files/salic_raw.RDS da atualização: se o arquivo
  #> existe, não há novo download (apague-o para baixar de novo). Enquanto o
  #> download não termina, cada unidade concluída (UF, município, par de
  #> dígitos) é guardada em input_files/salic_parcial/ e uma nova execução
  #> continua de onde parou. Entre requisições há pausa aleatória de 3 a 6 s.
  #>
  #> ESTRUTURA DO RETORNO: lista com 'dados' (uma linha por proponente, com
  #> cgccpf, nome, responsavel, UF, municipio, total_captado e _links),
  #> 'reconciliacao', 'grafias_divergentes', 'falhas' e 'dt_download'. Usa só
  #> o cgccpf. Não tem datas.
  #>
  #> REGRAS DESTA FONTE
  #> - Só entra CNPJ completo (14 dígitos). A API classifica como jurídica
  #>   alguns CPFs mascarados: são descartados. Não se completa com zeros à
  #>   esquerda, para não transformar CPF em CNPJ.
  #> - CNPJ com dígito verificador inválido não entra (gera aviso).
  #> - Cada CNPJ de OSC aparece uma vez.
  #> - Início (REGRA PROVISÓRIA, a rediscutir; mesma do CNES): data da carga
  #>   (hoje), na primeira vez ou quando a OSC volta, pois não se sabe quando
  #>   a organização entrou no SALIC. Linha aberta no banco continua (mesmo id
  #>   e início).
  #> - Perdidos: cd 12 ativo no banco e ausente na carga recebe
  #>   bo_certificado_ativo = FALSE e fim = data da carga (hoje).
  #> - dt_dados_certificado: data do download dos dados.
  #> - cd_municipio e cd_uf: NA. ft_*: "Dados Abertos/SALIC".
  #>
  #> LÓGICA
  #> 1. Lê o cache em RDS ou baixa (baixa_salic) e confere campos esperados.
  #> 2. Padroniza o CNPJ e remove CPFs mascarados e CNPJs inválidos.
  #> 3. Mantém todos os CNPJs válidos, um CNPJ por linha.
  #> 4. Monta as linhas no formato de tb_certificado e acrescenta os perdidos.
  #> 5. retoma_linha_aberta e atribui_novos_ids definem o id_certificado.
  #> 6. Acrescenta a tb_certificado.
  
  # Função de download (cria 'baixa_salic'):
  source("src/generalFunctions/baixa_salic.R")
  
  # Parâmetros (os padrões da API ficam nos argumentos de baixa_salic):
  path_destino_salic <- paste0(diretorio_att, "input_files/salic_raw.RDS")
  dir_parcial_salic <- paste0(diretorio_att, "input_files/salic_parcial/")
  
  message("Obtendo dados do SALIC")
  
  # Evita baixar de novo arquivos já baixados nos testes de homologação:
  if( file.exists("input_files_next/salic_raw.RDS") ) {
    
    message("Aproveitando dados SALIC já baixados")
    
    file_input_next <- "input_files_next/salic_raw.RDS"
    
    if (definicoes$Banco_Atualização == "Homologação") {
      file.copy(from = file_input_next, 
                to = path_destino_salic)
    }
    
    if (definicoes$Banco_Atualização == "Produção") {
      file.rename(from = file_input_next, 
                  to = path_destino_salic)
    }
    
    rm(file_input_next)
  }
  
  # O resultado bruto fica guardado na pasta da atualização (cache): o
  # download completo leva muito tempo e só é refeito se o arquivo não existir
  if(file.exists(path_destino_salic)) {
  
    message("Carregando SALIC do cache (salic_raw.RDS)...")
  
    dados_salic_lista <- tryCatch(
      readRDS(path_destino_salic),
      error = function(e) {
        stop(glue("Falha ao ler o SALIC em {path_destino_salic} (arquivo ",
                  "corrompido? apague-o para baixar de novo): ",
                  "{conditionMessage(e)}"), call. = FALSE)
      }
    )
  
    # Cache incompleto (não deveria existir): não pode ser usado
    if(length(dados_salic_lista$falhas) > 0) {
      stop(glue("O cache do SALIC tem partições com falha ",
                "({paste(dados_salic_lista$falhas, collapse = '; ')}). ",
                "Apague {path_destino_salic} para baixar de novo."),
           call. = FALSE)
    }
    
  } else {
  
    message("Baixando dados do SALIC (demorado)...")
  
    dados_salic_lista <- tryCatch(
      baixa_salic(dir_cache = dir_parcial_salic),
      error = function(e) {
        stop(glue("Falha no download do SALIC: {conditionMessage(e)}"),
             call. = FALSE)
      }
    )
  
    # Download incompleto (partições com falha mesmo após as retentativas):
    # não grava o cache e interrompe, pois uma carga incompleta faria as OSCs
    # ausentes serem encerradas como 'perdidas' em tb_certificado
    if(length(dados_salic_lista$falhas) > 0) {
      stop(glue("Download do SALIC incompleto, partições com falha: ",
                "{paste(dados_salic_lista$falhas, collapse = '; ')}. ",
                "O cache final não foi gravado; execute de novo (o que já ",
                "foi baixado é reaproveitado)."), call. = FALSE)
    }
    
    # Só grava depois de o download terminar, para não deixar cache parcial
    saveRDS(dados_salic_lista, path_destino_salic)
  
    # Download completo e salvo: o cache de retomada não é mais necessário
    unlink(dir_parcial_salic, recursive = TRUE)
  
  }
  
  assert_that(
    is.list(dados_salic_lista),
    nrow(dados_salic_lista$dados) > 0,
    all(c("cgccpf", "UF", "municipio") %in% names(dados_salic_lista$dados)),
    msg = "O SALIC está vazio ou sem os campos esperados"
  )
  
  # Avisos do download (a diferença com o total da API e as partições que
  # falharam já geram 'warning' dentro de baixa_salic)
  if(nrow(dados_salic_lista$grafias_divergentes) > 0) message(glue(
    "SALIC: {nrow(dados_salic_lista$grafias_divergentes)} grafias de ",
    "município não reconhecidas (ver 'tb_grafias_alt' em baixa_salic)"
  ))
  
  # Data de referência dos dados: o SALIC é uma API atualizada
  # constantemente, então vale a data do download (hoje)
  dt_att_salic <- as_date(dados_salic_lista$dt_download,
                          tz = "America/Sao_Paulo")
  dt_hoje_salic <- today(tzone = "America/Sao_Paulo")
  
  
  # Processa dados:
  
  message("Processando dados SALIC...")
  
  # Padronização e filtros (regra de negócio)
  
  # Cada proponente tem um CNPJ (cgccpf). O CPF mascarado que a API
  # classifica como jurídica não tem 14 dígitos e sai aqui.
  n_salic_total <- nrow(dados_salic_lista$dados)
  
  salic_cnpj <- dados_salic_lista$dados %>%
    transmute(
      # Padroniza o CNPJ: só dígitos (sem completar com zeros à esquerda)
      cd_identificador_osc = str_remove_all(cgccpf, "\\D")
    ) %>%
    filter(str_detect(cd_identificador_osc, "^\\d{14}$")) %>%
    distinct(cd_identificador_osc)
  
  n_salic_cnpj <- nrow(salic_cnpj)
  
  # CNPJs com dígito verificador inválido: avisa e deixa de fora
  salic_cnpj <- salic_cnpj %>%
    mutate(bo_cnpj_valido = cnpj_valido_salic(cd_identificador_osc))
  
  n_salic_invalidos <- sum(!salic_cnpj$bo_cnpj_valido)
  
  if(n_salic_invalidos > 0) warning(glue(
    "SALIC: {n_salic_invalidos} CNPJ(s) com dígito verificador inválido ",
    "ficaram de fora"
  ))
  
  salic_data_raw <- salic_cnpj %>%
    filter(bo_cnpj_valido) %>%
    # Deixa uma linha por CNPJ (sem filtro por id_osc)
    distinct(cd_identificador_osc)
  
  # Checagem: contagens e nenhum CNPJ repetido
  message(glue(
    "SALIC: {n_salic_total} proponentes no arquivo, {n_salic_cnpj} com ",
    "CNPJ completo, {n_salic_invalidos} com dígito verificador inválido e ",
    "{nrow(salic_data_raw)} CNPJs distintos"
  ))
  
  assert_that(
    !anyDuplicated(salic_data_raw$cd_identificador_osc),
    msg = "SALIC: ainda há CNPJ repetido após a deduplicação"
  )
  
  # Data de início do cadastro (REGRA PROVISÓRIA, a ser rediscutida
  # internamente, igual à do CNES): o SALIC não informa desde quando a
  # organização é proponente. Na primeira vez que a OSC aparece, ou quando
  # volta depois de ter saído do cadastro, vale a data da carga (hoje). Se a
  # linha continua aberta no banco, mantém-se a data que já está lá
  # (retoma_linha_aberta).
  
  # Arruma os dados (mesmo formato do cnes_data_tidy)
  salic_data_tidy <- salic_data_raw %>%
    # Recupera o id_osc (NA se a organização ainda não existir no MOSC)
    left_join(idControl, by = "cd_identificador_osc") %>%
    mutate(
      id_certificado = NA_integer_,
      cd_certificado = 12,
      dt_inicio_certificado = dt_hoje_salic,
      dt_fim_certificado = as.Date(NA),
      bo_oficial = TRUE,
      # SALIC é nacional: UF e município só valem para certificados locais
      cd_municipio = NA_integer_,
      cd_uf = NA_integer_,
      bo_certificado_ativo = TRUE,
      dt_status_certificado = dt_hoje_salic,
      dt_dados_certificado = dt_att_salic,
  
      ft_certificado = "Dados Abertos/SALIC",
      ft_inicio_certificado = "Dados Abertos/SALIC",
      ft_fim_certificado = "Dados Abertos/SALIC",
      ft_municipio = "Dados Abertos/SALIC",
      ft_uf = "Dados Abertos/SALIC"
    ) %>%
    select(
      id_certificado,
      id_osc,
      cd_identificador_osc,
      cd_certificado,
      ft_certificado,
      dt_inicio_certificado,
      ft_inicio_certificado,
      dt_fim_certificado,
      ft_fim_certificado,
      bo_oficial,
      cd_municipio,
      cd_uf,
      ft_municipio,
      ft_uf,
      bo_certificado_ativo,
      dt_status_certificado,
      dt_dados_certificado
    )
  
  # Cadastros SALIC perdidos
  
  # Cadastros SALIC (cd 12) ainda ativos no MOSC e ausentes no novo
  # carregamento: são encerrados na data de referência dos dados (hoje).
  salic_ativos_old <- tb_certificado_old %>%
    filter(
      cd_certificado == 12,
      is.na(dt_fim_certificado),
      !(bo_certificado_ativo %in% FALSE)
    )
  
  # Regra (cadastro): fim = data da carga em que deixou de constar
  salic_perdidos <- salic_ativos_old %>%
    filter(!cd_identificador_osc %in% 
             salic_data_tidy$cd_identificador_osc) %>%
    mutate(
      bo_certificado_ativo = FALSE,
      dt_fim_certificado = dt_hoje_salic
    ) %>%
    select(all_of(names(salic_data_tidy)))
  
  # Checagem: quantas organizações perderam o cadastro SALIC
  message(glue(
    "SALIC: {n_distinct(salic_perdidos$id_osc)} organizações perderam o ",
    "cadastro (de {n_distinct(salic_ativos_old$id_osc)} ativas no MOSC)"
  ))
  
  salic_data_tidy <- bind_rows(salic_data_tidy, salic_perdidos)
  
  # Chave de identificação ('id_certificado')
  
  assert_that(
    nrow(distinct(salic_data_tidy, cd_identificador_osc,
                  cd_certificado)) == nrow(salic_data_tidy),
    msg = "SALIC: CNPJ repetido antes de criar o id_certificado"
  )
  
  # Cadastro: se a organização tem linha aberta no banco, a linha continua
  # (mesmo id e início). Sem linha aberta (nova, ou que voltou depois de
  # encerrada), é período novo: início hoje e id novo (máximo + 1).
  assert_that(
    tipo_certificado(12, dc_certificado) == "Cadastro",
    msg = "SALIC (cd 12) não está classificado como cadastro"
  )
  
  salic_data_tidy <- salic_data_tidy %>%
    retoma_linha_aberta(tb_certificado_old, cd = 12) %>%
    atribui_novos_ids(
      c(id_max_certificado_old, tb_certificado[["id_certificado"]])
    ) %>%
    select(id_certificado, everything())
  
  # Insere dados novos dos cadastros
  tb_certificado <- bind_rows(tb_certificado, salic_data_tidy)
  
  # Checagem: id_certificado completo e único em todo o tb_certificado
  assert_that(
    !anyNA(tb_certificado$id_certificado),
    !anyDuplicated(tb_certificado$id_certificado),
    msg = "id_certificado com NA ou duplicado após inserir o SALIC"
  )
  
  # Limpa Memória
  rm(dados_salic_lista, path_destino_salic, dt_att_salic, dt_hoje_salic,
     cnpj_valido_salic, n_salic_total, n_salic_cnpj, n_salic_invalidos,
     salic_cnpj, salic_data_raw, salic_data_tidy, salic_ativos_old,
     salic_perdidos, baixa_salic, dir_parcial_salic)
  gc()
  
  
  
  
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  ## OSCIP ####
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  
  #> TIPO: certificado (cd 4, 'OSCIP'). Cada linha de tb_certificado é um
  #> período contínuo de qualificação como OSCIP.
  #>
  #> FONTES: planilhas originais do Ministério da Justiça (MJ), em
  #> input_files_next/ (xls ou xlsx com 'oscip' no nome; não são alteradas;
  #> o script só copia para input_files/ da atualização):
  #> - 'Qualificações': ganho do certificado (uma aba por mês);
  #> - 'Perdas' e 'Cancelamentos': perda do certificado (uma aba por mês).
  #> Cada aba tem a tabela NOME, CNPJ, Estado, Data, em linhas e colunas
  #> que mudam de aba para aba; a aba 'Dados' (totais) é ignorada. O tipo do
  #> evento vem do nome do arquivo. Os eventos de 2023 e 2024 vêm do
  #> consolidado de 2026-03 (colunas Nome;CNPJ;Estado;Data;Acao), pois as
  #> planilhas originais desses anos não estão mais disponíveis.
  #>
  #> REGRAS DESTA FONTE
  #> - Estrutura única: um evento (CNPJ, ganho ou perda, data) por linha.
  #>   Eventos repetidos entre arquivos e consolidado ficam uma vez.
  #> - CNPJ: só dígitos; 13 dígitos é completado com zero à esquerda (perda
  #>   do zero na planilha). Dígito verificador inválido vai para pendências.
  #> - Data: aceita número serial do Excel, dd/mm/aaaa e dd/mmaaaa. Data
  #>   posterior ao último ano dos arquivos é tratada como erro de digitação
  #>   de ano (menos 1 ano, com aviso); se continuar inválida, pendência.
  #> - Períodos: os eventos novos são combinados com os eventos de cd 4 de
  #>   tb_certificado_old e percorridos em ordem de data. Ganho abre período
  #>   e perda fecha. Ganho depois de perda abre novo período (descontinuidade).
  #> - Período do banco aberto e perda nova: edita o fim da linha existente.
  #> - Evento que já consta no banco (mesmo CNPJ, tipo e data) é ignorado.
  #> - PENDÊNCIAS (nada é criado ou alterado): perda sem ganho anterior,
  #>   perda repetida, ganho com período aberto (no banco ou nos dados),
  #>   CNPJ inválido e data inválida. Saída: tb_oscip_pendencias.
  #> - A fonte só traz eventos: OSCIP ausente nos arquivos NÃO é encerrada.
  #> - ft_*: 'OSCIP/MJ/<código da atualização>'. cd_municipio e cd_uf: NA.
  #> - bo_certificado_ativo: TRUE se o período está aberto.
  #> - dt_dados_certificado: data do evento mais recente das planilhas.
  
  # Planilhas OSCIP (xls ou xlsx) em input_files_next/
  oscip_arquivos <- input_files |> 
    str_subset(regex("oscip", ignore_case = TRUE)) |> 
    str_subset(regex("\\.xlsx?$", ignore_case = TRUE))
  
  if( length(oscip_arquivos) > 0 ) {
    
    message("Processando dados OSCIP...")
    
    # Consolidado de 2026-03 (eventos de 2023 e 2024)
    path_oscip_consol <- paste0(
      "development_zone/2026-03 Atualização de Certificados/",
      "input_files_next/tb_certificado_OSCIP.csv"
    )
    
    assert_that(
      file.exists(path_oscip_consol),
      msg = glue("Consolidado das OSCIPs não encontrado: ",
                 "{path_oscip_consol}")
    )
    
    # Cód. 4 é a OSCIP em syst.dc_certificado
    assert_that(
      identical(dc_certificado$tx_nome_certificado[
        match(4, dc_certificado$cd_certificado)], "OSCIP"),
      tipo_certificado(4, dc_certificado) == "Certificado",
      msg = "cd_certificado 4 não é o certificado OSCIP"
    )
    
    # Fonte dos dados e datas de referência
    FonteOSCIP <- paste0("OSCIP/MJ/", codigo_presente_att)
    dt_status_oscip <- as_date(definicoes$data_dados_referencia[[1]])
    
    
    # Funções auxiliares ####
    
    # Data: número serial do Excel, dd/mm/aaaa ou dd/mmaaaa (sem a barra)
    oscip_converte_data <- function(x) {
      x <- str_squish(x) |> 
        str_replace("^(\\d{2})/(\\d{2})(\\d{4})$", "\\1/\\2/\\3")
      num <- suppressWarnings(as.numeric(x))
      d_num <- as.Date(ifelse(!is.na(num) & num > 20000 & num < 80000,
                              num, NA_real_), origin = "1899-12-30")
      d_txt <- suppressWarnings(as.Date(x, format = "%d/%m/%Y"))
      resultado <- coalesce(d_num, d_txt)
      return(resultado)
      rm(x, num, d_num, d_txt, resultado)
    }
    
    # CNPJ válido pelos dois dígitos verificadores (módulo 11)
    oscip_cnpj_valido <- function(x) {
      pesos1 <- c(5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2)
      pesos2 <- c(6, pesos1)
      resultado <- map_lgl(x, function(cnpj) {
        if(is.na(cnpj) || !str_detect(cnpj, "^\\d{14}$")) return(FALSE)
        d <- as.integer(str_split_fixed(cnpj, "", 14))
        if(length(unique(d)) == 1) return(FALSE)
        r1 <- sum(d[1:12] * pesos1) %% 11
        r2 <- sum(d[1:13] * pesos2) %% 11
        ok <- d[13] == ifelse(r1 < 2, 0, 11 - r1) &&
          d[14] == ifelse(r2 < 2, 0, 11 - r2)
        rm(d, r1, r2)
        return(ok)
      })
      return(resultado)
      rm(pesos1, pesos2, resultado, x)
    }
    
    # Lê uma aba: acha a linha do cabeçalho (NOME, CNPJ, Estado, Data) e
    # devolve as linhas abaixo. Aba sem essa tabela (ex.: 'Dados') dá NULL.
    oscip_le_aba <- function(caminho, aba) {
      m <- suppressMessages(
        read_excel(caminho, sheet = aba, col_names = FALSE,
                   col_types = "text")
      ) |> as.matrix()
      if(length(m) == 0) return(NULL)
      cab <- matrix(str_to_upper(str_squish(m)), nrow = nrow(m))
      pos <- which(cab == "CNPJ", arr.ind = TRUE)
      if(nrow(pos) == 0 || pos[1, 1] == nrow(m)) return(NULL)
      lin <- pos[1, 1]
      cols <- map_int(c("NOME", "CNPJ", "ESTADO", "DATA"),
                      \(k) match(k, cab[lin, ]))
      assert_that(
        !anyNA(cols),
        msg = glue("OSCIP: cabeçalho sem NOME, CNPJ, Estado e Data em ",
                   "{basename(caminho)}, aba {aba}")
      )
      d <- tibble(
        tx_nome = m[(lin + 1):nrow(m), cols[1]],
        cnpj_raw = m[(lin + 1):nrow(m), cols[2]],
        data_raw = m[(lin + 1):nrow(m), cols[4]]
      ) |> 
        # Linhas só com a numeração (1, 2, 3...) não têm dado algum
        filter(!(is.na(tx_nome) & is.na(cnpj_raw) & is.na(data_raw)))
      return(d)
      rm(m, cab, pos, lin, cols, d)
    }
    
    # Percorre os eventos de UM CNPJ em ordem de data e monta os períodos.
    # Entrada: tp_evento, dt_evento, dt_ordem, origem ('banco' ou 'novo') e
    # id_certificado (só nos eventos do banco). Devolve 'periodos' (um por
    # período contínuo) e 'pendencias' (eventos novos que não se encaixam).
    oscip_reconstroi_periodos <- function(eventos) {
      
      # Mesma data: ganho antes de perda, e evento do banco antes do novo
      eventos <- eventos |> arrange(dt_ordem, tp_evento, origem)
      cnpj <- eventos$cd_identificador_osc[1]
      periodos <- list()
      pendencias <- list()
      aberto <- NULL
      viu_periodo <- FALSE
      
      for(i in seq_len(nrow(eventos))) {
        ev <- eventos[i, ]
        
        if(ev$tp_evento == "ganho") {
          
          if(!is.null(aberto)) {
            if(ev$origem == "novo") {
              # Ganho novo com período aberto: pendência
              pendencias[[length(pendencias) + 1]] <- ev |> 
                mutate(tx_motivo = "ganho com período aberto",
                       id_certificado_ref = aberto$id_certificado)
              next
            } else if(aberto$origem_ini == "banco") {
              next
            }
            # Ganho novo anterior a período do banco: o banco prevalece
            pendencias[[length(pendencias) + 1]] <- aberto$ev |> 
              mutate(tx_motivo = "ganho anterior a período já no banco",
                     id_certificado_ref = ev$id_certificado)
          }
          aberto <- list(id_certificado = ev$id_certificado,
                         dt_inicio = ev$dt_evento,
                         origem_ini = ev$origem, ev = ev)
          
        } else {
          
          if(is.null(aberto)) {
            if(ev$origem == "novo") {
              pendencias[[length(pendencias) + 1]] <- ev |> 
                mutate(tx_motivo = if(viu_periodo) {
                  "perda repetida, sem período aberto"
                } else "perda sem ganho anterior",
                id_certificado_ref = NA_integer_)
            }
            next
          }
          
          periodos[[length(periodos) + 1]] <- tibble(
            cd_identificador_osc = cnpj,
            id_certificado = aberto$id_certificado,
            dt_inicio_certificado = aberto$dt_inicio,
            dt_fim_certificado = ev$dt_evento,
            origem_ini = aberto$origem_ini,
            origem_fim = ev$origem
          )
          aberto <- NULL
          viu_periodo <- TRUE
        }
      }
      
      # Período ainda aberto no fim da linha do tempo
      if(!is.null(aberto)) {
        periodos[[length(periodos) + 1]] <- tibble(
          cd_identificador_osc = cnpj,
          id_certificado = aberto$id_certificado,
          dt_inicio_certificado = aberto$dt_inicio,
          dt_fim_certificado = as.Date(NA),
          origem_ini = aberto$origem_ini,
          origem_fim = NA_character_
        )
      }
      
      resultado <- list(periodos = bind_rows(periodos),
                        pendencias = bind_rows(pendencias))
      return(resultado)
      rm(eventos, cnpj, periodos, pendencias, aberto, viu_periodo, i, ev,
         resultado)
    }
    
    
    # Lê os eventos das planilhas e do consolidado ####
    
    # Planilhas: o tipo do evento vem do nome do arquivo
    oscip_eventos_xls <- map_dfr(oscip_arquivos, function(arq) {
      tp <- case_when(
        str_detect(arq, regex("qualifica", ignore_case = TRUE)) ~ "ganho",
        str_detect(arq, regex("cancel|perda", ignore_case = TRUE)) ~ "perda"
      )
      assert_that(
        !is.na(tp),
        msg = glue("OSCIP: não identifiquei se '{arq}' traz ganhos ",
                   "(qualificações) ou perdas (perdas, cancelamentos)")
      )
      caminho <- paste0("input_files_next/", arq)
      abas <- excel_sheets(caminho)
      resultado <- map_dfr(seq_along(abas), function(i) {
        d <- oscip_le_aba(caminho, i)
        if(is.null(d)) return(NULL)
        d |> mutate(tp_evento = tp,
                    tx_origem = paste0(arq, " [", str_squish(abas[i]), "]"))
      })
      return(resultado)
      rm(tp, caminho, abas, resultado)
    })
    
    assert_that(nrow(oscip_eventos_xls) > 0,
                msg = "OSCIP: nenhum evento nas planilhas")
    
    # Consolidado: Nome;CNPJ;Estado;Data;Acao
    oscip_eventos_consol <- data.table::fread(
      path_oscip_consol, sep = ";", encoding = "Latin-1",
      colClasses = "character"
    ) |> as_tibble()
    
    assert_that(ncol(oscip_eventos_consol) >= 5,
                msg = "OSCIP: consolidado sem as 5 colunas esperadas")
    
    names(oscip_eventos_consol)[1:5] <- c("tx_nome", "cnpj_raw", "uf",
                                          "data_raw", "acao")
    
    oscip_eventos_consol <- oscip_eventos_consol |> 
      mutate(
        tp_evento = case_when(
          str_detect(str_to_lower(acao), "^qualif") ~ "ganho",
          str_detect(str_to_lower(acao), "^(cancel|perda)") ~ "perda"
        ),
        tx_origem = "consolidado 2026-03"
      )
    
    assert_that(!anyNA(oscip_eventos_consol$tp_evento),
                msg = "OSCIP: consolidado com ação não reconhecida")
    
    
    # Padroniza CNPJ e data ####
    
    # Último dia do último ano citado no nome dos arquivos
    oscip_anos <- oscip_arquivos |> 
      str_extract_all("\\d{4}") |> 
      unlist() |> 
      as.integer()
    
    dt_limite_oscip <- if(length(oscip_anos) > 0) {
      as.Date(paste0(max(oscip_anos), "-12-31"))
    } else today(tzone = "America/Sao_Paulo")
    
    oscip_eventos_raw <- bind_rows(
      mutate(oscip_eventos_xls, bo_xls = TRUE),
      mutate(oscip_eventos_consol, bo_xls = FALSE)
    ) |> 
      mutate(
        tx_nome = str_squish(tx_nome),
        cd_identificador_osc = str_remove_all(cnpj_raw, "\\D"),
        cd_identificador_osc = if_else(
          str_length(cd_identificador_osc) == 13,
          str_pad(cd_identificador_osc, 14, "left", "0"),
          cd_identificador_osc),
        bo_cnpj_valido = oscip_cnpj_valido(cd_identificador_osc),
        dt_original = oscip_converte_data(data_raw),
        bo_ano_errado = !is.na(dt_original) & dt_original > dt_limite_oscip,
        dt_evento = if_else(bo_ano_errado, dt_original %m-% years(1),
                            dt_original),
        dt_evento = if_else(dt_evento > dt_limite_oscip, as.Date(NA),
                            dt_evento)
      )
    
    if(any(oscip_eventos_raw$bo_ano_errado)) {
      oscip_ano_errado <- filter(oscip_eventos_raw, bo_ano_errado)
      warning(glue(
        "OSCIP: {nrow(oscip_ano_errado)} evento(s) com data após ",
        "{dt_limite_oscip}; ano corrigido (-1): ",
        "{paste(unique(oscip_ano_errado$cd_identificador_osc), ",
        "collapse = ', ')}"
      ))
      rm(oscip_ano_errado)
    }
    
    # Estrutura das pendências
    oscip_modelo_pend <- tibble(
      cd_identificador_osc = character(),
      tx_nome = character(),
      tp_evento = character(),
      dt_evento = as.Date(character()),
      tx_origem = character(),
      tx_motivo = character(),
      id_certificado_ref = integer()
    )
    
    # Eventos com CNPJ ou data inválidos não entram: vão para as pendências
    oscip_pend_dados <- oscip_eventos_raw |> 
      filter(!bo_cnpj_valido | is.na(dt_evento)) |> 
      mutate(
        tx_motivo = if_else(!bo_cnpj_valido, "CNPJ ausente ou inválido",
                            "data ausente ou inválida"),
        id_certificado_ref = NA_integer_
      )
    
    # Data dos dados: evento mais recente das planilhas (já sem erro de ano)
    dt_dados_oscip <- oscip_eventos_raw |> 
      filter(bo_xls, bo_cnpj_valido, !is.na(dt_evento)) |> 
      pull(dt_evento) |> 
      max()
    
    # Um evento por CNPJ, tipo e data (repetidos entre fontes viram um)
    oscip_eventos <- oscip_eventos_raw |> 
      filter(bo_cnpj_valido, !is.na(dt_evento)) |> 
      group_by(cd_identificador_osc, tp_evento, dt_evento) |> 
      summarise(
        tx_nome = dplyr::first(na.omit(tx_nome)),
        tx_origem = paste(sort(unique(tx_origem)), collapse = "; "),
        .groups = "drop"
      )
    
    message(glue(
      "OSCIP: {nrow(oscip_eventos_raw)} linhas lidas, ",
      "{nrow(oscip_eventos)} eventos distintos de ",
      "{n_distinct(oscip_eventos$cd_identificador_osc)} CNPJs ",
      "({nrow(oscip_pend_dados)} linhas com CNPJ ou data inválidos)"
    ))
    
    
    # Cruza com os registros existentes (cd 4) ####
    
    oscip_old <- tb_certificado_old |> 
      filter(cd_certificado == 4)
    
    # Cada linha do banco vira um ganho (início) e, se houver, uma perda (fim)
    oscip_ev_banco <- bind_rows(
      oscip_old |> 
        transmute(cd_identificador_osc, id_certificado,
                  tp_evento = "ganho", dt_evento = dt_inicio_certificado),
      oscip_old |> 
        filter(!is.na(dt_fim_certificado)) |> 
        transmute(cd_identificador_osc, id_certificado,
                  tp_evento = "perda", dt_evento = dt_fim_certificado)
    ) |> 
      mutate(origem = "banco", tx_nome = NA_character_, tx_origem = "banco")
    
    # Eventos que ainda não estão no banco
    oscip_ev_novos <- oscip_eventos |> 
      anti_join(oscip_ev_banco,
                by = c("cd_identificador_osc", "tp_evento", "dt_evento")) |> 
      mutate(origem = "novo", id_certificado = NA_integer_)
    
    message(glue(
      "OSCIP: {nrow(oscip_eventos) - nrow(oscip_ev_novos)} eventos já ",
      "constam no banco; {nrow(oscip_ev_novos)} eventos novos de ",
      "{n_distinct(oscip_ev_novos$cd_identificador_osc)} CNPJs"
    ))
    
    # Só os CNPJs com evento novo são recalculados (início sem data = mais
    # antigo, só para ordenar; a data original é mantida)
    oscip_linha_tempo <- bind_rows(
      oscip_ev_novos,
      filter(oscip_ev_banco,
             cd_identificador_osc %in% oscip_ev_novos$cd_identificador_osc)
    ) |> 
      mutate(dt_ordem = coalesce(dt_evento, as.Date("0001-01-01")))
    
    oscip_resultado <- oscip_linha_tempo |> 
      group_split(cd_identificador_osc) |> 
      map(oscip_reconstroi_periodos)
    
    oscip_periodos <- map_dfr(oscip_resultado, "periodos")
    
    tb_oscip_pendencias <- bind_rows(
      oscip_modelo_pend,
      select(oscip_pend_dados, all_of(names(oscip_modelo_pend))),
      map_dfr(oscip_resultado, "pendencias") |> 
        select(all_of(names(oscip_modelo_pend)))
    ) |> 
      arrange(tx_motivo, cd_identificador_osc, dt_evento)
    
    
    # Ajusta à estrutura de tb_certificado ####
    
    # Períodos novos: uma linha por período contínuo
    oscip_data_tidy <- oscip_periodos |> 
      filter(origem_ini == "novo") |> 
      left_join(idControl, by = "cd_identificador_osc") |> 
      mutate(
        id_certificado = NA_integer_,
        cd_certificado = 4,
        dt_dados_certificado = dt_dados_oscip,
        dt_status_certificado = dt_status_oscip,
        bo_certificado_ativo = is.na(dt_fim_certificado),
        bo_oficial = TRUE,
        cd_municipio = NA_integer_,
        cd_uf = NA_integer_,
        ft_certificado = FonteOSCIP,
        ft_inicio_certificado = FonteOSCIP,
        ft_fim_certificado = FonteOSCIP,
        ft_municipio = FonteOSCIP,
        ft_uf = FonteOSCIP
      ) |> 
      select(
        id_certificado,
        id_osc,
        cd_identificador_osc,
        cd_certificado,
        ft_certificado,
        dt_inicio_certificado,
        ft_inicio_certificado,
        dt_fim_certificado,
        ft_fim_certificado,
        bo_oficial,
        cd_municipio,
        cd_uf,
        ft_municipio,
        ft_uf,
        bo_certificado_ativo,
        dt_status_certificado,
        dt_dados_certificado
      )
    
    # Linhas do banco que mudam: perda nova fecha período aberto (só o fim)
    oscip_edita <- oscip_old |> 
      inner_join(
        oscip_periodos |> 
          filter(origem_ini == "banco", origem_fim == "novo") |> 
          select(id_certificado, dt_fim_nova = dt_fim_certificado),
        by = "id_certificado"
      ) |> 
      mutate(
        dt_fim_certificado = dt_fim_nova,
        ft_fim_certificado = FonteOSCIP,
        bo_certificado_ativo = FALSE,
        dt_status_certificado = dt_status_oscip,
        dt_dados_certificado = dt_dados_oscip
      ) |> 
      select(all_of(names(oscip_data_tidy)))
    
    assert_that(
      !anyDuplicated(oscip_edita$id_certificado),
      !anyNA(oscip_edita$dt_fim_certificado),
      msg = "OSCIP: linha do banco editada em duplicidade ou sem fim"
    )
    
    # Períodos novos do mesmo CNPJ não podem se sobrepor
    oscip_sobrepoe <- oscip_data_tidy |> 
      arrange(cd_identificador_osc, dt_inicio_certificado) |> 
      group_by(cd_identificador_osc) |> 
      filter(dt_inicio_certificado < dplyr::lag(coalesce(dt_fim_certificado,
                                                  as.Date("9999-12-31"))))
    
    assert_that(nrow(oscip_sobrepoe) == 0,
                msg = "OSCIP: períodos novos sobrepostos para o mesmo CNPJ")
    
    message(glue(
      "OSCIP: {nrow(oscip_data_tidy)} períodos novos ",
      "({sum(oscip_data_tidy$bo_certificado_ativo)} abertos) e ",
      "{nrow(oscip_edita)} linhas do banco encerradas; ",
      "{nrow(tb_oscip_pendencias)} pendências"
    ))
    
    oscip_data_tidy <- bind_rows(oscip_data_tidy, oscip_edita)
    
    # Chave de identificação ('id_certificado'): linhas do banco levam o
    # próprio id; as novas recebem id novo (máximo + 1)
    oscip_data_tidy <- oscip_data_tidy |> 
      atribui_novos_ids(
        c(id_max_certificado_old, tb_certificado[["id_certificado"]])
      ) |> 
      select(id_certificado, everything())
    
    # Insere os dados novos dos certificados
    tb_certificado <- bind_rows(tb_certificado, oscip_data_tidy)
    
    # Checagem: id_certificado completo e único em todo o tb_certificado
    assert_that(
      !anyNA(tb_certificado$id_certificado),
      !anyDuplicated(tb_certificado$id_certificado),
      msg = "id_certificado com NA ou duplicado após inserir as OSCIPs"
    )
    
    # Pendências e cópia das planilhas (originais ficam onde estão)
    if(definicoes$salva_backup) saveRDS(
      tb_oscip_pendencias,
      glue("{diretorio_att}output_files/tb_oscip_pendencias.RDS")
    )
  

    # Limpa Memória
    rm(path_oscip_consol, FonteOSCIP, dt_status_oscip, dt_dados_oscip,
       oscip_converte_data, oscip_cnpj_valido, oscip_le_aba,
       oscip_reconstroi_periodos, oscip_eventos_xls, oscip_eventos_consol,
       oscip_anos, dt_limite_oscip, oscip_eventos_raw, oscip_modelo_pend,
       oscip_pend_dados, oscip_eventos, oscip_old, oscip_ev_banco,
       oscip_ev_novos, oscip_linha_tempo, oscip_resultado, oscip_periodos,
       oscip_data_tidy, oscip_edita, oscip_sobrepoe)
    gc()
    
  }
  rm(oscip_arquivos)
  
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  ## Finaliza a rotina ####
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  
  # Checagem final da coluna do CNPJ
  
  # Todo registro tem CNPJ (cd_identificador_osc), que fica no objeto em
  # memória e no backup. Ele NÃO existe na tb_certificado do banco: deve ser
  # descartado só no upload (select(-cd_identificador_osc)). Linhas sem
  # id_osc só sobem depois de o id_osc ser criado.
  assert_that(
    !anyNA(tb_certificado$cd_identificador_osc),
    msg = "tb_certificado com registro sem CNPJ (cd_identificador_osc)"
  )
  
  message(glue(
    "tb_certificado: {nrow(tb_certificado)} linhas, ",
    "{sum(is.na(tb_certificado$id_osc))} ainda sem id_osc"
  ))
  
  # Salva arquivo Backup ####
  path_file_backup <- glue("{diretorio_att}output_files/tb_certificado.RDS")
  
  if(definicoes$salva_backup) {
    
    saveRDS(tb_certificado, path_file_backup)
    saveRDS(tb_cebas_saude_pendencias, glue("{diretorio_att}output_files/tb_cebas_saude_pendencias.RDS"))
    saveRDS(tb_certificado_pendencias, glue("{diretorio_att}output_files/tb_certificado_pendencias.RDS"))
    saveRDS(tb_certificado_proposta_delecao, glue("{diretorio_att}output_files/tb_certificado_proposta_delecao.RDS"))
    saveRDS(tb_oscip_pendencias, glue("{diretorio_att}output_files/tb_oscip_pendencias.RDS"))
  }
  
  # Atualiza controle de processos ####
  processos_att_atual <- unique(c(processos_att_atual[processos_att_atual != 130], 131))

  # Atualiza controle de processos (tb_processos_atualizacao)  
  if(!definicoes$att_teste) atualiza_processos_att(
    TipoAtt = "fim", 
    id_att = id_presente_att, 
    id_processo = 13, 
    path_file_backup = ifelse(definicoes$salva_backup, path_file_backup, NULL))
  
  
  rm(path_file_backup)
  rm(bo_linha_usuario, cria_novos_ids, dc_certificado, extrai_info_pagina)
  rm(id_max_certificado_old, idControl, input_files, tb_certificado_old)
  rm(trata_certificado_old, tipo_certificado)
  rm(baixa_arquivo, extrai_info_pagina, cria_novos_ids)
  rm(tb_cebas_saude_pendencias, tb_certificado, tb_certificado_pendencias)
  rm(tb_certificado_proposta_delecao, tb_oscip_pendencias)
  ls()
  gc()
  
  message("Fim : ", format(now(), "%Y-%m-%d %H:%M:%S"))
  
  } else {
    
    # Caso o processo já tenha sido feito anteriormente ####
    assert_that(exists("tb_certificado") || 
                  file.exists(
                    glue("{diretorio_att}output_files/tb_certificado.RDS")),
                
                msg = glue("Não foi encontrado o objeto ou arquivo ",
                           "'tb_certificado' da atualização. Verifique ",
                           "porque o processo consta como concluído sem ",
                           "ele")) %>% 
      if(.)  message("Processamento de Cadastros e Certificados já feito anteriormente")
    
  }

# Fim ####