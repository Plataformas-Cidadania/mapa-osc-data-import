# Instituto de Economia Aplicada - IPEA

# Objetivo do Script: baixa dados brutos da Receita Federal do Brasil, já filtrando
# as organizações sem fins lucrativos.

# Autor do Script: Murilo Junqueira 
# (m.junqueira@yahoo.com.br; murilo.junqueira@ipea.gov.br)

# Data de Criação do Scrip: 2025-11-03


#~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
# Carrega Dados da RFB ####
#~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

# Baixa os dados da Receita, se não tiver sido feito ainda
# "111": Processo 11 (Insere dados do quadro societário) e 1 (completo)
if( !(111 %in% processos_att_atual) ) {
  
  message("Inicio do processo de atualização do quadro societário")
  message("Início : ", format(now(), "%Y-%m-%d %H:%M:%S"))
  
  # bibliotecas necessárias:
  library(magrittr)
  library(dplyr)
  library(dbplyr)
  library(glue)
  library(stringr)
  library(lubridate)
  library(assertthat)
  library(DBI)
  library(RODBC)
  library(RPostgres) 

  ## Checagens preliminares ####
  assert_that(
    file.exists(glue("{diretorio_att}output_files/tb_osc.RDS")) |
      exists("tb_osc"), 
    msg = "'tb_osc' não encontrado na memória ou em arquivo salvo!"
  )
  
  assert_that(
    dbIsValid(conexao_mosc) && exists("conexao_mosc"), 
    msg = "A rotina não está conectada ao banco MOSC"
  )

  message(agora(), "  Carrega Dados do Quadro Societário")
  Sys.sleep(2) # Dar um tempo apenas para o usuário ler as mensagens da atualização
  
  # Início do processo ####
  processos_att_atual <- c(processos_att_atual[processos_att_atual != 111], 110)
  
  # Atualiza controle de processos (tb_processos_atualizacao)  
  if(!definicoes$att_teste) atualiza_processos_att(
    TipoAtt = "inicio", 
    id_att = id_presente_att, 
    id_processo = 11, 
    processo_nome = "Insere dados do quadro societário")
  

  # Conecta à base de dados da Receita Federal:
  source("src/generalFunctions/postCon.R") 
  conexao_rfb <- postCon(definicoes$credenciais_rfb, 
                         Con_options = 
                           glue(
                             "-c search_path={definicoes$schema_receita}"))
  
  if(dbIsValid(conexao_rfb)) message("Conectado ao BD 'rais_2019'")
  rm(postCon)
  
  # Carrega os campos necessários para os testes abaixo.
  CamposAtualizacao <- fread("tab_auxiliares/CamposAtualizacao.csv") %>% 
    dplyr::filter(schema_receita == definicoes$schema_receita)
  
  tabela_empresas_rfb <- CamposAtualizacao %>% 
    dplyr::filter(campos == "tabela_empresas_rfb") %>% 
    select(nomes) %>% slice(1) %>%  unlist() %>% as.character()
  
  tabela_socios_rfb <- CamposAtualizacao %>% 
    dplyr::filter(campos == "tabela_socios_rfb") %>% 
    select(nomes) %>% slice(1) %>%  unlist() %>% as.character()
  
  campo_cnpj <- CamposAtualizacao %>% 
    dplyr::filter(campos == "campo_rfb_cnpj") %>% 
    select(nomes) %>% slice(1) %>%  unlist() %>% as.character()
  
  campo_natureza_juridica <- CamposAtualizacao %>% 
    dplyr::filter(campos == "campo_rfb_natureza_juridica") %>% 
    select(nomes) %>% slice(1) %>%  unlist() %>% as.character()
  
  natjur_nao_lucrativo <- CamposAtualizacao %>% 
    dplyr::filter(campos == "natjur_nao_lucarivo") %>% 
    select(nomes) %>% slice(1) %>%  unlist() %>% as.character() %>% 
    str_split(fixed("|")) %>% magrittr::extract2(1)
  
  # Filtros para a query da Receita:
  # filtros_rfb <- CamposAtualizacao %>% 
  #   dplyr::filter(campos == "filtro_query_rfb") %>% 
  #   select(nomes) %>% unlist() %>% as.character()
  
  rm(CamposAtualizacao, tabela_empresas_rfb,
     campo_natureza_juridica, natjur_nao_lucrativo)
  
  # Resgata os id das OSC dos dados novos (tb_osc gerada na etapa 09, que
  # já inclui os id das OSC novas e só tem as OSC presentes na RFB). Não se
  # lê tb_osc do banco, pois ela só é atualizada na etapa 11:
  tb_osc_carregada_aqui <- !exists("tb_osc")
  
  if(tb_osc_carregada_aqui) {
    tb_osc <- readRDS(glue("{diretorio_att}output_files/tb_osc.RDS"))
  }
  
  idControl <- tb_osc %>% 
    select(id_osc, cd_identificador_osc, bo_osc_ativa) %>% 
    mutate(cd_identificador_osc = str_pad(as.character(cd_identificador_osc), 
                                          width = 14, 
                                          side = "left", 
                                          pad = "0"))
  
  assert_that(!anyNA(idControl$id_osc),
              msg = "Há OSC sem id_osc em tb_osc (etapa 09)!")
  
  x <- unique(idControl$cd_identificador_osc) %>% 
    str_sub(1, 8)
  
  chunck_size <- 50000
  
  split_CNPJ <- split(x, ceiling(seq_along(x)/chunck_size) )
  
  # length(split_CNPJ)
  rm(x, chunck_size)
  
  # filtrorfb_2 <- filtros_rfb %>% 
  #   paste0("s.", .) %>% 
  #   paste0(collapse = " AND ") 
  
  
  filtrorfb_2 <- glue(
    "s.ano = '{year(definicoes$data_dados_referencia)}' AND ",
    "s.mes = '{month(definicoes$data_dados_referencia)}'"
  )
  
  source("src/generalFunctions/fix_duplicate_names.R")
  
  socios_df_list <- vector(mode = "list", length = length(split_CNPJ))
  
  # Executa a busca do quadro societário das OSC:
  message("Baixando dados do Quadro Societário")
  
  message("Início da busca: ", agora())
  
  for (j in seq_along(split_CNPJ) ) {
    # j <- 1
    
    message(j, "/", length(split_CNPJ))
    
    x_j <- split_CNPJ[[j]] %>% 
      paste0(collapse = "', '") %>% 
      paste0("'", ., "'")
    
    query_j <- glue("
    WITH lista_procura AS (SELECT unnest(ARRAY[{x_j}]) AS cnpj)
SELECT s.* FROM {tabela_socios_rfb} s
INNER JOIN lista_procura lp ON s.{campo_cnpj} = lp.cnpj
WHERE {filtrorfb_2};"
    )
    rm(x_j)
    # query_j
    # names(data_j)
    
    message("Início do ciclo ", j, ":   ", agora())
    data_j <- dbGetQuery(conexao_rfb, query_j)
    message("Fim do ciclo ", j, ":   ", agora())
    
    # Corrige nomes duplicados:
    data_j <- fix_duplicate_names(data_j, alert = FALSE)
    
    # socios_df <- bind_rows(socios_df, data_j)
    # View(socios_df_list[[j]])
    socios_df_list[[j]] <- data_j
    rm(query_j, data_j)
  }
  message("Fim da busca: ", agora())
  
  rm(j, filtrorfb_2, split_CNPJ, fix_duplicate_names,
     tabela_socios_rfb, campo_cnpj)
  
  socios_df <- bind_rows(socios_df_list)
  
  rm(socios_df_list)
  
  # query_naolucrativo_rfb
  
  message("Formata dados do Quadro Societário")
  
  # Código da fonte de dados RFB
  FonteRFB <- paste0("CNPJ/SRF/MF/", codigo_presente_att)
  
  # Guarda o conteúdo atual de tb_quadro_societario (versão antiga) em RDS.
  # O quadro societário passa a ser substituído integralmente a cada
  # atualização, então a cópia antiga é sempre salva (independente de
  # 'salva_backup'), para não haver perda de informação:
  tb_quadro_societario_old <- tbl(conexao_mosc, "tb_quadro_societario") %>% 
    collect()
  
  path_file_old <- glue(
    "{diretorio_att}output_files/tb_quadro_societario_old.RDS")
  
  saveRDS(tb_quadro_societario_old, path_file_old)
  
  message("Quadro societário anterior salvo em: ", path_file_old)
  rm(path_file_old)
  
  # Maior id existente no banco (usado só para criar ids novos, sem colisão
  # com ids antigos):
  Max_OldID <- suppressWarnings(
    max(tb_quadro_societario_old$id_quadro_societario, na.rm = TRUE))
  
  if(!is.finite(Max_OldID)) Max_OldID <- 0L
  
  # Ids reaproveitáveis: chave = organização + cargo (cd_qualificacao_socio).
  # O pareamento tem duas etapas (feitas mais abaixo): 1) mesma pessoa (CPF e
  # nome) no mesmo cargo da mesma organização mantém o id; 2) os ids antigos
  # que sobraram no (id_osc, cargo) são pareados, na ordem, com os sócios
  # novos que ficaram sem id. Cargos que não existem mais não são pareados
  # e, portanto, saem do resultado.
  id_quadro_societario_Old <- tb_quadro_societario_old %>% 
    
    select(id_quadro_societario, id_osc, cd_qualificacao_socio,
           tx_cpf_socio, tx_nome_socio) %>% 
    
    mutate(cd_qualificacao_socio = as.integer(cd_qualificacao_socio),
           # O CPF pode estar incompleto no banco:
           tx_cpf_socio = str_pad(as.character(tx_cpf_socio), 
                                  width = 11, 
                                  side = "left", 
                                  pad = "0")) %>% 
    
    arrange(id_osc, cd_qualificacao_socio, id_quadro_societario)
  
  rm(tb_quadro_societario_old)

  # Prepara idControl com cnpj_basico (8 primeiros dígitos do CNPJ) para o join:
  # A relação entre socios_df e idControl é many-to-many: um sócio pode estar em
  # várias OSC, e cada OSC pode ter vários estabelecimentos 
  # (cd_identificador_osc)com o mesmo cnpj_basico. O quadro societário é
  # replicado para cada estabelecimento da organização.
  
  # 'idControl' (id_osc e CNPJ das OSC dos dados novos) já foi carregado do
  # tb_osc.RDS no início do processo.
  idControl_basico <- idControl %>%
    mutate(cnpj_basico = str_sub(cd_identificador_osc, 1, 8)) %>% 
    dplyr::filter(bo_osc_ativa) %>% 
    select(-bo_osc_ativa)
  
  rm(idControl)
  
  # Libera tb_osc, se foi carregada por este script:
  if(tb_osc_carregada_aqui) rm(tb_osc)
  rm(tb_osc_carregada_aqui)
  
  # socios_df %>%
  #   group_by(cnpj_basico) %>%
  #   summarise(Count_freq = n()) %>%
  #   group_by(Count_freq) %>%
  #   summarise(Freq = n()) %>%
  #   print(n = 50)
  # 
  # nrow(tb_quadro_societario)

  # nrow(tb_quadro_societario) / nrow(idControl_basico)
  
  # Formata os dados
  socios_unicos <- socios_df %>% 
    
    # Mantém apenas as colunas necessárias para reduzir uso de memória:
    select(
      cnpj_basico,
      nome_socio,
      cnpj_cpf_socio,
      data_entrada_sociedade,
      qualificacao_socio,
      identificador_de_socio
    ) %>%
    
    # Filtra apenas os CNPJ básicos que pertencem a OSC:
    dplyr::filter(cnpj_basico %in% idControl_basico$cnpj_basico) %>% 
    
    # Remove duplicatas de sócio por cnpj_basico antes do join:
    # socios_df tem uma linha por (CNPJ completo, sócio), então o mesmo sócio
    # aparece N vezes se a empresa tem N estabelecimentos na RFB. Sem essa
    # deduplicação, o join many-to-many gera N×M linhas por sócio (onde M é
    # o número de estabelecimentos em idControl_basico), causando explosão.
    # Se a mesma pessoa tem mais de uma qualificação na empresa, o cargo de
    # presidente (16) vem primeiro, para o 'distinct' não descartá-lo ao acaso:
    arrange(cnpj_basico, cnpj_cpf_socio, nome_socio,
            as.integer(qualificacao_socio) != 16L) %>% 
    
    distinct(cnpj_basico, cnpj_cpf_socio, nome_socio, .keep_all = TRUE) %>%
    
    # Presidente único: cada empresa só pode ter um presidente (16). Fica o de
    # entrada mais recente na sociedade (desempate por CPF e nome, para o
    # resultado ser sempre o mesmo). Os demais são marcados em 'pres_extra':
    group_by(cnpj_basico) %>% 
    arrange(desc(ymd(data_entrada_sociedade)), cnpj_cpf_socio, nome_socio,
            .by_group = TRUE) %>% 
    mutate(
      eh_presidente = as.integer(qualificacao_socio) %in% 16L,
      pres_extra = eh_presidente & cumsum(eh_presidente) > 1L
    ) %>% 
    ungroup()
  
  # Quantas linhas de presidente excedente foram encontradas na RFB:
  n_pres_extra <- sum(socios_unicos$pres_extra)
  
  if(n_pres_extra > 0) {
    message("Aviso: ", n_pres_extra, " presidente(s) excedente(s) na RFB ",
            "descartado(s) (mantido o de entrada mais recente)")
  }
  
  tb_quadro_societario <- socios_unicos %>% 
    dplyr::filter(!pres_extra) %>%
    
    # Replica o quadro societário para cada estabelecimento 
    # (cd_identificador_osc) com o mesmo cnpj_basico em idControl
    # (relação many-to-many):
    left_join(idControl_basico, 
              by = "cnpj_basico", 
              relationship = "many-to-many") %>%

    # Formata dados:
    rename(
      tx_nome_socio = nome_socio,
      tx_cpf_socio = cnpj_cpf_socio
      ) %>%

    mutate(
      tx_cpf_socio = str_pad(as.character(tx_cpf_socio),
                             width = 11,
                             side = "left",
                             pad = "0"),
      tx_data_entrada_socio = ymd(data_entrada_sociedade),
      cd_qualificacao_socio = as.integer(qualificacao_socio),
      cd_tipo_socio = as.integer(identificador_de_socio),
      ft_nome_socio = FonteRFB,
      ft_cpf_socio = FonteRFB,
      ft_data_entrada_socio = FonteRFB,
      ft_qualificacao_socio = FonteRFB,
      ft_tipo_socio = FonteRFB,
      bo_oficial = TRUE
      ) %>%
    
    # Apenas organizações ativas (idControl_basico já filtra bo_osc_ativa):
    dplyr::filter(!is.na(id_osc)) %>% 

    # Evita duplicação de sócios na mesma OSC (mesmo id_osc):
    distinct(id_osc, tx_cpf_socio, tx_nome_socio, .keep_all = TRUE) %>%
    
    # Ordem determinística para o pareamento da etapa 2:
    arrange(id_osc, cd_qualificacao_socio, tx_cpf_socio, tx_nome_socio)
  
  # Etapa 1: mesma pessoa, mesmo cargo, mesma organização mantém o id
  # (se houver chave repetida no banco antigo, vale o menor id):
  ids_mesma_pessoa <- id_quadro_societario_Old %>% 
    distinct(id_osc, cd_qualificacao_socio, tx_cpf_socio, tx_nome_socio,
             .keep_all = TRUE)
  
  tb_quadro_societario <- tb_quadro_societario %>% 
    left_join(ids_mesma_pessoa, 
              by = c("id_osc", "cd_qualificacao_socio",
                     "tx_cpf_socio", "tx_nome_socio"))
  rm(ids_mesma_pessoa)
  
  # Etapa 2: ids antigos ainda não usados, numerados por (id_osc, cargo):
  ids_livres <- id_quadro_societario_Old %>% 
    select(id_quadro_societario, id_osc, cd_qualificacao_socio) %>% 
    dplyr::filter(!(id_quadro_societario %in% 
                      tb_quadro_societario$id_quadro_societario)) %>% 
    group_by(id_osc, cd_qualificacao_socio) %>% 
    mutate(seq_cargo = row_number()) %>% 
    ungroup() %>% 
    rename(id_livre = id_quadro_societario)
  
  # Numera os sócios sem id em cada (id_osc, cargo) e pareia com os livres:
  tb_quadro_societario <- tb_quadro_societario %>% 
    group_by(id_osc, cd_qualificacao_socio, 
             sem_id = is.na(id_quadro_societario)) %>% 
    mutate(seq_cargo = if_else(sem_id, row_number(), NA_integer_)) %>% 
    ungroup() %>% 
    select(-sem_id) %>% 
    left_join(ids_livres, 
              by = c("id_osc", "cd_qualificacao_socio", "seq_cargo")) %>% 
    mutate(id_quadro_societario = coalesce(id_quadro_societario, id_livre)) %>% 
    
    # Ordem das variáveis
    select(
      id_quadro_societario,
      id_osc,
      tx_nome_socio,
      ft_nome_socio,
      tx_cpf_socio,
      ft_cpf_socio,
      tx_data_entrada_socio,
      ft_data_entrada_socio,
      cd_qualificacao_socio,
      ft_qualificacao_socio,
      cd_tipo_socio,
      ft_tipo_socio,
      bo_oficial,
      cd_identificador_osc
    )
  rm(ids_livres, socios_df, FonteRFB, idControl_basico, socios_unicos,
     n_pres_extra)
  
  # names(tb_quadro_societario)
  # View(tb_quadro_societario)
  # sum(is.na(tb_quadro_societario$id_quadro_societario))
  
  # Cria novos 'id_quadro_societario' (inclusive para linhas duplicadas por
  # estabelecimento que não existiam no banco anterior):
  if(sum(is.na(tb_quadro_societario$id_quadro_societario)) > 0) {
    
    # Novos IDs (a partir do maior id antigo, calculado acima; assim nunca
    # há colisão com ids que existiam no banco):
    NewID <- seq(from = Max_OldID + 1, 
                 to = Max_OldID + sum(is.na(tb_quadro_societario$id_quadro_societario)), 
                 by = 1)
    
    # Adiciona novos IDs
    tb_quadro_societario$id_quadro_societario[is.na(tb_quadro_societario$id_quadro_societario)] <- NewID
    
    assert_that(sum(is.na(tb_quadro_societario$id_quadro_societario)) == 0)
    
    rm(NewID)
  }
  rm(id_quadro_societario_Old, Max_OldID)
  
  # Garante a regra de negócio: no máximo um presidente (16) por organização
  n_osc_pres_multiplo <- tb_quadro_societario |> 
    dplyr::filter(cd_qualificacao_socio == 16L) |> 
    count(id_osc) |> 
    dplyr::filter(n > 1) |> 
    nrow()
  
  assert_that(n_osc_pres_multiplo == 0,
              msg = glue("Há {n_osc_pres_multiplo} organização(ões) com mais ",
                         "de um presidente no quadro societário!"))
  rm(n_osc_pres_multiplo)
  
  # Garante consistência das chaves primárias:
  source("src/generalFunctions/Check_PK_Rules.R")
  
  Check_PK_Rules(tb_quadro_societario$id_quadro_societario)
  rm(Check_PK_Rules)
  
  # Caminho do arquivo Backup
  path_file_backup <- glue("{diretorio_att}output_files/tb_quadro_societario.RDS")
  
  # Salva arquivo Backup ####
  if(definicoes$salva_backup) saveRDS(tb_quadro_societario, path_file_backup)
  
  # Atualiza controle de processos ####
  processos_att_atual <- c(processos_att_atual[processos_att_atual != 110], 111)
  
  # Atualiza controle de processos (tb_processos_atualizacao)  
  if(!definicoes$att_teste) atualiza_processos_att(
    TipoAtt = "fim", 
    id_att = id_presente_att, 
    id_processo = 11, 
    path_file_backup = if(definicoes$salva_backup) path_file_backup else NULL)
  
  rm(path_file_backup, tb_quadro_societario)
  # ls()
  
  dbDisconnect(conexao_rfb)
  rm(conexao_rfb)
  gc()
  message("Fim : ", format(now(), "%Y-%m-%d %H:%M:%S"))
  
} else {
  
  # Caso o processo já tenha sido feito anteriormente ####
  assert_that(exists("tb_quadro_societario") || 
                file.exists(
                  glue("{diretorio_att}output_files/tb_quadro_societario.RDS")),
              
              msg = glue("Não foi encontrado os dados do quadro societário na ", 
                         "memória ou em arquivos backup. Verificar porque o ", 
                         "processo 11 consta como concluído!")) %>% 
    if(.)  message("Dados do quadro societário já processados anteriormente")
  
  }


# Fim ####
