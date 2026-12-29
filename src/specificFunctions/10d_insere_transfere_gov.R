# Instituto de Economia Aplicada - IPEA

# Objetivo do Script: formatar o output do GALILEO para poder gerar as
# variáveis de geolocalização do MOSC

# Autor do Script: Murilo Junqueira 
# (m.junqueira@yahoo.com.br; murilo.junqueira@ipea.gov.br)

# Data de Criação do Scrip: 2026-01-20

#~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
# Extrai informações do TransfereGov ####
#~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

# Executa o processo se não foi feito
if( !(121 %in% processos_att_atual) ) {
  
  
  message("Insere dados do TransfereGOV")
  message("Início : ", format(now(), "%Y-%m-%d %H:%M:%S"))
  
  # bibliotecas necessárias:
  library(httr)
  library(readr)
  
  conflicts_prefer(readr::locale)
  
  
  Sys.sleep(2) # Dar um tempo apenas para o usuário ler as mensagens da atualização
  
  ## Início do processo ####
  processos_att_atual <- unique(c(processos_att_atual[processos_att_atual != 121], 120))
  
  # Atualiza controle de processos (tb_processos_atualizacao)  
  if(!definicoes$att_teste) atualiza_processos_att(
    TipoAtt = "inicio", 
    id_att = id_presente_att, 
    id_processo = 12, 
    processo_nome = "Insere dados do TransfereGOV")
  
  
  # URLs e nomes dos arquivos
  campos_siconv <- fread("tab_auxiliares/CamposAtualizacao.csv") %>% 
    dplyr::filter(schema_receita == definicoes$schema_receita)
  
  url_proposta <- campos_siconv %>% 
    dplyr::filter(campos == "url_proposta") %>% 
    pull(nomes)
  
  url_convenio <- campos_siconv %>% 
    dplyr::filter(campos == "url_convenio") %>% 
    pull(nomes)
  
  url_emendas <- campos_siconv %>% 
    dplyr::filter(campos == "url_emendas") %>% 
    pull(nomes)
  
  zip_proposta <- campos_siconv %>% 
    dplyr::filter(campos == "zip_proposta") %>% 
    pull(nomes) %>% 
    paste0(diretorio_att, "input_files/", .)
  
  zip_convenio <- campos_siconv %>% 
    dplyr::filter(campos == "zip_convenio") %>% 
    pull(nomes) %>% 
    paste0(diretorio_att, "input_files/", .)
  
  zip_emendas <- campos_siconv %>% 
    dplyr::filter(campos == "zip_emendas") %>% 
    pull(nomes) %>% 
    paste0(diretorio_att, "input_files/", .)
  
  # Garante que todas regerências são únicas:
  assert_that(
    list(url_convenio, url_emendas, url_proposta, 
         zip_convenio, zip_emendas, zip_proposta) %>% 
      map_int(length) %>% 
      magrittr::equals(1) %>% 
      all(), 
    msg = paste0("Faltam parâmetros de URL/zip em ", 
                 "'CamposAtualizacao.csv' (ou há valores repetidos)")
  )
  
  
  # Tabela com as URLs e os destinos dos arquivos a baixar
  arquivos <- tibble(
    url = c(url_proposta, url_convenio, url_emendas),
    zip = c(zip_proposta, zip_convenio, zip_emendas)
  )
  
  # Evita baixar de novo arquivos já baixados nos testes de homologação:
  if(
    arquivos |>
    pull(zip) |>
    str_remove(paste0(diretorio_att)) |>
    str_remove("input_files/") %>% 
    paste0("input_files_next/", .) |>
    file.exists() |>
    all()
  ) {
    
    message("Aproveitando dados SICONV já baixados")
    
    files_input_next <- arquivos |>
      pull(zip) |>
      str_remove(paste0(diretorio_att)) |>
      str_remove("input_files/") %>% 
      paste0("input_files_next/", .)
    
    for(i in seq_along(files_input_next)) {
      # i <- 1 # Debug
      
      if (definicoes$Banco_Atualização == "Homologação") {
        file.copy(from = files_input_next[[i]], 
                  to = arquivos$zip[[i]])
      }
      
      if (definicoes$Banco_Atualização == "Produção") {
        file.rename(from = files_input_next[[i]], 
                    to = arquivos$zip[[i]])
      }
    }
    rm(files_input_next, i)
  }
  
  
  if( !all(file.exists(arquivos$zip)) ) {
    # Download dos arquivos
    message("Baixando arquivos...")
    
    # Cria diretório siconv
    dir.create(dirname(zip_proposta), recursive = TRUE, showWarnings = FALSE)
    
    # Baixa só o que falta. O arquivo só recebe o nome final depois de
    # baixado sem erro e validado como zip (sem arquivo parcial).
    # GET ignora a verificação de SSL e grava direto no disco
    pwalk(arquivos, function(url, zip, pausa_min = 3, pausa_max = 6) {
      
      if(file.exists(zip)) return(invisible(NULL))
      
      zip_tmp <- paste0(zip, ".tmp")
      
      tryCatch({
        resposta <- GET(
          url = url,
          write_disk(zip_tmp, overwrite = TRUE),
          config(ssl_verifypeer = FALSE) 
        )
        
        # Interrompe se o servidor respondeu com erro (404, 500 etc.)
        stop_for_status(resposta)
        
        # Interrompe se o arquivo baixado não for um zip válido
        unzip(zip_tmp, list = TRUE)
        
        file.rename(zip_tmp, zip)
        
      }, error = function(e) {
        unlink(zip_tmp)
        stop("Falha ao baixar '", url, "': ", conditionMessage(e), 
             call. = FALSE)
      })
      
      # Pausa aleatória entre requisições
      Sys.sleep(sample(pausa_min:pausa_max, 1))
      
      rm(zip_tmp)
    })
  }
  
  assert_that(file.exists(zip_proposta))
  assert_that(file.exists(zip_convenio))
  assert_that(file.exists(zip_emendas))
  
  # Identificar os nomes dos CSVs dentro dos arquivos zip
  csv_proposta <- unzip(zip_proposta, list = TRUE)$Name %>%
    str_subset("\\.csv$")
  
  csv_convenio <- unzip(zip_convenio, list = TRUE)$Name %>%
    str_subset("\\.csv$")
  
  csv_emenda <- unzip(zip_emendas, list = TRUE)$Name %>%
    str_subset("\\.csv$")
  
  
  # Extrai os CSVs para uma pasta temporária em disco, pois a leitura via
  # conexão (unz) falha com vroom 1.6.5 ("tentativa de aplicar uma
  # não-função"). A pasta é apagada logo após a leitura.
  dir_csv <- file.path(dirname(zip_proposta), "csv_tmp")
  dir.create(dir_csv, recursive = TRUE, showWarnings = FALSE)
  
  unzip(zip_proposta, files = csv_proposta, exdir = dir_csv)
  unzip(zip_convenio, files = csv_convenio, exdir = dir_csv)
  unzip(zip_emendas, files = csv_emenda, exdir = dir_csv)
  
  # Ler os dados dos CSVs extraídos para a memória
  # readr remove automaticamente o BOM do arquivo
  print("Lendo dados dos arquivos csv...")
  
  dados_proposta <- read_delim(
    file.path(dir_csv, csv_proposta),
    delim = ";",
    locale = locale(encoding = "UTF-8", decimal_mark = ","),
    col_select = c(
      ID_PROPOSTA, COD_MUNIC_IBGE, NR_PROPOSTA,
      IDENTIF_PROPONENTE, OBJETO_PROPOSTA
    ),
    show_col_types = FALSE
    # Adicione nrows = 10000 para debug
  )
  
  dados_convenio <- read_delim(
    file.path(dir_csv, csv_convenio),
    delim = ";",
    locale = locale(encoding = "UTF-8", decimal_mark = ","),
    col_select = c(
      ID_PROPOSTA, NR_CONVENIO, SIT_CONVENIO, IND_ASSINADO,
      DIA_INIC_VIGENC_CONV, DIA_FIM_VIGENC_CONV,
      VL_GLOBAL_CONV, VL_REPASSE_CONV
    ),
    show_col_types = FALSE
    # Adicione nrows = 10000 para debug
  )
  
  # Dados das emendas parlamentares:
  dados_emendas <- read_delim(
    file.path(dir_csv, csv_emenda),
    delim = ";",
    locale = locale(encoding = "UTF-8"),
    col_select = ID_PROPOSTA,
    show_col_types = FALSE
  ) %>%
    # Deixa apenas emendas relacionadas a convênios:
    dplyr::filter(ID_PROPOSTA != "", !is.na(ID_PROPOSTA)) %>%
    pull(ID_PROPOSTA)
  
  # Apaga os CSVs extraídos (os zips originais permanecem)
  unlink(dir_csv, recursive = TRUE)
  rm(dir_csv)
  
  rm(csv_proposta, csv_convenio, csv_emenda,
     zip_proposta, zip_convenio, zip_emendas,
     url_proposta, url_convenio, url_emendas,
     campos_siconv, arquivos)
  
  # Mesclar os dados 
  print("Processando dados...")
  
  # Garante que a situação de assinatura está preenchida
  assert_that(!anyNA(dados_convenio$IND_ASSINADO), 
              msg = "'IND_ASSINADO' com valores ausentes no TransfereGov")
  
  dados_mesclados <- dados_convenio %>% 
    # Mantém só convênios firmados (exclui propostas não aceitas/assinadas)
    dplyr::filter(IND_ASSINADO == "SIM") %>% 
    left_join(dados_proposta, by = "ID_PROPOSTA") %>% 
    mutate(
      bo_possui_emenda = ID_PROPOSTA %in% dados_emendas
    )
  
  # análise dos dados:
  if(FALSE) {
    sum(dados_mesclados$bo_possui_emenda)
    
    names(dados_mesclados)
    
    dados_mesclados %>% 
      mutate(Ano = year(dmy(DIA_FIM_VIGENC_CONV))) %>% 
      group_by(Ano) %>% 
      summarise(Per = mean(bo_possui_emenda, rm.na = TRUE)) %>% 
      print(n = 30)
  }
  
  
  # Limpa memória
  rm(dados_convenio, dados_proposta, dados_emendas)
  gc()
  
  
  # Resgata o ID já existente das OSC
  idControl <- tbl(conexao_mosc, "tb_osc") %>% 
    select(id_osc, cd_identificador_osc) %>% 
    collect() %>% 
    mutate(cd_identificador_osc = str_pad(as.character(cd_identificador_osc), 
                                          width = 14, 
                                          side = "left", 
                                          pad = "0"))
  
  # Criar a variável fonte_carga
  fonte_carga <-  paste0("SICONV/MPOG ", today())
  
  
  # Organiza os dados
  transferegov_tidy <- dados_mesclados %>% 
    
    # Algumas variáveis, basta alterar o nome:
    rename(
      cd_identificador_osc = IDENTIF_PROPONENTE,
      nr_valor_captado_projeto = VL_REPASSE_CONV,
      nr_valor_total_projeto = VL_GLOBAL_CONV,
      cd_municipio = COD_MUNIC_IBGE,
      nr_numero_proposta = NR_PROPOSTA,
      tx_numero_convenio = NR_CONVENIO
    ) %>% 
    
    # Resgata o id_osc antigo.
    mutate(
      cd_identificador_osc = str_pad(as.character(cd_identificador_osc), 
                                     width = 14, 
                                     side = "left", 
                                     pad = "0"), 
      # Convênios alfanuméricos (ex.: 7AACHS) ficam com NA no campo inteiro
      nr_numero_instrumento = suppressWarnings(as.integer(tx_numero_convenio))
    ) %>% 
    
    left_join(idControl, by = "cd_identificador_osc") %>% 
    
    # Exclui as organizações que não são OSC
    dplyr::filter(!is.na(id_osc)) %>% 
    
    # Formata dados:
    mutate(
      tx_nome_projeto = paste0("Parceria ", tx_numero_convenio),
      
      cd_status_projeto = case_when(
        
        SIT_CONVENIO %in% c(
          "Proposta/Plano de Trabalho Aprovado",
          "Proposta/Plano de Trabalho Complementado Enviado para Análise"
        ) ~ 3, # Proposta
        
        SIT_CONVENIO %in% c(
          "Em execução", "Assinado", 
          "Assinado Pendente Registro TV Siafi", 
          "Assinatura Pendente Registro TV Siafi"
        ) ~ 4, # Projeto em Andamento
        
        SIT_CONVENIO %in% c(
          "Inadimplente", "Aguardando Prestação de Contas", 
          "Prestação de Contas Aprovada",
          "Prestação de Contas Aprovada com Ressalvas", 
          "Prestação de Contas em Análise",
          "Prestação de Contas em Complementação", 
          "Prestação de Contas enviada para Análise",
          "Prestação de Contas Iniciada Por Antecipação", 
          "Prestação de Contas Rejeitada",
          "Prestação de Contas Concluída",
          "Prestação de Contas Comprovada em Análise"
        ) ~ 2, # Finalizado
        
        SIT_CONVENIO %in% c("Cancelado", "Convênio Anulado",
          "Convênio Rescindido"
        ) ~ 1, # Arquivado,  cancelado ou indeferido
        
        TRUE ~ 5, # Outro
      ),
      
      # Converte datas
      dt_data_inicio_projeto = dmy(DIA_INIC_VIGENC_CONV),
      dt_data_fim_projeto = dmy(DIA_FIM_VIGENC_CONV),
      
      # Variáveis não disponíveis
      # (precisam ser inseridas pelo usuário)
      tx_link_projeto = NA_character_,
      nr_total_beneficiarios = NA_integer_,
      cd_abrangencia_projeto = NA_integer_,
      cd_zona_atuacao_projeto = NA_integer_,
      tx_metodologia_monitoramento = NA_character_,
      tx_status_projeto_outro = NA_character_, # TODO: o que é essa variável?
      
      # Substituir aspas simples ' por aspas duplas " na coluna OBJETO_PROPOSTA
      OBJETO_PROPOSTA = str_replace_all(OBJETO_PROPOSTA, "'", '"'),
      tx_descricao_projeto = OBJETO_PROPOSTA,
      
      # Coloca o número do convênio e da proposta do id exeterno
      tx_identificador_projeto_externo = paste0(
        "proposta:", ID_PROPOSTA, "|", "convenio:", tx_numero_convenio),
      bo_oficial = TRUE,
      cd_uf = as.integer(str_sub(as.character(cd_municipio), 1, 2)),
      
      # Campos ft
      ft_status_projeto = fonte_carga,
      ft_nome_projeto = fonte_carga,
      ft_data_inicio_projeto = fonte_carga,
      ft_data_fim_projeto = fonte_carga,
      ft_link_projeto = NA_character_,
      ft_total_beneficiarios = NA_character_,
      ft_valor_captado_projeto = fonte_carga,
      ft_valor_total_projeto = fonte_carga,
      ft_abrangencia_projeto = NA_character_,
      ft_zona_atuacao_projeto = NA_character_,
      ft_descricao_projeto = fonte_carga,
      ft_metodologia_monitoramento = NA_character_,
      ft_identificador_projeto_externo = fonte_carga,
      ft_municipio = fonte_carga,
      ft_uf = fonte_carga,
      ft_numero_proposta = fonte_carga,
      ft_numero_instrumento = fonte_carga,
      ft_possui_emenda = fonte_carga,
    ) %>% 
    
    # Ajusta os tipos para a tabela de destino (campos inteiros):
    mutate(
      cd_status_projeto = as.integer(cd_status_projeto),
      cd_municipio = as.integer(cd_municipio)
    ) %>% 
    
    # Organiza dados por início do projeto:
    arrange(dt_data_inicio_projeto) %>% 
    
    # Seleciona colunas e arruma a ordem
    select(
      id_osc,
      tx_nome_projeto,
      ft_nome_projeto,
      cd_status_projeto,
      # SIT_CONVENIO,
      ft_status_projeto,
      dt_data_inicio_projeto,
      ft_data_inicio_projeto,
      dt_data_fim_projeto,
      ft_data_fim_projeto,
      tx_link_projeto,
      ft_link_projeto,
      nr_total_beneficiarios,
      ft_total_beneficiarios,
      nr_valor_captado_projeto,
      ft_valor_captado_projeto,
      nr_valor_total_projeto,
      ft_valor_total_projeto,
      cd_abrangencia_projeto,
      ft_abrangencia_projeto,
      cd_zona_atuacao_projeto,
      ft_zona_atuacao_projeto,
      tx_descricao_projeto,
      ft_descricao_projeto,
      ft_metodologia_monitoramento,
      tx_metodologia_monitoramento,
      tx_identificador_projeto_externo,
      ft_identificador_projeto_externo,
      bo_oficial,
      tx_status_projeto_outro,
      cd_municipio,
      ft_municipio,
      cd_uf,
      ft_uf,
      bo_possui_emenda,
      ft_possui_emenda,
      nr_numero_proposta,
      ft_numero_proposta,
      nr_numero_instrumento,
      ft_numero_instrumento,
      ID_PROPOSTA,
    )
  
  # Cria nova chave primária para os dados:
  
  # A chave do convênio é o ID_PROPOSTA (único no TransfereGov). Ele também
  # está gravado em 'tx_identificador_projeto_externo' no banco. Não se usa
  # o número do convênio, pois alguns são alfanuméricos (ex.: 7AACHS).
  assert_that(!anyDuplicated(transferegov_tidy$ID_PROPOSTA), 
              msg = "'ID_PROPOSTA' duplicado nos dados do TransfereGov")
  
  ## Baixa chaves antigas:
  idProjetos <- tbl(conexao_mosc, "tb_projeto") %>% 
    select(id_projeto, cd_status_projeto, tx_identificador_projeto_externo) %>% 
    collect() %>% 
    rename(old_id = id_projeto) %>% 
    mutate(
      ID_PROPOSTA = as.numeric(str_extract(
        tx_identificador_projeto_externo, "(?<=proposta:)[0-9]+"))
    ) %>% 
    dplyr::filter(!is.na(ID_PROPOSTA)) %>% 
    
    # Conta as linhas de cada par (id, proposta) no banco
    add_count(old_id, ID_PROPOSTA, name = "n_linhas") %>% 
    
    # Se houver mais de um id para a mesma proposta, mantém o menor
    arrange(old_id) %>% 
    distinct(ID_PROPOSTA, .keep_all = TRUE) %>% 
    
    # Se o mesmo id estiver ligado a mais de uma proposta (vínculos
    # legados), mantém a proposta mais frequente. As demais recebem id novo
    arrange(old_id, desc(n_linhas), ID_PROPOSTA) %>% 
    distinct(old_id, .keep_all = TRUE) %>% 
    
    mutate(
      # Verifica se há casos de projetos do MOSC que "desapareceram" do
      # TransfereGOV (ou deixaram de ser convênios firmados):
      check_missing = !(ID_PROPOSTA %in% transferegov_tidy$ID_PROPOSTA),
      
      # Só vale para projetos já cadastrados com status diferente de 6:
      check_missing = check_missing & (cd_status_projeto %in% c(1, 2, 3, 4, 5))
    ) %>% 
    select(old_id, ID_PROPOSTA, check_missing)
  
  # sum(idProjetos$check_missing)
  
  # Base para se alterar o status de projetos excluídos da base
  alterar_status <- idProjetos %>% 
    dplyr::filter(check_missing) %>% 
    mutate(id_projeto = old_id, 
           cd_status_projeto = 6L, 
           ft_status_projeto = fonte_carga) %>% 
    select(id_projeto, cd_status_projeto, ft_status_projeto)
  
  # Insere id nos convênios existentes:
  tb_projeto <- transferegov_tidy %>% 
    left_join(select(idProjetos, old_id, ID_PROPOSTA), by = "ID_PROPOSTA") %>% 
    rename(id_projeto = old_id) %>% 
    select(-ID_PROPOSTA) %>% 
    bind_rows(alterar_status)
  
  # sum(is.na(tb_projeto$id_projeto))
  # nrow(tb_projeto) - sum(is.na(tb_projeto$id_projeto))
  
  # Insere novos IDs, a partir do maior id de TODA a tabela do banco (não só
  # dos projetos já ligados ao TransfereGOV), para evitar colisões:
  max_id <- tbl(conexao_mosc, "tb_projeto") %>% 
    summarise(max_id = max(id_projeto, na.rm = TRUE)) %>% 
    pull(max_id) %>% 
    as.integer()
  
  sem_id <- is.na(tb_projeto$id_projeto)
  tb_projeto$id_projeto[sem_id] <- max_id + seq_len(sum(sem_id))
  
  assert_that(!anyDuplicated(tb_projeto$id_projeto), 
              msg = "Há 'id_projeto' duplicado em 'tb_projeto'")
  
  rm(idProjetos, transferegov_tidy, alterar_status, fonte_carga, max_id, 
     sem_id)
  
  # Salva arquivos de endereços das OSC
  if(definicoes$salva_backup) {
    saveRDS(tb_projeto, glue("{diretorio_att}output_files/tb_projeto.RDS"))
  }
  
  rm(dados_mesclados, idControl)
  gc()
  # ls()
  
  processos_att_atual <- unique(c(processos_att_atual[processos_att_atual != 120], 121))
  
  if(!definicoes$att_teste) atualiza_processos_att(
    TipoAtt = "fim", 
    id_att = id_presente_att, 
    id_processo = 12, 
    path_file_backup = if(definicoes$salva_backup) {
      glue("{diretorio_att}output_files/tb_projeto.RDS")
    } else NULL)
  
  message("Fim : ", format(now(), "%Y-%m-%d %H:%M:%S"))

} else {
  
  # Caso o processo já tenha sido feito anteriormente ####
  assert_that(exists("tb_projeto") || 
                file.exists(
                  glue("{diretorio_att}output_files/tb_projeto.RDS")),
              
              msg = glue("Não foi encontrado o objeto 'tb_projeto' na ", 
                         "memória ou em arquivos backup. Verificar porque o ", 
                         "processo 12 consta como concluído!")) %>% 
    if(.)  message("Extração dos dados do TransfedeGov realizada ", 
                   "anteriormente!")
  
}


# Fim ####
