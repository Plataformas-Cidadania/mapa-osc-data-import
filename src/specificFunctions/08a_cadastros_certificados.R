# Instituto de Economia Aplicada - IPEA

#> Objetivo do Script: processa cadastros e certificados utilizados pelo MOSC
#> como CEBAS, CNES, OSCIP, CENAS etc.

# Autor do Script: Murilo Junqueira 
# (m.junqueira@yahoo.com.br; murilo.junqueira@ipea.gov.br)

# Data de Criação do Scrip: 2026-11-05
 
# Referência geral de dados abertos do governo federal:
#   https://centralpaineis.cgu.gov.br/visualizar/dadosabertos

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
  
  # Funções necessárias:
  source("src/generalFunctions/baixa_arquivo.R")
  source("src/generalFunctions/extrai_info_pagina.R")
  source("src/generalFunctions/cria_novos_ids.R")
  
  
  
  message("Processamento de Cadastros e Certificados")
  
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
  
  # Tabela de conversão de nomes de variáveis
  
  ConversaoCamposImport <- fread("tab_auxiliares/ConversaoCamposImport.csv")
  
  # Resgata o ID já existente das OSC
  idControl <- tbl(conexao_mosc, "tb_osc") %>% 
    select(id_osc, cd_identificador_osc) %>% 
    collect() %>% 
    mutate(cd_identificador_osc = str_pad(as.character(cd_identificador_osc), 
                                          width = 14, 
                                          side = "left", 
                                          pad = "0"))
  
  # Dados Existes dos certificados
  tb_certificado_old <- tbl(conexao_mosc, "tb_certificado") %>% 
    collect()
  
  # Arquivos na pasta "input_files_next"
  input_files <- list.files("input_files_next/") |> 
    str_subset("^~", negate = TRUE)
  
  
  # Banco de dados para agregar dados dos cadastros e certificados
  tb_certificado <- tibble()
  
  
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  ## CNEAS ####
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  
  # Estou usanda a tabela do site abaixo:
  # https://aplicacoes.mds.gov.br/cneas/publico/xhtml/consultapublica/pesquisar.jsf
  
  # TODO :
  #> Atualizar para os dados do portal de dados abertos do MDS, assim que ele
  #> voltar ao ar:
  #> https://dados.gov.br/dados/conjuntos-dados/cneas--cadastro-nacional-de-entidades-de-assistencia-social
  
  
  if( any(str_detect(tolower(input_files), "cneas")) ) {
   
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
      
      # Mantém só quem está no idControl (universo do MOSC); as demais
      # entidades do CNEAS não são OSC e não entram nos dados
      filter(!is.na(id_osc)) |> 
      
      select(
        id_certificado,
        id_osc,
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
    
    # OSCs presentes no novo carregamento (id_osc já inserido no cneas_data_tidy)
    id_osc_cneas_novo <- cneas_data_tidy %>% 
      filter(!is.na(id_osc)) %>% 
      pull(id_osc) %>% 
      unique()
    
    # Registros de atualização: mantém id_certificado e demais campos do
    # banco, e encerra o certificado na data de referência do carregamento.
    # '.env$' é necessário porque tb_certificado_old também tem uma coluna
    # chamada dt_dados_certificado (que sobrescreveria o objeto do ambiente).
    cneas_perdidos <- cneas_ativos_old %>% 
      filter(!id_osc %in% id_osc_cneas_novo) %>% 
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
    
    rm(cneas_ativos_old, id_osc_cneas_novo, cneas_perdidos)
    
    
    # Chave de identificação ('id_certificado') 
    
    # Checagem: uma linha por organização e certificado antes de criar os ids
    assert_that(
      nrow(distinct(cneas_data_tidy, id_osc, cd_certificado)) == 
        nrow(cneas_data_tidy),
      msg = "CNEAS: id_osc repetido antes de criar o id_certificado"
    )
    
    # Resgata o id_certificado já existente em tb_certificado_old (chave:
    # id_osc + cd_certificado, a mesma usada no 10b) e cria ids novos
    # (máximo do banco + 1) para o restante. A função cria a coluna 'chave',
    # que é removida em seguida.
    cneas_data_tidy <- cneas_data_tidy %>% 
      cria_novos_ids(
        campos_chave = c("id_osc", "cd_certificado"),
        id_campo = "id_certificado",
        dados_old = tb_certificado_old
      ) %>% 
      select(-chave) %>% 
      select(id_certificado, everything())
    
    # Checagem: id_certificado completo e único
    assert_that(
      !anyNA(cneas_data_tidy$id_certificado),
      !anyDuplicated(cneas_data_tidy$id_certificado),
      msg = "id_certificado do CNEAS com NA ou duplicado"
    )
    
    # Insere dados novos dos certificados
    tb_certificado <- bind_rows(tb_certificado, cneas_data_tidy)
    
    # Move o arquivo de dados CNEAS para 'input_files'
    file.rename(
      from = cneas_input_file,
      to = paste0(diretorio_att, "input_files/", 
                  str_remove(cneas_input_file, "^input_files_next/"))
    )
    
    # Limpa Memória
    # Remove os objetos do CNEAS (os dados já estão em tb_certificado)
    rm(cneas_input_file, cneas_data_raw, cneas_data_tidy,
       dt_dados_certificado, FonteCNEAS)
    
  }
  
  
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  ## CNES ####
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  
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
  
  message("Baixando arquivo CNES")
  
  # Download do arquivo (caso não tiver sido baixado). O ZIP fica guardado
  # na pasta de backup da atualização. A baixa_arquivo só grava o destino
  # depois de validar o ZIP, então uma falha não deixa arquivo parcial.
  if(!file.exists(path_destino)) {
    tryCatch(
      baixa_arquivo(url_cnes, path_destino, referer = referer_cnes),
      error = function(e) {
        stop(glue("Falha no download do CNES ({url_cnes}): ",
                  "{conditionMessage(e)}"), call. = FALSE)
      }
    )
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
  
  cnes_data_raw <- dados_cnes %>% 
    select(NU_CNPJ, NU_CNPJ_MANTENEDORA, CO_MOTIVO_DESAB) %>% 
    filter(str_squish(coalesce(CO_MOTIVO_DESAB, "")) == "") %>% 
    mutate(
      # Padroniza o CNPJ: só dígitos, 14 caracteres (zeros à esquerda)
      across(c(NU_CNPJ, NU_CNPJ_MANTENEDORA), 
             ~ str_remove_all(.x, "\\D")),
      across(c(NU_CNPJ, NU_CNPJ_MANTENEDORA), 
             ~ if_else(str_length(.x) > 0, 
                       str_pad(.x, width = 14, side = "left", pad = "0"),
                       NA_character_)),
      
      # O Mapa trabalha com o CNPJ do estabelecimento, que tem prioridade.
      # O da mantenedora só entra se o estabelecimento não tiver CNPJ próprio
      # ou se o CNPJ dele não casar com nenhuma OSC (idControl). Assim, cada
      # estabelecimento gera no máximo um CNPJ.
      cd_identificador_osc = case_when(
        NU_CNPJ %in% idControl$cd_identificador_osc ~ NU_CNPJ,
        NU_CNPJ_MANTENEDORA %in% idControl$cd_identificador_osc ~ 
          NU_CNPJ_MANTENEDORA,
        TRUE ~ NA_character_
      )
    ) %>% 
    # Descarta quem não é OSC e deixa uma linha por CNPJ
    filter(!is.na(cd_identificador_osc)) %>% 
    distinct(cd_identificador_osc)
  
  # Checagem: contagens e nenhum CNPJ repetido
  message(glue(
    "CNES: {n_cnes_total} estabelecimentos no arquivo, {n_cnes_desab} ",
    "desabilitados removidos e {nrow(cnes_data_raw)} CNPJs de OSC distintos"
  ))
  
  assert_that(
    !anyDuplicated(cnes_data_raw$cd_identificador_osc),
    msg = "CNES: ainda há CNPJ repetido após a deduplicação"
  )
  
  # Data de início do certificado (REGRA PROVISÓRIA, a ser rediscutida
  # internamente): o CNES não traz datas, pois é um cadastro e não um
  # certificado. Na primeira vez que a OSC aparece, vale a data da carga
  # (hoje). Depois, mantém-se a data que já está no banco, que nunca é
  # sobrescrita.
  dt_inicio_cnes_old <- tb_certificado_old %>% 
    filter(cd_certificado == 10, !is.na(dt_inicio_certificado)) %>% 
    arrange(dt_inicio_certificado) %>% 
    distinct(id_osc, .keep_all = TRUE) %>% 
    select(id_osc, dt_inicio_old = dt_inicio_certificado)
  
  # Arruma os dados (mesmo formato do cneas_data_tidy)
  cnes_data_tidy <- cnes_data_raw %>% 
    # Mantém só quem está no idControl (universo do MOSC)
    inner_join(idControl, by = "cd_identificador_osc") %>% 
    left_join(dt_inicio_cnes_old, by = "id_osc") %>% 
    mutate(
      id_certificado = NA_integer_,
      cd_certificado = 10,
      dt_inicio_certificado = coalesce(dt_inicio_old, dt_hoje_cnes),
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
  
  cnes_perdidos <- cnes_ativos_old %>% 
    filter(!id_osc %in% cnes_data_tidy$id_osc) %>% 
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
    nrow(distinct(cnes_data_tidy, id_osc, cd_certificado)) == 
      nrow(cnes_data_tidy),
    msg = "CNES: id_osc repetido antes de criar o id_certificado"
  )
  
  # O dados_old inclui o tb_certificado (CNEAS já inserido) para que os ids
  # novos continuem depois do máximo e não colidam com os do CNEAS.
  cnes_data_tidy <- cnes_data_tidy %>% 
    cria_novos_ids(
      campos_chave = c("id_osc", "cd_certificado"),
      id_campo = "id_certificado",
      dados_old = bind_rows(tb_certificado_old, tb_certificado)
    ) %>% 
    select(-chave) %>% 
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
     dt_inicio_cnes_old, cnes_data_tidy, cnes_ativos_old, cnes_perdidos)

  rm(url_cnes, path_destino, json_cnes, con_cnes, dt_att_cnes)
  gc()
  
  
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  ## CEBAS - Educação ####
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  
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
  
  # TODO : verificar se em algum momento essa base vai para o portal de dados
  # abertos da saúde.
  
  # Baixei dados de:
  # https://siscebas.saude.gov.br/siscebas/consulta-publica-por-cnpj
  
  # Estou aqui !!!! ####
  
  
  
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
    
    # Certificados ativos pela nova carga (mesmo formato do cneas_data_tidy)
    cebas_saude_data_tidy <- cebas_saude_data_raw %>% 
      filter(bo_certificado_ativo) %>% 
      mutate(
        # O início do certificado é a data de publicação do ato
        dt_dados_certificado = dt_dados_certificado,
        dt_status_certificado = as_date(definicoes$data_dados_referencia[[1]]),
        
        cd_certificado = 3,
        bo_oficial = TRUE,
        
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
      
      # Insere o id_osc e mantém só quem está no universo do MOSC
      left_join(idControl, by = "cd_identificador_osc") %>% 
      filter(!is.na(id_osc)) %>% 
      
      select(
        id_certificado,
        id_osc,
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
    
    # Checagem: ativos sem data de publicação (início fica NA, sem inventar)
    message(glue(
      "CEBAS-Saúde: {nrow(cebas_saude_data_tidy)} certificados ativos de OSC ",
      "({sum(is.na(cebas_saude_data_tidy$dt_inicio_certificado))} sem data ",
      "de publicação)"
    ))
    
    
    # Certificados CEBAS-Saúde já existentes no banco (cd 3)
    
    # Atualiza os registros antigos com base na nova carga. O banco repete
    # cada linha várias vezes (mesmo id_certificado), então fica uma só.
    cebas_saude_old <- tb_certificado_old %>% 
      filter(cd_certificado == 3) %>% 
      distinct(id_certificado, .keep_all = TRUE)
    
    assert_that(
      !anyDuplicated(cebas_saude_old$id_osc),
      msg = "CEBAS-Saúde: mais de um certificado antigo por organização"
    )
    
    # Diferença entre datas, tratando NA (TRUE se só um dos lados é NA)
    dif_data <- function(a, b) coalesce(a != b, xor(is.na(a), is.na(b)))
    
    # Datas da nova carga, para as organizações que estão no arquivo
    cebas_saude_datas_novas <- cebas_saude_data_raw %>% 
      inner_join(idControl, by = "cd_identificador_osc") %>% 
      select(id_osc, 
             dt_inicio_novo = dt_inicio_certificado, 
             dt_fim_novo = dt_fim_certificado)
    
    # Registros antigos de organizações que NÃO estão ativas pela nova carga.
    # O certificado deixa de ser ativo, e as datas são atualizadas só se o
    # arquivo trouxer data (a data de fim é a final da vigência legal, e não
    # a data em que o CNPJ deixou de aparecer no arquivo). Os que estão
    # ativos já entram em cebas_saude_data_tidy, com o mesmo id_certificado.
    # '.env$' é necessário porque tb_certificado_old também tem a coluna
    # dt_dados_certificado.
    cebas_saude_atualiza <- cebas_saude_old %>% 
      filter(!id_osc %in% cebas_saude_data_tidy$id_osc) %>% 
      left_join(cebas_saude_datas_novas, by = "id_osc") %>% 
      mutate(
        dt_inicio_atual = coalesce(dt_inicio_novo, dt_inicio_certificado),
        dt_fim_atual = coalesce(dt_fim_novo, dt_fim_certificado),
        
        inicio_mudou = dif_data(dt_inicio_atual, dt_inicio_certificado),
        fim_mudou = dif_data(dt_fim_atual, dt_fim_certificado),
        era_ativo = !(bo_certificado_ativo %in% FALSE),
        mudou = era_ativo | inicio_mudou | fim_mudou
      )
    
    # Checagem: coerência entre o banco antigo e a nova carga
    message(glue(
      "CEBAS-Saúde: {nrow(cebas_saude_old)} certificados no banco; ",
      "{sum(cebas_saude_old$id_osc %in% cebas_saude_data_tidy$id_osc)} ",
      "ativos pela nova carga; {sum(cebas_saude_atualiza$era_ativo)} ",
      "encerrados (não constavam como inativos); ",
      "{sum(cebas_saude_atualiza$inicio_mudou)} datas de início e ",
      "{sum(cebas_saude_atualiza$fim_mudou)} datas de fim alteradas; ",
      "{sum(!cebas_saude_atualiza$mudou)} sem mudança"
    ))
    
    cebas_saude_atualiza <- cebas_saude_atualiza %>% 
      filter(mudou) %>% 
      mutate(
        bo_certificado_ativo = FALSE,
        
        ft_inicio_certificado = if_else(inicio_mudou, FonteCEBASSaude, 
                                        ft_inicio_certificado),
        ft_fim_certificado = if_else(fim_mudou, FonteCEBASSaude, 
                                     ft_fim_certificado),
        dt_inicio_certificado = dt_inicio_atual,
        dt_fim_certificado = dt_fim_atual,
        
        dt_status_certificado = as_date(definicoes$data_dados_referencia[[1]]),
        dt_dados_certificado = .env$dt_dados_certificado
      ) %>% 
      select(all_of(names(cebas_saude_data_tidy)))
    
    # Acrescenta as atualizações ao cebas_saude_data_tidy (linhas com
    # id_certificado preenchido são atualização; NA, inserção)
    cebas_saude_data_tidy <- bind_rows(cebas_saude_data_tidy, 
                                       cebas_saude_atualiza)
    
    rm(cebas_saude_old, cebas_saude_datas_novas, cebas_saude_atualiza, 
       dif_data)
    
    
    # Chave de identificação ('id_certificado')
    
    assert_that(
      nrow(distinct(cebas_saude_data_tidy, id_osc, cd_certificado)) == 
        nrow(cebas_saude_data_tidy),
      msg = "CEBAS-Saúde: id_osc repetido antes de criar o id_certificado"
    )
    
    # O dados_old inclui o tb_certificado (CNEAS e CNES já inseridos) para
    # que os ids novos não colidam com os deles.
    cebas_saude_data_tidy <- cebas_saude_data_tidy %>% 
      cria_novos_ids(
        campos_chave = c("id_osc", "cd_certificado"),
        id_campo = "id_certificado",
        dados_old = bind_rows(
          distinct(tb_certificado_old, id_certificado, .keep_all = TRUE), 
          tb_certificado)
      ) %>% 
      select(-chave) %>% 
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
      "tb_certificado ({sum(is.na(cebas_saude_data_tidy$id_certificado))} ",
      "sem id)"
    ))
    
    # Move o arquivo de dados CEBAS-Saúde para 'input_files'
    file.rename(
      from = cebas_saude_input_file,
      to = paste0(diretorio_att, "input_files/", 
                  str_remove(cebas_saude_input_file, "^input_files_next/"))
    )
    
    # Limpa Memória
    rm(cebas_saude_input_file, cebas_saude_data_raw, cebas_saude_data_tidy,
       dt_dados_certificado, dt_hoje_cebas_saude, FonteCEBASSaude)
    
  }
  
  
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  ## CEBAS - Assistência Social ####
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  
  
  # O portal de dados abertos está bloqueado:
  # TODO : usar os dados aqui quando os dados forem liberados.
  # https://dados.gov.br/dados/conjuntos-dados/certificacao-de-entidades-beneficentes-de-assistencia-social---cebas
  
  
  
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  ## Finaliza a rotina ####
  #~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  
  # Salva arquivo Backup ####
  path_file_backup <- glue("{diretorio_att}intermediate_files/Tb_OSC_Full.RDS")
  
  if(definicoes$salva_backup) saveRDS(Tb_OSC_Full, path_file_backup)
  
  # Atualiza controle de processos ####
  processos_att_atual <- unique(c(processos_att_atual[processos_att_atual != 20], 21))

  # Atualiza controle de processos (tb_processos_atualizacao)  
  if(!definicoes$att_teste) atualiza_processos_att(
    TipoAtt = "fim", 
    id_att = id_presente_att, 
    id_processo = 2, 
    path_file_backup = ifelse(definicoes$salva_backup, path_file_backup, NULL))
  
  
  rm(path_file_backup)
  rm(baixa_arquivo, extrai_info_pagina, cria_novos_ids)
  gc()
  
  } else {
    
    # Caso o processo já tenha sido feito anteriormente ####
    assert_that(exists("Tb_OSC_Full") || 
                  file.exists(
                    glue("{diretorio_att}intermediate_files/Tb_OSC_Full.RDS")), # TODO: arrumar
                
                msg = glue("")) %>% 
      if(.)  message("Processamento de Cadastros e Certificados já feito anteriormente")
    
  }

# Fim ####
  