# Função para atualizar o 

# By Murilo Junqueira (m.junqueira@yahoo.com.br)

# Created at 2024-02-18

library(tidyverse)
library(data.table)
library(stringr)
library(DBI)
library(RODBC)
library(RPostgres)
library(tictoc)
library(lubridate)
library(assertthat)


# Debug:
# Conexao = conexao_mosc
# DadosNovos = tb_dados_gerais
# Chave = "id_osc"
# Table_NameAntigo = "tb_dados_gerais"
# verbose = TRUE
# samples = TRUE
# deleterows = FALSE
# GeoVar = NULL
# LimiteTabelaTemp = 50000
# TamanhoLote = 5000
# MaxGruposValor = 50
# TamanhoLoteUnnest = 1000000
# MinColsBloco = 2
# ls()

# DadosNovos = tb_localizacao
# Chave = "id_osc"
# Table_NameAntigo = "tb_localizacao"
# GeoVar = c("geo_localizacao")



AtualizaDados <- function(Conexao, 
                          DadosNovos, 
                          Chave, 
                          Table_NameAntigo, 
                          verbose = FALSE, 
                          samples = TRUE, 
                          deleterows = FALSE, 
                          GeoVar = NULL, 
                          LimiteTabelaTemp = 50000,
                          TamanhoLote = 5000,
                          MaxGruposValor = 50,
                          TamanhoLoteUnnest = 1000000,
                          MinColsBloco = 2
                          ) {
  
  
  message("Início da atualização: ", format(now(), "%Y-%m-%d %H:%M:%S"))
  
  tic.clearlog()
  
  # Função auxiliar que formata o tempo decorrido em português
  assert_that(file.exists("src/generalFunctions/formata_tempo.R"))
  source("src/generalFunctions/formata_tempo.R")
  
  # Cria tabela temporária (só existe na sessão do banco, não grava nada
  # fisicamente), com os mesmos tipos da tabela de destino. Colunas
  # geográficas entram como texto (WKT).
  
  CriaTabelaTemp <- function(Conexao, Tabela, Dados, Nome, ColsGeo = NULL) {
    # Debug:
    # Tabela <- Table_NameAntigo
    # Dados <- DadosNovos[PrecisaAtt, c(Chave, Att_Cols)]
    # Nome <- NomeTemp
    # ColsGeo = NULL
    
    # Lista de colunas: geo vira texto, as demais mantêm o tipo do banco
    exprs <- names(Dados) |> 
      map_chr(\(col) {
        id <- as.character(dbQuoteIdentifier(Conexao, col))
        if(col %in% ColsGeo) paste0("NULL::text AS ", id) else id
      })
    
    dbExecute(Conexao, paste0("DROP TABLE IF EXISTS pg_temp.", Nome, ";"))
    
    dbExecute(
      Conexao, 
      paste0(
        "CREATE TEMPORARY TABLE ", Nome, " AS SELECT ",
        paste(exprs, collapse = ", "), " FROM ",
        dbQuoteIdentifier(Conexao, Tabela), " WITH NO DATA;"
        )
    )
    
    # Envia os dados (COPY) para a tabela temporária
    dbAppendTable(Conexao, Nome, as.data.frame(Dados))
    
    rm(exprs)
    return(invisible(Nome))
  }
  
  # Converte as chaves em um único literal de array do Postgres, por
  # exemplo '{1,2,3}'::integer[]. O servidor lê o literal de uma só vez, bem
  # mais rápido do que ARRAY[1, 2, 3], que gera uma expressão por chave.
  LiteralArray <- function(Conexao, Chaves, TipoChave) {
    
    Elementos <- if(is.numeric(Chaves) && !is.integer(Chaves)) {
      format(Chaves, scientific = FALSE, trim = TRUE)
    } else if(is.numeric(Chaves) || inherits(Chaves, "integer64")) {
      as.character(Chaves)
    } else {
      # Texto: aspas duplas, com barra e aspas escapadas
      Escapado <- str_replace_all(as.character(Chaves), "([\\\\\"])", "\\\\\\1")
      paste0("\"", Escapado, "\"")
    }
    
    Literal <- paste0(
      dbQuoteLiteral(Conexao, 
                     paste0("{", paste(Elementos, collapse = ","), "}")), 
      "::", TipoChave, "[]")
    
    rm(Elementos)
    return(Literal)
  }
  
  # Monta a fonte de valores novos (colunas 'chave' e 'val') para o UPDATE.
  # Se muitas linhas compartilham o mesmo valor, cada valor é escrito uma só
  # vez, seguido da lista de chaves ("para estas linhas, o valor x"). Caso
  # contrário, usa a lista VALUES (uma linha por chave). Com Agrupar = TRUE
  # usa sempre a forma agrupada.
  FonteValores <- function(Conexao, Chaves, Valores, TipoChave, 
                           Agrupar = FALSE) {
    # Chaves <- Chaves[Lotes[[j]]]
    # Valores <- Valores[Lotes[[j]]]
    # TipoChave <- "integer"
    # Agrupar <- TRUE
    
    Valores <- as.character(Valores)
    
    # Agrupa as posições das linhas pelo valor novo
    Grupos <- split(seq_along(Chaves), Valores)
    
    if(Agrupar || length(Grupos) <= length(Chaves) / 2) {
      
      Partes <- map_chr(
        seq_along(Grupos), 
        \(i) {
          paste0("SELECT unnest(", 
                 LiteralArray(Conexao, Chaves[Grupos[[i]]], TipoChave), 
                 ") AS chave, ", 
                 dbQuoteLiteral(Conexao, names(Grupos)[i]), "::text AS val")
        })
      
      Fonte <- paste0("(", paste(Partes, collapse = "\nUNION ALL\n"), ") AS v")
      
    } else {
      
      Fonte <- paste0(
        "(VALUES\n", 
        paste0("(", dbQuoteLiteral(Conexao, Chaves), ", ",
               dbQuoteLiteral(Conexao, Valores), ")", collapse = ",\n"), 
        "\n) AS v(chave, val)")
    }
    
    rm(Grupos)
    return(Fonte)
  }
  
  
  # ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  # Preparação da função ####
  # ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  
  # Abaixo está uma série de teste para evitar inconsistências e erros no
  # código.
  
  # Vamos começar verificando a conexão e a existência da tabela a se atualizar
  
  ## Checa se a conexão está funcionando
  assert_that(class(Conexao)[1] == "PqConnection")
  assert_that(DBI::dbIsValid(Conexao))
  
  # Se tiver variável geográfica, verificar se a função do postgis está funcionando
  if(!is.null(GeoVar)) {
    TesteFuncGeo <- try(dbGetQuery(Conexao, "SELECT public.ST_MakePoint(-50.3482090039996,-20.7619611619996);"))
    assert_that(!is.error(TesteFuncGeo), 
                msg = "Função 'public.ST_MakePoint' não encontrada")
    rm(TesteFuncGeo)
    
    assert_that(length(GeoVar) == 1, 
                msg = "Por enquanto, somente uma variável geográfica por banco suportada.")
    }
  
  ## Verifica se o nome da tabela a ser atualizada inserida está correto:
  assert_that(is.character(Table_NameAntigo) & length(Table_NameAntigo) == 1)
  Tables <- dbListTables(Conexao)
  assert_that(Table_NameAntigo %in% Tables, 
              msg = "Tabela de atualização não encontrada no banco de dados")
  
  # Baixa dados do banco a se atualizar
  message("Baixando dados antigos...")
  DadosAntigos <- dbGetQuery(Conexao, 
                             paste0("SELECT * FROM ",
                                    Table_NameAntigo,
                                    " LIMIT 5000", 
                                    ";"))
  
  # Verifica se a coluna 'temp_var' está na tabela (possível sujeira de 
  # atualizações incompletas). Se a coluna estiver lá, deleta.
  if('temp_var' %in% names(DadosAntigos)) {
    dbExecute(Conexao, 
              glue(
                "ALTER TABLE {Table_NameAntigo} ",
                "DROP COLUMN IF EXISTS temp_var;"
              ) 
    )
  }
  
  # Vamos verificar agora se os dados a se atualizar e os antigos
  # estão adequados:
  
  ## Checa se a chave primária está em ambos os bancos de dados
  assert_that(Chave %in% names(DadosNovos), 
              msg = "A chave não está na tabela de dados novos")
  
  assert_that(Chave %in% names(DadosAntigos), 
              msg = "A chave não está na tabela de dados antigos")
  
  ## Colunas a se atualizar estão no banco novo:
  Att_Cols <- names(DadosNovos)[names(DadosNovos) %in% names(DadosAntigos)]
  Att_Cols <- Att_Cols[Att_Cols != Chave]
  
  assert_that(length(Att_Cols) > 0, 
              msg = "não há campos a serem atualizados")
  
  # Garante que a chave é única (e não nula) no banco. Com chave repetida, o
  # UPDATE atingiria todas as cópias e o INSERT poderia duplicar linhas.
  message("Verificando unicidade da chave '", Chave, "' no banco...")
  ChaveSQL <- dbQuoteIdentifier(Conexao, Chave)
  TabelaSQL <- dbQuoteIdentifier(Conexao, Table_NameAntigo)
  
  ChavesProblema <- dbGetQuery(
    Conexao, 
    paste0(
      "SELECT ", ChaveSQL, " AS chave, count(*) AS n FROM ", TabelaSQL,
    " GROUP BY ", ChaveSQL, " HAVING count(*) > 1 OR ", ChaveSQL, 
    " IS NULL ORDER BY n DESC LIMIT 20;")
    )
  
  assert_that(
    nrow(ChavesProblema) == 0,
    msg = paste0(
      "A chave '", Chave, "' não é única (ou tem valor nulo) em '", 
      Table_NameAntigo, "'. Exemplos (chave: nº de linhas): ",
      paste0(ChavesProblema$chave, ": ", ChavesProblema$n, collapse = "; "),
      ". Remova as duplicatas antes de atualizar."))
  
  rm(ChavesProblema)
  
  ## Verifica se as colunas novas e antigas são do mesmo tipo:
  
  ### Verifica coluna por coluna
  for (i in Att_Cols) {
    # i <- Att_Cols[1]
    
    # Se for variável geográfica, o tratamento vai ser feito baixo
    if(!(i %in% GeoVar)) {
      assert_that(all(class(DadosAntigos[[i]]) == class(DadosNovos[[i]])), 
                  msg = paste("A coluna", i, "não é do mesmo tipo nos dois", 
                              "bancos de dados")) 
      # class(DadosAntigos[[i]]) 
      # class(DadosNovos[[i]])
    }
  }
  rm(i)
  
  ## Avisa das colunas que não serão atualizadas:
  if(!all(
    names(DadosNovos) %in% names(DadosAntigos)
    )) {
    message(paste0("Os campos '", 
                   paste0(names(DadosAntigos)[!names(DadosAntigos) %in% names(DadosNovos)],
                          collapse = "', '"),
                   "' não estão na tabela de atualização."))  
  }  
  
  
  # Mapear apenas os triggers criados por usuários que estão ATIVOS
  triggers_ativos <- dbGetQuery(
    Conexao, 
    glue("
  SELECT t.tgname 
  FROM pg_trigger t
  JOIN pg_class c ON t.tgrelid = c.oid
  JOIN pg_namespace n ON c.relnamespace = n.oid
  WHERE n.nspname = 'osc' 
    AND c.relname = '{Table_NameAntigo}'
    AND t.tgenabled != 'D' 
    AND t.tgisinternal = false;
")
  ) %>% 
    pull("tgname")
  
  # ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  # Remove linhas que  não estão mais em DadosNovos ####
  # ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  
  if(deleterows) {
    
    message("Remove linhas excluídas da tabela")
    
    ## Cria uma cópia dos dados antigos só com os IDs e 
    ## uma variável de se deve ou não deletar
    DeleteData <- tibble(.rows = nrow(DadosAntigos)) 
    DeleteData[[Chave]] <- DadosAntigos[[Chave]]
    DeleteData[["deletar"]] <- !(DadosAntigos[[Chave]] %in% DadosNovos[[Chave]])
    
    if(sum(DeleteData[["deletar"]]) > 0) {
      
      if(samples) {
        # Amostra de linhas deletadas
        SampleDel <- sample(DeleteData[[Chave]][DeleteData$deletar], min(20, sum(DeleteData$deletar)))
        message("Amostra de linhas deletadas: ", Chave, " == ", 
                paste0(SampleDel, collapse = ", "))
        rm(SampleDel)
      }
      
      ## Faz upload da tabela com as linhas a se deletar
      if(dbExistsTable(Conexao, "deletedata")) dbRemoveTable(Conexao, "deletedata")
      dbWriteTable(Conexao, "deletedata", DeleteData)
      
      # Faz umm join desta tabela com os dados antigos
      
      # Deleta a coluna, se ela existir:
      query_DropCol <- paste0("ALTER TABLE ", Table_NameAntigo, 
                              " DROP COLUMN IF EXISTS deletar;")
      
      if("deletar" %in% names(DadosAntigos)) {
        dbExecute(Conexao, query_DropCol)
      }
      
      # Cria coluna na tabela de dados antigos
      query_AddCol <- paste0("ALTER TABLE ", Table_NameAntigo, 
                             " ADD COLUMN deletar boolean;")
      
      dbExecute(Conexao, query_AddCol)
      
      # Insere a coluna com as linhas para deletar
      query_JoinDelete <- paste0("UPDATE ", Table_NameAntigo, "\n",
                                 " SET deletar = deletedata.deletar", "\n",
                                 " FROM deletedata", "\n",
                                 " WHERE ", Table_NameAntigo, ".", Chave,
                                 " = deletedata.", Chave,
                                 ";")
      # cat(query_JoinDelete)
      
      # query_JoinDelete
      dbExecute(Conexao, query_JoinDelete)
      
      # Deleta as linhas com base na nova coluna
      query_DeleteRows <- paste0("DELETE FROM ", Table_NameAntigo, 
                                 " WHERE deletar;")
      # query_DeleteRows
      LinhasDeletadas <- dbExecute(Conexao, query_DeleteRows)
      
      message(LinhasDeletadas, " linhas deletadas da tabela")
      
      # Deleta a coluna criada
      dbExecute(Conexao, query_DropCol)
      
      # Remove a tabela deletedata
      if(dbExistsTable(Conexao, "deletedata")) dbRemoveTable(Conexao, "deletedata")
      
      rm(query_JoinDelete, query_DropCol, query_DeleteRows, query_AddCol, 
         LinhasDeletadas)
      
    } else {
      message("Nenhuma linha deletada do banco")
    }
    rm(DeleteData)
    
  }
  
  
  
  # ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  # Insere linhas novas que não estavam no banco antigo ####
  # ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  
  message("Inserindo linhas novas no banco")
  
  # Atualiza a tabela, para evitar problemas:
  message("Atualizando novamente os dados")
  DadosAntigos <- dbGetQuery(Conexao, 
                             paste0("SELECT * FROM ",
                                    Table_NameAntigo,
                                    # " LIMIT 500", 
                                    ";"))
  
  # Garante uma única linha por chave antes de inserir (o banco pode não
  # ter restrição de unicidade e duplicatas seriam inseridas)
  DuplicadosNovos <- sum(duplicated(DadosNovos[[Chave]]))
  
  if(DuplicadosNovos > 0) {
    message(DuplicadosNovos, " linhas com '", Chave, "' repetido em ",
            "DadosNovos foram descartadas antes da inserção")
    DadosNovos <- DadosNovos[!duplicated(DadosNovos[[Chave]]), ]
  }
  rm(DuplicadosNovos)
  
  # Extrai as linhas que não estão no banco antigo
  DadosNovos[["AddRows"]] <- !(DadosNovos[[Chave]] %in% DadosAntigos[[Chave]])
  
  if(sum(DadosNovos[["AddRows"]]) > 0) {
    
    if(samples) {
      
      if( sum(DadosNovos[["AddRows"]]) > 20 ) {
        # Amostra de linhas inseridas
        SampleAdd <- sample(DadosNovos[[Chave]][DadosNovos$AddRows], 20)
        message("Amostra de linhas inseridas: ", Chave, " == ", 
                paste0(SampleAdd, collapse = ", "))
        
      } else {
        SampleAdd <- DadosNovos[[Chave]][DadosNovos$AddRows]
        message("Amostra de linhas inseridas: ", Chave, " == ", 
                paste0(SampleAdd, collapse = ", "))
        
      }
      rm(SampleAdd)
    }
    
    ## Avisa das colunas que não serão atualizadas:
    MissingCols <- character(0)
    if(!all(names(DadosNovos) %in% names(DadosAntigos))) {
      MissingCols <- names(DadosAntigos)[!names(DadosAntigos) %in% names(DadosNovos)]
    } 
    
    # Linhas novas a ser inseridas
    AddData <- DadosNovos[DadosNovos[["AddRows"]], ]
    
    # Retira do banco novo colunas que não estão no antigo
    for (j in names(AddData)) {
      # print(j)
      if(!j %in% names(DadosAntigos)) {
        AddData[[j]] <- NULL
      }
    }
    rm(j)
    
    # Insere colunas faltantes
    for (j in MissingCols) {
      # print(j) 
      AddData[[j]] <- NA
    }
    rm(j)
    # names(AddData)
    # names(AddData) %in% names(DadosAntigos)
    # names(DadosAntigos) %in% names(AddData)
    # names(AddData)[names(AddData) %in% names(DadosAntigos)]
    
    # Retira os Triggers para poder atualizar mais rápido
    
    # Desativar ESTRITAMENTE o que estava ativo
    for(trig in triggers_ativos) {
      dbExecute(Conexao, 
                glue("ALTER TABLE {Table_NameAntigo} DISABLE TRIGGER {trig};"))
    }
    rm(trig)
    
    ## Insere linhas (os triggers são reativados mesmo se houver erro):
    tryCatch({
      
      if(!is.null(GeoVar)) {
        # Variável geográfica: o WKT vai para uma tabela temporária (só na
        # sessão) e a conversão para geometria (SRID 4674) é feita pelo
        # PostGIS dentro do próprio INSERT, sem tabela física auxiliar.
        NomeTempIns <- paste0("tmp_ins_", Table_NameAntigo)
        CriaTabelaTemp(Conexao, Table_NameAntigo, AddData, NomeTempIns, 
                       GeoVar)
        ColsIns <- as.character(dbQuoteIdentifier(Conexao, names(AddData)))
        ExprIns <- ifelse(
          names(AddData) %in% GeoVar, 
          paste0("public.ST_GeomFromText(", ColsIns, ", 4674)"), 
          ColsIns)
        AddedRows <- dbExecute(Conexao, paste0(
          "INSERT INTO ", TabelaSQL, " (", paste(ColsIns, collapse = ", "), 
          ") SELECT ", paste(ExprIns, collapse = ", "), 
          " FROM ", NomeTempIns, ";"))
        dbExecute(Conexao, paste0("DROP TABLE IF EXISTS pg_temp.", 
                                  NomeTempIns, ";"))
        rm(NomeTempIns, ColsIns, ExprIns)
      } else {
        AddedRows <- dbAppendTable(Conexao, Table_NameAntigo, AddData)
      }
      
    }, finally = {
      # Reativa exatamente os mesmos triggers que desligamos.
      for (trig in triggers_ativos) {
        dbExecute(Conexao, 
                  glue("ALTER TABLE {Table_NameAntigo} ENABLE TRIGGER {trig};"))
      }
    })
    rm(trig)
    

    message(AddedRows, " linhas novas inseridas na tabela")
    
    rm(AddData, MissingCols, AddedRows)
  } else {
    
    message("Nenhuma linha nova inserida no banco")
    
  }
  
  
  # ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  # Atualiza linhas existentes no banco ####
  # ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  
  message("Iniciando atualização no banco: ")
  
  # Atualiza a tabela, para evitar problemas:
  message("Atualizando novamente os dados da tabela do BD")
  
  # Lê apenas a chave e as colunas comparáveis (geometrias são
  # comparadas no próprio banco, pois estão em outro formato).
  ColsLeitura <- setdiff(c(Chave, Att_Cols), GeoVar)
  
  DadosAntigos <- dbGetQuery(
    Conexao, 
    paste0("SELECT ", 
           paste(dbQuoteIdentifier(Conexao, ColsLeitura), collapse = ", "),
           " FROM ", TabelaSQL, ";")
    )
  
  # Garante uma única linha por chave nos dados novos
  DadosNovos <- as_tibble(DadosNovos)
  DadosNovos <- DadosNovos[!duplicated(DadosNovos[[Chave]]), ]
  
  # Linhas a atualizar em cada coluna (posições em DadosNovos). Regras: dado
  # novo não pode ser NA e deve diferir do antigo. Colunas geográficas só
  # podem ser comparadas no banco: entram todas as linhas não NA.
  Existe <- DadosNovos[[Chave]] %in% DadosAntigos[[Chave]]
  Pos <- match(DadosNovos[[Chave]], DadosAntigos[[Chave]])
  
  LinhasPorCol <- Att_Cols |> 
    purrr::set_names() |> 
    map(\(col) {
      NovoCol <- DadosNovos[[col]]
      if(col %in% GeoVar) {
        Dif <- !is.na(NovoCol) & Existe
      } else {
        AntigoCol <- DadosAntigos[[col]][Pos]
        Dif <- !is.na(NovoCol) & Existe & (is.na(AntigoCol) | 
                                             NovoCol != AntigoCol)
      }
      which(Dif)
    })
  
  # Relatório prévio: variável e número de linhas a atualizar (duas colunas)
  Relatorio <- tibble(variavel = names(LinhasPorCol), 
                      linhas = lengths(LinhasPorCol), 
                      ) |> 
    mutate(
      valores_unicos = NA_integer_,
      desc_valor_unico = NA_character_,
    ) |> 
    filter(linhas > 0)
  
  for (j in seq_len(nrow(Relatorio))) {
    # j <- 2
    Relatorio$valores_unicos[j] <- DadosNovos[[ Relatorio$variavel[[j]] ]] |> 
      unique() |> 
      length()
    
    if(Relatorio$valores_unicos[j] == 1) {
      Relatorio$desc_valor_unico[j] <- DadosNovos[[ Relatorio$variavel[[j]] ]] |> 
        unique() |> 
        as.character()
    }
  }
  rm(j)
  
  # Decide a estratégia de cada coluna, antes de atualizar:
  # - "bloco": várias colunas com valor único e exatamente as mesmas linhas
  #   a atualizar; todas vão em uma única query (um UPDATE com vários SET).
  # - "tabela_temporaria": muitas linhas e muitos valores distintos.
  # - "lotes_agrupados": poucos valores distintos (cada valor + lista de
  #   chaves).
  # - "lotes_valores": poucas linhas, com pouca ou nenhuma repetição.
  Relatorio <- Relatorio |> 
    mutate(estrategia = NA_character_, bloco = NA_integer_)
  
  if(nrow(Relatorio) > 0) {
    
    # Candidatas ao bloco: valor único (não geográficas). Só entram juntas
    # as colunas cujas linhas a atualizar coincidem em DadosNovos.
    ColsCand <- Relatorio$variavel[Relatorio$valores_unicos == 1 & 
                                     !Relatorio$variavel %in% GeoVar]
    AssinLinhas <- map_chr(LinhasPorCol[ColsCand], rlang::hash)
    GruposBloco <- split(ColsCand, AssinLinhas)
    GruposBloco <- GruposBloco[lengths(GruposBloco) >= MinColsBloco]
    names(GruposBloco) <- NULL
    
    if(length(ColsCand) > 0 && length(GruposBloco) == 0) {
      message("Colunas de valor único sem linhas coincidentes (ou em ",
              "número menor que ", MinColsBloco, "): sem atualização em ",
              "bloco.")
    }
    
    for (g in seq_along(GruposBloco)) {
      Relatorio$bloco[Relatorio$variavel %in% GruposBloco[[g]]] <- g
    }
    
    # Estratégia das demais colunas
    for (j in seq_len(nrow(Relatorio))) {
      # j <- 1
      colj <- Relatorio$variavel[j]
      
      if(!is.na(Relatorio$bloco[j])) {
      
          Relatorio$estrategia[j] <- "bloco"
        
      } else if(!colj %in% GeoVar && n_distinct(
        
        DadosNovos[[colj]][LinhasPorCol[[colj]]]) <= MaxGruposValor) {
        
        Relatorio$estrategia[j] <- "lotes_agrupados"
        
      } else if(Relatorio$linhas[j] > LimiteTabelaTemp) {
        
        Relatorio$estrategia[j] <- "tabela_temporaria"
        
      } else {
        
        Relatorio$estrategia[j] <- "lotes_valores"
      }
    }
    rm(j, g, colj, ColsCand, AssinLinhas)
    
    message("Linhas a atualizar por variável e estratégia escolhida:")
    
    Relatorio |> 
      select(-desc_valor_unico, -bloco) |> 
      arrange(estrategia) |> 
      as.data.frame() |> 
      print(row.names = FALSE)
    
    walk(c("bloco", "tabela_temporaria", "lotes_agrupados", "lotes_valores"), 
         \(est) {
           cols <- Relatorio$variavel[Relatorio$estrategia == est]
           if(length(cols) > 0) {
             message("Estratégia '", est, "': ", "\n", 
                     paste(cols, collapse = ",\n"), "\n")
           }
         })
    
  } else {
    message("Nenhuma linha a atualizar nas linhas já existentes.")
    GruposBloco <- list()
  }
  
  # Retorna o tipo SQL de uma coluna da tabela
  TipoColuna <- function(coluna) {
    dbGetQuery(
      Conexao, 
      paste0("SELECT format_type(atttypid, atttypmod) AS tipo ",
             "FROM pg_attribute WHERE attrelid = ", 
             dbQuoteLiteral(Conexao, Table_NameAntigo), "::regclass ",
             "AND attname = ", dbQuoteLiteral(Conexao, coluna), ";"))$tipo
  }
  
  TipoChave <- TipoColuna(Chave)
  
  # Desativa os triggers ativos durante toda a atualização
  for(trig in triggers_ativos) {
    dbExecute(Conexao, 
              glue("ALTER TABLE {Table_NameAntigo} DISABLE TRIGGER {trig};"))
  }
  
  tryCatch({
    
    # Atualização em bloco: cada grupo tem colunas de valor único e as
    # mesmas linhas a atualizar. Uma única query faz todos os SET de uma vez.
    for (cols in GruposBloco) {
      # cols <- GruposBloco[[1]]
      
      message("Atualizando em bloco (uma query): ", 
              paste(cols, collapse = ", "))
      
      message("Início da atualização do bloco: ", 
              format(lubridate::now(), "%Y-%m-%d %H:%M:%S"))
      
      tic("Tempo decorrido: ")
      
      
      ChavesBloco <- DadosNovos[[Chave]][LinhasPorCol[[ cols[1] ]] ]
      
      # Valor único de cada coluna, convertido para o tipo da coluna
      ExprSet <- map_chr(cols, \(cl) {
        valor <- Relatorio$desc_valor_unico[Relatorio$variavel == cl]
        paste0(dbQuoteIdentifier(Conexao, cl), " = ", 
               dbQuoteLiteral(Conexao, valor), "::", TipoColuna(cl))
      })
      
      ExprDif <- map_chr(cols, \(cl) {
        valor <- Relatorio$desc_valor_unico[Relatorio$variavel == cl]
        paste0("t.", dbQuoteIdentifier(Conexao, cl), " IS DISTINCT FROM ", 
               dbQuoteLiteral(Conexao, valor), "::", TipoColuna(cl))
      })
      
      LotesBloco <- split(seq_along(ChavesBloco), 
                          ceiling(seq_along(ChavesBloco) / TamanhoLoteUnnest))
      LinhasBloco <- 0
      
      for (k in seq_along(LotesBloco) ) {
        # k <- 1
        if(length(LotesBloco) > 1) {
          message("Atualizando lote ", k, " de ", length(LotesBloco))
        }
        LinhasBloco <- LinhasBloco + dbExecute(
          Conexao, 
          paste0(
            "UPDATE ", TabelaSQL, " AS t\n",
            "SET ", paste(ExprSet, collapse = ", "), "\n",
            "FROM (SELECT unnest(", 
            LiteralArray(Conexao, ChavesBloco[LotesBloco[[k]]], TipoChave),
            ") AS chave) AS v\n",
            "WHERE t.", ChaveSQL, " = v.chave::", TipoChave, "\n",
            "AND (", paste(ExprDif, collapse = " OR "), ");")
        )
      }
      
      message(LinhasBloco, " linhas atualizadas em bloco (", 
              length(cols), " colunas)")
      
      tempo_bloco <- toc(quiet = TRUE)
      message("Tempo decorrido: ", 
              formata_tempo(tempo_bloco$toc - tempo_bloco$tic))
      
      rm(ChavesBloco, ExprSet, ExprDif, LotesBloco, LinhasBloco, k, 
         tempo_bloco)
    }
    
    # Para cada coluna restante, usa a estratégia definida no Relatorio.
    for (col in Att_Cols) {
      # col <- Att_Cols[11]
      
      Atualiza <- LinhasPorCol[[col]]
      
      if(length(Atualiza) == 0) {
        message("Não há linhas na coluna '", col, 
                "' para serem atualizadas.")
        rm(Atualiza)
        next
      }
      
      Estrategia <- Relatorio$estrategia[Relatorio$variavel == col]
      
      # Colunas já atualizadas em bloco
      if(Estrategia == "bloco") {
        rm(Estrategia, Atualiza)
        next
      }
      
      message("Atualizando coluna ", col, " (", length(Atualiza), " linhas)")
      
      message("Início da atualização do bloco: ", 
              format(lubridate::now(), "%Y-%m-%d %H:%M:%S"))
      
      tic("Tempo decorrido: ")
      
      EhGeo <- col %in% GeoVar
      ColSQL <- dbQuoteIdentifier(Conexao, col)
      Chaves <- DadosNovos[[Chave]][Atualiza]
      Valores <- DadosNovos[[col]][Atualiza]
      
      # Amostra das linhas a atualizar (só colunas não geográficas)
      if(!EhGeo && samples) {
        message("Amostra de linhas atualizadas da coluna ", col, ": ")
        Amostra <- sample(length(Atualiza), min(20, length(Atualiza)))
        print(tibble(!!Chave := Chaves[Amostra], 
                     Dado = Valores[Amostra], 
                     Dado_Old = DadosAntigos[[col]][Pos[Atualiza]][Amostra]))
        rm(Amostra)
      }
      
      # Poucos valores distintos : cada valor é enviado uma só vez, seguido da
      # lista de chaves ("para estas linhas, o valor x"), sem tabela temporária.
      Agrupado <- Estrategia == "lotes_agrupados"
      
      if(Estrategia == "tabela_temporaria") {
        
        # Caminho 1: muitas linhas nesta coluna. Tabela temporária (só
        # existe na sessão, sem gravação física) com a chave e esta coluna,
        # índice na chave e UPDATE único.
        message("  Muitas linhas: tabela temporária e UPDATE único")
        
        NomeTemp <- paste0("tmp_att_", Table_NameAntigo)
        
        CriaTabelaTemp(Conexao, Table_NameAntigo, 
                       DadosNovos[Atualiza, c(Chave, col)], 
                       NomeTemp, GeoVar)
        
        # Índice na chave da tabela temporária (também só na sessão)
        dbExecute(Conexao, 
                  paste0("CREATE INDEX ON ", NomeTemp, " (", ChaveSQL, ");"))
        
        dbExecute(Conexao, paste0("ANALYZE ", NomeTemp, ";"))
        
        # Valor novo (geometria é convertida pelo PostGIS) e condição de
        # "valor diferente do atual". Para geometria, o operador "=" do
        # PostGIS fica em 'public' (fora do search_path) e o IS DISTINCT
        # FROM direto dá erro de ambiguidade. Compara-se o binário (EWKB).
        if(EhGeo) {
          ExprTemp <- paste0("public.ST_GeomFromText(s.", ColSQL, ", 4674)")
          CondTemp <- paste0(
            "public.ST_AsEWKB(t.", ColSQL, ") IS DISTINCT FROM\n",
            "    public.ST_AsEWKB(", ExprTemp, ")"
          )
        } else {
          ExprTemp <- paste0("s.", ColSQL)
          CondTemp <- paste0("t.", ColSQL, " IS DISTINCT FROM ", ExprTemp)
        }
        
        LinhasAtualizadas <- dbExecute(
          Conexao, 
          paste0(
            "UPDATE ", TabelaSQL, " AS t\n",
            "SET ", ColSQL, " = ", ExprTemp, "\n",
            "FROM ", NomeTemp, " AS s\n",
            "WHERE t.", ChaveSQL, " = s.", ChaveSQL, "\n",
            "AND ", CondTemp, ";")
        )
        
        dbExecute(Conexao, paste0("DROP TABLE IF EXISTS pg_temp.", 
                                  NomeTemp, ";"))
        rm(NomeTemp, ExprTemp, CondTemp)
        
      } 
      
      if(Estrategia != "tabela_temporaria") {
        
        # Caminho 2: poucas linhas nesta coluna. Lotes de TamanhoLote com
        # UPDATE ... FROM (fonte de valores), sem tabelas auxiliares. Se o
        # lote tem valores repetidos, FonteValores escreve cada valor uma
        # só vez, seguido das chaves.

        
        # Expressão do valor novo e condição "valor diferente do atual".
        # Para geometria, o operador "=" do PostGIS fica em 'public' (fora
        # do search_path) e o IS DISTINCT FROM direto dá erro de
        # ambiguidade. Por isso compara-se o binário exato (EWKB).
        if(EhGeo) {
          ExprNovo <- "public.ST_GeomFromText(v.val, 4674)"
          CondDiferente <- paste0(
            "public.ST_AsEWKB(t.", ColSQL, ") IS DISTINCT FROM\n",
            "    public.ST_AsEWKB(", ExprNovo, ")"
          )
        } else {
          ExprNovo <- paste0("v.val::", TipoColuna(col))
          CondDiferente <- paste0("t.", ColSQL, " IS DISTINCT FROM ", ExprNovo)
        }
        
        # Com valores agrupados o lote pode ser bem maior: o UPDATE faz uma
        # única junção por lote e o custo por chave é só o literal do array.
        TamLote <- if(Agrupado) TamanhoLoteUnnest else TamanhoLote
        
        Lotes <- split(seq_along(Chaves), 
                       ceiling(seq_along(Chaves) / TamLote))
        
        LinhasAtualizadas <- 0
        
        for (j in seq_along(Lotes)) {
          # j <- 1
          
          if(length(Lotes) > 1) {
            message("Atualizando lote ", j, " de ", length(Lotes))
          }
          
          QueryUpdate <- paste0(
            "UPDATE ", TabelaSQL, " AS t\n",
            "SET ", ColSQL, " = ", ExprNovo, "\n",
            "FROM ", 
            FonteValores(Conexao, Chaves[Lotes[[j]]], Valores[Lotes[[j]]], 
                         TipoChave, Agrupado), 
            "\n",
            "WHERE t.", ChaveSQL, " = v.chave::", TipoChave, "\n",
            "AND ", CondDiferente, ";"
          )
          
          LinhasAtualizadas <- LinhasAtualizadas + 
            dbExecute(Conexao, QueryUpdate)
        }
        
        rm(ExprNovo, CondDiferente, Lotes, TamLote)
      }
      
      message(LinhasAtualizadas, " linhas atualizadas na coluna ", col)
      
      tempo_coluna <- toc(quiet = TRUE)
      message("Tempo decorrido: ", 
              formata_tempo(tempo_coluna$toc - tempo_coluna$tic))
      
      rm(EhGeo, ColSQL, Chaves, Valores, Atualiza, LinhasAtualizadas, Agrupado, 
         Estrategia, tempo_coluna)
    }
    
  }, finally = {
    # Reativa exatamente os mesmos triggers que desligamos.
    for (trig in triggers_ativos) {
      dbExecute(Conexao, 
                glue("ALTER TABLE {Table_NameAntigo} ENABLE TRIGGER {trig};"))
    }
  })
  rm(trig, TabelaSQL, ChaveSQL, TipoChave, TamanhoLote, ColsLeitura, 
     TipoColuna)
  suppressWarnings(rm(col, cols, Lote, QueryUpdate))
  rm(Existe, Pos, LinhasPorCol, Relatorio, GruposBloco)
  
  
  # ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  # Finaliza Atualização
  # ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  rm(Att_Cols, Tables, DadosAntigos, triggers_ativos)
  # ls()
  
  message("Atualização Concluída!")
  message("Fim da atualização: ", format(now(), "%Y-%m-%d %H:%M:%S"))
  gc()
  return(TRUE)
}

# Fim ####
# Estou aqui !!!! ####
