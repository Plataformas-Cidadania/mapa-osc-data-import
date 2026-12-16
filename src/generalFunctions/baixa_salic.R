# Instituto de Economia Aplicada - IPEA
#> Objetivo do Script: define a função 'baixa_salic', que baixa da API do
#> SALIC (Lei Rouanet, Ministério da Cultura) todos os proponentes
#> classificados como pessoa jurídica. A função só baixa e devolve os dados
#> brutos: filtro de CNPJ, padronização e validação são feitos por quem a
#> chama.
#>
#> Seções:
#>   1. Setup (bibliotecas);
#>   2. Função 'baixa_salic', com: tabelas auxiliares, funções internas
#>      (cronômetro, pausa e consulta, cache de retomada, partições e
#>      subdivisões), download por UF (e por município nas UFs grandes),
#>      retentativas e reconciliação com o total informado pela API.
#>
#> Estratégia: páginas com 'offset' acima de ~2000 levam ~2 min cada. Por
#> isso a busca é particionada: UF; se passar do limite, município; se o
#> município ainda passar, pares de dígitos do CNPJ (a API busca por trecho
#> do 'cgccpf', e todo CNPJ contém algum par 00 a 99).
#>
#> Pausa e paralelismo: antes de cada requisição sequencial ou lote (menos
#> o primeiro) a função espera um número inteiro aleatório de segundos
#> entre 'pausa_min' e 'pausa_max' (padrão 3 e 6), para imitar o
#> comportamento humano e evitar bloqueio por excesso de requisições.
#> No lote, 'n_paralelo' (padrão 6) primeiras páginas são pedidas ao mesmo
#> tempo (inclusive as páginas seguintes de uma mesma partição).
#>
#> Retomada: com 'dir_cache' preenchido, cada unidade de trabalho concluída
#> (UF, município ou par de dígitos) é gravada em um RDS assim que termina
#> (primeiro em arquivo temporário, depois renomeado, para nunca haver
#> arquivo parcial). Ao rodar de novo, as unidades já gravadas são lidas e
#> não são baixadas outra vez. Unidade que falhou, ou que ainda precisa ser
#> subdividida, não é gravada. Para refazer tudo, apague a pasta.
#>
#> Atenção: a busca por 'municipio' é EXATA (ignora caixa e acentos, mas
#> não aceita trechos nem código IBGE). Municípios que o SALIC grafa
#> diferente do IBGE só são achados pela tabela de grafias alternativas
#> ('tb_grafias_alt').
#>
#> Status de uma partição: ok, vazio (a API respondeu 404: sem resultados),
#> grande (acima do limite seguro: precisa subdividir) e falha (erro de
#> rede, timeout ou 5xx mesmo após as tentativas).
#>
#> Devolve uma lista com:
#> - dados: tibble bruto, empilhado de todas as UFs, sem filtros;
#> - reconciliacao: por UF, total da API, total baixado e diferença;
#> - grafias_divergentes: municípios devolvidos pela API que não casam com
#>   Municipios.csv (para revisar 'tb_grafias_alt');
#> - falhas: partições que falharam mesmo após as retentativas
#>   (vetor de texto; vazio = download completo);
#> - dt_download: data e hora do fim do download.
# Setup ####
library(jsonlite)
library(glue)
library(dplyr)
library(stringr)
library(purrr)
library(httr2)
# Função de download ####
baixa_salic <- function(
    url_salic = "https://api.salic.cultura.gov.br/api/v1/proponentes",
    arq_ufs = "tab_auxiliares/UFs.csv",
    arq_municipios = "tab_auxiliares/Municipios.csv",
    tam_pagina = 100,
    offset_max = 2000,
    # TRUE: tenta recuperar, por pares de dígitos na UF, os registros que a
    # busca por município não alcançou (lento: ~100 pares por UF)
    recupera_residuo = FALSE,
    # Timeout (s) por requisição; páginas lentas (offset > 2000) passam
    # disso e são evitadas pela partição
    timeout = 60,
    tentativas = 2,
    # Requisições em paralelo: tamanho do lote (conexões simultâneas). A
    # pausa aleatória vale entre lotes, e não entre requisições do lote
    n_paralelo = 6,
    # Pausa aleatória entre requisições (segundos inteiros, de min a max)
    pausa_min = 3,
    pausa_max = 6,
    # Retentativas do que falhou (ex.: queda de conexão ou bloqueio
    # temporário da API após muitas requisições): número de rodadas e pausa
    # (s) antes de cada uma
    rodadas_retentativa = 3,
    pausa_retentativa = 60,
    # Pasta do cache de retomada (uma unidade concluída por arquivo RDS).
    # NULL: sem retomada
    dir_cache = NULL,
    # Grafias do SALIC que diferem do IBGE (levantadas em amostra; a lista
    # pode crescer: ver 'grafias_divergentes' no resultado)
    tb_grafias_alt = tibble::tribble(
      ~UF,  ~grafia_salic,
      "MG", "BRAZÓPOLIS",
      "RJ", "PARATI",
      "RJ", "CONSERVATÓRIA",
      "RS", "SANTANA DO LIVRAMENTO",
      "SP", "EMBU DAS ARTES",
      "SP", "MOGI MIRIM",
      "SP", "SÃO LUIZ DO PARAITINGA"
    ),
    # Municípios sabidamente acima do limite seguro da API (6576 e 4883
    # registros): vão direto para os pares de dígitos do CNPJ, sem a
    # consulta prévia. Se outro passar do limite, o status 'grande' da
    # consulta continua acionando a subdivisão automaticamente
    tb_municipios_grandes = tibble::tribble(
      ~UF,  ~municipio,
      "SP", "SÃO PAULO",
      "RJ", "RIO DE JANEIRO"
    )
) {
  
  # Tabelas auxiliares (arquivos em Latin-1) ####
  tb_ufs <- data.table::fread(arq_ufs, encoding = "Latin-1") |>
    select(UF_Id, UF_Sigla)
  tb_municipios <- data.table::fread(arq_municipios, encoding = "Latin-1") |>
    left_join(tb_ufs, by = "UF_Id")
  
  if (!is.null(dir_cache)) {
    dir.create(dir_cache, recursive = TRUE, showWarnings = FALSE)
  }
  
  # Funções internas ####
  
  # Estado compartilhado: número de requisições feitas (a primeira não tem
  # pausa) e de unidades reaproveitadas do cache
  estado <- new.env()
  estado$n_req <- 0
  estado$n_cache <- 0
  
  # Cronômetro: mostra o tempo decorrido (mm:ss) e a mensagem de progresso
  t_ini <- Sys.time()
  mostra_progresso <- function(msg) {
    dec <- as.numeric(difftime(Sys.time(), t_ini, units = "secs"))
    tempo <- sprintf("%02d:%02d", dec %/% 60, floor(dec %% 60))
    message(glue("[{tempo}] {msg}"))
    rm(dec, tempo)
  }
  
  # Normaliza nomes: maiúsculas, sem acentos, sem espaços duplicados
  normaliza_salic <- function(x) {
    x |>
      str_to_upper() |>
      stringi::stri_trans_general("Latin-ASCII") |>
      str_squish()
  }
  
  # Une tabelas de partições sem repetir proponente (tolera lista vazia)
  une_salic <- function(lista) {
    d <- bind_rows(lista)
    if (nrow(d) > 0) d <- distinct(d, cgccpf, .keep_all = TRUE)
    return(d)
  }
  
  # Nome do arquivo de cache de uma UF ou de um município
  chave_salic <- function(uf, municipio = NULL) {
    if (is.null(municipio)) return(paste0("UF_", uf))
    paste0(uf, "_mun_",
           str_replace_all(normaliza_salic(municipio), "[^A-Z0-9]+", "_"))
  }
  
  # Pausa aleatória (segundos inteiros, de pausa_min a pausa_max) antes de
  # uma requisição ou de um lote; não há pausa antes da primeira
  pausa_salic <- function() {
    if (estado$n_req > 0) {
      opcoes <- pausa_min:pausa_max
      Sys.sleep(opcoes[sample.int(length(opcoes), 1)])
      rm(opcoes)
    }
  }
  
  # Lê a unidade gravada no cache (NULL se não existe ou está ilegível)
  le_unidade_salic <- function(chave) {
    if (is.null(dir_cache)) return(NULL)
    arq <- file.path(dir_cache, paste0(chave, ".RDS"))
    salvo <- NULL
    if (file.exists(arq)) {
      salvo <- tryCatch(readRDS(arq), error = function(e) NULL)
    }
    if (!is.null(salvo)) estado$n_cache <- estado$n_cache + 1
    rm(arq)
    return(salvo)
  }
  
  # Grava a unidade só se estiver completa (status ok ou vazio); falha e
  # 'grande' não são gravados. Gravação atômica (temporário + rename)
  grava_unidade_salic <- function(chave, r) {
    if (is.null(dir_cache) || !r$status %in% c("ok", "vazio")) {
      return(invisible())
    }
    arq <- file.path(dir_cache, paste0(chave, ".RDS"))
    tmp <- paste0(arq, ".tmp")
    saveRDS(r, tmp)
    file.rename(tmp, arq)
    rm(arq, tmp)
    return(invisible())
  }
  
  # Executa uma unidade de trabalho com cache de retomada: se já foi
  # concluída, devolve o resultado gravado; senão executa 'fn' e grava
  executa_unidade_salic <- function(chave, fn) {
    r <- le_unidade_salic(chave)
    if (is.null(r)) {
      r <- fn()
      grava_unidade_salic(chave, r)
    }
    return(r)
  }
  
  # Consulta uma página da API. Devolve list(dados, status): ok (200),
  # vazio (404: sem resultados para o filtro, não repete) ou falha (timeout,
  # erro de rede ou 5xx depois das tentativas). Pausa aleatória antes de
  # cada requisição, menos a primeira
  consulta_salic <- function(filtros, limite, offset) {
    url <- glue(
      "{url_salic}?format=json&tipo_pessoa=juridica&limit={limite}",
      "&offset={offset}{filtros}"
    )
    resultado <- list(dados = NULL, status = "falha")
    for (t in seq_len(tentativas)) {
      pausa_salic()
      estado$n_req <- estado$n_req + 1
      resp <- tryCatch(
        request(url) |>
          req_timeout(timeout) |>
          req_error(is_error = \(r) FALSE) |>
          req_perform(),
        error = function(e) NULL
      )
      if (!is.null(resp) && resp_status(resp) == 200) {
        resultado <- list(dados = fromJSON(resp_body_string(resp)),
                          status = "ok")
        break
      }
      if (!is.null(resp) && resp_status(resp) == 404) {
        resultado <- list(dados = NULL, status = "vazio")
        break
      }
    }
    rm(url, t, resp)
    return(resultado)
  }
  
  # Páginas de várias consultas (filtro + offset), em paralelo ('n_paralelo'
  # conexões). Uma pausa aleatória por lote. O que não der 200 ou 404 é
  # refeito em sequência por consulta_salic (com tentativas e pausa)
  paginas_lote <- function(filtros, offsets) {
    reqs <- map2(filtros, offsets, function(f, o) {
      url <- glue(
        "{url_salic}?format=json&tipo_pessoa=juridica&limit={tam_pagina}",
        "&offset={o}{f}"
      )
      request(url) |>
        req_timeout(timeout) |>
        req_error(is_error = \(r) FALSE)
    })
    pausa_salic()
    estado$n_req <- estado$n_req + length(reqs)
    pool <- curl::new_pool(total_con = n_paralelo, host_con = n_paralelo)
    resps <- req_perform_parallel(reqs, pool = pool, on_error = "continue",
                                  progress = FALSE)
    saida <- pmap(list(resps, filtros, offsets), function(resp, f, o) {
      if (inherits(resp, "httr2_response") && resp_status(resp) == 404) {
        return(list(dados = NULL, status = "vazio"))
      }
      if (inherits(resp, "httr2_response") && resp_status(resp) == 200) {
        dados <- tryCatch(fromJSON(resp_body_string(resp)),
                          error = function(e) NULL)
        if (!is.null(dados)) return(list(dados = dados, status = "ok"))
      }
      consulta_salic(f, tam_pagina, o)
    })
    rm(reqs, pool, resps)
    return(saida)
  }
  
  # Baixa todas as páginas de uma partição (ex.: "&UF=AC"). 'prim' é a
  # primeira página, se já foi obtida (lote em paralelo).
  # status: ok, vazio, grande (acima do limite seguro) ou falha
  baixa_particao_salic <- function(filtros, prim = NULL) {
    if (is.null(prim)) prim <- consulta_salic(filtros, tam_pagina, 0)
    if (prim$status != "ok") {
      resultado <- list(
        dados = NULL,
        status = prim$status,
        total = if (prim$status == "vazio") 0L else NA_integer_
      )
      rm(prim)
      return(resultado)
    }
    total <- prim$dados$total
    if (total > offset_max + tam_pagina) {
      rm(prim)
      return(list(dados = NULL, status = "grande", total = total))
    }
    pags <- list(prim$dados$`_embedded`$proponentes)
    offs <- integer(0)
    if (total > tam_pagina) {
      offs <- seq(tam_pagina, total - 1, by = tam_pagina)
    }
    status <- "ok"
    for (lote in split(offs, ceiling(seq_along(offs) / n_paralelo))) {
      res <- paginas_lote(rep(filtros, length(lote)), lote)
      if (any(map_chr(res, "status") != "ok")) {
        status <- "falha"
        break
      }
      pags <- c(pags, map(res, ~ .x$dados$`_embedded`$proponentes))
      rm(res)
    }
    resultado <- list(dados = bind_rows(pags), status = status, total = total)
    rm(prim, total, pags, offs, status)
    return(resultado)
  }
  
  # Baixa várias partições: lê do cache as já concluídas e baixa as demais
  # em lotes (primeira página em paralelo; páginas seguintes em sequência).
  # Cada unidade concluída é gravada assim que termina. 'fn_lote' (opcional)
  # é chamada após cada lote, com o número de unidades já tratadas.
  # Devolve uma lista de partições, na ordem de 'filtros'
  baixa_lote_salic <- function(filtros, chaves, fn_lote = NULL) {
    res <- map(chaves, le_unidade_salic)
    pend <- which(map_lgl(res, is.null))
    if (!is.null(fn_lote)) fn_lote(length(filtros) - length(pend))
    for (lote in split(pend, ceiling(seq_along(pend) / n_paralelo))) {
      prims <- paginas_lote(filtros[lote], rep(0, length(lote)))
      for (k in seq_along(lote)) {
        r <- baixa_particao_salic(filtros[lote[k]], prim = prims[[k]])
        grava_unidade_salic(chaves[lote[k]], r)
        res[[lote[k]]] <- r
        rm(r)
      }
      if (!is.null(fn_lote)) {
        fn_lote(length(filtros) - sum(map_lgl(res, is.null)))
      }
      rm(prims, k)
    }
    rm(pend, lote)
    return(res)
  }
  
  # Partição ainda grande: une as buscas por cada par de dígitos do CNPJ
  # (ex.: filtros_base = "&UF=SP&municipio=SAO%20PAULO"). Cada par é uma
  # unidade com cache ('chave_base' + par). Devolve os dados e o número de
  # pares que falharam
  baixa_por_pares_salic <- function(filtros_base, rotulo, chave_base) {
    pares <- sprintf("%02d", 0:99)
    rs <- baixa_lote_salic(
      glue("{filtros_base}&cgccpf={pares}"),
      paste0(chave_base, "_par_", pares),
      fn_lote = function(n) {
        if (n %% 12 == 0 || n == 100) {
          mostra_progresso(glue("{rotulo}: par de dígitos {n}/100"))
        }
      }
    )
    status <- map_chr(rs, "status")
    for (i in which(status %in% c("grande", "falha"))) {
      warning(glue("{rotulo}: par {pares[i]} com status {status[i]}."))
    }
    resultado <- list(
      dados = une_salic(map(rs, "dados")),
      n_falha = sum(status == "falha")
    )
    rm(pares, rs, status)
    return(resultado)
  }
  
  # Município acima do limite: subdivide pelos pares de dígitos. Devolve a
  # partição com status ok (todos os pares baixados) ou falha
  subdivide_municipio_salic <- function(filtro, rotulo, chave) {
    pares <- baixa_por_pares_salic(filtro, rotulo, chave)
    resultado <- list(
      dados = pares$dados,
      status = if (pares$n_falha > 0) "falha" else "ok"
    )
    rm(pares)
    return(resultado)
  }
  
  # UF acima do limite: baixa município a município (em lotes paralelos).
  # Usa os nomes de Municipios.csv e as grafias alternativas do SALIC para a
  # UF. Cada município é uma unidade com cache
  baixa_uf_por_municipio_salic <- function(uf) {
    muns <- tb_municipios |>
      filter(UF_Sigla == uf) |>
      pull(Munic_Nome)
    alternativas <- tb_grafias_alt |>
      filter(UF == uf) |>
      pull(grafia_salic)
    nomes <- unique(c(muns, alternativas))
    grandes <- tb_municipios_grandes |>
      filter(UF == uf) |>
      pull(municipio) |>
      normaliza_salic()
    filtros <- glue("&UF={uf}&municipio={map_chr(nomes, utils::URLencode)}")
    chaves <- map_chr(nomes, ~ chave_salic(uf, .x))
    
    # Municípios já conhecidos como grandes pulam a consulta prévia
    conhecido_grande <- normaliza_salic(nomes) %in% grandes
    rs <- vector("list", length(nomes))
    rs[conhecido_grande] <- list(list(dados = NULL, status = "grande",
                                      total = NA))
    ids <- which(!conhecido_grande)
    rs[ids] <- baixa_lote_salic(
      filtros[ids], chaves[ids],
      fn_lote = function(n) {
        if (n %% 60 == 0 || n == length(ids)) {
          mostra_progresso(glue("{uf}: município {n}/{length(ids)}"))
        }
      }
    )
    
    saida <- list()
    falhas <- character()
    for (i in seq_along(nomes)) {
      r <- rs[[i]]
      if (r$status == "grande") {
        mostra_progresso(glue("{nomes[i]}/{uf}: subdividindo por pares."))
        r <- subdivide_municipio_salic(filtros[i], glue("{nomes[i]}/{uf}"),
                                       chaves[i])
      }
      if (r$status == "falha") falhas <- c(falhas, nomes[i])
      if (!is.null(r$dados)) saida[[length(saida) + 1]] <- r$dados
      rm(r)
    }
    resultado <- list(dados = une_salic(saida), falhas = falhas)
    rm(muns, alternativas, nomes, grandes, filtros, chaves, conhecido_grande,
       rs, ids, saida, falhas, i)
    return(resultado)
  }
  
  # Baixa uma UF inteira: direto, ou município a município se passar do
  # limite. uf_ok = FALSE: a UF falhou (ou veio incompleta) e deve ser
  # refeita; falhas_mun: municípios que falharam dentro de uma UF grande
  baixa_uf_salic <- function(uf) {
    r <- executa_unidade_salic(
      chave_salic(uf),
      function() baixa_particao_salic(glue("&UF={uf}"))
    )
    if (r$status == "grande") {
      total_uf <- r$total
      mostra_progresso(glue(
        "{uf}: {total_uf} registros; dividindo por município."
      ))
      r <- baixa_uf_por_municipio_salic(uf)
      resultado <- list(dados = r$dados, total = total_uf, uf_ok = TRUE,
                        falhas_mun = r$falhas)
      rm(total_uf)
    } else {
      n_reg <- if (is.null(r$dados)) 0 else nrow(r$dados)
      mostra_progresso(glue("{uf}: {n_reg} registros ({r$status})."))
      resultado <- list(
        dados = r$dados,
        total = ifelse(is.null(r$total), NA_integer_, r$total),
        uf_ok = r$status %in% c("ok", "vazio"),
        falhas_mun = character()
      )
      rm(n_reg)
    }
    rm(r)
    return(resultado)
  }
  
  # Download por UF (UFs acima do limite vão para o município) ####
  dados_ufs <- list()
  total_api <- integer()
  ufs_falha <- character()
  muns_falha <- tibble::tibble(UF = character(), municipio = character())
  for (uf in tb_ufs$UF_Sigla) {
    r <- baixa_uf_salic(uf)
    dados_ufs[[uf]] <- r$dados
    total_api[uf] <- r$total
    if (!r$uf_ok) ufs_falha <- c(ufs_falha, uf)
    if (length(r$falhas_mun) > 0) {
      muns_falha <- bind_rows(
        muns_falha,
        tibble::tibble(UF = uf, municipio = r$falhas_mun)
      )
    }
    rm(r)
  }
  rm(uf)
  
  # Retentativas: refaz, após uma pausa, as UFs e os municípios que falharam
  # (falhas costumam ser passageiras: conexão ou limite de requisições).
  # O que já foi concluído vem do cache de retomada, sem nova requisição
  for (rodada in seq_len(rodadas_retentativa)) {
    if (length(ufs_falha) == 0 && nrow(muns_falha) == 0) break
    mostra_progresso(glue(
      "Retentativa {rodada}/{rodadas_retentativa}: {length(ufs_falha)} ",
      "UF(s) e {nrow(muns_falha)} município(s); aguardando ",
      "{pausa_retentativa} s."
    ))
    Sys.sleep(pausa_retentativa)
    
    # UFs que falharam (só substitui se a nova tentativa deu certo)
    for (uf in ufs_falha) {
      r <- baixa_uf_salic(uf)
      if (r$uf_ok) {
        dados_ufs[[uf]] <- r$dados
        total_api[uf] <- r$total
        ufs_falha <- setdiff(ufs_falha, uf)
        if (length(r$falhas_mun) > 0) {
          muns_falha <- bind_rows(
            muns_falha,
            tibble::tibble(UF = uf, municipio = r$falhas_mun)
          )
        }
      }
      rm(r)
    }
    
    # Municípios que falharam dentro de UFs grandes
    restantes <- muns_falha[0, ]
    for (i in seq_len(nrow(muns_falha))) {
      uf_i <- muns_falha$UF[i]
      mun_i <- muns_falha$municipio[i]
      filtro <- glue("&UF={uf_i}&municipio={utils::URLencode(mun_i)}")
      chave <- chave_salic(uf_i, mun_i)
      r <- executa_unidade_salic(
        chave, function() baixa_particao_salic(filtro)
      )
      if (r$status == "grande") {
        r <- subdivide_municipio_salic(filtro, glue("{mun_i}/{uf_i}"), chave)
      }
      if (r$status %in% c("ok", "vazio")) {
        dados_ufs[[uf_i]] <- une_salic(list(dados_ufs[[uf_i]], r$dados))
      } else {
        restantes <- bind_rows(restantes, muns_falha[i, ])
      }
      rm(uf_i, mun_i, filtro, chave, r)
    }
    muns_falha <- restantes
    rm(restantes, i, uf)
  }
  rm(rodada)
  
  # Partições que continuam com falha depois das retentativas
  falhas_salic <- c(
    as.character(glue("{ufs_falha}: UF")),
    as.character(glue("{muns_falha$UF}: {muns_falha$municipio}"))
  )
  
  # Reconciliação com o total da API ####
  # O total da API (por UF) inclui CPFs mascarados classificados como
  # jurídica, por isso a conferência é feita antes de qualquer filtro
  reconciliacao <- tibble::tibble(
    UF = names(total_api),
    n_api = as.integer(total_api),
    n_baixado = map_int(
      names(total_api),
      ~ n_distinct(dados_ufs[[.x]]$cgccpf)
    )
  ) |>
    mutate(n_faltante = n_api - n_baixado)
  
  # Recupera o resíduo por pares de dígitos na UF (opcional e lento)
  if (recupera_residuo) {
    ufs_faltantes <- reconciliacao$UF[reconciliacao$n_faltante > 0]
    for (uf in ufs_faltantes) {
      res <- baixa_por_pares_salic(glue("&UF={uf}"), uf, paste0(uf, "_res"))
      dados_ufs[[uf]] <- une_salic(list(dados_ufs[[uf]], res$dados))
      if (res$n_falha > 0) {
        falhas_salic <- c(falhas_salic, glue("{uf}: resíduo"))
      }
      rm(res)
    }
    reconciliacao <- reconciliacao |>
      mutate(
        n_baixado = map_int(UF, ~ n_distinct(dados_ufs[[.x]]$cgccpf)),
        n_faltante = n_api - n_baixado
      )
    rm(ufs_faltantes, uf)
  }
  
  # UFs em que o baixado difere do total da API
  ufs_dif <- reconciliacao |>
    filter(n_faltante != 0) |>
    pull(UF)
  if (length(ufs_dif) > 0) {
    warning(glue(
      "Diferença entre o total da API e o baixado: ",
      "{paste(ufs_dif, collapse = ', ')}. ",
      "Veja 'reconciliacao' no resultado."
    ))
  }
  if (length(falhas_salic) > 0) {
    warning(glue("Partições com falha: {paste(falhas_salic, collapse = '; ')}"))
  }
  
  # Empilha e identifica grafias de município não reconhecidas ####
  dados <- dados_ufs |>
    compact() |>
    bind_rows()
  
  # Sem nenhum registro (falha total): garante as colunas usadas abaixo
  if (nrow(dados) == 0) {
    dados <- tibble::tibble(UF = character(), municipio = character(),
                            cgccpf = character())
  }
  
  tb_chaves_mun <- tb_municipios |>
    transmute(
      UF = UF_Sigla,
      chave = normaliza_salic(Munic_Nome)
    )
  
  grafias_divergentes <- dados |>
    count(UF, municipio, name = "n_registros") |>
    mutate(chave = normaliza_salic(municipio)) |>
    anti_join(tb_chaves_mun, by = c("UF", "chave")) |>
    select(-chave) |>
    arrange(UF, desc(n_registros))
  
  mostra_progresso(glue("Download concluído: {nrow(dados)} registros."))
  if (!is.null(dir_cache)) {
    message(glue(
      "{estado$n_cache} unidades reaproveitadas do cache de retomada."
    ))
  }
  
  resultado <- list(
    dados = dados,
    reconciliacao = reconciliacao,
    grafias_divergentes = grafias_divergentes,
    falhas = falhas_salic,
    dt_download = Sys.time()
  )
  
  # Limpa memória
  rm(tb_ufs, tb_municipios, estado, t_ini, mostra_progresso, normaliza_salic,
     une_salic, chave_salic, pausa_salic, le_unidade_salic,
     grava_unidade_salic, executa_unidade_salic, consulta_salic,
     paginas_lote, baixa_lote_salic, baixa_particao_salic,
     baixa_por_pares_salic, subdivide_municipio_salic,
     baixa_uf_por_municipio_salic, baixa_uf_salic, dados_ufs, total_api,
     falhas_salic, reconciliacao, ufs_dif, dados, tb_chaves_mun,
     grafias_divergentes, ufs_falha, muns_falha)
  
  return(resultado)
}
