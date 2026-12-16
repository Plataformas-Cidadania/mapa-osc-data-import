# Instituto de Economia Aplicada - IPEA

#> Objetivo do Script: funções para tratar a tb_certificado (cadastros e
#> certificados do MOSC) segundo as regras de vigência:
#>  - tipo_certificado: devolve 'Cadastro' ou 'Certificado' de cada código;
#>  - trata_certificado_old: aplica as regras dos casos A a D, datas de fim
#>    inválidas e repetições exatas em tb_certificado_old, sem apagar nada:
#>    devolve a tabela corrigida, a proposta de deleção e as pendências;
#>  - retoma_linha_aberta: nos cadastros, reaproveita o id da linha aberta
#>    do banco (continuidade); sem linha aberta, é período novo;
#>  - atribui_novos_ids: cria id_certificado novos (máximo + 1) sem usar a
#>    chave id_osc + cd_certificado, pois a organização pode ter vários
#>    períodos do mesmo cadastro ou certificado.

# Setup ####

library(dplyr)
library(stringr)
library(glue)
library(purrr)
library(lubridate)
library(assertthat)


# Tipo (Cadastro ou Certificado) de cada código ####

tipo_certificado <- function(cd, dc_certificado) {
  
  dc_certificado$tx_tipo_certificado[
    match(cd, dc_certificado$cd_certificado)
  ]
}


# Linhas inseridas pelo usuário ####

# Considera inserida pelo usuário a linha em que algum campo de fonte (os de
# 'campos_ft') cita o representante da OSC.
bo_linha_usuario <- function(dados, campos_ft, padrao = "representante") {
  
  dados |> 
    select(all_of(campos_ft)) |> 
    map(\(x) str_detect(str_to_lower(coalesce(x, "")), padrao)) |> 
    reduce(`|`)
}


# Tratamento de tb_certificado_old ####

# Devolve uma lista com:
#  - corrigido: dados sem as linhas da proposta de deleção e com os
#    períodos unificados (caso D);
#  - proposta_delecao: linhas que a regra manda deletar (NÃO deletadas),
#    com todas as colunas originais, 'tx_motivo' e, no caso D, a linha de
#    destino ('id_certificado_destino'). 'nr_linha_origem' é a posição da
#    linha na tabela original;
#  - pendencias: linhas deixadas como estão, para decisão posterior.
trata_certificado_old <- function(dados_old, dc_certificado, 
                                  campos_ft_usuario = "ft_certificado") {
  
  campos_orig <- names(dados_old)
  n_antes <- nrow(dados_old)
  
  dados <- dados_old |> 
    mutate(nr_linha_origem = row_number(),
           bo_usuario = bo_linha_usuario(dados_old, campos_ft_usuario),
           ini = dt_inicio_certificado,
           fim = dt_fim_certificado)
  
  
  ## Ids com conteúdo divergente (deixados de fora) ####
  
  # Mesmo id_certificado com linhas diferentes. Essas linhas, e as demais
  # do mesmo id_osc e cadastro/certificado, não são alteradas.
  ids_div <- dados_old |> 
    distinct() |> 
    count(id_certificado) |> 
    filter(n > 1) |> 
    pull(id_certificado)
  
  grupos_div <- dados |> 
    filter(id_certificado %in% ids_div) |> 
    distinct(id_osc, cd_certificado)
  
  fora <- dados |> 
    semi_join(grupos_div, by = c("id_osc", "cd_certificado"))
  
  dados <- dados |> 
    anti_join(fora, by = "nr_linha_origem")
  
  
  ## Repetições exatas ####
  
  # Fica a linha de menor id_certificado (e a primeira da tabela). Vale
  # também para linhas do usuário: a cópia mantida tem a mesma informação.
  dados <- dados |> 
    arrange(id_certificado, nr_linha_origem)
  
  repete <- duplicated(select(dados, all_of(campos_orig)))
  
  p_repete <- dados |> 
    filter(repete) |> 
    mutate(tx_motivo = "repetição exata")
  
  dados <- dados |> 
    filter(!repete)
  
  # Casos A (sem início e sem fim, 2 ou mais linhas): ficam como estão.
  # Avaliados com todas as linhas, inclusive as do usuário.
  pend_a <- dados |> 
    filter(is.na(ini), is.na(fim)) |> 
    group_by(id_osc, cd_certificado) |> 
    filter(n() >= 2) |> 
    ungroup() |> 
    mutate(tx_pendencia = "caso A (sem início e sem fim)")
  
  
  ## Regras dos casos (linhas do usuário não entram) ####
  
  w <- dados |> 
    filter(!bo_usuario)
  
  # Data de fim inválida (ano 0001, 0025 etc.)
  p_fim_inv <- w |> 
    filter(year(fim) < 1000) |> 
    mutate(tx_motivo = "data de fim inválida")
  
  w <- anti_join(w, p_fim_inv, by = "nr_linha_origem")
  
  # Fim anterior ao início
  p_fim_ant <- w |> 
    filter(ini > fim) |> 
    mutate(tx_motivo = "fim anterior ao início")
  
  w <- anti_join(w, p_fim_ant, by = "nr_linha_origem")
  
  # Caso B: fim preenchido sem início
  p_b <- w |> 
    filter(is.na(ini), !is.na(fim)) |> 
    mutate(tx_motivo = "caso B (fim sem início)")
  
  w <- anti_join(w, p_b, by = "nr_linha_origem")
  
  # Caso D: sobreposição de períodos. Os períodos que se intercalam formam
  # um bloco; linha sem fim vale como período aberto.
  w_d <- w |> 
    filter(!is.na(ini)) |> 
    mutate(fim_ef = as.numeric(coalesce(fim, as.Date("9999-12-31"))),
           ini_n = as.numeric(ini)) |> 
    arrange(id_osc, cd_certificado, ini, fim_ef, id_certificado) |> 
    group_by(id_osc, cd_certificado) |> 
    mutate(fim_ant = dplyr::lag(cummax(fim_ef), default = -Inf),
           bloco = cumsum(ini_n >= fim_ant)) |> 
    group_by(id_osc, cd_certificado, bloco) |> 
    mutate(n_bloco = n(), n_abertas = sum(is.na(fim))) |> 
    ungroup()
  
  # Blocos só com períodos fechados: une em uma linha (menor id_certificado),
  # com o menor início e o maior fim. As absorvidas vão para a proposta.
  blocos_d <- w_d |> 
    filter(n_bloco >= 2, n_abertas == 0)
  
  mantida_d <- blocos_d |> 
    group_by(id_osc, cd_certificado, bloco) |> 
    summarise(nr_linha_origem = nr_linha_origem[which.min(id_certificado)],
              id_certificado_destino = min(id_certificado),
              ini_novo = min(ini),
              fim_novo = max(fim),
              n_unidas = n(),
              .groups = "drop")
  
  p_d <- blocos_d |> 
    anti_join(mantida_d, by = "nr_linha_origem") |> 
    left_join(select(mantida_d, id_osc, cd_certificado, bloco, 
                     id_certificado_destino),
              by = c("id_osc", "cd_certificado", "bloco")) |> 
    mutate(tx_motivo = "caso D (sobreposição unida em outra linha)")
  
  # Blocos com sobreposição que envolvem linha aberta: não há regra
  pend_d <- w_d |> 
    filter(n_bloco >= 2, n_abertas > 0, n_abertas < n_bloco) |> 
    mutate(tx_pendencia = "sobreposição envolvendo linha sem fim")
  
  w <- w |> 
    anti_join(p_d, by = "nr_linha_origem")
  
  # Caso C: várias linhas só com início, nenhuma com fim. Fica a mais
  # recente (empate: menor id_certificado).
  c_grupos <- w |> 
    group_by(id_osc, cd_certificado) |> 
    filter(n() >= 2, all(!is.na(ini)), all(is.na(fim))) |> 
    ungroup()
  
  mantida_c <- c_grupos |> 
    group_by(id_osc, cd_certificado) |> 
    arrange(desc(ini), id_certificado, .by_group = TRUE) |> 
    slice(1) |> 
    ungroup() |> 
    select(id_osc, cd_certificado, id_certificado_destino = id_certificado,
           nr_linha_origem)
  
  p_c <- c_grupos |> 
    anti_join(mantida_c, by = "nr_linha_origem") |> 
    left_join(select(mantida_c, id_osc, cd_certificado, 
                     id_certificado_destino),
              by = c("id_osc", "cd_certificado")) |> 
    mutate(tx_motivo = "caso C (só início; mantida a mais recente)")
  
  
  ## Resultado ####
  
  proposta <- bind_rows(p_repete, p_fim_inv, p_fim_ant, p_b, p_d, p_c) |> 
    select(all_of(campos_orig), nr_linha_origem, tx_motivo, 
           any_of("id_certificado_destino"))
  
  pendencias <- bind_rows(
    mutate(fora, tx_pendencia = "id_certificado com conteúdo divergente"),
    pend_a,
    pend_d
  ) |> 
    select(all_of(campos_orig), nr_linha_origem, tx_pendencia)
  
  # Tabela corrigida: tudo que não está na proposta, com os períodos unidos
  corrigido <- dados_old |> 
    mutate(nr_linha_origem = row_number()) |> 
    filter(!nr_linha_origem %in% proposta$nr_linha_origem) |> 
    left_join(select(mantida_d, nr_linha_origem, ini_novo, fim_novo),
              by = "nr_linha_origem") |> 
    mutate(dt_inicio_certificado = coalesce(ini_novo, dt_inicio_certificado),
           dt_fim_certificado = coalesce(fim_novo, dt_fim_certificado)) |> 
    select(all_of(campos_orig), nr_linha_origem)
  
  # Checagens
  assert_that(
    !any(corrigido$nr_linha_origem %in% proposta$nr_linha_origem),
    !anyDuplicated(proposta$nr_linha_origem),
    nrow(corrigido) + nrow(proposta) == n_antes,
    msg = "Tratamento de tb_certificado_old: linhas inconsistentes"
  )
  
  resumo <- proposta |> 
    count(tx_motivo, name = "linhas")
  
  message(glue(
    "tb_certificado_old: {n_antes} linhas antes e {nrow(corrigido)} depois; ",
    "{nrow(proposta)} na proposta de deleção; ",
    "{sum(mantida_d$n_unidas)} linhas unificadas em {nrow(mantida_d)} ",
    "períodos (caso D); {nrow(pendencias)} pendências; ",
    "{nrow(fora)} linhas de ids divergentes deixadas de fora"
  ))
  
  return(list(
    corrigido = select(corrigido, -nr_linha_origem),
    proposta_delecao = proposta,
    pendencias = pendencias,
    resumo = resumo,
    unificadas = mantida_d
  ))
  
  rm(dados, w, w_d, fora, grupos_div, ids_div, p_repete, p_fim_inv, 
     p_fim_ant, p_b, p_d, p_c, c_grupos, mantida_c, blocos_d, pend_a, 
     pend_d, repete, proposta, pendencias, corrigido, resumo, mantida_d, 
     campos_orig, n_antes)
}


# Cadastro: retoma o id da linha aberta do banco ####

# Para as linhas novas (id_certificado NA) de um cadastro: se a organização
# tem linha aberta no banco (sem fim e não marcada como inativa), a
# linha continua (mesmo id e mesmo início). Sem linha aberta, é um período
# novo (id fica NA e será criado em atribui_novos_ids).
retoma_linha_aberta <- function(dados, dados_old, cd) {
  
  abertas <- dados_old |> 
    filter(cd_certificado == cd,
           is.na(dt_fim_certificado),
           !(bo_certificado_ativo %in% FALSE)) |> 
    arrange(id_certificado) |> 
    distinct(id_osc, .keep_all = TRUE) |> 
    select(id_osc, id_aberta = id_certificado, 
           dt_inicio_aberta = dt_inicio_certificado)
  
  dados <- dados |> 
    left_join(abertas, by = "id_osc") |> 
    mutate(
      retoma = is.na(id_certificado) & !is.na(id_aberta),
      id_certificado = if_else(retoma, id_aberta, id_certificado),
      dt_inicio_certificado = if_else(
        retoma & !is.na(dt_inicio_aberta), 
        dt_inicio_aberta, dt_inicio_certificado)
    )
  
  message(glue("Cadastro {cd}: {sum(dados$retoma)} linhas abertas ",
               "retomadas; {sum(is.na(dados$id_certificado))} períodos novos"))
  
  dados <- dados |> 
    select(-id_aberta, -dt_inicio_aberta, -retoma)
  
  return(dados)
  rm(abertas, dados, dados_old, cd)
}


# Criação de ids novos ####

# Dá id_certificado (máximo existente + 1) às linhas sem id.
atribui_novos_ids <- function(dados, ids_existentes) {
  
  id_max <- max(c(0, ids_existentes), na.rm = TRUE)
  sem_id <- is.na(dados$id_certificado)
  
  dados$id_certificado[sem_id] <- id_max + seq_len(sum(sem_id))
  
  message(glue("{sum(sem_id)} novos IDs criados (a partir de {id_max + 1})."))
  
  assert_that(!anyNA(dados$id_certificado),
              !anyDuplicated(dados$id_certificado),
              msg = "id_certificado com NA ou duplicado")
  
  return(dados)
  rm(id_max, sem_id, dados, ids_existentes)
}

# Fim ####
