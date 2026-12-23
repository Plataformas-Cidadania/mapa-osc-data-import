# Scrip para controlar as funções de atualização MOSC

# By Murilo Junqueira (m.junqueira@yahoo.com.br)

# Created at 2024-03-01


library(tidyverse)
library(data.table)
library(stringr)
library(glue)
library(DBI)
library(RODBC)
library(RPostgres)
library(jsonlite)

# TODO :
##> 1. Colocar todas as formatações de dados desse script nos script (como 
##> 06_identificacao_osc_nabase_rfb.R)
##>

message("Início : ", format(now(), "%Y-%m-%d %H:%M:%S"))


# Atualiza controle de processos (tb_processos_atualizacao)  
if(!definicoes$att_teste) atualiza_processos_att(
  TipoAtt = "inicio", 
  id_att = id_presente_att, 
  id_processo = 4, 
  processo_nome = "Update banco de dados MOSC")

# tb_processos_atualizacao

# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
# Coneção à Base ####
# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

# Inicia a conexão com o bd portal_osc (se necessário):
if(!(exists("conexao_mosc") && dbIsValid(conexao_mosc))){
  source("src/specificFunctions/conexao_banco_mosc.R")
}


# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
# Carrega Dados ####
# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

# Verifica se os arquivos existem:
assert_that(file.exists(glue("{diretorio_att}output_files/tb_osc.RDS")))
assert_that(file.exists(glue("{diretorio_att}output_files/tb_dados_gerais.RDS")))
assert_that(file.exists(glue("{diretorio_att}output_files/tb_area_atuacao.RDS")))
assert_that(file.exists(glue("{diretorio_att}output_files/tb_contato.RDS")))
assert_that(file.exists(glue("{diretorio_att}output_files/tb_localizacao.RDS")))
assert_that(file.exists(glue("{diretorio_att}output_files/tb_quadro_societario.RDS")))
assert_that(file.exists(glue("{diretorio_att}output_files/tb_projeto.RDS")))



# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
# Carrega função de atualização ####
# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

# Função de atualização de dados:
source("src/specificFunctions/BDConnection.R")

# Garante que a função existe
assert_that(exists("AtualizaDados"))
assert_that(is.function(AtualizaDados))


# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
# Atualiza tb_osc: ####
# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

message("Inserindo dados da tabela 'tb_osc'")

# Deixa, a princípio, a variável bo_osc_ativa como FALSE, voltando para TRUE na presença dos dados novos
dbExecute(conexao_mosc, paste0("UPDATE tb_osc", "\n",
                               " SET bo_osc_ativa = FALSE",
                               ";"))

# Carrega dados RDS:
if(!exists('tb_osc')) {
  tb_osc <- readRDS(glue("{diretorio_att}output_files/tb_osc.RDS"))
}

# Alteração por causa do CNPJ alfanumérico:
tb_osc <- tb_osc |> 
  mutate(
    # Transformar em NA se todo o CNPJ não for numérico
    cd_identificador_osc_int = if_else(
      str_detect(cd_identificador_osc, "^[0-9]+$"),
      as.numeric(cd_identificador_osc),
      0
    ),
    
    cd_identificador_osc = str_pad(as.character(cd_identificador_osc), 
                                   width = 14, 
                                   side = "left", 
                                   pad = "0"),
  )


# Executa atualização
Atualizacao <- AtualizaDados(Conexao = conexao_mosc, 
                             DadosNovos = tb_osc, 
                             Chave = "id_osc", 
                             Table_NameAntigo = "tb_osc", 
                             verbose = TRUE, 
                             samples = TRUE)

assert_that(Atualizacao)
rm(Atualizacao, tb_osc)
gc()


# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
# Atualiza tb_dados_gerais: ####
# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

message("Inserindo dados da tabela 'tb_dados_gerais'")

# Carrega dados:
if(!exists('tb_dados_gerais')) {
  tb_dados_gerais <- readRDS(glue("{diretorio_att}output_files/tb_dados_gerais.RDS"))
}

# map_chr(tb_dados_gerais, class)

# Corrige tipos de dado
tb_dados_gerais[["dt_fechamento_osc"]] <- as_date(tb_dados_gerais[["dt_fechamento_osc"]])
tb_dados_gerais[["cd_natureza_juridica_osc"]] <- as.numeric(tb_dados_gerais[["cd_natureza_juridica_osc"]])
tb_dados_gerais[["dt_fundacao_osc"]] <- as_date(tb_dados_gerais[["dt_fundacao_osc"]])
tb_dados_gerais[["ft_fechamento_osc"]] <- as.character(tb_dados_gerais[["ft_fechamento_osc"]])
tb_dados_gerais[["cd_matriz_filial"]] <- as.integer(tb_dados_gerais[["cd_matriz_filial"]])
tb_dados_gerais[["nr_ano_fechamento_osc"]] <- as.integer(tb_dados_gerais[["nr_ano_fechamento_osc"]])


# Esta variável tem um interpretação diferente no banco de dados antigo e novo (investigar!)
# tb_dados_gerais[["dt_ano_cadastro_cnpj"]] <- NA_Date_
tb_dados_gerais[["dt_ano_cadastro_cnpj"]] <- as_date(tb_dados_gerais[["dt_ano_cadastro_cnpj"]])

# Executa atualização
Atualizacao <- AtualizaDados(Conexao = conexao_mosc, 
                             DadosNovos = tb_dados_gerais, 
                             Chave = "id_osc", 
                             Table_NameAntigo = "tb_dados_gerais", 
                             verbose = TRUE, 
                             samples = TRUE)

assert_that(Atualizacao)
rm(Atualizacao, tb_dados_gerais)
gc()



# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
# Atualiza tb_dados_gerais (data de fechamento): ####
# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

# Carrega dados:
if(!exists('tb_dados_gerais')) {
  DtFechamentoOSC <- readRDS(glue("{diretorio_att}intermediate_files/DtFechamentoOSC.RDS"))
}

# Busca no banco só os id_osc cujas chaves estão em DtFechamentoOSC
# (semi_join com copy = TRUE cria uma tabela temporária no servidor)
old_data <- tbl(conexao_mosc, "tb_osc") |>
  select(id_osc, cd_identificador_osc) |>
  semi_join(distinct(DtFechamentoOSC, cd_identificador_osc), 
            by = "cd_identificador_osc", copy = TRUE) |>
  collect()

# Insere id_osc em DtFechamentoOSC
DtFechamentoOSC_Update <- DtFechamentoOSC |>
  left_join(old_data, by = "cd_identificador_osc") |> 
  filter(!is.na(id_osc)) |> 
  mutate(
    ft_fechamento_osc = paste0("CNPJ/SRF/MF/", codigo_presente_att),
    dt_fechamento_osc = ymd(dt_fechamento_osc),
    cd_identificador_osc = as.character(cd_identificador_osc),
    dt_ultima_att = ymd(dt_ultima_att),
    nr_ano_fechamento_osc = as.integer(nr_ano_fechamento_osc),
  ) |> 
  select(id_osc, 
         cd_situacao_cadastral, 
         dt_fechamento_osc, 
         nr_ano_fechamento_osc, 
         ft_fechamento_osc)


# Executa atualização
Atualizacao <- AtualizaDados(Conexao = conexao_mosc, 
                             DadosNovos = DtFechamentoOSC_Update, 
                             Chave = "id_osc", 
                             Table_NameAntigo = "tb_dados_gerais", 
                             verbose = TRUE, 
                             samples = TRUE)

assert_that(Atualizacao)
rm(Atualizacao, DtFechamentoOSC_Update)
rm(old_data, DtFechamentoOSC)
gc()


# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
# Atualiza tb_contato: ####
# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

message("Inserindo dados da tabela 'tb_contato'")

# Carrega dados:
if(!exists('tb_contato')) {
  tb_contato <- readRDS(glue("{diretorio_att}output_files/tb_contato.RDS"))
}

# Executa atualização
Atualizacao <- AtualizaDados(Conexao = conexao_mosc, 
                             DadosNovos = tb_contato, 
                             Chave = "id_osc", 
                             Table_NameAntigo = "tb_contato", 
                             verbose = TRUE, 
                             samples = TRUE)

assert_that(Atualizacao)
rm(Atualizacao, tb_contato)
gc()


# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
# Atualiza tb_localizacao: ####
# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

message("Inserindo dados da tabela 'tb_localizacao'")

# Carrega dados:
if(!exists('tb_localizacao')) {
  tb_localizacao <- readRDS(glue("{diretorio_att}output_files/tb_localizacao.RDS"))
}

# Arrumar a classe das variáveis
tb_localizacao[["dt_geocodificacao"]] <- as_date(tb_localizacao[["dt_geocodificacao"]])
tb_localizacao[["cd_fonte_geocodificacao"]] <- as.integer(tb_localizacao[["cd_fonte_geocodificacao"]])
tb_localizacao[["tx_bairro_encontrado"]] <- as.character(tb_localizacao[["tx_bairro_encontrado"]])
tb_localizacao[["ft_bairro_encontrado"]] <- as.character(tb_localizacao[["ft_bairro_encontrado"]])

# Executa atualização
Atualizacao <- AtualizaDados(Conexao = conexao_mosc,
                             DadosNovos = tb_localizacao,
                             Chave = "id_osc",
                             Table_NameAntigo = "tb_localizacao",
                             GeoVar = c("geo_localizacao"),
                             verbose = TRUE,
                             samples = TRUE)

assert_that(Atualizacao)
rm(Atualizacao, tb_localizacao)
gc()



# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
# Atualiza tb_area_atuacao: ####
# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

message("Inserindo dados da tabela 'tb_area_atuacao'")

# Carrega dados:
if(!exists('tb_area_atuacao')) {
  tb_area_atuacao <- readRDS(glue("{diretorio_att}output_files/tb_area_atuacao.RDS"))
}

# Corrige tipos de dado
tb_area_atuacao[["id_osc"]] <- as.integer(tb_area_atuacao[["id_osc"]])
tb_area_atuacao[["cd_area_atuacao"]] <- as.integer(tb_area_atuacao[["cd_area_atuacao"]])
tb_area_atuacao[["cd_subarea_atuacao"]] <- as.integer(tb_area_atuacao[["cd_subarea_atuacao"]])

# Executa atualização
Atualizacao <- AtualizaDados(Conexao = conexao_mosc,
                             DadosNovos = tb_area_atuacao,
                             Chave = "id_area_atuacao",
                             Table_NameAntigo = "tb_area_atuacao",
                             verbose = TRUE,
                             samples = TRUE)

assert_that(Atualizacao)
rm(Atualizacao, tb_area_atuacao)
gc()


# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
# Atualiza tb_quadro_societario: ####
# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

message("Inserindo dados da tabela 'tb_quadro_societario'")

# Carrega dados:
if(!exists('tb_quadro_societario')) {
  tb_quadro_societario <- readRDS(glue("{diretorio_att}output_files/tb_quadro_societario.RDS"))
}

# Corrige tipos de dado
tb_quadro_societario[["id_osc"]] <- as.integer(tb_quadro_societario[["id_osc"]])

# Exclui os vínculos de quem saiu da organização ####
# Regra de negócio (decisão jurídica): quem não consta mais na tabela nova
# perde a linha no banco, sem guardar histórico (sem data de saída).
# Chave: id_osc + CPF (11 dígitos) + nome do sócio, a mesma da etapa 10c.
# A exclusão vale só para organizações presentes na tabela nova: as demais
# ficam intactas (ver relatório de contagens abaixo).

# Salvaguardas: tabela nova não pode estar vazia nem ter chave incompleta
assert_that(nrow(tb_quadro_societario) > 0,
            msg = "A tabela nova do quadro societário está vazia!")

assert_that(
  !anyNA(tb_quadro_societario[c("id_osc", "tx_cpf_socio", "tx_nome_socio")]),
            msg = "Há id_osc, CPF ou nome ausentes na tabela nova!")

# Salva dados históricos:
tb_quadro_societario_old <- tbl(conexao_mosc, "tb_quadro_societario") |> 
  collect()

saveRDS(
  tb_quadro_societario_old, 
  glue("{diretorio_att}intermediate_files/tb_quadro_societario_old.Rds")
  )

# Contagem de linhas antes da atualização
n_antes <- tb_quadro_societario_old |> 
  count() |> pull(n) |> as.numeric()

# Chaves da tabela nova e organizações que nela aparecem
chave_nova <- tb_quadro_societario |> 
  mutate(chave = paste0(id_osc, "_", 
                        str_pad(tx_cpf_socio, 11, "left", "0"), "_", 
                        tx_nome_socio)) |> 
  pull(chave)

# Universo da exclusão: todas as organizações ativas (tb_osc já atualizada
# acima). Assim, a organização que ficou sem nenhum sócio na tabela nova também
# tem o quadro antigo excluído. Organizações inativas ficam intactas.
orgs_novas <- tbl(conexao_mosc, "tb_osc") |> 
  dplyr::filter(bo_osc_ativa) |> 
  select(id_osc) |> 
  collect() |> 
  pull(id_osc)

# Linhas atuais do banco, com a mesma chave
quadro_banco <- tbl(conexao_mosc, "tb_quadro_societario") |> 
  select(id_quadro_societario, id_osc, tx_cpf_socio, tx_nome_socio) |> 
  collect() |> 
  mutate(chave = paste0(id_osc, "_", 
                        str_pad(as.character(tx_cpf_socio), 11, "left", "0"),
                        "_", tx_nome_socio))

# Só entram na exclusão as organizações que aparecem na tabela nova
ids_excluir <- quadro_banco |> 
  filter(id_osc %in% orgs_novas, !chave %in% chave_nova) |> 
  select(id_quadro_societario)

message("Organizações ativas sem nenhum sócio na tabela nova (esvaziadas): ",
        n_distinct(quadro_banco$id_osc[
          quadro_banco$id_osc %in% orgs_novas &
            !quadro_banco$id_osc %in% tb_quadro_societario$id_osc]))

message("Organizações do banco fora do universo ativo (preservadas): ",
        n_distinct(quadro_banco$id_osc[!quadro_banco$id_osc %in% orgs_novas]))

message("Linhas do quadro societário a excluir: ", nrow(ids_excluir))

# Exclui no banco, pela chave primária (sem coluna auxiliar)
if(nrow(ids_excluir) > 0) {
  # Amostra das linhas excluídas, para conferência
  message("Amostra de id_quadro_societario excluídos: ",
          paste(head(sample(ids_excluir$id_quadro_societario), 20),
                collapse = ", "))
  
  # Dentro de uma transação: ou exclui tudo, ou não exclui nada
  dbWithTransaction(conexao_mosc, rows_delete(
    tbl(conexao_mosc, "tb_quadro_societario"), 
    ids_excluir,
    by = "id_quadro_societario", 
    copy = TRUE, 
    in_place = TRUE,
    unmatched = "ignore"
    ))
  invisible(NULL
    )
}

# Conferência da exclusão e ids que restaram no banco
ids_banco_pos <- tbl(conexao_mosc, "tb_quadro_societario") |> 
  select(id_quadro_societario) |> 
  collect() |> 
  pull(id_quadro_societario)

n_pos_exclusao <- length(ids_banco_pos)
n_excluidas <- n_antes - n_pos_exclusao

assert_that(n_excluidas == nrow(ids_excluir),
            msg = "Linhas excluídas diferem das linhas selecionadas!")

n_inserir_esperado <- sum(!tb_quadro_societario$id_quadro_societario %in% 
                            ids_banco_pos)

rm(chave_nova, orgs_novas, quadro_banco, ids_excluir, ids_banco_pos)
rm(tb_quadro_societario_old)

# Executa atualização
Atualizacao <- AtualizaDados(Conexao = conexao_mosc,
                             DadosNovos = tb_quadro_societario,
                             Chave = "id_quadro_societario",
                             Table_NameAntigo = "tb_quadro_societario",
                             verbose = TRUE,
                             samples = TRUE)

assert_that(Atualizacao)

# Relatório de contagens do quadro societário ####
n_depois <- tbl(conexao_mosc, "tb_quadro_societario") |> 
  count() |> pull(n) |> as.numeric()

n_inseridas <- n_depois - n_pos_exclusao

message(glue("Quadro societário - antes: {n_antes} | ",
             "excluídas: {n_excluidas} | inseridas: {n_inseridas} | ",
             "final: {n_depois}"))

assert_that(n_antes - n_excluidas + n_inseridas == n_depois,
            n_inseridas == n_inserir_esperado,
            msg = "As contagens do quadro societário não batem!")

rm(n_antes, n_excluidas, n_pos_exclusao, n_inserir_esperado, n_depois,
   n_inseridas)
rm(Atualizacao, tb_quadro_societario)
gc()


  # ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  # Atualiza tb_projeto ####
  # ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
  
  message("Inserindo dados da tabela 'tb_projeto'")
  
  # Carrega dados:
  if(!exists('tb_projeto')) {
    tb_projeto <- readRDS(glue("{diretorio_att}output_files/tb_projeto.RDS"))
  }
  
  # Corrige tipos de dado
  tb_projeto[["cd_status_projeto"]] <- as.integer(tb_projeto[["cd_status_projeto"]])
  tb_projeto[["nr_numero_instrumento"]] <- as.integer(tb_projeto[["nr_numero_instrumento"]])
  
  # Temporariamente, apaga alguns dados, devido a restrições no banco de dados
  tb_projeto[["cd_municipio"]] <- NA_integer_
  tb_projeto[["ft_municipio"]] <- NA_character_
  tb_projeto[["cd_uf"]] <- NA_integer_
  tb_projeto[["ft_uf"]] <- NA_character_
  
  # Executa atualização
  Atualizacao <- AtualizaDados(Conexao = conexao_mosc,
                               DadosNovos = tb_projeto,
                               Chave = "id_projeto",
                               Table_NameAntigo = "tb_projeto",
                               verbose = TRUE,
                               samples = TRUE)
  
  assert_that(Atualizacao)
  rm(Atualizacao, tb_projeto)
  gc()
  


# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
# Atualiza tb_relacoes_trabalho (RAIS): ####
# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~


if( definicoes$atualiza_RAIS ) {
  
  message("Inserindo dados da tabela 'tb_relacoes_trabalho'")
  
  # Carrega dados:
  if(!exists('tb_relacoes_trabalho')) {
    tb_relacoes_trabalho <- readRDS(glue("{diretorio_att}output_files/tb_relacoes_trabalho.RDS"))
  }
  
  # Corrige tipos de dado
  # tb_relacoes_trabalho[["nr_trabalhadores_voluntarios"]] <- as.integer(tb_relacoes_trabalho[["nr_trabalhadores_voluntarios"]])
  # tb_relacoes_trabalho[["ft_trabalhadores_voluntarios"]] <- as.character(tb_relacoes_trabalho[["ft_trabalhadores_voluntarios"]])
  
  # Executa atualização
  Atualizacao <- AtualizaDados(Conexao = conexao_mosc,
                               DadosNovos = tb_relacoes_trabalho,
                               Chave = "id_osc",
                               Table_NameAntigo = "tb_relacoes_trabalho",
                               verbose = TRUE,
                               samples = TRUE)
  
  assert_that(Atualizacao)
  rm(Atualizacao, tb_relacoes_trabalho)
  
}


# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
# Atualiza dos views ####
# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

assert_that(file.exists("tab_auxiliares/31_refresh_views_mat.sql"))

refresh_views <- read_lines("tab_auxiliares/31_refresh_views_mat.sql")

for (i in seq_along(refresh_views)) {
  # i <- 16
  message(refresh_views[i])
  try( dbExecute(conexao_mosc, refresh_views[i]))
}
rm(i, refresh_views)

# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
# Finalização da rotina ####
# ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

# Atualiza controle de processos (tb_processos_atualizacao)  
if(!definicoes$att_teste) atualiza_processos_att(
  TipoAtt = "fim", 
  id_att = id_presente_att, 
  id_processo = 4)

processos_att_atual <- unique(c(processos_att_atual[processos_att_atual != 40], 41))

rm(AtualizaDados)

message("Fim : ", format(now(), "%Y-%m-%d %H:%M:%S"))

# Fim ####
