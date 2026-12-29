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

# Histórico e exclusão de quem saiu do quadro societário ####
# Regra de negócio: tb_quadro_societario guarda só o quadro atual das
# organizações ativas. Quem saiu (ou está em organização inativa) vai para
# tb_quadro_societario_historico, com a data de saída, e é excluído da tabela.
# Chave de pessoa: id_osc + CPF (11 dígitos) + nome do sócio, como na etapa 10c.

# Salvaguardas: tabela nova não pode estar vazia nem ter chave incompleta
assert_that(nrow(tb_quadro_societario) > 0,
            msg = "A tabela nova do quadro societário está vazia!")

assert_that(
  !anyNA(tb_quadro_societario[c("id_osc", "tx_cpf_socio", "tx_nome_socio")]),
  msg = "Há id_osc, CPF ou nome ausentes na tabela nova!")

assert_that(!anyDuplicated(tb_quadro_societario$id_quadro_societario),
            msg = "Há id_quadro_societario repetido na tabela nova!")

assert_that(
  dbExistsTable(conexao_mosc, Id(schema = "osc",
                                 table = "tb_quadro_societario_historico")),
  msg = "A tabela osc.tb_quadro_societario_historico não existe!")

# Situação das organizações no MOSC (tb_osc já atualizada acima):
situacao_osc <- tbl(conexao_mosc, "tb_osc") |> 
  select(id_osc, bo_osc_ativa) |> 
  collect()

# A tabela nova não pode conter organização inativa:
assert_that(
  all(tb_quadro_societario$id_osc %in% 
        situacao_osc$id_osc[situacao_osc$bo_osc_ativa]),
  msg = "A tabela nova tem sócios de organizações inativas!")

# Organizações ativas sem nenhum sócio na tabela nova (apenas informativo):
message("Organizações ativas sem sócios na tabela nova: ",
        sum(!situacao_osc$id_osc[situacao_osc$bo_osc_ativa] %in% 
              tb_quadro_societario$id_osc))

# Quadro antigo (ainda no banco) e cópia em disco:
tb_quadro_societario_old <- tbl(conexao_mosc, "tb_quadro_societario") |> 
  collect()

saveRDS(
  tb_quadro_societario_old, 
  glue("{diretorio_att}intermediate_files/tb_quadro_societario_old.Rds")
  )

# Contagem de linhas antes da atualização
n_antes <- nrow(tb_quadro_societario_old)

# Quem saiu: pessoa do quadro antigo ausente do novo na mesma organização.
# Inclui todos os sócios das organizações inativas.
chave_pessoa <- c("id_osc", "tx_cpf_socio", "tx_nome_socio")

socios_saida <- tb_quadro_societario_old |> 
  mutate(tx_cpf_socio = str_pad(as.character(tx_cpf_socio), 
                                width = 11, side = "left", pad = "0")) |> 
  anti_join(tb_quadro_societario, by = chave_pessoa) |> 
  left_join(situacao_osc, by = "id_osc") |> 
  mutate(
    dt_saida_socio = as.Date(Sys.Date()),
    # TRUE: saiu porque a organização foi baixada/anulada (inativa no MOSC)
    bo_saida_osc_inativa = !coalesce(bo_osc_ativa, FALSE)
  ) |> 
  select(any_of(c(
    "id_quadro_societario", "id_osc", "tx_nome_socio", "ft_nome_socio",
    "tx_cpf_socio", "ft_cpf_socio", "tx_data_entrada_socio",
    "ft_data_entrada_socio", "cd_qualificacao_socio",
    "ft_qualificacao_socio", "cd_tipo_socio", "ft_tipo_socio",
    "bo_oficial", "dt_saida_socio", "bo_saida_osc_inativa")))

# O banco antigo pode ter linhas repetidas (mesma organização, CPF, nome,
# cargo e entrada, com ids diferentes). O histórico não aceita repetição
# (restrição uq_hist_periodo): fica a linha de menor id_quadro_societario.
chave_historico <- c(chave_pessoa, "cd_qualificacao_socio", 
                     "tx_data_entrada_socio", "dt_saida_socio")

n_saida_bruto <- nrow(socios_saida)

socios_saida <- socios_saida |> 
  arrange(id_quadro_societario) |> 
  distinct(across(all_of(chave_historico)), .keep_all = TRUE)

message("Linhas repetidas descartadas do histórico: ", 
        n_saida_bruto - nrow(socios_saida))

# Evita duplicar o histórico se o script for executado de novo:
historico_atual <- tbl(conexao_mosc, "tb_quadro_societario_historico") |> 
  select(all_of(chave_historico)) |> 
  collect()

socios_saida <- socios_saida |> 
  anti_join(historico_atual, by = chave_historico)

message("Sócios que saíram (vão para o histórico): ", nrow(socios_saida))
message("  dos quais por organização inativa: ", 
        sum(socios_saida$bo_saida_osc_inativa))

# O histórico é gravado ANTES da exclusão: se algo falhar, nada se perde
# (uma nova execução não duplica, pelo anti_join acima). Sem
# dbWithTransaction: com copy = TRUE o dbplyr já abre uma transação própria
# para criar a tabela temporária (transações aninhadas dão erro), e o INSERT
# é um único comando, portanto atômico.
if(nrow(socios_saida) > 0) {
  rows_append(
    tbl(conexao_mosc, "tb_quadro_societario_historico"),
    socios_saida,
    copy = TRUE,
    in_place = TRUE
  )
  invisible(NULL)
}

# Linhas a excluir de tb_quadro_societario: ids antigos que não existem mais
# na tabela nova (pessoa que saiu, cargo extinto ou organização inativa).
# Ids reaproveitados (mesmo cargo na mesma organização) permanecem e são
# apenas atualizados pelo 'AtualizaDados' abaixo.
ids_excluir <- tb_quadro_societario_old |> 
  dplyr::filter(!id_quadro_societario %in% 
                  tb_quadro_societario$id_quadro_societario) |> 
  select(id_quadro_societario)

message("Linhas do quadro societário a excluir: ", nrow(ids_excluir))

if(nrow(ids_excluir) > 0) {
  # Um único DELETE (atômico: ou exclui tudo, ou nada). Sem
  # dbWithTransaction, pois copy = TRUE já abre transação própria.
  rows_delete(
    tbl(conexao_mosc, "tb_quadro_societario"), 
    ids_excluir,
    by = "id_quadro_societario", 
    copy = TRUE, 
    in_place = TRUE,
    unmatched = "ignore"
  )
  invisible(NULL)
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

rm(situacao_osc, chave_pessoa, chave_historico, n_saida_bruto, socios_saida,
   historico_atual, ids_excluir,
   ids_banco_pos, tb_quadro_societario_old)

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
