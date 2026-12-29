# Instituto de Economia Aplicada - IPEA

# Objetivo do Script: completa a chave 'id_osc' do tb_certificado (gerado na
# etapa 04a) com os ids das organizações definidos na etapa 09. Na 04a, as
# organizações novas ainda não tinham id_osc (ficava NA); aqui o id é
# recuperado do idControl, que já inclui as organizações novas. O script
# não lê nem grava nas tabelas do banco.

# Autor do Script: Murilo Junqueira 
# (m.junqueira@yahoo.com.br; murilo.junqueira@ipea.gov.br)

# Data de Criação do Scrip: 2025-07-10
# Reformulado em: 2026-12-23 (antes: lia planilhas de certificados; esse
# papel passou para a etapa 04a)

#~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
# Setup ####
#~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

## Inputs:
# - tb_certificado (memória ou output_files/tb_certificado.RDS), da etapa 04a:
#   com id_certificado completo e id_osc NA para organizações novas;
# - idControl (output_files/idControl.RDS ou memória), da etapa 09.

## Funções auxiliares:
# - Check_PK_Rules (generalFunctions).

## Outputs:
# - tb_certificado com id_osc completo (sobrescreve o RDS, se salva_backup).
#   Linhas cujo CNPJ não está no idControl continuam com id_osc NA e não
#   sobem para o banco (a coluna cd_identificador_osc é descartada só no
#   upload).

#~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
# Atribui id_osc aos certificados ####
#~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

# Executa o processo se não foi feito anteriormente
# "101": Processo 10 (Atualização dos Certificados) e 1 (completo)
if(!(101 %in% processos_att_atual)) {
  
  message("Atribui id_osc aos certificados")
  message("Início : ", format(now(), "%Y-%m-%d %H:%M:%S"))
  
  # bibliotecas necessárias:
  library(dplyr)
  library(glue)
  library(stringr)
  library(lubridate)
  library(assertthat)
  
  Sys.sleep(2) # Dar um tempo apenas para o usuário ler as mensagens
  
  ## Início do processo ####
  processos_att_atual <- unique(
    c(processos_att_atual[processos_att_atual != 101], 100))
  
  # Atualiza controle de processos (tb_processos_atualizacao)  
  if(!definicoes$att_teste) atualiza_processos_att(
    TipoAtt = "inicio", 
    id_att = id_presente_att, 
    id_processo = 10, 
    processo_nome = "Atribui id_osc aos certificados")
  
  source("src/generalFunctions/Check_PK_Rules.R")
  
  ## Carrega os dados ####
  
  # tb_certificado da etapa 04a (memória ou arquivo salvo):
  path_file_cert <- glue("{diretorio_att}output_files/tb_certificado.RDS")
  
  assert_that(
    exists("tb_certificado") || file.exists(path_file_cert),
    msg = "'tb_certificado' não encontrado na memória ou em arquivo salvo!"
  )
  
  if(!exists("tb_certificado")) tb_certificado <- readRDS(path_file_cert)
  
  assert_that(
    all(c("id_certificado", "id_osc", "cd_identificador_osc") %in% 
          names(tb_certificado)),
    msg = "Faltam id_certificado, id_osc ou cd_identificador_osc!"
  )
  
  # idControl da etapa 09 (inclui as organizações novas). Prefere o arquivo:
  path_idControl <- glue("{diretorio_att}output_files/idControl.RDS")
  
  assert_that(
    file.exists(path_idControl) || exists("idControl"),
    msg = "'idControl' não encontrado na memória ou em arquivo salvo!"
  )
  
  if(file.exists(path_idControl)) idControl <- readRDS(path_idControl)
  
  idControl <- idControl |> 
    select(id_osc, cd_identificador_osc) |> 
    mutate(id_osc = as.integer(id_osc),
           cd_identificador_osc = str_pad(as.character(cd_identificador_osc),
                                          width = 14, 
                                          side = "left", 
                                          pad = "0")) |> 
    rename(id_osc_idControl = id_osc)
  
  assert_that(!anyNA(idControl$id_osc_idControl),
              !anyDuplicated(idControl$cd_identificador_osc),
              msg = "idControl com id_osc ausente ou CNPJ repetido (etapa 09)!")
  
  ## Completa id_osc ####
  
  n_linhas <- nrow(tb_certificado)
  
  tb_certificado <- tb_certificado |> 
    mutate(id_osc = as.integer(id_osc),
           cd_identificador_osc = str_pad(as.character(cd_identificador_osc),
                                          width = 14, 
                                          side = "left", 
                                          pad = "0")) |> 
    left_join(idControl, by = "cd_identificador_osc")
  
  # O id que a 04a já trouxe (organização que já estava em tb_osc) tem que ser
  # o mesmo do idControl; senão há inconsistência entre as etapas:
  n_conflito <- sum(!is.na(tb_certificado$id_osc) & 
                      !is.na(tb_certificado$id_osc_idControl) & 
                      tb_certificado$id_osc != tb_certificado$id_osc_idControl)
  
  assert_that(n_conflito == 0,
              msg = glue("{n_conflito} linha(s) com id_osc diferente do ",
                         "idControl!"))
  
  n_preenchidas <- sum(is.na(tb_certificado$id_osc) & 
                         !is.na(tb_certificado$id_osc_idControl))
  
  tb_certificado <- tb_certificado |> 
    mutate(id_osc = coalesce(id_osc, id_osc_idControl)) |> 
    select(-id_osc_idControl)
  
  message("Linhas com id_osc preenchido agora: ", n_preenchidas)
  message("Linhas ainda sem id_osc (CNPJ fora do idControl): ", 
          sum(is.na(tb_certificado$id_osc)))
  
  ## Checagens finais ####
  
  # Nenhuma linha pode ser criada ou perdida:
  assert_that(nrow(tb_certificado) == n_linhas,
              msg = "O número de linhas de tb_certificado mudou!")
  
  # Chave primária (id_certificado) única e não nula:
  Check_PK_Rules(tb_certificado$id_certificado)
  
  ## Salva arquivo Backup ####
  if(definicoes$salva_backup) saveRDS(tb_certificado, path_file_cert)
  
  # Atualiza controle de processos ####
  processos_att_atual <- unique(
    c(processos_att_atual[processos_att_atual != 100], 101))
  
  # Atualiza controle de processos (tb_processos_atualizacao)  
  if(!definicoes$att_teste) atualiza_processos_att(
    TipoAtt = "fim", 
    id_att = id_presente_att, 
    id_processo = 10, 
    path_file_backup = if(definicoes$salva_backup) path_file_cert else NULL)
  
  # Limpa a memória (tb_certificado fica em memória só se não foi salvo em
  # disco, para as etapas seguintes):
  rm(path_file_cert, path_idControl, idControl, n_linhas, n_conflito,
     n_preenchidas, Check_PK_Rules)
  if(definicoes$salva_backup) rm(tb_certificado)
  gc()
  
  message("Fim : ", format(now(), "%Y-%m-%d %H:%M:%S"))
  
} else {
  
  # Caso o processo já tenha sido feito anteriormente ####
  assert_that(
    exists("tb_certificado") || 
      file.exists(glue("{diretorio_att}output_files/tb_certificado.RDS")),
    msg = glue("Não foi encontrado o objeto ou arquivo 'tb_certificado' da ",
               "atualização. Verifique porque o processo 10 consta como ",
               "concluído sem ele!")) %>% 
    if(.)  message("id_osc dos certificados já atribuído anteriormente")
  
}


# Fim ####
