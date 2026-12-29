# Instituto de Economia Aplicada - IPEA

#> Objetivo do Script: atualização de campos e tabelas antes da atualização 
#> no MOSC dia 2026-12-28. As tabelas que serão atualizadas, bem como as suas 
#> justificativas são as seguintes:

#> Cria osc.tb_quadro_societario_historico: mesmas variáveis de 
#> tb_quadro_societario + data de saída e indicador de saída por inatividade
#> da organização.

##> Justificativa: como a nova dinâmica de atualização da tabela 
##> osc.tb_quadro_societario vai ser apagar tudo e atualizar tudo, precisamos
##> de outro lugar para guardar os dados históricos, pessoas que entrara e 
##> saíram da organização.

#> Alterações na tabela osc.tb_osc:
##> 1. Renomear co campo 'cd_identificador_osc' para 'cd_identificador_osc_int'
##> 2. Criar campo 'cd_identificador_osc' com padrão texto (string).
##> 3. Espelhar o valor de cd_identificador_osc_int para cd_identificador_osc,
##> adaptado para texto.

##> Justificativa:  poder incorporar os CNPJ alfanuméricos da RFB a partir do
##> final de 2026.

#> Alterações na tabela osc.tb_certificado:
##> 1. Cria campo bo_certificado_ativo (boolean)
##> 2. Cria campo dt_status_certificado (date)
##> 3. Cria campo dt_dados_certificado (date)

##> Justificativa: poder controlar as diferentes temporalidades dos cadastros e
##> certificados, pois recebemos dados com grande defazagem temporal. Então, 
##> temos que controlar a data que recebemos os dados  (dt_status_certificado) e
##> a data que o órgão emissor produziu seu dado (dt_dados_certificado)

#> Adiciona linhas novas na tabela syst.dc_certificado:
##> cd_certificado | tx_nome_certificado
##> 10 | CNES
##> 11 | CNEAS
##> 12 | SALIC

##> Justificativa: poder incorporar novos dados à tabela osc.tb_certificado.

#> Esse script deve foi executado apenas uma vez no banco de produção, em 
#> 2026-12-28

# Autor do Script: Murilo Junqueira 
# (m.junqueira@yahoo.com.br; murilo.junqueira@ipea.gov.br)

# Data de Criação do Scrip: 2026-12-23

library(tidyverse)
library(dbplyr)
library(DBI)
library(RODBC)
library(RPostgres)



source("src/generalFunctions/postCon.R") 

# Banco de Produção:
conexao_mosc_producao <- postCon(
  "keys/psql12-usr_manutencao_mapa.json", 
  Con_options = "-c search_path=osc")

# Banco de Homologação (para teste e checagem):
conexao_mosc_homologacao <- postCon(
  "keys/psql12-homolog_key.json", 
  Con_options = "-c search_path=osc")


#~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
# Cria osc.tb_quadro_societario_historico ####
#~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

dbExecute(conexao_mosc_producao, "
CREATE TABLE IF NOT EXISTS osc.tb_quadro_societario_historico (
  id_quadro_societario_historico SERIAL,
  id_quadro_societario  integer NOT NULL,
  id_osc                integer,
  tx_nome_socio         text NOT NULL,
  ft_nome_socio         text,
  tx_cpf_socio          text NOT NULL,
  ft_cpf_socio          text,
  tx_data_entrada_socio date,
  ft_data_entrada_socio text,
  cd_qualificacao_socio integer NOT NULL,
  ft_qualificacao_socio text,
  cd_tipo_socio         integer NOT NULL,
  ft_tipo_socio         text,
  bo_oficial            boolean NOT NULL,
  dt_saida_socio        date NOT NULL,
  bo_saida_osc_inativa  boolean NOT NULL DEFAULT FALSE,
  CONSTRAINT pk_tb_quadro_societario_historico
    PRIMARY KEY (id_quadro_societario_historico),
  CONSTRAINT fk_hist_id_osc
    FOREIGN KEY (id_osc) REFERENCES osc.tb_osc(id_osc),
  CONSTRAINT fk_hist_cd_tipo_socio
    FOREIGN KEY (cd_tipo_socio) REFERENCES syst.dc_tipo_socio(cd_tipo_socio),
  CONSTRAINT fk_hist_cd_qualificacao_socio
    FOREIGN KEY (cd_qualificacao_socio)
    REFERENCES syst.dc_qualificacao_socio(cd_qualificacao_socio),
  CONSTRAINT uq_hist_periodo
    UNIQUE (id_osc, tx_cpf_socio, tx_nome_socio, cd_qualificacao_socio,
            tx_data_entrada_socio, dt_saida_socio)
);")


#~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
# Alterações na tabela osc.tb_osc ####
#~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

# Proteção contra execução dupla: cada etapa só é feita se ainda não foi
# feita. Tudo ocorre em uma única transação (ou faz tudo, ou nada).

colunas_osc <- tbl(conexao_mosc_producao, 
                   in_schema("information_schema", "columns")) %>% 
  filter(table_schema == "osc", table_name == "tb_osc") %>% 
  select(column_name, data_type) %>% 
  collect()

# Tipo atual do campo 'cd_identificador_osc' (numeric antes, text depois)
tipo_id_osc <- colunas_osc %>% 
  filter(column_name == "cd_identificador_osc") %>% 
  pull(data_type)

# O renome só vale se o campo atual ainda é numérico e o '_int' não existe
precisa_renomear <- 
  !"cd_identificador_osc_int" %in% colunas_osc$column_name &&
  identical(tipo_id_osc, "numeric")

unicidade_osc <- tbl(conexao_mosc_producao, "pg_constraint") %>% 
  filter(conname == "un_cd_identificador_osc") %>% 
  mutate(definicao = pg_get_constraintdef(oid)) %>% 
  select(definicao) %>% 
  collect()

# A unicidade já está correta se vale para o campo e ele já é texto
unicidade_ok <- 
  "UNIQUE (cd_identificador_osc)" %in% unicidade_osc$definicao &&
  !precisa_renomear && 
  identical(tipo_id_osc, "text")

dbWithTransaction(conexao_mosc_producao, {
  
  # 1. Renomeia o campo numérico para 'cd_identificador_osc_int'. O
  # comentário antigo acompanha o campo renomeado, por isso é atualizado.
  if (precisa_renomear) {
    
    dbExecute(conexao_mosc_producao, "
      ALTER TABLE osc.tb_osc
        RENAME COLUMN cd_identificador_osc TO cd_identificador_osc_int;")
    
    dbExecute(conexao_mosc_producao, paste0("
      COMMENT ON COLUMN osc.tb_osc.cd_identificador_osc_int IS ",
      dbQuoteString(conexao_mosc_producao, paste0(
        "Número de identificação da OSC (CNPJ ou CEI) em formato numérico ",
        "(legado; usar cd_identificador_osc)")), ";"))
    
  }
  
  # 2. Cria o novo campo 'cd_identificador_osc' (texto), se não existir
  dbExecute(conexao_mosc_producao, "
    ALTER TABLE osc.tb_osc
      ADD COLUMN IF NOT EXISTS cd_identificador_osc text;")
  
  # 3. Espelha o valor numérico em texto, com 14 posições (zeros à
  # esquerda, padrão do CNPJ). Só preenche o que ainda está vazio.
  dbExecute(conexao_mosc_producao, "
    UPDATE osc.tb_osc
       SET cd_identificador_osc = 
             lpad(cd_identificador_osc_int::bigint::text, 14, '0')
     WHERE cd_identificador_osc IS NULL;")
  
  # 4. Troca a restrição de unicidade: a antiga (herdada do campo numérico)
  # sai e a nova passa a valer para o campo texto, como na homologação.
  if (!unicidade_ok) {
    
    dbExecute(conexao_mosc_producao, "
      ALTER TABLE osc.tb_osc
        DROP CONSTRAINT IF EXISTS un_cd_identificador_osc;")
    
    dbExecute(conexao_mosc_producao, "
      ALTER TABLE osc.tb_osc
        ADD CONSTRAINT un_cd_identificador_osc
        UNIQUE (cd_identificador_osc);")
  }
})

rm(colunas_osc, tipo_id_osc, precisa_renomear, unicidade_osc, unicidade_ok)


#~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
# Alterações na tabela osc.tb_certificado ####
#~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

# Os registros já existentes ficam com os novos campos nulos (igual à
# homologação); eles serão preenchidos nas próximas cargas.
dbExecute(conexao_mosc_producao, "
  ALTER TABLE osc.tb_certificado
    ADD COLUMN IF NOT EXISTS bo_certificado_ativo boolean,
    ADD COLUMN IF NOT EXISTS dt_status_certificado date,
    ADD COLUMN IF NOT EXISTS dt_dados_certificado date;")



#~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
# Novas linhas em syst.dc_certificado ####
#~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

novos_certificados <- data.frame(
  cd_certificado = c(10L, 11L, 12L),
  tx_nome_certificado = c("CNES", "CNEAS", "SALIC"))

# Insere só os códigos que ainda não existem
certificados_atuais <- tbl(conexao_mosc_producao, 
                           in_schema("syst", "dc_certificado")) %>% 
  select(cd_certificado) %>% 
  collect()

novos_certificados <- novos_certificados %>% 
  filter(!cd_certificado %in% certificados_atuais$cd_certificado)

if (nrow(novos_certificados) > 0) {
  rows_insert(
    tbl(conexao_mosc_producao, in_schema("syst", "dc_certificado")),
    novos_certificados, 
    by = "cd_certificado", 
    conflict = "ignore", 
    copy = TRUE,
    in_place = TRUE)
}

rm(novos_certificados, certificados_atuais)


#~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
# Metadados (comentários de tabelas e campos) ####
#~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

# Descrições baseadas na homologação, com pequenos ajustes de clareza.
# Linhas com tx_campo = NA descrevem a tabela.
metadados <- tribble(
  ~esquema, ~tabela, ~tx_campo, ~descricao,
  
  # osc.tb_quadro_societario_historico
  "osc", "tb_quadro_societario_historico", NA,
  paste0("Histórico do quadro societário: sócios que saíram da OSC ou ",
         "cuja OSC ficou inativa"),
  "osc", "tb_quadro_societario_historico", "id_quadro_societario_historico",
  "Identificador do registro histórico (chave primária)",
  "osc", "tb_quadro_societario_historico", "id_quadro_societario",
  "Identificador do registro original em osc.tb_quadro_societario",
  "osc", "tb_quadro_societario_historico", "id_osc",
  "Identificador da OSC",
  "osc", "tb_quadro_societario_historico", "tx_nome_socio",
  "Nome do sócio",
  "osc", "tb_quadro_societario_historico", "ft_nome_socio",
  "Fonte do nome do sócio",
  "osc", "tb_quadro_societario_historico", "tx_cpf_socio",
  "CPF do sócio (pode estar mascarado na fonte)",
  "osc", "tb_quadro_societario_historico", "ft_cpf_socio",
  "Fonte do CPF do sócio",
  "osc", "tb_quadro_societario_historico", "tx_data_entrada_socio",
  "Data de entrada do sócio na OSC",
  "osc", "tb_quadro_societario_historico", "ft_data_entrada_socio",
  "Fonte da data de entrada do sócio",
  "osc", "tb_quadro_societario_historico", "cd_qualificacao_socio",
  "Código da qualificação do sócio (syst.dc_qualificacao_socio)",
  "osc", "tb_quadro_societario_historico", "ft_qualificacao_socio",
  "Fonte da qualificação do sócio",
  "osc", "tb_quadro_societario_historico", "cd_tipo_socio",
  "Código do tipo de sócio (syst.dc_tipo_socio)",
  "osc", "tb_quadro_societario_historico", "ft_tipo_socio",
  "Fonte do tipo de sócio",
  "osc", "tb_quadro_societario_historico", "bo_oficial",
  "Registro vindo de base oficial",
  "osc", "tb_quadro_societario_historico", "dt_saida_socio",
  "Data em que o sócio deixou de constar no quadro societário",
  "osc", "tb_quadro_societario_historico", "bo_saida_osc_inativa",
  "Indica que a saída ocorreu porque a OSC ficou inativa",
  
  # osc.tb_osc (o comentário de '_int' é definido na etapa do renome)
  "osc", "tb_osc", "cd_identificador_osc",
  paste0("Número de identificação da OSC (CNPJ ou CEI), em texto com 14 ",
         "posições, para comportar CNPJ alfanumérico"),
  
  # osc.tb_certificado (campos novos)
  "osc", "tb_certificado", "bo_certificado_ativo",
  "Indica se o certificado está ativo",
  "osc", "tb_certificado", "dt_status_certificado",
  paste0("Data em que o status do certificado foi checado ",
         "(data de recebimento e atualização da linha)"),
  "osc", "tb_certificado", "dt_dados_certificado",
  "Data em que o órgão emissor atualizou a fonte original do certificado"
)

# Só comenta o que ainda não tem comentário (não sobrescreve descrições
# existentes, inclusive em uma segunda execução)
comentarios_atuais <- tbl(conexao_mosc_producao, dbplyr::sql("
  SELECT n.nspname AS esquema, c.relname AS tabela, a.attname AS tx_campo
    FROM pg_description d
    JOIN pg_class c ON c.oid = d.objoid
    JOIN pg_namespace n ON n.oid = c.relnamespace
    LEFT JOIN pg_attribute a 
           ON a.attrelid = c.oid AND a.attnum = d.objsubid 
          AND d.objsubid > 0
   WHERE d.classoid = 'pg_class'::regclass")) %>% 
  collect()

metadados <- metadados %>% 
  anti_join(comentarios_atuais, by = c("esquema", "tabela", "tx_campo"))

rm(comentarios_atuais)

for (i in seq_len(nrow(metadados))) {
  
  # Objeto comentado: tabela inteira ou um campo
  objeto <- if (is.na(metadados$tx_campo[i])) {
    paste0("TABLE ", metadados$esquema[i], ".", metadados$tabela[i])
  } else {
    paste0("COLUMN ", metadados$esquema[i], ".", metadados$tabela[i], 
           ".", metadados$tx_campo[i])
  }
  
  dbExecute(conexao_mosc_producao, paste0(
    "COMMENT ON ", objeto, " IS ", 
    dbQuoteString(conexao_mosc_producao, metadados$descricao[i]), ";"))
  
  rm(objeto)
}

rm(metadados)

if (exists("i")) rm(i)



#~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
# Finaloza a Rotina ####
#~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~


dbDisconnect(conexao_mosc_producao)
dbDisconnect(conexao_mosc_homologacao)

rm(conexao_mosc_producao, conexao_mosc_homologacao, postCon)

# Fim
