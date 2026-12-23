# Objetivo: espelhar o banco de PRODUÇÃO no banco de HOMOLOGAÇÃO, para as
# tabelas listadas em 'tabelas_espelho'. A rotina pode ser executada várias
# vezes, do início ao fim, sem ajustes manuais.
#
# Seções:
#   Setup: bibliotecas, conexões, parâmetros e funções auxiliares.
#   Pré-checagens: só leitura; qualquer problema para a rotina antes de
#     alterar a homologação.
#   Espelhamento: uma única transação na homologação (falhou = nada muda):
#     remove triggers e chaves estrangeiras, sincroniza funções e
#     partições, apaga os dados, ajusta colunas, constraints e índices,
#     recarrega os dados, recria constraints, índices e triggers e acerta
#     as sequências.
#   Checagem final: compara produção e homologação e mostra as diferenças.
#
# Segurança: a produção só recebe SELECT, dentro de uma transação
# READ ONLY (que também dá um retrato consistente dos dados).
# Colunas preservadas: as listadas em 'colunas_preservar' (criadas ou com
# tipo alterado só na homologação) não são removidas nem convertidas.
# FKs de tabelas de fora da lista (ex.: para tb_osc) são removidas na
# carga e recriadas; antes se contam os órfãos (ver 'fks_externas_acao').
# Limitações: funções só dos esquemas em 'esquemas_funcoes'; colunas
# novas entram no fim da tabela (a ordem das colunas pode continuar
# diferente e aparece na checagem final); sequências inexistentes na
# homologação não são criadas (a transação falha e volta); donos e
# permissões (GRANT) dos objetos não são replicados.

# Setup ####
library(DBI)
library(dplyr)
library(dbplyr)
library(stringr)
library(purrr)
library(glue)

# Tipos: 
## focado: apenas as tabelas indicadas
## tabelas tb: apenas tabelas que se iniciam com "tb_"
## universal: todas as tabelas do schema osc
tipo_espelhamento <- "tabelas tb"

source("src/generalFunctions/postCon.R") 

# Concecta aos bancos de dados do MOSC:
conexao_mosc_producao <- postCon(
  "keys/psql12-usr_manutencao_mapa.json", 
  Con_options = "-c search_path=osc")


conexao_mosc_homologacao <- postCon(
  "keys/psql12-homolog_key.json", 
  Con_options = "-c search_path=osc")

# Parâmetros da rotina (lista estrita de tabelas)
esquema <- "osc"

tabelas_espelho <- if(tipo_espelhamento == "focado") {
  c(
    "tb_area_atuacao", 
    "tb_backups_files", 
    "tb_certificado", 
    "tb_contato",
    "tb_controle_atualizacao", 
    "tb_dados_gerais", 
    "tb_localizacao",
    "tb_osc", 
    "tb_projeto", 
    "tb_quadro_societario", 
    "tb_relacoes_trabalho",
    "tb_processos_atualizacao")
  
} else if(tipo_espelhamento %in% c("tabelas tb", "universal")) {
  
  # baixa todas as tabelas de produção
  tables <- dbListTables(conexao_mosc_producao)
  
  if(tipo_espelhamento == "tabelas tb") {
    tables <- tables |> 
      str_subset("^tb_")
  }
    
    tables
  
} else {
  errorCondition("tipo_espelhamento inválido")
}

esquemas_funcoes <- c("osc", "public")

# Opcional: texto que deve aparecer no nome do banco de homologação
# (ex.: "homolog"). NULL = não exige.
texto_esperado_homolog <- NULL
tam_lote <- 50000

# Colunas que existem (ou têm outro tipo) só na homologação e que devem
# ser preservadas no espelhamento: a rotina não as remove nem converte, e
# deixa de compará-las na checagem final. Você as cria/altera na
# homologação manualmente e as lista aqui (tabela sem esquema).
#   - Coluna só da homologação: fica NULL (ou com o DEFAULT) após a carga,
#     a menos que 'expressao' seja informada. 'expressao' é um SQL que
#     usa as colunas da produção (que chegam como texto), ex.:
#     "cd_identificador_osc::numeric(14,0)". Obrigatória se a coluna for
#     NOT NULL e não tiver DEFAULT.
#   - Coluna com tipo diferente: os dados da produção são convertidos
#     para o tipo da homologação na carga ('expressao' = NA).

colunas_preservar <- tribble(
  ~tabela,          ~coluna,                      ~expressao,
  "tb_osc",         "cd_identificador_osc",       NA_character_,
  "tb_osc",         "cd_identificador_osc_int",  "cd_identificador_osc::numeric(14,0)",
  "tb_certificado", "bo_certificado_ativo",       NA_character_,
  "tb_certificado", "dt_status_certificado",      NA_character_,
  "tb_certificado", "dt_dados_certificado",       NA_character_)

# Chaves estrangeiras de tabelas de fora da lista que apontam para as
# tabelas espelhadas (ex.: tb_osc) são removidas durante a carga e
# recriadas depois. Se houver linhas órfãs (valor que não existe na tabela
# da produção), a ação é: "parar" (interrompe antes de alterar qualquer
# coisa) ou "nao_validar" (recria a FK como NOT VALID e segue).
fks_externas_acao <- "parar"

# Funções auxiliares ####

# Executa consulta na produção; só aceita leitura (SELECT/WITH)
le_producao <- function(sql) {
  if (!str_detect(str_trim(sql), regex("^(select|with)\\b",
                                       ignore_case = TRUE))) {
    stop("Comando recusado na produção (somente leitura): ",
         str_sub(sql, 1, 60))
  }
  dbGetQuery(conexao_mosc_producao, sql)
}

# Executa consulta na homologação (leitura)
le_homolog <- function(sql) dbGetQuery(conexao_mosc_homologacao, sql)

# Identificador entre aspas, conforme a homologação
q_h <- function(x) as.character(dbQuoteIdentifier(conexao_mosc_homologacao, x))

# Lista de tabelas entre aspas simples, para uso em IN (...)
lista_sql <- function(x) paste0("'", x, "'", collapse = ", ")

# CTE com as tabelas alvo e suas partições (nivel 0 = tabela da lista)
cte_alvo <- function() {
  glue("WITH RECURSIVE alvo(oid, nivel) AS (
    SELECT c.oid, 0 FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = '{esquema}'
      AND c.relname IN ({lista_sql(tabelas_espelho)})
    UNION ALL
    SELECT i.inhrelid, a.nivel + 1 FROM pg_inherits i
    JOIN alvo a ON i.inhparent = a.oid)")
}

# Confirma que o destino é a homologação; para com erro se não for
confirma_destino <- function() {
  ident <- function(con) {
    dbGetQuery(con, 
    "SELECT current_database() AS banco,
      coalesce(inet_server_addr()::text, 'socket') AS ip,
      coalesce(inet_server_port(), 0) AS porta"
    )
  }
  prod <- ident(conexao_mosc_producao)
  dest <- ident(conexao_mosc_homologacao)
  
  if (identical(conexao_mosc_producao, conexao_mosc_homologacao) ||
      identical(prod, dest)) {
    stop("Destino é o mesmo banco da produção. Rotina interrompida.")
  }
  if (!is.null(texto_esperado_homolog) &&
      !str_detect(dest$banco, regex(texto_esperado_homolog,
                                    ignore_case = TRUE))) {
    stop("Banco de destino '", dest$banco, "' não parece homologação.")
  }
  invisible(TRUE)
}

# Colunas (não geradas e geradas) das tabelas da lista
q_colunas <- function(leitor) {
  leitor(
  glue("SELECT c.relname AS tabela, a.attname AS coluna,
    (row_number() OVER (PARTITION BY c.relname
                        ORDER BY a.attnum))::int AS posicao,
    format_type(a.atttypid, a.atttypmod) AS tipo,
    a.attnotnull AS nao_nulo,
    pg_get_expr(d.adbin, d.adrelid) AS padrao,
    a.attgenerated::text AS gerada
  FROM pg_attribute a
  JOIN pg_class c ON c.oid = a.attrelid
  JOIN pg_namespace n ON n.oid = c.relnamespace
  LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
  WHERE n.nspname = '{esquema}'
    AND c.relname IN ({lista_sql(tabelas_espelho)})
    AND a.attnum > 0 AND NOT a.attisdropped")
  )
}

# Tipo de tabela (comum/particionada) e chave de partição
q_chaves_part <- function(leitor) {
  leitor(glue("SELECT c.relname AS tabela, c.relkind::text AS tipo_rel,
    pg_get_partkeydef(c.oid) AS chave_particao
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE n.nspname = '{esquema}'
    AND c.relname IN ({lista_sql(tabelas_espelho)})"))
}

# Partições (todos os níveis) das tabelas da lista
q_particoes <- function(leitor) {
  leitor(glue("{cte_alvo()}
  SELECT format('%I.%I', pn.nspname, pc.relname) AS tabela_pai,
    format('%I.%I', n.nspname, c.relname) AS particao,
    a.nivel::int AS nivel,
    pg_get_expr(c.relpartbound, c.oid) AS limite,
    pg_get_partkeydef(c.oid) AS chave_subparticao
  FROM alvo a
  JOIN pg_class c ON c.oid = a.oid
  JOIN pg_namespace n ON n.oid = c.relnamespace
  JOIN pg_inherits i ON i.inhrelid = c.oid
  JOIN pg_class pc ON pc.oid = i.inhparent
  JOIN pg_namespace pn ON pn.oid = pc.relnamespace
  WHERE c.relispartition"))
}

# Índices das tabelas e partições (sem os filhos de índice particionado)
q_indices <- function(leitor, com_constraints = FALSE) {
  filtro <- if (com_constraints) "" else
    "AND NOT EXISTS (SELECT 1 FROM pg_constraint k
                     WHERE k.conindid = i.indexrelid)"
  leitor(glue("{cte_alvo()}
  SELECT format('%I.%I', tn.nspname, ct.relname) AS tabela,
    format('%I.%I', n.nspname, ci.relname) AS indice,
    pg_get_indexdef(i.indexrelid) AS definicao
  FROM pg_index i
  JOIN alvo a ON a.oid = i.indrelid
  JOIN pg_class ci ON ci.oid = i.indexrelid
  JOIN pg_namespace n ON n.oid = ci.relnamespace
  JOIN pg_class ct ON ct.oid = i.indrelid
  JOIN pg_namespace tn ON tn.oid = ct.relnamespace
  WHERE NOT EXISTS (SELECT 1 FROM pg_inherits h
                    WHERE h.inhrelid = i.indexrelid)
    {filtro}"))
}

# Triggers do usuário nas tabelas e partições (exclui clones herdados)
q_triggers <- function(leitor) {
  versao <- as.integer(leitor(
    "SELECT current_setting('server_version_num')")[[1]])
  pai <- if (versao >= 130000) "AND t.tgparentid = 0" else ""
  leitor(glue("{cte_alvo()}
  SELECT format('%I.%I', n.nspname, c.relname) AS tabela,
    t.tgname::text AS gatilho,
    pg_get_triggerdef(t.oid) AS definicao
  FROM pg_trigger t
  JOIN alvo a ON a.oid = t.tgrelid
  JOIN pg_class c ON c.oid = t.tgrelid
  JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE NOT t.tgisinternal {pai}"))
}

# Funções e procedures dos esquemas escolhidos (fora de extensões)
q_funcoes <- function(leitor) {
  leitor(glue("SELECT format('%I.%I(%s)', n.nspname, p.proname,
      pg_get_function_identity_arguments(p.oid)) AS identidade,
    p.prokind::text AS tipo,
    pg_get_functiondef(p.oid) AS definicao
  FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
  WHERE n.nspname IN ({lista_sql(esquemas_funcoes)})
    AND p.prokind IN ('f', 'p')
    AND NOT EXISTS (SELECT 1 FROM pg_depend d
                    WHERE d.objid = p.oid AND d.deptype = 'e')"))
}

# Chaves estrangeiras entre tabelas da lista (filha -> pai)
q_fks_internas <- function(leitor) {
  leitor(glue("SELECT DISTINCT cf.relname AS filha, cp.relname AS pai
  FROM pg_constraint k
  JOIN pg_class cf ON cf.oid = k.conrelid
  JOIN pg_class cp ON cp.oid = k.confrelid
  JOIN pg_namespace n ON n.oid = cf.relnamespace
  WHERE k.contype = 'f' AND n.nspname = '{esquema}'
    AND cf.relname IN ({lista_sql(tabelas_espelho)})
    AND cp.relname IN ({lista_sql(tabelas_espelho)})
    AND cf.relname <> cp.relname"))
}

# Chaves estrangeiras de tabelas de FORA da lista para tabelas da lista
q_fks_externas <- function(leitor) {
  leitor(glue("{cte_alvo()}
  SELECT format('%I.%I', nf.nspname, cf.relname) AS tabela_fora,
    k.conname::text AS restricao,
    format('%I.%I', np.nspname, cp.relname) AS tabela_referenciada,
    pg_get_constraintdef(k.oid) AS definicao,
    (SELECT string_agg(quote_ident(x.attname), ',' ORDER BY u.ord)
       FROM unnest(k.conkey) WITH ORDINALITY u(num, ord)
       JOIN pg_attribute x ON x.attrelid = k.conrelid AND x.attnum = u.num
    ) AS colunas_fora,
    (SELECT string_agg(quote_ident(x.attname), ',' ORDER BY u.ord)
       FROM unnest(k.confkey) WITH ORDINALITY u(num, ord)
       JOIN pg_attribute x ON x.attrelid = k.confrelid AND x.attnum = u.num
    ) AS colunas_ref
  FROM pg_constraint k
  JOIN pg_class cf ON cf.oid = k.conrelid
  JOIN pg_namespace nf ON nf.oid = cf.relnamespace
  JOIN pg_class cp ON cp.oid = k.confrelid
  JOIN pg_namespace np ON np.oid = cp.relnamespace
  WHERE k.contype = 'f' AND k.conparentid = 0
    AND k.confrelid IN (SELECT oid FROM alvo)
    AND k.conrelid NOT IN (SELECT oid FROM alvo)"))
}

# Sequências ligadas às colunas das tabelas (valor atual)
q_sequencias <- function(leitor) {
  leitor(glue("{cte_alvo()}
  SELECT format('%I.%I', sn.nspname, s.relname) AS sequencia,
    ps.last_value::text AS ultimo_valor,
    ps.start_value::text AS valor_inicial
  FROM pg_depend d
  JOIN pg_class s ON s.oid = d.objid AND s.relkind = 'S'
  JOIN pg_namespace sn ON sn.oid = s.relnamespace
  JOIN pg_sequences ps ON ps.schemaname = sn.nspname
                      AND ps.sequencename = s.relname
  WHERE d.classid = 'pg_class'::regclass
    AND d.refobjid IN (SELECT oid FROM alvo)
    AND d.deptype IN ('a', 'i')"))
}

# Constraints (PK, UNIQUE, CHECK, EXCLUDE e FK); filhas herdadas ficam fora
q_constraints <- function(leitor) {
  leitor(glue("{cte_alvo()}
  SELECT format('%I.%I', n.nspname, c.relname) AS tabela,
    k.conname::text AS restricao, k.contype::text AS tipo,
    pg_get_constraintdef(k.oid) AS definicao
  FROM pg_constraint k
  JOIN alvo a ON a.oid = k.conrelid
  JOIN pg_class c ON c.oid = k.conrelid
  JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE k.conparentid = 0 AND k.contype IN ('p', 'u', 'c', 'x', 'f')"))
}

# Ajusta as colunas da homologação para ficarem como as da produção
# (remove, adiciona e altera tipo, default e NOT NULL). Deve rodar com as
# tabelas vazias e dentro da transação.
sincroniza_colunas <- function(col_prod, col_hom) {
  exec <- function(sql) dbExecute(conexao_mosc_homologacao, sql)
  difere <- function(a, b) {
    !((is.na(a) & is.na(b)) | (!is.na(a) & !is.na(b) & a == b))
  }
  walk(unique(col_prod$tabela), \(tab) {
    cp <- col_prod |> filter(tabela == tab)
    ch <- col_hom |> filter(tabela == tab)
    alvo <- paste0(esquema, ".", tab)
    comum <- inner_join(cp, ch, by = "coluna", suffix = c("_p", "_h"))
    recria <- comum$coluna[comum$gerada_p != comum$gerada_h]
    # Colunas só da homologação (ou geradas de outro jeito) saem
    walk(c(setdiff(ch$coluna, cp$coluna), recria), \(co) {
      exec(paste0("ALTER TABLE ", alvo, " DROP COLUMN IF EXISTS ", q_h(co)))
    })
    # Colunas só da produção entram (no fim da tabela)
    novas <- cp |>
      filter(!coluna %in% ch$coluna | coluna %in% recria) |>
      arrange(posicao)
    pwalk(novas, \(tabela, coluna, posicao, tipo, nao_nulo, padrao,
                   gerada) {
      extra <- if (gerada == "s") {
        paste0(" GENERATED ALWAYS AS (", padrao, ") STORED")
      } else if (!is.na(padrao)) {
        paste0(" DEFAULT ", padrao)
      } else ""
      exec(paste0("ALTER TABLE ", alvo, " ADD COLUMN ", q_h(coluna), " ",
                  tipo, extra, if (nao_nulo) " NOT NULL" else ""))
    })
    # Colunas nos dois bancos: iguala tipo, default e NOT NULL
    ajusta <- comum |> filter(gerada_p == "", gerada_h == "")
    pwalk(ajusta, \(coluna, posicao_p, tipo_p, nao_nulo_p, padrao_p,
                    gerada_p, tabela_p, posicao_h, tipo_h, nao_nulo_h,
                    padrao_h, gerada_h, tabela_h) {
      base <- paste0("ALTER TABLE ", alvo, " ALTER COLUMN ", q_h(coluna))
      mudou <- tipo_p != tipo_h || difere(padrao_p, padrao_h)
      if (mudou) exec(paste(base, "DROP DEFAULT"))
      if (tipo_p != tipo_h) {
        exec(paste0(base, " TYPE ", tipo_p, " USING ", q_h(coluna), "::",
                    tipo_p))
      }
      if (mudou && !is.na(padrao_p)) {
        exec(paste0(base, " SET DEFAULT ", padrao_p))
      }
      if (nao_nulo_p != nao_nulo_h) {
        exec(paste(base, if (nao_nulo_p) "SET NOT NULL" else
          "DROP NOT NULL"))
      }
    })
    rm(cp, ch, alvo, comum, recria, novas, ajusta)
  })
  invisible(TRUE)
}

# Recria uma FK na homologação. Se os dados violarem a FK (a produção pode
# ter linhas que a descumprem), recria como NOT VALID e avisa, em vez de
# falhar. Usa SAVEPOINT para não abortar a transação.
adiciona_fk <- function(tabela, restricao, definicao) {
  sql <- paste0("ALTER TABLE ", tabela, " ADD CONSTRAINT ", q_h(restricao),
                " ", definicao)
  dbExecute(conexao_mosc_homologacao, "SAVEPOINT sp_fk")
  ok <- tryCatch({
    dbExecute(conexao_mosc_homologacao, sql)
    TRUE
  }, error = function(e) {
    msg <- conditionMessage(e)
    if (!str_detect(msg, "violates foreign key constraint")) stop(e)
    FALSE
  })
  if (ok) {
    dbExecute(conexao_mosc_homologacao, "RELEASE SAVEPOINT sp_fk")
  } else {
    dbExecute(conexao_mosc_homologacao, "ROLLBACK TO SAVEPOINT sp_fk")
    dbExecute(conexao_mosc_homologacao, "RELEASE SAVEPOINT sp_fk")
    if (!str_detect(definicao, "NOT VALID")) {
      sql <- paste0(sql, " NOT VALID")
    }
    dbExecute(conexao_mosc_homologacao, sql)
    warning("FK '", restricao, "' em ", tabela, " recriada como NOT VALID: ",
            "os dados da produção a violam.", call. = FALSE)
  }
  rm(sql, ok)
  invisible(TRUE)
}

# Interrompe: encerra a transação da produção (se aberta) e para com erro
aborta <- function(...) {
  try(dbExecute(conexao_mosc_producao, "ROLLBACK"), silent = TRUE)
  stop(..., call. = FALSE)
}

# Remove as colunas preservadas e renumera a posição das demais
tira_preservadas <- function(col) {
  col |>
    anti_join(colunas_preservar, by = c("tabela", "coluna")) |>
    arrange(tabela, posicao) |>
    group_by(tabela) |>
    mutate(posicao = row_number()) |>
    ungroup() |>
    as.data.frame()
}

# Indica se o texto (definição de índice/constraint) usa coluna preservada
usa_preservada <- function(tabela, texto) {
  map2_lgl(tabela, texto, \(t, x) {
    cols <- colunas_preservar$coluna[
      colunas_preservar$tabela == str_remove(t, "^.*\\.")]
    length(cols) > 0 && !is.na(x) &&
      any(str_detect(x, paste0("\\b", cols, "\\b")))
  })
}

# Conta linhas órfãs das FKs externas: valores nas tabelas da homologação
# que não existirão na tabela referenciada (dados da produção)
conta_orfas <- function(fks) {
  pmap_dfr(fks, \(tabela_fora, restricao, tabela_referenciada, definicao,
                  colunas_fora, colunas_ref) {
    cf <- str_split(colunas_fora, ",")[[1]]
    cr <- str_split(colunas_ref, ",")[[1]]
    ch <- paste0("k", seq_along(cf))
    filho <- le_homolog(paste0(
      "SELECT DISTINCT ", paste0(cf, "::text AS ", ch, collapse = ", "),
      " FROM ", tabela_fora, " WHERE ",
      paste0(cf, " IS NOT NULL", collapse = " AND ")))
    pai <- le_producao(paste0(
      "SELECT ", paste0(cr, "::text AS ", ch, collapse = ", "),
      " FROM ", tabela_referenciada))
    orfas <- anti_join(filho, pai, by = ch)
    res <- tibble(tabela_fora = tabela_fora, restricao = restricao,
                  tabela_referenciada = tabela_referenciada,
                  orfaos = nrow(orfas),
                  exemplos = paste(head(orfas$k1, 5), collapse = ", "))
    rm(cf, cr, ch, filho, pai, orfas)
    res
  })
}

# Número de linhas de cada tabela (usa dbplyr)
conta_linhas <- function(con) {
  map_dfr(tabelas_espelho, \(tab) {
    n <- tbl(con, in_schema(esquema, tab)) |> count() |> pull(n)
    tibble(tabela = tab, linhas = as.numeric(n))
  })
}

# Ordena as tabelas para carga respeitando as chaves estrangeiras
ordena_tabelas <- function(fks) {
  restantes <- tabelas_espelho
  ordem <- character()
  while (length(restantes) > 0) {
    prontas <- restantes[map_lgl(restantes, \(t) {
      all(fks$pai[fks$filha == t] %in% ordem)
    })]
    if (length(prontas) == 0) {
      stop("Ciclo de chaves estrangeiras entre: ",
           paste(restantes, collapse = ", "))
    }
    ordem <- c(ordem, prontas)
    restantes <- setdiff(restantes, prontas)
  }
  ordem
}

# Copia uma tabela da produção para a homologação (via texto, em lotes)
copia_tabela <- function(tab, colunas, col_hom) {
  tipos_h <- col_hom |> select(tabela, coluna, tipo_h = tipo)
  cols <- colunas |>
    filter(tabela == tab, gerada == "") |>
    arrange(posicao) |>
    left_join(tipos_h, by = c("tabela", "coluna"))
  # Colunas preservadas só da homologação, preenchidas por expressão
  extras <- colunas_preservar |>
    filter(tabela == tab, !is.na(expressao), !coluna %in% cols$coluna) |>
    left_join(tipos_h, by = c("tabela", "coluna"))
  q_ori <- as.character(dbQuoteIdentifier(conexao_mosc_producao,
                                          cols$coluna))
  q_des <- q_h(cols$coluna)
  alvo <- paste0(esquema, ".", tab)
  dbExecute(conexao_mosc_homologacao, paste0(
    "CREATE TEMP TABLE _espelho_stage (",
    paste(q_des, "text", collapse = ", "), ") ON COMMIT DROP"))
  res <- dbSendQuery(conexao_mosc_producao, paste0(
    "SELECT ", paste0(q_ori, "::text AS ", q_ori, collapse = ", "),
    " FROM ", alvo))
  on.exit(try(if (dbIsValid(res)) dbClearResult(res), silent = TRUE),
          add = TRUE)
  while (!dbHasCompleted(res)) {
    lote <- dbFetch(res, n = tam_lote)
    if (nrow(lote) > 0) {
      dbAppendTable(conexao_mosc_homologacao, "_espelho_stage", lote)
    }
    rm(lote)
  }
  dbClearResult(res)
  dbExecute(conexao_mosc_homologacao, paste0(
    "INSERT INTO ", alvo, " (",
    paste(c(q_des, if (nrow(extras) > 0) q_h(extras$coluna)),
          collapse = ", "), ") ",
    "OVERRIDING SYSTEM VALUE SELECT ",
    paste(c(paste0(q_des, "::", cols$tipo_h),
            if (nrow(extras) > 0) {
              paste0("(", extras$expressao, ")::", extras$tipo_h)
            }),
          collapse = ", "),
    " FROM _espelho_stage"))
  dbExecute(conexao_mosc_homologacao, "DROP TABLE _espelho_stage")
  rm(cols, extras, tipos_h, q_ori, q_des, alvo, res)
  invisible(TRUE)
}

# Compara dois data frames e devolve só as linhas com diferença
compara <- function(prod, hom, chaves) {
  prod <- mutate(prod, .p = TRUE)
  hom <- mutate(hom, .h = TRUE)
  j <- full_join(prod, hom, by = chaves,
                 suffix = c("_producao", "_homologacao"))
  valores <- setdiff(names(prod), c(chaves, ".p"))
  difs <- map(valores, \(v) {
    a <- j[[paste0(v, "_producao")]]
    b <- j[[paste0(v, "_homologacao")]]
    !((is.na(a) & is.na(b)) | (!is.na(a) & !is.na(b) & a == b))
  })
  diferente <- reduce(difs, `|`)
  j |>
    mutate(situacao = case_when(
      is.na(.p) ~ "só na homologação",
      is.na(.h) ~ "só na produção",
      diferente ~ "valores diferentes",
      TRUE ~ "igual")) |>
    filter(situacao != "igual") |>
    select(-.p, -.h)
}

# Pré-checagens (somente leitura) ####

# Produção: transação somente leitura com retrato consistente
dbExecute(conexao_mosc_producao,
          "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")

confirma_destino()

colunas_prod <- q_colunas(le_producao)
colunas_hom <- q_colunas(le_homolog)

# Todas as tabelas precisam existir nos dois bancos
faltam <- list(producao = setdiff(tabelas_espelho, colunas_prod$tabela),
               homologacao = setdiff(tabelas_espelho, colunas_hom$tabela))

if (length(faltam$producao) + length(faltam$homologacao) > 0) {
  aborta("Tabelas ausentes. Produção: ",
         paste(faltam$producao, collapse = ", "),
         " | Homologação: ", paste(faltam$homologacao, collapse = ", "))
}

# Colunas a preservar: devem existir na homologação; as só da homologação
# e NOT NULL precisam de DEFAULT ou de 'expressao'
ausentes <- anti_join(colunas_preservar, colunas_hom,
                      by = c("tabela", "coluna"))


if (nrow(ausentes) > 0) {
  print(as.data.frame(ausentes))
  aborta("Colunas de 'colunas_preservar' não existem na homologação.")
}


sem_valor <- colunas_preservar |>
  inner_join(select(colunas_hom, tabela, coluna, nao_nulo, padrao),
             by = c("tabela", "coluna")) |>
  anti_join(colunas_prod, by = c("tabela", "coluna")) |>
  filter(nao_nulo, is.na(padrao), is.na(expressao))


if (nrow(sem_valor) > 0) {
  print(as.data.frame(sem_valor))
  aborta("Colunas preservadas NOT NULL sem DEFAULT precisam de ",
         "'expressao' em 'colunas_preservar'.")
}

if (nrow(colunas_preservar) > 0) {
  message("Colunas preservadas na homologação (não serão alteradas):")
  print(as.data.frame(colunas_preservar))
}

# Diferenças de colunas (nome/tipo) serão corrigidas na homologação
dif_colunas <- compara(
  tira_preservadas(colunas_prod) |> filter(gerada == "") |>
    select(tabela, coluna, tipo),
  tira_preservadas(colunas_hom) |> filter(gerada == "") |>
    select(tabela, coluna, tipo),
  c("tabela", "coluna"))


if (nrow(dif_colunas) > 0) {
  message("Colunas diferentes (serão ajustadas na homologação):")
  print(as.data.frame(dif_colunas))
}

# Tipo de tabela e chave de partição devem coincidir
dif_chaves <- compara(q_chaves_part(le_producao), 
                      q_chaves_part(le_homolog),
                      "tabela")

if (nrow(dif_chaves) > 0) {
  print(dif_chaves)
  aborta("Tabela particionada em um banco e não no outro (ou chave ",
         "diferente). Recrie a tabela na homologação manualmente.")
}

# FKs de tabelas de fora da lista para tabelas espelhadas: serão removidas
# na carga e recriadas; antes, conta as linhas órfãs (só leitura)
fks_ext <- q_fks_externas(le_homolog)
orfas_fk <- tibble()

if (nrow(fks_ext) > 0) {
  message("Contando órfãos das ", nrow(fks_ext), " FKs externas...")
  orfas_fk <- conta_orfas(fks_ext)
  print(as.data.frame(orfas_fk))
  if (any(orfas_fk$orfaos > 0) && fks_externas_acao == "parar") {
    aborta("Há linhas órfãs em tabelas fora da lista (veja acima); as ",
           "FKs não poderiam ser recriadas. Nada foi alterado. Corrija os ",
           "dados ou use fks_externas_acao <- \"nao_validar\".")
  }
}

ordem_carga <- ordena_tabelas(q_fks_internas(le_producao))

# Levantamento do estado da produção (fonte)
funcoes_prod <- q_funcoes(le_producao)
particoes_prod <- q_particoes(le_producao)
indices_prod <- q_indices(le_producao)
constr_prod <- q_constraints(le_producao)
triggers_prod <- q_triggers(le_producao)
sequencias_prod <- q_sequencias(le_producao)
linhas_prod <- conta_linhas(conexao_mosc_producao)

# Espelhamento (transação única na homologação) ####
message("Iniciando espelhamento na homologação...")
dbBegin(conexao_mosc_homologacao)

resultado <- tryCatch({
  confirma_destino()
  dbExecute(conexao_mosc_homologacao, "SET LOCAL check_function_bodies = off")
  dbExecute(conexao_mosc_homologacao, "SET LOCAL lock_timeout = '60s'")

  # Triggers da homologação saem agora, para não dispararem na carga
  triggers_hom <- q_triggers(le_homolog)
  
  walk2(triggers_hom$gatilho, triggers_hom$tabela, \(g, t) {
    dbExecute(conexao_mosc_homologacao, paste0(
      "DROP TRIGGER IF EXISTS ", dbQuoteIdentifier(
        conexao_mosc_homologacao, g), " ON ", t))
  })

  # Funções: remove as que só existem na homologação e cria/atualiza
  funcoes_hom <- q_funcoes(le_homolog)
  extras <- funcoes_hom |> filter(!identidade %in% funcoes_prod$identidade)
  
  walk2(extras$tipo, extras$identidade, \(tp, id) {
    dbExecute(conexao_mosc_homologacao, paste0(
      "DROP ", if (tp == "p") "PROCEDURE " else "FUNCTION ", id))
  })
  
  walk(funcoes_prod$definicao, \(def) {
    dbExecute(conexao_mosc_homologacao, def)
  })

  # Partições: remove as diferentes/extras (mais profundas primeiro)...
  particoes_hom <- q_particoes(le_homolog)
  
  dif_part <- compara(
    particoes_prod |> 
      select(particao, tabela_pai, limite, chave_subparticao),
    
    particoes_hom |> 
      select(particao, tabela_pai, limite, chave_subparticao),
    "particao")
  
  a_remover <- particoes_hom |>
    filter(particao %in% dif_part$particao) |>
    arrange(desc(nivel))
  
  walk(a_remover$particao, \(p) {
    dbExecute(conexao_mosc_homologacao,
              paste0("DROP TABLE IF EXISTS ", p))
  })
  
  # ...e cria as que faltam (mais rasas primeiro)
  a_criar <- particoes_prod |>
    filter(particao %in% dif_part$particao) |>
    arrange(nivel)
  
  pwalk(a_criar, \(tabela_pai, particao, nivel, limite,
                   chave_subparticao) {
    dbExecute(conexao_mosc_homologacao, paste0(
      "CREATE TABLE ", particao, " PARTITION OF ", tabela_pai, " ", limite,
      if (!is.na(chave_subparticao)) paste0(" PARTITION BY ",
                                            chave_subparticao) else ""))
  })

  # Chaves estrangeiras saem agora (todas são recriadas após a carga)
  fks_hom <- q_constraints(le_homolog) |>
    filter(tipo == "f", !usa_preservada(tabela, definicao))
  
  pwalk(fks_hom, \(tabela, restricao, tipo, definicao) {
    dbExecute(conexao_mosc_homologacao, paste0(
      "ALTER TABLE ", tabela, " DROP CONSTRAINT IF EXISTS ",
      q_h(restricao)))
  })
  
  # FKs de tabelas de fora da lista (ex.: para tb_osc): saem só durante
  # a carga e são recriadas mais abaixo, com a mesma definição
  pwalk(fks_ext, \(tabela_fora, restricao, ...) {
    dbExecute(conexao_mosc_homologacao, paste0(
      "ALTER TABLE ", tabela_fora, " DROP CONSTRAINT IF EXISTS ",
      q_h(restricao)))
  })

  # Dados: confirma o destino de novo e apaga (sem CASCADE)
  confirma_destino()
  
  dbExecute(conexao_mosc_homologacao, paste0(
    "TRUNCATE TABLE ", paste0(esquema, ".", tabelas_espelho,
                              collapse = ", ")))

  # Colunas: iguala a estrutura (tabelas vazias neste ponto)
  sincroniza_colunas(tira_preservadas(colunas_prod),
                     tira_preservadas(q_colunas(le_homolog)))
  
  colunas_hom_novas <- q_colunas(le_homolog)

  # Constraints (PK, UNIQUE, CHECK, EXCLUDE): remove as diferentes/extras
  constr_hom <- q_constraints(le_homolog) |> filter(tipo != "f")
  
  dif_con <- compara(
    constr_prod |> filter(tipo != "f") |> select(tabela, restricao,
                                                 definicao),
    constr_hom |> select(tabela, restricao, definicao),
    c("tabela", "restricao")) |>
    filter(situacao != "só na produção",
           !(situacao == "só na homologação" &
               usa_preservada(tabela, definicao_homologacao)))
  
  pwalk(dif_con |> select(tabela, restricao), \(tabela, restricao) {
    dbExecute(conexao_mosc_homologacao, paste0(
      "ALTER TABLE ", tabela, " DROP CONSTRAINT IF EXISTS ",
      q_h(restricao)))
  })

  # Índices: remove os diferentes/extras (recriados após a carga)
  indices_hom <- q_indices(le_homolog)
  
  dif_ind <- compara(indices_prod, indices_hom, c("tabela", "indice")) |>
    filter(situacao != "só na produção",
           !(situacao == "só na homologação" &
               usa_preservada(tabela, definicao_homologacao)))
  
  walk(unique(dif_ind$indice), \(i) {
    dbExecute(conexao_mosc_homologacao,
              paste0("DROP INDEX IF EXISTS ", i))
  })

  # Carga dos dados, na ordem das chaves estrangeiras
  walk(ordem_carga, \(tab) {
    message("  Copiando ", tab, "...")
    copia_tabela(tab, colunas_prod, colunas_hom_novas)
  })

  # Confere o número de linhas antes de confirmar
  message("Iniciando verificação da cópida dos dados...")
  
  linhas_novas <- conta_linhas(conexao_mosc_homologacao)
  dif_linhas <- compara(linhas_prod, linhas_novas, "tabela")
  
  if (nrow(dif_linhas) > 0) {
    print(dif_linhas)
    stop("Contagem de linhas diferente após a carga.")
  }

  # Constraints da produção (depois da carga): PK/UNIQUE/CHECK, depois FK
  
  message("Adicionando constraints em homologação")
  
  constr_hom <- q_constraints(le_homolog)
  falta_con <- constr_prod |>
    filter(!paste(tabela, restricao) %in% paste(constr_hom$tabela,
                                                constr_hom$restricao)) |>
    arrange(tipo == "f")
  
  pwalk(falta_con, \(tabela, restricao, tipo, definicao) {
    if (tipo == "f") {
      adiciona_fk(tabela, restricao, definicao)
    } else {
      dbExecute(conexao_mosc_homologacao, paste0(
        "ALTER TABLE ", tabela, " ADD CONSTRAINT ", q_h(restricao), " ",
        definicao))
    }
  })

  # FKs externas de volta (depois das PKs); com órfãos e ação
  # "nao_validar", entram como NOT VALID
  
  message("Adicionando FKs externas em homologação")
  
  pwalk(fks_ext, \(tabela_fora, restricao, tabela_referenciada, definicao,
                   colunas_fora, colunas_ref) {
    tem_orfa <- isTRUE(any(orfas_fk$orfaos[
      orfas_fk$tabela_fora == tabela_fora &
        orfas_fk$restricao == restricao] > 0))
    sufixo <- if (tem_orfa && fks_externas_acao == "nao_validar" &&
                  !str_detect(definicao, "NOT VALID")) " NOT VALID" else ""
    adiciona_fk(tabela_fora, restricao, paste0(definicao, sufixo))
  })

  # Índices e triggers vindos da produção (depois da carga)
  
  message("Adicionando indices em homologação")
  
  indices_hom <- q_indices(le_homolog)
  
  faltantes <- indices_prod |>
    filter(!paste(tabela, indice) %in% paste(indices_hom$tabela,
                                             indices_hom$indice))
  
  walk(faltantes$definicao, \(def) dbExecute(conexao_mosc_homologacao, def))
  walk(triggers_prod$definicao, \(def) {
    dbExecute(conexao_mosc_homologacao, def)
  })

  # Sequências: iguala ao valor da produção (setval não é transacional)
  pwalk(sequencias_prod, \(sequencia, ultimo_valor, valor_inicial) {
    seq_q <- dbQuoteLiteral(conexao_mosc_homologacao, sequencia)
    if (is.na(ultimo_valor)) {
      dbGetQuery(conexao_mosc_homologacao, glue(
        "SELECT setval({seq_q}, {valor_inicial}, false)"))
    } else {
      dbGetQuery(conexao_mosc_homologacao, glue(
        "SELECT setval({seq_q}, {ultimo_valor}, true)"))
    }
  })

  dbCommit(conexao_mosc_homologacao)
  "ok"
}, error = function(e) {
  # Falha: desfaz tudo na homologação e libera a produção
  try(dbRollback(conexao_mosc_homologacao), silent = TRUE)
  try(dbExecute(conexao_mosc_producao, "ROLLBACK"), silent = TRUE)
  stop("Espelhamento falhou; a homologação foi mantida como estava. ",
       "Motivo: ", conditionMessage(e), call. = FALSE)
})
message("Espelhamento concluído. Atualizando estatísticas...")

walk(tabelas_espelho, \(tab) {
  dbExecute(conexao_mosc_homologacao, paste0("ANALYZE ", esquema, ".", tab))
})

# Checagem final: produção x homologação ####
comparacoes <- list(
  "Linhas por tabela" = compara(linhas_prod,
                                conta_linhas(conexao_mosc_homologacao),
                                "tabela"),
  
  "Estrutura das colunas (exceto as preservadas)" = compara(
    tira_preservadas(q_colunas(le_producao)) |> select(-gerada),
    tira_preservadas(q_colunas(le_homolog)) |> select(-gerada),
    c("tabela", "coluna")),
  
  "Tipo de tabela / chave de partição" = compara(
    q_chaves_part(le_producao), q_chaves_part(le_homolog), "tabela"),
  
  "Partições" = compara(
    q_particoes(le_producao), q_particoes(le_homolog), "particao"),
  "Índices (inclui os de constraints)" = compara(
    q_indices(le_producao, TRUE), q_indices(le_homolog, TRUE),
    
    c("tabela", "indice")) |>
    filter(!(situacao == "só na homologação" &
               usa_preservada(tabela, definicao_homologacao))),
  
  "Constraints (PK, UNIQUE, CHECK, FK)" = compara(
    q_constraints(le_producao), q_constraints(le_homolog),
    
    c("tabela", "restricao")) |>
    filter(!(situacao == "só na homologação" &
               usa_preservada(tabela, definicao_homologacao))),
  
  "Funções" = compara(
    q_funcoes(le_producao), q_funcoes(le_homolog), "identidade"),
  
  "Triggers" = compara(
    q_triggers(le_producao), q_triggers(le_homolog),
    c("tabela", "gatilho")))

# Encerra a transação somente leitura da produção
dbExecute(conexao_mosc_producao, "ROLLBACK")

iwalk(comparacoes, \(dif, nome) {
  if (nrow(dif) == 0) {
    message("[OK] ", nome, ": sem diferenças.")
  } else {
    message("[DIFERENÇA] ", nome, ": ", nrow(dif), " item(ns):")
    print(as.data.frame(dif))
  }
})

total_dif <- sum(map_int(comparacoes, nrow))

if (total_dif > 0) {
  warning("Checagem final encontrou ", total_dif,
          " diferença(s) entre produção e homologação (veja acima).",
          call. = FALSE)
} else {
  message("Homologação idêntica à produção para os itens verificados.")
}

# Limpeza ####
dbDisconnect(conexao_mosc_producao)
dbDisconnect(conexao_mosc_homologacao)
rm(esquema, tabelas_espelho, esquemas_funcoes, texto_esperado_homolog,
   tam_lote, q_h, q_constraints, sincroniza_colunas, constr_prod,
   colunas_preservar, fks_externas_acao, aborta, adiciona_fk,
   tira_preservadas,
   usa_preservada, conta_orfas, orfas_fk, ausentes, sem_valor,
   le_producao, le_homolog, lista_sql, cte_alvo, confirma_destino,
   q_colunas, q_chaves_part, q_particoes, q_indices, q_triggers,
   q_funcoes, q_fks_internas, q_fks_externas, q_sequencias, conta_linhas,
   ordena_tabelas, copia_tabela, compara, colunas_prod, colunas_hom,
   faltam, dif_colunas, dif_chaves, fks_ext, ordem_carga, funcoes_prod,
   particoes_prod, indices_prod, triggers_prod, sequencias_prod,
   linhas_prod, resultado, comparacoes, total_dif)
