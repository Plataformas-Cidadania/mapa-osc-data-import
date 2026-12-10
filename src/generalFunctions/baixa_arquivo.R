# Função para baixar arquivos de sites públicos de forma resistente a falhas
# (headers de navegador, cookies, redirecionamentos, instabilidade de rede e
# problemas de certificado SSL)

# By Murilo Junqueira (m.junqueira@yahoo.com.br)

# Created at 2026-11-05

# Setup ####

library(httr2)
library(glue)

# Debug:
# url <- paste0("https://s3.sa-east-1.amazonaws.com/ckan.saude.gov.br/CNES/",
#               "cnes_estabelecimentos_json.zip")
# destino <- "backup_files/teste/input_files/cnes.zip"
# referer <- "https://dadosabertos.saude.gov.br/"
# max_tentativas <- 5
# timeout <- 7200
# permite_ssl_inseguro <- TRUE
# valida_zip <- TRUE

# Função ####
baixa_arquivo <- function(url, destino, 
                          referer = NULL,
                          max_tentativas = 5,
                          timeout = 7200,
                          permite_ssl_inseguro = TRUE,
                          valida_zip = grepl("\\.zip$", destino, 
                                             ignore.case = TRUE)) {
  
  # Função interna: uma requisição, com ou sem verificação de certificado
  requisita <- function(path, verifica_ssl) {
    
    request(url) |> 
      req_user_agent(paste(
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        "(KHTML, like Gecko) Chrome/124.0 Safari/537.36")) |> 
      req_headers(
        Accept = "*/*",
        `Accept-Language` = "pt-BR,pt;q=0.9,en;q=0.5",
        Referer = referer) |> 
      # Mantém cookies entre redirecionamentos
      req_cookie_preserve(tempfile(fileext = ".cookies")) |> 
      req_options(
        followlocation = TRUE, 
        maxredirs = 10L,
        connecttimeout = 60L,
        # Aborta apenas se a velocidade ficar < 1 KB/s por 5 minutos
        low_speed_limit = 1000L, 
        low_speed_time = 300L,
        ssl_verifypeer = as.integer(verifica_ssl),
        ssl_verifyhost = if(verifica_ssl) 2L else 0L) |> 
      req_timeout(timeout) |> 
      req_retry(
        max_tries = max_tentativas,
        is_transient = \(resp) resp_status(resp) %in% 
          c(429, 500, 502, 503, 504),
        backoff = \(i) 10 * 2^(i - 1)) |> 
      req_perform(path = path)
  }
  
  # Baixa para arquivo temporário, para não deixar arquivo parcial no destino
  path_tmp <- tempfile(fileext = ".part")
  on.exit(unlink(path_tmp), add = TRUE)
  
  dir.create(dirname(destino), showWarnings = FALSE, recursive = TRUE)
  
  # Download:
  message(glue("Baixando {url} ..."))
  
  resposta <- tryCatch(
    requisita(path_tmp, verifica_ssl = TRUE),
    error = function(e) {
      
      if(!permite_ssl_inseguro) stop(e)
      
      message("Falha com verificação SSL: ", conditionMessage(e))
      message("Nova tentativa sem verificação de certificado...")
      warning("Download feito sem verificação de certificado SSL.")
      requisita(path_tmp, verifica_ssl = FALSE)
    })
  
  # Validação e gravação:
  
  # Arquivos ZIP começam com os bytes "PK"
  if(valida_zip) {
    assinatura <- readBin(path_tmp, what = "raw", n = 2)
    
    if(!identical(assinatura, charToRaw("PK"))) {
      stop("O arquivo baixado não é um ZIP válido (possível página de erro ",
           "ou bloqueio) - url: ", url)
    }
  }
  
  if(!file.copy(path_tmp, destino, overwrite = TRUE)) {
    stop("Não foi possível gravar o arquivo em ", destino)
  }
  
  message(glue("Arquivo salvo em {destino} ",
               "({round(file.size(destino) / 1024^2, 1)} MB)"))
  
  return(invisible(destino))
}

# Fim ####
