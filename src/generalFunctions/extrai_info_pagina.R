# Função para extrair informações de uma página web, seja por webscraping
# (xpath) ou pelos metadados JSON embutidos na página (ex.: __NEXT_DATA__)

# By Murilo Junqueira (m.junqueira@yahoo.com.br)

# Created at 2026-11-07

# Setup ####

library(httr2)
library(rvest)
library(jsonlite)
library(purrr)
library(assertthat)

# Debug:
# url_pagina <- paste0("https://dadosabertos.saude.gov.br/dataset/",
#                      "cnes-cadastro-nacional-de-estabelecimentos-de-saude")
# usar_json <- TRUE
# campo_json <- c("props", "pageProps", "metadata_modified")
# xpath <- "//th[normalize-space()='Última Atualização']/following-sibling::td"
# id_script_json <- "__NEXT_DATA__"

# Função ####

# usar_json = FALSE: webscraping. Retorna um vetor de texto com todos os nós 
#   encontrados pelo 'xpath'.
# usar_json = TRUE: lê o JSON do <script id = id_script_json> da página e 
#   retorna o elemento indicado por 'campo_json', um vetor com o caminho até 
#   o campo (ex.: c("props", "pageProps", "metadata_modified")). 
#   O tipo do retorno é o do próprio JSON.
# Retorna NA (com warning) se a informação não for encontrada.
extrai_info_pagina <- function(url_pagina, 
                               xpath = NULL,
                               campo_json = NULL,
                               usar_json = !is.null(campo_json),
                               id_script_json = "__NEXT_DATA__",
                               max_tentativas = 3) {
  
  if(usar_json) {
    assert_that(!is.null(campo_json), 
                msg = "Com usar_json = TRUE, informe 'campo_json'.")
  } else {
    assert_that(!is.null(xpath), 
                msg = "Com usar_json = FALSE, informe 'xpath'.")
  }
  
  # Baixa a página:
  pagina <- request(url_pagina) |> 
    req_user_agent(paste(
      "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
      "(KHTML, like Gecko) Chrome/124.0 Safari/537.36")) |> 
    req_headers(`Accept-Language` = "pt-BR,pt;q=0.9,en;q=0.5") |> 
    req_retry(max_tries = max_tentativas) |> 
    req_perform() |> 
    resp_body_string() |> 
    read_html()
  
  # Metadados JSON:
  if(usar_json) {
    
    json <- pagina |> 
      html_element(css = glue::glue("script#{id_script_json}")) |> 
      html_text()
    
    if(is.na(json)) {
      warning("Script JSON '", id_script_json, "' não encontrado na página.")
      return(NA)
    }
    
    resultado <- pluck(fromJSON(json), !!!campo_json)
    
  # Webscraping:
  } else {
    
    resultado <- pagina |> 
      html_elements(xpath = xpath) |> 
      html_text2()
    
    if(length(resultado) == 0) resultado <- NULL
  }
  
  if(is.null(resultado)) {
    warning("Informação não encontrada na página: ", url_pagina)
    return(NA)
  }
  
  return(resultado)
}

# Fim ####
