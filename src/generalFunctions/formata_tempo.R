# Função para transformar um tempo em segundos (ex.: tictoc::toc()) em um
# texto amigável em português, com dias, horas, minutos e segundos
# (ex.: "16 minutos e 41,16 segundos")

# By Murilo Junqueira (m.junqueira@yahoo.com.br)

# Created at 2026-12-17

# Setup ####

library(purrr)

# Debug:
# segundos <- 1001.16
# digitos <- 2
# separador_decimal <- ","

# Função ####
formata_tempo <- function(segundos, digitos = 2, separador_decimal = ".") {
  
  # Arredonda antes de dividir, para evitar resultados como "60 segundos"
  segundos <- round(segundos, digitos)
  
  # Separa o tempo em unidades
  dias <- segundos %/% 86400
  horas <- (segundos %% 86400) %/% 3600
  minutos <- (segundos %% 3600) %/% 60
  segs <- round(segundos %% 60, digitos)
  
  # Valores e rótulos (singular, plural) de cada unidade
  valores <- c(dias, horas, minutos, segs)
  singular <- c("dia", "hora", "minuto", "segundo")
  plural <- c("dias", "horas", "minutos", "segundos")
  
  # Mantém só as unidades diferentes de zero (se tudo for zero, mostra segundos)
  mantem <- valores > 0
  if (!any(mantem)) mantem[4] <- TRUE
  
  # Monta o texto de cada unidade, respeitando singular e plural
  partes <- pmap_chr(
    list(valores[mantem], singular[mantem], plural[mantem]),
    function(valor, un, pl) {
      valor_txt <- format(valor, decimal.mark = separador_decimal)
      paste(valor_txt, if (valor == 1) un else pl)
    })
  
  # Junta com vírgulas e " e " antes do último item
  if (length(partes) == 1) {
    resultado <- partes
  } else {
    resultado <- paste(paste(partes[-length(partes)], collapse = ", "),
                       "e", partes[length(partes)])
  }
  
  return(resultado)
  rm(segundos, digitos, separador_decimal, dias, horas, minutos, segs,
     valores, singular, plural, mantem, partes, resultado)
}

# Fim ####
