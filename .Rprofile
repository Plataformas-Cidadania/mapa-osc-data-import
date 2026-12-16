# source("renv/activate.R")
# Projeto: trabalho geral Murilo IPEA

# By Murilo Junqueira (m.junqueira@yahoo.com.br)

# Created at 2023-08-18


# Set Working Directory
# setwd(rstudioapi::getActiveProject())


# Main packages
library(conflicted)
library(tidyverse)
library(data.table)
library(stringr)
library(assertthat)
library(lubridate)
library(glue)

conflicted::conflict_prefer("filter", "dplyr")

# Options
options(stringsAsFactors = FALSE)
options(encoding = "utf-8")
options(dplyr.summarise.inform = FALSE)
options(na.rm = TRUE)


# Resolve o alias de unidade (U: -> D:\Users\...) no diretório de trabalho
if (interactive() && .Platform$OS.type == "windows") {
  dir_real <- normalizePath(getwd(), winslash = "/", mustWork = FALSE)
  if (dir.exists(dir_real) && !identical(dir_real, getwd())) {
    setwd(dir_real)
  }
  rm(dir_real)
}


cat("Projeto: Importar e formatar dados IPEA")


