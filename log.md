# Log de versões - mapa-osc-data-import

Convenções:

- Mais recente primeiro.

- Cada entrada é uma atualização no banco de produção, no formato `AAAA_NN` (NN = número da atualização no ano, que zera a cada ano). Datas e comentários vêm de `osc.tb_controle_atualizacao` (produção).

- Mudanças de código entre duas atualizações entram na próxima atualização do banco. Entre parênteses ficam os hashes dos commits.

- A homologação roda cerca de duas semanas antes da produção (datas não guardadas).

- Atualizações sem registro do que mudou ficam sem detalhes.

- Categorias: Adicionado, Alterado, Corrigido, Removido.

## 2026_06 - 2026-12-29

Dados: dezembro/2026 (referência RFB 2026-12-13).\
Execução na produção: 2026-12-29 12:42 a 13:21.

### Adicionado

- `tb_certificado` ganhou três campos (confirmado na produção após esta atualização; antes constavam só na homologação):
  - `bo_certificado_ativo`: se o certificado está ativo.
  - `dt_status_certificado`: última vez em que se checou se o certificado está ativo.
  - `dt_dados_certificado`: data mais recente com dados sobre o certificado da linha.
- Cadastros e certificados ficam juntos na `tb_certificado` (a `tb_cadastros` prevista não foi criada).
- Processamento de cadastros e certificados: CNEAS e CNES (ce0be37), CEBAS-Saúde (2a58133), OSCIP e SALIC (691eb67), em `04a_cadastros_certificados.R`, com `baixa_arquivo.R`, `extrai_info_pagina.R`, `baixa_salic.R`, `trata_certificado.R` e `formata_tempo.R`.
- Informações de cadastros e certificados no CSV de exportação do Mapa.
- Etapa 11 grava em histórico os sócios que saíram do quadro societário (cb67ab2).
- `src/espelho_producao.R`: espelha a produção na homologação (050585b).
- `src/uso_unico/20261228_atualizacao_tabelas_mosc.R`: ajuste das tabelas antes desta atualização (5711074, 3300dd3).

### Alterado

- Rotina de certificados reescrita; etapa 10b passa a atribuir `id_osc` aos certificados (959b16d).
- Etapa 10c: quadro societário com ids reaproveitados e presidente único (59092f5).
- Etapas 04a e 10d reaproveitam arquivos já baixados (CNES, SALIC, Transfere.gov) (8cc1a8c, 4c3acd6).
- `AtualizaDados` reescrito em lote e etapas 06 a 13 ajustadas (60c943d, d04cd0a, d2fe64e, c799064, a31cec7).
- Coordenador e conexões aos bancos (75406c3, d039aa2); após a execução na produção, `Banco_Atualização` volta para Homologação (51a8cc2).
- Ajustes de geolocalização, download da RFB e conexões (984521e).
- Criação do `AGENTS.md` e `osc_restritas.RDS` (b8213d3, 2026-10-28).
- `ToDoAtualizacao.txt` e `log.txt` removidos do repositório (cd80671); substituídos por `checklist_atualizacao.md` (a607107), `to_do_script.md` (6eb8aeb) e este arquivo (373a6bc).

## 2026_05 - 2026-08-06

Dados: julho/2026 (referência RFB 2026-07-12).

## 2026_04 - 2026-05-22

Dados: maio/2026 (referência RFB 2026-05-10).

### Alterado

- Funções `cria_novos_ids.R` e `uniformiza_nome.R`; ajustes nas etapas 01, 02, 03, 05, 10, 10c, 10d, 12 e `BDConnection.R` (adb6060, 2026-05-11).
- Correções e melhorias de maio/2026; `remove_duplicate_rows.R` (af81a69, 2026-05-19).

## 2026_03 - 2026-03-11

Atualização suplementar para corrigir erro no CSV exportado na base (situação cadastral inconsistente).

### Alterado

- Etapas 03, 06, 10c, 10d, 11, 12 e `BDConnection.R`; `31_refresh_views_mat.sql` movido para `tab_auxiliares/` (6265c0b, 2026-03-05); `uso_unico/destrava_processos.R`.

## 2026_02 - 2026-03-04

Atualização ad hoc para corrigir o erro que apagou o nome fantasia das OSCs na 2026_01. Somente `tb_dados_gerais` foi atualizada.

## 2026_01 - 2026-02-24

Dados: RFB de janeiro/2026 (referência 2026-01-11).

### Adicionado

- O CSV de exportação passou a incluir OSCs não mais ativas no banco (baixadas) (conferido nos arquivos de backup).
- Incorporação de lat/lon (CSV) e Transfere.gov, com a etapa `10d_insere_transfere_gov.R` (52c6ece, 2026-02-05).
- `fix_duplicate_names.R` e `uso_unico/20260211_altera_dc_certificado.R` (aa0b884, 2026-02-13).

### Alterado

- Etapas 05, 06, 10c, 10d, 11, 12, 13 e `CamposAtualizacao` (aa0b884).

## 2025_05 - 2025-11-12

Dados: RFB de outubro/2025 (referência 2025-10-12).

### Adicionado

- Etapa `10c_insere_quadro_societario.R` (4db2edd, 2025-11-05).
- Pequenas melhorias e `CamposAtualizacao.xlsm` (7db2686, f7ad655).

## 2025_04 - 2025-07-30

Dados: RFB de julho/2025 (referência 2025-06-15).

### Adicionado

- Etapa `10b_atualiza_certificados.R` e `definicoes$att_teste` (117900c, 2025-07-15).
- ETL do Transfere.gov em `src/trasnferegov/` (junho e julho/2025).
- `modelos_Input.xlsm` e melhorias no CSV de exportação (c0385b2).

### Alterado

- Etapas 07, 08, 09, 10, 11 e 13; limpeza de backups antigos de `2023_01` (36499d3).

## 2025_03 - 2025-05-28

Correção do bug da 2025_02 na lista de OSCs de habitação (faltava a determinação da subárea de atuação).

### Corrigido

- Mudanças menores e correção de bugs (a9d180d, 6399835, 836e490).

## 2025_02 - 2025-05-28

Atualização para corrigir: geolocalização da 2025_01; criação de whitelist para OSCs que pediram para ser adicionadas; `cd_situacao_cadastral` em `tb_osc`.

### Adicionado

- Etapa `13_finaliza_att.R`, `uso_unico/altera_bd.R`, `checa_att.R`, `WhiteList.csv`, `municipios2.csv` (a9d180d).
- Primeiro lançamento do log; procedimento de atualização estabilizado (90ff0fd).

## 2025_01 - 2025-05-12

Dados: referência RFB 2025-01-11.

### Adicionado

- Etapa 11 (`11_atualiza_mosc.R`), geolocalização, etapas numeradas e incorporação da RAIS (commits de 2024-03 a 2024-11; 725891e, 2024-11-05). `OSC-v2023.R` passa a `atualiza_dados_OSC.R` (2829579).

### Alterado

- `CamposAtualizacao` e ajustes nas etapas 01 a 11 (b111545, 2025-02-13).

## 2024_01 - 2024-11-21

Primeira atualização registrada em `tb_controle_atualizacao`. Sem detalhes: as mudanças de código do período entram na 2025_01.

------------------------------------------------------------------------

## Modelo para nova entrada

## AAAA_NN - AAAA-MM-DD

Dados: (mês/ano da RFB). Ambiente: homologação / produção. \### Adicionado \### Alterado \### Corrigido \### Removido \### Observações (tabelas/campos afetados, pendências, dados de origem)
