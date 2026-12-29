# Checklist de cada atualização do Mapa das OSC

Legenda: [ ] pendente \| [x] feito \| [\~] em andamento \| [!] bloqueado

Atualização em curso: 2027_1 (ajustar)\
Ambiente alvo: homologação -\> produção

## 1. Disponibilidade de dados

- [ ] Verificar se os novos dados da RFB estão disponíveis
- [ ] Se estiverem, verificar se a credencial tem acesso a eles
- [ ] Verificar se os novos dados da RAIS estão disponíveis

## 2. Download de cadastros e certificados

| Fonte | Link | Baixado | Data |
|------------------|------------------|------------------|------------------|
| CEBAS - Educação | <https://dados.gov.br/dados/organizacoes/visualizar/ministerio-da-educacao> | [ ] |  |
| CEBAS - Saúde | (incluir link) | [ ] |  |
| CEBAS - Assist. Social | <https://dados.gov.br/dados/conjuntos-dados/certificacao-de-entidades-beneficentes-de-assistencia-social---cebas> | [ ] |  |
| CNEAS | (incluir link) | [ ] |  |
| CNES | <https://dadosabertos.saude.gov.br/dataset/cnes-cadastro-nacional-de-estabelecimentos-de-saude> | [ ] |  |
| SALIC (cultura) | (incluir link) | [ ] |  |
| CADSOL | (incluir link) | [ ] |  |
| OSCIP | (incluir link) | [ ] |  |

Obs.: links e nomes de arquivos devem ficar em `tab_auxiliares/CamposAtualizacao.csv`, não aqui.

## 3. Preparação

- [ ] Pedir espelho do banco de produção no de homologação
- [ ] Alterar `definicoes$schema_receita`
- [ ] Alterar `definicoes$tx_att_comentarios`
- [ ] Verificar e alterar `tab_auxiliares/CamposAtualizacao.csv`
- [ ] Conferir `att_teste` e `salva_backup` em `atualiza_dados_OSC.R`
- [ ] Conferir que o JSON de credenciais do `portal_osc` aponta para homologação

## 4. Execução

- [ ] Atualização em homologação (<https://mapaosc-homolog.ipea.gov.br/mapa>)
- [ ] Validar resultados (contagens, OSCs ativas, exportação CSV)
- [ ] Atualização em produção
- [ ] Fazer commit das atualizações finais da versão no git.
- [ ] Registrar a versão em `log.md`
