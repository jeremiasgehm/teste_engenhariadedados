# Teste Técnico — Engenharia de Dados (Apache Spark)

Este repositório contém a solução desenvolvida para o **Teste Técnico de Engenharia de Dados**, focada no processamento de dados do sistema de RH de uma empresa utilizando **Apache Spark (PySpark)** e seguindo a **Arquitetura Medallion (Raw -> Bronze -> Silver)**.

---

## Visão Geral da Solução

O objetivo do projeto é construir um pipeline de dados robusto, escalável e testável. O pipeline realiza a ingestão de arquivos CSV brutos contendo dados de funcionários, executa a padronização e conversão de tipos na camada **Bronze**, e aplica regras estritas de qualidade e deduplicação na camada **Silver**, segregando registros válidos de inválidos para auditoria.

### Arquitetura em Camadas (Medallion Architecture)

```
[ RAW (CSV) ] 
      │
      ▼
[ BRONZE (Parquet Particionado) ]  ── Schema & Metadados
      │
      ▼
[ SILVER (Parquet Particionado) ]  ── Sanitização, Deduplicação & Validações
      ├── ► Dados Válidos
      └── ► Dados Inválidos (Auditoria)
```

---

## O Que Foi Feito

### 1. Ingestão e Processamento da Camada Bronze
* **Leitura**: Ingestão dos arquivos brutos em formato CSV contendo a estrutura `Matricula, Nome, Email, DataContratacao, Cargo, QtdeFaltas`.
* **Renomeação e Tipagem**: Aplicação do dicionário de dados obrigatório para padronização dos nomes de colunas e garantia dos tipos de dados:
  * `matricula` (`integer`)
  * `nome` (`string`)
  * `email` (`string`)
  * `data_contratacao` (`date`)
  * `cargo` (`string`)
  * `qtde_faltas` (`integer`)
* **Metadados de Auditoria**:
  * Criação da coluna `data_ingestao` com o timestamp atual da execução do job.
  * Criação da coluna `source` com o valor fixo `"RH"`.
* **Escrita**: Persistência dos dados no formato **Parquet**, particionados pelo campo `data_ingestao`.

---

### 2. Tratamento, Qualidade e Deduplicação na Camada Silver
* **Padronização e Sanitização de Texto**:
  * Normalização de todos os e-mails para minúsculas (*lowercase*).
  * Normalização dos nomes para maiúsculas (*uppercase*) e remoção completa de acentuação (ex: `ã` ➔ `a`, `é` ➔ `e`).

* **Regras de Qualidade e Validação**:
  * `matricula`: Não pode ser nula e deve ser obrigatoriamente maior que zero (`> 0`).
  * `nome`: Não pode ser nulo.
  * `email`: Deve possuir formato de e-mail válido (validação via expressão regular).
  * `data_contratacao`: Não pode ser nula e não pode ser uma data futura (`<= data atual`).
  * `cargo`: Não pode ser nulo.
  * `qtde_faltas`: Não pode ser nula e deve ser maior ou igual a zero (`>= 0`).

* **Lógica de Deduplicação (baseada na coluna `matricula`)**:
  * **Mesma matrícula com e-mails iguais**: O primeiro registro é mantido como **válido** e o registro sobressalente é marcado como **inválido**.
  * **Mesma matrícula com e-mails diferentes**: Todos os registros associados a essa matrícula são marcados como **inválidos** devido ao conflito de identidade.

* **Escrita e Segregação**:
  * **Registros Válidos**: Salvamento em Parquet particionado por `data_ingestao`.
  * **Registros Inválidos**: Salvamento em um diretório Parquet separado (particionado por `data_ingestao`) para permitir auditoria e análise de causa raiz dos dados rejeitados.

---

### 3. Testes Unitários e Validação
* Implementação de **testes unitários** utilizando a massa de dados fornecida.
* Validação automatizada da etapa de ingestão da camada **Bronze** (leitura, transformação inicial, renomeação de colunas e aplicação do schema).
* Exibição clara dos resultados dos testes na tela para conferência e validação no momento da execução.

---

## Estrutura do Repositório

* **Arquivos `.py`**: Scripts com os módulos de processamento PySpark (pipelines das camadas Bronze e Silver) e a suite de testes unitários.
* **Arquivos `.html`**: Relatórios e visões interativas para visualização imediata dos resultados das execuções e validações do pipeline.


README.md
Exibindo README.md.
