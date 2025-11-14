# Análise do Dataset Netflix – Parte 2

## 🎬 Contexto do Projeto

Este documento refere-se exclusivamente à **Parte 2** do projeto de análise do dataset da Netflix utilizando Hadoop MapReduce. Enquanto a Parte 1 concentrou-se na extração técnica de dados, esta etapa tem como foco a **interpretação dos resultados** e a criação de **um filme** e **uma série fictícios**, baseados nos padrões identificados nas saídas dos jobs executados.

---

## 🧠 Interpretação dos Dados

A análise realizada na Parte 1 indicou tendências claras no catálogo:

* Frequência elevada de palavras como **life, young, family, world e power**.
* Predominância dos gêneros **Drama** e **Crime/Investigação**.
* Classificação **TV-MA** predominante nos **Estados Unidos**.
* Classificação **PG-13 / TV-14** predominante na **Índia**.
* Ênfase em temas como família, amadurecimento, identidade e conflitos sociais.

Esses padrões serviram como base para a criação dos conteúdos da Parte 2.

---

## 📺 Série Proposta

### **3.1 Série Original – Drama Político / Investigação**

**Título:** *Cicatrizes do Silêncio*
**País:** Estados Unidos
**Gênero:** Drama Político / Investigativo
**Classificação:** TV-MA

**Premissa resumida:**
Uma agente infiltrada assume a identidade de uma jornalista e forma uma família de fachada para se aproximar de uma rede de corrupção que envolve autoridades governamentais e grandes corporações. Com o avanço da investigação, ela desenvolve laços reais com aqueles que deveriam ser apenas parte de sua cobertura, tornando sua vida dupla emocionalmente desafiadora e cada vez mais perigosa.

**Justificativa baseada nos dados:**
A proposta reflete tendências observadas no dataset, que mostram alta presença de **dramas intensos**, **temas de poder**, **relações familiares** e **conflitos éticos**, especialmente em conteúdos classificados como **TV-MA** nos EUA. A combinação entre drama humano e investigação política está em total coerência com os padrões textuais e regionais identificados.

---

## 🎞️ Filme Proposto

### **3.2 Filme Original – Drama Histórico Internacional**

**Título:** *Antes do Horizonte*
**País:** Índia
**Gênero:** Drama Histórico
**Classificação:** PG-13 / TV-14

**Premissa resumida:**
Uma jovem historiadora retorna à Índia e encontra diários escondidos que revelam o romance proibido e as perseguições que seus antepassados enfrentaram durante um período de repressão política e religiosa. Ao reconstruir essa história silenciada, ela se reconecta ao legado familiar e precisa decidir entre permanecer no país para honrar essa memória ou retomar sua vida no exterior.

**Justificativa baseada nos dados:**
O dataset mostrou forte presença de **dramas emocionais e obras de amadurecimento** em países como a Índia, classificados majoritariamente como **PG-13 / TV-14**. A narrativa valoriza temas de **memória, família e identidade**, perfeitamente alinhados aos padrões semânticos detectados pelo job de análise textual.

---

## 📊 Base Analítica

Os conteúdos criados foram fundamentados nas seguintes métricas extraídas via Hadoop:

* Média de palavras por descrição: **≈ 15,08**
* Palavras mais frequentes: **life, young, family, world, new**
* Gêneros dominantes: **Drama, Crime, Documentário**
* Países e classificações: prevalência de **TV-MA (EUA)** e **TV-14 / PG-13 (Índia)**

---

## 🧩 Ferramentas e Ambiente

* **Java (MapReduce)**
* **Execução local com Apache Hadoop**
* **Dataset:** `netflix_titles.csv`
* **Compilação manual** 

---

## 🧾 Entregáveis

* Série original baseada em padrões dos dados
* Filme original fundamentado em temas extraídos do dataset
* Justificativa analítica conectando resultados técnicos a decisões criativas

Analista de Projetos Jr – Projeto Acadêmico Hadoop (Parte II)
📅 Novembro 2025
