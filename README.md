
# 🏎️ F1 Data Pipeline

Автоматизированный ELT-пайплайн для сбора, хранения, обработки и анализа данных Формулы-1 из OpenF1 API.

Проект включает историческую и инкрементальную загрузку данных в PostgreSQL, оркестрацию процессов через Apache Airflow, SQL-преобразования с помощью dbt, контроль качества данных и визуализацию в Metabase.

Собраны данные за четыре сезона (2023–2026): 92 гонки, 490 гоночных сессий и более 712 тыс. исходных записей. Разработаны 6 аналитических витрин и 77 автоматизированных тестов.

## 🏗️ Архитектура

```mermaid
flowchart TD
    API["OpenF1 API"]

    subgraph AIRFLOW["Apache Airflow"]
        EXTRACT["Python Extractor"]
        LOAD["Python Loader"]
        DBT["dbt build"]
        EXTRACT --> LOAD
        LOAD -.-> DBT
    end

    subgraph PG["PostgreSQL"]
        RAW["RAW — 6 tables"]
        STG["Staging — 6 views"]
        INT["Intermediate — 1 view"]
        MARTS["Data Marts — 6 tables"]
        DQ["Data Quality — 2 tables"]

        RAW --> STG
        RAW --> DQ
        STG --> INT
        STG --> MARTS
        INT --> MARTS
    end

    API --> EXTRACT
    LOAD --> RAW
    DBT -.-> STG
    DBT -.-> DQ
    DBT -.-> TESTS["dbt Tests"]
    MARTS --> BI["Metabase"]
```

## 🛠️ Технологический стек

- **Python** — получение, валидация и загрузка данных.
- **PostgreSQL** — хранение исходных и аналитических данных.
- **Apache Airflow** — оркестрация ELT-процессов.
- **SQL, dbt** — преобразование данных, построение витрин и тестирование.
- **requests, psycopg2** — взаимодействие с API и PostgreSQL.
- **unittest, unittest.mock** — модульное тестирование.
- **Metabase** — визуализация данных.
- **Docker, Docker Compose** — контейнеризация.
- **Git, GitHub** — контроль версий.

## ⚙️ ELT-пайплайн

### Extract

Получение данных из OpenF1 API реализовано в модуле `extractor.py`.

- Обработка сетевых ошибок, таймаутов и HTTP-ошибок.
- Retry-механизм: до трёх попыток выполнения запроса.
- Обработка ограничений API (HTTP 429).
- Валидация JSON-ответов.
- Ограничение частоты запросов и логирование.

### Load

Загрузка данных в PostgreSQL реализована в модуле `loader.py`.

- UPSERT для таблиц `sessions` и `drivers`.
- DELETE + INSERT для обновления данных отдельных сессий.
- Пакетная вставка через `execute_values`.
- Валидация и дедупликация записей.
- Транзакционная загрузка с откатом при ошибках.
- Защита существующих данных от перезаписи пустыми и неполными ответами API.

Повторная загрузка данных не приводит к накоплению дубликатов.

### Режимы загрузки

**Incremental** — загрузка новых завершённых сессий и обновление данных за последние 14 дней без полной перезагрузки исторических сезонов.

**Backfill** — первоначальная загрузка или повторная обработка данных выбранных сезонов.

Пример конфигурации исторической загрузки:

```json
{
  "mode": "backfill",
  "years": [2023, 2024, 2025, 2026]
}
```

### Apache Airflow

DAG `f1_data_pipeline` состоит из семи последовательных задач:

```mermaid
flowchart TD
    A["load_sessions"] --> B["load_drivers"]
    B --> C["load_laps"]
    C --> D["load_pit_stops"]
    D --> E["load_weather"]
    E --> F["load_positions"]
    F --> G["run_dbt"]
```

- Executor: LocalExecutor.
- Расписание: `0 6 * * *` (ежедневно в 06:00 UTC).
- Retries: 2, интервал — 5 минут.
- Catchup: False.
- Max active runs: 1.
- XCom для передачи идентификаторов сессий между задачами.

После загрузки данных автоматически выполняется `dbt build`.

## 🗄️ Хранение и преобразование данных

### PostgreSQL — RAW Layer

Исходные данные хранятся в шести таблицах схемы `public`.

| Таблица | Содержание |
|---|---|
| `sessions` | Метаданные гоночных сессий |
| `drivers` | Пилоты и команды |
| `laps` | Данные о прохождении кругов |
| `pit_stops` | Посещения пит-лейна |
| `weather` | Погодные измерения |
| `positions` | История изменения позиций пилотов |

```mermaid
erDiagram
    SESSIONS ||--o{ DRIVERS : contains
    SESSIONS ||--o{ LAPS : contains
    SESSIONS ||--o{ PIT_STOPS : contains
    SESSIONS ||--o{ WEATHER : contains
    SESSIONS ||--o{ POSITIONS : contains
```

Для обеспечения целостности и эффективности хранения реализованы PRIMARY KEY, FOREIGN KEY, UNIQUE, NOT NULL, составные ключи и индексы.

Эффективность использования индексов проверялась через `EXPLAIN ANALYZE`.

### dbt — Transform Layer

SQL-преобразования выполняются в PostgreSQL. Аналитические модели размещаются в схеме `analytics`.

| Слой | Количество моделей | Назначение |
|---|---:|---|
| Staging | 6 | Очистка и стандартизация данных |
| Intermediate | 1 | Переиспользуемая логика определения позиций пилотов |
| Data Marts | 6 | Расчёт аналитических показателей |
| Data Quality | 2 | Выявление аномалий |

Staging и Intermediate материализуются как представления (View), Data Marts и Data Quality — как таблицы (Table).

При построении моделей используются CTE, JOIN, оконные функции, условные агрегации и CASE WHEN. Зависимости управляются через `source()` и `ref()`.

### Аналитические витрины

| Витрина | Назначение |
|---|---|
| `mart_race_summary` | Сводная статистика гонок |
| `mart_driver_performance` | Результаты пилотов |
| `mart_team_comparison` | Сравнение команд |
| `mart_fastest_laps` | Анализ быстрейших кругов |
| `mart_pit_stop_impact` | Анализ посещений пит-лейна и позиций |
| `mart_weather_analysis` | Анализ погодных условий |

Результаты гонок рассчитываются на основе последних зафиксированных позиций пилотов из OpenF1 API.

## ✅ Data Quality и тестирование

Контроль качества данных реализован на уровнях Python, PostgreSQL и dbt.

### dbt Tests

Реализовано 60 автоматизированных тестов:

- Проверки уникальности и обязательных полей.
- Проверки связей между моделями.
- Проверки допустимых значений.
- Собственные SQL-тесты уникальности кругов и пилотов, наличия одного победителя в гонке.

### Мониторинг качества данных (DQ)

Разработаны две модели выявления аномалий:

- `dq_lap_anomalies` — некорректные и пропущенные значения в данных о кругах.
- `dq_weather_anomalies` — некорректные и пропущенные погодные показатели.

Результаты сохраняются в отдельных таблицах без удаления данных из RAW-слоя.

### Python Tests

Реализовано 17 модульных тестов на `unittest` и `unittest.mock` для проверки Extractor и Loader: обработка ошибок API, retry, валидация, дедупликация и защита от неполных ответов.

Результаты тестирования:

```text
Python: 17 tests — OK
dbt: PASS=75 WARN=0 ERROR=0 SKIP=0 TOTAL=75
```

Успешно выполнены 15 dbt-моделей и 77 автоматизированных тестов.

## 📊 Визуализация — Metabase

Дашборд для анализа результатов гонок, статистики пилотов и команд, быстрейших кругов, посещений пит-лейна и погодных условий.

![F1 Analytics Dashboard](images/dashboard.png)

## 🚀 Локальный запуск

### 1. Клонирование репозитория

```powershell
git clone https://github.com/ddaria9876543/f1-data-pipeline.git
cd f1-data-pipeline
```

### 2. Настройка окружения

```powershell
Copy-Item .env_template .env
```

Заполнить параметры в `.env`:

```env
POSTGRES_PUBLICIST_USER=postgres
POSTGRES_PUBLICIST_PASSWORD=your_password
POSTGRES_PUBLICIST_DB=f1_raw
AIRFLOW_SECRET_KEY=your_generated_secret_key
```

Генерация секретного ключа Airflow:

```powershell
py -3.10 -c "import secrets; print(secrets.token_hex(32))"
```

### 3. Запуск контейнеров

```powershell
docker compose up -d --build
docker compose ps -a
```

### 4. Запуск пайплайна

Airflow: http://localhost:8082

```powershell
docker compose exec airflow-scheduler airflow dags unpause f1_data_pipeline
docker compose exec airflow-scheduler airflow dags trigger f1_data_pipeline
```

По умолчанию используется инкрементальная загрузка. Для исторической загрузки необходимо передать конфигурацию `backfill` при ручном запуске DAG.

### 5. Запуск dbt

```powershell
docker compose exec airflow-scheduler dbt build --project-dir /usr/app/dbt --profiles-dir /usr/app/profiles
```

При обычной работе dbt автоматически запускается через Airflow.

### 6. Python-тесты

Для запуска тестов используется Python 3.10.

```powershell
py -3.10 -m pip install requests==2.31.0 psycopg2-binary==2.9.9
$env:PYTHONPATH = "$PWD\airflow\dags"
py -3.10 -m unittest discover -s tests -v
```

### 7. Metabase

Metabase: http://localhost:3001

Параметры подключения:

| Параметр | Значение |
|---|---|
| Host | postgres-publisher |
| Port | 5432 |
| Database | f1_raw |
| Username / Password | Из файла .env |
| Schema | analytics |

После синхронизации схемы доступны аналитические витрины для построения дашбордов.

### 8. Остановка контейнеров

```powershell
docker compose stop
```

Данные PostgreSQL сохраняются в Docker Volume.

## 📁 Структура проекта

```text
f1-data-pipeline/
├── airflow/
│   └── dags/
│       ├── extractor.py
│       ├── loader.py
│       └── f1_pipeline_dag.py
├── postgres/
│   └── init/
│       └── 01_init_schema.sql
├── dbt/
│   └── f1/
│       ├── models/
│       │   ├── staging/
│       │   ├── intermediate/
│       │   ├── marts/
│       │   └── data_quality/
│       ├── tests/
│       └── dbt_project.yml
├── tests/
├── images/
├── .dbt_template/
├── .env_template
├── .gitignore
├── Dockerfile
├── docker-compose.yaml
├── requirements.txt
├── LICENSE
└── README.md
```
