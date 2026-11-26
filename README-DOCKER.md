# Локальный Hadoop + Spark + Airflow + PostgreSQL

Требуется Docker Desktop с Linux containers и Docker Compose v2. Откройте PowerShell в корне проекта.

## Запуск

1. Запустите Docker Desktop и дождитесь состояния Engine running.
2. `docker compose build`
3. `docker compose up airflow-init` (создаёт БД Airflow и администратора)
4. `docker compose up -d`
5. Откройте http://localhost:8080, вход admin / admin. Активируйте DAG `research_pipeline` кнопкой запуска.

Сервисы находятся в общей сети `data-net`; внутри контейнеров используйте имена `postgres:5432`, `spark-master:7077`, `namenode:9000`. UI: Airflow :8080, Spark master :8081, HDFS NameNode :9870. PostgreSQL доступен с хоста на localhost:5432. Пароль учебный, только для локального стенда.

## Ваш код

DAG вызывает `/opt/airflow/project/src/pipeline.py` через SparkSubmit. Создайте этот файл либо замените путь в `airflow/dags/research_pipeline.py` на ваш скрипт. В Python используйте `SparkSession.builder.getOrCreate()`. Для записи в БД используйте JDBC URL `jdbc:postgresql://postgres:5432/postgres`, пользователь `postgres`, пароль `de-school`; добавьте PostgreSQL JDBC jar в Spark (`spark.jars.packages=org.postgresql:postgresql:42.7.3`). Для входных данных папка `data` смонтирована в Airflow, но вычисления выполняются Spark-кластером: передавайте данные через HDFS (NameNode UI :9870) либо перенесите приложение и данные в общий том Spark. Исходные parquet в `data/SchemaBank` можно предварительно загрузить в HDFS.

Текущие `corporate_*.py` содержат незащищённый код верхнего уровня, локальные пути и локальный адрес БД; перед прямым вызовом их нужно вынести в функции и параметризовать. Пример DAG нацелен на отдельный `pipeline.py`, чтобы не запускать эти модули при импорте.

## Управление

- `docker compose ps` — состояние; `docker compose logs -f airflow-scheduler` — логи.
- Остановка: `docker compose down` (данные в volumes сохраняются).
- Полный сброс БД/HDFS: `docker compose down -v` (удалит данные).
- Пересборка после изменения Dockerfile: `docker compose build --no-cache`.

Команды рассчитаны на PowerShell. При нехватке памяти уменьшите память Spark worker в Compose и выделите Docker Desktop не менее 6 ГБ.
