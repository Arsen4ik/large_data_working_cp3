# КТ 3. Пакетный анализ данных кейса в PySpark

Нужна Java 17 (или 11), и `java` должен быть в `PATH`. Если команда его не находит, укажите `JAVA_HOME` на каталог JDK. Файл `data/events_full.csv` в git не хранится: его восстанавливает генератор. При `seed: 42` файл получается тем же.

Из корня репозитория:

```bash
java -version
pip install -r requirements.txt
python tools/generate_events.py tools/events_config.yaml
python batch/spark_batch_job.py
```

Путь к конфигу обязателен. Без аргумента генератор ищет `events_config.yaml` в текущем каталоге и падает с `FileNotFoundError`.

Отчёт: [docs/kt3_spark.md](docs/kt3_spark.md).
