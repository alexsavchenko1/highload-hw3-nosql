# HW3. Большие данные и NoSQL

Курс «Принципы построения высоконагруженных систем», ИТМО, осень 2026.

Работа состоит из трёх независимых частей: Hadoop и MapReduce, ClickHouse и Redis. Для генерации событий Hadoop, агрегации и нагрузочного эксперимента Redis используется Java, для ClickHouse - SQL. Сервисы запускаются через Docker Compose.

## Запуск проекта

Необходимы Docker с Docker Compose и JDK 21. Команды выполняются из корня репозитория. Maven не требуется. На ARM64 образ Hadoop запускается в режиме эмуляции amd64; Java-код для Hadoop компилируется с совместимостью с Java 8.

### Сборка и запуск

Сначала запускаем HDFS, чтобы получить библиотеки Hadoop для компиляции:

```bash
docker compose up -d namenode datanode-1 datanode-2 datanode-3
mkdir -p hadoop/target/lib hadoop/target/classes

docker compose cp namenode:/opt/hadoop/share/hadoop/common/hadoop-common-3.4.1.jar hadoop/target/lib/
docker compose cp namenode:/opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-client-core-3.4.1.jar hadoop/target/lib/

javac --release 8 -cp "hadoop/target/lib/*" -d hadoop/target/classes hadoop/src/main/java/*.java
jar cf hadoop/target/hadoop-events-1.0.jar -C hadoop/target/classes .

mkdir -p redis/target/classes
javac -d redis/target/classes redis/src/main/java/RateLimiter.java

docker compose up -d
docker compose ps -a
```

Сервис `hadoop-init` автоматически генерирует CSV и загружает его в HDFS. При наличии файла повторная загрузка не выполняется. Дождаться завершения инициализации можно по журналам:

```bash
docker compose logs hadoop-init
docker compose logs clickhouse
```

`hadoop-init` должен завершиться с кодом 0. ClickHouse при первом запуске выполняет SQL-файлы создания таблицы, пользователя и наполнения данными. Данные сервисов хранятся в именованных томах Docker.

Веб-интерфейс HDFS: http://localhost:9870. Порты ClickHouse: 8123 и 9000. Порт Redis: 6379. Все опубликованные порты привязаны к localhost. Пароли в проекте предназначены только для локального учебного стенда.

## 1. Hadoop и MapReduce

### Конфигурация и исходные данные

Используется Hadoop 3.4.1: один NameNode и три DataNode с отдельными именованными томами.

- `dfs.replication = 3`: каждый блок имеет три копии, поэтому потеря доступности одного узла не приводит к потере доступности файла.
- `dfs.blocksize = 16777216` (16 МиБ): небольшой размер блока позволяет наблюдать распределение и репликацию нескольких блоков на учебном объёме данных.

`EventGenerator.java` формирует CSV без заголовка с полями `event_id`, `user_id`, `type`, `produced_at`, `amount`. Каждая десятитысячная строка намеренно повреждена для проверки счётчика ошибок. Скрипт `hadoop/scripts/init.sh` запускает генератор и загружает файл в `/events/events.csv`.

| Показатель | Результат |
|---|---:|
| Размер файла, байт | 251 762 454 |
| Всего строк | 5 000 000 |
| Корректных событий | 4 999 500 |
| Повреждённых строк | 500 |
| Блоков HDFS | 16 |
| Реплик на блок | 3 |
| Всего копий блоков | 48 |
| Потерянных блоков | 0 |

Проверка расположения блоков:

```bash
docker compose exec namenode hdfs fsck /events/events.csv -files -blocks -locations
```

Пятнадцать блоков имеют размер 16 МиБ, последний — 104 214 байт. Каждый блок хранится на всех трёх DataNode.

![Распределение блоков и реплик HDFS](screenshots/hadoop-01-blocks.jpg)

### MapReduce и эксперимент с Combiner

`EventAggregation.java` проверяет корректность строк и агрегирует события по типу. Mapper формирует промежуточную пару из количества и суммы, Reducer складывает значения. Повреждённые строки пропускаются и учитываются в пользовательском счётчике `BROKEN_LINES`. Для точного суммирования используется `BigDecimal`. При включении Combiner применяется та же логика суммирования, что и в Reducer.

Запуск без Combiner:

```bash
docker compose run --rm --no-deps -e HADOOP_HEAPSIZE_MAX=768m --entrypoint hadoop hadoop-init jar /app/hadoop-events-1.0.jar EventAggregation /events/events.csv /results/no-combiner false
```

Запуск с Combiner:

```bash
docker compose run --rm --no-deps -e HADOOP_HEAPSIZE_MAX=768m --entrypoint hadoop hadoop-init jar /app/hadoop-events-1.0.jar EventAggregation /events/events.csv /results/with-combiner true
```

При повторном запуске нужно использовать новый выходной каталог либо предварительно удалить соответствующий старый каталог результатов в HDFS: Hadoop не перезаписывает существующий выходной каталог.

Сравнение результатов:

```bash
docker compose exec -T namenode hdfs dfs -cat /results/no-combiner/part-r-00000 > /tmp/result-without.txt
docker compose exec -T namenode hdfs dfs -cat /results/with-combiner/part-r-00000 > /tmp/result-with.txt
diff /tmp/result-without.txt /tmp/result-with.txt
```

| Счётчик | Без Combiner | С Combiner |
|---|---:|---:|
| Map input records | 5 000 000 | 5 000 000 |
| Map output records | 4 999 500 | 4 999 500 |
| Combine input records | 0 | 4 999 500 |
| Combine output records | 0 | 75 |
| Reduce input records | 4 999 500 | 75 |
| Reduce output records | 5 | 5 |
| BROKEN_LINES | 500 | 500 |

При использовании Combiner количество записей на входе Reducer сократилось в 66 660 раз. В данном запуске 15 задач Map сформировали после предварительной агрегации по пять записей — по одной для каждого типа события. Количество исходных записей и результат агрегации не изменились, что подтверждено сравнением через `diff`. Это сокращение числа промежуточных записей, а не измеренный коэффициент ускорения или уменьшения сетевого трафика.

![Сравнение счётчиков с Combiner и без него](screenshots/hadoop-02-combiner.jpg)

### Эксперимент с отказом DataNode

#### Гипотеза

При коэффициенте репликации 3 и размере блока 16 МиБ:

- После остановки одного DataNode останутся две доступные реплики каждого блока.
- Все 16 блоков файла будут недостаточно реплицированы.
- Чтение файла и выполнение MapReduce останутся доступными.
- После возвращения DataNode репликация восстановится до трёх копий благодаря сохранению блоков в постоянном томе.

#### Проведение эксперимента

Остановка одного узла и проверка его состояния:

```bash
docker compose stop datanode-3
docker compose ps -a
docker compose exec namenode hdfs dfsadmin -report | grep -E 'Live datanodes|Dead datanodes'
```

После обнаружения отказа NameNode (при стандартных настройках это занимает несколько минут):

```bash
docker compose exec namenode hdfs fsck /events/events.csv -files -blocks -locations
docker compose exec -T namenode hdfs dfs -cat /events/events.csv | wc -l

docker compose run --rm --no-deps -e HADOOP_HEAPSIZE_MAX=768m --entrypoint hadoop hadoop-init jar /app/hadoop-events-1.0.jar EventAggregation /events/events.csv /results/after-failure true

docker compose exec -T namenode hdfs dfs -cat /results/after-failure/part-r-00000 > /tmp/result-after-failure.txt
diff /tmp/result-with.txt /tmp/result-after-failure.txt
```

Возвращение узла и повторная проверка после его регистрации:

```bash
docker compose start datanode-3
docker compose exec namenode hdfs fsck /events/events.csv -files -blocks -locations
```

#### Результаты

| Показатель | До отказа | После отказа | После восстановления |
|---|---:|---:|---:|
| Доступных DataNode | 3 | 2 | 3 |
| Блоков файла | 16 | 16 | 16 |
| Средняя репликация | 3.0 | 2.0 | 3.0 |
| Недостаточно реплицированных блоков | 0 | 16 | 0 |
| Недостающих реплик | 0 | 16 | 0 |
| Потерянных блоков | 0 | 0 | 0 |
| Статус HDFS | HEALTHY | HEALTHY | HEALTHY |

Гипотеза подтвердилась: при отключении DataNode файл остался доступен для MapReduce, а итог агрегации не изменился. После возвращения узла целевая репликация восстановилась. Статус `HEALTHY` не означает, что целевой коэффициент репликации обязательно достигнут: при двух копиях каждого блока данные всё ещё доступны.

![Отказ DataNode, выполнение MapReduce и восстановление репликации](screenshots/hadoop-03-failure.jpg)

В работе используется локальный режим выполнения MapReduce без YARN. Хранение данных распределено между DataNode, но вычисления выполняются в одном контейнере. Все узлы учебного стенда находятся на одном компьютере.

## 2. ClickHouse

### Конфигурация

Используется фиксированная версия ClickHouse 25.8.33.6, именованный том `clickhouse-data` и автоматическая инициализация из каталога `/docker-entrypoint-initdb.d`:

- `01_schema.sql` — таблица `events` на движке MergeTree.
- `02_users.sql` — пользователь, профиль ограничений и квота.
- `03_seed.sql` — генерация 10 000 000 событий.

В таблице пять столбцов: `event_time DateTime`, `event_type LowCardinality(String)`, `user_id UInt64`, `country LowCardinality(String)` и `amount Decimal(12,2)`.

`PARTITION BY toYYYYMM(event_time)` разделяет данные по месяцам и позволяет исключать ненужные партиции при запросах за конкретный период. `ORDER BY (event_type, event_time)` упорядочивает данные по типу и времени события, что соответствует группировке по типам и часам и фильтрации покупок по типу события. Для расчёта квантилей по странам такой ключ не даёт прямого преимущества.

Пользователь `analyst_ro` имеет право `SELECT` на таблицу `events`. Его пароль задан в виде SHA-256-хеша. Проверенные ограничения: `readonly = 1`, `max_memory_usage = 2147483648` (2 ГиБ), `max_execution_time = 30`, квота — 100 запросов за час. У пользователя `default` задан непустой пароль.

### Генерация данных

Данные формируются через `INSERT ... SELECT ... FROM numbers(10000000)`. Время распределяется на октябрь, ноябрь и декабрь 2026 года, идентификаторы пользователей — от 1 до 100 000. Типы событий выбираются через `rand()` с весами 40/30/15/10/5%. Сумма формируется из минимума двух случайных значений, поэтому небольшие суммы встречаются чаще крупных. Для `view` и `click` сумма равна нулю.

| Месяц | Количество событий |
|---|---:|
| Октябрь | 3 371 876 |
| Ноябрь | 3 260 031 |
| Декабрь | 3 368 093 |
| **Всего** | **10 000 000** |

| Тип события | Количество | Доля |
|---|---:|---:|
| view | 3 997 726 | 39,98% |
| click | 3 002 461 | 30,02% |
| add_to_cart | 1 498 652 | 14,99% |
| purchase | 1 000 083 | 10,00% |
| refund | 501 078 | 5,01% |

Проверка данных и ограничений:

```bash
docker compose exec clickhouse clickhouse-client --password default123 --query 'SELECT count(), min(user_id), max(user_id) FROM events'
docker compose exec clickhouse clickhouse-client --password default123 --query 'SELECT toYYYYMM(event_time) AS month, count() FROM events GROUP BY month ORDER BY month'
docker compose exec clickhouse clickhouse-client --password default123 --query 'SELECT event_type, count(), min(amount), max(amount), avg(amount) FROM events GROUP BY event_type ORDER BY count() DESC'
docker compose exec clickhouse clickhouse-client --user analyst_ro --password analyst123 --query "SELECT name, value FROM system.settings WHERE name IN ('readonly', 'max_memory_usage', 'max_execution_time')"
docker compose exec clickhouse clickhouse-client --password default123 --query 'SHOW CREATE QUOTA analyst_quota'
```

### Аналитические запросы

Все три запроса выполнены от имени `analyst_ro`.

**1. Количество событий по типам и часам.** Запрос вернул 11 040 групп (92 дня × 24 часа × 5 типов). Для демонстрации на скриншоте показано начало полного результата.

```bash
docker compose exec -T clickhouse clickhouse-client --user analyst_ro --password analyst123 --format TSVWithNames < clickhouse/queries/01_events_by_hour.sql > /tmp/events_by_hour.txt
head -n 20 /tmp/events_by_hour.txt
wc -l /tmp/events_by_hour.txt
```

![События по типам и часам](screenshots/clickhouse-01-events.jpg)

**2. Топ-10 пользователей по сумме покупок.** Результат отсортирован по убыванию суммы покупок.

```bash
docker compose exec -T clickhouse clickhouse-client --user analyst_ro --password analyst123 --format PrettyCompact < clickhouse/queries/02_top_users.sql
```

![Топ-10 пользователей](screenshots/clickhouse-02-top-users.jpg)

**3. Квантили 0.5, 0.9 и 0.99 суммы по странам.** Медиана равна нулю, поскольку около 70% событий — `view` и `click` с нулевой суммой.

```bash
docker compose exec -T clickhouse clickhouse-client --user analyst_ro --password analyst123 --format PrettyCompact < clickhouse/queries/03_quantiles.sql
```

![Квантили по странам](screenshots/clickhouse-03-quantiles.jpg)

Числа при повторной генерации могут отличаться, поскольку данные и приближённые квантили зависят от случайных значений.

## 3. Redis

### Конфигурация и сценарий

Используется Redis 7.4.2 со следующими параметрами:

- `appendonly yes` — журнал изменений AOF для сохранения данных.
- `maxmemory 64mb` — ограничение памяти для применения политики вытеснения.
- `maxmemory-policy noeviction` — запрет автоматического вытеснения ключей при достижении лимита памяти.

Для ограничителя частоты запросов преждевременное вытеснение счётчика нежелательно: пользователь сможет получить новый лимит раньше истечения текущего окна. Политика `noeviction` предотвращает такое вытеснение, но при нехватке памяти команды записи могут завершаться ошибкой. Счётчики удаляются по TTL.

Проверка настроек:

```bash
docker compose exec redis redis-cli PING
docker compose exec redis redis-cli CONFIG GET appendonly maxmemory maxmemory-policy
```

`RateLimiter.java` имитирует 100 пользователей, каждый из которых отправляет 50 запросов. При каждом запросе команда `INCR` увеличивает счётчик пользователя, а при создании счётчика команда `EXPIRE` устанавливает TTL в 60 секунд. Запрос считается разрешённым, пока значение счётчика не превышает установленный лимит. Для независимости запусков используется уникальный префикс ключей.

### Нагрузочные эксперименты

```bash
java -cp redis/target/classes RateLimiter 20
java -cp redis/target/classes RateLimiter 5
java -cp redis/target/classes RateLimiter 50
```

| Показатель | Эксперимент 1 | Эксперимент 2 | Эксперимент 3 |
|---|---:|---:|---:|
| Пользователей | 100 | 100 | 100 |
| Запросов | 5 000 | 5 000 | 5 000 |
| Лимит на пользователя | 20 | 5 | 50 |
| Разрешено | 2 000 | 500 | 5 000 |
| Отклонено | 3 000 | 4 500 | 0 |
| Время выполнения, мс | 938 | 950 | 942 |
| TTL, с | 60 | 60 | 60 |

**Эксперимент 1: лимит 20 запросов.** Из 5 000 запросов разрешено 2 000, отклонено 3 000. На момент проверки в Redis находилось 100 ключей, принудительно вытесненных ключей не было.

![Redis — лимит 20](screenshots/redis-01-limit20.png)

**Эксперимент 2: лимит 5 запросов.** При снижении лимита количество разрешённых запросов сократилось до 500.

![Redis — лимит 5](screenshots/redis-02-limit5.png)

**Эксперимент 3: лимит 50 запросов и проверка TTL.** Все запросы были разрешены. После истечения срока жизни ключей Redis сообщил `DBSIZE = 0`, `expired_keys = 300`, `evicted_keys = 0`.

```bash
docker compose exec redis redis-cli DBSIZE
docker compose exec redis redis-cli INFO stats | grep -E 'expired_keys|evicted_keys'
```

Проверку удаления ключей выполняют после истечения 60 секунд с последнего запуска. Счётчики `INFO stats` накопительные, поэтому при повторных экспериментах значения могут отличаться.

![Redis — лимит 50 и удаление ключей по TTL](screenshots/redis-03-limit50-ttl.png)

Во всех экспериментах фактическое количество разрешённых и отклонённых запросов совпало с ожидаемым. Реализация обрабатывает запросы последовательно через одно TCP-соединение и не измеряет предельную пропускную способность Redis. `INCR` и `EXPIRE` выполняются отдельными командами; при сбое между ними ключ может остаться без TTL. Для промышленного применения потребовалось бы атомарное выполнение этих операций.

## Остановка стенда

```bash
docker compose down
```

Именованные тома сохраняются. Для обычной остановки не нужно использовать `down -v`, поскольку эта команда удалит данные проекта.
