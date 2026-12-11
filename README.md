# GoDelivery · Кеширование в распределённых системах

**90 минут** на исследование одного вопроса. Покупатель дважды открывает карточку товара. Сколько раз Stock Service читает PostgreSQL, какую цену видит покупатель после изменения и что произойдёт, если Redis перестанет отвечать?

Первые 30 минут преподаватель показывает работающую карточку. В следующие 60 минут студенты реализуют Cache-Aside для списка. Понадобятся основы Go, HTTP, SQL, DI, тестовых двойников, Kafka и Saga. К концу занятия студент сможет измерить выигрыш в обращениях к БД, выбрать допустимое окно устаревания и объяснить поведение при отказе кеша.

| Диаграмма | Назначение |
|---|---|
| [Общая архитектура](docs/diagrams/caching/caching-overview.html) | Владельцы данных и кешированных представлений |
| [Local vs Distributed Cache](docs/diagrams/caching/local-vs-distributed.html) | Одна цена на двух репликах |
| [Cache-Aside](docs/diagrams/caching/cache-aside.html) | Первый промах и повторное попадание |
| [Стратегии кеширования](docs/diagrams/caching/caching-strategies.html) | Кто читает, пишет и подтверждает операцию |
| [TTL и инвалидация](docs/diagrams/caching/cache-invalidation.html) | Три способа увидеть новую цену и гонка чтения с записью |
| [Cache Stampede](docs/diagrams/caching/cache-stampede.html) | Конкурентные промахи по одному ключу |
| [Cache Avalanche и Penetration](docs/diagrams/caching/cache-avalanche.html) | Массовое истечение TTL и отрицательные записи |
| [Redis Failure](docs/diagrams/caching/cache-failure.html) | Ограниченное ожидание, fallback и восстановление |

Откройте любой скачанный HTML через **Файл → Открыть** в браузере. Просмотр и переходы по шагам работают офлайн. Для редактирования сохранены [исходники Archify 3.2.0](docs/sources/caching) и [квитанции проверки](docs/verification/caching). [Полный перечень изменённых файлов](docs/verification/caching/files.txt).

## Архитектура проекта

| Компонент | Что делает на занятии |
|---|---|
| React и Gateway | React показывает остаток товара № 1 и позволяет оформить заказ. Gateway обслуживает HTTP, проксирует список в Stock и хранит отдельную карточку витрины. Новые учебные запросы выполняются через Swagger или curl. |
| Stock Service | Владеет таблицей `products`, отображаемой ценой и остатком. В учебной карточке только `id`, `name` и `price_cents`. Участники используют выделенную термокружку № 9001. |
| PostgreSQL | Источник истины. У Stock, Order и Payment отдельные базы и роли. В одной транзакции Stock изменяет цену и сохраняет исходящее событие в Outbox. |
| Redis / local | Два режима одного декоратора Stock. Redis общий для реплик. В памяти процесса находится до 256 записей с TTL. У витрины Gateway собственные ключи в Redis. |
| Kafka | Relay отправляет `ProductUpdated` из Outbox. Consumer Gateway удаляет представление. Команды и ответы Saga продолжают идти по своим топикам. |
| Order и Payment | Order хранит состояние Saga и вычисляет сумму заказа по правилам учебного проекта. Payment ведёт реестр списаний и возвратов. Резервирование в Stock блокирует строку PostgreSQL через `FOR UPDATE`. |

Чтение проходит через **Handler → CatalogService → интерфейс Catalog → декоратор → Redis или CatalogDB**. Ручная DI в `runSaga` выбирает реализации, поэтому use case зависит от интерфейса. Упражнение оборачивает работающий декоратор карточек. Это позволяет добавить кеш списка и сохранить существующее поведение записи. [Общая архитектура](docs/diagrams/caching/caching-overview.html) · [Composition Root](stock-service/main.go) · [интерфейс](stock-service/internal/domain/catalog.go).

Синхронный транспорт этой версии GoDelivery — HTTP. Маршрут `GET /api/v1/stock/:id` по-прежнему возвращает складскую модель. Параметр `?view=catalog` выбирает кешируемую проекцию в Stock. Заказ и оплата не используют эту проекцию. В исходной Saga цены для двух покупаемых товаров фиксированы, товар 9001 предназначен только для показа. [Расчёт суммы](order-service/internal/usecase/saga.go) · [резервирование](stock-service/internal/repository/saga.go) · [история Saga](SEMINAR_GUIDE.md) · [семинар Resilience](docs/RESILIENCE.md).

## Запуск окружения

Нужны Docker с Compose 2.24.4+ (профиль второй реплики использует `!override`), Make, Python 3.9+, curl и браузер. Для Go-тестов на хосте нужны Go 1.23+ и C-компилятор для `-race`. Образы собираются с Go 1.25. Запустите стенд до занятия. PostgreSQL, Kafka, Redis и их консольные клиенты входят в Compose. [Слияние файлов Compose](https://docs.docker.com/reference/compose-file/merge/#replace-value).

~~~bash
make caching-up
dc() { docker compose -f compose.saga.yaml -f compose.caching.yaml "$@"; }
dc ps -a
curl -fsS http://localhost:8080/health
for port in 8082 8083 8084; do curl -fsS "http://localhost:$port/ready"; done
dc exec -T redis redis-cli PING
~~~

Ожидайте HTTP 200, `PONG` и `Exited (0)` у одноразового `kafka-init`. Настройки по умолчанию входят в [Compose-профиль](compose.caching.yaml). Проект `godelivery-caching` имеет свои тома. Для перехода со стенда Saga освободите его порты через `make saga-down`, со стенда Strangler — через `make down`.

| Интерфейс | Адрес |
|---|---|
| React | <http://localhost:5173> |
| Gateway / Stock / Order Swagger | <http://localhost:8080/swagger/index.html> · <http://localhost:8082/swagger/index.html> · <http://localhost:8083/swagger/index.html> |
| Каталог и отдельная витрина | <http://localhost:8080/api/v1/catalog> · <http://localhost:8080/api/v1/catalog/9001> |
| Метрики Stock / Prometheus | <http://localhost:8082/metrics> · <http://localhost:9090> |
| Grafana, логин и пароль `admin` | [GoDelivery — Caching Overview](http://localhost:3000/d/godelivery-caching) |
| Jaeger | <http://localhost:16686> |
| Kafka / PostgreSQL / Redis с хоста | `localhost:19092` / `localhost:15432` / `localhost:16379`. Для просмотра Kafka доступны CLI в контейнере. |

`make cache-reset` восстанавливает учебную цену 125000 копеек и удаляет три учебных ключа. `make caching-down` останавливает проект с сохранением томов PostgreSQL и Kafka. `make saga-zip` собирает ZIP с исходниками, диаграммами, скриптами и обеими конфигурациями Compose.

| Настройка | По умолчанию | Для чего менять |
|---|---|---|
| `CACHE_MODE` | `redis` | Для чтения Stock выберите `off`, `local` или `redis`. Gateway по своему маршруту использует Redis. |
| `CACHE_TTL_SECONDS` | 60 | Срок хранения положительной записи. Отрицательная запись живёт максимум 2 с. |
| `CACHE_SINGLEFLIGHT` | `true` | Отключите объединение запросов, чтобы измерить stampede. |
| `CACHE_DEMO_DELAY_MS` | 0 | Симуляция задержки источника перед SELECT при загрузке промаха. Демонстрация всплеска выставляет 300 мс. |
| `REDIS_ADDR` / `REDIS_TIMEOUT_MS` | `redis:6379` / 80 | Адрес и бюджет операции. Retry go-redis отключён. |
| `CACHING_SEMINAR` | `true` в overlay | Регистрирует учебные маршруты только в этом стенде. Для отказа кеша сценарий останавливает его контейнер. Старый HTTP fault injection относится к ответам сервиса. |

Например, `CACHE_MODE=local dc up -d --no-deps --wait stock-service` применяет настройку только к Stock. `dc up -d --no-deps --wait stock-service` восстанавливает настройки текущего окружения. Автосценарии запускайте по очереди с настройками таблицы.

## Работа с PostgreSQL и Redis

Определите функции в одном терминале Bash или zsh после функции `dc` выше.

~~~bash
STOCK=http://localhost:8082
API=http://localhost:8080
CARD="$STOCK/api/v1/stock/9001?view=catalog"
KEY=stock:catalog:v1:product:9001
VIEW=gateway:catalog:v1:product:9001
LIST=stock:catalog:v1:list
rc() { dc exec -T redis redis-cli --raw "$@"; }
pg() { dc exec -T postgres psql -U stock -d stock -v ON_ERROR_STOP=1 -Atc "$1"; }
price() { curl -fsS -X PUT -H 'Content-Type: application/json' --data "{\"price_cents\":$1}" "$STOCK/__demo/catalog/9001/price"; }
counts() { curl -fsS "$STOCK/metrics" | grep -E '^(db_queries_total|cache_(hits|misses|fallback|coalesced_requests|invalidations|errors)_total)'; }

pg 'SELECT id,name,price_cents,available FROM products ORDER BY id'
rc --scan --pattern 'stock:catalog:v1:*'
rc GET "$KEY"
rc TTL "$KEY"
rc DEL "$KEY"
~~~

В ключе `stock:catalog:v1:product:9001` префикс задаёт владельца и представление, `v1` — версию формата JSON, последний сегмент — ID. У списка один ключ, поскольку выдача одинакова для всех покупателей и не имеет фильтров или пагинации. Если появятся валюта, язык, фильтры, организация или персональная цена, каждый параметр, влияющий на ответ, должен войти в ключ. Для приватных представлений можно отказаться от общего кеширования.

Интерактивный SQL-клиент открывается через `dc exec postgres psql -U stock -d stock`. Команда `\c stock` выбирает базу, `SELECT id,name,price_cents FROM products;` показывает каталог, `\q` завершает сеанс. В `dc exec redis redis-cli` используйте `SCAN 0 MATCH stock:catalog:v1:*`, затем передавайте возвращённый курсор до 0. Команда `QUIT` завершает сеанс. У `TTL` положительное значение означает оставшиеся секунды, `0` — меньше секунды, `-1` — у ключа нет срока жизни, `-2` — ключ отсутствует.

## Демонстрации преподавателя

| Время | Тема, схема и код | Действие и наблюдение |
|---|---|---|
| 0–4 мин | [Две реплики](docs/diagrams/caching/local-vs-distributed.html), [Local.Get](internal/catalogcache/store.go) | `make demo-cache-baseline demo-local-vs-distributed`. Каждый повтор без кеша стоит SELECT. Локальная копия второй реплики переживает запись первой. |
| 4–10 мин | [Cache-Aside](docs/diagrams/caching/cache-aside.html), [CachedCards.Card](stock-service/internal/repository/card_cache.go) | `make demo-cache-aside`. Сопоставить первый SELECT, JSON в Redis и нулевой прирост запросов на повторе. |
| 10–14 мин | [Пять стратегий](docs/diagrams/caching/caching-strategies.html), [View.Write](internal/catalogcache/view.go) | На схеме проследить момент подтверждения записи. Для сравнения с работающим Cache-Aside повторить `make demo-cache-aside`. |
| 14–20 мин | [Актуальность](docs/diagrams/caching/cache-invalidation.html), [CatalogDB.ChangePrice](stock-service/internal/repository/catalog.go) и [consumer](gateway/router/catalog.go) | `make demo-cache-ttl demo-cache-invalidation demo-cache-event-invalidation`. Сверить цену с БД, дождаться DEL двух разных ключей. |
| 20–26 мин | [Stampede](docs/diagrams/caching/cache-stampede.html) и [Penetration](docs/diagrams/caching/cache-avalanche.html), [load и Jitter](stock-service/internal/repository/card_cache.go) | `make demo-cache-stampede`. У 50 клиентов один ключ. Проверить, сколько раз источник действительно работал. |
| 26–30 мин | [Отказ Redis](docs/diagrams/caching/cache-failure.html), [Redis.call](internal/catalogcache/redis.go) | `make demo-cache-failure`. Счётчик fallback растёт, PostgreSQL испытывает дополнительную нагрузку. |
| 30–90 мин | [Cache-Aside](docs/diagrams/caching/cache-aside.html), [CatalogExercise](stock-service/internal/repository/list_exercise.go) | `make test-seminar`. Довести список товаров до тех же наблюдаемых свойств. |

### Восемь проверяемых опытов

Каждая команда проверяет значения и счётчики, выводит результат и убирает свои изменения учебной цены. Основной инструмент наблюдения — `counts` до и после запроса. Для проверки логов используйте `dc logs --since 2m stock-service gateway`. [Исполняемые сценарии](scripts/cache_demo.py).

| Опыт и инженерная проблема | Команда, реализация и схема | Что проверить в логах, Redis и PostgreSQL | Ограничение |
|---|---|---|---|
| **1. Baseline.** Одинаковая карточка каждый раз читает БД. | `make demo-cache-baseline` · [CatalogDB.Card](stock-service/internal/repository/catalog.go) · [архитектура](docs/diagrams/caching/caching-overview.html) | 10 запросов, 10 `database_read` и SELECT, 0 попаданий. Ключ Stock не наполняется. Скрипт печатает время серии. | Сравнивать число SELECT. Время зависит от машины. |
| **2. Local / Distributed.** Обе реплики сохраняют свою копию, затем A меняет цену. | `make demo-local-vs-distributed` · [Local](internal/catalogcache/store.go) · [две реплики](docs/diagrams/caching/local-vs-distributed.html) | В `local` реплика B на порту 8182 даёт `cache_hit` со старой ценой после commit в A. В `redis` первая загрузка A наполняет общий ключ, B читает новую цену. | Local экономит сетевой вызов, но дублирует данные и память. Redis добавляет сетевую зависимость. Концептуальный L1 → L2 требует отдельных правил актуальности. |
| **3. Cache-Aside.** Повторный SELECT лишний. | `make demo-cache-aside` · [Card и load](stock-service/internal/repository/card_cache.go) · [пошаговый разбор](docs/diagrams/caching/cache-aside.html) | Холодный запрос даёт `cache_miss → database_read` и JSON с TTL, тёплый — `cache_hit`. `db_queries_total` остаётся прежним. | За источник истины отвечает PostgreSQL. |
| **4. TTL.** Прямая учебная запись SQL обходит приложение. | `make demo-cache-ttl` · [View.Write](internal/catalogcache/view.go) · [TTL](docs/diagrams/caching/cache-invalidation.html) | После SQL цена в Redis и ответе ещё старая. При истечении TTL 3 с следующий запрос даёт miss, SELECT и новую цену. | Большой TTL удлиняет окно устаревания. Маленький сокращает долю попаданий. Бизнес задаёт допустимое окно для каждого представления. |
| **5. Invalidate on Write.** Покупатель должен увидеть новую цену после записи. | `make demo-cache-invalidation` · [SQL и commit](stock-service/internal/repository/catalog.go) · [DEL после commit](stock-service/internal/repository/card_cache.go) · [схема](docs/diagrams/caching/cache-invalidation.html) | После успешного PUT в БД новая цена, `EXISTS` возвращает 0, в логах `cache_invalidated`. Затем miss, новая цена и hit. | При ошибке DEL ответ 204 означает зафиксированную цену. Сбой виден в `cache_invalidation_error` и `cache_errors_total{operation="del"}`. |
| **6. Событие.** Gateway владеет своим представлением. | `make demo-cache-event-invalidation` · [invalidate](gateway/router/catalog.go) · [Outbox](internal/outbox/relay.go) · [поток](docs/diagrams/caching/cache-invalidation.html) | После записи видны Outbox, `outbox delivery`, `product_event_applied` с тем же ID и удаление `gateway:…`. Следующий GET витрины читает Stock по HTTP. | При задержке доставки Gateway может вернуть старый HIT. Отложенное событие или DLQ увеличивают окно устаревания. |
| **7. Stampede.** 50 клиентов одновременно запрашивают пустой ключ. | `make demo-cache-stampede` · [DoChan и перепроверка](stock-service/internal/repository/card_cache.go) · [схема](docs/diagrams/caching/cache-stampede.html) | В обоих опытах скрипт удаляет только ключ карточки и использует барьер старта. Сравните miss, SELECT, объединённые ответы и время. При защите один SELECT наполняет Redis. | Группа привязана к процессу и ключу. Другая реплика может выполнить свой SELECT. Демонстрация идёт прямо в Stock и сохраняет настройки Gateway. |
| **8. Отказ Redis.** Прогретый кеш перестаёт отвечать. | `make demo-cache-failure` · [Redis.call](internal/catalogcache/redis.go) · [fallback](stock-service/internal/repository/card_cache.go) · [схема](docs/diagrams/caching/cache-failure.html) | Сценарий меняет цену при остановленном Redis. Видны ошибка DEL, `cache_read_error`, 5 fallback и 5 SELECT с новой ценой. После запуска Redis скрипт удаляет возможную старую копию и проверяет восстановленный hit. | После трёх технических сбоев Breaker открывается на 1 с. Переход всего трафика в PostgreSQL может исчерпать пул соединений. |

### Три главных опыта вручную

**A. Холодное и тёплое чтение.** Счётчики принадлежат процессу и обнуляются при его пересоздании. Снимайте обе точки в пределах одного запуска.

~~~bash
rc DEL "$KEY"
counts
curl -fsS "$CARD"
rc GET "$KEY"
rc TTL "$KEY"
counts
curl -fsS "$CARD"
counts
~~~

**B. Устаревшая цена и инвалидация.** Сначала наполните кеш. Одна запись в SQL воспроизводит изменение в обход обработчика. PUT вызывает рабочий путь приложения и удаляет ключ после commit.

~~~bash
make cache-reset
curl -fsS "$CARD"
pg 'UPDATE products SET price_cents=140000 WHERE id=9001'
pg 'SELECT price_cents FROM products WHERE id=9001'
curl -fsS "$CARD"              # 125000 до TTL
price 140000
rc EXISTS "$KEY"              # 0
curl -fsS "$CARD"              # 140000, новый SELECT
curl -fsS "$CARD"              # HIT
make cache-reset
~~~

Для событийной версии сначала вызовите `curl -fsS "$API/api/v1/catalog/9001"`, проверьте `rc GET "$VIEW"` и выполните `price 140000`. В другом терминале командой ниже можно слушать новые сообщения **до** изменения цены. Сопоставьте `event_id` с `product_event_applied` в логах Gateway. После DEL витрины её следующий GET вернёт 140000.

~~~bash
dc exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
  --topic catalog.product-updated.v1 --property print.key=true --timeout-ms 30000
~~~

**C. Всплеск запросов.** Выполните два прогона в одном терминале. `burst` запускает только клиентов с барьером, режим и ключ вы переключаете сами. Искусственные 300 мс дают читателям время одновременно обнаружить промах.

~~~bash
for protection in false true; do
  CACHE_SINGLEFLIGHT="$protection" CACHE_DEMO_DELAY_MS=300 dc up -d --no-deps --wait stock-service
  rc DEL "$KEY"
  counts
  PYTHONPATH=scripts python3 -c 'from cache_demo import burst; burst()'
  counts
done
dc up -d --no-deps --wait stock-service
~~~

В проверочном прогоне 10 чтений без кеша дали 10 SELECT за 22 мс. С кешем первый GET дал 1 SELECT, девять повторов — 0. При всплеске все 50 клиентов в каждом опыте получили HTTP 200. Без объединения было 50 промахов и 50 SELECT за 338 мс. С объединением — 50 промахов, 1 SELECT и 49 ожидающих клиентов за 347 мс. В этом прогоне источник выполнил в 50 раз меньше запросов на чтение карточки, хотя серия завершилась чуть позже. Задержка источника задана условиями опыта.

### Метрики и согласованность

**Cache Hit Ratio = hits / (hits + misses)**. Сбой Redis учитывается отдельно от промаха. При отсутствии обращений отношение не определено. Вторая проверка внутри Singleflight входит в задержку операций кеша, но не увеличивает число клиентских попаданий или промахов. Разница `db_queries_total{operation="card"}` показывает обращения каталога к БД. Служебный опрос Outbox и операции Saga в этот счётчик не входят. Панели p95 используют наблюдения в скользящем окне, поэтому после старта им нужны запросы и несколько опросов Prometheus. [Метрики приложения](internal/catalogcache/view.go) · [десять панелей Grafana](infra/grafana/dashboards/caching.json).

**Гонка чтения и записи.** Первый читатель получает из PostgreSQL цену v1. Писатель фиксирует v2 и удаляет ключ. Первый читатель успевает записать v1 в уже пустой Redis. Порядок commit → DEL необходим для последовательного случая, но оставляет эту гонку. TTL ограничивает жизнь конкретной записи. Версионирование или дополнительная координация понадобятся для более строгой гарантии. [Диаграмма с порядком операций](docs/diagrams/caching/cache-invalidation.html).

Событие v1 содержит `event_id`, `product_id`, `message_type`, `version` и `occurred_at`. После commit Relay повторяет публикацию при временной ошибке Kafka. Доставка хотя бы один раз допускает повторный DEL. Consumer подтверждает offset после успешного удаления либо после подтверждённой публикации в `catalog.product-updated.v1.dlq`. Если DLQ недоступна, обработка остаётся на текущем сообщении. Сообщение в DLQ требует разбора, а TTL остаётся страховкой для старого представления. [Контракт](internal/contract/catalog.go) · [политика Retry/DLQ](internal/bus/quarantine.go) · [подтверждение Kafka](internal/bus/kafka.go).

## Сравнение стратегий

В таблице **псевдокод** показывает порядок и владельца операций. В GoDelivery исполняется Cache-Aside. Остальные четыре стратегии можно проследить на той же [сравнительной схеме](docs/diagrams/caching/caching-strategies.html).

| Стратегия | Порядок действий | Где подходит и что даёт | Цена выбора |
|---|---|---|---|
| [Cache-Aside](docs/diagrams/caching/cache-aside.html) | `v = cache.Get(k)`. При промахе приложение делает `v = db.Read(k)`, затем `cache.Set(k, v, ttl)`. | Карточка каталога. Приложение выбирает TTL и fallback в зависимости от смысла данных. | Холодное чтение дороже, легко упустить инвалидацию. |
| Read-Through | `app.Get(k) → loader.Get(k)`. Загрузчик на промахе читает БД, наполняет кеш и возвращает результат. | Несколько клиентов используют одно представление справочника. Политика загрузки сосредоточена в одном компоненте. | Нужен загрузчик с обработкой ошибок. Сам Redis не умеет читать таблицу PostgreSQL. |
| Write-Through | `layer.Put(v) → db.Save(v) → cache.Set(v) → OK` | Часто читаемый справочник, который должен быть тёплым сразу после изменения. | Запись ждёт обоих хранилищ. Сбой между шагами требует восстановления, общей ACID-транзакции здесь нет. |
| Write-Behind / Write-Back | `buffer.Put(v) → OK`, затем `worker.Save(v)` | Счётчик просмотров, для которого бизнес допускает потерю части событий. Быстрый ответ, возможность пакетной записи. | До сброса возможна потеря данных. Повторы, порядок записей и восстановление усложняют систему. Для платежей, резерва и переходов Saga нужна надёжная фиксация. |
| Refresh-Ahead | `if hot(k) && expiresSoon(k) { scheduleRefresh(k) }` | Популярная витрина перед распродажей. Фоновое обновление уменьшает число холодных чтений. | Фоновая работа нагружает БД даже без покупателей. Нужны лимиты частоты и конкуренции. |

## Типичные проблемы

| Что увидит инженер | Причина | Как обсуждать защиту |
|---|---|---|
| Пик SELECT по одному ID | **Stampede** после истечения TTL горячего ключа | Singleflight объединяет одновременно ожидающих в одном процессе. После входа лидер ещё раз проверяет кеш, чтобы поздний запрос не выполнял лишнюю загрузку. Отмена ожидания клиентом завершает его запрос. Общая загрузка имеет отдельный дедлайн 3 с. [Реализация и схема](docs/diagrams/caching/cache-stampede.html). |
| Много GET несуществующего ID | **Penetration**. Для этого ID нечем заполнить обычный положительный кеш | Stock кеширует подтверждённый Not Found как JSON `null` максимум на 2 с. Тёплая отрицательная запись снова даёт HTTP 404. Создание сущности потребовало бы DEL этого маркера после commit. При потоке разных случайных ID каждый новый ключ всё ещё обращается к БД. [Код](stock-service/internal/repository/card_cache.go) · [тест создания и TTL](stock-service/internal/repository/cache_test.go). |
| Одновременно исчезают тысячи разных ключей | **Avalanche** при одинаковых TTL или полном отказе Redis | Jitter распределяет истечение разных записей. Например, `Jitter(time.Minute, 10*time.Second)` выбирает TTL от 50 до 70 с. Для одного горячего ключа по-прежнему нужен Singleflight. [Функция](stock-service/internal/repository/card_cache.go) · [схема](docs/diagrams/caching/cache-avalanche.html). |
| Цена устарела сразу после удаления | Читатель успел вернуть старую копию в кеш после commit другого клиента | Обсудите допустимое окно и версии данных. TTL и Kafka дают eventual consistency при работающих источнике, доставке и повторных чтениях. [Гонка](docs/diagrams/caching/cache-invalidation.html). |
| После отказа Redis заканчиваются соединения с БД | Fallback меняет получателя нагрузки | Таймаут и Circuit Breaker ограничивают ожидание Redis. Пул PostgreSQL ограничен восемью соединениями на процесс. Rate Limiter на входе, лимит параллелизма и контролируемая деградация помогают сохранить ёмкость БД. Текущий Token Bucket защищает маршрут миграции, для каталога лимит следует рассчитывать отдельно. [Отказ кеша](docs/diagrams/caching/cache-failure.html) · [пул БД](internal/postgres/postgres.go). |

~~~bash
go test -v -run 'TestNegativeCacheAndCreation|TestJitter' ./stock-service/internal/repository
~~~

## Самостоятельное задание · ускорение загрузки каталога

**Как покупатель GoDelivery, я хочу быстро открывать каталог при высокой нагрузке, чтобы выбирать товары и оформлять заказ.** Повторное чтение одного списка нагружает PostgreSQL. Покупатель должен видеть обновления после изменения товара и получать каталог при временной недоступности Redis.

В этой ветке `GET /api/v1/catalog` уже возвращает упорядоченный список из PostgreSQL. Реализуйте Cache-Aside для этого списка в `CatalogExercise`. Два метода уже подключены через DI. Доступны адаптер, сериализация JSON, метрики, TTL и тестовые двойники. На стенде разрешено одно изменение каталога через API — цена товара 9001. Создания и удаления товаров через API здесь нет.

### Приёмка

| AC | Given — начальное состояние | When — действие | Then — наблюдаемый результат |
|---|---|---|---|
| 01 | В БД есть каталог, ключ списка отсутствует | Первый GET | Один SELECT, корректный список, тот же список и настроенный TTL в Redis. |
| 02 | В кеше актуальный список | Повторный GET | Тот же JSON, ноль дополнительных SELECT. |
| 03 | Время жизни записи истекло | Следующий GET | Новый SELECT, обновлённый список и полный TTL, затем hit. |
| 04 | Список прогрет | Успешный PUT цены | После commit ключ удалён. Следующее чтение возвращает новую цену и прогревает кеш. |
| 05 | Список прогрет | Хранилище отклоняет изменение | Клиент получает ошибку, ключ и старая цена сохранены. |
| 06 | Redis недоступен, нагрузка посильна для БД | GET списка | После ограниченного ожидания логируется ошибка кеша, fallback даёт корректный ответ из БД. Сбой SET после успешного SELECT допускает тот же успешный ответ. |
| 07 | Ключа нет, PostgreSQL вернул ошибку | GET списка | HTTP-ошибка по контракту. В Redis нет записи с ложным пустым результатом, следующий запрос может повторить загрузку. |
| 08 | Декоратор подключён в Stock | Чтение, оплата и резерв идут одновременно | Только витрина читает кеш. PostgreSQL владеет данными, домен свободен от Redis, платежи и переходы Saga сохраняют прежние правила. |
| 09 | Студент закончил изменения | Запуск тестов, сборка и ручная проверка | Исходные проверки стали GREEN, Docker-стенд запускается, логи, TTL и счётчики воспроизводят наблюдения. |

### Маршрут по коду · до 10 минут

| Что изучить | Файл | Тип или функция | На что обратить внимание |
|---|---|---|---|
| HTTP-вход карточки и списка | [Карточка](stock-service/internal/delivery/http.go), [список и изменение](stock-service/internal/delivery/catalog.go) | `Handler.Get`, `List`, `ChangePrice` | Где извлекается контекст запроса и как формируется HTTP-ошибка. |
| Use case | [Сервис каталога](stock-service/internal/usecase/catalog.go) | `CatalogService` | Проверка учебного ID и цены располагается перед записью. |
| Контракт репозитория | [Интерфейс](stock-service/internal/domain/catalog.go) | `Catalog` | Одному интерфейсу удовлетворяют источник, декоратор карточки и каркас списка. |
| Запросы PostgreSQL | [CatalogDB](stock-service/internal/repository/catalog.go), [SagaStore](stock-service/internal/repository/saga.go) | `Card`, `List`, `ChangePrice`, `GetContext` | Порядок строк стабилен. Возврат из ChangePrice без ошибки означает завершённый commit. |
| Redis и сроки | [Адаптер](internal/catalogcache/redis.go), [View](internal/catalogcache/view.go) | `Redis.Get`, `Configure`, `Read`, `Write`, `Invalidate` | Отличите отсутствующий ключ от сетевой ошибки. View передаёт TTL и пишет логи операций. |
| Работающий Cache-Aside и ключ | [Декоратор карточки](stock-service/internal/repository/card_cache.go) | `CachedCards.Card`, `CardKey`, `load`, `ChangePrice` | Сопоставьте ветки hit/miss/error с наблюдениями опыта A. Отдельно найдите место DEL после успешной записи. |
| Подключение | [Composition Root](stock-service/main.go) | `runSaga` | Прочтите цепочку `CatalogExercise → CachedCards → CatalogDB`. Здесь же включается режим `off`. |
| Место работы | [Каркас](stock-service/internal/repository/list_exercise.go) | `CatalogExercise.List`, `ChangePrice`, `ListKey` | Единственный ключ списка отличается от ключей карточек. Сохраняйте делегирование записи в нижний слой. |
| Обратная связь | [Обязательные тесты](stock-service/internal/repository/list_seminar_test.go), [двойники](stock-service/internal/repository/cache_test.go), [интеграция](stock-service/internal/repository/catalog_integration_test.go) | `TestSeminarList`, `setup`, `TestIntegrationStudentList` | Fake умеет менять время и возвращать ошибки. Число вызовов отличает hit от совпавших значений. |

### План на 60 минут

| Время | Действие | Проверка и результат |
|---|---|---|
| 0–5 | Прочитайте User Story и запустите `make test-seminar`. Откройте `list_exercise.go`. | Каркас компилируется. `MissAndFill` показывает отсутствие ключа, `Hit` показывает лишний SELECT. |
| 5–10 | По таблице маршрута сравните `CachedCards.Card`, `View.Read` и `CatalogDB.List`. | Назовите три результата чтения кеша и укажите владельца данных. |
| 10–25 | Добавьте чтение и наполнение в `CatalogExercise.List`. Используйте общий формат JSON и ключ списка. Сохраните чтение из источника в режиме `off`, где `View.Store == nil`. | `MissAndFill` и `Hit` проходят. Повтор не увеличивает число SELECT. |
| 25–35 | Передайте заданный TTL в адаптер, добавьте инвалидацию списка в `CatalogExercise.ChangePrice`. | `TTL`, `Expiry`, `CommittedUpdate` и `FailedUpdate` различают commit и ошибку записи. |
| 35–45 | В `List` разберите ошибки чтения и записи Redis, а также ошибку БД. Используйте логирование View и счётчик `View.Metrics.Fallback`. | `RedisReadFailure`, `RedisWriteFailure` и `DatabaseFailure` проходят, техническая ошибка не превращается в пустой каталог. |
| 45–55 | Запустите обязательные и интеграционные тесты, проверьте остальной проект и пересоберите Stock. | Тесты проходят с исходными проверками, сервис готов к ручному прогону. |
| 55–60 | Выполните пять ручных шагов ниже на заранее запущенном стенде. | Покажите наполнение, повтор, удаление и восстановление после сбоя. |

~~~bash
make test-demo                  # рабочие демонстрации, обычные тесты проекта и -race
make test-seminar               # RED в исходной ветке; та же команда проверяет GREEN
make test-integration           # карточка, реальные PostgreSQL и Redis
make test-integration-seminar   # RED списка, затем GREEN на тех же сервисах
go vet ./...
~~~

Интеграционные тесты создают отдельную SQL-схему и уникальный префикс для Redis, затем убирают только свои данные. Базой служит `feat_resilience_patterns_seminar@9ed56b1` — потомок рабочей Saga. Предыдущий незавершённый Circuit Breaker для чтения платежа и его RED-тесты доступны через `make test-resilience-seminar`. Профиль кеширования использует работающий [демонстрационный Breaker](internal/resilience/breaker.go). Студенческое решение списка в репозиторий не входит.

### Ручная приёмка · около пяти минут на прогретом стенде

Выполните команды **после своей реализации**. Работайте в терминале, где определены `dc`, `pg`, `rc`, `price` и `counts`. Отслеживайте строку `db_queries_total{operation="list"}` на Stock, а в Grafana — «Запросы к PostgreSQL», «Ошибки кеша», «Инвалидации» и «Fallback к источнику». Время появления точек на графике зависит от интервала опроса. [Dashboard](http://localhost:3000/d/godelivery-caching).

~~~bash
# 1. Пересобрать изменённый сервис, проверить готовность.
dc up -d --build --no-deps --wait stock-service
dc ps stock-service redis postgres
curl -fsS "$STOCK/ready"

# 2. Удалить только ключ списка. Первый запрос должен увеличить list SELECT на 1.
rc DEL "$LIST"
counts
curl -fsS "$API/api/v1/catalog"
rc GET "$LIST"
rc TTL "$LIST"
counts

# 3. Повторить через тот же Gateway. Должен вернуться тот же список, счётчик SELECT прежний.
curl -fsS "$API/api/v1/catalog"
counts
dc logs --since 1m stock-service | grep -E 'cache_hit|cache_miss|database_read'

# 4. Изменить цену. После HTTP 204 в БД новая цена, ключ отсутствует.
price 140000
pg 'SELECT price_cents FROM products WHERE id=9001'
rc EXISTS "$LIST"
curl -fsS "$API/api/v1/catalog"
rc GET "$LIST"
counts

# 5. Остановить Redis и подтвердить fallback. Затем вернуть кеш и проверить hit.
dc stop redis
curl -fsS "$API/api/v1/catalog"
counts
dc logs --since 1m stock-service | grep -E 'cache_read_error|cache_write_error|database_read'
dc up -d --wait redis
rc DEL "$LIST"
curl -fsS "$API/api/v1/catalog"
# Если Breaker ещё OPEN, повторите GET после его секундного окна.
rc TTL "$LIST"
curl -fsS "$API/api/v1/catalog"
counts
make cache-reset
~~~

**Definition of Done**

- [ ] Холодный GET даёт корректный ответ, один SELECT и ключ с настроенным TTL. Повтор даёт hit без SELECT. После истечения срока выполняется новая загрузка.
- [ ] Успешный commit инвалидирует список. Ошибка записи сохраняет прежнее значение. Ошибка PostgreSQL до клиента доходит как ошибка.
- [ ] Во время остановки Redis запрос проходит через fallback. После запуска снова наблюдаются наполнение и hit.
- [ ] Логика осталась в декораторе, домен и критические операции работают по прежним контрактам.
- [ ] `make test-demo test-seminar test-integration test-integration-seminar` и `go vet ./...` проходят без изменения проверочных тестов. Ручные наблюдения подтверждены логами, Redis и счётчиком SELECT.

## Дополнительное задание

Как покупатель, я хочу открыть каталог вместе с другими покупателями сразу после истечения TTL без резкого роста нагрузки на БД. Добавьте Request Coalescing по ключу списка, перепроверку внутри группы и ограниченный срок общей загрузки. Запустите `make test-bonus`. При одновременном старте 30 клиентов ожидается один вызов источника в процессе. Этот тест отделён от обязательной часовой работы. [Необязательный тест](stock-service/internal/repository/list_bonus_test.go) · [схема](docs/diagrams/caching/cache-stampede.html).

## Вопросы для самопроверки

1. Почему кеширование уменьшает нагрузку на PostgreSQL?
2. Чем Cache Hit отличается от Cache Miss?
3. Чем Local Cache отличается от Distributed Cache?
4. Почему Redis не гарантирует актуальность данных?
5. Чем Cache-Aside отличается от Read-Through?
6. Чем Write-Through отличается от Write-Behind?
7. Почему при изменении товара ключ удаляют после commit?
8. Что произойдёт, если PostgreSQL сохранит изменение, а Redis окажется недоступен?
9. Какие проблемы решает TTL и какие остаются?
10. Что такое Cache Stampede?
11. Почему Singleflight допускает несколько загрузок между репликами?
12. Чем Cache Penetration отличается от Cache Avalanche?
13. Какие риски возникают при отказе Redis?
14. Какие решения GoDelivery нельзя принимать по устаревшим кешированным данным?
15. Как доказать, что кеширование действительно снизило нагрузку?
