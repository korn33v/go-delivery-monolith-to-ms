# GoDelivery — паттерны отказоустойчивости

90 минут. Первые 30 минут проверяем Retry, Circuit Breaker, Rate Limiter, Dead Letter Queue и Graceful Degradation. Следующие 60 минут реализуем Circuit Breaker для чтения статуса оплаты. Цель — научиться локализовать отказы, ограничивать нагрузку и сохранять доступность основных функций.

До занятия полезно знать слои Clean Architecture, HTTP, Kafka и consumer offsets, Strangler Fig, оркестрацию Saga и компенсации. Стенд преподавателя должен быть запущен заранее.

## Архитектура проекта

| Компонент | Роль в стенде |
|---|---|
| React | Каталог, создание учебного заказа, опрос статуса Saga |
| API Gateway (Gin) | HTTP-маршрутизация, Retry и Circuit Breaker на чтении остатка, Token Bucket на маршруте состояния миграции |
| Order Service | Хранит заказ и состояние Saga, отправляет команды через Outbox, читает дополнительный статус платежа, обрабатывает отдельный поток уведомлений |
| Payment Service | Имитирует списание и возврат по командам Kafka, предоставляет read-only HTTP-доступ к своему реестру |
| Stock Service | Отдаёт остаток по HTTP и резервирует товар по командам Saga |
| PostgreSQL | Три базы с отдельными владельцами, хранилища Saga и Outbox |
| Kafka | Команды и события Saga, отдельные топики учебных уведомлений и DLQ |
| Jaeger | Сквозная трассировка HTTP и транспорта Kafka через OpenTelemetry |

Синхронные межсервисные вызовы в этой версии идут по HTTP. Gateway сохраняет маршруты [предыдущего стенда с монолитом](docs/STRANGLER.md). Сценарии покупки, оркестрации и компенсации описаны в [материалах Saga](SEMINAR_GUIDE.md) и [контрактах](docs/SAGA_CONTRACTS.md).

| Диаграмма | Назначение |
|---|---|
| [Общая архитектура](docs/diagrams/resilience/overview.html) | Компоненты и места применения паттернов |
| [Retry](docs/diagrams/resilience/retry.html) | Повторные попытки и backoff |
| [Circuit Breaker](docs/diagrams/resilience/circuit-breaker.html) | Машина состояний |
| [Rate Limiter](docs/diagrams/resilience/rate-limiter.html) | Всплеск нагрузки и восстановление |
| [DLQ](docs/diagrams/resilience/dead-letter-queue.html) | Обработка проблемного сообщения |
| [Graceful Degradation](docs/diagrams/resilience/graceful-degradation.html) | Полный и частичный ответы |
| [Совместное применение](docs/diagrams/resilience/resilience-composition.html) | Концептуальный пример нескольких защит |

Склонируйте репозиторий и откройте HTML в локальном браузере через **Открыть файл** (Ctrl+O или ⌘O). Интерактивность работает офлайн. На GitHub для запуска JavaScript скачайте HTML. [Исходники Archify](docs/sources/resilience) и [квитанции проверок](docs/verification/resilience) находятся рядом с остальной архитектурной документацией.

## Запуск окружения

Нужны Docker с Compose v2, браузер, `curl`, `make` и Python 3.9+ для автоматических сценариев. Для самостоятельной работы нужны Go 1.23+ и C-компилятор для race detector. Контейнеры собираются с Go 1.25. Если старый стенд занимает общие порты, остановите его командой `docker compose down` из его каталога.

~~~bash
make saga-up
# Эквивалент: docker compose -f compose.saga.yaml up -d --build --wait --wait-timeout 240
docker compose -f compose.saga.yaml ps -a
curl -fsS http://localhost:8080/health
for port in 8082 8083 8084; do curl -fsS "http://localhost:$port/ready"; done
~~~

У сервисов, Kafka, PostgreSQL и фронтенда ожидается `healthy`, у `kafka-init` — `Exited (0)`.

| Интерфейс | Адрес |
|---|---|
| React | <http://localhost:5173> |
| Gateway Swagger | <http://localhost:8080/swagger/index.html> |
| Stock Swagger | <http://localhost:8082/swagger/index.html> |
| Order Swagger | <http://localhost:8083/swagger/index.html> |
| Payment HTTP | `localhost:8084`, [контракт OpenAPI](docs/saga.openapi.yaml) |
| Kafka / PostgreSQL с хоста | `localhost:19092` / `localhost:15432` |
| Jaeger / метрики Gateway | <http://localhost:16686> / <http://localhost:8080/metrics> |

`make saga-down` останавливает стенд с сохранением данных. `make saga-reset` удаляет тома Kafka и PostgreSQL этого стенда. Обычный повтор демонстраций обходится без сброса данных. `make up` и `make down` относятся к стенду Strangler.

Подготовьте функции для ручного воспроизведения в Bash или zsh.

~~~bash
API=http://localhost:8080
STOCK=http://localhost:8082
PAYMENT=http://localhost:8084
dc() { docker compose -f compose.saga.yaml "$@"; }
fault() {
  curl -fsS -X PUT -H 'Content-Type: application/json' \
    --data "{\"mode\":\"$2\",\"count\":${3:-0}}" "$1/__demo/fault"
}
~~~

`fault` меняет состояние выбранного read-only маршрута. `temporary N` даёт 503 на следующих N запросах, `down` возвращает 503 до сброса, `slow` задерживает ответ на 3 с, `off` восстанавливает доступ. Управление включено в учебном Compose через `RESILIENCE_DEMO=true`, порты привязаны к loopback. При `RESILIENCE_DEMO=false` учебные маршруты управления, consumer уведомлений и переключатели Gateway выключены. Запускайте демонстрации последовательно, так как инъекция меняет состояние процесса.

## Retry

Одиночный read-only запрос к Stock теряет ответ при кратком отказе. Gateway повторяет временные ошибки HTTP и сетевые сбои под общим дедлайном. По умолчанию доступны 3 попытки, задержки 200 и 400 мс, множитель 2, максимум задержки 800 мс, таймаут вызова 1,2 с и всей операции 2,5 с. Ошибка наподобие 404 и отмена запроса завершают операцию. [Retry](internal/resilience/retry.go), [интеграция](gateway/router/resilience.go), [диаграмма](docs/diagrams/resilience/retry.html).

~~~bash
make demo-retry
fault "$STOCK" temporary 2
curl -si "$API/api/v1/stock/1?resilience=direct"  # 502 с одной попытки
fault "$STOCK" temporary 2
curl -si "$API/api/v1/stock/1?resilience=retry"   # 200 с третьей попытки
fault "$STOCK" down
curl -si "$API/api/v1/stock/1?resilience=retry"   # 502 после трёх попыток
fault "$STOCK" off
dc logs --tail=100 gateway | grep 'retry '
~~~

Логи показывают `attempt`, `error`, `delay` в наносекундах и `outcome`. `X-Trace-ID` связывает ответ с логами. Настройки `RETRY_ATTEMPTS`, `RETRY_INITIAL_MS`, `RETRY_MULTIPLIER`, `RETRY_MAX_DELAY_MS`, `RETRY_TIMEOUT_MS` и `STOCK_TIMEOUT_MS` передаются при `make saga-up`. Backoff разносит вызовы по времени, но и ограниченные повторы могут усилить перегрузку. Jitter разносит повторы разных клиентов, здесь интервалы фиксированы для показа. Повтор записи требует идемпотентности.

## Circuit Breaker

При продолжительном отказе каждый вызов Stock тратит соединение и время. В режиме `direct` это происходит с каждым запросом. [Breaker](internal/resilience/breaker.go) на том же маршруте включён по умолчанию. [Диаграмма](docs/diagrams/resilience/circuit-breaker.html).

- `CLOSED`. Вызовы проходят. Три последовательных технических ошибки открывают цепь. Успех или ожидаемый ответ 404 сбрасывает счётчик.
- `OPEN`. Gateway сразу отдаёт 503. Через 5 секунд следующий запрос переводит цепь в `HALF_OPEN`.
- `HALF_OPEN`. Выполняется одна проба, конкурентные запросы получают 503. Успех закрывает цепь. Техническая ошибка открывает её ещё на 5 секунд.

~~~bash
make demo-circuit-breaker
curl -fsS -X POST "$API/__demo/breaker/reset"
curl -si "$API/api/v1/stock/1"  # 200
fault "$STOCK" down
for i in 1 2 3 4; do curl -s -o /dev/null -w '%{http_code} %{time_total}s\n' "$API/api/v1/stock/1"; done
# 502, 502, 502, 503. Дождитесь неудачной пробы, пока Stock в down.
until [ "$(curl -s -o /dev/null -w '%{http_code}' "$API/api/v1/stock/1")" = 502 ]; do sleep 1; done
fault "$STOCK" off
until curl -fsS "$API/api/v1/stock/1"; do sleep 1; done
curl -s "$API/metrics" | grep '^stock_breaker_'
dc logs --tail=100 gateway stock-service
~~~

`stock_breaker_state` принимает 0, 1 и 2, `stock_breaker_rejected_total` считает отсечки. Во время OPEN ответ 503 есть в логах Gateway, соответствующего GET в Stock нет. Порог, интервал и число обязательных успешных проб настраивают `BREAKER_THRESHOLD`, `BREAKER_OPEN_MS`, `BREAKER_PROBES`. Пробы идут строго по одной. Состояние хранится в памяти экземпляра. Низкий порог повышает вероятность преждевременного открытия.

## Rate Limiter

Даже исправному сервису вреден всплеск. Без middleware каждый запрос проходит к чтению флагов. [Token Bucket](internal/resilience/bucket.go) ограничивает входящий `GET /api/v1/migration` до 5 токенов в секунду с ёмкостью 5. Запрос тратит токен, пустой bucket даёт 429 с `Retry-After` в целых секундах. [Диаграмма](docs/diagrams/resilience/rate-limiter.html).

~~~bash
make demo-rate-limiter
curl -si "$API/api/v1/migration"
curl -fsS -X POST "$API/__demo/rate/reset"
for i in {1..20}; do
  curl -s -o /dev/null -w '%{http_code}\n' "$API/api/v1/migration" &
done
wait
curl -si "$API/api/v1/migration"  # Retry-After, если токенов ещё нет
sleep 1                          # Retry-After при настройках по умолчанию
curl -si "$API/api/v1/migration"  # 200 после пополнения
~~~

`RATE_PER_SECOND` и `RATE_BURST` задают скорость и ёмкость. При всплеске видна смесь 200 и 429. Breaker реагирует на состояние зависимости, а limiter — на поток входящих запросов. Здесь все клиенты делят один bucket. Отдельные bucket на клиента выделяют квоты, общий лимит для нескольких реплик требует координации.

## Dead Letter Queue

Постоянно падающее сообщение блокирует продвижение consumer group. В [Order Service](order-service/main.go#L106) обработчик [учебных уведомлений](order-service/internal/seminarevents/consumer.go) пропускает корректные записи, повторяет технические ошибки до `DLQ_ATTEMPTS` (по умолчанию 3) и помещает некорректную запись в Kafka DLQ. [Карантин](internal/bus/quarantine.go) хранит исходные байты, ошибку, число попыток, topic/partition/offset и присутствующие идентификаторы. [Диаграмма](docs/diagrams/resilience/dead-letter-queue.html).

~~~bash
make demo-dlq
printf '%s\n' '{"text":"первое"}' '{broken' '{"text":"следующее"}' \
  '{"text":"временный отказ","temporary_failures":2}' |
  dc exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server kafka:9092 --topic seminar.notifications.v1
dc logs --tail=150 order-service | grep 'seminar '
dc exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic seminar.notifications.v1.dlq \
  --from-beginning --timeout-ms 5000
~~~

Первое и следующее корректные сообщения проходят, повреждённый JSON попадает в DLQ с первой попытки, временный отказ проходит с третьей. Поле `original_payload` хранится в Base64. Consumer [подтверждает исходный offset](internal/bus/kafka.go#L214) после подтверждения записи в DLQ. При недоступном DLQ он удерживает текущую запись. Сбой между публикацией и commit может создать дубликат с тем же ключом `topic:partition:offset`. Карантин фиксирует сбой обработки. Разбор и replay после исправления данных были бы отдельной процедурой. Saga сохраняет свой [DLQ через Outbox](docs/RELIABILITY.md), доменные отказы остаются событиями Saga.

## Graceful Degradation

Статус Saga берётся из базы Order. Статус из платёжного реестра — подробность, чей отказ при обычном ожидании задержал бы или сорвал весь ответ. [Use case](order-service/internal/usecase/details.go) читает подробность с таймаутом 750 мс (`PAYMENT_READ_TIMEOUT_MS`) и при её недоступности возвращает заказ с признаком деградации. Ожидаемый ответ 404 платёжного реестра означает `payment_status: "pending"`. [Диаграмма](docs/diagrams/resilience/graceful-degradation.html).

~~~bash
make demo-graceful-degradation
ORDER=$(curl -fsS "$API/api/v1/orders" -H 'Content-Type: application/json' \
  -d '{"product_id":1,"quantity":1,"demo_failure":"payment"}' |
  python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])')
DETAILS="$API/api/v1/orders/$ORDER/details"
# Повторяйте до payment_status="available" и saga_state="CANCELLED".
curl -si "$DETAILS"
fault "$PAYMENT" slow
curl -si "$DETAILS"  # 200 с degraded=true, примерно за 750 мс
fault "$PAYMENT" off
curl -si "$DETAILS"  # 200 с тем же состоянием Saga и данными платежа
curl -si "$API/api/v1/orders/order-missing/details"  # 404
dc logs --tail=100 order-service payment-service
~~~

Полный и частичный ответы на один и тот же заказ после учебного отказа платежа, показаны ключевые поля.

~~~json
{"id":"order-…","status":"CANCELLED","saga_state":"CANCELLED","payment":{"state":"DECLINED"},"payment_status":"available","degraded":false}
~~~

~~~json
{"id":"order-…","status":"CANCELLED","saga_state":"CANCELLED","payment":null,"payment_status":"unavailable","degraded":true}
~~~

Лог `order details degraded` содержит причину. При ошибке хранилища Order ответ содержит 503, при отсутствии заказа — 404. Для критичных операций действуют гарантии Saga, в том числе подтверждение оплаты и компенсации. Явный статус позволяет клиенту различить отсутствие записи и недоступность сервиса.

## Сравнение паттернов

| Паттерн | Где применяется | Что происходит при отказе | Ограничение |
|---|---|---|---|
| Retry | Stock-клиент Gateway | Ограниченные повторы временного отказа | Нагрузка, бюджет времени и идемпотентность |
| Circuit Breaker | Stock-клиент Gateway | Быстрый отказ до следующей пробы | Локальное состояние и чувствительный порог |
| Rate Limiter | Middleware Gateway | 429 при исчерпании токенов | Лимит на экземпляр |
| DLQ | Kafka consumer уведомлений | Изоляция записи, продвижение после подтверждения | Задержка partition при отказе DLQ, возможны дубликаты |
| Graceful Degradation | Use case деталей в Order | HTTP 200 с доступной частью ответа | Требуется бизнес-решение о критичности |

[Совместное применение](docs/diagrams/resilience/resilience-composition.html) — концептуальный пример. Rate Limiter принимает решение на входе. Общий timeout ограничивает вызовы и паузы. Retry вызывает Circuit Breaker перед каждой попыткой. Breaker считает технически неуспешные сетевые попытки, открытая цепь завершает Retry сразу. Проба в HALF_OPEN — один сетевой вызов. После отказа use case решает, допустим ли частичный результат. В стенде Retry и Breaker наблюдаются независимо. После выполнения задания Breaker клиента Payment ускорит частичный ответ при продолжительных отказах.

## План преподавателя

| Время | Тема | Демонстрация |
|---|---|---|
| 0–3 мин | Распределённые отказы | Прямой запрос при недоступности Stock |
| 3–8 мин | Retry | Два отказа, затем успех и исчерпание попыток |
| 8–15 мин | Circuit Breaker | CLOSED → OPEN → HALF_OPEN → OPEN → HALF_OPEN → CLOSED |
| 15–19 мин | Rate Limiter | Всплеск, ответы 429, пополнение |
| 19–24 мин | DLQ | Некорректная запись, затем следующее сообщение |
| 24–28 мин | Graceful Degradation | Полный, частичный, снова полный ответ |
| 28–30 мин | Сравнение | Общая схема и совместное применение |
| 30–90 мин | Самостоятельная работа | Breaker клиента Payment |

## Самостоятельное задание

**Защита Order Service от продолжительной недоступности Payment Service.** Как покупатель GoDelivery, я хочу, чтобы детали заказа открывались быстро при сбоях оплаты и проблемы платёжной системы не влияли на доступность остальных функций.

Order Service загружает дополнительный статус платежа при `GET /api/v1/orders/{id}/details`. Каждый запрос может ждать таймаута, пока Payment недоступен. Реализуйте свою потокобезопасную машину состояний и обёртку на месте `paymentread.Breaker.Get`. Сохраните сигнатуру и контракт `ErrOpen`, используйте внедрённые часы, `Technical` для классификации и существующий fallback. Добавьте структурированные логи переходов, проб и отсечек. Сетевой вызов выполняйте вне блокировки. Демо Gateway можно читать как пример, а решение должно быть самостоятельным кодом Order Service без готовой библиотеки и без подключения демонстрационного Breaker.

| Что изучить | Файл | Функция или тип | На что обратить внимание |
|---|---|---|---|
| Демонстрация | [breaker.go](internal/resilience/breaker.go) | `Breaker.Do` | Допуск и применение результата |
| Межсервисный клиент | [client.go](order-service/internal/paymentread/client.go) | `Client.Get`, `Technical` | Таймаут и классификация ошибок |
| Интерфейс и fallback | [details.go](order-service/internal/usecase/details.go) | `PaymentReader`, `OrderDetails.Read` | Контракт деталей и обязательное чтение заказа |
| Конфигурация и каркас | [breaker.go](order-service/internal/paymentread/breaker.go) | `Config`, `State`, `Breaker.Get` | 3 ошибки, 5 с, одна проба, `ErrOpen` |
| Интеграция | [main.go](order-service/main.go#L102) | `runSaga` | Один экземпляр обёртки на процесс |
| Тесты и часы | [breaker_seminar_test.go](order-service/internal/paymentread/breaker_seminar_test.go) | `fixture`, `paymentFake` | Счётчик вызовов и управляемое время |
| Инъекция отказа | [fault.go](internal/demofault/fault.go) | `Register`, `inject` | Меняется HTTP-чтение платежа |

Порог и интервал задают `PAYMENT_BREAKER_THRESHOLD` и `PAYMENT_BREAKER_OPEN_MS`. Тесты задания используют тег `resilience_seminar`.

| Критерий | Given | When | Then |
|---|---|---|---|
| AC-01 | CLOSED и Payment доступен | Читаем статус | Один вызов, результат возвращается, состояние CLOSED |
| AC-02 | CLOSED и Payment недоступен | Достигнут порог последовательных технических ошибок | Состояние OPEN. Успешный вызов до порога сбрасывает счётчик |
| AC-03 | OPEN и интервал ещё действует | Приходит запрос | Сразу возвращается `ErrOpen`, сетевых вызовов нет, HTTP отдаёт частичный ответ |
| AC-04 | Интервал OPEN истёк | Приходят конкурентные запросы | HALF_OPEN пропускает одну пробу, остальные получают `ErrOpen` |
| AC-05 | HALF_OPEN | Проба успешна | Состояние CLOSED, счётчик сброшен, запросы проходят |
| AC-06 | HALF_OPEN | Проба завершается технической ошибкой | Состояние OPEN, интервал начинается заново |
| AC-07 | Payment доступен | Возвращается ожидаемый бизнес-результат, например 404 записи | Он обрабатывается штатно и не добавляет техническую ошибку |
| AC-08 | Код собран | Запускаем тесты и ручной сценарий | Тесты GREEN, видны открытие и восстановление, все пять демо работают |

| Время | Этап | Ожидаемый результат |
|---|---|---|
| 0–5 мин | User Story и RED-тесты | Воспроизведено отсутствующее поведение |
| 5–15 мин | Демо Breaker и клиент | Найдены границы клиента и use case |
| 15–20 мин | Состояния и переходы | Определено, какие результаты изменяют состояние |
| 20–35 мин | CLOSED и OPEN | Проверки порога и пропуска вызовов проходят |
| 35–45 мин | HALF_OPEN и восстановление | Проверены единичная проба и оба исхода |
| 45–55 мин | Интеграция и тесты | GREEN и чистый race detector |
| 55–60 мин | Ручной отказ и восстановление | В логах виден полный цикл |

~~~bash
make test-seminar    # RED на каркасе, GREEN после реализации
make test-demo       # рабочие тесты до и после задания
go vet ./...
make acceptance
make saga-integration  # нужен запущенный PostgreSQL из Compose
~~~

### Ручная проверка после GREEN

Пересоберите Order Service и создайте учебный заказ из раздела о деградации. Дождитесь `payment_status=available`. В соседнем терминале наблюдайте `dc logs -f --tail=30 order-service payment-service`.

~~~bash
dc up -d --build --wait order-service
curl -fsS "$PAYMENT/api/v1/payments/$ORDER"
curl -si "$DETAILS"
fault "$PAYMENT" slow
for i in 1 2 3 4; do
  curl -s -w '\nHTTP %{http_code}, время %{time_total} с\n' "$DETAILS"
done
fault "$PAYMENT" off
for i in {1..8}; do
  curl -s -w '\nHTTP %{http_code}, время %{time_total} с\n' "$DETAILS"
  sleep 1
done
~~~

Первые три чтения ждут около 750 мс и дают частичный ответ. Четвёртый запрос получает частичный ответ быстро, в логе Payment соответствующего HTTP-вызова нет. После восстановления до конца интервала запросы ещё отсечены. Следите за `HALF_OPEN`, затем `CLOSED` и возвращением `degraded=false`. Для проверки повторного открытия оставьте `slow` до первой пробы, затем сбросьте отказ командой `fault "$PAYMENT" off`. Метрики `stock_breaker_*` относятся к Gateway. Для задания достаточно логов и времени HTTP-ответа. Трассу можно открыть в Jaeger по `X-Trace-ID`. Grafana относится к [стенду Strangler](docs/STRANGLER.md#grafana-и-prometheus).

## Definition of Done студента

- [ ] Все AC-01–AC-08 выполнены, `make test-seminar` и `make test-demo` проходят.
- [ ] В OPEN сетевых запросов нет. HALF_OPEN допускает одну пробу и обрабатывает оба исхода.
- [ ] Ожидаемые бизнес-результаты проходят штатно. Mutex не удерживается во время HTTP-вызова.
- [ ] Логи позволяют проследить переходы, пробы и отсечки.
- [ ] В Compose подтверждены открытие, частичный ответ и восстановление, инъекция сброшена.
- [ ] Проверочные тесты задания сохранены.

## Вопросы для самопроверки

1. Какие ошибки Stock стоит повторять и как общий timeout влияет на число попыток?
2. Почему повтор записи опасен, даже если клиент не получил ответа?
3. Как массовые одновременные повторы меняют нагрузку и где помогает jitter?
4. Как HALF_OPEN ограничивает нагрузку при восстановлении?
5. Как пополнение токена связано с Retry-After? Что изменится при трёх репликах Gateway?
6. Почему исходный offset подтверждается после записи в DLQ?
7. Как распознать дубликат DLQ-записи после сбоя consumer?
8. Почему детали платежа можно опустить, а статус заказа и результат компенсации должны оставаться точными?
