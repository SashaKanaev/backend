# Модерация объявлений

Небольшой сервис на FastAPI. `POST /predict` принимает объявление и возвращает JSON `true`, если есть нарушение, или `false`, если нарушения нет. По условию нарушение есть только у неподтверждённого продавца без изображений.

Для запуска из папки проекта:

На Debian и Ubuntu для сборки зависимости `psycopg2`, которую устанавливает
`yandex-pgmigrate`, нужны пакеты `build-essential`, `libpq-dev` и `python3-dev`.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
docker compose up -d --wait
pgmigrate -d db -t latest migrate
fastapi dev
```

Документация откроется на http://127.0.0.1:8000/docs. Корневой `GET /` возвращает `{"message": "Hello World"}`.

Пример запроса:

```bash
curl -X POST http://127.0.0.1:8000/predict \
  -H 'Content-Type: application/json' \
  -d '{"seller_id":1,"is_verified_seller":false,"item_id":10,"name":"Велосипед","description":"Продам велосипед","category":2,"images_qty":0}'
```

Ответ: `true`.

Все семь полей обязательны. ID продавца, объявления и категории — положительные целые числа, количество изображений — неотрицательное целое. Название и описание не могут быть пустыми или состоять только из пробелов. Типы строгие: строка `"1"` не заменяет число, а `0` не заменяет boolean. Лишние поля запрещены.

Успешный запрос возвращает 200 и одно булево значение. Ошибки входных данных возвращают 400 с указанием полей. Неожиданные ошибки возвращают 500 без внутренних подробностей; сама ошибка записывается в лог.

Для объявления, уже сохранённого в PostgreSQL, достаточно передать его ID:

```bash
curl -X POST 'http://127.0.0.1:8000/simple_predict?item_id=10'
```

`POST /simple_predict` возвращает JSON `true` или `false`, код 400 для некорректного ID и код 404, если объявления нет. Данные объявления и продавца читаются одним SQL-запросом. URL подключения можно задать через `DATABASE_URL`.

Репозитории в `repository.py` создают пользователей и объявления. Правило модерации общее для обеих ручек и находится в `service.py`. Результаты /simple_predict и завершённых задач читаются через Redis. При промахе /simple_predict берёт данные из PostgreSQL и запускает модель, а /moderation_result читает готовый результат из БД. Pending не кэшируется.

После запуска PostgreSQL и миграции выполните `python -m pytest -q test_main.py test_simple_predict.py`. Интеграционные тесты создают данные через фикстуры и откатывают транзакцию после каждого прогона.

## Асинхронная модерация

Из корня проекта после установки пакетов и миграций

```bash
sh docker/redpanda/create_topics.sh
mkdir -p logs
fastapi dev --host 0.0.0.0
```

В двух других терминалах с активным окружением запустите отдельно `python -m jobs.outbox_relay` и `python -m jobs.moderation_worker`. Брокер по умолчанию localhost:9092, переопределяется через KAFKA_BOOTSTRAP_SERVERS. Консоль на http://localhost:8080.

```bash
curl -X POST http://localhost:8000/async_predict -H 'Content-Type: application/json' -d '{"item_id":1}'
curl http://localhost:8000/moderation_result/1
```

Во втором запросе подставьте task_id из первого. Для неизвестного ID будет 404. Статус сначала pending, потом completed или failed. Если брокер лёг, событие ждёт в outbox. Relay может отправить его ещё раз, поэтому воркер проверяет event_id. После трёх временных ошибок или одной постоянной сообщение уходит в moderation.requests.dlq. До подтверждения отправки и записи в БД offset не сдвигается.

Аудит синхронных ответов попадает в logs/predictions.jsonl через BackgroundTasks. Если сразу после ответа перезапустить API, запись может потеряться. Поэтому задачу модерации и событие сохраняем в одной транзакции до ответа.

На Linux для cron замените /opt/backend в jobs/crontab.example на путь к проекту и добавьте строки через crontab -e. Разовый запуск — `python -m jobs.moderation_monitor`. Загляните в logs/moderation_monitor.log, если очередь зависла.

Тесты из корня проекта — `pytest -m "not integration"` и `pytest -m integration`. Для второй команды нужна отдельная тестовая БД с миграциями. Kafka в тестах заменена моками.

## Redis

Для тестов интеграции поднимите также Redis. По умолчанию REDIS_URL=redis://127.0.0.1:6379/0. При промахе модель думает от 0,1 до 6 секунд. Повторный запрос в течение пяти минут обычно обходится без модели. При закрытии удаляются задачи и ключи в Redis.

```bash
curl -X POST http://localhost:8000/close -H 'Content-Type: application/json' -d '{"item_id":1}'
```
