# ДЗ № 5. DocVault на MinIO

[check.py](check.py) я оставил без изменений. При запуске `docker compose run --rm helper check all` у меня получилось [`PASS=31 FAIL=3 SKIP=1`](Скрины/13.png).

## Lifecycle

Для `COLD` пришлось поднять второй MinIO. Когда я указывал тот же сервер, `helper reset` зависал на «Запуск minio...». В итоге бакет `docvault-cold` создал на `s3-cold:9000`.

В [lifecycle.json](lifecycle.json) я настроил перенос файлов с тегом `type=converted` в `COLD` через сутки. [В выводе `mc ilm rule ls`](Скрины/9.png) видно, что правило включено. Самого переноса я не дожидался.

При этом `check.py` пишет `TransitionConverted: нет Transition`. Скрипт ищет поле `Transition`, а boto3 возвращает [список `Transitions`](https://docs.aws.amazon.com/boto3/latest/reference/services/s3/client/get_bucket_lifecycle_configuration.html). В ответе MinIO я нашёл нужное значение в `Transitions[0]["Days"]` — там стоит `1`.

## S3 Select

API вернул `200` и [сохранил отчёт в CSV](Скрины/12.png). Дальше оба запроса из задания, по владельцу и по типу файла, упали на `GROUP BY`. Версия MinIO из [compose.yaml](compose.yaml) в обоих случаях вернула `unexpected token "GROUP"`.

Чтобы проверить расчёты, я получил из CSV список владельцев и типов файлов, а потом для каждого значения выполнил отдельный запрос через S3 Select с `WHERE`.

```sql
-- У user-12345 получилось 4 файла
SELECT COUNT(*) AS total_files
FROM S3Object s WHERE s.owner = 'user-12345'

-- Общий размер оригиналов — 52 543 688 байт
SELECT SUM(CAST(size_bytes AS INT)) AS total_size
FROM S3Object s WHERE s.type = 'original'
```

Для сравнения я загрузил тот же CSV в SQLite и выполнил оба запроса из задания с `GROUP BY`. Результаты совпали по всем группам.

## Почему один SKIP

Версионирование я [проверил отдельно](Скрины/6.png) ещё до общего запуска. Тогда скрипт нашёл три версии `contract.pdf`, снял маркер удаления и убедился, что файл снова доступен. К моменту запуска `check all` маркера уже не было, поэтому скрипт пропустил повторное восстановление.
