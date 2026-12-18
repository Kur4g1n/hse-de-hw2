# ДЗ2. Инкрементальная загрузка цен

ДЗ1 не выполнена. Для повторяемых запусков взял [CSV](sample_data) с ценами в рублях за январь–июнь 2026 года.
В журнале 60 товаров из шести категорий. К лету овощи дешевеют, мороженое дорожает. После скидок цены возвращаются к прежним значениям. События не меняются и не удаляются.

CSV → PostgreSQL `raw.prices` → dbt `ods.events` → `ods.history`

![Граф Airflow](evidence/dag.svg)

- `raw.prices` хранит одно событие на товар и дату. Все поля текстовые. Параметр `batch` выбирает CSV. Загрузчик сохраняет имя пакета и цену `price` только для новых ключей `(sku, effective_at)`.
- `ods.events` показывает те же события. Цена `price` имеет тип numeric, дата `valid_from` имеет тип date. Категория `category` (text) берётся из части SKU до первого подчёркивания. Ключ `(sku, valid_from)`.
- `ods.history` хранит версии цен по тому же ключу (SCD2). Цена действует с `valid_from` до `valid_to` (date), не включая последний день. У текущей версии `valid_to` равно NULL, а `is_current` (boolean) равно true. dbt пересчитывает историю только для товаров из пакета. Опоздавшие записи учитываются по дате события. Повтор цены не создаёт версию.

```sh
cp .env.example .env
docker-compose build
for batch in first second second late bad; do
  docker-compose run --rm -T airflow dags test prices -c "{\"batch\":\"$batch\"}"
done
docker-compose exec -T db psql -U postgres -c 'table raw.prices' -c 'table ods.events' -c 'select * from ods.history order by sku, valid_from'
```

Для запуска через [интерфейс Airflow](http://127.0.0.1:8080/dags/prices/grid) выполните `docker-compose up -d`. Логин `admin`, пароль покажет `docker-compose exec airflow cat standalone_admin_password.txt`. Включите `prices` и выберите Trigger DAG. Запуски `dags test` в интерфейсе не видны.

[Логи и SQL](evidence/runs.log) для пустой базы. Airflow проверяет артикул, дату и положительную целую цену, dbt проверяет интервалы и актуальность.

| Пакет | События | Версии | Уникальные ключи версий | Результат |
|---|---:|---:|---:|---|
| first | 60 | 60 | 60 | Начальные цены на 1 января |
| second | 644 | 597 | 597 | Чай подорожал со 100 до 120 рублей 10 января |
| second | 644 | 597 | 597 | Без изменений |
| late | 663 | 634 | 634 | 19 опоздавших событий. С 5 по 9 января чай стоил 110 рублей |
| bad | 663 | 634 | 634 | Цена -5. Ожидаемая ошибка в `validate` |
