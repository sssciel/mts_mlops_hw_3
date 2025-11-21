# MLOps Домашнее задание 3 

Репозиторий, который включает в себя код третьего домашнего задания курса MLops МТС.

Хранение данных оптимизировано, соответствующие SQL скрипты присутствуют.

## Как запустить
0. Добавить файл train.csv в директорию или изменить volume в docker-compose
1. Запустить docker необходимые контейнеры:
```shell
docker compose up -d clickhouse zookeeper kafka kafka-setup akhq kafka-loader
```

2. Инициализировать БД в Clickhouse
```shell
docker exec -i clickhouse  clickhouse-client < clickhouse_init.sql   
```

3. Получить результаты через run_query сервис
```shell
docker compose run --rm fraud-query 
```

После этого в директории появится папка results с данными.