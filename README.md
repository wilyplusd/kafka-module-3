# Message Processor

Простой processor для Apache Kafka на Go с использованием Goka.

## Описание

Processor обрабатывает сообщения из топика `messages`:
- Проверяет, не заблокирован ли пользователь
- Проверяет сообщение на запрещенные слова (spam, scam, banned)
- Пропускает валидные сообщения в топик `filtered_messages`
- Блокирует пользователей с запрещенными словами в топик `blocked_users`

## Топики Kafka

- `messages` - входящие сообщения
- `filtered_messages` - отфильтрованные сообщения
- `blocked_users` - заблокированные пользователи (group table)

## Запуск

### 1. Запуск Kafka

```bash
docker-compose up -d
```

### 2. Создание топиков

```bash
docker exec -it kafka1 /opt/kafka/bin/kafka-topics.sh --create \
  --bootstrap-server localhost:9092 \
  --topic messages \
  --partitions 3 \
  --replication-factor 3

docker exec -it kafka1 /opt/kafka/bin/kafka-topics.sh --create \
  --bootstrap-server localhost:9092 \
  --topic filtered_messages \
  --partitions 3 \
  --replication-factor 3

docker exec -it kafka1 /opt/kafka/bin/kafka-topics.sh --create \
  --bootstrap-server localhost:9092 \
  --topic blocked_users \
  --partitions 3 \
  --replication-factor 3
```

### 3. Запуск Processor

```bash
go run ./cmd/processor
```

### 4. Запуск Emitter (опционально)

```bash
go run ./cmd/emitter
```

### 5. Проверка

Посмотреть сообщения в топике:
```bash
docker exec -it kafka1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic filtered_messages \
  --from-beginning
```

## Зависимости

- Go 1.25+
- Apache Kafka
- Goka v1.1.16
