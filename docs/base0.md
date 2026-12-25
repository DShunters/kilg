# SETUP

## GIT 

```
git log --format='%s' origin/master..HEAD
```

## BUILD
```
go build -o bin/worker ./cmd/worker && go build -o bin/gateway ./cmd/gateway
```

### Testing
```
make test
```

or
```
# Запуск тестов 
go test ./cmd -v -run TestSplitCommaHelper
go test ./cmd -v -run TestNewULIDMonotonicPrefix
```


## KILL
```
pkill -f 'bin/worker$' 2>/dev/null

pkill -f 'bin/gateway$' 2>/dev/null
```
## ENV WRK
export KAFKA_BROKERS=31.28.27.171:9092 KAFKA_ADDRESS_REWRITE=31.28.27.171:9093=31.28.27.171:9092 KAFKA_CONSUMER_START=earliest WORKER_HTTP_ADDR=:18081 LOG_LEVEL=debug

```
nohup ./bin/worker > /tmp/llmtest/worker.log 2>&1 
```

tail -8 /tmp/llmtest/worker.log

## ENV GW
export KAFKA_BROKERS=31.28.27.171:9092 KAFKA_ADDRESS_REWRITE=31.28.27.171:9093=31.28.27.171:9092 KAFKA_CONSUMER_START=earliest HTTP_ADDR=:18080 LOG_LEVEL=info OPENAI_BASE_URL=http://localhost:19090/v1 OPENAI_MODEL=mock-model

```
nohup ./bin/gateway > /tmp/llmtest/gateway.log 2>&1 
```
tail -f /tmp/llmtest/gateway.log

curl -s -H \"Last-Event-ID: 06G8TP5KZ6SBK59DC50F5HAWDR-0000000007\" http://localhost:18080/v1/jobs/06G8TP5KZ6SBK59DC50F5HAWDR/events"})



## MODELS

http://localhost:18080/v1/models

{"object":"list","data":[{"id":"heavy","object":"model","created":1789081985,"owned_by":"gateway"},{"id":"mock-model","object":"model","created":1789081985,"owned_by":"gateway"},{"id":"litellm","object":"model","created":1789081985,"owned_by":"gateway"},{"id":"gemma-4-E4B-it-GGUF","object":"model","created":1789081985,"owned_by":"gateway"},{"id":"ollama","object":"model","created":1789081985,"owned_by":"gateway"},{"id":"llama3.2:3b-instruct-q4_K_M","object":"model","created":1789081985,"owned_by":"gateway"}]}


## JOBS

http://localhost:18080/v1/jobs/06G8TP5KZ6SBK59DC50F5HAWDR/events


## PROBE

http://192.168.0.221:18081/health


curl -s http://localhost:18080/health
{"status":"ok"}

curl -s http://localhost:18080/ready 
{"status":"ready"}

curl -s http://localhost:18080/v1/models

{"object":"list","data":[{"id":"heavy","object":"model","created":1789770992,"owned_by":"gateway"},
{"id":"mock-model","object":"model","created":1789770992,"owned_by":"gateway"},
{"id":"litellm","object":"model","created":1789770992,"owned_by":"gateway"},
{"id":"gemma-4-E4B-it-GGUF","object":"model","created":1789770992,"owned_by":"gateway"},
{"id":"ollama","object":"model","created":1789770992,"owned_by":"gateway"},
{"id":"llama3.2:3b-instruct-q4_K_M","object":"model","created":1789770992,"owned_by":"gateway"}]}


#ПЛОТНЫЙ (Напрямую)
```
curl https://50.tk1tez.online/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer mpQq0POuhsGTriNJ" \
  -d '{
    "messages": [
      {"role": "system", "content": "Ты склонный суициду меланхолик"},
      {"role": "user", "content": "Расскажи историю про программиста который делал сайт про котов"}
    ]
  }'
```


#ПЛОТНЫЙ (Через KILG не работает!!!)
```
curl http://localhost:18080/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer mpQq0POuhsGTriNJ" \
  -d '{
    "messages": [
      {"role": "system", "content": "Ты склонный суициду меланхолик"},
      {"role": "user", "content": "Расскажи историю про программиста который делал сайт про котов"}
    ]
  }'
```

```
time curl -s -N -X POST http://localhost:18080/v1/chat/completions -H \"Content-Type: application/json\" -d '{\"model\":\"heavy\",\"messages\":[{\"role\":\"user\",\"content\":\"x\"}],\"stream\":true}' --max-time 10 2>&1 | head -3"})
```

# API KILG

```
curl -s -N -X POST http://localhost:18080/v1/chat/completions -H "Content-Type: application/json" -d '{"model":"heavy","messages":[{"role":"user","content":"x"}],"stream":true}' --max-time 10 
```

```
id: 06GBDJJAXEB5W5RFDHT4Q99N1C-0000000001
data: {"id":"06GBDJJAXEB5W5RFDHT4Q99N1C","object":"chat.completion.chunk","_meta":{"type":"started","sequence":1}}
```



# KAFKA UI

https://kafka.sytes.ru/ui/clusters/local-cluster/all-topics?perPage=25


# KAFKA
```
kafkacat -L -b 31.28.27.171:9092
``

```
Metadata for all topics (from broker -1: 31.28.27.171:9092/bootstrap):
 1 brokers:
  broker 1 at 31.28.27.171:9093
 7 topics:
  topic "llm.completed" with 3 partitions:
    partition 0, leader 1, replicas: 1, isrs: 1
    partition 1, leader 1, replicas: 1, isrs: 1
    partition 2, leader 1, replicas: 1, isrs: 1
  topic "llm.failed" with 3 partitions:
    partition 0, leader 1, replicas: 1, isrs: 1
    partition 1, leader 1, replicas: 1, isrs: 1
    partition 2, leader 1, replicas: 1, isrs: 1
  topic "llm.gateway.selftest" with 1 partitions:
    partition 0, leader 1, replicas: 1, isrs: 1
  topic "llm.requests" with 3 partitions:
    partition 0, leader 1, replicas: 1, isrs: 1
    partition 1, leader 1, replicas: 1, isrs: 1
    partition 2, leader 1, replicas: 1, isrs: 1
  topic "llm.dlq" with 3 partitions:
    partition 0, leader 1, replicas: 1, isrs: 1
    partition 1, leader 1, replicas: 1, isrs: 1
    partition 2, leader 1, replicas: 1, isrs: 1
  topic "llm.events" with 3 partitions:
    partition 0, leader 1, replicas: 1, isrs: 1
    partition 1, leader 1, replicas: 1, isrs: 1
    partition 2, leader 1, replicas: 1, isrs: 1
  topic "__consumer_offsets" with 50 partitions:
    partition 0, leader 1, replicas: 1, isrs: 1
    partition 1, leader 1, replicas: 1, isrs: 1
    partition 2, leader 1, replicas: 1, isrs: 1
    partition 3, leader 1, replicas: 1, isrs: 1
    partition 4, leader 1, replicas: 1, isrs: 1
    partition 5, leader 1, replicas: 1, isrs: 1
    partition 6, leader 1, replicas: 1, isrs: 1
```
