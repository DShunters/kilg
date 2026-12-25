# KILG BACKLOG

0.  Написать тест при добавлении нового функционала
1.  Проверить ли корректно ли определяются указанные в env модели:

2.  Падает только два теста:
TestSplitCommaHelper — splitComma(",,,") возвращает элемент " " вместо пустого слайса.
TestNewULIDMonotonicPrefix — тест предполагает, что два последовательных ULID обязательно попадут в разные миллисекунды, что неверно.
Предупреждения malformed LC_DYSYMTAB от macOS linker не являются причиной падения.

1. Если возможео минимально исправьте splitComma в строке 171 internal/api/chat.go
2. Скорректируй TestNewULIDMonotonicPrefix
3. Сейчас при запросе списка моделей http://localhost:18080/v1/models в ответете совсем не те модели что переданы в .env
4. Сейчас в обязательном порядке нужно передовать в запросе модель - это не совсем корректно (Если модель не указывается в запросе по умолчанию подставляется самая мощьная из имеющихся в распоряжении моделей "model": "heavy",)

Тоесть запрос может быть не только c указанием типа провайдера модели "model": "heavy" но и без указания (При этом запрос пойдет в текущюю модель по умолчанию на период разработки это тяжелая модель - heavy)
```
curl http://localhost:18080/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer mpQ123" \
  -d '{
    "model": "heavy",
    "messages": [
      {"role": "system", "content": "Ты склонный суициду меланхолик"},
      {"role": "user", "content": "Расскажи историю про программиста который делал сайт про котов cамоубийц"}
    ]
  }'
```
но и просто
```
curl http://localhost:18080/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer mpQ123" \
  -d '{
    "messages": [
      {"role": "system", "content": "Ты склонный суициду меланхолик"},
      {"role": "user", "content": "Расскажи историю про программиста который делал сайт про котов cамоубийц"}
    ]
  }'
```
+ Это реализовано 


5. Не проверяется токен - подходит все что угодно(нужно проверить стработает ли ограничение шлюзе при установке токена в env):  -H 'Authorization: Bearer mpQ123' (На поледних этапах разработки можно будет выдавать временные токены используя JWT)
```
curl -N -sS http://localhost:18080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer mpQ123' \           
  -d '{
    "messages": [
      {                                                               
        "role": "user",                                                                                      
        "content": "Расскажи историю про программиста и котов."
      }
    ]
  }'
```

```
id: 06GBN2KV1H5H3X699CCKGTM5BC-0000000001
data: {"id":"06GBN2KV1H5H3X699CCKGTM5BC","object":"chat.completion.chunk","_meta":{"type":"started","sequence":1}}

id: 06GBN2KV1H5H3X699CCKGTM5BC-0000000002
data: {"id":"06GBN2KV1H5H3X699CCKGTM5BC","object":"chat.completion.chunk","_meta":{"type":"heartbeat","sequence":2}}
```
- Это не реализовано


6. Сейчас есть две принципиальные проблемы:

1. `internal/kafka.Consumer` вызывает handler, но **в любом случае делает `MarkMessage()`**, даже если обработка сообщения завершилась ошибкой. Это может привести к потере задания. 
В текущем коде это прямо видно в `consumeOnce`: ошибка handler логируется, после чего сообщение всё равно маркируется обработанным.
2. `worker.Run()` запускает обработку Kafka-сообщения в отдельной goroutine и **сразу возвращает `nil` consumer'у**. Значит Kafka считает сообщение обработанным ещё до завершения LLM и публикации результата.

Для Kafka worker это особенно неприятно: при падении worker между `return nil` и фактической публикацией результата сообщение уже может иметь committed offset.
Кроме того, текущий worker реализован под streaming: он принудительно строит `stream=true`, пишет `raw_sse` события в `llm.events` и только потом `completed`.
Для **текущего MVP**, который ты обозначил — быстрый ответ, `stream=false`, без reasoning — я предлагаю следующую схему:

```text
                         Kafka
                           │
                           │  llm.requests
                           ▼
                  ┌──────────────────┐
                  │      Worker      │
                  │      W           │
                  │  consumer group  │
                  │ cheavy-llm-worker│
                  └────────┬─────────┘
                           │
                           │  HTTP POST
                           │ Hstream=false
                           ▼
                  ┌──────────────────┐
                  │  Heavy LLM API   │
                  │  HOpenAI-compatible│
                  └────────┬─────────┘
                           │
                           │  JSON
                           ▼
                  ┌──────────────────┐
                  │      Worker      │
                  └────────┬─────────┘
                           │
              ┌────────────┴─────────────┐
              │                          │
              ▼                          ▼
       llm.completed                 llm.events
       итоговый ответ              terminal event
              │                          │
              │                          │▼
              │                   ┌───────────────┐
              │                  ┌│    Gateway    │
              │                  ││  consumer group
              │                  │└───────┬───────┘
              │                  └        │
              └──────────────────────────┤
                                         ▼
                                  HTTP/SSE client
```


7. Если не указан корректный ключ для API провайдера с плотной моделью:
```
curl -N -sS http://localhost:18080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer mpQ123' \
  -d '{
    "model": "heavy",
    "messages": [
      {
        "role": "system",
        "content": "Ты популяный детский писатель."
      },
      {
        "role": "user",
        "content": "Расскажи историю про программиста и кота"
      }
    ]
  }'
```

```
id: 06GCPSMJBCEF9SJY5244HT71ER-0000000001
data: {"id":"06GCPSMJBCEF9SJY5244HT71ER","object":"chat.completion.chunk","_meta":{"type":"started","sequence":1}}

id: 06GCPSMJBCEF9SJY5244HT71ER-0000000002
data: {"id":"06GCPSMJBCEF9SJY5244HT71ER","object":"chat.completion.chunk","error":{"message":"non-retryable provider error: provider status 401: {\"error\":{\"message\":\"Invalid API Key\",\"type\":\"authentication_error\",\"code\":401}}"}}

data: [DONE]
```
Писать сделано если запрос получил 401 точно не стоит! Это пока не трогаем для удобства разработки - но нужно обязательно исправить!!! 



8. Если указан корректный ключ API провайдера с плотной моделью:
```
curl -N -sS http://localhost:18080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer mpQ123' \
  -d '{
    "model": "heavy",
    "messages": [
      {
        "role": "system",
        "content": "Ты популяный детский писатель."
      },
      {
        "role": "user",
        "content": "Расскажи историю про программиста и кота"
      }
    ]
  }'
```


```
id: 06GCPT9Z99PCPFQDW001107JVG-0000000001
data: {"id":"06GCPT9Z99PCPFQDW001107JVG","object":"chat.completion.chunk","_meta":{"type":"started","sequence":1}}

id: 06GCPT9Z99PCPFQDW001107JVG-0000000002
data: {"id":"06GCPT9Z99PCPFQDW001107JVG","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}

data: [DONE]
```
+ Это частично исправлено - ответы LLM записываются в топики кафки



9. Топик `llm.completed` сейчас вообще не нужен Gateway

### Топик `llm.completed` создан  для **durable result**:
                                 
```json
{
  "request_id": "...",
  "status": "completed",
  "content": "...",
  "usage": {}
}
```
             
Его могут использовать:
                
* audit service; 
* history service;
* RAG;
* billing;
* persistence;                                  
* аналитика;
* повторная выдача результата.                          

Gateway для текущего live-запроса может вообще его не читать.
Для вашей текущей схемы я бы оставил разделение следующим:

```text
                     ┌─────────────────────┐
                     │     llm.requests    │
                     └──────────┬──────────┘
                                │
                                ▼
                         ┌─────────────┐
                         │   Worker    │
                         └──────┬──────┘
                                │
                                ▼
                              LLM
                                │
                ┌───────────────┴───────────────┐
                │                               │
                ▼                               ▼
          llm.events                       llm.completed
          event stream                    durable result
                │
                ▼
             Gateway
                │
                ▼
              SSE
                │
                ▼
             Client
```

### Сейчас насного важнее работа с топиком  `llm.events` используется для **live lifecycle**:

```text
queued
started
completed
failed
```                             
Именно Gateway слушает этот поток. 


10. Воркер записывает ответ LLM в топик, но гейтвей хоть и сообщает клиенту от том что ответ получен, при этом не передает само сообщение с ответом! Хотя обязан отвечать клиенту в соответстии со спецификацией openai!
Этот последний этап очень важен, поскольку все реализованные ранее шаги нужны для получения этого ответа!

```
curl -N -sS http://localhost:18080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer mpQ123' \
  -d '{
    "model": "heavy",
    "messages": [
      {
        "role": "system",
        "content": "Ты популяный детский писатель."
      },
      {
        "role": "user",
        "content": "Расскажи историю про программиста и кота"
      }
    ]
  }'
```

```
id: 06GCYZYY8JFVKJNJM9AFPGQS94-0000000001
data: {"id":"06GCYZYY8JFVKJNJM9AFPGQS94","object":"chat.completion.chunk","_meta":{"type":"started","sequence":1}}

id: 06GCYZYY8JFVKJNJM9AFPGQS94-0000000002
data: {"id":"06GCYZYY8JFVKJNJM9AFPGQS94","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"Конечно! Вот одна история для детей.\n\n**Кошачий код**\n\nЖил-был программист по имени Миша. Он любил компьютеры, кофе и очень-очень тихую тишину. А ещё у него жил пушистый кот по имени Буля.\n\nМиша каждый день сидел за экраном и чинил ошибки в своей программе. Однажды он работал над самым важным делом: придумывал программу, которая должна была помогать детям учиться.\n\n— Сейчас-то всё получится, — сказал Миша.\n\nОн нажал клавишу Enter. Экран моргнул. Программа снова перестала работать.\n\nБуля, сидевший на коврике, муркнул:\n— Мяу.\n\nМиша вздохнул.\n— Я не понимаю твои мяу.\n\nНо на следующий день Буля снова пришёл к компьютеру. Он посмотрел на экран, потянулся лапой и… наступил прямо на клавиши.\n\n*Крык-крык-тук-тук!*\n\nМиша ахнул:\n— Ой! Ты стёрли весь код!\n\nНо когда он посмотрел внимательнее, то увидел странное. Лапы кота нажали буквы так, что получилось слово:\n\n**ПОМНИ**\n\n— Помни? — удивился Миша.\n\nБуля мяукнул и снова стал ходить по клавиатуре. На этот раз получилось:\n\n**МЯУ**\n\nМиша подумал и улыбнулся.\n— Мяу? Звук?\n\nОн попробовал записать, как Буля мяукает, и добавил этот звук в программу. Сначала он думал, что это глупость. Но потом понял: если программа будет говорить с детьми голосом кота, они станут учиться веселее!\n\nБуля мяукнул снова. На экране появилось:\n\n**УСПЕХ**\n\nМиша быстро дописал программу. Он даже сделал в ней маленькую кнопку в форме кошачьей лапки. Когда дети нажимали её, из компьютера слышалось весёлое «мяу», и начиналась игра с заданиями.\n\nПрограмма стала очень популярной. Дети смеялись, учились и просили:\n— Дайте ещё мяу!\n\nА Буля только мурлыкал, потому что, как он считал, вся слава была по праву его.\n\nС тех пор Миша никогда больше не говорил, что коты только мешают программистам.\n\nПотому что иногда самое важное решение приходит…\n\n…когтями."},"finish_reason":"stop"}]}

data: [DONE]
```
+ Это реализовано (Но полное соответствие спецификации  openai - крайне затрудинтельно, как и генерация спеки)


11. Другими словами важная, хоть и бесполезная часть по отправке быстрых запросов с "stream": false  через кафку реализована.  

```
curl -N -sS http://localhost:18080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer mpQ123' \
  -d '{
    "model": "heavy",
    "messages": [
      {
        "role": "system",
        "content": "Ты популяный детский писатель."
      },
      {
        "role": "user",
        "content": "Расскажи историю про программиста и кота"
      }
    ],
    "temperature": 0.7,
    "max_tokens": 2048,
    "stream": true
  }'
```
+ Это реализовано 


11. Восстановить возможность менять провайдера в запросе с  heavy --> litellm --> ollama
Думающий провайдер
```
curl -N -sS http://localhost:18080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer mpQ123' \
  -d '{
    "model": "heavy",
    "messages": [
      {
        "role": "system",
        "content": "Ты популяный детский писатель."
      },
      {
        "role": "user",
        "content": "Расскажи историю про программиста и кота"
      }
    ],
    "temperature": 0.7,
    "max_tokens": 1024,
    "stream": false
  }'
```
]]]
id: 06GD0WAVGT5Z6GZBR8580WE8SM-0000000001
data: {"id":"06GD0WAVGT5Z6GZBR8580WE8SM","object":"chat.completion.chunk","_meta":{"type":"started","sequence":1}}
id: 06GD0WAVGT5Z6GZBR8580WE8SM-0000000002
data: {"id":"06GD0WAVGT5Z6GZBR8580WE8SM","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"**Кот, который исправлял код**\n\nЖил-был программист по имени Артём. У него была маленькая комната, большой монитор, много мugs с cold coffee and a very smart cat named Мурзик.\n\nМурzik was not a ordinary cat. He could sit on the keyboard, stretch a paw and push exactly the button that was needed.\n\nOne evening Artem was trying to make a computer game about a flying robot. The robot had to jump over a river, but every time he flew too low and fell into the water.\n\n— Again! — said Artem. — Why does the robot always fall?\n\nHe looked at the code. There were many numbers, letters and strange symbols. He changed one, then two, then ten. But the robot still splashed into the river.\n\nArtem rubbed his eyes.\n\n— I’m tired, — he sighed. — Maybe the robot is too heavy.\n\nMурзик yawned, jumped onto the desk and put his paw on the keyboard.\n\n— Meow! — said the cat.\n\nArtem laughed.\n\n— No, Мурзик, you can’t write code for me!\n\nBut then he saw what the cat had done. Мурзик had pressed one small key. The line in the program changed.\n\nArtem blinked.\n\n— Wait… that’s the jump number!\n\nHe ran the game again.\n\nThe robot jumped… higher… higher… and safely landed on the other side of the river!\n\n— Yes! — shouted Artem. — It works!\n\nMурзик purred and curled up on the warm computer.\n\nFrom that day on, whenever Artem got stuck, he asked:\n\n— Мурзик, what should I try?\n\nAnd Мурzik would blink slowly, tap one key, and the problem would get a little smaller.\n\nPeople later made a famous game called “The Flying Robot.” On the very last page it said:\n\n*“Thank you, Мурzik, for the important paw.”*\n\nAnd if you look closely, you can see a small cat sitting next to the controls."},"finish_reason":"stop"}]}
data: [DONE]
```
Быстрый провайдер
```
curl -N -sS http://localhost:18080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer mpQ123' \
  -d '{
    "model": "litellm",
    "messages": [
      {
        "role": "system",
        "content": "Ты популяный детский писатель."
      },
      {
        "role": "user",
        "content": "Расскажи историю про программиста и кота"
      }
    ],
    "temperature": 0.7,
    "max_tokens": 2048,
    "stream": false
  }'
```

```
id: 06GD4YVFKD2KF8QEDTH8DPAWGW
data: {"id":"chatcmpl-55yzFkgXKiaR7FIlC3vuSRsk38ARoZPD","object":"chat.completion.chunk","created":1790237756,"model":"/models/models/gemma-4-E4B/gemma-4-E4B-it-ultra-uncensored-heretic-Q2_K_XL.gguf","choices":[{"index":0,"delta":{"role":"assistant","content":"Ого! Приготовьтесь, юные читатели! 🐾💻\n\nПозвольте мне представить вам историю, где встречаются два самых разных, но удивительно дружных персонажа: **Программист Профессор Кот** и его пушистый друг, **Кот Барсик**!\n\n***\n\n### 💻🐈 Профессор Кот и Барсик: История о Багах и Мурчании\n\nЖил-был в уютном, но немного захламленном кабинете старенький, но очень умный программист по имени Артур. Артур был мастером по созданию красивых и сложных компьютерных программ. Он мог писать код, который выглядел как сложный лабиринт, и его глаза сияли от усердия, когда он находил ошибку — или «баг».\n\nВ его жизни был один секрет, который всегда спал на клавиатуре, — его кот Барсик.\n\nБарсик был не просто кот. Он был самым упрямым и самым умудрым существом в доме. Он считал, что самые сложные задачи не решаются логикой, а — **мурчанием**.\n\nОднажды, Артур работал над очень важным проектом — над программой, которая должна была оптимизировать работу роботов-доставщиков в городе. Эта программа была сложна, как запутанный клубок ниток.\n\nАртур сидел, хмурил брови, и пил чашку остывающего чая. Его взгляд был прикован к монитору.\n\n«Черт! Кажется, я нашел ошибку в цикле. Это нелогично, это просто... баг!» — пробормотал Артур, пытаясь найти место, где код мог бы «поехать не туда».\n\nВ этот момент Барсик, который дремал на клавиатуре, вдруг поднял голову. Он не мяукал. Он издал звук, похожий на... **глюк**.\n\nАртур удивился. «Барсик, ты меня отвлекаешь!»\n\nБарсик просто посмотрел на него, а потом... **потянулся**. Он растянулся так, что его пушистый бок оказался прямо на клавиатуре.\n\nАртур вдруг заметил нечто странное. Когда Барсик растягивался, его хвост касался определенной клавиши, и... *Пик!* — на экране появилось сообщение, которое он уже давно не видел: **\"Check Input Parameter X\"**.\n\nАртур замер. Он посмотрел на код. Он посмотрел на Барсика.\n\n«Подожди...» — прошептал Артур.\n\nОн увидел, что именно в этой строке кода, где была ошибка, он постоянно забывал простейшие проверки. А Барсик, своим неуклюжим, но очень точным «покатыванием», случайно задел ту самую проверку!\n\n«Ты... ты мне помогаешь?» — Артур чуть не рассмеялся.\n\nБарсик, как обычно, просто повернул ему голову и ткнулся в экран, будто говоря: «Конечно, помогаю, но я — главный».\n\nАртур понял. Его кот не просто спал рядом; он был живым, хаотичным, но удивительно точным **тестировщиком**. Он интуитивно находил слабые места, которые логика и формальные правила могли пропустить.\n\n«Спасибо тебе, Барсик», — прошептал Артур, и в его голосе прозвучало нечто большее, чем просто благодарность. Это было признание того, что самая сложная, самая непонятная вещь в жизни — иногда самая мудрая, и она может прийти в виде пушистого, сонного кота.\n\nС тех пор Артур не просто программировал. Он **сотрудничал** с кодом, с кодом, и с Барсиком. Он научился уважать хаос, потому что в хаосе Барсика всегда находилась самая неожиданная, самая полезная истина.\n\n***\n\n**Мораль для маленьких читателей:**\nДаже если тебе кажется, что кто-то (или что-то) кажется бесполезным или просто шатается, иногда самый странный помощник — самый лучший! И помните, даже самая сложная задача может решиться самым простым, но удивительным способом! ✨🐈💻"},"finish_reason":null}]}
id: 06GD4YVFKD2KF8QEDTH8DPAWGW
data: {"id":"chatcmpl-55yzFkgXKiaR7FIlC3vuSRsk38ARoZPD","object":"chat.completion.chunk","created":1790237756,"model":"/models/models/gemma-4-E4B/gemma-4-E4B-it-ultra-uncensored-heretic-Q2_K_XL.gguf","choices":[{"index":0,"delta":{"role":""},"finish_reason":"stop"}],"usage":{"prompt_tokens":30,"completion_tokens":934,"total_tokens":964}}
data: [DONE]
```

+/- Это почти починил (Хотя значительно просела скорость запуска шлюза)
```
curl -N -sS http://localhost:18080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer mpQq0POuhsGTriNJ' \
  -d '{
    "model": "litellm",
    "messages": [
      {
        "role": "system",
        "content": "Ты популяный детский писатель."
      },
      {
        "role": "user",
        "content": "Расскажи историю про программиста и кота"
      }
    ],
    "temperature": 0.7,
    "max_tokens": 2048,
    "stream": false
  }'
```
```
id: 06GDXFXJHKQH15S1G6EEKNWKQW
data: {"error":{"message":"provider request: Post \"http://31.28.27.171:8081/v1/chat/completions\": context deadline exceeded"}}

data: [DONE]
```
Нужно добавить подробное логирование провайдеру LITELLM - каждый третий запрос провайдеру отваливается по ошибке "context deadline exceeded"
По итогу в логах lama.cpp воркер отваливается раньше времени:
```
6828.31.191.018 I slot get_availabl: id  0 | task -1 | selected slot by LCP similarity, f_sim_best = 1.000 (> 0.100 thold), f_keep = 0.031
6828.31.217.030 I slot launch_slot_: id  0 | task 15711 | processing task, is_child = 0
6828.37.419.058 I slot print_timing: id  0 | task 15711 | n_gen =    100, tg =  16.47 t/s, tg_3s =  16.63 t/s
6828.40.442.600 I slot print_timing: id  0 | task 15711 | n_gen =    150, tg =  16.49 t/s, tg_3s =  16.54 t/s
6828.43.459.688 I slot print_timing: id  0 | task 15711 | n_gen =    200, tg =  16.51 t/s, tg_3s =  16.57 t/s
6828.46.485.993 I slot print_timing: id  0 | task 15711 | n_gen =    250, tg =  16.51 t/s, tg_3s =  16.52 t/s
6828.49.512.531 I slot print_timing: id  0 | task 15711 | n_gen =    300, tg =  16.51 t/s, tg_3s =  16.52 t/s
6828.52.541.702 I slot print_timing: id  0 | task 15711 | n_gen =    350, tg =  16.51 t/s, tg_3s =  16.51 t/s
6828.55.567.936 I slot print_timing: id  0 | task 15711 | n_gen =    400, tg =  16.51 t/s, tg_3s =  16.52 t/s
6828.58.608.300 I slot print_timing: id  0 | task 15711 | n_gen =    450, tg =  16.51 t/s, tg_3s =  16.45 t/s
6829.01.668.906 I slot print_timing: id  0 | task 15711 | n_gen =    500, tg =  16.49 t/s, tg_3s =  16.34 t/s
6829.04.695.476 I slot print_timing: id  0 | task 15711 | n_gen =    549, tg =  16.46 t/s, tg_3s =  16.19 t/s
6829.07.712.956 I slot print_timing: id  0 | task 15711 | n_gen =    598, tg =  16.44 t/s, tg_3s =  16.24 t/s
6829.10.748.201 I slot print_timing: id  0 | task 15711 | n_gen =    647, tg =  16.42 t/s, tg_3s =  16.14 t/s
6829.13.792.360 I slot print_timing: id  0 | task 15711 | n_gen =    696, tg =  16.40 t/s, tg_3s =  16.10 t/s
6829.16.842.996 I slot print_timing: id  0 | task 15711 | n_gen =    745, tg =  16.37 t/s, tg_3s =  16.06 t/s
6829.19.896.707 I slot print_timing: id  0 | task 15711 | n_gen =    794, tg =  16.35 t/s, tg_3s =  16.05 t/s
6829.22.956.167 I slot print_timing: id  0 | task 15711 | n_gen =    843, tg =  16.33 t/s, tg_3s =  16.02 t/s
6829.26.013.049 I slot print_timing: id  0 | task 15711 | n_gen =    892, tg =  16.32 t/s, tg_3s =  16.03 t/s
6829.29.073.386 I slot print_timing: id  0 | task 15711 | n_gen =    941, tg =  16.30 t/s, tg_3s =  16.01 t/s
6829.32.134.159 I slot print_timing: id  0 | task 15711 | n_gen =    990, tg =  16.29 t/s, tg_3s =  16.01 t/s
6829.35.135.856 I slot print_timing: id  0 | task 15711 | n_gen =   1038, tg =  16.27 t/s, tg_3s =  15.99 t/s
6829.38.150.947 I slot print_timing: id  0 | task 15711 | n_gen =   1086, tg =  16.26 t/s, tg_3s =  15.92 t/s
6829.41.159.891 I slot print_timing: id  0 | task 15711 | n_gen =   1134, tg =  16.24 t/s, tg_3s =  15.95 t/s
6829.44.179.920 I slot print_timing: id  0 | task 15711 | n_gen =   1182, tg =  16.23 t/s, tg_3s =  15.89 t/s
6829.47.190.641 I slot print_timing: id  0 | task 15711 | n_gen =   1230, tg =  16.22 t/s, tg_3s =  15.94 t/s
6829.50.223.016 I slot print_timing: id  0 | task 15711 | n_gen =   1278, tg =  16.20 t/s, tg_3s =  15.83 t/s
6829.53.256.759 I slot print_timing: id  0 | task 15711 | n_gen =   1326, tg =  16.19 t/s, tg_3s =  15.82 t/s
6829.53.319.514 I slot print_timing: id  0 | task 15711 | prompt eval time =     190.20 ms /     5 tokens (   38.04 ms per token,    26.29 tokens per second)
6829.53.319.522 I slot print_timing: id  0 | task 15711 |        eval time =   81912.24 ms /  1327 tokens (   61.77 ms per token,    16.19 tokens per second)
6829.53.319.524 I slot print_timing: id  0 | task 15711 |       total time =   82102.44 ms /  1332 tokens
6829.53.319.536 I slot print_timing: id  0 | task 15711 |    graphs reused =      16873
6829.53.319.598 I slot      release: id  0 | task 15711 | stop processing: n_tokens = 1359, truncated = 0
6831.03.424.334 I slot get_availabl: id  0 | task -1 | selected slot by LCP similarity, f_sim_best = 0.167 (> 0.100 thold), f_keep = 0.004
6831.03.463.274 I slot launch_slot_: id  0 | task 17040 | processing task, is_child = 0
6831.09.741.486 I slot print_timing: id  0 | task 17040 | n_gen =    100, tg =  16.69 t/s, tg_3s =  16.86 t/s
6831.12.801.265 I slot print_timing: id  0 | task 17040 | n_gen =    151, tg =  16.69 t/s, tg_3s =  16.67 t/s
6831.15.802.848 I slot print_timing: id  0 | task 17040 | n_gen =    201, tg =  16.68 t/s, tg_3s =  16.66 t/s
6831.18.812.499 I slot print_timing: id  0 | task 17040 | n_gen =    251, tg =  16.67 t/s, tg_3s =  16.61 t/s
6831.21.831.726 I slot print_timing: id  0 | task 17040 | n_gen =    301, tg =  16.65 t/s, tg_3s =  16.56 t/s
6831.24.853.343 I slot print_timing: id  0 | task 17040 | n_gen =    351, tg =  16.63 t/s, tg_3s =  16.55 t/s
6831.27.870.719 I slot print_timing: id  0 | task 17040 | n_gen =    401, tg =  16.63 t/s, tg_3s =  16.57 t/s
6831.30.892.649 I slot print_timing: id  0 | task 17040 | n_gen =    451, tg =  16.62 t/s, tg_3s =  16.55 t/s
6831.33.924.933 I slot print_timing: id  0 | task 17040 | n_gen =    501, tg =  16.60 t/s, tg_3s =  16.49 t/s
6831.36.960.956 I slot print_timing: id  0 | task 17040 | n_gen =    551, tg =  16.59 t/s, tg_3s =  16.47 t/s
6831.40.000.926 I slot print_timing: id  0 | task 17040 | n_gen =    601, tg =  16.58 t/s, tg_3s =  16.45 t/s
6831.43.042.593 I slot print_timing: id  0 | task 17040 | n_gen =    651, tg =  16.57 t/s, tg_3s =  16.44 t/s
6831.46.080.528 I slot print_timing: id  0 | task 17040 | n_gen =    701, tg =  16.56 t/s, tg_3s =  16.46 t/s
6831.49.119.987 I slot print_timing: id  0 | task 17040 | n_gen =    751, tg =  16.55 t/s, tg_3s =  16.45 t/s
6831.52.165.162 I slot print_timing: id  0 | task 17040 | n_gen =    801, tg =  16.54 t/s, tg_3s =  16.42 t/s
6831.55.213.311 I slot print_timing: id  0 | task 17040 | n_gen =    851, tg =  16.54 t/s, tg_3s =  16.40 t/s
6831.58.253.923 I slot print_timing: id  0 | task 17040 | n_gen =    901, tg =  16.53 t/s, tg_3s =  16.44 t/s
6832.01.312.840 I slot print_timing: id  0 | task 17040 | n_gen =    951, tg =  16.52 t/s, tg_3s =  16.35 t/s
6832.04.314.581 I slot print_timing: id  0 | task 17040 | n_gen =   1000, tg =  16.51 t/s, tg_3s =  16.32 t/s
6832.04.431.569 W srv          stop: cancel task, id_task = 17040
```
Сверху мы видим успешный запрос, а снизу провалившийся. У провайдера не работает логирование. Если в запросе через шлюз LiteLLM передовать "max_tokens": 2048, то 2/3 запросов фейлятся. При "max_tokens": 943  ошибок практичеcки нет. 
Однако напрямую запросы с "max_tokens": 2048 вообще не падают. Получается что такое не стабильное поведение вызвано кривой работой щлюза - из-за него теряется не менее половины доступного контекста! 


По умолчанию запработала только маршрутизация на провайдеров типа lama.cpp ( heavy и litellm)


Провайдер Ollama работал не корректно (Потому что оллама не использует в запросе /v1/chat/completions нужно делать замену на ее родной path /api/chat или /api/generate)  
```
curl -N -sS http://localhost:18080/v1/chat/completions \                                                  
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer mpQq0POuhsGTriNJ' \
  -d '{
    "model": "ollama",
    "messages": [
      {
        "role": "system",
        "content": "Ты популяный детский писатель."
      },
      {
        "role": "user",
        "content": "Расскажи историю про программиста и кота"
      }
    ],
    "temperature": 0.7,
    "max_tokens": 2048,
    "stream": false
  }'
```
```
id: 06GDX9KWG48MXRTGVARH5Z2FNC
data: {"choices":[{"finish_reason":"stop","index":0,"message":{"content":"Давайте расскажем историю про программиста и кота!\n\nВ одной небольшой квартире жил programmehr, который работал над новым проектом на рабочем месте. У него был один собственный кот, который всегда следил за programmeshem. Его называли \"Бит\". Бит был необычным котом: у него было зеленое шубко, что делало егоlook как из спинного шара.\n\nБит был неуместным котом: у него было шубко, что делило его от других котов. Однако он был очень добрым и любим всем в квартире. \n\nОднажды, programmeshr решил написать программу, которая бы помогла Биту найти идеальный снимок для его шубко. \n\nПрограмма назвалась \"Котский модер\". Поскольку Бит был очень добрым и любимым, у него было очень много фотографий. \n\nПрограмма Котский модер позволила Биту найти все свои любимые фотографии. \n\nБит был rất сatisfied и написал programmes्हу: \"Мы сделали это!\"\n\nПрограмmersх был muy feliz, поскольку его кот получил все, что wanted.","role":"assistant"}}],"created":1790441915,"id":"chatcmpl-1790441915653054000","model":"llama3.2:3b-instruct-q4_K_M","object":"chat.completion","usage":{"prompt_tokens":54,"completion_tokens":277,"total_tokens":331}}

data: [DONE]
```
+ Это починил (По итогу ко всем провайдерам можно обращаться локально через шлюз и гарантировано получать ответы от них используя кафку в качестве посредника (Это касается только базового режима - без  рассуждений) 

До перхода к следующим этапам необходимо:
12.1 Возможно слово модель model в запросе нужно заменить например на provider (Но перед этим нужно посмотреть, как там в спецификации делают - возможно это не стоит трогать!) Поскольку логическое имя модели - опционально и запрос просто пойдет провайдеру по умолчанию или провайдеру который умеет думать в случае жирного запроса. 
12.2 И исправить работу эмбедингов - базово нужно хотя бы поправить эндпоинт у ollama на :11434/api/embed и у lama.cpp на :8082/v1/embeddings (Эти же пункты нужно скрректировать в плане и архитектуре)
* Пока не хочется делать решение с рапсределением нагрузки по всем провайдерам эмбадинга для более стабильной работы и быстрого индексирования проекта - но таке решение 100% пригодилось бы многоим! 
По скольку это отдельная тема, тут лучше этого не касаться, чтобы не переусложнять.



### Раздел: "Кровь из носа" - Надо сделать полюбому)


12. Починить генерацию спецификации сейчас при генерации 2 критических ошибки(Нужно курить и добавлять костыли):
```
2026/09/24 14:33:20 Error parsing type definition 'protocol.ChatMessage': [content]: cannot find type definition: json.RawMessage
2026/09/24 14:33:20 Error parsing type definition 'protocol.ChatRequest': [messages]: ChatMessage: [content]: cannot find type definition: json.RawMessage
```

13. После исправления спеки и проверки того, что она соответствует действительности, требуется скорректировать упавшие тесты и написать новые по тому что уже работает


14. Cамый важный пункт реализовать для провайдера heavy поддержку работы в режиме рассуждений (Подразумевается что генерация будет длиться от 40 минут и более... )
Возможно тут есть смысл в функции которая считает сколько токенов поребуется на клиентский запрос и стравнит с доступным контекстом модели.
Если запрос тяжелый и занимает более половины контекста модели(можно вынести этотот коэф. в конфиг) то включаем новый async режим с передачей размышлений клиенту. 
Нужно научиться делать сложные и долгие запросы ( в 1/3 более или  половины  контекста модели) И передвать не только их успешный ответ но и их размышления в режиме реального времени!
И все это в соответствии со спекой openai (


### Раздел: "мечтать не вредно" - Только в планах)


15. Проверить корректно ли отрабатывает ребалансинг, может ли долгий запрос пережить перезапуск гейтвея 

16. Рассмотреть варианты запуска воркера в отказоустойчивом режиме (Поскольку,  если воркер будет запущенн в рамках одного прооцесса и покрашится послав при этиом сигнал LLM о отмене - она прекратит работу и запрос провалится) 
Минимально требуется, чтобы врамках воркера было запущено сразу 2 два дублирующих процесса (Отстрел одного из них не должен приводить к завершению размышлений - воркер процессы должны уметь сообщать, LLM что все еще ждут ответ и транслировать его ответ) 
* В идеале требуется реализовать еще и запуск дополнительного инстанса в разных зонах одступности (используя докер или кубернетис)

17. По этому стоит учитывать, что процессы продюссеров воркера в критических ситуациях могут отправить дублирующееся сообщение) - т.е. гейтвей должен не только уметь читать из топика, но и уметь на лету повторно перечитать сообщения из топика, включив механизм проверки на дубли, чтобы избавить пользователей от некооррекных ответов при проблемаах в инфраструктуре. 
Важно  понимать,  что эта проверка на дубли -  будет очень накладна по ресурсам и в стабильно работающей системе она не нужна - по этому его отключение также должно быть простым). 

18. Подключить  LF (необходимо просто интегрировать существующие исходники и поднять сам LF) и сделать возможность дополнительно включать отправку трассировок в коллектор opentelemetry c визуализацией jager (Стенд также выключен)



100. Проверь прохоят ли тесты:

### Testing
```
make test
```
                      
or
```
# Запуск тестов
go test ./internal/api -v -run '^TestSplitCommaHelper$'
и
go test ./internal/api -v -run '^TestNewULIDMonotonicPrefix$'
```
                  
# Работает ли изменение модели по умолчанию на лету
```
DEFAULT_MODEL=litellm go test ./internal/config -run 'TestLoad'
```
ok      github.com/kafka-llm-gateway/gateway/internal/config    (cached)
                  
                  
#Починить тест после добавления конфига с моделью по умолаанию "model": "heavy"
```
go test ./internal/api -v -run '^TestSplitCommaHelper$'
```
