Да, здесь лучше сделать минимальную корректировку функции. Для парсинга заголовка `Prefer` пустые элементы не имеют смысла, поэтому `splitComma(",,,")` логичнее возвращать как пустой список, а не как список пустых строк. В текущей функции пустые элементы появляются из-за `append` при каждой запятой; это обычное поведение разделения строк. [go](https://go.dev/src/strings/strings.go?s=17489:17516)

## Что проверяет текущий тест
```
go test ./internal/api -v -run '^TestSplitCommaHelper$'
```
```
=== RUN   TestSplitCommaHelper
=== RUN   TestSplitCommaHelper/multiple_values
=== RUN   TestSplitCommaHelper/single_value
=== RUN   TestSplitCommaHelper/values_with_spaces
=== RUN   TestSplitCommaHelper/empty_input
=== RUN   TestSplitCommaHelper/only_commas
--- PASS: TestSplitCommaHelper (0.00s)
    --- PASS: TestSplitCommaHelper/multiple_values (0.00s)
    --- PASS: TestSplitCommaHelper/single_value (0.00s)
    --- PASS: TestSplitCommaHelper/values_with_spaces (0.00s)
    --- PASS: TestSplitCommaHelper/empty_input (0.00s)
    --- PASS: TestSplitCommaHelper/only_commas (0.00s)
PASS
ok  	github.com/kafka-llm-gateway/gateway/internal/api	1.131s
```


Тест проверяет четыре свойства `splitComma`:

- разбивает строку по запятым;
- удаляет пробелы вокруг значений;
- сохраняет непустые значения;
- определяет поведение на пустом вводе и последовательных запятых.

Например:

```go
splitComma("a, b, c")
```

должен вернуть:

```go
[]string{"a", "b", "c"}
```

А последний случай фиксирует контракт функции:

```go
splitComma(",,,")
```

Сейчас фактический результат:

```go
[]string{"", "", ""}
```

Но для использования в `Prefer` обычно нужен результат:

```go
[]string{}
```

То есть тест правильно обнаружил нежелательное поведение, а не просто «неправильное ожидание».

## Минимальное исправление функции

Не нужно переписывать функцию. Достаточно не добавлять пустое значение:

```go
func splitComma(s string) []string {
	var out []string
	cur := ""

	appendCurrent := func() {
		value := trimSpace(cur)
		if value != "" {
			out = append(out, value)
		}
	}

	for _, c := range s {
		if c == ',' {
			appendCurrent()
			cur = ""
			continue
		}

		cur += string(c)
	}

	appendCurrent()

	return out
}
```

Изменение минимальное по смыслу:

```diff
 func splitComma(s string) []string {
 	var out []string
 	cur := ""

+	appendCurrent := func() {
+		value := trimSpace(cur)
+		if value != "" {
+			out = append(out, value)
+		}
+	}

 	for _, c := range s {
 		if c == ',' {
-			out = append(out, trimSpace(cur))
+			appendCurrent()
 			cur = ""
 			continue
 		}
 		cur += string(c)
 	}

-	if cur != "" {
-		out = append(out, trimSpace(cur))
-	}
+	appendCurrent()

 	return out
 }
```

## Тест после исправления

Оставь ожидаемое значение таким:

```go
{
	name:  "only commas",
	input: ",,,",
	want:  []string{},
},
```

Полный тест:

```go
func TestSplitCommaHelper(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  []string
	}{
		{
			name:  "multiple values",
			input: "a,b,c",
			want:  []string{"a", "b", "c"},
		},
		{
			name:  "single value",
			input: "respond-async",
			want:  []string{"respond-async"},
		},
		{
			name:  "values with spaces",
			input: "a, b, c",
			want:  []string{"a", "b", "c"},
		},
		{
			name:  "empty input",
			input: "",
			want:  []string{},
		},
		{
			name:  "only commas",
			input: ",,,",
			want:  []string{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := splitComma(tt.input)

			if len(got) != len(tt.want) {
				t.Fatalf(
					"splitComma(%q) = %q, want %q",
					tt.input,
					got,
					tt.want,
				)
			}

			for i := range got {
				if got[i] != tt.want[i] {
					t.Errorf(
						"splitComma(%q)[%d] = %q, want %q",
						tt.input,
						i,
						got[i],
						tt.want[i],
					)
				}
			}
		})
	}
}
```

Проверка:

```bash
gofmt -w internal/api/chat.go internal/api/server_test.go
go test ./internal/api -v -run '^TestSplitCommaHelper$'
```

Можно также добавить кейс с пустыми элементами между реальными значениями:

```go
{
	name:  "empty values are ignored",
	input: "a,, b, ,c",
	want:  []string{"a", "b", "c"},
},
```

Это явно зафиксирует выбранный контракт функции.
