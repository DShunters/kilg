// SPDX-License-Identifier: Apache-2.0

package kafka

// testconsts_test.go — общие константы тестов пакета kafka.

const (
	// eventsTopic, completedTopic, failedTopic, dlqTopic — имена
	// вспомогательных топиков из Topics (testTopic объявлен в
	// lag_test.go).
	eventsTopic    = "llm.events"
	completedTopic = "llm.completed"
	failedTopic    = "llm.failed"
	dlqTopic       = "llm.dlq"

	// badBrokerAddr — адрес, который не резолвится и не отвечает.
	badBrokerAddr = "not-a-valid-broker"

	// unusedBrokerAddr — синтаксически валидный адрес, который
	// фактически не диалится (тесты конфига и fake-клиентов).
	unusedBrokerAddr = "broker:9092"

	// badCAFile — путь к несуществующему CA-сертификату.
	badCAFile = "/nonexistent/ca.pem"

	// labelTopic, labelPartition — имена меток в gauge lag-экспортера.
	labelTopic     = "topic"
	labelPartition = "partition"
)
