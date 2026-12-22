// types.ts — TypeScript-контракты API KILG (AUD-37).
// Зеркалируют фактические Go-структуры (internal/protocol):
// НЕ изобретаем поля — только подтверждённые контракты.

/** Статусы jobs (internal/protocol/events.go). */
export type JobStatus =
  | "queued"
  | "running"
  | "completed"
  | "failed"
  | "cancelled";

/** GET /v1/jobs, GET /v1/jobs/{id} — protocol.JobInfo. */
export interface JobInfo {
  id: string;
  object?: string;
  status: JobStatus | string;
  provider?: string;
  model?: string;
  sequence: number;
  created_at?: string;
  updated_at?: string;
  completed_at?: string;
  finish_reason?: string;
  error?: string;
  content?: string;
  reasoning?: string;
  tool_calls?: unknown[];
  usage?: unknown;
  reasoning_available: boolean;
}

/** GET /v1/jobs — {object:"list", data:[JobInfo]}. */
export interface JobsList {
  object: string;
  data: JobInfo[];
}

/** protocol.ModelInfo — GET /v1/models. */
export interface ModelInfo {
  id: string;
  object: string;
  created: number;
  owned_by: string;
  /** Провайдер модели (AUD-37; additive field). */
  provider?: string;
  /** Размер контекстного окна, токенов (0/отсутствует — неизвестен). */
  context_length?: number;
}

/** GET /v1/models. */
export interface ModelsList {
  object: string;
  data: ModelInfo[];
}

/** protocol.Event — SSE-события jobs (payload — произвольный JSON). */
export interface JobEvent {
  event_id?: string;
  request_id: string;
  sequence: number;
  type: string;
  provider?: string;
  model?: string;
  timestamp: string;
  payload: unknown;
}

/** GET /ui/api/session. */
export interface SessionResponse {
  authenticated: boolean;
  user?: string;
  expires_at?: string;
}

/** GET /health, GET /ready. */
export interface HealthResponse {
  status: string;
}

/** Ошибка API gateway: {error:{message,type,code}}. */
export interface ApiErrorBody {
  error?: { message?: string; type?: string; code?: number };
}
/** GET /ui/api/kafka — настройки + живой статус кластера (AUD-37). */
export interface KafkaInfoResponse {
  settings: {
    brokers: string[];
    topics: string[];
    consumer_group: string;
    worker_group: string;
    consumer_start: string;
    auto_create: boolean;
    partitions: number;
    replication: number;
    max_message_bytes: number;
    request_timeout: string;
    lag_interval: string;
    address_rewrite?: string;
    tls: {
      enabled: boolean;
      insecure: boolean;
      ca_file?: string;
      server_name?: string;
    };
    sasl: { enabled: boolean; note: string };
  };
  cluster: {
    brokers: Array<{ id: number; addr: string; connected: boolean }>;
    topics?: string[];
    broker_count: number;
    ha_status: "ok" | "degraded" | "unavailable";
    ha_reason?: string;
    checked_at: string;
    error?: string;
  };
}

/** GET/PUT /ui/api/settings — поле настройки (AUD-37). */
export interface SettingsField {
  key: string;
  label: string;
  group: string;
  type:
    | "string"
    | "password"
    | "int"
    | "bool"
    | "duration"
    | "enum"
    | "list"
    | "url"
    | "targets";
  default: string;
  enum?: string[];
  secret: boolean;
  editable: boolean;
  restart: boolean;
  hot: boolean;
  help?: string;
  /** Не-секрет: текущее значение. Секрет: всегда "". */
  value: string;
  /** Секрет: задано ли значение. */
  set?: boolean;
  /** Секрет: маскировка «•••last3». */
  masked?: string;
}

/** GET /ui/api/settings. */
export interface SettingsResponse {
  env_file: string;
  env_file_exists: boolean;
  fields: SettingsField[];
}

/** PUT /ui/api/settings — ответ. */
export interface SettingsSaveResponse {
  saved: string[];
  hot_applied: string[];
  restart_required: string[];
  skipped: string[];
  errors?: Record<string, string>;
  env_file: string;
}
