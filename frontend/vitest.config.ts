// vitest.config.ts — тесты фронтенда KILG (AUD-37 фаза 6).
// Окружение node: DOM-зависимости (localStorage) мокаются в тестах.
import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    environment: "node",
    include: ["src/**/*.test.ts"],
  },
});
