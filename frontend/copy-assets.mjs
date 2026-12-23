// copy-assets.mjs — копирует не-TS ассеты SPA в internal/ui/static
// (tsc эмитит только JS). Часть цели build (AUD-37).
import { copyFileSync, mkdirSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const out = resolve(here, "../internal/ui/static");

mkdirSync(out, { recursive: true });

for (const asset of ["index.html", "styles.css", "KiLG.png"]) {
  copyFileSync(resolve(here, "src", asset), resolve(out, asset));
}

console.log("assets copied to", out);
