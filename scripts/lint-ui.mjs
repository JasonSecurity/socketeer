import { readFile } from "node:fs/promises";
import { ESLint } from "eslint";

const files = ["index.html", "public.html"];
const globals = Object.fromEntries(
  [
    "AbortController",
    "Array",
    "clearTimeout",
    "console",
    "CSS",
    "Date",
    "devicePixelRatio",
    "document",
    "Error",
    "fetch",
    "FormData",
    "getComputedStyle",
    "Intl",
    "JSON",
    "localStorage",
    "location",
    "Map",
    "Math",
    "navigator",
    "Number",
    "Object",
    "Promise",
    "setInterval",
    "setTimeout",
    "String",
    "URLSearchParams",
    "window",
  ].map((name) => [name, "readonly"]),
);

const eslint = new ESLint({
  overrideConfigFile: true,
  overrideConfig: {
    languageOptions: {
      ecmaVersion: "latest",
      sourceType: "script",
      globals,
    },
    rules: {
      "no-undef": "error",
      "no-unreachable": "error",
      "no-constant-condition": "error",
    },
  },
});

let failed = false;
for (const file of files) {
  const html = await readFile(
    new URL(`../app/static/${file}`, import.meta.url),
    "utf8",
  );
  const match = html.match(/<script>([\s\S]*?)<\/script>/);

  if (!match) {
    throw new Error(`No inline dashboard script was found in ${file}`);
  }

  const [result] = await eslint.lintText(match[1], {
    filePath: `${file.replace(".html", "")}-inline.js`,
  });
  const formatter = await eslint.loadFormatter("stylish");
  const output = formatter.format([result]);

  if (output) {
    process.stdout.write(`\n${file}:\n${output}`);
  }
  if (result.errorCount > 0) {
    failed = true;
  }
}

if (failed) {
  process.exitCode = 1;
}
