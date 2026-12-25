# Vendored web assets (offline console)

- CodeMirror 5.65.16 (MIT, see codemirror/LICENSE) from cdnjs.
- Tailwind Play CDN build (MIT, see tailwind/LICENSE) from cdn.tailwindcss.com,
  vendored 2026-12-25 so the console works air-gapped. It generates utility
  CSS in-browser from classes present in the HTML/JS.

No external requests are made by the console.
