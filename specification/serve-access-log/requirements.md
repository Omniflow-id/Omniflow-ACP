# Access log untuk acp-cli serve

## Tujuan

Operator dapat melihat satu baris log per request HTTP dan jumlah token dari request chat yang selesai. Log bisa dibaca di terminal atau disimpan lewat pengalihan stderr.

## Di luar scope

Penyimpanan dan rotasi file log, log event internal agent, perubahan respons HTTP atau SSE, dan pencatatan isi percakapan.

## Alur

1. Operator menjalankan `acp-cli serve --access-log`. Opsi ini menulis JSON Lines ke stderr dan default-nya mati.
2. Gateway mencatat metode, pola route terdaftar, status HTTP, dan `duration_ms` ketika handler selesai. Path dinamis, query string, header, prompt, respons, serta credential tidak dicatat.
3. Untuk Chat Completions, log menambahkan ID adapter terdaftar dan mode efektif jika sudah diketahui, serta `outcome` untuk membedakan `completed`, `error`, dan `canceled`. Jumlah `prompt_tokens`, `completion_tokens`, dan `total_tokens` dicatat jika backend menyediakan usage, termasuk pada SSE saat client tidak meminta usage di respons.

## Contoh konkret

| Request | Log |
|---|---|
| `GET /v1/models?details=true` | Satu baris dengan route `/v1/models` dan status 200. |
| Chat JSON selesai dan backend memberi usage | Satu baris dengan status 200, mode, `outcome: "completed"`, dan token. |
| SSE sudah mulai lalu agent error atau client putus | HTTP tetap tercatat 200, dengan `outcome: "error"` atau `"canceled"` sesuai kejadian. |
| Chat gagal validasi atau route tidak dikenal | Satu baris status 4xx. Route yang tidak cocok tidak mencatat path asli. |

## Aturan

Lihat [invariants.md](invariants.md).

## Keputusan

Gunakan JSON Lines ke stderr, dengan satu baris setelah tiap request selesai dan tanpa data request mentah.
