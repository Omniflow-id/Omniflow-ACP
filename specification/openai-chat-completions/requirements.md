# OpenAI-compatible Chat Completions

## Tujuan

App yang memakai OpenAI SDK bisa mengatur `base_url=http://127.0.0.1:8787/v1` untuk meminta jawaban dari coding agent yang dijalankan oleh `acp-cli serve`, termasuk saat menampilkan jawaban secara streaming.

## Di luar scope

Responses API, embeddings, input gambar atau audio, tool calling OpenAI, structured output, pemilihan model internal agent, penyimpanan sesi lintas request, autentikasi baru, dan hosting publik.

## Aktor dan alur

1. Operator menjalankan `acp-cli serve` dari workspace yang boleh diakses agent.
2. Client dapat membaca `GET /v1/models` untuk melihat nama adapter yang terdaftar. Daftar ini tidak menjalankan probe ketersediaan agent.
3. Client mengirim `POST /v1/chat/completions` dengan nama adapter pada `model` dan percakapan teks pada `messages`. Server meneruskan satu prompt ke sesi ACP baru dan menutup sesi setelah selesai atau saat request dibatalkan.
4. Client menerima satu pilihan dalam format Chat Completions JSON, atau chunk Chat Completions lewat SSE ketika `stream=true`. Server memakai izin bawaan adapter. Permintaan persetujuan interaktif yang sampai ke ACP ditolak.

## Contoh konkret

| Input atau situasi | Hasil |
|---|---|
| `model: "codex"`, satu pesan `user`, `stream: false` | Satu respons `chat.completion` berisi teks agent dengan `finish_reason: "stop"` saat sukses. |
| `model: "opencode-acp"`, riwayat teks, `stream: true` | Client menerima chunk dengan peran `assistant`, delta teks sesuai urutan, chunk akhir dengan `finish_reason: "stop"`, lalu `data: [DONE]`. |
| `model` tidak terdaftar | HTTP 404 dengan objek `error` bergaya OpenAI dan kode `model_not_found`. |
| JSON rusak, `messages` kosong, atau request meminta fitur di luar scope seperti tool calling | HTTP 400 dengan objek `error` bergaya OpenAI sebelum agent dijalankan. |
| Agent gagal setelah streaming dimulai | SSE mengirim objek `error` tanpa chunk sukses akhir. |

## Aturan

Lihat [invariants.md](invariants.md). Kontrak JSON dan SSE mengacu pada [OpenAI Chat Completions](https://developers.openai.com/api/reference/resources/chat).

## Keputusan

- Nama adapter menjadi nilai `model`, misalnya `codex` atau `claude`, dan tampil di `GET /v1/models`.
- Workspace mengikuti direktori saat server dijalankan. Tiap request mengirim riwayat teksnya sendiri dan memakai sesi baru.
