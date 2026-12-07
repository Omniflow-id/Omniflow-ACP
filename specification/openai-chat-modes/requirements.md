# Mode adapter di Chat Completions

## Tujuan

`POST /v1/chat/completions` mendukung konfigurasi mode untuk semua adapter. Operator dapat memilih apakah agent memakai workspace server, bekerja dari direktori sementara, atau menjawab sebagai model chat tanpa konteks agent dan tool.

## Di luar scope

Perubahan pada endpoint sesi ACP, konfigurasi pribadi CLI milik pengguna, autentikasi provider, perhitungan usage dari backend, dan sandbox OS.

## Aktor dan alur

1. Operator memilih default dengan `--openai-mode` dan menambahkan override per adapter dengan `--openai-adapter-mode <adapter>=<mode>`. Client memilih adapter seperti biasa lewat `model`.
2. Mode `agent` memakai workspace dan perilaku saat ini. Mode `temporary` membuat workspace kosong yang unik di luar repo untuk setiap request pada semua adapter. Agent masih dapat memakai prompt, tool, dan memory user bawaannya. Workspace sementara tidak membatasi akses file di tingkat OS.
3. Mode `chat` memakai workspace sementara dan hanya dapat dijalankan pada adapter yang terbukti bisa mengganti system prompt, menghilangkan konteks dan memory agent, dan menonaktifkan tool. Target pertama adalah `commandcode-acp` serta adapter HTTP OpenAI dan Anthropic. Adapter yang belum bisa memenuhi kontrak ini mengembalikan error sebelum menjalankan agent.
4. Mode `chat` meneruskan pesan `system` dan `developer` sebagai instruksi sistem. Jika tidak ada keduanya, pakai `You are a helpful assistant.` Pesan user dan assistant mempertahankan peran dan urutan. Slash command diperlakukan sebagai teks.
5. Direktori sementara dibersihkan setelah agent selesai atau ditutup, termasuk saat error atau client putus. JSON dan SSE memakai usage backend.

## Contoh konkret

| Input atau situasi | Hasil |
|---|---|
| `--openai-mode temporary --openai-adapter-mode commandcode-acp=chat` | Adapter lain mendapat workspace kosong. Command Code juga mendapat system prompt minimal dan tool dimatikan. |
| `commandcode-acp` dalam mode `chat`, satu pesan `bilang ok` | Jawaban teks lewat ACP. Ukur `prompt_tokens` dengan model upstream, prompt, dan host yang sama. |
| Mode `chat` dengan pesan `system` dan pesan user yang dimulai dengan `/model` | Instruksi sistem sampai ke upstream, dan `/model` sampai sebagai teks percakapan. |
| Adapter belum mendukung mode `chat` | Request mendapat error sebelum proses agent dimulai. |
| Route sesi ACP asli | Workspace dan perilaku agent mengikuti kontrak yang sudah ada. |

## Baseline

Di Atlas, Command Code 1.95.0, build ACP `82abf6b`, dari workspace repo, satu pesan `bilang ok` menghasilkan HTTP 200 dengan 20.454 `prompt_tokens` dan 28 `completion_tokens`. Pengukuran berpasangan memakai model `deepseek/deepseek-v4.1-flash` mengembalikan 20.583 `prompt_tokens` dalam mode `agent` dan 39 dalam mode `chat`. Kedua angka berasal dari usage backend.

## Aturan

Lihat [invariants.md](invariants.md).

## Keputusan

- Default server adalah `agent`. Operator bisa memilih `temporary` untuk semua adapter sekaligus dan mengaktifkan `chat` per adapter.
- Pertahankan transport `cmd acp` dan gunakan mod per proses untuk mode `chat` Command Code. Verifikasi pada request upstream bahwa penggantian system prompt dan filter tool benar-benar aktif. Command Code mendokumentasikan kedua kontrol ini di [Mods](https://commandcode.ai/docs/mods).
