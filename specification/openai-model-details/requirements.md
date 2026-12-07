# Detail adapter di daftar model OpenAI

## Tujuan

Client yang memilih adapter lewat `GET /v1/models` bisa melihat transport, mode efektif server, mode yang didukung, dan status streaming chat tanpa menjalankan agent.

## Di luar scope

Pemeriksaan login atau ketersediaan, daftar model upstream, dan perubahan routing Chat Completions.

## Alur

- `GET /v1/models` tetap mengembalikan daftar ID adapter dalam format OpenAI.
- `GET /v1/models?details=true` menambahkan objek `omniflow` pada tiap model. Isinya `transport`, `mode`, `supported_modes`, dan `streaming`. `mode` mengikuti override per adapter atau default server. `streaming` mencerminkan kapabilitas streaming yang dideklarasikan adapter.
- Status instalasi atau konfigurasi tetap tersedia lewat `GET /v1/doctor?available_only=true`.

## Contoh

| Situasi | Hasil |
|---|---|
| `commandcode-acp` dikonfigurasi dengan override `chat` | Detail menunjukkan transport `acp-stdio`, mode `chat`, dan tiga mode tersedia. |
| Adapter CLI tanpa dukungan `chat` dan default server `temporary` | Detail menunjukkan mode `temporary` serta pilihan `agent` dan `temporary`. |
| Default server `chat` tetapi adapter tidak mendukungnya | Detail menunjukkan mode yang dikonfigurasi `chat` dan daftar mode yang benar-benar didukung, sehingga client bisa melihat ketidakcocokannya. |

## Aturan

Lihat [invariants.md](invariants.md).

## Keputusan

Metadata tambahan tersedia melalui `?details=true` agar client standar tetap menerima format OpenAI.
