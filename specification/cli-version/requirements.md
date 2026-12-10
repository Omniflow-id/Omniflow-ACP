# Versi binary acp-cli

## Tujuan

`acp-cli --version` menampilkan versi yang melekat pada binary yang sedang dijalankan. Untuk rilis GitHub, versi berasal dari tag yang digunakan workflow untuk membangun binary.

## Di luar scope

- Alias atau subcommand versi tambahan.
- Versi yang diumumkan oleh `mcp-serve`.
- Penerbitan rilis dan rollout instalasi.

## Aktor dan alur

1. Workflow GitHub Release menyematkan tag yang memicu build ke setiap binary rilis.
2. Pengguna menjalankan `acp-cli --version`. CLI mencetak satu baris versi ke stdout, dengan stderr kosong dan exit code 0.
3. Instalasi melalui `go install` membaca versi modul dari metadata Go di binary. Build dari checkout lokal tanpa versi yang disematkan menampilkan `dev`.
4. `acp-cli --help` dan alias bantuannya tetap memakai output dan exit code yang sudah berlaku.

## Contoh konkret

| Situasi | Output stdout |
|---|---|
| Binary dari workflow rilis yang dipicu tag `v0.2.2` | `v0.2.2` |
| Binary dari `go install ...@v0.2.2` | `v0.2.2` |
| Binary hasil `go build` lokal tanpa versi yang disematkan | `dev` |
| `acp-cli --help` | Usage yang saat ini ditampilkan |

## Aturan

`ACP-VERSION-001` sampai `ACP-VERSION-004` tercantum di [invariants.md](invariants.md).
