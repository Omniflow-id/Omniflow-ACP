# Omniflow-ACP (v1.0)

## Tujuan
Membangun repository `Omniflow-ACP` (`github.com/Omniflow-id/Omniflow-ACP`) sebagai reference implementation, shared Go package (`pkg/acp` dan `pkg/adapters`), dan thin CLI testing harness (`cmd/acp-cli`) untuk menyatukan komunikasi aplikasi ekosistem Omniflow dengan berbagai AI coding agent CLI (`agy`, `codex`, `claude`, `opencode`, `pi`, `omp`, `dsh`) melalui satu kontrak protokol Go yang seragam.

## Di luar scope
- Membangun ulang agent reasoning loop, manajemen memori internal, atau eksekusi tool milik masing-masing AI agent (tetap ditangani oleh tool native-nya).
- GUI atau Web Dashboard.
- SDK untuk bahasa selain Go pada fase v1.0.
- Transport Zed ACP JSON-RPC stdio (`agy acp`, `opencode acp`) pada v1.0 — seluruh adapter v1.0 memakai mode CLI non-interaktif (NDJSON/JSON stream bila didukung, fallback text).
- Server HTTP/gRPC jarak jauh atau daemon orchestrator (komunikasi dilakukan langsung in-process lewat Go package atau lokal lewat `acp-cli`).
- Menyimpan atau mengelola API key / kredensial agent (tetap memakai environment/config native masing-masing tool).

## Keputusan arsitektur yang disetujui
- **Lingkup pengerjaan:** Phase 1–3 bertahap (`pkg/acp` + `mock` + `acp-cli`, lalu seluruh 7 adapter `claude`, `codex`, `opencode`, `agy`, `pi`, `omp`, `dsh`, serta `examples/` dan `docs/`).
- **Visibilitas adapter:** Paket exportable di `pkg/adapters` dengan `adapters.DefaultRegistry()` agar aplikasi Go Omniflow lain dapat langsung meng-import dan memakai adapter bawaan.
- **Transport v1.0:** Mode CLI non-interaktif (JSON/NDJSON stream bila didukung, fallback text) untuk semua adapter.
- **Permission mode (hybrid):** Default aman (tanpa bypass permission). `acp.Request` menyediakan field opsional `PermissionMode` (`""`/`default`, `plan`, `auto`). Pada `acp-cli`, flag `--yolo` mengaktifkan `PermissionModeAuto` (non-interactive auto-approve); tanpa `--yolo`, adapter berjalan dalam mode default aman.

## Aktor dan alur
1. **Aplikasi Go di ekosistem Omniflow (Internal Developer)**
   - Meng-import `pkg/acp` dan `pkg/adapters`.
   - Memilih adapter berdasarkan nama melalui `Registry` (mis. `"claude"`, `"codex"`, `"opencode"`, `"agy"`, `"pi"`, `"omp"`, `"dsh"`, `"mock"`).
   - Memeriksa `Capabilities()` adapter jika butuh fitur tertentu (streaming, session resume, structured output, tool approval).
   - Memanggil `InitSession(ctx, opts)` → `SendPrompt(ctx, session, req)` → membaca stream `<-chan Event` sampai selesai atau `Cancel(ctx, sessionID)` → `CloseSession(ctx, sessionID)`.
2. **Operator / Developer via `acp-cli`**
   - `acp-cli doctor [--json]`: mengecek ketersediaan binary dan status kesiapan dasar untuk tiap adapter terdaftar.
   - `acp-cli adapters [--json]`: menampilkan daftar adapter terdaftar dan matriks kapabilitasnya.
   - `acp-cli run --adapter <name> [--cwd <dir>] [--model <m>] [--timeout <dur>] [--session <id>] [--yolo] [--json] "<prompt>"`: menjalankan satu prompt ke adapter target dan menampilkan stream output secara real-time (atau NDJSON jika `--json`).
   - `acp-cli inspect --adapter <name> [--cwd <dir>] [--model <m>] [--timeout <dur>] [--session <id>] [--yolo] "<prompt>"`: menampilkan raw payload JSON request dan setiap `acp.Event` yang keluar-masuk untuk debugging.

## Contoh konkret
| Input / situasi | Hasil yang diharapkan |
|---|---|
| `acp-cli adapters` | Tabel berisi nama adapter (`agy`, `claude`, `codex`, `dsh`, `mock`, `omp`, `opencode`, `pi`) beserta kolom kapabilitas (`Streaming`, `SessionResume`, `ToolApproval`, `StructuredOutput`). |
| `acp-cli adapters --json` | JSON valid berisi array adapter dan struct `Capabilities` masing-masing. |
| `acp-cli doctor` saat binary `claude` ada di `PATH`, binary `foo` tidak ada | `claude` dilaporkan `available` (dengan path & versi bila tersedia); binary yang hilang dilaporkan `unavailable` dengan error `ErrAdapterUnavailable`, exit code tetap informatif tanpa panic. |
| `acp-cli run --adapter mock "halo"` | Mengalirkan event `message.delta` secara bertahap dan ditutup tepat satu event `session.completed`, exit code `0`. |
| `acp-cli run --adapter claude --yolo "halo"` | Mengirim `PermissionMode: PermissionModeAuto` ke adapter `claude` sehingga adapter meneruskan flag bypass permission yang sesuai. |
| `acp-cli run --adapter mock --timeout 50ms "slow"` | Context dibatalkan, proses anak (jika ada) dihentikan bersih tanpa zombie, event/error dipetakan ke `ErrTimeout`, exit code non-zero. |
| `acp-cli run --adapter unknown "halo"` | Mengembalikan `ErrAdapterUnavailable` dengan pesan jelas, exit code non-zero. |
| `SendPrompt` meminta `StructuredOutput` ke adapter dengan `SupportsStructuredOutput == false` | Mengembalikan `ErrUnsupportedCapability` sebelum menjalankan subprocess. |
| `acp-cli inspect --adapter mock "halo"` | Mencetak JSON request ACP yang dikirim, tiap `acp.Event` sebagai JSON line, dan ringkasan akhir. |

## Aturan
Lihat [invariants.md](invariants.md) untuk daftar lengkap (`ACP-CORE-001` s.d. `ACP-CLI-003`).

## Keputusan terbuka
_(Tidak ada — seluruh keputusan v1.0 telah dikonfirmasi owner.)_
