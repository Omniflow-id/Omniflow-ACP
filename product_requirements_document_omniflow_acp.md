# Product Requirements Document (PRD): Omniflow-ACP

**Status:** Draft v1.0  
**Tech Stack:** Go (Golang) + CLI (`acp-cli`)  
**Repository:** `Omniflow-ACP`

---

## 1. Latar Belakang & Tujuan

### 1.1 Masalah
Seiring bertambahnya software dan service di ekosistem **Omniflow** yang membutuhkan integrasi dengan berbagai AI coding agents/tools (`agy`, `Codex`, `Claude Code`, `opencode`, `pi`, `omp`, `dsh`, dll.), setiap tool memiliki antarmuka, format input/output, mekanisme streaming, dan manajemen sesi yang berbeda-beda. Mengintegrasikan tiap tool secara langsung ke dalam setiap aplikasi menyebabkan duplikasi kode dan ketergantungan yang rapuh.

### 1.2 Tujuan
Membangun repository **Omniflow-ACP** sebagai **reference implementation**, **shared Go package**, dan **CLI testing harness (`acp-cli`)** untuk menyatukan komunikasi antara aplikasi Omniflow dengan berbagai backend AI tools melalui satu kontrak protokol standar (**Agent Communication Protocol / ACP**).

---

## 2. Target Pengguna & Use Cases

* **Internal Developer (Omniflow Ecosystem):** Menggunakan paket Go di `Omniflow-ACP` sebagai referensi atau dependency untuk menghubungkan aplikasi utama (backend, orchestrator, automation worker) ke berbagai AI agent tanpa peduli detail CLI/API di belakangnya.
* **Operator / Developer (via `acp-cli`):** Melakukan *smoke test*, debugging payload, membandingkan output antar-agent, dan memverifikasi kesiapan adapter langsung dari terminal.

---

## 3. Ruang Lingkup (Scope)

### 3.1 In-Scope
1. **Spesifikasi Kontrak ACP (`pkg/acp`):** Definisi standar envelope pesan (request, response, streaming event, error handling, dan capability flags) di Go.
2. **Adapter Layer (`internal/adapters` atau `pkg/adapters`):** Wrapper standar untuk membungkus eksekusi/komunikasi ke AI tools target (`agy`, `Codex`, `Claude Code`, `opencode`, `pi`, `omp`, `dsh`) ke dalam kontrak ACP.
3. **Reference CLI (`cmd/acp-cli`):** *Thin client* berbasis terminal untuk berinteraksi dengan adapter ACP, menjalankan prompt uji coba, memantau stream event, dan mengecek kesehatan adapter.
4. **Dokumentasi & Contoh (`examples/`, `docs/`):** Contoh minimal integrasi untuk aplikasi Go lain dan panduan pembuatan adapter baru.

### 3.2 Out-of-Scope
* Membangun ulang *agent reasoning loop*, manajemen memori internal, atau eksekusi tool milik masing-masing AI agent (tetap ditangani oleh tool native-nya).
* Menyediakan GUI/Web Dashboard.
* Membuat SDK penuh untuk bahasa selain Go pada fase v1.0.

---

## 4. Arsitektur & Komponen Sistem

```text
+-------------------------------------------------------+
| Aplikasi Omniflow / Developer Terminal (acp-cli)      |
+-------------------------------------------------------+
                           |
                   [ Kontrak ACP (Go) ]
                           |
+-------------------------------------------------------+
| Adapter Router & Capability Registry                  |
+-------------------------------------------------------+
     |            |             |             |
 [agy Adapter] [Codex Adapter] [Claude Adapter] [opencode / pi / omp / dsh]
     |            |             |             |
   (CLI)        (CLI)         (CLI)         (CLI / Process)
```

### 4.1 Kontrak Inti ACP (`pkg/acp`)
* **Session Lifecycle:** `InitSession`, `SendPrompt`, `Cancel`, `CloseSession`.
* **Unified Event Stream:** Stream event seragam (`message.delta`, `tool.call`, `tool.approval_required`, `session.completed`, `error`).
* **Capability Declaration:** Setiap adapter mendeklarasikan fitur yang didukungnya (misal: `SupportsStreaming`, `SupportsSessionResume`, `SupportsToolApproval`, `SupportsStructuredOutput`).
* **Standard Error Codes:** Pemetaan error dari exit code/stderr CLI ke kode error ACP yang konsisten (`ErrAdapterUnavailable`, `ErrTimeout`, `ErrAuthFailed`, `ErrUnsupportedCapability`).

### 4.2 Adapter Layer
Setiap tool dibungkus dalam satu implementasi interface `acp.Adapter`:
* Bertanggung jawab menerjemahkan `acp.Request` menjadi argumen CLI / stdin / env var yang sesuai dengan tool target.
* Mem-parsing stdout/stderr atau event stream dari tool target kembali menjadi `acp.Event`.
* Mengelola lifecycle proses anak (*subprocess*) menggunakan `context.Context` untuk timeout dan graceful cancellation.

### 4.3 `acp-cli` (Thin Client)
CLI ringan yang hanya bertugas sebagai parser argumen, pemanggil kontrak ACP, dan renderer output terminal:
* `acp-cli doctor`: Mengecek ketersediaan binary/API key untuk masing-masing tool (`agy`, `codex`, `claude`, `opencode`, `pi`, `omp`, `dsh`) di environment lokal.
* `acp-cli run --adapter <name> "<prompt>"`: Menjalankan satu tugas ke adapter tertentu dan menampilkan stream output secara real-time.
* `acp-cli adapters`: Menampilkan daftar adapter terdaftar beserta matriks kapabilitasnya.
* `acp-cli inspect --adapter <name> "<prompt>"`: Menampilkan raw payload ACP (JSON) yang keluar-masuk untuk keperluan debugging.

---

## 5. Non-Functional Requirements

* **Zero External Runtime Overhead:** `acp-cli` dikompilasi menjadi single binary Go tanpa dependensi runtime tambahan.
* **Concurrency & Cancellation Safe:** Seluruh pemanggilan adapter wajib mematuhi `context.Context` agar tidak meninggalkan *zombie process* saat request dibatalkan atau timeout.
* **Extensible:** Menambah adapter baru (misalnya untuk tool CLI internal baru) cukup dengan mengimplementasikan satu interface Go dan mendaftarkannya di registry tanpa mengubah kode `acp-cli` maupun kontrak inti.
* **Observability:** Mendukung structured logging (`log/slog`) dan mode `--json` pada CLI agar mudah di-pipe ke tool lain (`jq`, CI/CD, atau test script).

---

## 6. Milestone Pengembangan

1. **Phase 1 — Core Protocol & Mock Adapter:**
   * Definisi struct & interface `pkg/acp`.
   * Implementasi `mock` adapter untuk menguji alur streaming, timeout, dan error handling.
   * Kerangka dasar `acp-cli` (`run`, `adapters`, `doctor`).
2. **Phase 2 — Primary Adapters:**
   * Implementasi adapter untuk 2–3 tool yang paling sering dipakai lebih dulu (misal: `Claude Code`, `Codex`, `opencode`).
   * Penanganan perbedaan format output (plain text vs JSON stream) menjadi `acp.Event`.
3. **Phase 3 — Remaining Adapters & Reference Examples:**
   * Penambahan adapter untuk `agy`, `pi`, `omp`, dan `dsh`.
   * Pembuatan folder `examples/` sebagai template copy-paste untuk aplikasi Omniflow lainnya.

---

## 7. Kriteria Keberhasilan (Success Metrics)

* Aplikasi Go baru di ekosistem Omniflow dapat mengintegrasikan eksekusi AI agent hanya dengan meng-import `pkg/acp` tanpa menulis ulang logika `os/exec` atau parsing output per tool.
* Perpindahan backend dari satu agent ke agent lain (misalnya dari `Claude Code` ke `Codex`) cukup dilakukan dengan mengganti konfigurasi nama adapter.
* Seluruh adapter dapat diverifikasi kesiapan dan perilaku dasarnya melalui perintah `acp-cli doctor` dan `acp-cli run`.