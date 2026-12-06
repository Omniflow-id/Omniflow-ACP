# Invariants: Omniflow-ACP

Setiap invariant punya ID unik, satu kalimat aturan, dan cara verifikasinya.

## Kontrak Inti (`pkg/acp`)

- **ACP-CORE-001:** Setiap pemanggilan `SendPrompt` yang berhasil dimulai wajib menutup channel `<-chan Event` tepat satu kali setelah mengirim tepat satu terminal event (`session.completed` atau `error`).
  - *Check:* conformance test terhadap semua adapter (termasuk `mock` dan fake subprocess).
- **ACP-CORE-002:** Setiap `Event` yang dipancarkan wajib memiliki `Type` yang valid (`message.delta`, `tool.call`, `tool.approval_required`, `session.completed`, `error`), `SessionID` yang cocok dengan sesi pemanggil, dan `Timestamp` non-zero.
  - *Check:* conformance test pada stream event.
- **ACP-CORE-003:** Jika `Request` meminta fitur yang tidak dideklarasikan di `Capabilities()` (misalnya `StructuredOutput` atau `SessionResume`), adapter wajib mengembalikan error yang membungkus `ErrUnsupportedCapability` tanpa mengeksekusi subprocess.
  - *Check:* unit test & conformance test.
- **ACP-CORE-004:** Seluruh kegagalan yang dikenal (binary tidak ditemukan, timeout/cancel, auth error, capability tidak didukung) wajib dipetakan ke sentinel error standar (`ErrAdapterUnavailable`, `ErrTimeout`, `ErrAuthFailed`, `ErrUnsupportedCapability`) sehingga `errors.Is` selalu konsisten.
  - *Check:* unit test error mapping & fake CLI stderr/exit-code tests.
- **ACP-CORE-005:** `Registry` bersifat concurrency-safe (`Register`, `Get`, `List` aman dipanggil paralel) dan mengembalikan hasil `List()` dalam urutan deterministik (alfabetis berdasarkan nama adapter).
  - *Check:* `go test -race` unit test.

## Subprocess & Concurrency Safety

- **ACP-PROC-001:** Pembatalan `context.Context` atau pemanggilan `Cancel` wajib menghentikan subprocess beserta process group-nya dan tidak meninggalkan zombie process atau goroutine leak.
  - *Check:* integration/unit test dengan fake long-running subprocess + `-race` + cek `Wait` selesai dalam batas waktu.
- **ACP-PROC-002:** `CloseSession` bersifat idempotent (aman dipanggil lebih dari sekali) dan membatalkan operasi aktif pada sesi tersebut jika masih berjalan.
  - *Check:* conformance test.

## Adapter Layer

- **ACP-ADAPT-001:** Setiap adapter terdaftar (`mock`, `claude`, `codex`, `opencode`, `agy`, `pi`, `omp`, `dsh`) wajib mengimplementasikan `acp.Adapter` dan lulus suite conformance test yang sama menggunakan fake/stub binary (tanpa ketergantungan jaringan atau API key saat `go test`).
  - *Check:* `go test ./...` dengan stub CLI scripts/fixtures.
- **ACP-ADAPT-002:** Menambah adapter baru hanya memerlukan implementasi `acp.Adapter` dan registrasi ke `Registry`, tanpa mengubah kode di `pkg/acp` maupun `cmd/acp-cli`.
  - *Check:* architecture/compile test (uji registrasi custom adapter di test terpisah).

## Reference CLI (`cmd/acp-cli`)

- **ACP-CLI-001:** `acp-cli` terkompilasi sebagai single Go binary tanpa dependensi runtime eksternal (CGO tidak diperlukan).
  - *Check:* `CGO_ENABLED=0 go build ./cmd/acp-cli`.
- **ACP-CLI-002:** Mode `--json` pada `doctor`, `adapters`, `run`, dan `inspect` wajib menghasilkan JSON atau NDJSON yang valid di stdout, sementara log diagnostik (`log/slog`) hanya ditulis ke stderr.
  - *Check:* CLI integration test dengan parsing `encoding/json` pada stdout.
- **ACP-CLI-003:** `acp-cli` hanya memanggil kontrak `pkg/acp` dan registry adapter; tidak ada pemanggilan `os/exec` langsung di `cmd/acp-cli`.
  - *Check:* static check / unit test import inspection.

## Open-Standard ACP JSON-RPC 2.0 Stdio Transport

- **ACP-STDIO-001:** Adapter berbasis `acp-stdio` wajib melakukan handshake `initialize` (JSON-RPC 2.0, `protocolVersion: 1`) sebelum `session/new` atau `session/load`, dan menormalkan notifikasi `session/update` ke `acp.Event` yang lulus suite conformance yang sama.
  - *Check:* conformance test + stub JSON-RPC 2.0 ACP server test.
- **ACP-STDIO-002:** Ketika server ACP mengirim request `session/request_permission`, adapter wajib memancarkan `tool.approval_required`, lalu merespons secara deterministik: memilih opsi allow jika `PermissionModeAuto` (`--yolo`) atau `ApprovalHandler` mengizinkan, dan mengembalikan `cancelled` pada mode default aman tanpa menggantung.
  - *Check:* unit test bidirectional permission handling (default vs `--yolo` vs custom `ApprovalHandler`).
- **ACP-STDIO-003:** `Cancel` dan `CloseSession` pada adapter `acp-stdio` wajib mengirim `session/cancel` (bila sesi aktif) dan menghentikan proses server beserta process group-nya tanpa leak atau zombie.
  - *Check:* integration/unit test dengan stub ACP server yang lambat.
