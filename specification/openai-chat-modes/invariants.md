# Invariants mode adapter Chat Completions

| ID | Aturan | Verifikasi |
|---|---|---|
| OCM-001 | Override mode per adapter menang atas default. Route sesi ACP tidak memakai konfigurasi mode OpenAI. | Tes CLI dan server. |
| OCM-002 | Tiap request mode `temporary` atau `chat` mendapat workspace sementara berbeda. Workspace dihapus saat sukses, error, atau disconnect. | Tes integrasi lifecycle. |
| OCM-003 | Request upstream dalam mode `chat` berisi percakapan client dan instruksi sistem yang dipilih gateway. Definisi tool, konteks repo, workspace, memory user/proyek, dan tool call tidak masuk. | Tangkap payload upstream dalam tes dengan penanda konteks buatan. |
| OCM-004 | Adapter yang tidak mendukung mode `chat`, atau gagal menyiapkannya, mengembalikan error. | Tes adapter tanpa kapabilitas dan Command Code tanpa mod yang aktif. |
| OCM-005 | `prompt_tokens` berasal dari usage backend, dan pengukuran Command Code sebelum/sesudah memakai prompt serta model upstream yang sama. | Tes pemetaan usage dan smoke test live. |
