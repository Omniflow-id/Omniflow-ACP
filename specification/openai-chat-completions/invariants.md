# Invariants OpenAI-compatible Chat Completions

| ID | Aturan | Verifikasi |
|---|---|---|
| OAC-001 | ID di `GET /v1/models` sesuai nama adapter yang terdaftar dan `model` pada request memilih tepat satu adapter dengan nama tersebut. | HTTP integration dengan dua adapter dan ID yang tidak terdaftar. |
| OAC-002 | Pesan teks dari peran `system`, `developer`, `user`, dan `assistant` masuk ke prompt sesuai urutan dan perannya. Request invalid atau yang meminta fitur di luar scope ditolak sebelum sesi dibuka. | Integration test yang menangkap prompt dan jumlah inisialisasi sesi. |
| OAC-003 | Setiap request memakai sesi baru, workspace dari server, dan izin bawaan adapter, dengan permintaan approval interaktif ditolak dan sesi ditutup saat request selesai, gagal, atau terputus. | Integration test untuk sesi terpisah, approval, error, dan disconnect. |
| OAC-004 | Respons JSON berisi gabungan delta teks sesuai urutan dan usage ketika adapter melaporkannya. | HTTP integration dengan delta dan usage yang diketahui. |
| OAC-005 | Respons SSE mengirim delta teks sesuai urutan, memakai ID yang sama sepanjang stream, lalu mengirim chunk akhir dan `[DONE]` hanya saat sukses. | HTTP integration dengan stream sukses dan error setelah delta pertama. |
| OAC-006 | Route sesi ACP tetap dapat digunakan lewat kontrak HTTP dan SSE yang sudah ada. | Test suite server yang ada. |
