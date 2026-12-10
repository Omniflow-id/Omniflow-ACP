# Invariants versi acp-cli

| ID | Aturan | Verifikasi |
|---|---|---|
| ACP-VERSION-001 | Binary rilis menampilkan persis tag GitHub yang memicu build pada satu baris stdout, dengan stderr kosong dan exit code 0. | Jalankan binary yang dibangun dengan tag uji dan bandingkan output beserta exit code. Pastikan workflow menyematkan tag yang sama untuk semua target. |
| ACP-VERSION-002 | Instalasi dari tag melalui `go install` menampilkan versi modul yang tercatat di metadata binary. | Uji resolusi versi dengan metadata modul berversi. |
| ACP-VERSION-003 | Build dari checkout lokal tanpa versi yang disematkan menampilkan `dev`, dengan stderr kosong dan exit code 0. | Jalankan build lokal dari checkout yang sudah punya tag Git. |
| ACP-VERSION-004 | `--help`, `-h`, dan `help` mempertahankan stdout, stderr, dan exit code saat ini. | Bandingkan ketiga hasil dengan binary baseline. |
