# Invariants detail model OpenAI

| ID | Aturan | Verifikasi |
|---|---|---|
| OMD-001 | Daftar standar mempertahankan field, tipe, ID, serta urutan saat ini. Mode detail hanya menambahkan metadata. | Tes kontrak HTTP. |
| OMD-002 | Metadata mencerminkan transport registry dan mode efektif yang dipakai Chat Completions. Daftar mode yang didukung disusun dari kapabilitas adapter. | Tes default, override, dan adapter tanpa kapabilitas chat. |
| OMD-003 | Kedua bentuk daftar mengakses registry tanpa menjalankan probe, menginisialisasi sesi, atau memanggil upstream. | Tes dengan adapter yang gagal jika dipanggil di luar pembacaan kapabilitas. |
