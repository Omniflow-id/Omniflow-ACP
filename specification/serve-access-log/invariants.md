# Invariants access log serve

| ID | Aturan | Verifikasi |
|---|---|---|
| SAL-001 | `--access-log` default mati dan, saat aktif, menghasilkan satu entri JSON per request pada stderr. | Tes CLI dan handler. |
| SAL-002 | Entri memakai pola route dan ID adapter terdaftar. Path asli, query, header, prompt, respons, dan credential tidak muncul. | Tes dengan penanda sensitif pada request dan respons. |
| SAL-003 | Logging meneruskan flush SSE dan mencatat status HTTP yang dikirim. Outcome membedakan kegagalan atau disconnect setelah stream mulai. | Tes SSE hidup, error, dan disconnect. |
| SAL-004 | Usage dicatat persis dari backend jika tersedia, termasuk SSE yang tidak meminta frame usage. | Tes JSON dan SSE dengan usage yang diketahui. |
