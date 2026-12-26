# AKSPEN API Panel

Server Node ringan **tanpa dependency** (tidak perlu `npm install`)
untuk dataset tools AKSPEN: idiom, kosakata sastra, transkripsi IPA,
konjugasi, bahasa daerah, aksara, etimologi, contoh kalimat,
istilah kepenulisan/sastra/linguistik, kolokasi, konkordansi, sastra klasik, kutipan, plus registry sumber data
terbuka bahasa + kepenulisan/sastra. Web utama tetap jalan bila panel ini mati — backend
utama jatuh ke dataset lokal/API lama.

## Arsitektur (wajib)

- **VPS utama lokal**: API penting — AI, auth, analisis admin,
  data member. Semua itu **tidak pernah** pindah ke panel ini.
- **Panel ini**: hanya kamus, dataset bahasa, indeks pencarian,
  cache data publik/dataset, dan worker berat non-sensitif.
- Tidak ada API key AI atau data member di panel; tidak ada
  endpoint yang menerima naskah pribadi. Cache dibatasi key
  namespace dataset publik (lihat bagian Cache).
- `API_TOKEN` panel hanya token backend utama memanggil panel,
  bukan secret AI dan tidak dipakai untuk hal lain.

## Upload ke Pterodactyl (sekali)

1. Buka File Manager panel, masuk ke root server
   (`id2.lexdigitalhost.web.id:25569`).
2. Upload `akspen-api-panel-root.zip`, lalu **Unarchive/Extract**
   di root. Isi zip langsung di root (bukan folder bersarang):
   `index.js`, `data.js`, `package.json`, `README.md`, `.env.example`.
3. Startup command persis:

   ```
   node index.js
   ```

4. Klik **Start**, lalu cek:

   ```
   http://id2.lexdigitalhost.web.id:25569/health
   ```

Update berikutnya: upload zip baru, extract menimpa file lama,
lalu Restart. Tidak ada langkah build.

## Git Auto Update (Pterodactyl)

Repo terpisah khusus panel ini (root repo = root panel, tanpa
folder bersarang, tanpa secret):

- Git Repo Address: `https://github.com/rizieqmaulana1004/akspen-api-panel.git`
- Branch: `main`
- Auto Update: **on** (restart menarik commit terbaru)
- Startup command tetap persis: `node index.js`

Token/env tetap diisi lewat tab Startup/Variables panel, tidak
pernah di-commit ke repo (`.env` masuk `.gitignore`). Zip root
tetap cadangan bila Git tidak tersedia.

## Environment

Isi lewat tab Startup/Variables di panel (server membaca environment
proses, bukan file `.env`). Contoh tanpa secret: `.env.example`.

| Env | Default | Keterangan |
| --- | --- | --- |
| `SERVER_PORT` / `PORT` | `25569` | Port listen. Pterodactyl mengisi `SERVER_PORT` otomatis. |
| `API_TOKEN` | kosong | Opsional. Bila diisi, `/v1/*` (selain health) wajib `Authorization: Bearer <token>` atau `X-API-Token: <token>`. `/health` tetap publik. |
| `CORS_ORIGINS` | kosong | Origin browser yang diizinkan, dipisah koma, mis. `https://akspenrusa.my.id`. Wildcard `*` tidak diterima. Kosong = tanpa CORS (cukup untuk panggilan server-ke-server). |
| `RATE_LIMIT_PER_MIN` | `120` | Batas request per IP per menit, lewat = `429`. |
| `MAX_BODY_BYTES` | `16384` | Batas body PUT (maks `65536`), lewat = `413`. |
| `CACHE_MAX_ENTRIES` | `500` | Batas entri cache memori (maks `5000`). |
| `KILLED_SOURCES` | kosong | Kill switch awal: source_id dipisah koma; entri sumber itu berhenti disajikan. Runtime: `PUT/DELETE /v1/killed-sources/{id}` (scope `cache:write`). |
| `TRUST_PROXY` | `0` | `1` hanya bila di belakang proxy tepercaya (`X-Forwarded-For`). |

Token: buat nilai acak panjang sendiri, isi di `API_TOKEN` panel ini,
lalu masukkan nilai yang sama di config API Tools panel admin AKSPEN.
Jangan tulis token asli di README, zip, atau repo.

## Route

Konvensi: versioned `/v1`, resource plural, tanpa verb di path.
Sukses `{ok:true, ...}`; error selalu satu pola:

```json
{"ok":false,"error":{"code":"entry_not_found","message":"Entri tidak ditemukan."}}
```

| Method | Route | Auth | Keterangan |
| --- | --- | --- | --- |
| GET | `/health` | publik | Cek panel (alias health). |
| GET | `/v1/health` | publik | Health kanonis + jumlah dataset. |
| GET | `/v1/entries?q=&type=&limit=&offset=` | token bila diset | Cari (`q` terisi) / jelajah (`q` kosong) entri. |
| GET | `/v1/entries/{type}/{term}` | token bila diset | Lookup persis; tidak ketemu `404 entry_not_found` + `suggestions`. |
| GET | `/v1/sources?q=&category=&status=&limit=&offset=` | token bila diset | Registry sumber data terbuka (lisensi/atribusi). |
| GET | `/v1/sources/{id}` | token bila diset | Satu sumber; tidak ketemu `404 source_not_found` + `suggestions`. |
| GET | `/v1/cache-entries/{key}` | token bila diset | Baca cache; tidak ada/kedaluwarsa `404 cache_entry_not_found`. |
| PUT | `/v1/cache-entries/{key}` | token bila diset | Tulis cache `{value, ttl_seconds?}`. |
| DELETE | `/v1/cache-entries/{key}` | token bila diset | Hapus cache. |

Pagination koleksi: `limit`/`offset` + respons memuat `total`,
`count`, `has_more`, `next_offset`. Pencarian entri fuzzy
(typo 1-2 huruf tetap ketemu; matikan dengan `fuzzy=0`).
Setiap entri memuat provenance `source` (teks atribusi tanpa
URL) + `license`. Respons memuat header `X-API-Version: v1`
dan `X-RateLimit-Limit`; rate limit per kunci+IP.

Route lama `/api/search`, `/api/kamus`, `/api/cache` **tidak ada**
lagi (404) — pakai route `/v1/...` di atas.

Entri dataset berbentuk `{type, term, meaning, example, detail, source}`
dengan `type` = `idiom` | `kosakata` | `ipa` | `konjugasi` |
`bahasa-daerah` | `aksara` | `etimologi` | `contoh` | `istilah` |
`kolokasi` | `konkordansi` | `klasik` | `kutipan` (Area G:
subset bahasa + sastra klasik domain publik life+70).
`detail` per jenis: arti harfiah (idiom), sinonim/antonim
(kosakata), transkripsi IPA (ipa), daftar bentuk (konjugasi),
penjelasan bahasa/aksara (type bahasa-daerah/aksara;
`example` = wilayah/kategori), asal + keluarga kata
(etimologi), kategori pola (contoh), jenis + padanan yang
dihindari (kolokasi), kata konteks (konkordansi), penulis/
tahun/jenis (klasik), tema (kutipan; `meaning` = penulis,
`example` = karya sumber).
`source` adalah atribusi **teks saja tanpa URL** untuk UI member:
member tidak pernah diberi link/embed sumber asli, data disajikan
native dari panel ini. URL sumber hanya ada di `/v1/sources`
untuk audit admin/backend dan wajib disaring backend sebelum
data diteruskan ke member. Registry lengkap + aturan lisensi:
`docs/sumber-data-terbuka.md` di repo web utama.

### Contoh

```
GET /v1/health
→ {"ok":true,"service":"AKSPEN API","version":"1.5.0",
   "auth_required":false,
   "datasets":{"idiom":32,"kosakata":28,"ipa":24,"konjugasi":26,
     "bahasa-daerah":5,"aksara":9,"etimologi":14,"contoh":12,
     "kolokasi":12,"konkordansi":10,"klasik":12,"kutipan":16},
   "sources":25,"cache_entries":0}

GET /v1/entries?q=rindu
GET /v1/entries?type=ipa&limit=10&offset=0
→ {"ok":true,"query":"rindu","type":"all","total":2,"count":2,
   "offset":0,"results":[...]}

GET /v1/entries/idiom/besar%20kepala
→ {"ok":true,"found":true,"type":"idiom","entry":{...}}

GET /v1/sources?status=cache-panel
GET /v1/sources/wikidata
→ {"ok":true,"found":true,"source":{"id":"wikidata",...}}
```

`type` pada `/v1/entries` opsional (`all` bawaan), `limit` 1–50
(bawaan 20), `offset` untuk jelajah. Lookup persis wajib `type`
spesifik di path.

### Cache terbatas

Cache memori kecil untuk hasil tools publik; hilang saat restart.

```
GET    /v1/cache-entries/tools%3Arindu
PUT    /v1/cache-entries/tools%3Arindu   {"value":{...},"ttl_seconds":300}
DELETE /v1/cache-entries/tools%3Arindu
```

Batas: key wajib namespace dataset publik —
`idiom:` / `kosakata:` / `ipa:` / `konjugasi:` /
`bahasa-daerah:` / `aksara:` / `etimologi:` / `contoh:` / `istilah:` /
`kolokasi:` / `konkordansi:` / `klasik:` / `kutipan:` /
`sumber:` / `kamus:` /
`search:` / `tools:` diikuti `[A-Za-z0-9:_-]{1,100}`; key di luar
itu (mis. data member/naskah) ditolak `400 invalid_key`. Value
JSON maks 4096 byte, `ttl_seconds` 10–3600 (bawaan 300), jumlah
entri dibatasi `CACHE_MAX_ENTRIES` (entri tertua dibuang dulu).
Cache hanya untuk data publik/dataset, bukan data member.

## Keamanan ringkas

- Auth token opsional, dibandingkan constant-time.
- Rate limit per IP, body limit, timeout request 10 detik.
- CORS hanya origin di `CORS_ORIGINS`; tanpa env itu tidak ada CORS.
- Tidak ada dependency, tidak ada akses file dari request,
  tidak ada endpoint tulis selain cache memori terbatas di atas.

## Ingest dataset besar (v2.0.0)

Panel narik dataset berlisensi sendiri, bukan subset 200 entri:
Kaikki/Wiktextract Indonesia (kamus-id/IPA/etimologi), Open English
WordNet (kamus-en), EtymDB (etimologi), Tatoeba (contoh id-en),
FrequencyWords id/en 50k (frekuensi), CEFR-J + Octanove (cefr),
UniMorph ind/eng tersaring (konjugasi), Universal Dependencies
GSD/EWT (tata-bahasa), Wikisumber + Wikikutip penulis domain publik
wafat <=1955 (klasik/konkordansi/kutipan), Standard Ebooks kurasi
(klasik). Total teruji lokal ±467 ribu entri.

- Hasil ingest: `data-store/*.ndjson` + `manifest.json`
  (tidak masuk git, provenance/license per record di tiap baris).
- Otomatis: restart panel bila dataset belum ada/basi >30 hari
  (`INGEST_ON_START=0` buat matiin). Server tetap melayani seed
  selama ingest jalan, indeks di-reload sesudah selesai.
- Manual: `node ingest.mjs [source_id ...]` atau
  `POST /v1/ingest-jobs` (scope cache:write),
  status `GET /v1/ingest-jobs` dan field `ingest` di `/health`.
- Update dataset tidak perlu upload zip: restart Auto Update /
  trigger ingest-jobs. Kill switch per sumber tetap berlaku
  (`KILLED_SOURCES` / `/v1/killed-sources/{id}`).
- Dependency tunggal `unbzip2-stream` buat dump .bz2 Tatoeba/
  Wikimedia; startup panel menjalankan `npm install` otomatis.

## Expand dataset v2.1.0

Adapter ingest baru (source_id baru = kill switch per dataset,
provenance/license per record, atribusi teks tanpa URL):

| source_id | type | isi |
| --- | --- | --- |
| `kaikki-sastra` | `idiom`, `kosakata`, `istilah` | Kaikki id/ms (en.wiktionary) + raw extract id/ms.wiktionary: frasa/peribahasa/idiomatik/kiasan, register sastra/puitis/arkais/klasik, topik linguistik/penerbitan/sastra (CC BY-SA 4.0) |
| `wikipedia-id-ungkapan` | `idiom`, `istilah` | Wikipedia bahasa Indonesia: Daftar frasa Latin (gloss Indonesia), Peribahasa Belanda, daftar Majas, halaman kategori Peribahasa/Idiom/Kiasan/Majas/Istilah linguistik/Naratologi (CC BY-SA 4.0) |
| `kaikki-bahasa-daerah` | `bahasa-daerah`, `aksara` | Kaikki Jawa/Sunda/Bali/Aceh/Betawi/Iban + raw extract bahasa daerah Nusantara (Minangkabau, Banjar, Bugis, Batak, Kadazandusun, Bajau, Semai, dll., cap 2.500/bahasa raw) (CC BY-SA 4.0) |
| `unicode-aksara` | `aksara` | Unicode Character Database: karakter aksara Jawa, Sunda, Bali, Bugis/Lontara, Batak, Rejang, Kawi, Makassar, Tagalog, Hanunoo, Buhid, Tagbanwa, Cham (Unicode License v3) |
| `korpus-kolokasi` | `kolokasi` | Bigram + PMI (frekuensi >= 2, PMI >= 3, saring stopword + kosakata Indonesia) dari Tatoeba Indonesia (CC BY 2.0 FR) dan UD Indonesian GSD (CC BY-SA 4.0), contoh kalimat asli korpus |
| `wikisumber-kosakata-klasik` | `kosakata` | Frekuensi kata karya domain publik Wikisumber (penulis wafat <=1955) + gloss Wiktionary Indonesia/Inggris |

Hasil ingest lokal teruji v2.1.0 (di luar seed): idiom 4.174,
kosakata 3.964, istilah 1.165, bahasa-daerah 33.528, aksara 782,
kolokasi 5.244 — total tambahan 48.857 entri.

Update panel: restart saja (Auto Update menarik commit baru);
manifest versi lama terdeteksi beda dari versi panel sehingga
ingest otomatis jalan di latar dan indeks di-reload sesudah
selesai. Cadangan manual: upload zip root, extract menimpa,
Restart. Selama ingest jalan server tetap melayani dataset lama
+ seed (termasuk seed `istilah`).
