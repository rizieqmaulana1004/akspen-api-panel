// Test endpoint AKSPEN API Panel: node test.mjs
// Menyalakan server di port acak, tanpa network luar.
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { createRequire } from 'node:module';

// Isolasi dari data-store lokal: test hanya seed + fixture.
process.env.DATA_STORE_DIR =
  fs.mkdtempSync(path.join(os.tmpdir(), 'akspen-panel-test-'));

const require = createRequire(import.meta.url);
const { createServer } = require('./index.js');

async function withServer(options, fn) {
  const server = createServer(options);
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const base = `http://127.0.0.1:${server.address().port}`;
  try {
    await fn(base);
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
}

let passed = 0;
async function check(name, fn) {
  await fn();
  passed += 1;
  console.log(`ok - ${name}`);
}

await check('health + entries terbuka tanpa token', async () => {
  await withServer({ token: '', corsOrigins: '' }, async (base) => {
    const health = await (await fetch(`${base}/health`)).json();
    assert.equal(health.ok, true);
    assert.equal(health.auth_required, false);
    assert.ok(health.datasets.idiom >= 20);
    assert.ok(health.datasets.kosakata >= 20);
    assert.ok(health.datasets.ipa >= 20);
    assert.ok(health.datasets.konjugasi >= 20);

    const search = await (await fetch(
      `${base}/v1/entries?q=${encodeURIComponent('besar kepala')}`)).json();
    assert.equal(search.results[0].term, 'besar kepala');
    assert.equal(search.results[0].type, 'idiom');

    const typed = await (await fetch(
      `${base}/v1/entries?q=rindu&type=kosakata`)).json();
    assert.ok(typed.results.every((r) => r.type === 'kosakata'));

    const badType = await fetch(`${base}/v1/entries?q=x&type=aneh`);
    assert.equal(badType.status, 400);
    const badTypeBody = await badType.json();
    assert.equal(badTypeBody.ok, false);
    assert.equal(badTypeBody.error.code, 'invalid_type');
    assert.ok(badTypeBody.error.message);

    const kamus = await (await fetch(
      `${base}/v1/entries/ipa/${encodeURIComponent('cahaya')}`)).json();
    assert.equal(kamus.found, true);
    assert.match(kamus.entry.detail, /tʃa/);

    const missRes = await fetch(`${base}/v1/entries/idiom/kepal`);
    assert.equal(missRes.status, 404);
    const miss = await missRes.json();
    assert.equal(miss.error.code, 'entry_not_found');
    assert.ok(miss.suggestions.length > 0);

    const browse = await (await fetch(
      `${base}/v1/entries?type=konjugasi&limit=5&offset=5`)).json();
    assert.equal(browse.count, 5);
    assert.ok(browse.total >= 20);

    const notFound = await fetch(`${base}/v1/tidak-ada`);
    assert.equal(notFound.status, 404);
    const oldRoute = await fetch(`${base}/api/search?q=rindu`);
    assert.equal(oldRoute.status, 404); // route lama tidak ada
    const v1Health = await fetch(`${base}/v1/health`);
    assert.equal(v1Health.status, 200);
  });
});

await check('cache-entries get/put/delete + batas', async () => {
  await withServer({ token: '', maxBodyBytes: 1024 }, async (base) => {
    const emptyRes = await fetch(
      `${base}/v1/cache-entries/${encodeURIComponent('tools:rindu')}`);
    assert.equal(emptyRes.status, 404);
    assert.equal((await emptyRes.json()).error.code,
      'cache_entry_not_found');

    const set = await fetch(
      `${base}/v1/cache-entries/${encodeURIComponent('tools:rindu')}`, {
        method: 'PUT',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify(
          { value: { arti: 'kangen' }, ttl_seconds: 60 }),
      });
    assert.equal(set.status, 200);

    const got = await (await fetch(
      `${base}/v1/cache-entries/${encodeURIComponent('tools:rindu')}`)).json();
    assert.equal(got.found, true);
    assert.equal(got.value.arti, 'kangen');

    const badKey = await fetch(
      `${base}/v1/cache-entries/${encodeURIComponent('../etc')}`);
    assert.equal(badKey.status, 400);

    // Cache hanya dataset publik: key data member/naskah ditolak.
    for (const key of ['member:123', 'user:abc', 'naskah:bab-1', 'ai:key']) {
      const rejected = await fetch(
        `${base}/v1/cache-entries/${encodeURIComponent(key)}`, {
          method: 'PUT',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ value: { x: 1 } }),
        });
      assert.equal(rejected.status, 400, `key ${key} harus ditolak`);
    }

    const bigBody = await fetch(
      `${base}/v1/cache-entries/${encodeURIComponent('tools:x')}`, {
        method: 'PUT',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ value: 'a'.repeat(5000) }),
      });
    assert.equal(bigBody.status, 413);

    const del = await (await fetch(
      `${base}/v1/cache-entries/${encodeURIComponent('tools:rindu')}`,
      { method: 'DELETE' })).json();
    assert.equal(del.deleted, true);
  });
});

await check('auth token + CORS terbatas', async () => {
  await withServer({
    token: 'token-test-dummy',
    corsOrigins: 'https://akspenrusa.my.id',
  }, async (base) => {
    const health = await fetch(`${base}/health`);
    assert.equal(health.status, 200); // health tetap publik

    const noToken = await fetch(`${base}/v1/entries?q=rindu`);
    assert.equal(noToken.status, 401);

    const wrong = await fetch(`${base}/v1/entries?q=rindu`, {
      headers: { authorization: 'Bearer salah' },
    });
    assert.equal(wrong.status, 401);

    const bearer = await fetch(`${base}/v1/entries?q=rindu`, {
      headers: { authorization: 'Bearer token-test-dummy' },
    });
    assert.equal(bearer.status, 200);

    const header = await fetch(`${base}/v1/entries?q=rindu`, {
      headers: { 'x-api-token': 'token-test-dummy' },
    });
    assert.equal(header.status, 200);

    const corsOk = await fetch(`${base}/health`, {
      headers: { origin: 'https://akspenrusa.my.id' },
    });
    assert.equal(corsOk.headers.get('access-control-allow-origin'),
      'https://akspenrusa.my.id');

    const corsNo = await fetch(`${base}/health`, {
      headers: { origin: 'https://situs-lain.example' },
    });
    assert.equal(corsNo.headers.get('access-control-allow-origin'), null);

    const preflightNo = await fetch(`${base}/v1/entries`, {
      method: 'OPTIONS',
      headers: { origin: 'https://situs-lain.example' },
    });
    assert.equal(preflightNo.status, 403);
  });
});

await check('rate limit per IP', async () => {
  await withServer({ token: '', rateLimitPerMin: 3 }, async (base) => {
    for (let i = 0; i < 3; i += 1) {
      assert.equal((await fetch(`${base}/health`)).status, 200);
    }
    const limited = await fetch(`${base}/health`);
    assert.equal(limited.status, 429);
    assert.ok(limited.headers.get('retry-after'));
  });
});

await check('dataset bahasa-daerah/aksara + registry sumber', async () => {
  await withServer({ token: '' }, async (base) => {
    const health = await (await fetch(`${base}/health`)).json();
    // Type seed wajib ada; type hasil ingest besar boleh nambah.
    for (const t of ['aksara', 'bahasa-daerah', 'contoh', 'etimologi',
      'idiom', 'ipa', 'istilah', 'klasik', 'kolokasi', 'konjugasi',
      'konkordansi', 'kosakata', 'kutipan']) {
      assert.ok(t in health.datasets, `type seed ${t} hilang`);
    }
    assert.ok(health.total_entries >= 200);
    assert.ok(health.datasets['bahasa-daerah'] > 0);
    assert.ok(health.datasets.aksara > 0);
    assert.ok(health.sources >= 31);

    // Type di luar scope bahasa/sastra sudah tidak ada.
    for (const t of ['budaya', 'folklor', 'manuskrip']) {
      const res = await fetch(`${base}/v1/entries?type=${t}`);
      assert.equal(res.status, 400, `type ${t} harus ditolak`);
      assert.equal((await res.json()).error.code, 'invalid_type');
    }

    const daerah = await (await fetch(
      `${base}/v1/entries?type=bahasa-daerah&q=minangkabau`)).json();
    assert.equal(daerah.results[0].term, 'Bahasa Minangkabau');
    assert.ok(!/https?:\/\//.test(daerah.results[0].source),
      'atribusi member tidak boleh berisi URL');

    const aksara = await (await fetch(
      `${base}/v1/entries/aksara/${encodeURIComponent('Bahasa Jawa & Aksara Jawa')}`)).json();
    assert.equal(aksara.found, true);

    const sources = await (await fetch(
      `${base}/v1/sources?status=cache-panel`)).json();
    assert.ok(sources.total >= 1);
    assert.ok(sources.results.every((x) => x.status === 'cache-panel'));

    const all = await (await fetch(`${base}/v1/sources?limit=100`)).json();
    assert.ok(all.total >= 31);
    const categories = [...new Set(all.results.map((x) => x.category))].sort();
    assert.deepEqual(categories, [
      'Audio & Pengucapan',
      'Bahasa Daerah & Aksara',
      'Kamus & Leksikon',
      'Konjugasi & Morfologi',
      'Korpus & Contoh Kalimat',
      'Sastra Domain Publik',
    ]);

    const search = await (await fetch(
      `${base}/v1/sources?q=tatoeba`)).json();
    assert.equal(search.results[0].id, 'tatoeba');
    assert.ok(search.results[0].license.includes('CC BY'));

    const one = await (await fetch(`${base}/v1/sources/wikidata`)).json();
    assert.equal(one.found, true);
    assert.equal(one.source.category, 'Kamus & Leksikon');
    assert.ok(one.source.license.includes('CC0'));

    // Sumber museum di luar scope sudah dibuang dari registry.
    const gone = await fetch(`${base}/v1/sources/met-open-access`);
    assert.equal(gone.status, 404);
    assert.equal((await gone.json()).error.code, 'source_not_found');

    const missing = await fetch(`${base}/v1/sources/tidak-ada`);
    assert.equal(missing.status, 404);
    assert.equal((await missing.json()).error.code, 'source_not_found');

    const badStatus = await fetch(`${base}/v1/sources?status=ngawur`);
    assert.equal(badStatus.status, 400);
    assert.equal((await badStatus.json()).error.code, 'invalid_status');

    const wrongMethod = await fetch(`${base}/v1/sources`, { method: 'POST' });
    assert.equal(wrongMethod.status, 405);

    // Cache namespace bahasa boleh, namespace lama ditolak.
    const putCache = await fetch(
      `${base}/v1/cache-entries/${encodeURIComponent('bahasa-daerah:minangkabau')}`, {
        method: 'PUT',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ value: { term: 'Bahasa Minangkabau' }, ttl_seconds: 60 }),
      });
    assert.equal(putCache.status, 200);
    for (const key of ['budaya:batik', 'folklor:malin', 'manuskrip:la-galigo']) {
      const rejected = await fetch(
        `${base}/v1/cache-entries/${encodeURIComponent(key)}`, {
          method: 'PUT',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ value: { x: 1 } }),
        });
      assert.equal(rejected.status, 400, `key ${key} harus ditolak`);
    }
  });
});

await check('dataset Area G etimologi/contoh/kolokasi/konkordansi/klasik/kutipan', async () => {
  await withServer({ token: '' }, async (base) => {
    const health = await (await fetch(`${base}/health`)).json();
    assert.equal(health.version, '2.1.0');
    assert.ok(health.datasets.etimologi >= 10);
    assert.ok(health.datasets.contoh >= 10);
    assert.ok(health.datasets.kolokasi >= 10);
    assert.ok(health.datasets.konkordansi >= 8);
    assert.ok(health.datasets.klasik >= 10);
    assert.ok(health.datasets.kutipan >= 12);

    const etimologi = await (await fetch(
      `${base}/v1/entries/etimologi/bahasa`)).json();
    assert.equal(etimologi.found, true);
    assert.match(etimologi.entry.detail, /Sanskerta/);

    const contoh = await (await fetch(
      `${base}/v1/entries?type=contoh&q=meskipun`)).json();
    assert.equal(contoh.results[0].term, 'meskipun');

    const kolokasi = await (await fetch(
      `${base}/v1/entries?type=kolokasi&q=${encodeURIComponent('mengambil keputusan')}`)).json();
    assert.equal(kolokasi.results[0].term, 'mengambil keputusan');

    const konkordansi = await (await fetch(
      `${base}/v1/entries?type=konkordansi&q=hamlet`)).json();
    assert.equal(konkordansi.results[0].term, 'Hamlet');
    assert.match(konkordansi.results[0].source, /Domain publik/);

    const klasik = await (await fetch(
      `${base}/v1/entries/klasik/${encodeURIComponent('Gurindam Dua Belas')}`)).json();
    assert.equal(klasik.found, true);
    assert.match(klasik.entry.detail, /Raja Ali Haji/);

    const kutipan = await (await fetch(
      `${base}/v1/entries?type=kutipan&q=${encodeURIComponent('seribu tahun')}`)).json();
    assert.equal(kutipan.results[0].meaning, 'Chairil Anwar');
    assert.ok(!/https?:\/\//.test(kutipan.results[0].source),
      'atribusi member tidak boleh berisi URL');

    // Registry fokus Area G: Wikiquote + Leipzig Corpora.
    const wikiquote = await (await fetch(`${base}/v1/sources/wikiquote`)).json();
    assert.equal(wikiquote.found, true);
    assert.equal(wikiquote.source.category, 'Sastra Domain Publik');
    const leipzig = await (await fetch(`${base}/v1/sources/leipzig-corpora`)).json();
    assert.equal(leipzig.found, true);
    assert.equal(leipzig.source.category, 'Korpus & Contoh Kalimat');
    // Audit Mel1: lisensi Leipzig ambigu = jangan ingest.
    assert.equal(leipzig.source.status, 'jangan-pakai');
    for (const id of ['etymdb', 'wordfreq', 'google-books-ngram',
      'sastrawi', 'cefr-j', 'octanove']) {
      const src = await (await fetch(`${base}/v1/sources/${id}`)).json();
      assert.equal(src.found, true, id);
      assert.ok(src.source.license, id);
    }
    // Provenance per record: source + license ikut respons.
    assert.ok(klasik.entry.license);
    assert.ok(kutipan.results[0].license);

    // Cache namespace Area G boleh.
    for (const key of ['etimologi:bahasa', 'kutipan:chairil', 'klasik:hamlet']) {
      const put = await fetch(
        `${base}/v1/cache-entries/${encodeURIComponent(key)}`, {
          method: 'PUT',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ value: { ok: 1 }, ttl_seconds: 60 }),
        });
      assert.equal(put.status, 200, `key ${key} harus diterima`);
    }
  });
});

await check('key scope + fuzzy + pagination + rate headers', async () => {
  await withServer({
    token: '',
    apiKeys: [
      { name: 'baca', token: 'kunci-baca', scopes: ['entries:read'] },
      { name: 'penuh', token: 'kunci-penuh', scopes: ['*'] },
    ],
  }, async (base) => {
    const noKey = await fetch(`${base}/v1/entries`);
    assert.equal(noKey.status, 401);
    const read = await fetch(`${base}/v1/entries?q=senjaa&limit=50`, {
      headers: { authorization: 'Bearer kunci-baca' },
    });
    assert.equal(read.status, 200);
    assert.equal(read.headers.get('x-api-version'), 'v1');
    assert.ok(read.headers.get('x-ratelimit-limit'));
    const body = await read.json();
    // Fuzzy: typo "senjaa" tetap menemukan "senja".
    assert.ok(body.results.some((x) => x.term === 'senja'));
    assert.equal(body.limit, 50);
    assert.equal(typeof body.has_more, 'boolean');
    assert.ok('next_offset' in body);
    // Scope baca tidak boleh sources/cache-write.
    const sources = await fetch(`${base}/v1/sources`, {
      headers: { authorization: 'Bearer kunci-baca' },
    });
    assert.equal(sources.status, 403);
    assert.equal((await sources.json()).error.code, 'insufficient_scope');
    const put = await fetch(`${base}/v1/cache-entries/kamus:senja`, {
      method: 'PUT',
      headers: {
        authorization: 'Bearer kunci-baca',
        'content-type': 'application/json',
      },
      body: JSON.stringify({ value: 1 }),
    });
    assert.equal(put.status, 403);
    const putFull = await fetch(`${base}/v1/cache-entries/kamus:senja`, {
      method: 'PUT',
      headers: {
        authorization: 'Bearer kunci-penuh',
        'content-type': 'application/json',
      },
      body: JSON.stringify({ value: 1 }),
    });
    assert.equal(putFull.status, 200);
  });
});

await check('kill switch per dataset/sumber', async () => {
  await withServer({ token: '' }, async (base) => {
    const before = await (await fetch(
      `${base}/v1/entries?q=senja&type=kosakata`)).json();
    assert.ok(before.results.some((x) => x.term === 'senja'));
    assert.equal(before.results[0].source_id, 'dataset-subset-akspen');
    const kill = await fetch(
      `${base}/v1/killed-sources/dataset-subset-akspen`,
      { method: 'PUT' });
    assert.equal(kill.status, 200);
    const after = await (await fetch(
      `${base}/v1/entries?q=senja&type=kosakata`)).json();
    assert.equal(after.total, 0);
    const exact = await fetch(`${base}/v1/entries/kosakata/senja`);
    assert.equal(exact.status, 404);
    const list = await (await fetch(`${base}/v1/killed-sources`)).json();
    assert.deepEqual(list.killed, ['dataset-subset-akspen']);
    await fetch(`${base}/v1/killed-sources/dataset-subset-akspen`,
      { method: 'DELETE' });
    const restored = await (await fetch(
      `${base}/v1/entries?q=senja&type=kosakata`)).json();
    assert.ok(restored.total > 0);
  });
});

await check('ingest-jobs status + scope', async () => {
  await withServer({ token: '' }, async (base) => {
    const status = await (await fetch(`${base}/v1/ingest-jobs`)).json();
    assert.equal(status.ok, true);
    assert.equal(typeof status.running, 'boolean');
  });
});

await check('adapter v2.1 fixture + registry/kill switch sumber baru', async () => {
  const ingest = await import('./ingest.mjs');
  // Registry adapter baru terdaftar buat auto-ingest.
  for (const id of ['kaikki-sastra', 'wikipedia-id-ungkapan',
    'kaikki-bahasa-daerah', 'unicode-aksara', 'korpus-kolokasi',
    'wikisumber-kosakata-klasik']) {
    assert.equal(typeof ingest.ADAPTERS[id], 'function', id);
  }
  const meta = {
    bahasa: 'Indonesia', glossBahasa: 'Indonesia',
    source_id: 'kaikki-sastra', source: 'Fixture, CC BY-SA 4.0.',
    license: 'CC BY-SA 4.0',
  };
  const proverb = ingest.classifyKaikkiSastra({
    word: 'nasi sudah menjadi bubur', pos: 'proverb',
    senses: [{ glosses: ['sesuatu yang sudah terlanjur tidak bisa diubah'] }],
  }, meta);
  assert.equal(proverb[0].type, 'idiom');
  assert.match(proverb[0].detail, /kategori: Peribahasa/);
  const literary = ingest.classifyKaikkiSastra({
    word: 'rembulan', pos: 'noun',
    senses: [{ glosses: ['bulan'], tags: ['literary'] }],
  }, meta);
  assert.ok(literary.some((x) => x.type === 'kosakata'));
  const istilah = ingest.classifyKaikkiSastra({
    word: 'fonem', pos: 'noun',
    senses: [{ glosses: ['satuan bunyi terkecil'], topics: ['linguistics'] }],
  }, meta);
  assert.ok(istilah.some((x) => x.type === 'istilah' &&
    /kategori: Linguistik/.test(x.detail)));
  // Bentuk turunan (form-of) tidak jadi entri.
  assert.equal(ingest.classifyKaikkiSastra({
    word: 'bukunya', pos: 'noun',
    senses: [{ glosses: ['form of buku'], tags: ['form-of', 'literary'] }],
  }, meta).length, 0);

  const latin = ingest.parseLatinList(
    ';[[Ab initio]]\n:\'\'Sejak semula\'\'.\n;[[Ad hoc]]\n:Untuk tujuan khusus.');
  assert.deepEqual(latin.map((x) => x.term), ['Ab initio', 'Ad hoc']);
  assert.match(latin[0].meaning, /Sejak semula/);
  const belanda = ingest.parseDutchList(
    '* "[[Als de kat van huis is, dansen de muizen op tafel]]."');
  assert.equal(belanda.length, 1);
  const majas = ingest.parseMajasList(
    '* [[Metafora]]: Perbandingan langsung tanpa kata pembanding.');
  assert.equal(majas[0].term, 'Metafora');

  const aksara = ingest.unicodeAksaraEntries([
    'A98F;JAVANESE LETTER KA;Lo;0;L;;;;;N;;;;;',
    '0041;LATIN CAPITAL LETTER A;Lu;0;L;;;;;N;;;;;',
  ]);
  assert.equal(aksara.length, 1);
  assert.equal(aksara[0].type, 'aksara');
  assert.match(aksara[0].detail, /aksara: Jawa/);
  assert.equal(aksara[0].license, 'Unicode License v3');

  const kolokasi = ingest.computeCollocations([{
    sentences: [
      'Ia mengambil keputusan besar hari ini.',
      'Kami mengambil keputusan bersama kemarin.',
      'Dia mengambil keputusan penting itu.',
      'Kucing tidur di dapur.',
      ...Array.from({ length: 30 }, (_, i) =>
        `Burung terbang melintasi sawah hijau nomor ${i} pagi ini.`),
    ],
    korpus: 'Fixture', source: 'Fixture, CC BY 2.0 FR.',
    license: 'CC BY 2.0 FR',
  }], new Set(['mengambil', 'keputusan', 'besar', 'bersama', 'penting']));
  assert.ok(kolokasi.some((x) => x.term === 'mengambil keputusan' &&
    x.type === 'kolokasi' && x.example.includes('mengambil keputusan')));

  const daerah = ingest.regionalEntry({
    word: 'sugeng', pos: 'adj', senses: [{ glosses: ['selamat'] }],
  }, 'Jawa', 'Indonesia');
  assert.equal(daerah.type, 'bahasa-daerah');
  assert.match(daerah.detail, /bahasa: Jawa/);

  await withServer({ token: '' }, async (base) => {
    const health = await (await fetch(`${base}/health`)).json();
    assert.ok(health.datasets.istilah >= 10);
    assert.ok(health.sources >= 38);
    for (const id of ['kaikki-sastra', 'wikipedia-id-ungkapan',
      'kaikki-bahasa-daerah', 'unicode-aksara', 'korpus-kolokasi',
      'wikisumber-kosakata-klasik']) {
      const src = await (await fetch(`${base}/v1/sources/${id}`)).json();
      assert.equal(src.found, true, id);
      assert.ok(src.source.license, id);
      assert.equal(src.source.status, 'ter-ingest', id);
    }
    const istilahSeed = await (await fetch(
      `${base}/v1/entries/istilah/metafora`)).json();
    assert.equal(istilahSeed.found, true);
    // Cache namespace istilah boleh.
    const put = await fetch(
      `${base}/v1/cache-entries/${encodeURIComponent('istilah:metafora')}`, {
        method: 'PUT',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ value: { ok: 1 }, ttl_seconds: 60 }),
      });
    assert.equal(put.status, 200);
    // Kill switch source_id baru diterima endpoint.
    const kill = await fetch(
      `${base}/v1/killed-sources/kaikki-sastra`, { method: 'PUT' });
    assert.equal(kill.status, 200);
    const list = await (await fetch(`${base}/v1/killed-sources`)).json();
    assert.deepEqual(list.killed, ['kaikki-sastra']);
  });
});

console.log(`\n${passed} kelompok test lolos`);
