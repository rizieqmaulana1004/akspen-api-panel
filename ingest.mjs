// AKSPEN API Panel — pipeline ingest dataset besar.
// Narik sumber berlisensi, saring, simpan NDJSON per sumber di
// data-store/ + manifest.json (provenance/license per record di
// tiap baris). Jalan: node ingest.mjs [source_id ...]
// Tanpa argumen = semua sumber. Update dataset = jalanin lagi /
// POST /v1/ingest-jobs / restart panel (auto bila basi >30 hari).
// TIDAK ada secret/AI/data member di sini: dataset publik saja.

import fs from 'node:fs';
import path from 'node:path';
import zlib from 'node:zlib';
import readline from 'node:readline';
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const ROOT = path.dirname(fileURLToPath(import.meta.url));
const STORE = process.env.DATA_STORE_DIR || path.join(ROOT, 'data-store');
fs.mkdirSync(STORE, { recursive: true });

const UA = { 'user-agent': 'AKSPEN-API-Panel/2.0 (dataset ingest; komunitas belajar)' };

async function fetchStream(url) {
  const res = await fetch(url, { headers: UA, redirect: 'follow' });
  if (!res.ok) throw new Error(`HTTP ${res.status} ${url}`);
  return res.body;
}

async function* linesFrom(url, decompress) {
  let stream = await fetchStream(url);
  const { Readable } = await import('node:stream');
  let node = Readable.fromWeb(stream);
  if (decompress === 'gz') node = node.pipe(zlib.createGunzip());
  if (decompress === 'bz2') {
    try {
      const unbzip2 = (await import('unbzip2-stream')).default;
      node = node.pipe(unbzip2());
    } catch {
      const proc = spawn('bunzip2', ['-dc']);
      node.pipe(proc.stdin);
      node = proc.stdout;
    }
  }
  const rl = readline.createInterface({ input: node, crlfDelay: Infinity });
  yield* rl;
}

async function fetchText(url) {
  const res = await fetch(url, { headers: UA, redirect: 'follow' });
  if (!res.ok) throw new Error(`HTTP ${res.status} ${url}`);
  return res.text();
}

const clean = (s, max = 600) =>
  String(s || '').replace(/\s+/g, ' ').trim().slice(0, max);

// Penulis NDJSON per sumber: tulis ke .tmp lalu rename atomik,
// dataset lama tetap utuh kalau ingest gagal di tengah.
class Sink {
  constructor(sourceId) {
    this.sourceId = sourceId;
    this.tmp = path.join(STORE, `${sourceId}.ndjson.tmp`);
    this.out = fs.createWriteStream(this.tmp);
    this.count = 0;
    this.perType = {};
  }
  add(entry) {
    if (!entry.term || !entry.type) return;
    this.out.write(JSON.stringify(entry) + '\n');
    this.count += 1;
    this.perType[entry.type] = (this.perType[entry.type] || 0) + 1;
  }
  async done() {
    await new Promise((r) => this.out.end(r));
    fs.renameSync(this.tmp, path.join(STORE, `${this.sourceId}.ndjson`));
    return { count: this.count, per_type: this.perType };
  }
  async abort() {
    this.out.destroy();
    try { fs.unlinkSync(this.tmp); } catch {}
  }
}

// ---------- Adapter sumber ----------

async function ingestFrequency(sink) {
  // FrequencyWords (OpenSubtitles) id+en 50k, CC BY-SA 4.0.
  for (const [lang, label] of [['id', 'Indonesia'], ['en', 'Inggris']]) {
    const url = `https://raw.githubusercontent.com/hermitdave/FrequencyWords/master/content/2018/${lang}/${lang}_50k.txt`;
    let rank = 0;
    for await (const line of linesFrom(url)) {
      const [word, count] = line.trim().split(/\s+/);
      if (!word) continue;
      rank += 1;
      sink.add({
        type: 'frekuensi', term: word,
        meaning: `Kata ${label} peringkat frekuensi #${rank}`,
        example: '', detail: `bahasa: ${lang}; kemunculan korpus: ${count || ''}`,
        source_id: 'frequencywords',
        source: 'Data frekuensi: FrequencyWords (OpenSubtitles), CC BY-SA 4.0.',
        license: 'CC BY-SA 4.0',
      });
    }
  }
}

async function ingestUnimorph(sink) {
  // UniMorph ind/eng: lemma \t form \t features. Kelompokkan per lemma.
  // Inggris UniMorph ratusan ribu lemma: saring ke kosakata
  // frekuensi 50k supaya panel ringan dan relevan buat belajar.
  const enVocab = new Set();
  for await (const line of linesFrom(
    'https://raw.githubusercontent.com/hermitdave/FrequencyWords/master/content/2018/en/en_50k.txt')) {
    const w = line.trim().split(/\s+/)[0];
    if (w) enVocab.add(w.toLowerCase());
  }
  for (const lang of ['ind', 'eng']) {
    const url = `https://raw.githubusercontent.com/unimorph/${lang}/master/${lang}`;
    const byLemma = new Map();
    for await (const line of linesFrom(url)) {
      const [lemma, form, feats] = line.split('\t');
      if (!lemma || !form) continue;
      if (lang === 'eng' && !enVocab.has(lemma.toLowerCase())) continue;
      if (!byLemma.has(lemma)) byLemma.set(lemma, []);
      const arr = byLemma.get(lemma);
      if (arr.length < 24) arr.push(feats ? `${form} (${feats})` : form);
    }
    for (const [lemma, forms] of byLemma) {
      sink.add({
        type: 'konjugasi', term: lemma,
        meaning: `Bentuk kata ${lang === 'ind' ? 'Indonesia' : 'Inggris'}: ${lemma}`,
        example: '', detail: forms.join(', ').slice(0, 900),
        source_id: 'unimorph',
        source: 'Data morfologi: UniMorph, CC BY-SA 3.0.',
        license: 'CC BY-SA 3.0',
      });
    }
  }
}

async function ingestUD(sink) {
  // Universal Dependencies GSD (id) + EWT (en), CC BY-SA 4.0.
  const files = [
    ['id', 'https://raw.githubusercontent.com/UniversalDependencies/UD_Indonesian-GSD/master/id_gsd-ud-train.conllu'],
    ['en', 'https://raw.githubusercontent.com/UniversalDependencies/UD_English-EWT/master/en_ewt-ud-train.conllu'],
  ];
  for (const [lang, url] of files) {
    let sentence = '', tokens = [];
    const flush = () => {
      if (sentence && tokens.length >= 3) {
        sink.add({
          type: 'tata-bahasa', term: clean(sentence, 160),
          meaning: tokens.map((t) => `${t.form}/${t.upos}`).join(' ').slice(0, 900),
          example: clean(sentence, 400),
          detail: `bahasa: ${lang}; dependensi: ` +
            tokens.map((t) => `${t.form}→${t.head}:${t.deprel}`).join(' ').slice(0, 600),
          source_id: 'universal-dependencies',
          source: 'Data tata bahasa: Universal Dependencies (GSD/EWT), CC BY-SA 4.0.',
          license: 'CC BY-SA 4.0',
        });
      }
      sentence = ''; tokens = [];
    };
    for await (const line of linesFrom(url)) {
      if (!line.trim()) { flush(); continue; }
      if (line.startsWith('# text =')) { sentence = line.slice(8).trim(); continue; }
      if (line.startsWith('#')) continue;
      const p = line.split('\t');
      if (p.length >= 8 && /^\d+$/.test(p[0])) {
        tokens.push({ form: p[1], upos: p[3], head: p[6], deprel: p[7] });
      }
    }
    flush();
  }
}

async function ingestKaikkiId(sink) {
  // Kaikki/Wiktextract kamus Indonesia (en.wiktionary), CC BY-SA 4.0.
  const url = 'https://kaikki.org/dictionary/Indonesian/kaikki.org-dictionary-Indonesian.jsonl.gz';
  for await (const line of linesFrom(url, 'gz')) {
    if (!line.trim()) continue;
    let e;
    try { e = JSON.parse(line); } catch { continue; }
    const word = clean(e.word, 100);
    if (!word) continue;
    const senses = (e.senses || []).slice(0, 4);
    const glosses = senses.flatMap((s) => s.glosses || []).slice(0, 4);
    const examples = senses.flatMap((s) => (s.examples || []).map((x) => x.text)).filter(Boolean);
    if (glosses.length) {
      sink.add({
        type: 'kamus-id', term: word,
        meaning: clean(glosses.join('; '), 700),
        example: clean(examples[0] || '', 300),
        detail: clean(`kelas kata: ${e.pos || ''}` +
          ((e.forms || []).length
            ? `; bentuk: ${e.forms.slice(0, 12).map((f) => f.form).join(', ')}` : ''), 700),
        source_id: 'wiktionary-kaikki',
        source: 'Data kamus: Wiktionary via Kaikki/Wiktextract, CC BY-SA 4.0.',
        license: 'CC BY-SA 4.0',
      });
    }
    const ipa = (e.sounds || []).map((s) => s.ipa).filter(Boolean)[0];
    if (ipa) {
      sink.add({
        type: 'ipa', term: word, meaning: clean(glosses[0] || '', 300),
        example: '', detail: clean(ipa, 120),
        source_id: 'wiktionary-kaikki',
        source: 'Data fonetik: Wiktionary via Kaikki/Wiktextract, CC BY-SA 4.0.',
        license: 'CC BY-SA 4.0',
      });
    }
    if (e.etymology_text) {
      sink.add({
        type: 'etimologi', term: word,
        meaning: clean(e.etymology_text, 800),
        example: '', detail: clean(`kelas kata: ${e.pos || ''}`, 120),
        source_id: 'wiktionary-kaikki',
        source: 'Data etimologi: Wiktionary via Kaikki/Wiktextract, CC BY-SA 4.0.',
        license: 'CC BY-SA 4.0',
      });
    }
  }
}

// (ingestKaikkiIdRaw dipanggil dari adapter wiktionary-kaikki di bawah)
async function ingestTatoeba(sink) {
  // Tatoeba pasangan Indonesia-Inggris, CC BY 2.0 FR.
  const base = 'https://downloads.tatoeba.org/exports/per_language';
  const eng = new Map();
  for await (const line of linesFrom(`${base}/eng/eng_sentences.tsv.bz2`, 'bz2')) {
    const [id, , text] = line.split('\t');
    if (id && text) eng.set(id, text);
  }
  const ind = new Map();
  for await (const line of linesFrom(`${base}/ind/ind_sentences.tsv.bz2`, 'bz2')) {
    const [id, , text] = line.split('\t');
    if (id && text) ind.set(id, text);
  }
  for await (const line of linesFrom(`${base}/ind/ind-eng_links.tsv.bz2`, 'bz2')) {
    const [idId, enId] = line.trim().split('\t');
    const idText = ind.get(idId);
    const enText = eng.get(enId);
    if (!idText || !enText) continue;
    sink.add({
      type: 'contoh', term: clean(idText, 300),
      meaning: clean(enText, 300), example: clean(idText, 300),
      detail: 'pasangan kalimat Indonesia-Inggris',
      source_id: 'tatoeba',
      source: 'Contoh kalimat: Tatoeba, CC BY 2.0 FR.',
      license: 'CC BY 2.0 FR',
    });
  }
}

async function ingestCefr(sink) {
  // CEFR-J A1-B2 (sitasi Tono Laboratory) + Octanove C1-C2 CC BY-SA.
  const files = [
    ['cefr-j', 'https://raw.githubusercontent.com/openlanguageprofiles/olp-en-cefrj/master/cefrj-vocabulary-profile-1.5.csv',
      'Level kata: CEFR-J Wordlist (Tono Laboratory, TUFS).',
      'Gratis riset+komersial dengan sitasi (Tono Laboratory, TUFS)'],
    ['octanove', 'https://raw.githubusercontent.com/openlanguageprofiles/olp-en-cefrj/master/octanove-vocabulary-profile-c1c2-1.0.csv',
      'Level kata: Octanove Vocabulary Profile, CC BY-SA 4.0.', 'CC BY-SA 4.0'],
  ];
  for (const [sourceId, url, source, license] of files) {
    let first = true;
    for await (const line of linesFrom(url)) {
      if (first) { first = false; continue; }
      const [headword, pos, level] = line.split(',');
      if (!headword || !level) continue;
      sink.add({
        type: 'cefr', term: clean(headword, 100),
        meaning: `Level CEFR ${level.trim()}`,
        example: '', detail: clean(`kelas kata: ${pos || ''}; level: ${level.trim()}`, 160),
        source_id: sourceId, source, license,
      });
    }
  }
}

// Zip reader minimal (stored + deflate) buat OEWN JSON.
async function fetchZipEntries(url) {
  const res = await fetch(url, { headers: UA, redirect: 'follow' });
  if (!res.ok) throw new Error(`HTTP ${res.status} ${url}`);
  const buf = Buffer.from(await res.arrayBuffer());
  // End of central directory: cari signature dari belakang.
  let eocd = -1;
  for (let i = buf.length - 22; i >= 0; i--) {
    if (buf.readUInt32LE(i) === 0x06054b50) { eocd = i; break; }
  }
  if (eocd < 0) throw new Error('zip tidak sah');
  const count = buf.readUInt16LE(eocd + 10);
  let off = buf.readUInt32LE(eocd + 16);
  const files = new Map();
  for (let n = 0; n < count; n++) {
    const method = buf.readUInt16LE(off + 10);
    const compSize = buf.readUInt32LE(off + 20);
    const nameLen = buf.readUInt16LE(off + 28);
    const extraLen = buf.readUInt16LE(off + 30);
    const commentLen = buf.readUInt16LE(off + 32);
    const localOff = buf.readUInt32LE(off + 42);
    const name = buf.toString('utf8', off + 46, off + 46 + nameLen);
    const lNameLen = buf.readUInt16LE(localOff + 26);
    const lExtraLen = buf.readUInt16LE(localOff + 28);
    const dataStart = localOff + 30 + lNameLen + lExtraLen;
    const comp = buf.subarray(dataStart, dataStart + compSize);
    if (name.endsWith('.json')) {
      files.set(name, method === 8
        ? zlib.inflateRawSync(comp).toString('utf8')
        : comp.toString('utf8'));
    }
    off += 46 + nameLen + extraLen + commentLen;
  }
  return files;
}

async function ingestWordNet(sink) {
  // Open English WordNet 2026 JSON, CC BY 4.0.
  const files = await fetchZipEntries(
    'https://en-word.net/downloads/english-wordnet-2026-json.zip');
  const synsets = new Map();
  for (const [name, text] of files) {
    if (/entries-/.test(name)) continue;
    const data = JSON.parse(text);
    for (const [id, syn] of Object.entries(data)) {
      synsets.set(id, syn);
    }
  }
  for (const [name, text] of files) {
    if (!/entries-/.test(name)) continue;
    const data = JSON.parse(text);
    for (const [word, byPos] of Object.entries(data)) {
      for (const [pos, info] of Object.entries(byPos)) {
        const defs = [];
        const syns = new Set();
        const examples = [];
        for (const sense of (info.sense || []).slice(0, 6)) {
          const syn = synsets.get(sense.synset);
          if (!syn) continue;
          if (syn.definition?.[0]) defs.push(syn.definition[0]);
          for (const m of syn.members || []) if (m !== word) syns.add(m);
          for (const ex of syn.example || []) {
            examples.push(typeof ex === 'string' ? ex : ex.text);
          }
        }
        if (!defs.length) continue;
        const ipa = info.pronunciation?.[0]?.value;
        sink.add({
          type: 'kamus-en', term: clean(word, 100),
          meaning: clean(defs.slice(0, 4).join('; '), 800),
          example: clean(examples.filter(Boolean)[0] || '', 300),
          detail: clean(`kelas kata: ${pos}` +
            (ipa ? `; IPA: /${ipa}/` : '') +
            (syns.size ? `; sinonim: ${[...syns].slice(0, 10).join(', ')}` : ''), 700),
          source_id: 'open-english-wordnet',
          source: 'Data kamus Inggris: Open English WordNet, CC BY 4.0.',
          license: 'CC BY 4.0',
        });
      }
    }
  }
}

async function ingestEtymDB(sink) {
  // EtymDB (Wiktionary) CC BY-SA: relasi asal kata id/en/ms.
  const keepLangs = new Set(['id', 'en', 'ms', 'sa', 'ar', 'nl', 'pt',
    'la', 'el', 'fa', 'zh', 'ja', 'fr', 'es', 'de', 'it', 'hi', 'ta',
    'jv', 'su', 'min', 'ace', 'bug', 'ban', 'mad', 'gor', 'bjn']);
  const values = new Map();
  const raw = 'https://raw.githubusercontent.com/clefourrier/EtymDB/master/data/split_etymdb';
  for await (const line of linesFrom(`${raw}/etymdb_values.csv`)) {
    const p = line.split('\t');
    if (p.length < 4 || !keepLangs.has(p[1])) continue;
    values.set(p[0], { lang: p[1], lexeme: p[3], gloss: p[4] || '' });
  }
  const seen = new Set();
  for await (const line of linesFrom(`${raw}/etymdb_links_info.csv`)) {
    const [rel, childIx, parentIx] = line.split('\t');
    const child = values.get(childIx);
    const parent = values.get(parentIx);
    if (!child || !parent) continue;
    if (!['id', 'en', 'ms'].includes(child.lang)) continue;
    const key = `${child.lang}:${child.lexeme}:${parent.lang}:${parent.lexeme}`;
    if (seen.has(key)) continue;
    seen.add(key);
    sink.add({
      type: 'etimologi', term: clean(child.lexeme, 100),
      meaning: clean(
        `Berasal dari bahasa ${parent.lang} “${parent.lexeme}”` +
        (parent.gloss ? ` (${parent.gloss})` : '') + ` — relasi: ${rel}`, 500),
      example: '', detail: clean(`bahasa kata: ${child.lang}; asal: ${parent.lang}`, 160),
      source_id: 'etymdb',
      source: 'Data etimologi: EtymDB (Fourrier & Sagot) dari Wiktionary, CC BY-SA.',
      license: 'CC BY-SA',
    });
  }
}

// Penulis domain publik Indonesia (wafat <=1955, UU 28/2014 hidup+70).
const PD_AUTHORS = [
  'Chairil Anwar', 'Amir Hamzah', 'Raja Ali Haji', 'Raden Ajeng Kartini',
  'Kartini', 'Abdullah bin Abdul Kadir Munsyi', 'Munshi Abdullah',
  'Colliq Pujié', 'Tjokroaminoto', 'H.O.S. Tjokroaminoto', 'Tan Malaka',
  'Agus Salim', 'Kahlil Gibran', 'Mark Twain', 'Victor Hugo',
  'Grazia Deledda', 'Multatuli', 'Eduard Douwes Dekker',
  'W.R. Soepratman', 'Tulis Sutan Sati', 'Sutan Sati',
];

function cleanWikitext(text) {
  return String(text || '')
    .replace(/\{\{header[\s\S]*?\}\}/g, '')
    .replace(/<\/?poem>/g, '')
    .replace(/\[\[(?:[^|\]]*\|)?([^\]]*)\]\]/g, '$1')
    .replace(/\{\{[^}]*\}\}/g, '')
    .replace(/<[^>]+>/g, '')
    .replace(/'{2,3}/g, '')
    .replace(/\n{3,}/g, '\n\n')
    .trim();
}

// Parse dump Wikimedia XML streaming sederhana (title + text).
async function* wikiDump(url) {
  let title = '', inText = false, buf = '';
  for await (const line of linesFrom(url, 'bz2')) {
    const t = line.match(/<title>([^<]*)<\/title>/);
    if (t) title = t[1];
    if (line.includes('<text')) {
      inText = true;
      buf = line.replace(/^.*?<text[^>]*>/, '');
      if (line.includes('</text>')) {
        yield { title, text: buf.replace(/<\/text>.*$/, '') };
        inText = false; buf = '';
      }
      continue;
    }
    if (inText) {
      if (line.includes('</text>')) {
        buf += '\n' + line.replace(/<\/text>.*$/, '');
        yield { title, text: buf };
        inText = false; buf = '';
      } else buf += '\n' + line;
    }
  }
}

const xmlUnescape = (s) => String(s || '')
  .replace(/&lt;/g, '<').replace(/&gt;/g, '>')
  .replace(/&quot;/g, '"').replace(/&amp;/g, '&');

async function ingestWikisource(sink) {
  const url = 'https://dumps.wikimedia.org/idwikisource/latest/idwikisource-latest-pages-articles.xml.bz2';
  for await (const page of wikiDump(url)) {
    if (page.title.includes(':')) continue;
    const text = xmlUnescape(page.text);
    const author = (text.match(/author\s*=\s*([^|}]+)/) || [])[1]?.trim();
    if (!author || !PD_AUTHORS.some((a) =>
      author.toLowerCase().includes(a.toLowerCase()))) continue;
    const body = cleanWikitext(text);
    if (body.length < 80) continue;
    // Buang halaman tabel/gambar/dokumen yang bersihnya jelek.
    if (/style=|frameless|colspan|\{\|/.test(body.slice(0, 600))) continue;
    sink.add({
      type: 'klasik', term: clean(page.title, 160),
      meaning: clean(`${author} — karya domain publik`, 200),
      example: clean(body.split('\n').filter(Boolean)[0] || '', 300),
      detail: clean(body, 1800),
      source_id: 'wikisource',
      source: `Teks: ${author} via Wikisumber, karya domain publik; suntingan CC BY-SA 4.0.`,
      license: 'Domain publik (karya) / CC BY-SA 4.0 (suntingan)',
    });
    // Konkordansi: baris-baris karya sebagai entri konteks.
    for (const line of body.split('\n')) {
      const l = line.trim();
      if (l.length < 25 || l.length > 220) continue;
      sink.add({
        type: 'konkordansi', term: clean(l, 220),
        meaning: clean(`${page.title} — ${author}`, 200),
        example: clean(l, 220), detail: 'baris karya klasik domain publik',
        source_id: 'wikisource',
        source: `Teks: ${author} via Wikisumber, karya domain publik; suntingan CC BY-SA 4.0.`,
        license: 'Domain publik (karya) / CC BY-SA 4.0 (suntingan)',
      });
    }
  }
}

async function ingestWikiquote(sink) {
  const url = 'https://dumps.wikimedia.org/idwikiquote/latest/idwikiquote-latest-pages-articles.xml.bz2';
  for await (const page of wikiDump(url)) {
    if (!PD_AUTHORS.some((a) =>
      page.title.toLowerCase() === a.toLowerCase())) continue;
    const text = xmlUnescape(page.text);
    const quotes = [];
    for (const m of text.matchAll(/\{\{cquote\|([^}]+)\}\}/g)) {
      quotes.push(m[1].split('|')[0]);
    }
    for (const line of text.split('\n')) {
      if (line.startsWith('* ') && line.length > 40) {
        quotes.push(line.slice(2));
      }
    }
    for (const q of quotes) {
      const body = cleanWikitext(q.replace(/<br\s*\/?>/g, ' '));
      if (body.length < 30 || body.length > 600) continue;
      if (/https?:|gridpop|merdeka\.com|diarymotivasi/i.test(q)) continue;
      sink.add({
        type: 'kutipan', term: clean(body, 220),
        meaning: clean(page.title, 120), example: clean(body, 400),
        detail: 'kutipan penulis domain publik',
        source_id: 'wikiquote',
        source: `Kutipan: ${page.title} via Wikikutip, karya domain publik; kompilasi CC BY-SA 4.0.`,
        license: 'Domain publik (karya) / CC BY-SA 4.0 (kompilasi)',
      });
    }
  }
}

const SE_BOOKS = [
  'lewis-carroll_alices-adventures-in-wonderland',
  'jane-austen_pride-and-prejudice', 'charles-dickens_a-tale-of-two-cities',
  'edgar-allan-poe_poems', 'mary-shelley_frankenstein',
  'oscar-wilde_the-picture-of-dorian-gray', 'mark-twain_the-adventures-of-huckleberry-finn',
  'arthur-conan-doyle_the-adventures-of-sherlock-holmes',
  'bram-stoker_dracula', 'h-g-wells_the-time-machine',
  'robert-louis-stevenson_treasure-island', 'emily-bronte_wuthering-heights',
  'charlotte-bronte_jane-eyre', 'herman-melville_moby-dick',
  'nathaniel-hawthorne_the-scarlet-letter', 'fyodor-dostoevsky_crime-and-punishment_constance-garnett',
  'leo-tolstoy_war-and-peace', 'victor-hugo_les-miserables_isabel-f-hapgood',
  'alexandre-dumas_the-count-of-monte-cristo_chapman-and-hall', 'jules-verne_twenty-thousand-leagues-under-the-seas',
  'miguel-de-cervantes-saavedra_don-quixote_john-ormsby', 'dante-alighieri_the-divine-comedy_henry-wadsworth-longfellow',
  'william-shakespeare_hamlet', 'william-shakespeare_romeo-and-juliet',
  'homeros_the-odyssey', 'plato_the-republic',
  'sun-tzu_the-art-of-war_lionel-giles', 'marcus-aurelius_meditations_george-long',
  'kahlil-gibran_the-prophet', 'rabindranath-tagore_gitanjali',
];

async function ingestStandardEbooks(sink) {
  for (const slug of SE_BOOKS) {
    try {
      const base = `https://raw.githubusercontent.com/standardebooks/${slug}/master/src/epub`;
      const opf = await fetchText(`${base}/content.opf`);
      const title = clean((opf.match(/<dc:title[^>]*>([^<]+)/) || [])[1] || slug, 160);
      const author = clean((opf.match(/<dc:creator[^>]*>([^<]+)/) || [])[1] || '', 120);
      let chapter = '';
      for (const name of ['chapter-1.xhtml', 'chapter-1-1.xhtml', 'part-1-chapter-1.xhtml']) {
        try { chapter = await fetchText(`${base}/text/${name}`); break; } catch {}
      }
      const body = clean(chapter.replace(/<[^>]+>/g, ' '), 4000);
      if (body.length < 200) continue;
      sink.add({
        type: 'klasik', term: title,
        meaning: clean(`${author} — sastra klasik domain publik`, 200),
        example: clean(body, 400), detail: body,
        source_id: 'standard-ebooks',
        source: `Teks: ${author} via Standard Ebooks, domain publik; kontribusi CC0.`,
        license: 'Domain publik / CC0 1.0',
      });
    } catch (err) {
      console.error(`standard-ebooks ${slug}: ${err.message}`);
    }
  }
}

async function ingestKaikkiIdRaw(sink) {
  // Raw extract id.wiktionary: gloss Bahasa Indonesia, CC BY-SA 4.0.
  const url = 'https://kaikki.org/dictionary/downloads/id/id-extract.jsonl.gz';
  for await (const line of linesFrom(url, 'gz')) {
    if (!line.trim()) continue;
    let e;
    try { e = JSON.parse(line); } catch { continue; }
    if (e.lang_code !== 'id' || !e.word) continue;
    const senses = (e.senses || []).slice(0, 4);
    const glosses = senses.flatMap((x) => x.glosses || []).slice(0, 4);
    if (!glosses.length) continue;
    const examples = senses.flatMap((x) => (x.examples || []).map((y) => y.text)).filter(Boolean);
    sink.add({
      type: 'kamus-id', term: clean(e.word, 100),
      meaning: clean(glosses.join('; '), 700),
      example: clean(examples[0] || '', 300),
      detail: clean(`kelas kata: ${e.pos_title || e.pos || ''}; gloss Indonesia`, 200),
      source_id: 'wiktionary-kaikki',
      source: 'Data kamus: Wikikamus via Kaikki/Wiktextract, CC BY-SA 4.0.',
      license: 'CC BY-SA 4.0',
    });
  }
}

const ADAPTERS = {
  wikisource: ingestWikisource,
  wikiquote: ingestWikiquote,
  'standard-ebooks': ingestStandardEbooks,
  'open-english-wordnet': ingestWordNet,
  etymdb: ingestEtymDB,
  tatoeba: ingestTatoeba,
  cefr: ingestCefr,
  frequencywords: ingestFrequency,
  unimorph: ingestUnimorph,
  'universal-dependencies': ingestUD,
  'wiktionary-kaikki': async (sink) => { await ingestKaikkiId(sink); await ingestKaikkiIdRaw(sink); },
};

// ---------- Runner ----------
const wanted = process.argv.slice(2).filter((a) => !a.startsWith('-'));
const ids = wanted.length ? wanted : Object.keys(ADAPTERS);
const manifestPath = path.join(STORE, 'manifest.json');
let manifest = { per_source: {}, total: 0 };
try { manifest = JSON.parse(fs.readFileSync(manifestPath, 'utf8')); } catch {}

let failures = 0;
for (const id of ids) {
  const fn = ADAPTERS[id];
  if (!fn) { console.error(`sumber tidak dikenal: ${id}`); failures += 1; continue; }
  const sink = new Sink(id);
  const t0 = Date.now();
  try {
    await fn(sink);
    const result = await sink.done();
    manifest.per_source[id] = {
      ...result, finished_at: new Date().toISOString(),
      seconds: Math.round((Date.now() - t0) / 1000),
    };
    console.log(`ok ${id}: ${result.count} entri`, result.per_type);
  } catch (err) {
    failures += 1;
    await sink.abort();
    console.error(`gagal ${id}: ${err.message} (dataset lama dipertahankan)`);
  }
}
manifest.total = Object.values(manifest.per_source)
  .reduce((sum, s) => sum + (s.count || 0), 0);
manifest.finished_at = new Date().toISOString();
fs.writeFileSync(manifestPath, JSON.stringify(manifest, null, 2));
console.log(`manifest: total ${manifest.total} entri ingest`);
process.exit(failures && manifest.total === 0 ? 1 : 0);
