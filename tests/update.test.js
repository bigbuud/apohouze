'use strict';
// Tests for the medicine updater helpers. Run: npm test
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const os = require('os');
const path = require('path');

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'apohouze-test-'));
process.env.APOHOUZE_DATA_DIR = tmp;
const U = require('../update.js');

const countryFile = (n) => `const MEDICINES = [\n${Array.from({ length: n }, (_, i) =>
  `  { name: "Existing ${i}", generic: "", category: "Pain & Fever", form: "Tablet", rx: false },`).join('\n')}\n];\nconst CATEGORIES = [];\nmodule.exports = { MEDICINES, CATEGORIES };\n`;

test('parseCsv: quoted separators, quotes, line breaks, CRLF', () => {
  const t = U.parseCsv('Name;Form\r\n"Foo; forte";"Tab ""A"""\r\n"Multi\nline";Cream\r\n', ';');
  assert.deepStrictEqual(t, [['Name', 'Form'], ['Foo; forte', 'Tab "A"'], ['Multi\nline', 'Cream']]);
});

test('parseCsv: a stray quote inside an unquoted field does not swallow the file', () => {
  const t = U.parseCsv('a,b\nTube 5" long,x\nnext,y', ',');
  assert.strictEqual(t.length, 3);
  assert.deepStrictEqual(t[1], ['Tube 5" long', 'x']);
});

test('parseCsv: no trailing newline, blank lines ignored', () => {
  assert.deepStrictEqual(U.parseCsv('a|b\n\n1|2', '|'), [['a', 'b'], ['1', '2']]);
});

test('parseTable: falls back to a plain split when the parser loses rows', () => {
  const text = 'a,b\n"open,1\nx,2\ny,3\nz,4\nw,5\nv,6\nu,7\nt,8\ns,9\nr,10';
  const t = U.parseTable(text, ',');
  assert.strictEqual(t.length, 11);
});

test('atcToCategory: specific groups beat the 3-character map', () => {
  assert.strictEqual(U.atcToCategory('N02CC01'), 'Migraine');
  assert.strictEqual(U.atcToCategory('N02BE01'), 'Pain & Fever');
  assert.strictEqual(U.atcToCategory('N07BA01'), 'Smoking Cessation');
  assert.strictEqual(U.atcToCategory('N07BB04'), 'Nervous System');
  assert.strictEqual(U.atcToCategory('A01AA01'), 'Oral Care');
  assert.strictEqual(U.atcToCategory('D07AA02'), 'Corticosteroids');
  assert.strictEqual(U.atcToCategory(''), null);
  assert.strictEqual(U.atcToCategory('Z99'), null);
});

test('processRows: adds new, keeps uncategorised as Other, skips existing, file stays loadable', () => {
  fs.writeFileSync(path.join(tmp, 'xx.js'), countryFile(3));
  const country = { names: new Set(['existing 0', 'existing 1', 'existing 2']) };
  const rows = [
    { Name: 'Existing 1', 'ATC code': 'N02BE01', 'Pharmaceutical form': 'Tablet' },
    { Name: 'Cremicort 1% crème; "forte"', 'ATC code': 'D07AA02', 'Pharmaceutical form': 'Cream' },
    { Name: 'No Code Product', 'ATC code': '', 'Pharmaceutical form': 'Tablet' },
    { Name: 'Odd Group', 'ATC code': 'Q99ZZ', 'Pharmaceutical form': 'Tablet' },
    { Name: 'Triptan X', 'ATC code': 'N02CC01', 'Pharmaceutical form': 'Tablet' },
    { Name: 'Scanner Tracer 74 MBq/ml inj. sol.', 'ATC code': 'V09AB01', 'Pharmaceutical form': 'Injection' },
    { Name: 'Kit for radiopharm. prep.', 'ATC code': '', 'Pharmaceutical form': 'Injection' },
    { Name: 'Hospital Item BNF', 'ATC code': '0901010', 'Pharmaceutical form': 'Injection' },
  ];
  const added = U.processRows(rows, country, 'xx');
  assert.strictEqual(added, 4);
  const src = fs.readFileSync(path.join(tmp, 'xx.js'), 'utf8');
  assert.strictEqual(U.countMedicines(src), 7);
  const { MEDICINES } = (() => { const m = { exports: {} }; new Function('module', src)(m); return m.exports; })();
  const c = MEDICINES.find(x => x.name.startsWith('Cremicort'));
  assert.strictEqual(c.category, 'Corticosteroids');
  assert.strictEqual(c.form, 'Cream');
  assert.strictEqual(c.name, 'Cremicort 1% crème; "forte"');
  assert.strictEqual(MEDICINES.find(x => x.name === 'Triptan X').category, 'Migraine');
  assert.strictEqual(MEDICINES.find(x => x.name === 'No Code Product').category, 'Other');
  assert.strictEqual(MEDICINES.find(x => x.name === 'Odd Group').category, 'Other');
  for (const hidden of ['Scanner Tracer 74 MBq/ml inj. sol.', 'Kit for radiopharm. prep.', 'Hospital Item BNF']) assert.ok(!MEDICINES.some(x => x.name === hidden), hidden + ' should be skipped');
});

test('parseFile: semicolons inside quoted names do not shift the columns', () => {
  fs.writeFileSync(path.join(tmp, 'yy.js'), countryFile(1));
  const csv = 'Name;Pharmaceutical form;ATC code\n"Alpha; Beta 5 mg";Tablet;N02BE01\nGamma 10 mg;Capsule;N05BA01\n';
  const f = path.join(tmp, 'in.csv');
  fs.writeFileSync(f, csv);
  const added = U.parseFile(f, 'yy', { names: new Set(['existing 0']) });
  assert.strictEqual(added, 2);
  assert.ok(fs.readFileSync(path.join(tmp, 'yy.js'), 'utf8').includes('"Alpha; Beta 5 mg"'));
});

test('applyAdditions: adds manual entries for the right country only, once', () => {
  fs.writeFileSync(path.join(tmp, 'aa.js'), countryFile(1));
  fs.writeFileSync(path.join(tmp, 'bb.js'), countryFile(1));
  const f = path.join(tmp, 'additions.json');
  fs.writeFileSync(f, JSON.stringify({ medicines: [
    { name: 'Only AA', generic: 'X', category: 'Pain & Fever', form: 'Cream', rx: false, countries: ['aa'] },
    { name: 'Everywhere', category: 'Other' },
    { name: 'existing 0', category: 'Other' },
  ] }));
  process.env.APOHOUZE_ADDITIONS = f;
  // ADDITIONS_FILE is read at load time, so load a fresh copy of the module
  delete require.cache[require.resolve('../update.js')];
  const V = require('../update.js');
  assert.strictEqual(V.applyAdditions('aa'), 2);
  assert.strictEqual(V.applyAdditions('bb'), 1);
  assert.strictEqual(V.applyAdditions('aa'), 0);
  assert.strictEqual(V.countMedicines(fs.readFileSync(path.join(tmp, 'aa.js'), 'utf8')), 3);
  assert.ok(!fs.readFileSync(path.join(tmp, 'bb.js'), 'utf8').includes('Only AA'));
});

test('countMedicines: rejects a broken country file', () => {
  assert.throws(() => U.countMedicines('const MEDICINES = [ {{ ;'));
  assert.throws(() => U.countMedicines('module.exports = {};'));
});

test.after(() => fs.rmSync(tmp, { recursive: true, force: true }));
