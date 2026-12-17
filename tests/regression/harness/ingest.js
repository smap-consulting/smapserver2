// Report ingestion: report files sent to /surveyKPI/ingest/uploads and applied by the upload subscriber.  Parts:
//   setup      the two surveys from an xlsx (kept), the three mappings (kept, updated each run) and a record with repeat
//              rows sent as a device sends it, for the update part
//   create     an xlsx whose rows go to both surveys, with a value from a cell above the rows: 4 records created
//   update     a csv matched by its rules: records found by their key are updated, a blank cell leaves the value as it
//              was, a question the file does not have and the record's repeat rows are kept
//   atomic     a file with an error in its second survey: it fails and nothing is written to the first survey either
//   duplicate  a key twice in one file: it fails, naming both rows, and nothing is written
//   pdf        a fillable pdf whose fields are numbered {n}: a record for each number that is filled in
//   dryrun     /ingest/test reports what a file would do and writes nothing
//   files      the uploads list, an upload's errors, the file download and a request without the ajax header
//   submitter  run by the ingest-submit test as a Template Data Submit user (not an administrator): mappings are
//              names only and cannot be read, changed or tested, files are sent and applied, only the user's own
//              uploads are listed or can be opened, and the page has no Mappings tab
const API = '/surveyKPI/ingest';
const site = label => 'ing-' + CONFIG.run + '-' + label;
const send = (method, url, body) => fetch(url, { method, headers: body instanceof FormData ? H
	: { ...H, 'Content-Type': 'application/x-www-form-urlencoded' }, body });

// A mapping by name, created the first time and set to the definition given on every run after
async function ensureMapping(m) {
	const found = (await getJson(API + '/mappings')).find(x => x.name === m.name);
	const body = 'mapping=' + encodeURIComponent(JSON.stringify(m));
	const r = found ? await send('PUT', API + '/mappings/' + found.id, body) : await send('POST', API + '/mappings', body);
	const text = await r.text();
	check('mapping ' + m.name + (found ? ' updated' : ' created'), r.ok, r.ok ? '' : r.status + ' ' + text.slice(0, 200));
	const saved = (await getJson(API + '/mappings')).find(x => x.name === m.name);
	if (saved) check('mapping ' + m.name + ' has no problems', !(saved.problems || []).length, (saved.problems || []).join('; '));
	return saved ? saved.id : null;
}

// Send a file and wait for the subscriber to apply it
async function upload(name, blob, mappingId) {
	const fd = new FormData();
	fd.append('file', blob, name);
	if (mappingId) fd.append('mappingId', String(mappingId));
	const r = await send('POST', API + '/uploads', fd);
	const text = await r.text();
	if (!r.ok) return { sent: false, status: r.status, text };
	const id = JSON.parse(text).id;
	const u = await waitFor(async () => {
		const x = await getJson(API + '/uploads/' + id);
		return ['queued', 'processing', 'applying'].includes(x.status) ? null : x;
	}, 35000, 1500);
	return { sent: true, id, upload: u };
}
const csv = rows => new Blob([rows.map(r => r.join(',')).join('\n') + '\n'], { type: 'text/csv' });
// Read as the console reads them: the data API's rate limit can cut a plain API read to a row or two.  getSettings
// leaves the user's console settings as they are
const consoleRows = async (ident, extra) => (await getJson('/surveyKPI/api/data/' + ident
	+ '?schema=true&format=dt&getSettings=true' + (extra || ''))).data || [];
const latestBySite = async (ident, s) => (await consoleRows(ident, '&mgmt=true')).find(x => pick(x, 'site') === s) || null;
const errorsText = u => ((u && u.errors) || []).map(e => (e.row || '') + ':' + (e.column || '') + ':' + e.message).join(' | ');

// A one page pdf with a text form field for each of fields {name: value}
function pdf(fields) {
	const esc = s => String(s).replace(/\\/g, '\\\\').replace(/\(/g, '\\(').replace(/\)/g, '\\)');
	const names = Object.keys(fields), objs = [];
	const fieldRefs = names.map((n, i) => (4 + i) + ' 0 R').join(' ');
	objs.push('<< /Type /Catalog /Pages 2 0 R /AcroForm << /Fields [' + fieldRefs + '] >> >>');
	objs.push('<< /Type /Pages /Kids [3 0 R] /Count 1 >>');
	objs.push('<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Annots [' + fieldRefs + '] >>');
	names.forEach((n, i) => objs.push('<< /Type /Annot /Subtype /Widget /FT /Tx /T (' + esc(n) + ') /V (' + esc(fields[n])
		+ ') /Rect [50 ' + (700 - i * 30) + ' 300 ' + (720 - i * 30) + '] /P 3 0 R /F 4 >>'));
	let out = '%PDF-1.4\n';
	const offsets = [];
	objs.forEach((o, i) => { offsets.push(out.length); out += (i + 1) + ' 0 obj\n' + o + '\nendobj\n'; });
	const xref = out.length;
	out += 'xref\n0 ' + (objs.length + 1) + '\n0000000000 65535 f \n'
		+ offsets.map(o => String(o).padStart(10, '0') + ' 00000 n \n').join('')
		+ 'trailer\n<< /Size ' + (objs.length + 1) + ' /Root 1 0 R >>\nstartxref\n' + xref + '\n%%EOF\n';
	return new Blob([out], { type: 'application/pdf' });
}

// The xlsx of the create, atomic and dry run parts: a title cell the mapping looks for, a region two rows down,
// then a header row and the visits
const visits = (rows, region) => xlsx({ Visits: [['Ingest test visits'], ['Region', region], [],
	['Site', 'Date', 'Count', 'Reading'], ...rows] });

if (CONFIG.part === 'setup') {
	const a = await ensureSurvey(T.surveys.first);
	const b = await ensureSurvey(T.surveys.second);
	check('surveys', a && b, a && b ? a.ident + ', ' + b.ident : '');
	if (a && b) {
		const xlsxId = await ensureMapping({ name: 'Ingest test xlsx', fileType: 'xlsx', active: true, definition: {
			identify: [{ sheet: 'Visits', cell: 'A1', equals: 'Ingest test visits' }],
			values: [{ name: 'region', sheet: 'Visits', cell: 'B2' }],
			targets: [
				{ survey: a.ident, key: ['site'], rows: { sheet: 'Visits', headerRow: 4 }, fields: [
					{ question: 'site', column: 'Site', required: true },
					{ question: 'visit_date', column: 'Date' },
					{ question: 'count', column: 'Count', min: 0 }] },
				{ survey: b.ident, key: ['site'], rows: { sheet: 'Visits', headerRow: 4 }, fields: [
					{ question: 'site', column: 'Site', required: true },
					{ question: 'reading', column: 'Reading' },
					{ question: 'region', value: 'region' }] }] } });
		const csvId = await ensureMapping({ name: 'Ingest test csv', fileType: 'csv', active: true, definition: {
			identify: [{ column: 'Ingest test site' }],
			targets: [{ survey: a.ident, key: ['site'], rows: {}, fields: [
				{ question: 'site', column: 'Ingest test site', required: true },
				{ question: 'visit_date', column: 'Date' },
				{ question: 'count', column: 'Count' },
				{ question: 'status', column: 'Status' }] }] } });
		const pdfId = await ensureMapping({ name: 'Ingest test pdf', fileType: 'pdf', active: true, definition: {
			identify: [{ field: 'form_name', equals: 'Ingest test pdf' }],
			targets: [{ survey: a.ident, key: ['site'], rows: { from: 1, to: 5 }, fields: [
				{ question: 'site', field: 'site_{n}' },
				{ question: 'count', field: 'count_{n}' },
				{ question: 'notes', field: 'report_notes' }] }] } });
		result.state = { a, b, mappings: { xlsx: xlsxId, csv: csvId, pdf: pdfId } };

		// A record with repeat rows, as a device sends it, that the csv will update
		const ok = await submit(a.ident, inst('R'), { site: site('R'), visit_date: '2026-08-01', count: '5', status: 'open',
			notes: 'kept', items: [{ item: 'one' }, { item: 'two' }] });
		check('record with repeat rows sent', ok);
	}
}

if (CONFIG.part === 'create') {
	const r = await upload('visits.xlsx', visits([[site('X1'), '2026-09-01', '10', '1.5'], [site('X2'), '2026-09-02', '20', '2.5']], 'north'),
		S.mappings.xlsx);
	const u = r.upload;
	check('file sent', r.sent, r.sent ? 'upload ' + r.id : r.status + ' ' + (r.text || '').slice(0, 160));
	check('applied', u && u.status === 'success', u ? u.status + ' ' + errorsText(u) : 'not applied within the wait');
	check('4 created, 0 updated', u && u.created === 4 && u.updated === 0, u ? u.created + '/' + u.updated : '');
	const x1 = await latestBySite(S.a.ident, site('X1')), x2 = await latestBySite(S.a.ident, site('X2'));
	check('first survey X1', x1 && String(pick(x1, 'count')) === '10' && String(pick(x1, 'visit_date')).startsWith('2026-09-01'),
		x1 ? pick(x1, 'count') + ' ' + pick(x1, 'visit_date') : 'missing');
	check('first survey X2', x2 && String(pick(x2, 'count')) === '20', x2 ? pick(x2, 'count') : 'missing');
	const y1 = await latestBySite(S.b.ident, site('X1')), y2 = await latestBySite(S.b.ident, site('X2'));
	check('second survey X1 with the region from the file value', y1 && Number(pick(y1, 'reading')) === 1.5 && pick(y1, 'region') === 'north',
		y1 ? pick(y1, 'reading') + ' ' + pick(y1, 'region') : 'missing');
	check('second survey X2', y2 && Number(pick(y2, 'reading')) === 2.5, y2 ? pick(y2, 'reading') : 'missing');
	result.state = { createUpload: r.id };
}

if (CONFIG.part === 'update') {
	// No mapping chosen: the csv is matched to 'Ingest test csv' by its first heading
	const r = await upload('visits.csv', csv([['Ingest test site', 'Date', 'Count', 'Status'],
		[site('R'), '', '7', 'closed'], [site('X1'), '', '11', '']]));
	const u = r.upload;
	check('applied', u && u.status === 'success', u ? u.status + ' ' + errorsText(u) : (r.status || '') + ' not applied');
	check('matched to the csv mapping', u && u.mappingId === S.mappings.csv, u ? u.mappingName : '');
	check('0 created, 2 updated', u && u.created === 0 && u.updated === 2, u ? u.created + '/' + u.updated : '');
	const rec = await latestBySite(S.a.ident, site('R'));
	check('R count and status changed', rec && String(pick(rec, 'count')) === '7' && pick(rec, 'status') === 'closed',
		rec ? pick(rec, 'count') + ' ' + pick(rec, 'status') : 'missing');
	check('R blank date kept', rec && String(pick(rec, 'visit_date')).startsWith('2026-08-01'), rec ? pick(rec, 'visit_date') : '');
	check('R notes, not in the file, kept', rec && pick(rec, 'notes') === 'kept', rec ? pick(rec, 'notes') : '');
	if (rec) {
		const key = pick(rec, 'prikey') || pick(rec, '_id');
		const items = await consoleRows(S.a.ident, '&form=items&parkey=' + key);
		check('R repeat rows kept', items.length === 2, items.length + ' rows');
	}
	const x1 = await latestBySite(S.a.ident, site('X1'));
	check('X1 count changed, blank status left empty, date kept', x1 && String(pick(x1, 'count')) === '11'
		&& !pick(x1, 'status') && String(pick(x1, 'visit_date')).startsWith('2026-09-01'),
		x1 ? pick(x1, 'count') + ' ' + pick(x1, 'status') + ' ' + pick(x1, 'visit_date') : 'missing');
	const second = await latestBySite(S.b.ident, site('X1'));
	check('second survey untouched', second && Number(pick(second, 'reading')) === 1.5, second ? pick(second, 'reading') : 'missing');
}

if (CONFIG.part === 'atomic') {
	// Valid for the first survey, but the reading of the second is not a number
	const r = await upload('atomic.xlsx', visits([[site('A1'), '2026-09-03', '30', 'abc']], 'south'), S.mappings.xlsx);
	const u = r.upload;
	check('failed', u && u.status === 'failed', u ? u.status : 'not processed');
	check('error names the row and column', u && (u.errors || []).some(e => e.row === 5 && e.column === 'Reading'), errorsText(u));
	check('nothing written to the first survey', !(await latestBySite(S.a.ident, site('A1'))));
	check('nothing written to the second survey', !(await latestBySite(S.b.ident, site('A1'))));
	result.state = { failedUpload: r.id };
}

if (CONFIG.part === 'duplicate') {
	const r = await upload('duplicate.csv', csv([['Ingest test site', 'Date', 'Count', 'Status'],
		[site('D1'), '2026-09-04', '1', 'open'], [site('D2'), '2026-09-04', '2', 'open'], [site('D1'), '2026-09-05', '3', 'open']]));
	const u = r.upload;
	check('failed', u && u.status === 'failed', u ? u.status : 'not processed');
	check('error names both rows', u && (u.errors || []).some(e => e.row === 4 && /\b2\b/.test(e.message)), errorsText(u));
	check('nothing written', !(await latestBySite(S.a.ident, site('D1'))) && !(await latestBySite(S.a.ident, site('D2'))));
}

if (CONFIG.part === 'pdf') {
	const r = await upload('report.pdf', pdf({ form_name: 'Ingest test pdf', site_1: site('P1'), count_1: '3',
		site_2: site('P2'), count_2: '4', site_3: '', count_3: '', report_notes: 'from the pdf' }), S.mappings.pdf);
	const u = r.upload;
	check('applied', u && u.status === 'success', u ? u.status + ' ' + errorsText(u) : (r.status || '') + ' ' + (r.text || '').slice(0, 160));
	check('2 created', u && u.created === 2 && u.updated === 0, u ? u.created + '/' + u.updated : '');
	const p1 = await latestBySite(S.a.ident, site('P1')), p2 = await latestBySite(S.a.ident, site('P2'));
	check('P1 with the notes field', p1 && String(pick(p1, 'count')) === '3' && pick(p1, 'notes') === 'from the pdf',
		p1 ? pick(p1, 'count') + ' ' + pick(p1, 'notes') : 'missing');
	check('P2', p2 && String(pick(p2, 'count')) === '4', p2 ? pick(p2, 'count') : 'missing');
}

if (CONFIG.part === 'dryrun') {
	const fd = new FormData();
	fd.append('file', visits([[site('X2'), '2026-09-02', '25', '2.5'], [site('T1'), '2026-09-06', '-1', '1']], 'east'), 'dry.xlsx');
	fd.append('mappingId', String(S.mappings.xlsx));
	const r = await send('POST', API + '/test', fd);
	const t = r.ok ? await r.json() : null;
	check('test answered', t, r.status);
	check('a minimum broken', t && (t.errors || []).some(e => e.row === 6 && e.column === 'Count'), t ? JSON.stringify(t.errors).slice(0, 200) : '');
	check('X2 would be updated in both surveys', t && t.updates === 2, t ? 'updates ' + t.updates + ', creates ' + t.creates : '');
	const x2 = await latestBySite(S.a.ident, site('X2'));
	check('nothing written', x2 && String(pick(x2, 'count')) === '20' && !(await latestBySite(S.a.ident, site('T1'))),
		x2 ? pick(x2, 'count') : 'X2 missing');
}

if (CONFIG.part === 'files') {
	const list = await getJson(API + '/uploads?limit=20');
	const mine = list.filter(u => [S.createUpload, S.failedUpload].includes(u.id));
	check('uploads listed', mine.length === 2, mine.map(u => u.id + ' ' + u.status).join(', '));
	const failed = await getJson(API + '/uploads/' + S.failedUpload);
	check('failed upload has its errors', (failed.errors || []).length > 0 && failed.errorCount === failed.errors.length, failed.errorCount);
	const f = await fetch(API + '/uploads/' + S.createUpload + '/file', { cache: 'no-store' });
	check('download is an attachment', f.ok && (f.headers.get('content-disposition') || '').startsWith('attachment')
		&& (f.headers.get('x-content-type-options') || '').split(/,\s*/).every(v => v === 'nosniff') && f.headers.get('content-type') === 'application/octet-stream',
		f.status + ' ' + f.headers.get('content-type'));
	const head = await fetch(API + '/uploads', { cache: 'no-store' });
	check('list not kept by the browser', /no-store/.test(head.headers.get('cache-control') || ''), head.headers.get('cache-control'));
	const fd = new FormData();
	fd.append('file', csv([['a'], ['b']]), 'x.csv');
	const noAjax = await fetch(API + '/uploads', { method: 'POST', body: fd });
	check('upload without the ajax header refused', noAjax.status === 403, noAjax.status);
	const bad = await send('POST', API + '/uploads', (() => { const d = new FormData(); d.append('file', new Blob(['x']), 'x.exe'); return d; })());
	check('other file types refused', bad.status === 400, bad.status);
	check('unknown upload not found', (await fetch(API + '/uploads/999999999', { cache: 'no-store' })).status === 404);
}

if (CONFIG.part === 'submitter') {
	const tab = document.querySelector('#ing_tab_mappings');
	check('no Mappings tab', !tab || !tab.offsetParent, tab && tab.offsetParent ? 'shown' : '');
	const mappings = await getJson(API + '/mappings');
	const csvMap = mappings.find(m => m.name === 'Ingest test csv');
	check('mappings listed by name', !!csvMap, mappings.map(m => m.name).join(', '));
	check('mapping definitions not sent', mappings.every(m => !m.definition && !m.changedBy), '');
	// Unknown ids, so nothing changes if any of these were wrongly allowed
	const body = 'mapping=' + encodeURIComponent(JSON.stringify({ name: 'x', fileType: 'csv', active: false, definition: {} }));
	const refused = {
		'read a mapping': await fetch(API + '/mappings/' + (csvMap ? csvMap.id : 1), { cache: 'no-store' }),
		'create a mapping': await send('POST', API + '/mappings', body),
		'change a mapping': await send('PUT', API + '/mappings/999999999', body),
		'delete a mapping': await send('DELETE', API + '/mappings/999999999'),
		'test a file': await send('POST', API + '/test', (() => { const d = new FormData(); d.append('file', csv([['a'], ['b']]), 'x.csv'); return d; })())
	};
	for (const [what, r] of Object.entries(refused)) check(what + ' refused', r.status === 403, r.status);

	const good = await upload('submitter.csv', csv([['Ingest test site', 'Date', 'Count', 'Status'],
		[site('S1'), '2026-10-01', '3', 'open']]), csvMap && csvMap.id);
	const g = good.upload;
	check('file applied', g && g.status === 'success' && g.created === 1, g ? g.status + ' ' + g.created + ' ' + errorsText(g) : (good.status || '') + ' ' + (good.text || '').slice(0, 120));
	const bad = await upload('submitter-bad.csv', csv([['Ingest test site', 'Date', 'Count', 'Status'], [site('S2'), '', 'many', '']]), csvMap && csvMap.id);
	const b = bad.upload;
	check('failed file shows its errors', b && b.status === 'failed' && (b.errors || []).some(e => e.column === 'Count'), b ? b.status + ' ' + errorsText(b) : '');

	const list = await getJson(API + '/uploads?limit=500');
	const ids = list.map(u => u.id);
	check('own uploads listed', [good.id, bad.id].every(id => ids.includes(id)), ids.slice(0, 5).join(', '));
	check('only own uploads listed', list.every(u => u.user === CONFIG.user), [...new Set(list.map(u => u.user))].join(', '));
	// Every other upload before this user's last is someone else's (the ingest test's, which runs first): not found
	const others = [];
	for (let id = Math.max(1, bad.id - 40); id < bad.id; id++) if (!ids.includes(id)) others.push(id);
	const seen = [];
	for (const id of others) {
		const r = await fetch(API + '/uploads/' + id, { cache: 'no-store' });
		const f = await fetch(API + '/uploads/' + id + '/file', { cache: 'no-store' });
		if (r.status !== 404 || f.status !== 404) seen.push(id + ':' + r.status + '/' + f.status);
	}
	check("others' uploads not found", others.length > 0 && seen.length === 0, others.length + ' tried ' + seen.join(', '));
}

return finish();
