// Codebook frequencies over records with known answers.  Parts:
//   setup   the survey from an xlsx, its 12 records and a 13th marked deleted, once each (kept); pending until loaded
//   api     the frequencies: counts, percents, other values, statistics, dates, repeat rows, small counts hidden
//           and shown with showSmall, the deleted record left out
//   files   the pdf and DDI export with frequencies, and without
//   page    the codebook page in a frame with the frequencies switch turned on
const E = T.expect;
const cbfInst = id => 'uuid:cbf-' + id;
const base = sId => '/surveyKPI/codebook/' + sId;
const fetchRaw = url => fetch(url, { headers: H, cache: 'no-store' });
const FEW = -1, HIDDEN = -2;
const answers = r => {
	const a = { f_region: r.f_region, f_yes: r.f_yes, f_colours: r.f_colours, f_age: r.f_age, f_when: r.f_when, f_text: r.f_text };
	a.f_items = [];
	for (let i = 1; i <= r.items; i++) a.f_items.push({ f_item: 'item ' + r.id + '.' + i });
	return a;
};
// A record, including one marked deleted.  Spaced out, as the data API limits how fast it is called
const anyRecord = async (ident, id) => {
	await sleep(300);
	return rowsOf(await getJson('/surveyKPI/api/data/' + ident + '?meta=yes&bad=yes&instanceid='
		+ encodeURIComponent(cbfInst(id))))[0] || null;
};
const variable = (fr, form, name) => {
	const f = fr.forms.find(x => x.name === form) || fr.forms[form === 'main' ? 0 : 1];
	return (f && f.variables.find(v => v.name === name)) || {};
};
const cell = (fv, value) => {
	const c = value === 'other' ? { count: fv.other } : (fv.choices || []).find(x => x.value === value);
	if (!c) return 'none';
	if (c.count === FEW) return 'FEW';
	if (c.count === HIDDEN) return 'HIDDEN';
	return value === 'other' || c.percent === undefined || c.percent === null ? String(c.count) : c.count + ':' + c.percent;
};

if (CONFIG.part === 'setup') {
	const s = await ensureSurvey(T.survey);
	check('survey ' + T.survey.name, s, s ? 'id ' + s.id : '');
	if (s) {
		result.state = { sId: s.id, ident: s.ident };
		let waiting = 0;
		for (const r of T.records) {
			if (!(await anyRecord(s.ident, r.id))) {
				await submit(s.ident, cbfInst(r.id), answers(r), { noWait: true, deviceID: 'cbf-test' });
				waiting++;
			}
		}
		const d = await anyRecord(s.ident, T.deleted.id);
		if (!d) {
			await submit(s.ident, cbfInst(T.deleted.id), answers(T.deleted), { noWait: true, deviceID: 'cbf-test' });
			waiting++;
		} else if (String(pick(d, '_bad')) !== 'true') {
			const r = await post('/surveyKPI/items/' + s.id + '/survey/bad/' + encodeURIComponent(cbfInst(T.deleted.id)),
				{ value: 'true', reason: 'Codebook frequency test' });
			check('record ' + T.deleted.id + ' marked deleted', r.ok, r.status);
		}
		if (waiting > 0) {
			result.pending = true;		// Loaded by a background process, run again
			lines.length = 0;
		} else {
			check('records loaded', true, T.records.length + ' and 1 deleted');
		}
	}

} else if (CONFIG.part === 'api') {
	const fr = await getJson(base(S.sId) + '/frequencies?tz=UTC');
	check('small counts hidden by default', fr.smallHidden === true);
	check('records, deleted left out', fr.records === E.records, fr.records);
	check('latest upload', !!fr.latest, fr.latest);
	check('main rows', fr.forms[0].rows === E.records, fr.forms[0].rows);
	check('repeat rows counted through their record', fr.forms[1] && fr.forms[1].rows === E.itemRows, fr.forms[1] && fr.forms[1].rows);
	for (const [q, cells] of Object.entries(E.hidden)) {
		const fv = variable(fr, 'main', q);
		const got = Object.keys(cells).map(k => k + '=' + cell(fv, k)).join(' ');
		const want = Object.entries(cells).map(([k, v]) => k + '=' + v).join(' ');
		check(q + ' counts', got === want, got);
		check(q + ' answered', fv.answered === E.records && fv.missing === 0, fv.answered + '/' + fv.missing);
	}
	const age = variable(fr, 'main', 'f_age');
	check('number statistics, deleted record left out', age.min === E.age.min && age.max === E.age.max && age.mean === E.age.mean
		&& age.median === E.age.median && age.sd === E.age.sd, [age.min, age.max, age.mean, age.median, age.sd].join(','));
	const when = variable(fr, 'main', 'f_when');
	check('date range', when.first === E.when.first && when.last === E.when.last, when.first + ' - ' + when.last);
	const text = variable(fr, 'main', 'f_text');
	check('text answered only', text.answered === E.text.answered && text.missing === E.text.missing && !text.choices
		&& text.min === undefined && text.first === undefined, text.answered + '/' + text.missing);
	const item = variable(fr, 'f_items', 'f_item');
	check('repeat question', item.answered === E.item.answered && item.missing === E.item.missing, item.answered + '/' + item.missing);

	const shown = await getJson(base(S.sId) + '/frequencies?tz=UTC&showSmall=true');
	check('showSmall', shown.smallHidden === false);
	for (const [q, cells] of Object.entries(E.shown)) {
		const fv = variable(shown, 'main', q);
		const got = Object.keys(cells).map(k => k + '=' + cell(fv, k).split(':')[0]).join(' ');
		const want = Object.entries(cells).map(([k, v]) => k + '=' + v).join(' ');
		check(q + ' exact counts', got === want, got);
	}
	const r = await fetchRaw(base(999999999) + '/frequencies');
	check('unknown survey refused', r.status >= 400 && r.status < 500, r.status);

} else if (CONFIG.part === 'files') {
	const size = async url => { const r = await fetchRaw(url); return { status: r.status, type: r.headers.get('content-type') || '', n: (await r.arrayBuffer()).byteLength }; };
	const plain = await size(base(S.sId) + '/pdf?tz=UTC'), freq = await size(base(S.sId) + '/pdf?tz=UTC&frequencies=true');
	check('pdf with frequencies', freq.status === 200 && freq.type.includes('pdf') && freq.n > plain.n, plain.n + ' -> ' + freq.n);

	const ddi = async f => new DOMParser().parseFromString(await (await fetchRaw(base(S.sId) + '/export?standard=ddi&tz=UTC'
		+ (f ? '&frequencies=true' : ''))).text(), 'application/xml');
	const doc = await ddi(true), plainDoc = await ddi(false);
	const byTag = (el, t) => Array.from(el.getElementsByTagNameNS('*', t));
	const v = n => byTag(doc, 'var').find(x => x.getAttribute('name') === n);
	const stat = (n, type) => { const s = v(n) && byTag(v(n), 'sumStat').find(x => x.getAttribute('type') === type); return s ? s.textContent : null; };
	const cat = (n, value) => { const c = v(n) && byTag(v(n), 'catgry').find(x => byTag(x, 'catValu')[0].textContent === value);
		const st = c && byTag(c, 'catStat')[0]; return st ? st.textContent : null; };
	check('ddi records per file', byTag(doc, 'caseQnty').map(c => c.textContent).join(',') === E.records + ',' + E.itemRows,
		byTag(doc, 'caseQnty').map(c => c.textContent).join(','));
	check('ddi valid and missing', stat('f_age', 'vald') === String(E.records) && stat('f_age', 'invd') === '0'
		&& stat('f_text', 'invd') === String(E.text.missing));
	check('ddi statistics', Number(stat('f_age', 'mean')) === E.age.mean && Number(stat('f_age', 'stdev')) === E.age.sd,
		stat('f_age', 'mean') + ' ' + stat('f_age', 'stdev'));
	check('ddi category frequency', cat('f_region', 'north') === '7', cat('f_region', 'north'));
	check('ddi hidden counts left out', cat('f_region', 'south') === null && cat('f_yes', 'yes') === null && cat('f_yes', 'no') === null);
	check('ddi without frequencies has none', byTag(plainDoc, 'sumStat').length === 0 && byTag(plainDoc, 'catStat').length === 0
		&& byTag(plainDoc, 'caseQnty').length === 0);

} else if (CONFIG.part === 'page') {
	const frame = document.createElement('iframe');
	frame.style.cssText = 'position:fixed;left:-3000px;width:1200px;height:800px';
	frame.src = '/app/fieldManager/codebook.html?id=' + S.sId;
	document.body.appendChild(frame);
	const ready = await waitFor(() => { const d = frame.contentDocument; return d && d.querySelectorAll('tr.cb-var').length > 0; }, 30000, 500);
	check('page shows the codebook', ready);
	if (ready) {
		const d = frame.contentDocument;
		check('frequencies off when the page opens', d.querySelectorAll('.cb-freq').length === 0 && !d.getElementById('cb_freq').checked);
		d.getElementById('cb_freq').click();
		const shown = await waitFor(() => d.querySelectorAll('.cb-freq').length > 0, 30000, 300);
		check('frequencies shown', shown);
		const row = n => { const tr = Array.from(d.querySelectorAll('tr.cb-var')).find(t => t.getAttribute('data-name') === n);
			return tr ? tr.children[3].textContent.replace(/\s+/g, ' ') : ''; };
		check('choice count and percent', row('f_region').includes('North 7 (58.33%)'), row('f_region'));
		check('small count', row('f_region').includes('South <5') && row('f_colours').includes('Green <5'), row('f_colours'));
		check('count that would give one away', row('f_yes').includes('Yes hidden'), row('f_yes'));
		check('statistics', row('f_age').includes('Mean 65') && row('f_age').includes('Max 120'), row('f_age'));
		check('dates', row('f_when').includes('2026-01-01') && row('f_when').includes('2026-01-12'), row('f_when'));
		check('records', d.body.textContent.includes('Records: ' + E.records) && d.body.textContent.includes('Repeat rows: ' + E.itemRows));
		check('note', d.getElementById('cb_freq_note').textContent.includes('<5'));
		d.getElementById('cb_freq').click();
		check('switched off', d.querySelectorAll('.cb-freq').length === 0);
	}
	frame.remove();
}
return finish();
