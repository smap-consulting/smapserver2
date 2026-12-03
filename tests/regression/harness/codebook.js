// Codebook made by the server from the survey definition.  Parts:
//   setup    the test survey, from an xlsx the first time (kept)
//   api      the codebook JSON: forms, variables in order, notes and groups left out, choices, rules, metadata;
//            unknown survey refused
//   exports  PDF portrait and landscape, DDI 2.5, Frictionless Data Package, unknown standard refused, old codebook
//            download type refused, XML and XLS Form downloads still work
//   page     the codebook page in a frame: questions shown, markup shown as text, search, no untranslated keys;
//            the editor's Codebook menu item
const E = T.expect;
const base = sId => '/surveyKPI/codebook/' + sId;
const fetchRaw = url => fetch(url, { headers: H, cache: 'no-store' });
const names = vs => (vs || []).map(v => v.name);
const same = (a, b) => JSON.stringify(a) === JSON.stringify(b);

if (CONFIG.part === 'setup') {
	const s = await ensureSurvey(T.survey);
	check('survey ' + T.survey.name, s, s ? 'id ' + s.id : '');
	if (s) result.state = { sId: s.id, ident: s.ident };

} else if (CONFIG.part === 'api') {
	const cb = await getJson(base(S.sId) + '?tz=UTC');
	const main = cb.forms[0], rep = cb.forms[1];
	check('two forms, main and repeat', cb.forms.length === 2, cb.forms.map(f => f.name).join(','));
	check('main form variables in order', same(names(main.variables), E.main), names(main.variables).join(','));
	check('repeat form variables', rep && same(names(rep.variables), E.repeat), rep ? names(rep.variables).join(',') : 'none');
	check('repeat names its question and parent', rep && rep.repeatName === 'cb_visits' && rep.parentForm === main.name,
		rep ? rep.repeatName + ' in ' + rep.parentForm : '');
	const all = [...names(main.variables), ...(rep ? names(rep.variables) : [])];
	check('notes and groups left out', E.excluded.every(n => !all.includes(n)), all.join(','));
	check('variable count includes the metadata', cb.variableCount === all.length + (cb.meta || []).length, cb.variableCount);
	const v = n => [...main.variables, ...(rep ? rep.variables : [])].find(x => x.name === n) || {};
	const colour = v('cb_colour');
	check('choices with labels', same((colour.choices || []).map(c => c.value + '=' + c.label), ['red=Red', 'blue=Blue']),
		(colour.choices || []).map(c => c.value + '=' + c.label).join(','));
	check('select multiple has the list', v('cb_colours').listName === 'cb_colours' && (v('cb_colours').choices || []).length === 2,
		v('cb_colours').type + ' ' + v('cb_colours').listName);
	check('hint and required', v('cb_name').hint === 'Full name' && v('cb_name').required === 'yes', v('cb_name').hint + ' / ' + v('cb_name').required);
	check('constraint', (v('cb_age').constraint || '').includes('120'), v('cb_age').constraint);
	check('calculation', (v('cb_double').calculation || '').includes('cb_age'), v('cb_double').calculation);
	check('format described for a question without choices', !!v('cb_age').format, v('cb_age').format);
	check('markup taken out of label and hint', (v('cb_markup').label || '').startsWith('CBX1') && (v('cb_markup').hint || '').startsWith('CBX2')
		&& !/[<>]/.test(v('cb_markup').label + v('cb_markup').hint), v('cb_markup').label + ' / ' + v('cb_markup').hint);
	check('instance id in metadata', names(cb.meta).includes('instanceID'), names(cb.meta).join(','));
	check('survey name and ident', cb.surveyName === T.survey.name && cb.surveyIdent === S.ident, cb.surveyName + ' ' + cb.surveyIdent);
	const r = await fetchRaw(base(999999999) + '?tz=UTC');
	check('unknown survey refused', r.status >= 400 && r.status < 500, r.status);

} else if (CONFIG.part === 'exports') {
	// PDF, portrait then landscape: the page size of the first page
	const pdf = async landscape => {
		const r = await fetchRaw(base(S.sId) + '/pdf?tz=UTC' + (landscape ? '&landscape=true' : ''));
		const bytes = new Uint8Array(await r.arrayBuffer());
		const text = new TextDecoder('latin1').decode(bytes);
		// A landscape page is an A4 page turned on its side
		const m = text.match(/\/MediaBox\s*\[\s*0\s+0\s+([\d.]+)\s+([\d.]+)\s*\]/);
		const turned = /\/Rotate\s*(90|270)\b/.test(text);
		const w = m ? +m[1] : 0, h = m ? +m[2] : 0;
		return { status: r.status, type: r.headers.get('content-type') || '', disp: r.headers.get('content-disposition') || '',
			magic: text.slice(0, 5), w: turned ? h : w, h: turned ? w : h };
	};
	const p = await pdf(false), l = await pdf(true);
	check('pdf', p.status === 200 && p.type.includes('pdf') && p.magic === '%PDF-', p.status + ' ' + p.type + ' ' + p.magic);
	check('pdf file name', /_codebook\.pdf/.test(p.disp), p.disp);
	check('pdf portrait', p.w > 0 && p.w < p.h, p.w + 'x' + p.h);
	check('pdf landscape', l.status === 200 && l.w > l.h, l.status + ' ' + l.w + 'x' + l.h);

	// DDI Codebook 2.5
	const dr = await fetchRaw(base(S.sId) + '/export?standard=ddi&tz=UTC');
	const ddiText = await dr.text();
	check('ddi', dr.status === 200 && /_ddi\.xml/.test(dr.headers.get('content-disposition') || ''), dr.status + ' ' + dr.headers.get('content-disposition'));
	const doc = new DOMParser().parseFromString(ddiText, 'application/xml');
	const root = doc.documentElement;
	check('ddi is xml with a codeBook root', !doc.querySelector('parsererror') && root.localName === 'codeBook'
		&& root.namespaceURI === 'ddi:codebook:2_5' && root.getAttribute('version') === '2.5', root.localName + ' ' + root.namespaceURI);
	const byTag = (el, t) => Array.from(el.getElementsByTagNameNS('*', t));
	check('ddi has a file per form', byTag(doc, 'fileDscr').length === 2, byTag(doc, 'fileDscr').length);
	const vars = byTag(doc, 'var');
	const vnames = vars.map(x => x.getAttribute('name'));
	check('ddi variables for the questions', ['cb_name', 'cb_age', 'cb_colour', 'cb_double', 'cb_visit_date'].every(n => vnames.includes(n)), vnames.join(','));
	check('ddi geopoint as lat and lon', vnames.includes('lat') && vnames.includes('lon'));
	check('ddi select multiple', vnames.includes('cb_colours') || (vnames.includes('cb_colours__red') && vnames.includes('cb_colours__blue')),
		vnames.filter(n => n.startsWith('cb_colours')).join(','));
	check('ddi note left out', !vnames.includes('cb_info'));
	const cv = vars.find(x => x.getAttribute('name') === 'cb_colour');
	const cats = cv ? byTag(cv, 'catgry').map(c => (byTag(c, 'catValu')[0] || {}).textContent + '=' + (byTag(c, 'labl')[0] || {}).textContent) : [];
	check('ddi choices as categories', same(cats, ['red=Red', 'blue=Blue']), cats.join(','));

	// Frictionless Data Package
	const pr = await fetchRaw(base(S.sId) + '/export?standard=datapackage&tz=UTC');
	let pkg = {};
	try { pkg = await pr.json(); } catch (e) { /* checked below */ }
	check('data package', pr.status === 200 && /_datapackage\.json/.test(pr.headers.get('content-disposition') || ''), pr.status);
	const res = pkg.resources || [];
	check('data package has a resource per form', res.length === 2 && res.every(x => /\.csv$/.test(x.path)), res.map(x => x.path).join(','));
	const fields = res.flatMap(x => (x.schema || {}).fields || []);
	const f = n => fields.find(x => x.name === n) || {};
	const types = Object.entries(E.types).map(([n, t]) => n + ':' + f(n).type);
	check('data package field types', Object.entries(E.types).every(([n, t]) => f(n).type === t), types.join(','));
	check('data package choices as enum', same(((f('cb_colour').constraints || {}).enum || []), ['red', 'blue']), JSON.stringify(f('cb_colour').constraints));
	check('data package choice labels', same((f('cb_colour').categories || []).map(c => c.label), ['Red', 'Blue']));
	check('data package required', ((f('cb_name').constraints || {}).required) === true);

	const bad = await fetchRaw(base(S.sId) + '/export?standard=xlsx');
	check('unknown standard refused', bad.status === 400, bad.status);

	// Downloads in the forms page dialog: XML and the old codebook type through the survey download, XLS Form from xlsForm
	const dl = type => fetchRaw('/surveyKPI/survey/' + S.sId + '/download?type=' + type);
	const old = await dl('codebook'), oldXls = await dl('xlsx');
	check('old codebook and xlsx download types refused', old.status === 400 && oldXls.status === 400, old.status + ' ' + oldXls.status);
	const x = await dl('xml');
	const xText = x.status === 200 ? await x.text() : '';
	check('xml download', x.status === 200 && xText.includes('cb_visit_date'), x.status);
	const xl = await fetchRaw('/surveyKPI/xlsForm/' + S.sId + '?filetype=xlsx');
	const xlBytes = new Uint8Array(await xl.arrayBuffer());
	check('xls form download', xl.status === 200 && xlBytes[0] === 0x50 && xlBytes[1] === 0x4b, xl.status);

} else if (CONFIG.part === 'page') {
	const frame = document.createElement('iframe');
	frame.style.cssText = 'position:fixed;left:-3000px;width:1200px;height:800px';
	frame.src = '/app/fieldManager/codebook.html?id=' + S.sId;
	document.body.appendChild(frame);
	const ready = await waitFor(() => {
		const d = frame.contentDocument;
		return d && d.querySelectorAll('tr.cb-var').length > 0 && !d.getElementById('cb_content').classList.contains('d-none');
	}, 30000, 500);
	check('page shows the codebook', ready);
	if (ready) {
		const d = frame.contentDocument, w = frame.contentWindow;
		const rows = Array.from(d.querySelectorAll('tr.cb-var'));
		const shown = rows.map(r => (r.querySelector('.cb-name') || {}).textContent);
		check('page lists the questions', [...E.main, ...E.repeat].every(n => shown.includes(n)), shown.join(','));
		check('page leaves out notes', !shown.includes('cb_info'));
		check('page has the metadata', shown.includes('instanceID'));
		check('label and hint with markup shown as text only', d.body.textContent.includes('CBX1') && d.body.textContent.includes('CBX2')
			&& !d.querySelector('[data-xss]') && !w.__cbx);
		check('no untranslated keys', !/\bcbk_[a-z_]+/.test(d.body.innerText), (d.body.innerText.match(/\bcbk_[a-z_]+/) || [''])[0]);
		check('title', (d.getElementById('cb_title').textContent || '').includes(T.survey.name), d.getElementById('cb_title').textContent);
		const search = d.getElementById('cb_search');
		const visible = () => rows.filter(r => r.style.display !== 'none').map(r => r.querySelector('.cb-name').textContent);
		search.value = 'cb_age';
		search.dispatchEvent(new w.Event('input', { bubbles: true }));
		check('search by name', same(visible(), ['cb_age']), visible().join(','));
		search.value = 'blue';
		search.dispatchEvent(new w.Event('input', { bubbles: true }));
		check('search by choice label', same(visible(), ['cb_colour', 'cb_colours']), visible().join(','));
		search.value = 'zzzz';
		search.dispatchEvent(new w.Event('input', { bubbles: true }));
		check('no match message', visible().length === 0 && !d.getElementById('cb_no_match').classList.contains('d-none'));
		search.value = '';
		search.dispatchEvent(new w.Event('input', { bubbles: true }));
		check('search cleared', visible().length === rows.length, visible().length + '/' + rows.length);
		const exp = Array.from(d.querySelectorAll('.cb_export')).map(b => b.dataset.standard);
		check('export menu', same(exp, ['ddi', 'datapackage']), exp.join(','));
	}
	frame.remove();
	const ed = await (await fetchRaw('/edit.html')).text();
	check('editor has the Codebook menu item', /id="m_codebook"/.test(ed));
}
return finish();
