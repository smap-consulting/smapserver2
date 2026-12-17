// Audit kept after a survey's results are deleted.  Parts:
//   setup    the survey; checks the user can read Erased data
//   submit   a record, then a console change of its name, so its history holds old and new names
//   erase    deletes the survey's results
//   check    the erasure, the case summary and the history kept without content
const name1 = 'Audit ' + T.prefix + '-' + CONFIG.run;
const name2 = name1 + ' changed';

if (CONFIG.part === 'setup') {
	const s = await ensureSurvey(T.survey);
	if (s) {
		result.state = { s };
		const r = await fetch('/surveyKPI/erased?tz=UTC', { headers: H, cache: 'no-store' });
		check('user can read erased data', r.ok, r.status === 403 ? 'needs the organisation administrator security group' : String(r.status));
	}
}

if (CONFIG.part === 'submit') {
	const id = inst('a');
	check('submitted', await submit(S.s.ident, id, { ae_name: name1, ae_note: 'note' }), '');
	const rec = await record(S.s.ident, id);
	if (rec) {
		const thread = pick(rec, '_thread') || id;
		const u = await consoleUpdate(S.s.id, S.s.group, id, [{ name: 'ae_name', value: name2 }]);
		check('name changed in the console', u.ok, u.status + ' ' + u.text);
		const changed = await waitFor(async () => (await events(S.s.id, u.instanceid || id, 'changes')).length > 0, 30000, 2000);
		check('history has the change', changed, '');
		result.state = { instanceid: id, thread };
	}
}

if (CONFIG.part === 'erase') {
	const r = await fetch('/surveyKPI/surveyResults/' + S.s.id, { method: 'DELETE', headers: H });
	const text = await r.text();
	check('results deleted', r.ok && text === '', r.status + ' ' + text.slice(0, 120));
	const gone = await record(S.s.ident, S.instanceid).catch(() => null);
	check('record gone', !gone, '');
}

if (CONFIG.part === 'check') {
	const list = await getJson('/surveyKPI/erased?tz=UTC');
	const mine = list.filter(e => e.sId === S.s.id && e.how === 'delete_results');
	// The most recent erasure of the survey that kept this run's case
	let erasure = null, cases = [];
	for (const e of mine) {
		const c = await getJson('/surveyKPI/erased/' + e.id + '?tz=UTC');
		if (c.some(x => x.thread === S.thread)) { erasure = e; cases = c; break; }
	}
	check('erasure listed', erasure, mine.length + ' erasures of the survey');
	if (erasure) {
		check('erasure says who', erasure.erasedBy === CONFIG.user, erasure.erasedBy);
		check('records counted', erasure.records >= 2, String(erasure.records));
		check('cases counted', erasure.cases >= 1, String(erasure.cases));
		check('events counted', erasure.events >= 2, String(erasure.events));
		check('erasure has no answers', JSON.stringify(erasure).indexOf(name1) < 0, '');
		const c = cases.find(x => x.thread === S.thread);
		check('case summary kept', c && c.created, c ? JSON.stringify(c).slice(0, 160) : '');
		check('case summary counts changes', c && c.eventCounts && c.eventCounts.changes >= 1, c ? JSON.stringify(c.eventCounts) : '');
		const h = await getJson('/surveyKPI/erased/' + erasure.id + '/history?thread=' + encodeURIComponent(S.thread) + '&tz=UTC');
		const text = JSON.stringify(h);
		check('history kept', h.length >= 2, h.length + ' events');
		check('no answers in the history', text.indexOf(name1) < 0, '');
		const ch = h.find(e => e.event === 'changes');
		const items = ch && ch.changes ? ch.changes : [];
		check('change still says which question changed', items.some(x => x.col === 'ae_name' || x.displayName === 'ae_name'), JSON.stringify(items).slice(0, 160));
		check('change has no values', items.every(x => x.newVal === undefined && x.oldVal === undefined), '');
		check('every event marked redacted', h.every(e => e.redacted), h.filter(e => !e.redacted).map(e => e.event).join(','));
	}
}
return finish();
