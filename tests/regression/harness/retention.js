// Retention of a bundle's cases.  Parts:
//   setup      the survey, its case status and a retention of 1 month; checks the user can run disposal
//   submit     a closed case, an open case and a closed case put under legal hold
//   delete     disposal as of two months ahead deletes only the closed case that is not held
//   anonymise  a new closed case is anonymised, not disposed of again, and the held case once released
//   cleanup    no retention, the hold released, the survey's results deleted
const name = k => 'Ret ' + k + ' ' + T.prefix + '-' + CONFIG.run;
const ahead = (() => { const d = new Date(); d.setMonth(d.getMonth() + 2); return d.toISOString().slice(0, 10); })();
const run = async () => { const r = await post('/surveyKPI/retention/' + S.s.id + '/run', { asOf: ahead }); return { ok: r.ok, status: r.status, text: await r.text() }; };
const retention = async (months, action) => setCase(S.s.id, { statusQuestion: 'rn_status', closedStatuses: ['closed'], finalStatus: 'closed',
	retentionMonths: months, retentionAction: action });
const status = async () => getJson('/surveyKPI/retention/' + S.s.id + '?tz=UTC');
const recordAny = async id => rowsOf(await getJson('/surveyKPI/api/data/' + S.s.ident + '?meta=yes&bad=yes&instanceid=' + encodeURIComponent(id)))[0] || null;
const erasure = async how => (await getJson('/surveyKPI/erased?tz=UTC')).find(e => e.sId === S.s.id && e.how === how && e.erasedBy === CONFIG.user);

if (CONFIG.part === 'setup') {
	const s = await ensureSurvey(T.survey);
	if (s) {
		result.state = { s };
		S.s = s;
		const e = await retention(1, 'delete');
		check('retention set', e === '', e);
		const st = await status();
		check('status read', st && st.months === 1 && st.action === 'delete' && st.caseStatus === true, JSON.stringify(st).slice(0, 160));
		const r = await post('/surveyKPI/retention/' + s.id + '/run', { asOf: 'not a date' });
		check('user can run disposal', r.status === 400, r.status === 403 ? 'needs the server owner group' : String(r.status));
	}
}

if (CONFIG.part === 'submit') {
	const ids = { closed: inst('closed'), open: inst('open'), held: inst('held') };
	for (const [k, id] of Object.entries(ids)) {
		check('submitted ' + k, await submit(S.s.ident, id, { rn_name: name(k), rn_status: k === 'open' ? 'open' : 'closed' }), '');
	}
	const c = await record(S.s.ident, ids.closed);
	check('closed case is closed', c && closedAt(c), c ? JSON.stringify(c).slice(0, 120) : 'no record');
	const r = await post('/surveyKPI/legalhold', { sId: S.s.id, instanceid: ids.held, reason: 'Retention test ' + CONFIG.run });
	const hold = parseInt(await r.text(), 10);
	check('held case held', r.ok && hold > 0, String(r.status));
	result.state = { ids, hold };
}

if (CONFIG.part === 'delete') {
	const st = await status();
	check('nothing due now', st.dueNow === 0, String(st.dueNow));
	const r = await run();
	check('disposal ran', r.ok, r.status + ' ' + r.text.slice(0, 120));
	check('one case disposed', r.text === '1', r.text);
	check('closed case deleted', !(await recordAny(S.ids.closed)), '');
	check('open case kept', !!(await record(S.s.ident, S.ids.open)), '');
	check('held case kept', !!(await record(S.s.ident, S.ids.held)), '');
	const e = await erasure('dispose_delete');
	check('disposal listed in erased data', e && e.cases >= 0 && e.records >= 1, JSON.stringify(e || {}).slice(0, 160));
	const again = await run();
	check('nothing more to dispose', again.text === '0', again.text);
}

if (CONFIG.part === 'anonymise') {
	const e = await retention(1, 'anonymise');
	check('anonymise set', e === '', e);
	const id = inst('anon');
	check('submitted', await submit(S.s.ident, id, { rn_name: name('anon'), rn_status: 'closed' }), '');
	let r = await run();
	check('one case anonymised', r.ok && r.text === '1', r.status + ' ' + r.text.slice(0, 120));
	const rec = await record(S.s.ident, id);
	check('case kept', !!rec, '');
	check('name redacted', rec && pick(rec, 'rn_name') === '[REDACTED]', rec ? pick(rec, 'rn_name') : '');
	check('status kept', rec && pick(rec, 'rn_status') === 'closed', rec ? pick(rec, 'rn_status') : '');
	r = await run();
	check('not disposed of twice', r.text === '0', r.text);
	check('held case not redacted', pick(await record(S.s.ident, S.ids.held), 'rn_name') === name('held'), '');
	const rel = await post('/surveyKPI/legalhold/' + S.hold + '/release', { reason: 'retention test done' });
	check('hold released', rel.ok, String(rel.status));
	r = await run();
	check('released case anonymised', r.text === '1', r.text);
	const held = await record(S.s.ident, S.ids.held);
	check('released case redacted', held && pick(held, 'rn_name') === '[REDACTED]', held ? pick(held, 'rn_name') : '');
	const er = await erasure('dispose_anonymise');
	check('anonymising listed in erased data', er && er.records >= 1, JSON.stringify(er || {}).slice(0, 160));
	result.state = { anon: id };
}

if (CONFIG.part === 'cleanup') {
	const e = await retention(0, 'delete');
	check('retention removed', e === '', e);
	if (S.hold) await post('/surveyKPI/legalhold/' + S.hold + '/release', { reason: 'retention test cleanup' });
	const r = await fetch('/surveyKPI/surveyResults/' + S.s.id, { method: 'DELETE', headers: H });
	const text = await r.text();
	check('results deleted', r.ok && text === '', r.status + ' ' + text.slice(0, 120));
}
return finish();
