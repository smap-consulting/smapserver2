// Closing and reopening by the console, a bulk update and a later survey.  Parts:
//   setup    the survey and its resolve survey in one bundle; the resolve survey sets the status by calculation
//   console  an update in the console closes a case I have, another reopens it and gives it back to me
//   bulk     a bulk update closes two cases, another reopens both
//   stage2   a submission of the resolve survey, which does not ask the status, closes the case
const me = CONFIG.user;
// The record's state after a change: closed or not, its owners and the newest event of each kind
async function state(sId, ident, thread) {
	const id = await latest(ident, thread);
	const rec = id ? await record(ident, id) : null;
	const ev = id ? await history(sId, id) : [];
	return { id, closed: rec ? closedAt(rec) : '', reopened: rec ? reopenedAt(rec) : '', owners: rec ? ownersOf(rec) : [],
		closes: ev.filter(e => e.event === 'case_closed').length, reopens: ev.filter(e => e.event === 'case_reopened').length };
}
const expectState = (label, s, closed, owners, closes, reopens) => {
	check(label + ': ' + (closed ? 'closed' : 'open'), !!s.closed === closed, 'closed ' + (s.closed || 'no'));
	check(label + ': owners ' + (owners.join(',') || 'none'), sorted(s.owners) === sorted(owners), s.owners.join(','));
	check(label + ': history', s.closes === closes && s.reopens === reopens, s.closes + ' closed, ' + s.reopens + ' reopened events');
};
if (CONFIG.part === 'setup') {
	const a = await ensureSurvey(T.survey);
	const b = a ? await ensureSurvey(T.stage2, a.id) : null;
	if (a && b) {
		const err = await setCase(a.id, { ...T.survey.caseSettings, multipleAssignees: false });
		check('case settings', !err, err);
		result.state = { a, b };
		await closeMyOpenCases(a, 'cp_status', 'closed', 'my cases');
	}
} else if (CONFIG.part === 'console') {
	const { a } = S, r = inst('c1');
	check('case made', await submit(a.ident, r, { cp_note: 'console', cp_status: 'open' }));
	await post('/surveyKPI/managed/assign/' + a.id + '/' + encodeURIComponent(me), { record: r });
	let u = await consoleUpdate(a.id, a.group, await latest(a.ident, r), [{ name: 'cp_status', value: 'closed' }]);
	check('console update saved', u.ok, u.status + ' ' + u.text);
	expectState('console close', await state(a.id, a.ident, r), true, [], 1, 0);
	u = await consoleUpdate(a.id, a.group, await latest(a.ident, r), [{ name: 'cp_status', value: 'open' }]);
	check('console update saved', u.ok, u.status + ' ' + u.text);
	const s = await state(a.id, a.ident, r);
	expectState('console reopen', s, false, [me], 1, 1);
	check('console reopen: reopened date', !!s.reopened, s.reopened);
} else if (CONFIG.part === 'bulk') {
	const { a } = S, ids = [inst('b1'), inst('b2')];
	for (const id of ids) {
		check('case made', await submit(a.ident, id, { cp_note: 'bulk', cp_status: 'open' }));
		await post('/surveyKPI/managed/assign/' + a.id + '/' + encodeURIComponent(me), { record: id });
	}
	for (const [value, closed, owners, closes, reopens] of [['closed', true, [], 1, 0], ['open', false, [me], 1, 1]]) {
		const versions = [];
		for (const id of ids) versions.push(await latest(a.ident, id));
		const u = await consoleUpdate(a.id, a.group, null, [{ name: 'cp_status', value }], versions);
		check('bulk update to ' + value + ' saved', u.ok, u.status + ' ' + u.text);
		await sleep(2000);
		for (const [i, id] of ids.entries()) expectState('bulk ' + value + ' case ' + (i + 1), await state(a.id, a.ident, id), closed, owners, closes, reopens);
	}
} else if (CONFIG.part === 'stage2') {
	const { a, b } = S, r = inst('s1'), r2 = inst('s2');
	check('case made', await submit(a.ident, r, { cp_note: 'stage 2', cp_status: 'open' }));
	await post('/surveyKPI/managed/assign/' + a.id + '/' + encodeURIComponent(me), { record: r });
	check('resolve survey submitted', await submit(b.ident, r2, { cp_note: 'resolved', cp_status: 'closed' }, { opened: r, readIdent: a.ident }));
	const s = await state(a.id, a.ident, r);
	expectState('closed by the resolve survey', s, true, [], 1, 0);
	const ev = s.id ? await events(a.id, s.id, 'case_closed') : [];
	check('history says who had it', ev.length && (ev[0].description || '').indexOf(me) >= 0, ev.length ? ev[0].description : '');
}
return finish();
