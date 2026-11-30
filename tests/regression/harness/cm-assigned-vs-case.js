// Cases vs assigned records.  Parts:
//   setup     the two surveys, the case settings on the case survey only
//   assigned  a record with no status question: assigned, on the task list, updated twice and still assigned, never
//             closed although its status answer reads "closed", off the list once unassigned
//   case      open, closed and closed-but-assigned cases: which the console shows with and without completed cases
const me = CONFIG.user;
if (CONFIG.part === 'setup') {
	const a = await ensureSurvey(T.assigned);
	const c = await ensureSurvey(T.case);
	if (a && c) {
		result.state = { a, c };
		const cmsA = await getJson('/surveyKPI/cases/settings/' + a.id);
		check('assigned record survey has no status question', !(cmsA.settings && cmsA.settings.statusQuestion), JSON.stringify(cmsA.settings));
		const err = await setCase(c.id, { ...T.case.caseSettings, multipleAssignees: false });
		check('case survey has a status question', !err, err);
	}
} else if (CONFIG.part === 'assigned') {
	const a = S.a;
	const r1 = inst('a1');
	check('record made', await submit(a.ident, r1, { av_note: 'first', av_status: 'closed' }));
	const ra = await post('/surveyKPI/managed/assign/' + a.id + '/' + encodeURIComponent(me), { record: r1 });
	check('assigned to me', ra.ok && sorted(await owners(a.ident, r1)) === me, ra.status + ' ' + (await owners(a.ident, r1)));
	const onList = async () => (await deviceTasks()).find(t => t.task && t.task.update_id === r1);
	const t1 = await onList();
	check('on my task list as a case', t1 && t1.task.type === 'case' && t1.task.form_id === a.ident, t1 ? t1.task.type + ' ' + t1.task.form_id : 'not listed');
	// Updated twice from the device, each time from the version it has
	let opened = r1;
	for (const n of [2, 3]) {
		const id = inst('a' + n);
		const ok = await submit(a.ident, id, { av_note: 'update ' + n, av_status: 'closed' }, { opened });
		const o = ok ? await owners(a.ident, id) : null;
		check('update ' + (n - 1) + ' applied and still assigned', ok && sorted(o) === me, ok ? (o || []).join(',') : 'not applied');
		opened = id;
	}
	const rec = await record(a.ident, opened);
	check('never closed', rec && !closedAt(rec), rec ? 'closed ' + closedAt(rec) : 'missing');
	const shown = (await records(a.ident, false)).some(x => pick(x, '_thread') === r1);
	check('shown without completed cases', shown);
	const ru = await post('/surveyKPI/managed/assign/' + a.id + '/_none', { record: opened });
	check('unassigned', ru.ok && (await owners(a.ident, opened)).length === 0, ru.status);
	check('off my task list', !(await onList()));
} else if (CONFIG.part === 'case') {
	const c = S.c;
	const open = inst('open'), closed = inst('closed'), given = inst('given');
	check('open case made', await submit(c.ident, open, { cv_note: 'open', cv_status: 'open' }));
	check('closed case made', await submit(c.ident, closed, { cv_note: 'closed', cv_status: 'closed' }));
	check('case to be given made', await submit(c.ident, given, { cv_note: 'given', cv_status: 'closed' }));
	const rc = await record(c.ident, closed);
	check('closed by its first submission', rc && closedAt(rc), rc ? closedAt(rc) : 'missing');
	const ra = await post('/surveyKPI/managed/assign/' + c.id + '/' + encodeURIComponent(me), { record: given });
	check('closed case given to me', ra.ok && sorted(await owners(c.ident, given)) === me, ra.status);
	const threads = rows => rows.map(x => pick(x, '_thread'));
	const without = threads(await records(c.ident, false)), withC = threads(await records(c.ident, true));
	check('open case shown without completed cases', without.includes(open));
	check('closed case nobody has hidden without completed cases', !without.includes(closed));
	check('closed case shown with Include Completed Cases', withC.includes(closed));
	check('closed case somebody has still shown', without.includes(given));
	// Put it back so the console's default view does not gain a record each run
	await post('/surveyKPI/managed/assign/' + c.id + '/_none', { record: given });
}
return finish();
