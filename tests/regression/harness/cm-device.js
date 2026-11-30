// Cases on a device, read through the task list FieldTask downloads.  Parts:
//   setup      the survey and stage 2, both data surveys, in one bundle
//   listed     an assigned case is listed once, in the survey it was assigned from, and stays after an update from the device
//   leave      a closed case and an unassigned case leave the list
//   reject     rejecting a case on the device takes me off it
//   reference  a reference is listed read only, and swiping it off on the device removes it on the server
const me = CONFIG.user;
const listed = async thread => (await deviceTasks()).filter(t => t.task && t.task.update_id === thread);
// What a device sends back with its changes, as FieldTask does on refresh
async function deviceSends(taskAssignments) {
	const key = (await getJson('/surveyKPI/login/key?form=user')).key;
	const r = await post('/surveyKPI/myassignments/key/' + encodeURIComponent(key), { assignInput: { deviceId: T.prefix + '-test', data: taskAssignments, userTrail: [] } });
	return r.ok ? '' : r.status + ' ' + (await r.text()).slice(0, 120);
}
async function myCase(a, label) {
	const id = inst(label);
	check(label + ': case made', await submit(a.ident, id, { dv_note: label, dv_status: 'open' }));
	await post('/surveyKPI/managed/assign/' + a.id + '/' + encodeURIComponent(me), { record: id });
	return id;
}
if (CONFIG.part === 'setup') {
	const a = await ensureSurvey(T.survey);
	const b = a ? await ensureSurvey(T.stage2, a.id) : null;
	if (a && b) {
		const err = await setCase(a.id, { ...T.survey.caseSettings, multipleAssignees: false });
		check('case settings', !err, err);
		const both = (await surveyList()).filter(s => s.id === a.id || s.id === b.id);
		check('both are data surveys', both.length === 2 && both.every(s => s.dataSurvey !== false), both.map(s => s.displayName + ' ' + s.dataSurvey).join(', '));
		result.state = { a, b };
	}
} else if (CONFIG.part === 'listed') {
	const { a, b } = S;
	const id = await myCase(a, 'l1');
	let t = await listed(id);
	const forms = t.map(x => x.task.form_id).join(',');
	check('listed once, in the survey it was assigned from, though the bundle has two data surveys', forms === a.ident, forms || 'not listed');
	check('listed as a case I have', t.length > 0 && t.every(x => x.task.type === 'case' && x.assignment.assignment_status === 'accepted'), t.map(x => x.task.type + ' ' + x.assignment.assignment_status).join(','));
	const before = Math.max(...t.map(x => x.task.update_time || 0));
	const u = inst('l1u');
	check('update sent from the device', await submit(a.ident, u, { dv_note: 'updated on the device', dv_status: 'open' }, { opened: id }));
	t = await listed(id);
	check('still listed after the update', t.length > 0, t.length + ' copies');
	check('update time moved on, so the device downloads it again', t.length && Math.max(...t.map(x => x.task.update_time || 0)) > before, before + ' then ' + (t.length ? t[0].task.update_time : ''));
} else if (CONFIG.part === 'leave') {
	const { a } = S;
	const c = await myCase(a, 'c1');
	check('closing case listed first', (await listed(c)).length > 0);
	const u = await consoleUpdate(a.id, a.group, await latest(a.ident, c), [{ name: 'dv_status', value: 'closed' }]);
	check('closed in the console', u.ok, u.status);
	check('a closed case leaves the list', (await listed(c)).length === 0);
	const n = await myCase(a, 'n1');
	check('unassigning case listed first', (await listed(n)).length > 0);
	await post('/surveyKPI/managed/assign/' + a.id + '/_none', { record: n });
	check('an unassigned case leaves the list', (await listed(n)).length === 0);
} else if (CONFIG.part === 'reject') {
	const { a } = S;
	const id = await myCase(a, 'r1');
	const t = (await listed(id))[0];
	check('listed', t);
	if (t) {
		const err = await deviceSends([{ task: { ...t.task }, assignment: { ...t.assignment, assignment_status: 'rejected', task_comment: 'regression reject' } }]);
		check('device sent the rejection', !err, err);
		const o = await owners(a.ident, id);
		check('rejecting takes me off', (o || []).length === 0, (o || []).join(','));
		check('and off the list', (await listed(id)).length === 0);
	}
} else if (CONFIG.part === 'reference') {
	const { a } = S;
	const id = inst('f1');
	check('record made', await submit(a.ident, id, { dv_note: 'watched', dv_status: 'open' }));
	await post('/surveyKPI/managed/reference/' + a.id, { record: id, users: me });
	const t = await listed(id);
	check('reference listed read only, apart from the cases', t.length > 0 && t.every(x => x.task.type === 'reference' && x.task.read_only), t.map(x => x.task.type).join(','));
	if (t.length) {
		const err = await deviceSends([{ task: { ...t[0].task }, assignment: { ...t[0].assignment, assignment_status: 'cancelled' } }]);
		check('device sent the de-reference', !err, err);
		const refs = await getJson('/surveyKPI/managed/references/' + a.id + '?record=' + encodeURIComponent(id));
		check('reference removed on the server', refs.length === 0, JSON.stringify(refs));
		check('and off the list', (await listed(id)).length === 0);
	}
}
return finish();
