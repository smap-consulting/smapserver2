// Manual assignment in the console.  Parts:
//   setup    the survey and its stage 2 survey in the same bundle, one assignee at a time
//   console  Edit (lock), Assign User, reassign, None, Release; the history and the Assigned column
//   form     assigning from each survey of the bundle makes the device task open that survey
const me = CONFIG.user, other = T.other;
if (CONFIG.part === 'setup') {
	const a = await ensureSurvey(T.survey);
	const b = a ? await ensureSurvey(T.stage2, a.id) : null;
	if (a && b) {
		result.state = { a, b };
		const err = await setCase(a.id, { ...T.survey.caseSettings, multipleAssignees: false });
		check('case settings, one assignee', !err, err);
		const cmsB = await getJson('/surveyKPI/cases/settings/' + b.id);
		check('stage 2 in the same bundle', cmsB.group_survey_ident === (await getJson('/surveyKPI/cases/settings/' + a.id)).group_survey_ident, cmsB.group_survey_ident);
	}
} else if (CONFIG.part === 'console') {
	const a = S.a, r1 = inst('r1');
	check('record made', await submit(a.ident, r1, { am_note: 'manual', am_status: 'open' }));
	const step = async (name, url, data, want) => {
		const r = await post(url, { record: r1, ...(data || {}) });
		const o = await owners(a.ident, r1);
		check(name, r.ok && sorted(o) === sorted(want), r.status + ' now ' + (o || []).join(','));
	};
	await step('Edit assigns me', '/surveyKPI/managed/lock/' + a.id, null, [me]);
	await step('Assign User gives it to ' + other, '/surveyKPI/managed/assign/' + a.id + '/' + encodeURIComponent(other), null, [other]);
	await step('Assign User reassigns it to me', '/surveyKPI/managed/assign/' + a.id + '/' + encodeURIComponent(me), null, [me]);
	await step('Release takes me off', '/surveyKPI/managed/release/' + a.id, null, []);
	await step('Assign User again', '/surveyKPI/managed/assign/' + a.id + '/' + encodeURIComponent(other), null, [other]);
	await step('Assign User to None takes them off', '/surveyKPI/managed/assign/' + a.id + '/_none', null, []);
	const ev = (await events(a.id, r1, 'assigned')).map(e => e.description || '');
	check('history has each change', ev.length >= 6, ev.length + ' assigned events');
	check('history names who was given it', ev.some(d => d.indexOf(other) >= 0), ev.slice(0, 2).join(' | '));
	await post('/surveyKPI/managed/assign/' + a.id + '/' + encodeURIComponent(other), { record: r1 });
	const row = (await records(a.ident)).find(x => pick(x, '_thread') === r1);
	check('Assigned column shows the owner', row && pick(row, '_assigned') === other, row ? pick(row, '_assigned') : 'not in the console');
	await post('/surveyKPI/managed/assign/' + a.id + '/_none', { record: r1 });
	result.state = { r1 };
} else if (CONFIG.part === 'form') {
	const { a, b, r1 } = S;
	const taskFor = async () => (await deviceTasks()).find(t => t.task && t.task.update_id === r1);
	for (const [label, s] of [['stage 2', b], ['the first survey', a]]) {
		const r = await post('/surveyKPI/managed/assign/' + s.id + '/' + encodeURIComponent(me), { record: r1 });
		const t = await taskFor();
		check('assigned from ' + label + ': task opens ' + label, r.ok && t && t.task.form_id === s.ident, r.status + ' ' + (t ? t.task.form_id : 'no task'));
		await post('/surveyKPI/managed/assign/' + s.id + '/_none', { record: r1 });
	}
	check('unassigned: no task', !(await taskFor()));
}
return finish();
