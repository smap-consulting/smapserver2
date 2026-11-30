// Ad hoc tasks.  Parts:
//   setup  the survey and an ad hoc task group
//   add    a task with every setting of the dialog, as listed and as the assignee's device gets it
//   edit   renamed and given to somebody else, so it leaves my device; then deleted
const me = CONFIG.user;
const near = (a, b) => Math.abs(a - b) < 1e-6;
if (CONFIG.part === 'setup') {
	const s = await ensureSurvey(T.survey);
	const tg = s ? await ensureTaskGroup({ task_group_name: T.taskGroup }) : null;
	check('ad hoc task group', tg, tg);
	if (tg) {
		const d = await getJson('/surveyKPI/tasks/taskgroup/details/' + tg);
		check('has no rule', !d.source_s_id && !(d.rule && d.rule.source_survey_id), JSON.stringify(d).slice(0, 120));
	}
	result.state = { s, tg, meId: await userId(me), otherId: await userId(T.other) };
} else if (CONFIG.part === 'add') {
	const { s, tg, meId } = S;
	const name = 'Adhoc ' + CONFIG.run, from = Date.now() + 86400e3, to = from + 7200e3;
	const r = await saveTask(tg, { name, form_id: s.id, assignee: meId, from: utc(from), to: utc(to), guidance: 'Meet at the gate',
		show_dist: 50, lon: 153.0211, lat: -27.4698 });
	check('task saved', r.ok, r.status + ' ' + (r.ok ? '' : r.text.slice(0, 120)));
	const t = (await taskNamed(tg, name))[0];
	check('listed', t, t ? '' : 'not in the task group');
	if (t) {
		check('survey', t.survey_ident === s.ident, t.survey_ident);
		check('assigned to me, accepted', t.assignee === meId && t.status === 'accepted', t.assignee_ident + ' ' + t.status);
		check('start and end', t.from === utc(from) && t.to === utc(to), t.from + ' to ' + t.to);
		check('guidance', t.guidance === 'Meet at the gate', t.guidance);
		check('location', near(t.lon, 153.0211) && near(t.lat, -27.4698), t.lon + ' ' + t.lat);
		check('show distance', t.show_dist === 50, t.show_dist);
		const d = (await deviceTasks()).find(x => x.task && x.task.id === t.id);
		check('on my device', d && d.task.title === name && d.task.form_id === s.ident, d ? d.task.title : 'not listed');
		if (d) {
			check('device: schedule', d.task.scheduled_at === utc(from).slice(0, 16) && d.task.scheduled_finish === utc(to).slice(0, 16), d.task.scheduled_at + ' to ' + d.task.scheduled_finish);
			check('device: guidance', String(d.task.address || '').indexOf('Meet at the gate') >= 0, String(d.task.address).slice(0, 80));
			const c = d.location && d.location.geometry && d.location.geometry.coordinates;
			check('device: location', c && String(c).indexOf('153.0211') >= 0, JSON.stringify(c));
			check('device: show distance', d.task.show_dist === 50, d.task.show_dist);
		}
		result.state = { task: t };
	}
} else if (CONFIG.part === 'edit') {
	const { s, tg, otherId, task } = S;
	const name = task.name + ' edited';
	const r = await saveTask(tg, { ...task, geometry: undefined, name, form_id: s.id, assignee: otherId, assignee_ident: undefined, assignee_name: undefined });
	check('edit saved', r.ok, r.status + ' ' + (r.ok ? '' : r.text.slice(0, 120)));
	// Giving it to somebody else makes a new assignment and cancels mine
	const rows = (await taskList(tg)).filter(x => x.id === task.id);
	const t = rows.find(x => x.assignee === otherId && x.status === 'accepted');
	check('renamed', rows.length > 0 && rows.every(x => x.name === name), rows.map(x => x.name).join(','));
	check('given to ' + T.other, t, rows.map(x => x.assignee_ident + ' ' + x.status).join(','));
	check('my assignment cancelled', rows.some(x => x.assignee === S.meId && x.status === 'cancelled'), rows.map(x => x.assignee_ident + ' ' + x.status).join(','));
	const mine = (await deviceTasks()).filter(x => x.task && x.task.id === task.id);
	check('my device sees it cancelled', mine.length === 1 && mine[0].assignment.assignment_status === 'cancelled', mine.map(x => x.assignment.assignment_status).join(',') || 'not listed');
	check('and after that refresh it is gone', !(await deviceTasks()).some(x => x.task && x.task.id === task.id));
	const d = await bulk(tg, 'delete', [{ taskId: task.id, assignmentId: t ? t.a_id : 0 }]);
	const left = (await taskList(tg)).filter(x => x.id === task.id);
	check('deleted: cancelled until ' + T.other + '\'s device has seen it', d.ok && left.every(x => x.status === 'cancelled'), d.status + ' ' + left.map(x => x.status).join(','));
}
return finish();
