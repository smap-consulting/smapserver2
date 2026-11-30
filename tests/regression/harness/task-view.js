// Viewing tasks.  Parts:
//   setup    the group, with a download distance, and the run's tasks: mine scheduled now, 10 days ago (ended, so late)
//            and 40 days ago, one for another user, and one deleted
//   filters  by user, by period, cancelled and deleted left out by the page's default, late shown (on the task page)
//   cleanup  the run's tasks deleted
const me = CONFIG.user, day = 86400e3;
const name = label => 'View ' + label + ' ' + CONFIG.run;
const names = ts => ts.filter(t => t.name.indexOf(String(CONFIG.run)) >= 0).map(t => t.name.split(' ')[1]).sort().join(',');
if (CONFIG.part === 'setup') {
	const s = await ensureSurvey(T.survey);
	const tg = s ? await ensureTaskGroup({ task_group_name: T.taskGroup, dl_dist: T.downloadDistance }) : null;
	const meId = await userId(me), otherId = await userId(T.other);
	result.state = { s, tg, meId, otherId };
	if (tg) {
		const now = Date.now();
		const tasks = [['now', meId, now + 3600e3, now + 7200e3], ['tendays', meId, now - 10 * day, now - 10 * day + 3600e3],
			['fortydays', meId, now - 40 * day, now - 40 * day + 3600e3], ['other', otherId, now + 3600e3, now + 7200e3], ['deleted', 0, now + 3600e3, now + 7200e3]];
		for (const [label, assignee, from, to] of tasks) {
			const r = await saveTask(tg, { name: name(label), form_id: s.id, assignee, from: utc(from), to: utc(to) });
			check(label + ' task', r.ok, r.status);
		}
		const del = (await taskNamed(tg, name('deleted')))[0];
		const r = del ? await bulk(tg, 'delete', [{ taskId: del.id, assignmentId: del.a_id }]) : null;
		check('one task deleted', r && r.ok, r ? r.status : 'missing');
	}
} else if (CONFIG.part === 'filters') {
	const { tg, meId } = S;
	const all = await taskList(tg, { period: 'all' });
	check('all: every task', names(all) === 'deleted,fortydays,now,other,tendays', names(all));
	// The deleted task was never assigned, so it is cancelled; the page's status filter leaves out cancelled and
	// deleted tasks unless they are chosen
	const del = all.find(t => t.name === name('deleted'));
	check('the deleted task is cancelled', del && del.status === 'cancelled', del ? del.status : 'missing');
	await waitFor(() => document.querySelectorAll('#status_filter option').length, 10000, 500);
	const statuses = [...document.querySelectorAll('#status_filter option')].map(o => o.value);
	const byDefault = statuses.filter(v => v !== 'cancelled' && v !== 'deleted');
	check('the page shows all but cancelled and deleted by default', names(all.filter(t => byDefault.includes(t.status))) === 'fortydays,now,other,tendays',
		statuses.length ? names(all.filter(t => byDefault.includes(t.status))) : 'no status filter on this page');
	check('user filter: only mine', names(await taskList(tg, { period: 'all', user: meId })) === 'fortydays,now,tendays', names(await taskList(tg, { period: 'all', user: meId })));
	check('week: scheduled in the last seven days or later', names(await taskList(tg, { period: 'week' })) === 'deleted,now,other', names(await taskList(tg, { period: 'week' })));
	check('month: the last thirty days', names(await taskList(tg, { period: 'month' })) === 'deleted,now,other,tendays', names(await taskList(tg, { period: 'month' })));
	const late = all.find(t => t.name === name('tendays')), current = all.find(t => t.name === name('now'));
	check('an assigned task past its end is late', late && late.status === 'late', late ? late.status : 'missing');
	check('one not yet ended is not', current && current.status === 'accepted', current ? current.status : 'missing');
	const d = await getJson('/surveyKPI/tasks/taskgroup/details/' + tg);
	check('download distance kept', d.rule ? d.rule.dl_dist === T.downloadDistance : JSON.stringify(d).indexOf('"dl_dist":' + T.downloadDistance) >= 0, JSON.stringify(d).slice(0, 120));
} else if (CONFIG.part === 'cleanup') {
	const ts = (await taskList(S.tg)).filter(t => t.name.indexOf(String(CONFIG.run)) >= 0 && t.status !== 'cancelled');
	const r = await bulk(S.tg, 'delete', ts.map(t => ({ taskId: t.id, assignmentId: t.a_id })));
	check('run\'s tasks deleted', r.ok, r.status);
	await deviceTasks();		// Acknowledge my cancellations, as a refresh does
}
return finish();
