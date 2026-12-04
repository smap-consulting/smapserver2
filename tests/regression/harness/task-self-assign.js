// Self assign.  Parts:
//   setup    the survey and a task group
//   offered  an unassigned task with Self Assign is on my list as new; one without it is not
//   accept   accepting it assigns it to me
//   reject   rejecting it leaves it unassigned for others but off my list
const me = CONFIG.user;
const row = async id => (await taskList(S.tg)).find(x => x.id === id);
const onMine = async id => (await deviceTasks()).find(x => x.task && x.task.id === id);
async function offer(label, selfAssign) {
	const name = 'Self assign ' + label + ' ' + CONFIG.run;
	const r = await saveTask(S.tg, { name, form_id: S.s.id, assignee: 0, assign_auto: selfAssign, from: utc(Date.now() + 3600e3) });
	const t = (await taskNamed(S.tg, name))[0];
	check(label + ': unassigned task made', r.ok && t && !(t.assignee > 0), r.status + ' ' + (t ? t.assignee_ident + ' ' + t.status : 'missing'));
	return t;
}
if (CONFIG.part === 'setup') {
	const s = await ensureSurvey(T.survey);
	const tg = s ? await ensureTaskGroup({ task_group_name: T.taskGroup }) : null;
	check('task group', tg, tg);
	result.state = { s, tg, meId: await userId(me) };
	if (tg) await clearTasks(tg, 'tasks');
} else if (CONFIG.part === 'offered') {
	const t = await offer('offered', true), n = await offer('not offered', false);
	const d = t ? await onMine(t.id) : null;
	check('Self Assign task offered to me as new', d && d.assignment.assignment_status === 'new', d ? d.assignment.assignment_status : 'not listed');
	check('task without Self Assign not offered', n && !(await onMine(n.id)));
	check('listed as self assign', t && t.assign_auto === true, t ? String(t.assign_auto) : '');
} else if (CONFIG.part === 'accept') {
	const t = await offer('accept', true);
	const d = t ? await onMine(t.id) : null;
	if (d) {
		const r = await myWorkStatus(d, 'accepted');
		const x = await row(t.id);
		check('accepted', r.ok, r.status);
		check('now assigned to me', x && x.assignee === S.meId && x.status === 'accepted', x ? x.assignee_ident + ' ' + x.status : 'missing');
		const m = await onMine(t.id);
		check('on my list as an accepted task', m && m.assignment.assignment_status === 'accepted', m ? m.assignment.assignment_status : 'not listed');
	} else check('offered', false);
} else if (CONFIG.part === 'reject') {
	const t = await offer('reject', true);
	const d = t ? await onMine(t.id) : null;
	if (d) {
		const r = await myWorkStatus(d, 'rejected', 'not for me');
		check('rejected', r.ok, r.status);
		const x = await row(t.id);
		check('still unassigned and offered', x && !(x.assignee > 0) && x.status === 'new', x ? (x.assignee_ident || 'nobody') + ' ' + x.status : 'missing');
		check('but off my list', !(await onMine(t.id)));
	} else check('offered', false);
}
return finish();
