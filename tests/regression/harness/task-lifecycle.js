// The task lifecycle.  Parts:
//   setup     the survey and a task group
//   complete  a task submitted with its assignment is completed (applied by a background process, so pending until then)
//   reject    a task rejected on the device is rejected and off the device
//   cancel    a task deleted by an administrator is cancelled, the device sees that, and after its refresh it is gone
const me = CONFIG.user;
const row = async (tg, id) => (await taskList(tg)).find(x => x.id === id);
const onDevice = async id => (await deviceTasks()).filter(x => x.task && x.task.id === id);
async function myTask(label) {
	const name = 'Lifecycle ' + label + ' ' + CONFIG.run;
	const r = await saveTask(S.tg, { name, form_id: S.s.id, assignee: S.meId, from: utc(Date.now() + 3600e3) });
	const t = (await taskNamed(S.tg, name))[0];
	check(label + ': task assigned to me', r.ok && t && t.status === 'accepted', r.status + ' ' + (t ? t.status : 'missing'));
	const d = t ? await onDevice(t.id) : [];
	check(label + ': on my device', d.length === 1 && d[0].assignment.assignment_status === 'accepted', d.map(x => x.assignment.assignment_status).join(','));
	return { t, d: d[0] };
}
if (CONFIG.part === 'setup') {
	const s = await ensureSurvey(T.survey);
	const tg = s ? await ensureTaskGroup({ task_group_name: T.taskGroup }) : null;
	check('task group', tg, tg);
	result.state = { s, tg, meId: await userId(me) };
} else if (CONFIG.part === 'complete') {
	let t = S.completeTask;
	if (!t) {
		const m = await myTask('complete');
		t = m.t;
		if (t) {
			const ok = await submit(S.s.ident, inst('c1'), { t_name: 'done', t_note: 'completed task' }, { assignmentId: t.a_id, noWait: true });
			check('submitted with its assignment', ok);
		}
		result.state = { completeTask: t };
	}
	if (t) {
		const done = await waitFor(async () => { const x = await row(S.tg, t.id); return x && x.status === 'submitted' ? x : null; }, 30000, 3000);
		result.pending = !done;
		if (done) {
			check('completed', true, done.status);
			check('off my device', (await onDevice(t.id)).length === 0);
		}
	}
} else if (CONFIG.part === 'reject') {
	const { t, d } = await myTask('reject');
	if (d) {
		const err = await deviceSends([{ task: d.task, assignment: { ...d.assignment, assignment_status: 'rejected', task_comment: 'cannot do it' } }]);
		check('device sent the rejection', !err, err);
		const x = await row(S.tg, t.id);
		check('rejected', x && x.status === 'rejected', x ? x.status : 'missing');
		check('off my device', (await onDevice(t.id)).length === 0);
	}
} else if (CONFIG.part === 'cancel') {
	const { t } = await myTask('cancel');
	if (t) {
		const r = await bulk(S.tg, 'delete', [{ taskId: t.id, assignmentId: t.a_id }]);
		const x = await row(S.tg, t.id);
		check('cancelled by the administrator', r.ok && x && x.status === 'cancelled', r.status + ' ' + (x ? x.status : 'missing'));
		const d = await onDevice(t.id);
		check('the device sees it cancelled', d.length === 1 && d[0].assignment.assignment_status === 'cancelled', d.map(x => x.assignment.assignment_status).join(',') || 'not listed');
		check('after the next refresh it is gone from the device', (await onDevice(t.id)).length === 0);
		check('and deleted, so no longer listed', !(await row(S.tg, t.id)));
	}
}
return finish();
