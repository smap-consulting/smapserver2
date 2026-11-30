// Bulk changes.  Parts:
//   setup   the survey, the group and three unassigned tasks of this run
//   assign  Assign user gives all three to me
//   redo    one completed and one rejected, then Set selected as assigned puts both back (pending until the completion is in)
//   delete  Delete selected cancels all three; after my device has seen that they are gone
const me = CONFIG.user;
const mine = async () => (await taskList(S.tg)).filter(t => t.name.indexOf(String(CONFIG.run)) >= 0);
const sel = ts => ts.map(t => ({ taskId: t.id, assignmentId: t.a_id }));
const statuses = ts => ts.map(t => t.name.split(' ')[1] + ' ' + (t.assignee_ident || 'nobody') + ' ' + t.status).join(', ');
const onDevice = async ids => (await deviceTasks()).filter(x => x.task && ids.includes(x.task.id));
if (CONFIG.part === 'setup') {
	const s = await ensureSurvey(T.survey);
	const tg = s ? await ensureTaskGroup({ task_group_name: T.taskGroup }) : null;
	check('task group', tg, tg);
	result.state = { s, tg, meId: await userId(me) };
	if (tg) {
		for (const n of ['one', 'two', 'three']) {
			const r = await saveTask(tg, { name: 'Bulk ' + n + ' ' + CONFIG.run, form_id: s.id, assignee: 0, from: utc(Date.now() + 3600e3) });
			check('task ' + n + ' unassigned', r.ok, r.status);
		}
	}
} else if (CONFIG.part === 'assign') {
	const r = await bulk(S.tg, 'assign', sel(await mine()), { userId: S.meId });
	const ts = await mine();
	check('Assign user saved', r.ok, r.status + ' ' + (r.ok ? '' : (await r.text()).slice(0, 100)));
	check('all three assigned to me', ts.length === 3 && ts.every(t => t.assignee === S.meId && t.status === 'accepted'), statuses(ts));
	check('all three on my device', (await onDevice(ts.map(t => t.id))).length === 3);
} else if (CONFIG.part === 'redo') {
	let ts = await mine();
	const one = ts.find(t => t.name.indexOf('one') >= 0), two = ts.find(t => t.name.indexOf('two') >= 0);
	if (!S.redoSent) {
		check('one completed', await submit(S.s.ident, inst('one'), { t_name: 'done' }, { assignmentId: one.a_id, noWait: true }));
		const d = (await onDevice([two.id]))[0];
		check('two rejected on the device', d && !(await deviceSends([{ task: d.task, assignment: { ...d.assignment, assignment_status: 'rejected', task_comment: 'later' } }])));
		result.state = { redoSent: true };
	}
	ts = await waitFor(async () => { const x = await mine(); const a = x.find(t => t.id === one.id), b = x.find(t => t.id === two.id); return a.status === 'submitted' && b.status === 'rejected' ? x : null; }, 30000, 3000);
	result.pending = !ts;
	if (ts && !S.settled) {
		// The completion is finished by more than one background step; let them all run first
		result.state = { settled: Date.now() };
		result.pending = true;
	} else if (ts && Date.now() - S.settled < 20000) {
		result.pending = true;
	} else if (ts) {
		const r = await bulk(S.tg, 'status', sel(ts.filter(t => t.id === one.id || t.id === two.id)));
		const now = await mine();
		check('Set selected as assigned saved', r.ok, r.status);
		check('completed and rejected tasks assigned again', [one.id, two.id].every(id => { const t = now.find(x => x.id === id); return t && t.status === 'accepted' && t.assignee === S.meId; }), statuses(now));
		check('and back on my device', (await onDevice([one.id, two.id])).length === 2);
	}
} else if (CONFIG.part === 'delete') {
	const ts = await mine();
	const r = await bulk(S.tg, 'delete', sel(ts));
	const now = await mine();
	check('Delete selected saved', r.ok, r.status);
	check('all three cancelled', now.length === 3 && now.every(t => t.status === 'cancelled'), statuses(now));
	const d = await onDevice(ts.map(t => t.id));
	check('my device sees them cancelled', d.length === 3 && d.every(x => x.assignment.assignment_status === 'cancelled'), d.map(x => x.assignment.assignment_status).join(','));
	check('then they are gone', (await onDevice(ts.map(t => t.id))).length === 0 && (await mine()).length === 0);
}
return finish();
