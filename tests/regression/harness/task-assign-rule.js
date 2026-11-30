// Who a rule assigns to.  Parts:
//   setup        the surveys and three rules: assign from an answer, assign a role, assign a role with complete all
//   submit       one source record for each rule
//   assigned     the answer's user has the first task; each member of the role has the other two (pending until made)
//   completeOne  one member completes the task without complete all: the other's assignment is cancelled
//   completeAll  one member completes the task with complete all: the other's stays
//   cleanup      the run's open tasks cancelled, so they leave the members' lists
const tasksOf = async label => (await taskList(S.groups[label])).filter(t => (String(t.guidance || '') + String(t.address || '')).indexOf(String(CONFIG.run)) >= 0);
const statuses = ts => ts.map(t => t.assignee_ident + ' ' + t.status).sort().join(', ');
async function completeFirst(label) {
	const key = 'done_' + label;
	let ts = await tasksOf(label);
	if (!S[key]) {
		const first = ts.find(t => t.status === 'accepted');
		if (first) {
			check(label + ': completion sent for ' + first.assignee_ident, await submit(S.tgt.ident, inst('c-' + label), { tr_note: 'done' }, { assignmentId: first.a_id, noWait: true }));
			result.state = { [key]: first.assignee_ident };
			S[key] = first.assignee_ident;
		}
	}
	ts = await waitFor(async () => { const x = await tasksOf(label); return x.some(t => t.status === 'submitted') ? x : null; }, 30000, 3000);
	result.pending = !ts;
	return ts;
}
if (CONFIG.part === 'setup') {
	const src = await ensureSurvey(T.source), tgt = await ensureSurvey(T.target);
	const rId = await roleId(T.role);
	const users = await getJson('/surveyKPI/userList');
	const members = users.filter(u => (u.roles || []).some(r => r.id === rId)).map(u => u.ident).sort();
	check('role ' + T.role + ' has two members', members.length === 2, members.join(','));
	if (src && tgt) {
		const groups = {};
		for (const g of T.groups) {
			const assign = g.assign === 'data' ? { user_id: -2, role_id: 0, fixed_role_id: 0, assign_data: '${a_user}' } : { user_id: 0, role_id: rId, fixed_role_id: 0 };
			groups[g.label] = await ensureTaskGroup({ task_group_name: g.name, source_project: CONFIG.project, survey_name: tgt.name, target_survey_id: tgt.id,
				...assign, source_survey_id: src.id, source_survey_name: T.source.name, address_columns: [{ selected: true, name: 'a_name', isBarcode: false, isMedia: false }],
				blank: true, prepopulate: false, update_results: false, filter: { advanced: "${a_rule} = '" + g.label + "'" }, add_current: false, add_future: true,
				complete_all: !!g.complete_all, assign_auto: false, taskStart: -1, taskAfter: 0, taskUnits: 'hours', taskDuration: 1, durationUnits: 'hours',
				emailDetails: { subject: '', content: '' } });
			check(g.name, groups[g.label], groups[g.label]);
		}
		result.state = { src, tgt, groups, members };
	}
} else if (CONFIG.part === 'submit') {
	for (const g of T.groups) check('record for ' + g.label, await submit(S.src.ident, inst(g.label), { a_name: g.label + '-' + CONFIG.run, a_user: T.dataUser, a_rule: g.label }));
} else if (CONFIG.part === 'assigned') {
	const ready = await waitFor(async () => (await tasksOf('data')).length > 0 && (await tasksOf('one')).length >= 2 && (await tasksOf('all')).length >= 2, 30000, 4000);
	result.pending = !ready;
	if (ready) {
		const d = await tasksOf('data');
		check('from the answer: assigned to ' + T.dataUser, d.length === 1 && d[0].assignee_ident === T.dataUser, statuses(d));
		for (const label of ['one', 'all']) {
			const ts = await tasksOf(label);
			check(label + ': one task, an assignment for each member of the role', new Set(ts.map(t => t.id)).size === 1 && sorted(ts.map(t => t.assignee_ident)) === sorted(S.members),
				statuses(ts));
		}
	}
} else if (CONFIG.part === 'completeOne') {
	let ts = await completeFirst('one');
	if (ts) {
		// The other assignment is cancelled just after the completion is recorded
		ts = await waitFor(async () => { const x = await tasksOf('one'); return x.some(t => t.assignee_ident !== S.done_one && t.status === 'cancelled') ? x : null; }, 20000, 2000) || await tasksOf('one');
		const other = ts.find(t => t.assignee_ident !== S.done_one);
		check('without complete all: the other member\'s assignment is cancelled', other && other.status === 'cancelled', statuses(ts));
	}
} else if (CONFIG.part === 'completeAll') {
	const ts = await completeFirst('all');
	if (ts) {
		await sleep(5000);
		const now = await tasksOf('all');
		const other = now.find(t => t.assignee_ident !== S.done_all);
		check('with complete all: the other member\'s assignment stays', other && other.status === 'accepted', statuses(now));
	}
} else if (CONFIG.part === 'cleanup') {
	// The run's tasks are given to other users, so take them off their lists
	for (const g of T.groups) {
		const ts = (await tasksOf(g.label)).filter(t => t.status === 'accepted' || t.status === 'new');
		if (ts.length) {
			const r = await bulk(S.groups[g.label], 'delete', ts.map(t => ({ taskId: t.id, assignmentId: t.a_id })));
			check(g.label + ': open tasks cancelled', r.ok, r.status);
		}
	}
}
return finish();
