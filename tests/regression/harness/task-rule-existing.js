// Tasks from existing data and their initial data.  Parts:
//   setup        the source and target surveys, and two records of this run
//   rules        a rule for each kind of initial data, applied to existing data only: a task for each of the run's
//                records, with the initial data the rule says
//   later        a record submitted after the rules makes no task
//   prepopulate  completing a pre-populated task adds a target record and leaves the source alone
//   update       completing an update task updates the source record
//   cleanup      the run's rules deleted
const me = CONFIG.user;
const groupName = r => 'Task existing ' + r.label + ' ' + CONFIG.run;
const tasksOf = async label => (await taskList(S.groups[label])).filter(t => t.status !== 'cancelled');
const onDevice = async id => (await deviceTasks()).find(x => x.task && x.task.id === id);
if (CONFIG.part === 'setup') {
	const src = await ensureSurvey(T.source), tgt = await ensureSurvey(T.target);
	if (src && tgt) {
		for (const n of ['e1', 'e2']) check('record ' + n, await submit(src.ident, inst(n), { e_name: n + '-' + CONFIG.run, e_run: String(CONFIG.run), e_note: 'before' }));
		result.state = { src, tgt, meId: await userId(me), groups: {} };
	}
} else if (CONFIG.part === 'rules') {
	const groups = { ...S.groups };
	for (const r of T.rules) {
		if (!groups[r.label]) {
			const tgt = r.target === 'source' ? S.src : S.tgt;
			groups[r.label] = await ensureTaskGroup({ task_group_name: groupName(r), source_project: CONFIG.project, survey_name: tgt.name, target_survey_id: tgt.id,
				user_id: S.meId, role_id: 0, fixed_role_id: 0, source_survey_id: S.src.id, source_survey_name: T.source.name, address_columns: [],
				blank: r.initial === 'blank', prepopulate: r.initial === 'prepopulate', update_results: r.initial === 'update_results',
				filter: { advanced: "${e_run} = '" + CONFIG.run + "'" }, add_current: true, add_future: false, complete_all: false, assign_auto: false,
				taskStart: -1, taskAfter: 0, taskUnits: 'hours', taskDuration: 1, durationUnits: 'hours', emailDetails: { subject: '', content: '' } });
		}
	}
	result.state = { groups };
	S.groups = groups;
	const ready = await waitFor(async () => { for (const r of T.rules) if ((await tasksOf(r.label)).length < 2) return false; return true; }, 30000, 4000);
	result.pending = !ready;
	if (ready) {
		for (const r of T.rules) {
			const tasks = await tasksOf(r.label);
			check(r.label + ': a task for each existing record', tasks.length === 2, tasks.length + ' tasks');
			const d = tasks.length ? await onDevice(tasks[0].id) : null;
			const tgt = r.target === 'source' ? S.src : S.tgt;
			check(r.label + ': opens ' + tgt.name, d && d.task.form_id === tgt.ident, d ? d.task.form_id : 'not on my device');
			if (r.initial === 'blank') {
				check('none: a blank form', d && !d.task.update_id && (!d.task.initial_data_source || d.task.initial_data_source === 'none'),
					d ? d.task.initial_data_source + ' ' + (d.task.update_id || '') : '');
			} else if (r.initial === 'prepopulate') {
				// The record's answers are copied into the task, which is not tied to the record
				check('prepopulate: filled from a copy of the record', d && d.task.initial_data_source === 'task' && !d.task.update_id,
					d ? d.task.initial_data_source + ' ' + (d.task.update_id || '') : '');
			} else {
				check('update: opens the record itself', d && d.task.initial_data_source === 'survey' && /^uuid:tkre-/.test(d.task.update_id || ''),
					d ? d.task.initial_data_source + ' ' + (d.task.update_id || '') : '');
			}
		}
	}
} else if (CONFIG.part === 'later') {
	check('record after the rules', await submit(S.src.ident, inst('e3'), { e_name: 'e3-' + CONFIG.run, e_run: String(CONFIG.run), e_note: 'after' }));
	await sleep(8000);
	for (const r of T.rules) {
		const tasks = await tasksOf(r.label);
		check(r.label + ': no task for it, the rule is for existing data only', tasks.length === 2, tasks.length + ' tasks');
	}
} else if (CONFIG.part === 'prepopulate') {
	const t = (await tasksOf('prepopulate'))[0];
	const d = t ? await onDevice(t.id) : null;
	if (!S.preDone && d) {
		check('completed', await submit(S.tgt.ident, inst('p1'), { e_name: 'from the task', e_visit: 'done' }, { assignmentId: d.assignment.assignment_id }));
		result.state = { preDone: true };
	}
	const rec = await record(S.tgt.ident, inst('p1'));
	check('a new record in the target survey', rec && pick(rec, 'e_visit') === 'done', rec ? '' : 'missing');
	const srcs = [await record(S.src.ident, inst('e1')), await record(S.src.ident, inst('e2'))];
	check('the source records are left as they were', srcs.every(x => x && pick(x, 'e_note') === 'before'), srcs.map(x => x ? pick(x, 'e_note') : 'missing').join(','));
} else if (CONFIG.part === 'update') {
	const t = (await tasksOf('update'))[0];
	let d = S.updTask;
	if (!d) {
		d = t ? await onDevice(t.id) : null;
		if (d) {
			check('completed', await submit(S.src.ident, inst('u1'), { e_name: 'updated', e_run: String(CONFIG.run), e_note: 'updated by the task' },
				{ assignmentId: d.assignment.assignment_id, opened: d.task.update_id }));
			result.state = { updTask: { task: { update_id: d.task.update_id } } };
		}
	}
	const thread = d ? d.task.update_id : null;
	const latestId = thread ? await latest(S.src.ident, thread) : null;
	const rec = latestId ? await record(S.src.ident, latestId) : null;
	result.pending = !(rec && pick(rec, 'e_note') === 'updated by the task');
	if (!result.pending) {
		check('the record the task was for is updated', true, latestId);
		const all = (await records(S.src.ident)).filter(x => pick(x, '_thread') === thread);
		check('updated, not copied', all.length === 1, all.length + ' records on its thread');
	}
} else if (CONFIG.part === 'cleanup') {
	for (const r of T.rules) {
		const id = S.groups && S.groups[r.label];
		if (!id) continue;
		const resp = await fetch('/surveyKPI/assignments/' + id, { method: 'DELETE', headers: H });
		check(r.label + ': rule deleted', resp.ok, resp.status);
	}
}
return finish();
