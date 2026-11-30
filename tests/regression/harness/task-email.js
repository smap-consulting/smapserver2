// Email tasks.  Parts:
//   setup     the surveys and a record of this run
//   unsent    a rule from existing data assigning to two addresses: a task for each address, Not Sent, nothing sent
//   complete  a task completed through its link is recorded against its email address
//   cleanup   the run's tasks deleted and its rule removed, so nothing can be sent later
const groupName = 'Task email ' + CONFIG.run;
const mine = async () => (await taskList(S.tg)).filter(t => t.status !== 'deleted');
if (CONFIG.part === 'setup') {
	const src = await ensureSurvey(T.source), tgt = await ensureSurvey(T.target);
	if (src && tgt) {
		check('record', await submit(src.ident, inst('m1'), { m_name: 'Mary', m_run: String(CONFIG.run) }));
		result.state = { src, tgt };
	}
} else if (CONFIG.part === 'unsent') {
	let tg = S.tg;
	if (!tg) {
		tg = await ensureTaskGroup({ task_group_name: groupName, source_project: CONFIG.project, survey_name: S.tgt.name, target_survey_id: S.tgt.id,
			user_id: 0, role_id: 0, fixed_role_id: 0, emails: T.emails.join(','), source_survey_id: S.src.id, source_survey_name: T.source.name,
			address_columns: [], blank: true, prepopulate: false, update_results: false, filter: { advanced: "${m_run} = '" + CONFIG.run + "'" },
			add_current: true, add_future: false, complete_all: false, assign_auto: false, taskStart: -1, taskAfter: 0, taskUnits: 'hours',
			taskDuration: 1, durationUnits: 'hours', emailDetails: T.emailDetails });
		result.state = { tg };
		S.tg = tg;
	}
	const ts = await waitFor(async () => { const x = await mine(); return x.length >= T.emails.length ? x : null; }, 30000, 3000);
	result.pending = !ts;
	if (ts) {
		const byEmail = Object.fromEntries(ts.map(t => [t.emails || t.assignee_name || t.assignee_ident, t.status]));
		check('a task for each address', sorted(Object.keys(byEmail)) === sorted(T.emails), JSON.stringify(byEmail));
		check('Not Sent, waiting for review', Object.values(byEmail).every(s => s === 'unsent'), JSON.stringify(byEmail));
		const d = await getJson('/surveyKPI/tasks/taskgroup/details/' + tg);
		const e = (d.rule && d.rule.emailDetails) || {};
		check('subject and body kept with the rule', e.subject === T.emailDetails.subject && e.content === T.emailDetails.content, JSON.stringify(e));
		result.state = { ...result.state, tasks: ts.map(t => ({ taskId: t.id, assignmentId: t.a_id, email: t.emails || t.assignee_name, link: t.action_link })) };
	}
} else if (CONFIG.part === 'complete') {
	const t = (S.tasks || [])[0];
	const ident = t && t.link ? t.link.split('/').pop() : null;
	if (!ident) {
		check('task has a link', false, 'no link on an unsent task');
	} else {
		if (!S.completed) {
			// Open the link as the recipient would; the form it gives carries the key its submission uses
			const page = await (await fetch('/webForm/action/' + encodeURIComponent(ident), { cache: 'no-store', credentials: 'omit' })).text();
			const m = page.match(/surveyData\.key='([^']+)'/);
			check('the link opens the form', m, m ? '' : page.replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ').slice(0, 100));
			const key = m ? m[1] : 'none';
			const xml = `<?xml version="1.0" encoding="UTF-8"?><main id="${S.tgt.ident}"><meta><instanceID>${inst('e1')}</instanceID></meta><tr_note>done by email</tr_note></main>`;
			const fd = new FormData();
			fd.append('xml_submission_file', new Blob([xml], { type: 'text/xml' }), 'submission.xml');
			fd.append('assignment_id', String(t.assignmentId));
			const r = await fetch('/submission/key/' + encodeURIComponent(key) + '?deviceID=' + T.prefix, { method: 'POST', body: fd });
			check('completed through the link', r.status === 201, r.status);
			result.state = { completed: true };
		}
		const rec = await waitFor(() => record(S.tgt.ident, inst('e1')), 30000, 3000);
		result.pending = !rec;
		if (rec) check('recorded against ' + t.email, pick(rec, '_user') === t.email || pick(rec, 'User') === t.email, pick(rec, '_user') || pick(rec, 'User'));
	}
} else if (CONFIG.part === 'cleanup') {
	if (S.tasks && S.tasks.length) {
		const r = await bulk(S.tg, 'delete', S.tasks.map(t => ({ taskId: t.taskId, assignmentId: t.assignmentId })));
		check('tasks deleted', r.ok, r.status);
	}
	if (S.tg) {
		const r = await fetch('/surveyKPI/assignments/' + S.tg, { method: 'DELETE', headers: H });
		check('rule removed', r.ok, r.status);
	}
}
return finish();
