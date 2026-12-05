// Tasks on the WebForms page.  Parts:
//   setup    the group and four tasks of this run: assigned, offered (Self Assign), to reject, and persistent
//   listed   on My Work: the assigned task opens its form for its assignment; the offered one is shown but cannot be opened
//   menu     on the page, Accept from the ... menu makes the offered task open; Reject, with a reason, turns that task red
//            and stops it opening
//   persist  the persistent task completed
//   after    reloaded: the accepted task opens, the rejected one is gone, the persistent one is still there
//   cleanup  the run's tasks deleted
const me = CONFIG.user;
const name = label => 'Webforms ' + label + ' ' + CONFIG.run;
// The task's button on the page, found by its name
const entry = label => [...document.querySelectorAll('#task_list a.task')].find(a => a.textContent.indexOf(name(label)) >= 0);
const opens = a => a && !a.classList.contains('disabled') && /\/webForm\//.test(a.getAttribute('href') || '');
const mine = async () => (await deviceTasks()).filter(x => x.task && (x.task.title || '').indexOf(String(CONFIG.run)) >= 0);
const byLabel = (ts, label) => ts.find(x => x.task.title === name(label));
if (CONFIG.part === 'setup') {
	const s = await ensureSurvey(T.survey);
	const tg = s ? await ensureTaskGroup({ task_group_name: T.taskGroup }) : null;
	const meId = await userId(me);
	result.state = { s, tg, meId };
	if (tg) await clearTasks(tg, 'tasks');
	if (tg) {
		for (const [label, props] of [['assigned', { assignee: meId }], ['offered', { assignee: 0, assign_auto: true }], ['reject', { assignee: meId }], ['persist', { assignee: meId, repeat: true }]]) {
			const r = await saveTask(tg, { name: name(label), form_id: s.id, from: utc(Date.now() + 3600e3), ...props });
			check(label + ' task', r.ok, r.status);
		}
	}
} else if (CONFIG.part === 'listed') {
	await waitFor(() => entry('assigned'), 15000, 500);
	const a = entry('assigned'), o = entry('offered');
	check('assigned task listed', a, document.querySelectorAll('#task_list a.task').length + ' tasks on the page');
	check('it opens its form for the assignment', opens(a) && /assignment_id=\d+/.test(a.getAttribute('href')), a ? a.getAttribute('href').replace(/[?&=]/g, ' ') : '');
	check('offered task listed', o);
	check('offered task cannot be opened until accepted', o && !opens(o), o ? o.className : '');
} else if (CONFIG.part === 'menu') {
	const item = (label, cls) => { const a = entry(label); return a ? a.closest('.btn-group').parentElement.querySelector('a.' + cls + '[data-id="' + a.id.replace('a_', '') + '"]') : null; };
	const acc = item('offered', 'task-action-accept');
	check('offered task has Accept in its menu', acc);
	if (acc) {
		acc.click();
		await waitFor(() => opens(entry('offered')), 10000, 500);
		check('accepted from the menu: it now opens', opens(entry('offered')), entry('offered') ? entry('offered').className : '');
	}
	const rej = item('reject', 'task-action-reject');
	check('assigned task has Reject in its menu', rej);
	if (rej) {
		rej.click();
		const input = await waitFor(() => document.querySelector('.modal.show input.form-control'), 5000, 250);
		check('Reject asks for the reason', input);
		if (input) {
			input.value = 'cannot do this one';
			input.dispatchEvent(new Event('input', { bubbles: true }));
			input.closest('.modal').querySelector('.btn-primary').click();
			await waitFor(() => entry('reject') && entry('reject').classList.contains('btn-danger'), 10000, 500);
			const r = entry('reject');
			check('rejected task shown in red', r && r.classList.contains('btn-danger'), r ? r.className : 'not listed');
			check('and can no longer be opened', r && !opens(r), r ? r.getAttribute('href') : '');
		}
	}
} else if (CONFIG.part === 'persist') {
	if (!S.persistSent) {
		const p = byLabel(await mine(), 'persist');
		check('persistent task completed', p && await submit(S.s.ident, inst('p1'), { t_name: 'done once' }, { assignmentId: p.assignment.assignment_id, noWait: true }));
		result.state = { persistSent: true };
	}
	result.pending = !(await waitFor(async () => !!(await record(S.s.ident, inst('p1'))), 30000, 3000));
} else if (CONFIG.part === 'after') {
	await waitFor(() => entry('assigned'), 15000, 500);
	const o = entry('offered'), r = entry('reject'), p = entry('persist');
	check('accepted task opens', opens(o), o ? o.className : 'not listed');
	check('rejected task gone from the list', !r, r ? r.className : '');
	check('persistent task still listed after completing it', p && opens(p), p ? p.className : 'not listed');
} else if (CONFIG.part === 'cleanup') {
	const ts = (await taskList(S.tg)).filter(t => t.name.indexOf(String(CONFIG.run)) >= 0 && t.status !== 'cancelled');
	const r = await bulk(S.tg, 'delete', ts.map(t => ({ taskId: t.id, assignmentId: t.a_id })));
	check('run\'s tasks deleted', r.ok, r.status);
	await deviceTasks();		// Acknowledge the cancellations, as a refresh does
}
return finish();
