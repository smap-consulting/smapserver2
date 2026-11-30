// References in the console.  Parts:
//   setup        the survey, and a record the owner has
//   reference    Reference gives me read access, then a second person too; who has the record does not change
//   mywork       on My Work the record is in the references list, opened read only, and not in the task list
//   dereference  De-reference removes my access only, then everybody's
const me = CONFIG.user;
const refs = async (sId, id) => (await getJson('/surveyKPI/managed/references/' + sId + '?record=' + encodeURIComponent(id)))
	.map(x => typeof x === 'string' ? x : (x.ident || x.user || x.userIdent));
const mine = async sId => (await getJson('/surveyKPI/managed/myreferences/' + sId)).map(x => typeof x === 'string' ? x : x.instanceid);
const onDevice = async thread => (await deviceTasks()).filter(t => t.task && t.task.update_id === thread);
if (CONFIG.part === 'setup') {
	const a = await ensureSurvey(T.survey);
	if (a) {
		const err = await setCase(a.id, { ...T.survey.caseSettings, multipleAssignees: false });
		check('case settings', !err, err);
		const r1 = inst('r1');
		check('record made', await submit(a.ident, r1, { rf_note: 'watched', rf_status: 'open' }));
		const r = await post('/surveyKPI/managed/assign/' + a.id + '/' + encodeURIComponent(T.owner), { record: r1 });
		check('given to ' + T.owner, r.ok && sorted(await owners(a.ident, r1)) === T.owner, r.status);
		result.state = { a, r1 };
	}
} else if (CONFIG.part === 'reference') {
	const { a, r1 } = S;
	let r = await post('/surveyKPI/managed/reference/' + a.id, { record: r1, users: me });
	check('Reference saved', r.ok, r.status + ' ' + (r.ok ? '' : (await r.text()).slice(0, 120)));
	check('I reference it', sorted(await refs(a.id, r1)) === me, (await refs(a.id, r1)).join(','));
	check('the console marks it as mine', (await mine(a.id)).includes(r1), (await mine(a.id)).length + ' referenced');
	check('who has it is unchanged', sorted(await owners(a.ident, r1)) === T.owner, (await owners(a.ident, r1)).join(','));
	r = await post('/surveyKPI/managed/reference/' + a.id, { record: r1, users: T.watcher });
	check('a second person references it too', r.ok && sorted(await refs(a.id, r1)) === sorted([me, T.watcher]), (await refs(a.id, r1)).join(','));
	check('who has it is still unchanged', sorted(await owners(a.ident, r1)) === T.owner, (await owners(a.ident, r1)).join(','));
	const ev = (await events(a.id, r1)).map(e => e.description || '').filter(d => /referenc/i.test(d));
	check('history records the references', ev.length >= 2, ev.slice(0, 2).join(' | '));
	const t = await onDevice(r1);
	check('on my device as a read-only reference, not a case', t.length === 1 && t[0].task.type === 'reference' && t[0].task.read_only === true,
		t.map(x => x.task.type + (x.task.read_only ? ' read only' : '')).join(',') || 'not listed');
	check('the reference shows who has the record', t.length === 1 && t[0].task.assignee === T.owner, t.length ? t[0].task.assignee : '');
} else if (CONFIG.part === 'mywork') {
	const { r1 } = S;
	const enc = encodeURIComponent(r1);
	await waitFor(() => document.querySelector('#reference_list a[href*="' + enc + '"]'), 15000, 500);
	const link = document.querySelector('#reference_list a[href*="' + enc + '"]');
	check('in the My Work references list', link, link ? '' : document.querySelectorAll('#reference_list a').length + ' references listed');
	check('opened read only', link && /viewOnly=true/.test(link.getAttribute('href')) && /readonly=true/.test(link.getAttribute('href')));
	check('not in the task list', !document.querySelector('#task_list a[href*="' + enc + '"]'));
	const count = (document.querySelector('#references_count') || {}).textContent || '';
	check('references counted', /\(\d+\)/.test(count) && Number(count.replace(/\D/g, '')) >= 1, count);
} else if (CONFIG.part === 'dereference') {
	const { a, r1 } = S;
	let r = await post('/surveyKPI/managed/unreference/' + a.id, { record: r1, users: me });
	check('De-reference saved', r.ok, r.status);
	check('only my access removed', sorted(await refs(a.id, r1)) === T.watcher, (await refs(a.id, r1)).join(','));
	check('no longer marked as mine', !(await mine(a.id)).includes(r1));
	check('off my device', (await onDevice(r1)).length === 0);
	check('who has it is unchanged', sorted(await owners(a.ident, r1)) === T.owner, (await owners(a.ident, r1)).join(','));
	r = await post('/surveyKPI/managed/unreference/' + a.id, { record: r1, users: '' });
	check('removing all references', r.ok && (await refs(a.id, r1)).length === 0, (await refs(a.id, r1)).join(','));
	await post('/surveyKPI/managed/assign/' + a.id + '/_none', { record: r1 });
}
return finish();
