// Escalation by notification.  Parts:
//   setup     the survey and stage 2 in one bundle, one assignee at a time, the three escalation notifications
//   new       a new record is assigned to the first user by the notification on its submission
//   escalate  an update escalates it to the second user, in the form the notification names
//   closed    a record made closed is not escalated, though the notification's filter matches
//   role      a role escalation in a one-assignee bundle assigns one member of the role
// Escalations are applied by a background process, so a part returns pending until it has happened.
if (CONFIG.part === 'setup') {
	const a = await ensureSurvey(T.survey);
	const b = a ? await ensureSurvey(T.stage2, a.id) : null;
	if (a && b) {
		const err = await setCase(a.id, { ...T.survey.caseSettings, multipleAssignees: false });
		check('case settings, one assignee', !err, err);
		const rId = await roleId(T.role);
		check('role ' + T.role + ' exists', rId, rId);
		const ids = {};
		for (const n of T.notifications) {
			const to = n.assign === '{role}' ? '_role:' + rId : n.assign === '{first}' ? T.first : T.second;
			const x = await ensureNotification({ name: n.name, trigger: 'submission', target: 'escalate', enabled: true, filter: n.filter,
				bundle: false, s_id: a.id, remote_user: to,
				notifyDetails: { survey_case: n.form === 'stage2' ? b.ident : a.ident, assign_question: '', emails: [], emailAssigned: false } });
			check(n.name + ': enabled escalation', x && x.enabled && x.target === 'escalate' && x.filter === n.filter && x.remote_user === to,
				x ? x.target + ' ' + x.remote_user : 'missing');
			ids[n.name] = x ? x.id : null;
		}
		result.state = { a, b, rId, ids };
	}
} else if (CONFIG.part === 'new') {
	const { a } = S, r1 = inst('r1');
	if (!(await record(a.ident, r1))) check('record made', await submit(a.ident, r1, { es_level: 'new', es_status: 'open' }));
	const o = await waitFor(async () => { const x = await owners(a.ident, r1); return x && x.length ? x : null; }, 30000, 4000);
	result.pending = !o;
	if (o) {
		check('assigned on submission to ' + T.first, sorted(o) === T.first, o.join(','));
		const ev = (await events(a.id, r1, 'assigned')).map(e => e.description || '');
		check('history records the assignment', ev.some(d => d.indexOf(T.first) >= 0), ev.join(' | '));
		check('history names the case, not its id', ev.length > 0 && ev.every(d => d.indexOf('uuid:') < 0), ev.join(' | '));
	}
} else if (CONFIG.part === 'escalate') {
	const { a, b } = S, r1 = inst('r1'), r2 = inst('r2');
	if (!(await record(a.ident, r2))) {
		const opened = await latest(a.ident, r1) || r1;
		check('update made', await submit(a.ident, r2, { es_level: 'escalate', es_status: 'open' }, { opened }));
	}
	const o = await waitFor(async () => { const x = await owners(a.ident, r2); return x && x.length && x[0] !== T.first ? x : null; }, 30000, 4000);
	result.pending = !o;
	if (o) {
		check('update escalated it to ' + T.second, sorted(o) === T.second, o.join(','));
		const rec = await record(a.ident, r2);
		const form = pick(rec, '_case_survey') || pick(rec, 'Case Survey');
		check('escalated in the form the notification names', form === b.ident, form);
		const sent = (await events(a.id, r2)).filter(e => e.event === 'notification' && e.status === 'success');
		check('no email sent', sent.length === 0, sent.map(e => e.description).join(' | '));
	}
} else if (CONFIG.part === 'closed') {
	// A record made closed matches the assign-on-submission notification but is never escalated
	const { a } = S, r4 = inst('r4');
	let made = S.closedMade;
	if (!(await record(a.ident, r4))) {
		check('closed record made', await submit(a.ident, r4, { es_level: 'new', es_status: 'closed' }));
		made = Date.now();
		result.state = { closedMade: made };
	}
	const rec = await record(a.ident, r4);
	check('case is closed', rec && closedAt(rec), rec ? closedAt(rec) : 'missing');
	if (Date.now() - (made || 0) < 90000) {
		result.pending = true;		// Give the notification time to be processed
	} else {
		const o = await owners(a.ident, r4);
		check('closed case not assigned', o && o.length === 0, (o || []).join(','));
		const ev = await events(a.id, r4, 'assigned');
		check('no assignment in its history', ev.length === 0, ev.map(e => e.description).join(' | '));
	}
} else if (CONFIG.part === 'role') {
	const { a, rId } = S, r3 = inst('r3');
	if (!(await record(a.ident, r3))) check('record made', await submit(a.ident, r3, { es_level: 'role', es_status: 'open' }));
	const o = await waitFor(async () => { const x = await owners(a.ident, r3); return x && x.length ? x : null; }, 30000, 4000);
	result.pending = !o;
	if (o) {
		const users = await getJson('/surveyKPI/userList');
		const members = users.filter(u => (u.roles || []).some(r => r.id === rId || r.name === T.role)).map(u => u.ident);
		check('role escalation assigns one person', o.length === 1, o.join(','));
		check('who is a member of ' + T.role, members.includes(o[0]), o[0] + ' of ' + members.join(','));
		const m = await getJson('/surveyKPI/cases/multiple/' + a.id);
		check('bundle reports one assignee, so the dialog warns', m.multipleAssignees === false, JSON.stringify(m));
	}
}
return finish();
