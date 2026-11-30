// References by notification.  Parts:
//   setup    the survey and one reference notification per case, each firing on its own value of rn_kind
//   records  a record for each case
//   check    each record is referenced to the people its notification names, assigned to nobody, and no email is
//            sent.  Notifications are sent by a background process, so this returns pending until each has run.
const me = CONFIG.user;
const refs = async (sId, id) => (await getJson('/surveyKPI/managed/references/' + sId + '?record=' + encodeURIComponent(id)))
	.map(x => typeof x === 'string' ? x : (x.ident || x.user || x.userIdent));
const nName = c => 'CM reference notification - ' + c.kind;
if (CONFIG.part === 'setup') {
	const a = await ensureSurvey(T.survey);
	if (a) {
		const err = await setCase(a.id, { ...T.survey.caseSettings, multipleAssignees: false });
		check('case settings', !err, err);
		const rId = await roleId(T.role);
		const users = await getJson('/surveyKPI/userList');
		const members = users.filter(u => (u.roles || []).some(r => r.id === rId || r.name === T.role)).map(u => u.ident);
		check('role ' + T.role + ' has members', members.length > 0, members.join(','));
		for (const c of T.cases) {
			const to = c.to === '{role}' ? '_role:' + rId : c.to;
			const x = await ensureNotification({ name: nName(c), trigger: 'submission', target: 'reference', enabled: true,
				filter: "${rn_kind} = '" + c.kind + "'", bundle: false, s_id: a.id, remote_user: to,
				notifyDetails: { survey_case: a.ident, assign_question: c.question || '', emails: [], emailAssigned: false } });
			check(nName(c) + ': enabled reference', x && x.enabled && x.target === 'reference' && x.remote_user === to, x ? x.target + ' ' + x.remote_user : 'missing');
		}
		result.state = { a, members };
	}
} else if (CONFIG.part === 'records') {
	const { a } = S;
	for (const c of T.cases) check('record ' + c.kind + ' made', await submit(a.ident, inst(c.kind), { rn_kind: c.kind, rn_status: 'open', ...c.answers }));
} else if (CONFIG.part === 'check') {
	const { a, members } = S;
	const want = c => c.expect.flatMap(e => e === '{user}' ? [me] : e === '{roleMembers}' ? members : [e]);
	// A notification has run once the record holds the references it should.  One that resolves to nobody leaves no
	// trace, so it is given time after the others have run
	const ran = async c => !want(c).length || sorted(await refs(a.id, inst(c.kind))) === sorted(want(c));
	const done = await waitFor(async () => { for (const c of T.cases) if (!(await ran(c))) return false; return true; }, 30000, 5000);
	result.pending = !done;
	if (done) {
		await sleep(10000);
		for (const c of T.cases) {
			const id = inst(c.kind), got = await refs(a.id, id);
			check(c.kind + ': referenced to ' + (want(c).join(',') || 'nobody'), sorted(got) === sorted(want(c)), got.join(','));
			check(c.kind + ': assigned to nobody', ((await owners(a.ident, id)) || []).length === 0);
			const sent = (await events(a.id, id, 'notification')).filter(e => e.status === 'success' && /email/i.test(e.description || ''));
			check(c.kind + ': no email sent', sent.length === 0, sent.map(e => e.description).join(' | '));
		}
	}
}
return finish();
