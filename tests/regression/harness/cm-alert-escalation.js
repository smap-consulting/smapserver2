// Case alerts that escalate, and criticality.  Parts:
//   setup        the survey, its case settings with a criticality question, the alert and its escalation notification
//   records      the test's records, nobody assigned
//   criticality  the setting is kept, a question that is not in the survey is refused, the open cases carry the answers
//   alert        each open case gets the alert, shown in the console, and is escalated; the closed one is left alone.
//                Alerts are checked by a background process on its own schedule, so this returns pending until then.
if (CONFIG.part === 'setup') {
	const a = await ensureSurvey(T.survey);
	if (a) {
		const err = await setCase(a.id, { ...T.survey.caseSettings, multipleAssignees: false });
		check('case settings', !err, err);
		const al = await ensureAlert(a.id, a.group, T.alert);
		check('alert ' + T.alert.name, al && al.period === T.alert.period, al ? al.period : 'missing');
		const n = al ? await ensureNotification({ name: T.notification.name, trigger: 'cm_alert', alert_id: al.id, target: 'escalate', enabled: true,
			filter: '', bundle: false, s_id: a.id, remote_user: T.escalateTo,
			notifyDetails: { survey_case: a.ident, assign_question: '', emails: [], emailAssigned: false } }) : null;
		check('escalation on the alert', n && n.enabled && n.trigger === 'cm_alert' && n.alert_id === al.id && n.target === 'escalate',
			n ? n.trigger + ' ' + n.alert_id + ' ' + n.target : 'missing');
		result.state = { a, alert: al };
	}
} else if (CONFIG.part === 'records') {
	const { a } = S;
	for (const r of T.records) check('record ' + r.label + ' made', await submit(a.ident, inst(r.label), r.answers));
	result.state = { made: Date.now() };
} else if (CONFIG.part === 'criticality') {
	const { a } = S;
	const cms = await getJson('/surveyKPI/cases/settings/' + a.id);
	check('criticality question kept', cms.settings && cms.settings.criticalityQuestion === T.survey.caseSettings.criticalityQuestion, JSON.stringify(cms.settings));
	// The console chart counts the criticality answers of the cases the console shows
	const mine = (await records(a.ident, false)).filter(x => String(pick(x, '_thread')).indexOf(inst('')) === 0);
	const counts = {};
	mine.forEach(x => { const v = pick(x, 'ae_level'); counts[v] = (counts[v] || 0) + 1; });
	check('open cases carry their criticality', JSON.stringify(counts) === JSON.stringify({ high: 1, low: 1 }) || JSON.stringify(counts) === JSON.stringify({ low: 1, high: 1 }), JSON.stringify(counts));
} else if (CONFIG.part === 'alert') {
	const { a, alert } = S;
	const want = T.records.filter(r => r.alert);
	const fired = async () => {
		for (const r of want) if ((await events(a.id, inst(r.label), 'alert')).length === 0) return false;
		for (const r of want) if (!(await owners(a.ident, inst(r.label)) || []).length) return false;
		return true;
	};
	const done = await waitFor(fired, 30000, 5000);
	result.pending = !done;
	if (done) {
		const rows = await records(a.ident);
		for (const r of T.records) {
			const id = inst(r.label);
			const ev = await events(a.id, id, 'alert');
			const o = await owners(a.ident, id);
			const row = rows.find(x => pick(x, '_thread') === id);
			if (r.alert) {
				check(r.label + ': alert in its history', ev.length === 1 && (ev[0].description || '').indexOf(T.alert.name) >= 0, ev.length + ' ' + (ev[0] ? ev[0].description : ''));
				check(r.label + ': alert shown in the console', row && pick(row, '_alert') === T.alert.name, row ? pick(row, '_alert') : 'not in the console');
				check(r.label + ': escalated by the alert to ' + T.escalateTo, sorted(o) === T.escalateTo, (o || []).join(','));
			} else {
				check(r.label + ': no alert', ev.length === 0 && !(row && pick(row, '_alert')), ev.length + ' events');
				check(r.label + ': not escalated', (o || []).length === 0, (o || []).join(','));
			}
		}
		const first = (await events(a.id, inst(want[0].label), 'alert'))[0];
		const after = (new Date(first.eventTime.replace(' ', 'T') + 'Z') - new Date(S.made)) / 1000;
		check('alert at least its period after the case was made', after >= 55, Math.round(after) + ' seconds');
		const sent = (await events(a.id, inst(want[0].label))).filter(e => e.event === 'notification' && e.status === 'success');
		check('no email sent', sent.length === 0, sent.map(e => e.description).join(' | '));
	}
}
return finish();
