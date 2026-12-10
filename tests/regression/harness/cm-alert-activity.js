// Case alerts timed from the last activity, only on unassigned cases.  Parts:
//   setup    the survey, its case settings and the alert (1 minute quiet, unassigned only)
//   records  quiet (nobody assigned) and assigned (given to the user running the test)
//   first    quiet gets the alert, assigned does not.  Alerts are checked by a background process, so pending until then
//   touch    quiet edited in the console, which is activity; no new alert straight away
//   again    quiet gets the alert a second time, at least a minute after the edit; assigned still has none
const alerts = async id => events(S.a.id, id, 'alert');
const ms = e => new Date(String(e.eventTime).replace(' ', 'T') + 'Z').getTime();	// history read with tz UTC

if (CONFIG.part === 'setup') {
	const a = await ensureSurvey(T.survey);
	if (a) {
		const err = await setCase(a.id, { ...T.survey.caseSettings, multipleAssignees: false });
		check('case settings', !err, err);
		const al = await ensureAlert(a.id, a.group, T.alert);
		check('alert timed from the last activity', al && al.since === 'activity', al ? al.since : 'missing');
		check('alert only on unassigned cases', al && al.unassigned === true, al ? al.unassigned : 'missing');
		result.state = { a };
	}
} else if (CONFIG.part === 'records') {
	const ids = { quiet: inst('quiet'), assigned: inst('assigned') };
	check('quiet made', await submit(S.a.ident, ids.quiet, { caa_note: 'quiet', caa_status: 'open' }));
	check('assigned made', await submit(S.a.ident, ids.assigned, { caa_note: 'assigned', caa_status: 'open' }));
	const r = await post('/surveyKPI/managed/assign/' + S.a.id + '/' + encodeURIComponent(CONFIG.user), { record: ids.assigned });
	check('assigned given to ' + CONFIG.user, r.ok, r.ok ? '' : r.status);
	result.state = { ids };
} else if (CONFIG.part === 'first') {
	const q = await alerts(S.ids.quiet);
	if (q.length === 0) {
		result.pending = true;
	} else {
		check('quiet: one alert', q.length === 1, q.length);
		check('alert names the alert', (q[0].description || '').indexOf(T.alert.name) >= 0, q[0].description);
		const a = await alerts(S.ids.assigned);
		check('assigned: no alert', a.length === 0, a.length);
	}
} else if (CONFIG.part === 'touch') {
	const u = await consoleUpdate(S.a.id, S.a.group, S.ids.quiet, [{ name: 'caa_note', value: 'quiet, edited ' + CONFIG.run }]);
	check('quiet edited in the console', u.ok, u.status + ' ' + u.text);
	const touched = Date.now();
	await sleep(5000);
	const q = await alerts(S.ids.quiet);
	check('no new alert straight after the edit', q.length === 1, q.length);
	result.state = { touched };
} else if (CONFIG.part === 'again') {
	const q = await alerts(S.ids.quiet);
	if (q.length < 2) {
		result.pending = true;
	} else {
		check('quiet: alert again after a quiet spell', q.length === 2, q.length);
		const last = Math.max(...q.map(ms));
		check('second alert at least a minute after the edit', last - S.touched >= 55000, Math.round((last - S.touched) / 1000) + 's');
		const a = await alerts(S.ids.assigned);
		check('assigned: still no alert', a.length === 0, a.length);
	}
}
return finish();
