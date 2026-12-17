// Legal hold on a bundle and on a case.  Parts:
//   setup    the survey; releases holds left by an earlier run; checks the user can list holds
//   submit   a record
//   bundle   holds the bundle: reason needed, not placed twice, results cannot be deleted; then releases it
//   case     holds the record's case: shown in its history, cannot be redacted or its results deleted
//   release  releases the case hold, shown in the history; the results can then be deleted
const name = 'Hold ' + T.prefix + '-' + CONFIG.run;
const holds = async () => getJson('/surveyKPI/legalhold?sId=' + S.s.id + '&tz=UTC');
const status = async () => getJson('/surveyKPI/legalhold/status/' + S.s.id);
const place = (data) => post('/surveyKPI/legalhold', { sId: S.s.id, ...data });
const release = (id) => post('/surveyKPI/legalhold/' + id + '/release', { reason: 'regression test done' });
const deleteResults = async () => {
	const r = await fetch('/surveyKPI/surveyResults/' + S.s.id, { method: 'DELETE', headers: H });
	return { ok: r.ok, status: r.status, text: await r.text() };
};

if (CONFIG.part === 'setup') {
	const s = await ensureSurvey(T.survey);
	if (s) {
		result.state = { s };
		const r = await fetch('/surveyKPI/legalhold?sId=' + s.id + '&tz=UTC', { headers: H, cache: 'no-store' });
		check('user can list holds', r.ok, r.status === 403 ? 'needs the security manager or organisation administrator group' : String(r.status));
		if (r.ok) {
			for (const h of await r.json()) {
				await post('/surveyKPI/legalhold/' + h.id + '/release', { reason: 'left by an earlier run' });
			}
		}
	}
}

if (CONFIG.part === 'submit') {
	const id = inst('a');
	check('submitted', await submit(S.s.ident, id, { lh_name: name, lh_note: 'note' }), '');
	const rec = await record(S.s.ident, id);
	if (rec) {
		result.state = { instanceid: id, thread: pick(rec, '_thread') || id };
	}
}

if (CONFIG.part === 'bundle') {
	let r = await place({ reason: '' });
	check('reason needed', r.status === 400, r.status + ' ' + (await r.text()).slice(0, 120));
	r = await place({ reason: 'Matter ' + CONFIG.run });
	const text = await r.text();
	check('bundle held', r.ok && parseInt(text, 10) > 0, r.status === 403 ? 'needs the security manager group' : r.status + ' ' + text.slice(0, 120));
	const id = parseInt(text, 10);
	check('status says held', (await status()).bundle === true, '');
	r = await place({ reason: 'again' });
	check('not held twice', r.status === 400, String(r.status));
	const d = await deleteResults();
	check('results not deleted', d.ok && d.text !== '', d.status + ' ' + d.text.slice(0, 120));
	check('record kept', !!(await record(S.s.ident, S.instanceid)), '');
	const listed = (await holds()).find(h => h.id === id);
	check('hold listed with its reason', listed && listed.reason === 'Matter ' + CONFIG.run && !listed.thread, JSON.stringify(listed || {}).slice(0, 160));
	if (id > 0) {
		r = await release(id);
		check('bundle released', r.ok, r.status + ' ' + (await r.text()).slice(0, 120));
		check('status says not held', (await status()).bundle === false, '');
	}
}

if (CONFIG.part === 'case') {
	const reason = 'Case matter ' + CONFIG.run;
	let r = await place({ instanceid: S.instanceid, reason });
	const text = await r.text();
	check('case held', r.ok && parseInt(text, 10) > 0, r.status + ' ' + text.slice(0, 120));
	const id = parseInt(text, 10);
	result.state = { hold: id };
	const st = await status();
	check('status lists the case', !st.bundle && (st.threads || []).indexOf(S.thread) >= 0, JSON.stringify(st));
	const placed = await waitFor(async () => (await events(S.s.id, S.instanceid, 'hold_placed')).find(e => e.description === reason), 20000, 2000);
	check('history shows the hold with its reason', placed, '');
	const d = await deleteResults();
	check('results not deleted', d.ok && d.text !== '', d.status + ' ' + d.text.slice(0, 120));
	// Redaction of the held case
	const found = await getJson('/surveyKPI/rtbf?identifier=' + encodeURIComponent(name) + '&partial=false');
	const mine = (found || []).filter(m => m.survey === T.survey.name);
	check('redaction search finds the case', mine.length >= 1, mine.length + ' found');
	if (mine.length) {
		const q = mine.map(m => 'target=' + encodeURIComponent(m.target)).join('&');
		r = await fetch('/surveyKPI/rtbf?' + q, { method: 'POST', headers: H });
		const rt = await r.text();
		check('case not redacted', r.status === 409, r.status === 403 ? 'redactions must be enabled: ' + rt.slice(0, 120) : r.status + ' ' + rt.slice(0, 120));
	}
	const rec = await record(S.s.ident, S.instanceid);
	check('answers kept', rec && pick(rec, 'lh_name') === name, rec ? pick(rec, 'lh_name') : 'no record');
}

if (CONFIG.part === 'release') {
	let r = await release(S.hold);
	check('case released', r.ok, r.status + ' ' + (await r.text()).slice(0, 120));
	r = await release(S.hold);
	check('not released twice', r.status === 400, String(r.status));
	const released = await waitFor(async () => (await events(S.s.id, S.instanceid, 'hold_released')).length > 0, 20000, 2000);
	check('history shows the release', released, '');
	const listed = (await getJson('/surveyKPI/legalhold?released=true&sId=' + S.s.id + '&tz=UTC')).find(h => h.id === S.hold);
	check('released hold kept', listed && listed.releasedAt && listed.releasedBy === CONFIG.user, JSON.stringify(listed || {}).slice(0, 160));
	const d = await deleteResults();
	check('results deleted once released', d.ok && d.text === '', d.status + ' ' + d.text.slice(0, 120));
}
return finish();
