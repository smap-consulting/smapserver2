// Allow erasing of data, and who can erase.  Parts:
//   setup    the test survey with a record, and a second survey soft deleted, ready to erase
//   turnOff  the settings read back, days out of range refused, then Allow erasing turned off (write)
//   off      pre-check, delete results, restore and erase all refused, nothing changed
//   restore  Allow erasing put back as it was (write), run even when an earlier part fails
//   on       an administrator passes the pre-check, erases the deleted survey and deletes the results
const save = data => post('/surveyKPI/server', { settings: JSON.stringify(data) });
const eraseCheck = async (sId, action) => {
	const r = await fetch('/surveyKPI/surveyResults/' + sId + '/erasecheck?action=' + action, { headers: H, cache: 'no-store' });
	return { ok: r.ok, status: r.status, text: await r.text() };
};
const listed = async sId => (await getJson('/surveyKPI/surveys?projectId=' + CONFIG.project + '&deleted=true&blocked=true')).find(s => s.id === sId);
const softDelete = sId => fetch('/surveyKPI/survey/' + sId, { method: 'DELETE', headers: H });
const erase = sId => fetch('/surveyKPI/survey/' + sId + '?hard=true&delData=true', { method: 'DELETE', headers: H });

if (CONFIG.part === 'setup') {
	const s = await ensureSurvey(T.survey);
	const e = await ensureSurvey(T.eraseSurvey);
	if (s && e) {
		const id = inst('a');
		check('record submitted', await submit(s.ident, id, { es_name: 'Erase ' + CONFIG.run }), '');
		const cur = await listed(e.id);
		if (cur && !cur.deleted) {
			const r = await softDelete(e.id);
			check('second survey deleted', r.ok, r.status + ' ' + (await r.text()).slice(0, 120));
		}
		check('second survey is deleted', (await listed(e.id) || {}).deleted, '');
		result.state = { s, e, instanceid: id };
	}
}

if (CONFIG.part === 'turnOff') {
	const s = await getJson('/surveyKPI/server');
	check('allow_erase read', typeof s.allow_erase === 'boolean', String(s.allow_erase));
	check('keep_purge_days read', Number.isInteger(s.keep_purge_days) && s.keep_purge_days >= 0 && s.keep_purge_days <= 3650, String(s.keep_purge_days));
	for (const r of T.refused) {
		const resp = await save({ ...s, ...r.set });
		const text = await resp.text();
		if (resp.ok) await save(s);		// Should not happen, put it back
		check('refused ' + r.name, !resp.ok && text.includes(r.expect), resp.status + ' ' + text.slice(0, 120));
	}
	const r = await save({ ...s, allow_erase: false });
	check('erasing turned off', r.ok, r.status + ' ' + (await r.text()).slice(0, 120));
	const after = await getJson('/surveyKPI/server');
	check('read back off', after.allow_erase === false, String(after.allow_erase));
	check('purge days unchanged', after.keep_purge_days === s.keep_purge_days, String(after.keep_purge_days));
	result.state = { origAllow: typeof s.allow_erase === 'boolean' ? s.allow_erase : true };
}

if (CONFIG.part === 'off') {
	const msg = T.offMessage;
	for (const action of ['delete', 'restore']) {
		const c = await eraseCheck(S.s.id, action);
		check('pre-check ' + action + ' says turned off', c.ok && c.text.includes(msg), c.status + ' ' + c.text.slice(0, 120));
	}
	const d = await fetch('/surveyKPI/surveyResults/' + S.s.id, { method: 'DELETE', headers: H });
	const dText = await d.text();
	check('delete results refused', dText.includes(msg), d.status + ' ' + dText.slice(0, 120));
	check('record still there', await record(S.s.ident, S.instanceid), '');

	const report = { report_name: 'restore_' + T.survey.name, report_type: 'restore', pId: CONFIG.project, params: { sId: S.s.id } };
	const b = await post('/surveyKPI/background_report?tz=UTC', { report: JSON.stringify(report) });
	const bText = await b.text();
	check('restore refused', !b.ok && bText.includes(msg), b.status + ' ' + bText.slice(0, 120));

	const e = await erase(S.e.id);
	const eText = await e.text();
	check('erase survey refused', !e.ok && eText.includes(msg), e.status + ' ' + eText.slice(0, 120));
	check('deleted survey still there', (await listed(S.e.id) || {}).deleted, '');
}

if (CONFIG.part === 'restore') {
	const s = await getJson('/surveyKPI/server');
	const want = S.origAllow === undefined ? true : S.origAllow;
	if (s.allow_erase !== want) {
		const r = await save({ ...s, allow_erase: want });
		check('allow erasing put back', r.ok, r.status + ' ' + (await r.text()).slice(0, 120));
	}
	const after = await getJson('/surveyKPI/server');
	check('allow erasing is ' + want, after.allow_erase === want, String(after.allow_erase));
}

if (CONFIG.part === 'on') {
	const s = await getJson('/surveyKPI/server');
	if (!s.allow_erase) {
		check('erasing is on on this server', false, 'Allow erasing was off before the test, nothing more to check');
	} else {
		for (const action of ['delete', 'restore']) {
			const c = await eraseCheck(S.s.id, action);
			check('pre-check ' + action + ' passes', c.ok && c.text === '', c.status + ' ' + c.text.slice(0, 120));
		}
		const e = await erase(S.e.id);
		check('deleted survey erased', e.ok, e.status + ' ' + (await e.text()).slice(0, 120));
		check('erased survey gone', !(await listed(S.e.id)), '');
		const d = await fetch('/surveyKPI/surveyResults/' + S.s.id, { method: 'DELETE', headers: H });
		const dText = await d.text();
		check('results deleted', d.ok && dText === '', d.status + ' ' + dText.slice(0, 120));
		check('record gone', !(await record(S.s.ident, S.instanceid).catch(() => null)), '');
	}
}

return finish();
