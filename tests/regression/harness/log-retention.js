// How long the server's log, user trails and report files are kept.  One part:
//   check  the settings are read back with valid values, and saves with values out of range are refused and change nothing.
//          A save that is wrongly accepted is put back at once.
const KEYS = ['keep_log_days', 'keep_view_log_days', 'keep_log_archive_years', 'keep_trail_days', 'keep_report_days'];
const save = data => post('/surveyKPI/server', { settings: JSON.stringify(data) });
const pickKeys = s => KEYS.map(k => k + '=' + s[k]).join(' ');

if (CONFIG.part === 'check') {
	const s = await getJson('/surveyKPI/server');
	const has = KEYS.every(k => Number.isInteger(s[k]));
	check('settings read', has, pickKeys(s));
	if (has) {
		check('settings valid', s.keep_view_log_days >= 1 && s.keep_log_days >= s.keep_view_log_days && s.keep_log_days <= 3650
			&& s.keep_trail_days >= 1 && s.keep_trail_days <= 3650 && s.keep_log_archive_years >= 0 && s.keep_log_archive_years <= 100
			&& s.keep_report_days >= 0 && s.keep_report_days <= 3650, pickKeys(s));
		for (const r of T.refused) {
			const bad = { ...s, ...r.set };
			if (r.set.keep_view_log_days === 'logPlus1') bad.keep_view_log_days = s.keep_log_days + 1;
			const resp = await save(bad);
			const text = await resp.text();
			if (resp.ok) await save(s);		// Should not happen, put it back
			check('refused ' + r.name, !resp.ok && text.includes(r.expect), resp.status + ' ' + text.slice(0, 120));
		}
		const after = await getJson('/surveyKPI/server');
		check('nothing changed', pickKeys(after) === pickKeys(s), pickKeys(after));
	}
}

return finish();
