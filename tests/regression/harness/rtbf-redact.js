// Right to be forgotten redaction.  Parts:
//   setup    the survey, with rt_name and rt_photo flagged as personal data; checks the user can use redaction
//   submit   a record with its photo, then a console change of its name, so its history holds old and new names
//   redact   searches for the run's name and redacts every version found in the test survey
//   check    answers, photo file and thumbnail, history
//   restore  restores the survey's data from its uploads; the record comes back from the redacted submission file
const REDACTED = '[REDACTED]';
const name1 = 'Rtbf ' + T.prefix + '-' + CONFIG.run;			// Unique to the run, searched for
const name2 = name1 + ' changed';
const note = 'kept-' + CONFIG.run;
const photoName = 'rtbf-' + CONFIG.run + '.png';
// A 1x1 png
const png = () => new Blob([Uint8Array.from(atob('iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=='), c => c.charCodeAt(0))], { type: 'image/png' });
const urlOf = v => !v ? null : (v.indexOf('http') === 0 ? new URL(v).pathname : (v.charAt(0) === '/' ? v : '/' + v));
const thumbOf = p => p.replace(/\/([^\/]+)$/, '/thumbs/$1.jpg');
const status = async url => (await fetch(url, { headers: H, cache: 'no-store' })).status;

if (CONFIG.part === 'setup') {
	const s = await ensureSurvey(T.survey);
	if (s) {
		result.state = { s };
		const r = await fetch('/surveyKPI/rtbf?identifier=' + encodeURIComponent('nobody-' + CONFIG.run), { headers: H, cache: 'no-store' });
		check('user can search as a data protection officer', r.ok, r.status === 403 ? 'needs the data protection officer security group' : String(r.status));
	}
}

if (CONFIG.part === 'submit') {
	const id = inst('a');
	const key = (await getJson('/surveyKPI/login/key?form=user')).key;
	const xml = `<?xml version="1.0" encoding="UTF-8"?><main id="${S.s.ident}"><meta><instanceID>${id}</instanceID></meta>`
		+ `<rt_name>${xmlEsc(name1)}</rt_name><rt_note>${xmlEsc(note)}</rt_note><rt_photo>${photoName}</rt_photo></main>`;
	const fd = new FormData();
	fd.append('xml_submission_file', new Blob([xml], { type: 'text/xml' }), 'submission.xml');
	fd.append(photoName, png(), photoName);
	const r = await fetch('/submission/key/' + encodeURIComponent(key) + '?deviceID=' + T.prefix + '-test', { method: 'POST', body: fd });
	check('submitted with its photo', r.status === 201, String(r.status));
	const rec = r.status === 201 ? await waitFor(() => record(S.s.ident, id), 90000, 3000) : null;
	check('record loaded', rec, '');
	if (rec) {
		const photo = urlOf(pick(rec, 'rt_photo'));
		check('photo stored', photo && photo.indexOf('/attachments/') >= 0 && await status(photo) === 200, photo || 'no value');
		const thread = pick(rec, '_thread') || id;
		const u = await consoleUpdate(S.s.id, S.s.group, id, [{ name: 'rt_name', value: name2 }]);
		check('name changed in the console', u.ok, u.status + ' ' + u.text);
		const changed = await waitFor(async () => (await events(S.s.id, u.instanceid || id, 'changes')).length > 0, 30000, 2000);
		check('history has the change', changed, '');
		result.state = { instanceid: id, thread, photo, latest: u.instanceid };
	}
}

if (CONFIG.part === 'redact') {
	const found = await getJson('/surveyKPI/rtbf?identifier=' + encodeURIComponent(name1) + '&partial=true');
	const mine = (found || []).filter(m => m.survey === T.survey.name);
	check('search finds both versions', mine.length === 2, mine.length + ' found');
	if (mine.length > 0) {
		const q = mine.map(m => 'target=' + encodeURIComponent(m.target)).join('&');
		const r = await fetch('/surveyKPI/rtbf?' + q, { method: 'POST', headers: H });
		const text = await r.text();
		check('redacted', r.ok, r.status === 403 ? 'redactions must be enabled for the organisation: ' + text.slice(0, 120) : r.status + ' ' + text.slice(0, 120));
		let affected = 0; try { affected = JSON.parse(text).affected; } catch (e) { affected = 0; }
		check('both versions counted', affected === 2, String(affected));
	}
}

if (CONFIG.part === 'check') {
	// Both versions: the one submitted, which the console change replaced, and the console's
	const replaced = rowsOf(await getJson('/surveyKPI/api/data/' + S.s.ident + '?meta=yes&bad=yes&instanceid=' + encodeURIComponent(S.instanceid)));
	const current = S.latest ? await record(S.s.ident, S.latest) : null;
	const all = [...replaced, ...(current ? [current] : [])];
	check('versions read', all.length >= 2, all.length + ' versions');
	check('name redacted in every version', all.length > 0 && all.every(r => pick(r, 'rt_name') === REDACTED), all.map(r => pick(r, 'rt_name')).join(' | '));
	check('photo redacted in every version', all.length > 0 && all.every(r => pick(r, 'rt_photo') === REDACTED), all.map(r => pick(r, 'rt_photo')).join(' | '));
	check('note kept', all.length > 0 && all.every(r => pick(r, 'rt_note') === note), all.map(r => pick(r, 'rt_note')).join(' | '));
	if (S.photo) {
		check('photo file removed', await status(S.photo) !== 200, String(await status(S.photo)));
		check('thumbnail removed', await status(thumbOf(S.photo)) !== 200, String(await status(thumbOf(S.photo))));
	}
	const h = await history(S.s.id, S.latest || S.instanceid);
	const text = JSON.stringify(h);
	check('history kept', h.length >= 2, h.length + ' events');
	check('every event marked redacted', h.length > 0 && h.every(e => e.redacted || e.event === 'case_closed' || e.event === 'case_reopened'),
		h.filter(e => !e.redacted).map(e => e.event).join(','));
	check('no name in the history', text.indexOf(name1) < 0 && text.indexOf(photoName) < 0, '');
	const ch = h.find(e => e.event === 'changes');
	const items = ch && ch.changes ? ch.changes : [];
	check('change still says which question changed', items.some(c => c.col === 'rt_name' || c.displayName === 'rt_name'), JSON.stringify(items).slice(0, 160));
	check('change has no values', items.every(c => c.newVal === undefined && c.oldVal === undefined), '');
}

if (CONFIG.part === 'restore') {
	// The job drops the survey's tables and marks its uploads to be applied again, then the subscriber applies them
	const reportName = 'restore_' + T.prefix + '-' + CONFIG.run;
	if (!S.restoreStarted) {
		const report = { report_name: reportName, report_type: 'restore', pId: CONFIG.project, params: { sId: S.s.id } };
		const r = await post('/surveyKPI/background_report?tz=UTC', { report: JSON.stringify(report) });
		const text = await r.text();
		// Only one restore of a survey can wait at a time, one already waiting restores this run's data too
		let name = r.ok ? reportName : null;
		if (!r.ok && text.indexOf('already in the queue') >= 0) {
			const waiting = (await getJson('/surveyKPI/background_report/' + CONFIG.project + '?tz=UTC'))
				.find(b => b.report_type === 'restore' && (b.status === 'new' || b.status === 'pending'));
			name = waiting ? waiting.report_name : null;
		}
		check('restore started', name, r.status + ' ' + text.slice(0, 120));
		result.state = { restoreStarted: Date.now(), restoreName: name };
		result.pending = !!name;
	} else {
		const job = (await getJson('/surveyKPI/background_report/' + CONFIG.project + '?tz=UTC')).find(b => b.report_name === S.restoreName);
		const done = job && (job.status === 'complete' || job.status === 'error');
		const rec = done ? await record(S.s.ident, S.instanceid).catch(() => null) : null;
		if (!done || !rec) {
			result.pending = true;
		} else {
			check('restore job completed', job.status === 'complete', job.status + ' ' + (job.status_msg || ''));
			check('restored record has the name redacted', pick(rec, 'rt_name') === REDACTED, pick(rec, 'rt_name'));
			check('restored record has the photo redacted', pick(rec, 'rt_photo') === REDACTED, pick(rec, 'rt_photo'));
			check('restored record has the note', pick(rec, 'rt_note') === note, pick(rec, 'rt_note'));
		}
	}
}
return finish();
