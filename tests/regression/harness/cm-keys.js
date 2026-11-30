// Survey keys and key policies.  Parts:
//   setup      the keys survey and a fuller survey in its bundle; the seq, serial and _hrk surveys with their key
//              and policy in the xlsx settings sheet
//   none       a second record with the same key is added
//   merge      a record from the survey without k_sex keeps k_sex, takes the new answers and applies the emptied one
//   discard    the second record is dropped, and a direct update is still applied
//   replace    the second record takes the first one's place
//   generated  static text with seq(), serial(), and a key given in _hrk
// The policy of the keys bundle is set at the start of each policy part.
const keyOf = rec => pick(rec, '_hrk') || pick(rec, 'Key') || '';
const withKey = async (ident, key) => (await records(ident)).filter(x => keyOf(x) === key);
// Each run's own key values, so records kept from earlier runs do not count
const k = label => label + '-' + CONFIG.run;
async function policy(p) {
	const r = await post('/surveyKPI/cases/keys/' + encodeURIComponent(S.a.group), { keys: { key: T.key, key_policy: p } });
	const got = await getJson('/surveyKPI/cases/keys/' + S.a.id);
	check('key policy ' + p, r.ok && got.key === T.key && got.key_policy === p, r.status + ' ' + JSON.stringify(got));
}
const answersOf = (rec, names) => Object.fromEntries(names.map(n => [n, String(pick(rec, n) == null ? '' : pick(rec, n))]));
if (CONFIG.part === 'setup') {
	const a = await ensureSurvey(T.survey);
	const b = a ? await ensureSurvey(T.full, a.id) : null;
	const q = await ensureSurvey(T.seqSurvey), s = await ensureSurvey(T.serialSurvey), h = await ensureSurvey(T.hrkSurvey);
	if (a && b && q && s && h) {
		result.state = { a, b, q, s, h };
		for (const [x, def] of [[q, T.seqSurvey], [s, T.serialSurvey], [h, T.hrkSurvey]]) {
			const got = await getJson('/surveyKPI/cases/keys/' + x.id);
			check(def.name + ': key and policy from the settings sheet', got.key === def.settings.key && got.key_policy === def.settings.key_policy, JSON.stringify(got));
		}
	}
} else if (CONFIG.part === 'none') {
	await policy('none');
	const { a } = S, key = k('none');
	check('first record', await submit(a.ident, inst('n1'), { k_id: key, k_name: 'Tom', k_age: 20, k_addr: '5 Smith St' }));
	check('second record with the same key', await submit(a.ident, inst('n2'), { k_id: key, k_name: 'Tom', k_age: 21, k_addr: '6 Smith St' }));
	const recs = await withKey(a.ident, key);
	check('both kept', recs.length === 2, recs.length + ' records with the key');
} else if (CONFIG.part === 'merge') {
	await policy('merge');
	const { a, b } = S, key = k('merge');
	check('record from the fuller survey', await submit(b.ident, inst('m1'), { k_id: key, k_name: 'Tom', k_sex: 'male', k_age: 20, k_addr: '5 Smith St' }, { readIdent: a.ident }));
	check('submission with the same key', await submit(a.ident, inst('m2'), { k_id: key, k_name: 'Tom', k_age: 21, k_addr: '' }, { noWait: true }));
	const recs = await waitFor(async () => { const x = await withKey(b.ident, key); return x.length === 1 && String(pick(x[0], 'k_age')) === '21' ? x : null; }, 20000, 2000)
		|| await withKey(b.ident, key);
	check('one record with the key', recs.length === 1, recs.length + ' records');
	if (recs.length) {
		const got = answersOf(recs[0], ['k_name', 'k_sex', 'k_age', 'k_addr']);
		check('merged as the docs example', JSON.stringify(got) === JSON.stringify({ k_name: 'Tom', k_sex: 'male', k_age: '21', k_addr: '' }), JSON.stringify(got));
	}
} else if (CONFIG.part === 'discard') {
	await policy('discard');
	const { a } = S, key = k('discard');
	check('first record', await submit(a.ident, inst('d1'), { k_id: key, k_name: 'First', k_age: 30, k_addr: 'a' }));
	await submit(a.ident, inst('d2'), { k_id: key, k_name: 'Second', k_age: 31, k_addr: 'b' }, { noWait: true });
	await sleep(8000);
	let recs = await withKey(a.ident, key);
	check('second record discarded', recs.length === 1 && pick(recs[0], 'k_name') === 'First', recs.map(x => pick(x, 'k_name')).join(','));
	// A direct update, from the record itself, is applied whatever the policy
	check('direct update sent', await submit(a.ident, inst('d3'), { k_id: key, k_name: 'Updated', k_age: 32, k_addr: 'c' }, { opened: inst('d1') }));
	recs = await withKey(a.ident, key);
	check('direct update applied', recs.length === 1 && pick(recs[0], 'k_name') === 'Updated', recs.map(x => pick(x, 'k_name')).join(','));
} else if (CONFIG.part === 'replace') {
	await policy('replace');
	const { a } = S, key = k('replace');
	check('first record', await submit(a.ident, inst('r1'), { k_id: key, k_name: 'First', k_age: 40, k_addr: 'old' }));
	check('second record with the same key', await submit(a.ident, inst('r2'), { k_id: key, k_name: 'Second', k_age: 41, k_addr: '' }, { noWait: true }));
	const recs = await waitFor(async () => { const x = await withKey(a.ident, key); return x.length === 1 && pick(x[0], 'k_name') === 'Second' ? x : null; }, 20000, 2000)
		|| await withKey(a.ident, key);
	check('one record, the second', recs.length === 1 && pick(recs[0], 'k_name') === 'Second' && !pick(recs[0], 'k_addr'),
		recs.map(x => JSON.stringify(answersOf(x, ['k_name', 'k_addr']))).join(','));
	await policy('merge');	// Left as merge, the policy the console's oversight edits use
} else if (CONFIG.part === 'generated') {
	const { q, s, h } = S;
	// seq() counts records per answer of its question
	const pa = k('a'), pb = k('b');
	const seqKeys = [];
	for (const [i, p] of [pa, pa, pb].entries()) {
		const id = inst('q' + i);
		await submit(q.ident, id, { g_product: p });
		const rec = await record(q.ident, id);
		seqKeys.push(rec ? keyOf(rec) : '');
	}
	check('static text and seq(): ' + seqKeys.join(', '), JSON.stringify(seqKeys) === JSON.stringify(['P-' + pa + '-1', 'P-' + pa + '-2', 'P-' + pb + '-1']), seqKeys.join(', '));
	// serial() numbers every record, from 50
	const serials = [];
	for (const i of [1, 2]) {
		const id = inst('s' + i);
		await submit(s.ident, id, { g_name: 'Tom' });
		const rec = await record(s.ident, id);
		const m = rec ? keyOf(rec).match(/^Tom ?(\d+)$/) : null;
		serials.push(m ? Number(m[1]) : null);
	}
	check('serial() from 50, one more each record', serials[0] >= 50 && serials[1] === serials[0] + 1, serials.join(', '));
	// A key in _hrk is used as given, and the policy still applies to it
	const hid = k('h');
	await submit(h.ident, inst('h1'), { h_id: hid, h_note: 'first', _hrk: 'H-' + hid });
	await submit(h.ident, inst('h2'), { h_id: hid, h_note: 'second', _hrk: 'H-' + hid });
	await sleep(3000);
	const recs = await withKey(h.ident, 'H-' + hid);
	check('_hrk kept as given, not generated from the key', recs.length >= 1, recs.length + ' records with H-' + hid);
	check('merge applied to it', recs.length === 1 && pick(recs[0], 'h_note') === 'second', recs.map(x => pick(x, 'h_note')).join(','));
}
return finish();
