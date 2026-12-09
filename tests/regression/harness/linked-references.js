// References from case links.  Parts:
//   setup   two surveys, a and b, each with Give access to linked cases on
//   submit  a1 and a2 in a, b1 in b; a1 related to b1, a2 a duplicate of a1
//   assign  a1 to user a: a reference to b1 from a link, none to a2.  b1 to user b: a reference to a1.
//           a1 reassigned to user b: user a's reference to b1 goes, user b owns a1 and has no reference to it
//   remove  a1 back to user a; the setting turned off for a takes user a's reference to b1, user b's to a1 stays;
//           removing the link takes the rest; the setting is turned back on for the next run
const U = T.users;
const name = k => 'Linked ' + k + ' ' + T.prefix + '-' + CONFIG.run;
const addLink = async (sId, id, toSId, toId, type) => {
	const r = await post('/surveyKPI/caselinks', { sId: String(sId), instanceid: id, toSId: String(toSId), toInstanceid: toId, type, note: '' });
	return { ok: r.ok, status: r.status, text: await r.text() };
};
const assign = async (sId, id, user) => {
	const r = await post('/surveyKPI/managed/assign/' + sId + '/' + encodeURIComponent(user), { record: id });
	return r.ok ? '' : r.status + ' ' + (await r.text()).slice(0, 120);
};
// Who has a case: [{ident, access, source, viaLink}]
const people = async (group, id) => (await getJson('/surveyKPI/ops/case?survey=' + encodeURIComponent(group)
	+ '&instanceid=' + encodeURIComponent(id))).people || [];
const linkRefs = async (group, id) => (await people(group, id)).filter(p => p.access === 'reference' && p.source === 'link');
const idents = list => sorted(list.map(p => p.ident));

if (CONFIG.part === 'setup') {
	const a = await ensureSurvey(T.survey);
	const b = await ensureSurvey(T.surveyB);
	if (a && b) {
		check('setting on for a', (await setCase(a.id, { linkedReferences: true })) === '', '');
		check('setting on for b', (await setCase(b.id, { linkedReferences: true })) === '', '');
	}
	result.state = { a, b };
}

if (CONFIG.part === 'submit') {
	const ids = { a1: inst('a1'), a2: inst('a2'), b1: inst('b1') };
	check('submitted a1', await submit(S.a.ident, ids.a1, { lr_name: name('a1') }), '');
	check('submitted a2', await submit(S.a.ident, ids.a2, { lr_name: name('a2') }), '');
	check('submitted b1', await submit(S.b.ident, ids.b1, { lrb_name: name('b1') }), '');
	let r = await addLink(S.a.id, ids.a1, S.b.id, ids.b1, 'related');
	check('a1 related to b1', r.ok, r.status + ' ' + r.text.slice(0, 120));
	r = await addLink(S.a.id, ids.a2, S.a.id, ids.a1, 'duplicate');
	check('a2 duplicate of a1', r.ok, r.status + ' ' + r.text.slice(0, 120));
	result.state = { ids };
}

if (CONFIG.part === 'assign') {
	const ids = S.ids;
	check('a1 assigned to user a', (await assign(S.a.id, ids.a1, U.a)) === '', '');
	let refs = await linkRefs(S.b.group, ids.b1);
	check('b1 referenced by user a from a link', idents(refs) === U.a, idents(refs));
	check('reference names the linked survey', refs.length === 1 && refs[0].viaLink === T.survey.name, refs.length ? refs[0].viaLink : '');
	refs = await linkRefs(S.a.group, ids.a2);
	check('no reference from a duplicate link', refs.length === 0, idents(refs));

	check('b1 assigned to user b', (await assign(S.b.id, ids.b1, U.b)) === '', '');
	refs = await linkRefs(S.a.group, ids.a1);
	check('a1 referenced by user b, the other way round', idents(refs) === U.b, idents(refs));

	check('a1 reassigned to user b', (await assign(S.a.id, ids.a1, U.b)) === '', '');
	refs = await linkRefs(S.b.group, ids.b1);
	check('user a reference to b1 taken away', refs.length === 0, idents(refs));
	const a1 = await people(S.a.group, ids.a1);
	check('user b owns a1 with no reference to it', idents(a1) === U.b && a1[0].access === 'owner', JSON.stringify(a1).slice(0, 160));
	const ev = await events(S.b.id, ids.b1);
	check('b1 timeline records the reference given and taken', ev.filter(e => (e.description || '').includes(U.a)).length >= 2,
		String(ev.length));
}

if (CONFIG.part === 'remove') {
	const ids = S.ids;
	check('a1 back to user a', (await assign(S.a.id, ids.a1, U.a)) === '', '');
	check('b1 referenced by user a again', idents(await linkRefs(S.b.group, ids.b1)) === U.a, '');
	check('setting off for a', (await setCase(S.a.id, { linkedReferences: false })) === '', '');
	let refs = await linkRefs(S.b.group, ids.b1);
	check('user a reference to b1 taken away with the setting', refs.length === 0, idents(refs));
	refs = await linkRefs(S.a.group, ids.a1);
	check('user b keeps the reference to a1, b still has it on', idents(refs) === U.b, idents(refs));

	const link = (await getJson('/surveyKPI/caselinks/' + S.a.id + '?instanceid=' + encodeURIComponent(ids.a1) + '&tz=UTC'))
		.links.find(l => l.relation === 'related');
	const r = await post('/surveyKPI/caselinks/' + (link ? link.id : 0) + '/remove', {});
	check('link removed', r.ok, r.status);
	refs = await linkRefs(S.a.group, ids.a1);
	check('user b reference to a1 taken away with the link', refs.length === 0, idents(refs));
	check('setting back on for a', (await setCase(S.a.id, { linkedReferences: true })) === '', '');
}
return finish();
