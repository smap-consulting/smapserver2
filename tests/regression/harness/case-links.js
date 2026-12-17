// Links between cases.  Parts:
//   setup   two surveys, a and b
//   submit  two cases in a and one in b
//   link    a1 related to b1 (across surveys), a2 a duplicate of a1; self, repeated and unknown type refused; each side
//           shows its own relation; search finds b1; the link follows b1 when it is updated; both timelines have it
//   remove  the related link removed from both sides and in both timelines; removing it again refused
const name = k => 'Link ' + k + ' ' + T.prefix + '-' + CONFIG.run;
const links = async (sId, id) => getJson('/surveyKPI/caselinks/' + sId + '?instanceid=' + encodeURIComponent(id) + '&tz=UTC');
const add = async (sId, id, toSId, toId, type, note) => {
	const r = await post('/surveyKPI/caselinks', { sId: String(sId), instanceid: id, toSId: String(toSId), toInstanceid: toId, type, note: note || '' });
	return { ok: r.ok, status: r.status, text: await r.text() };
};

if (CONFIG.part === 'setup') {
	const a = await ensureSurvey(T.survey);
	const b = await ensureSurvey(T.surveyB);
	result.state = { a, b };
}

if (CONFIG.part === 'submit') {
	const ids = { a1: inst('a1'), a2: inst('a2'), b1: inst('b1') };
	check('submitted a1', await submit(S.a.ident, ids.a1, { cl_name: name('a1') }), '');
	check('submitted a2', await submit(S.a.ident, ids.a2, { cl_name: name('a2') }), '');
	check('submitted b1', await submit(S.b.ident, ids.b1, { clb_name: name('b1') }), '');
	result.state = { ids };
}

if (CONFIG.part === 'link') {
	const ids = S.ids;
	let r = await add(S.a.id, ids.a1, S.b.id, ids.b1, 'related', 'regression ' + CONFIG.run);
	check('related link added across surveys', r.ok && parseInt(r.text, 10) > 0, r.status + ' ' + r.text.slice(0, 120));
	r = await add(S.a.id, ids.a2, S.a.id, ids.a1, 'duplicate');
	check('duplicate link added', r.ok, r.status + ' ' + r.text.slice(0, 120));
	for (const x of T.refused) {
		const from = ids[x.from], to = ids[x.to];
		r = await add(x.from[0] === 'a' ? S.a.id : S.b.id, from, x.to[0] === 'a' ? S.a.id : S.b.id, to, x.type);
		check('refused ' + x.name, r.status === 400 && r.text.includes(x.expect), r.status + ' ' + r.text.slice(0, 120));
	}
	const la1 = await links(S.a.id, ids.a1);
	const rel = la1.links.map(l => l.relation).sort().join(',');
	check('a1 shows related and has duplicate', rel === 'has_duplicate,related', rel);
	const toB = la1.links.find(l => l.relation === 'related');
	check('related link names b1', toB && toB.sId === S.b.id && toB.instanceid === ids.b1 && toB.note === 'regression ' + CONFIG.run,
		JSON.stringify(toB || {}).slice(0, 200));
	const la2 = await links(S.a.id, ids.a2);
	check('a2 shows duplicate of', la2.links.length === 1 && la2.links[0].relation === 'duplicate_of' && la2.links[0].instanceid === ids.a1,
		JSON.stringify(la2).slice(0, 200));
	const found = await getJson('/surveyKPI/caselinks/search/' + S.b.id + '?q=' + encodeURIComponent(name('b1')) + '&tz=UTC');
	check('search finds b1', found.length === 1 && found[0].instanceid === ids.b1, JSON.stringify(found).slice(0, 160));
	const none = await getJson('/surveyKPI/caselinks/search/' + S.b.id + '?q=' + encodeURIComponent("%' or 1=1 --") + '&tz=UTC');
	check('search text matched literally', none.length === 0, String(none.length));

	// The link follows the case when its record is updated
	const b1v2 = inst('b1v2');
	check('b1 updated', await submit(S.b.ident, b1v2, { clb_name: name('b1') + ' v2' }, { opened: ids.b1 }), '');
	const after = (await links(S.a.id, ids.a1)).links.find(l => l.relation === 'related');
	check('link follows the update', after && after.instanceid === b1v2, after ? after.instanceid : 'no link');
	const lb1 = await links(S.b.id, b1v2);
	check('b1 shows related', lb1.links.length === 1 && lb1.links[0].relation === 'related' && lb1.links[0].instanceid === ids.a1,
		JSON.stringify(lb1).slice(0, 200));
	check('a1 timeline has link added', (await events(S.a.id, ids.a1, 'link_added')).length === 2, '');
	check('b1 timeline has link added', (await events(S.b.id, b1v2, 'link_added')).length === 1, '');
	result.state = { linkId: toB ? toB.id : 0, b1v2 };
}

if (CONFIG.part === 'remove') {
	const ids = S.ids;
	let r = await post('/surveyKPI/caselinks/' + S.linkId + '/remove', {});
	check('related link removed', r.ok, r.status + ' ' + (await r.text()).slice(0, 120));
	const la1 = await links(S.a.id, ids.a1);
	check('a1 keeps only the duplicate', la1.links.length === 1 && la1.links[0].relation === 'has_duplicate', JSON.stringify(la1).slice(0, 160));
	const lb1 = await links(S.b.id, S.b1v2);
	check('b1 has no links', lb1.links.length === 0 && lb1.hidden === 0, JSON.stringify(lb1).slice(0, 160));
	check('a1 timeline has link removed', (await events(S.a.id, ids.a1, 'link_removed')).length === 1, '');
	check('b1 timeline has link removed', (await events(S.b.id, S.b1v2, 'link_removed')).length === 1, '');
	r = await post('/surveyKPI/caselinks/' + S.linkId + '/remove', {});
	const text = await r.text();
	check('removing again refused', r.status === 400 && text.includes(T.removedExpect), r.status + ' ' + text.slice(0, 120));
}
return finish();
