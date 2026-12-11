// People index.  Parts:
//   setup    the survey, refused roles, the roles
//   submit   five cases; waits until the index has them
//   match    exact joins by id, suggestions by name, search, issues
//   decide   reject one suggestion, confirm the other, separate it again; an update drops a suspect
//   rebuild  the roles saved again index the records again, keeping each person
// Names are letters made from the run, so people of other runs are not similar
const L = (() => { let n = CONFIG.run, s = ''; const a = 'bcdfghjklmnpqrstvwxz'; while (n > 0) { s += a[n % 20]; n = Math.floor(n / 20); } return s; })();
const R = String(CONFIG.run).slice(-7);
const P = {
	marta: 'Marta ' + L, martha: 'Martha ' + L, bruno: 'Bruno ' + L,
	phone: '04' + R.padStart(8, '3'), idA: 'PA' + R, idB: 'SB' + R
};
const forCase = (sId, id) => getJson('/surveyKPI/persons/case/' + sId + '?instanceid=' + encodeURIComponent(id) + '&tz=UTC');
const person = id => fetch('/surveyKPI/persons/' + id + '?tz=UTC', { headers: H, cache: 'no-store' }).then(async r => r.ok ? r.json() : { status: r.status });
const search = q => getJson('/surveyKPI/persons?q=' + encodeURIComponent(q) + '&tz=UTC');
const cms = async sId => getJson('/surveyKPI/cases/settings/' + sId);
const saveRoles = async (sId, roles) => {
	const c = await cms(sId);
	const r = await post('/surveyKPI/cases/settings/' + encodeURIComponent(c.group_survey_ident), { settings: { ...(c.settings || {}), personRoles: roles } });
	return { ok: r.ok, status: r.status, text: await r.text() };
};
const role = (list, r) => (list || []).find(m => m.role === r);
const caseCount = p => new Set((p.mentions || []).map(m => m.instanceid)).size;

if (CONFIG.part === 'setup') {
	const s = await ensureSurvey(T.survey);
	for (const x of T.refused) {
		const r = await saveRoles(s.id, [x.role]);
		check('refused ' + x.name, !r.ok && r.text.includes(x.expect), r.status + ' ' + r.text.slice(0, 120));
	}
	const r = await saveRoles(s.id, T.roles);
	check('roles saved', r.ok, r.status + ' ' + r.text.slice(0, 120));
	const kept = (await cms(s.id)).settings.personRoles || [];
	check('roles kept', kept.length === 2 && kept[1].form === 'px_suspects', JSON.stringify(kept).slice(0, 160));
	const q = await getJson('/surveyKPI/persons/questions/' + s.id);
	const rep = q.find(f => f.form === 'px_suspects');
	check('questions list the repeat', rep && rep.questions.some(x => x.column === 'px_s_name' && x.pii), JSON.stringify(q).slice(0, 160));
	result.state = { s };
}

if (CONFIG.part === 'submit') {
	const s = S.s;
	const ids = S.ids || { a1: inst('a1'), a2: inst('a2'), a3: inst('a3'), a4: inst('a4'), a5: inst('a5') };
	if (!S.ids) {
		check('a1', await submit(s.ident, ids.a1, { px_name: P.marta, px_phone: P.phone, px_idn: P.idA, px_dob: '1980-01-02', px_suspects: [{ px_s_name: P.bruno, px_s_idn: P.idB }] }), '');
		check('a2', await submit(s.ident, ids.a2, { px_name: 'M. ' + L, px_idn: P.idA.toLowerCase().replace('pa', 'pa-'), px_suspects: [{ px_s_name: 'B ' + L, px_s_idn: P.idB }] }), '');
		check('a3', await submit(s.ident, ids.a3, { px_name: P.martha, px_dob: '1980-01-02' }), '');
		check('a4', await submit(s.ident, ids.a4, { px_name: P.marta, px_dob: '1975-05-05' }), '');
		check('a5', await submit(s.ident, ids.a5, { px_name: P.marta }), '');
		result.state = { ids };
	}
	// Indexed after the submission events are applied
	const all = await Promise.all(Object.values(ids).map(id => forCase(s.id, id)));
	const done = all.every(l => l.length > 0) && all[0].length === 2 && all[1].length === 2;
	if (!done) {
		result.pending = true;
		check('indexed', false, all.map(l => l.length).join(','));
	} else {
		check('indexed', true, all.map(l => l.length).join(','));
	}
}

if (CONFIG.part === 'match') {
	const s = S.s, ids = S.ids;
	const c1 = await forCase(s.id, ids.a1), c2 = await forCase(s.id, ids.a2);
	const comp = role(c1, 'Complainant'), susp = role(c1, 'Suspect');
	check('a1 complainant', comp && comp.name === P.marta && comp.idNumber === P.idA && comp.dob === '1980-01-02', JSON.stringify(comp).slice(0, 200));
	check('a1 suspect from repeat', susp && susp.name === P.bruno && susp.otherCases === 1, JSON.stringify(susp).slice(0, 200));
	check('same id joins complainants', role(c2, 'Complainant') && role(c2, 'Complainant').personId === comp.personId, JSON.stringify(c2).slice(0, 200));
	check('same id joins suspects', role(c2, 'Suspect') && role(c2, 'Suspect').personId === susp.personId, '');
	const p = await person(comp.personId);
	check('person in two cases', caseCount(p) === 2, String(caseCount(p)));
	const c3 = (await forCase(s.id, ids.a3))[0], c4 = (await forCase(s.id, ids.a4))[0], c5 = (await forCase(s.id, ids.a5))[0];
	const sugg = (p.suggestions || []).map(x => x.personB);
	check('similar name same dob suggested', sugg.includes(c3.personId), JSON.stringify(p.suggestions).slice(0, 200));
	check('same name no dob suggested', sugg.includes(c5.personId), '');
	check('different dob not suggested', !sugg.includes(c4.personId) && c4.personId !== comp.personId, '');
	const byPhone = await search(P.phone.replace(/^0/, '+61 ').replace(/(\d{3})(?=\d)/g, '$1 '));
	check('search by phone', byPhone.some(x => x.id === comp.personId), JSON.stringify(byPhone).slice(0, 160));
	const byId = await search(P.idA.slice(0, 2).toLowerCase() + ' ' + P.idA.slice(2));
	check('search by id', byId.length >= 1 && byId[0].id === comp.personId, JSON.stringify(byId).slice(0, 160));
	const sql = await search("' or 1=1 --");
	check('search text matched literally', sql.length === 0, String(sql.length));
	const iss = await getJson('/surveyKPI/issues?tz=UTC');
	check('issues list a suggestion', iss.some(i => i.type === 'person_suggestion' && i.fixUrl.indexOf('/app/tasks/people.html?person=') === 0
		&& i.item.indexOf(L) >= 0), '');
	// One issue for the group of people who may be the same, not one for each pair of them
	const groupIssues = iss.filter(i => i.type === 'person_suggestion' && i.item.indexOf(L) >= 0);
	check('one suggestion issue per group', groupIssues.length === 1, groupIssues.length + ' issues');
	result.state = { pA: comp.personId, p3: c3.personId, p5: c5.personId, m5: c5.id };
}

if (CONFIG.part === 'decide') {
	const s = S.s, ids = S.ids;
	if (!S.decided) {
		const p = await person(S.pA);
		const m3 = p.suggestions.find(x => x.personB === S.p3), m5 = p.suggestions.find(x => x.personB === S.p5);
		let r = await post('/surveyKPI/persons/match/' + m3.id, { same: 'false' });
		check('rejected', r.ok, r.status);
		r = await post('/surveyKPI/persons/match/' + m5.id, { same: 'true' });
		check('confirmed', r.ok, r.status);
		r = await post('/surveyKPI/persons/match/' + m5.id, { same: 'true' });
		check('deciding again refused', r.status === 400, r.status);
		const joined = Math.min(S.pA, S.p5);
		const pj = await person(joined);
		check('confirmed case joined', caseCount(pj) === 3 && (pj.suggestions || []).length === 0, caseCount(pj) + ' ' + JSON.stringify(pj.suggestions));
		const p3 = await person(S.p3);
		check('rejected stays apart', caseCount(p3) === 1 && !(p3.suggestions || []).some(x => x.personB === joined), '');
		r = await post('/surveyKPI/persons/mention/' + S.m5 + '/separate', {});
		const sep = r.ok ? await r.json() : {};
		check('separated', r.ok && sep.person > 0, r.status);
		const after = await person(joined);
		check('back to two cases', caseCount(after) === 2 && (after.suggestions || []).length === 0, String(caseCount(after)));
		// a2 updated without its suspect
		const a2v2 = inst('a2v2');
		check('a2 updated', await submit(s.ident, a2v2, { px_name: 'M. ' + L, px_idn: P.idA }, { opened: ids.a2 }), '');
		result.state = { decided: true, a2v2, joined };
	}
	const c2 = await forCase(s.id, S.a2v2 || result.state.a2v2);
	if (c2.length !== 1) {
		result.pending = true;
		check('suspect gone from updated case', false, String(c2.length));
	} else {
		check('suspect gone from updated case', role(c2, 'Complainant') && !role(c2, 'Suspect'), JSON.stringify(c2).slice(0, 160));
		const susp = role(await forCase(s.id, ids.a1), 'Suspect');
		check('suspect now in one case', susp && susp.otherCases === 0, JSON.stringify(susp).slice(0, 120));
		check('person kept after update', role(c2, 'Complainant').personId === (S.joined || result.state.joined), '');
	}
}

if (CONFIG.part === 'rebuild') {
	const s = S.s;
	if (!S.rebuilt) {
		const roles = T.roles.slice().reverse();
		const r = await saveRoles(s.id, roles);
		check('roles saved again', r.ok, r.status);
		result.state = { rebuilt: true };
	}
	const st = await getJson('/surveyKPI/persons/status/' + s.id);
	if (!st.finished) {
		result.pending = true;
		check('index rebuilt', false, (st.done || 0) + ' of ' + (st.total || 0));
	} else {
		check('index rebuilt', st.done >= st.total && st.mentions > 0, st.done + ' of ' + st.total);
		const comp = role(await forCase(s.id, S.ids.a1), 'Complainant');
		check('person kept', comp && comp.personId === S.joined, JSON.stringify(comp).slice(0, 120));
	}
}
return finish();
