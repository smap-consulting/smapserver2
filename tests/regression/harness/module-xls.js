// Hidden and start modules in users.xlsx.  Parts:
//   setup     the test user given hidden modules and a start module
//   download  users.xlsx has the two columns, with the test user's settings
//   upload    a sheet with the columns creates a user with them
//   refused   a row with a start module the groups do not allow, or a name that is no module, is refused; no user made
//   cleanup   the users the upload made deleted, the test user's settings cleared
const ENUM = 3, ANALYST = 2;
const newIdent = label => 'mdxl_' + label + '_' + String(CONFIG.run).slice(-8);
// A users sheet as the users page's upload takes it
function usersSheet(rows) {
	const header = ['ident', 'name', 'email', 'password', 'enum', 'analyst', 'projects', 'roles', 'language', 'hidden_modules', 'start_module'];
	return xlsx({ users: [header, ...rows.map(r => header.map(h => r[h] || ''))] });
}
async function upload(rows) {
	const fd = new FormData();
	fd.append('file', usersSheet(rows), 'users.xlsx');
	const r = await fetch('/surveyKPI/userList/xls?tz=UTC', { method: 'POST', headers: H, body: fd });
	return { ok: r.ok, status: r.status, text: (await r.text()).slice(0, 300) };
}
if (CONFIG.part === 'setup') {
	const u = await findUser(T.testUser);
	check('test user, made by module-save', u, T.testUser);
	if (u) {
		const r = await saveUser(asSaved(u, { groups: [{ id: ENUM }, { id: ANALYST }], hidden_modules: 'reports,locations', start_module: 'analysis' }));
		check('test user given hidden modules and a start module', r.ok, r.status + ' ' + r.text);
	}
} else if (CONFIG.part === 'download') {
	const r = await fetch('/surveyKPI/userList/xls?tz=UTC', { headers: H, cache: 'no-store' });
	check('users.xlsx downloaded', r.ok, r.status);
	if (r.ok) {
		const rows = await readSheet(await r.blob());
		const head = rows[0] || [];
		const hi = head.indexOf('hidden_modules'), si = head.indexOf('start_module'), ii = head.indexOf('ident');
		check('hidden_modules and start_module columns', hi >= 0 && si >= 0, head.join(','));
		const row = rows.find(x => x[ii] === T.testUser);
		check('the test user\'s hidden modules, separated by ;', row && row[hi] === 'reports; locations', row ? row[hi] : 'no row');
		check('the test user\'s start module', row && row[si] === 'analysis', row ? row[si] : '');
	}
} else if (CONFIG.part === 'upload') {
	const ident = newIdent('ok');
	const r = await upload([{ ident, name: 'Modules xls ok', password: throwawayPassword(), enum: 'yes', analyst: 'yes', projects: T.project, language: 'en',
		hidden_modules: 'Reports; api', start_module: 'Analysis' }]);
	check('sheet uploaded', r.ok, r.status + ' ' + r.text.slice(0, 120));
	const u = await findUser(ident);
	check('user made with its hidden modules', u && u.hidden_modules === 'api,reports', u ? u.hidden_modules : 'not made');
	check('and its start module', u && u.start_module === 'analysis', u ? u.start_module : '');
	result.state = { made: u ? [{ id: u.id, ident }] : [] };
} else if (CONFIG.part === 'refused') {
	const made = [...(S.made || [])];
	for (const [label, row, expect] of [
		['an enumerator starting in Analysis', { enum: 'yes', start_module: 'analysis' }, 'do not give access to analysis'],
		['a name that is no module', { enum: 'yes', hidden_modules: 'reports; maps' }, 'maps is not a module']]) {
		const ident = newIdent(label.split(' ')[1]);
		const r = await upload([{ ident, name: 'Modules xls refused', password: throwawayPassword(), projects: T.project, language: 'en', ...row }]);
		check(label + ': refused with the reason', !r.ok && r.text.indexOf(expect) >= 0, r.status + ' ' + r.text.slice(0, 140));
		const u = await findUser(ident);
		check(label + ': no user made', !u);
		if (u) made.push({ id: u.id, ident });
	}
	result.state = { made };
} else if (CONFIG.part === 'cleanup') {
	for (const m of S.made || []) {
		const r = await fetch('/surveyKPI/userList', { method: 'DELETE', headers: { ...H, 'Content-Type': 'application/x-www-form-urlencoded' }, body: JSON.stringify([{ id: m.id, ident: m.ident, all: false }]) });
		check(m.ident + ' deleted', r.ok && !(await findUser(m.ident)), r.status);
	}
	const u = await findUser(T.testUser);
	const r = u ? await saveUser(asSaved(u, { groups: [{ id: ENUM }], hidden_modules: '', start_module: '' })) : { ok: false, status: 'missing' };
	check('test user back to an enumerator with no hidden or start module', r.ok, r.status);
}
return finish();
