// Hidden and start modules saved on a user.  Parts:
//   setup    the test user, an enumerator, made the first time; settings cleared
//   save     hidden modules kept in menu order, start module kept
//   refused  an unknown module, a start module the groups do not allow or that is hidden; nothing saved
//   groups   Admin cannot be hidden from an administrator; an analyst can start in Analysis
//   cleanup  back to an enumerator with no hidden or start module
const ENUM = 3, ADMIN = 1, ANALYST = 2;
const state = u => (u.hidden_modules || '') + ' | ' + (u.start_module || '');
async function testUser() { return findUser(T.testUser); }
async function saveWith(changes) {
	const u = await testUser();
	return saveUser(asSaved(u, changes));
}
async function refused(label, changes, expect) {
	const before = state(await testUser());
	const r = await saveWith(changes);
	const after = state(await testUser());
	check(label + ': refused', !r.ok && r.text.indexOf(expect) >= 0, r.status + ' ' + r.text.slice(0, 140));
	check(label + ': nothing saved', after === before, after);
}
if (CONFIG.part === 'setup') {
	let u = await testUser();
	if (!u) {
		const projects = await getJson('/surveyKPI/myProjectList');
		const p = projects.find(x => x.name === T.project);
		const r = await saveUser({ id: -1, ident: T.testUser, name: 'Modules test', email: '', password: throwawayPassword(),
			groups: [{ id: ENUM }], projects: p ? [{ id: p.id }] : [], roles: [], orgs: [] });
		check('test user made', r.ok, r.status + ' ' + r.text);
		u = await testUser();
	}
	check('test user', u, T.testUser);
	if (u) {
		const r = await saveUser(asSaved(u, { groups: [{ id: ENUM }], hidden_modules: '', start_module: '' }));
		check('test user is an enumerator with no hidden or start module', r.ok && state(await testUser()) === ' | ', r.status + ' ' + state(await testUser()));
	}
} else if (CONFIG.part === 'save') {
	const r = await saveWith({ hidden_modules: 'reports, Analysis;edit', start_module: 'webforms' });
	const u = await testUser();
	check('saved', r.ok, r.status + ' ' + r.text);
	check('hidden modules kept in menu order, names tidied', u.hidden_modules === 'edit,analysis,reports', u.hidden_modules);
	check('start module kept', u.start_module === 'webforms', u.start_module);
} else if (CONFIG.part === 'refused') {
	await refused('a name that is not a module', { hidden_modules: 'reports,dashboards' }, 'dashboards is not a module');
	await refused('an enumerator starting in Analysis', { start_module: 'analysis' }, 'do not give access to analysis');
	await refused('a start module that is hidden', { hidden_modules: 'webforms', start_module: 'webforms' }, 'webforms is hidden');
} else if (CONFIG.part === 'groups') {
	await refused('hiding Admin from an administrator', { groups: [{ id: ENUM }, { id: ADMIN }], hidden_modules: 'admin' }, 'cannot be hidden');
	let r = await saveWith({ groups: [{ id: ENUM }, { id: ADMIN }], hidden_modules: 'operations', start_module: 'operations' });
	check('an administrator cannot start in a hidden module either', !r.ok, r.status + ' ' + r.text.slice(0, 100));
	r = await saveWith({ groups: [{ id: ENUM }, { id: ANALYST }], hidden_modules: '', start_module: 'analysis' });
	const u = await testUser();
	check('an analyst can start in Analysis', r.ok && u.start_module === 'analysis', r.status + ' ' + state(u));
	r = await saveWith({ groups: [{ id: ENUM }, { id: ANALYST }], hidden_modules: '', start_module: '' });
	check('emptied start module cleared', r.ok && !(await testUser()).start_module, state(await testUser()));
} else if (CONFIG.part === 'cleanup') {
	const r = await saveWith({ groups: [{ id: ENUM }], hidden_modules: '', start_module: '' });
	check('test user back to an enumerator with no hidden or start module', r.ok && state(await testUser()) === ' | ', r.status + ' ' + state(await testUser()));
}
return finish();
