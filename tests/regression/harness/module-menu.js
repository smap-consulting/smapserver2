// Hidden modules and the start module for the logged in user.  Parts:
//   setup    the user's settings kept, then the test's modules hidden and its start module set
//   menu     on a console page the hidden modules are not in the Modules menu, the others are
//   home     on the home page the hidden modules are not in the menu bar
//   landed   opened through /app/start.html, as the home page's Login button does: the start module's page
//   default  with no start module, Admin for a user who has it; a hidden module's page and services still work
//   restore  the user's own settings put back
const pages = {
	edit: '/edit.html', admin: '/app/fieldManager/surveyManagement.html', webforms: '/app/myWork/index.html',
	console: '/app/tasks/managed_forms.html', analysis: '/app/fieldAnalysis/index.html', workflow: '/app/tasks/workflow.html',
	mailouts: '/app/tasks/campaign.html', reports: '/app/reports.html', locations: '/app/userTrail.html'
};
const me = async () => getJson('/surveyKPI/user');
const shown = el => el && el.offsetParent !== null && !el.classList.contains('d-none');
const menuItem = (scope, page) => [...document.querySelectorAll(scope + ' a[href]')].find(a => a.getAttribute('href').split('?')[0] === page);
if (CONFIG.part === 'setup') {
	const u = await findUser(CONFIG.user);
	check('logged in user found', u, CONFIG.user);
	if (u) {
		// Kept so that restore puts back exactly what was there
		result.state = { original: asSaved(u), groups: sorted((u.groups || []).map(g => g.id)), projects: sorted((u.projects || []).map(p => p.id)) };
		const r = await saveUser(asSaved(u, { hidden_modules: T.hide.join(','), start_module: T.start }));
		check('modules hidden and start module set', r.ok, r.status + ' ' + r.text);
		const m = await me();
		check('the user details name the start page', m.landing_module === T.start && m.landing_page === pages[T.start], m.landing_module + ' ' + m.landing_page);
	}
} else if (CONFIG.part === 'menu') {
	await waitFor(() => document.querySelector('.module_hidden'), 15000, 500);
	document.querySelector('#m_modules').click();		// Open the menu, so what it shows can be seen
	await sleep(500);
	for (const m of T.hide) {
		const a = menuItem('[aria-labelledby="m_modules"]', pages[m]);
		check(m + ' not in the Modules menu', a && !shown(a), a ? a.className : 'not on this page');
	}
	for (const m of ['analysis', 'admin', 'console', 'workflow']) {
		const a = menuItem('[aria-labelledby="m_modules"]', pages[m]);
		check(m + ' still in the Modules menu', shown(a), a ? a.className : 'not on this page');
	}
	document.querySelector('#m_modules').click();
} else if (CONFIG.part === 'home') {
	await waitFor(() => document.querySelector('.module_hidden'), 15000, 500);
	const wf = menuItem('.navbar-nav', pages.webforms), an = menuItem('.navbar-nav', pages.analysis);
	check('Web Forms not in the home page menu bar', wf && !shown(wf.closest('li') || wf), wf ? (wf.closest('li') || wf).className : 'not on the page');
	check('Analysis still in it', an && shown(an.closest('li') || an), an ? (an.closest('li') || an).className : 'not on the page');
} else if (CONFIG.part === 'landed') {
	const at = await waitFor(() => location.pathname !== '/app/start.html' ? location.pathname : null, 15000, 250);
	check('Login opens the start module', at === pages[T.start], at || location.pathname);
} else if (CONFIG.part === 'default') {
	const u = await findUser(CONFIG.user);
	const r = await saveUser(asSaved(u, { start_module: '' }));
	const m = await me();
	check('with no start module an administrator starts in Admin', r.ok && m.landing_module === 'admin' && m.landing_page === pages.admin, m.landing_module + ' ' + m.landing_page);
	const page = await fetch(pages.reports, { cache: 'no-store' });
	check('a hidden module\'s page still opens', page.ok, page.status);
	const svc = await fetch('/surveyKPI/userList', { headers: H, cache: 'no-store' });
	check('and services still answer', svc.ok, svc.status);
} else if (CONFIG.part === 'restore') {
	const r = S.original ? await saveUser(S.original) : { ok: false, status: 'nothing kept' };
	const u = await findUser(CONFIG.user);
	check('own hidden and start modules put back', r.ok && (u.hidden_modules || '') === (S.original.hidden_modules || '') && (u.start_module || '') === (S.original.start_module || ''),
		r.status + ' ' + (u.hidden_modules || '') + ' | ' + (u.start_module || ''));
	check('groups and projects unchanged', sorted((u.groups || []).map(g => g.id)) === S.groups && sorted((u.projects || []).map(p => p.id)) === S.projects);
}
return finish();
