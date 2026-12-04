// The Modules section of the users page's user dialog.  Parts:
//   setup    the test user is an enumerator with no hidden or start module
//   dialog   on the users page: the modules all ticked, those listed and the start list follow the groups and the ticks, Admin stays
//            ticked for an administrator; then Reports unticked, Workflow chosen as the start module and saved
//   saved    the server has what the dialog saved
//   cleanup  back to an enumerator with no hidden or start module
const ENUM = 3, ADMIN = 1, ANALYST = 2;
const options = () => [...document.querySelectorAll('#user_start_module option')].map(o => o.value).filter(v => v);
const listed = () => [...document.querySelectorAll('#user_modules .form-check:not(.d-none) input')].map(b => b.value);
const moduleBox = name => document.querySelector('#user_modules input[value="' + name + '"]');
const groupBox = id => document.querySelector('#user_groups input[value="' + id + '"]');
const tick = (box, on) => { if (box && box.checked !== on) box.click(); };
if (CONFIG.part === 'setup') {
	const u = await findUser(T.testUser);
	check('test user, made by module-save', u, T.testUser);
	if (u) {
		const r = await saveUser(asSaved(u, { groups: [{ id: ENUM }], hidden_modules: '', start_module: '' }));
		check('an enumerator with no hidden or start module', r.ok, r.status + ' ' + r.text);
	}
} else if (CONFIG.part === 'dialog') {
	const edit = await waitFor(() => [...document.querySelectorAll('button.user_edit')].find(b => b.textContent.trim() === T.testUser), 20000, 500);
	check('test user on the users page', edit);
	if (edit) {
		edit.click();
		await waitFor(() => document.querySelector('#create_user_popup.show') && moduleBox('admin'), 10000, 250);
		// Bootstrap ignores a request to close a dialog that is still fading in, so a save that came back
		// that quickly left the dialog open; let it finish opening, as a person would
		await sleep(800);
		const boxes = [...document.querySelectorAll('#user_modules input')];
		check('every module ticked', boxes.length === 13 && boxes.every(b => b.checked), boxes.length + ' modules, ' + boxes.filter(b => b.checked).length + ' ticked');
		check('an enumerator is shown Web Forms only', listed().join(',') === 'webforms', listed().join(','));
		check('an enumerator is offered Web Forms only', options().join(',') === 'webforms', options().join(','));
		tick(groupBox(ANALYST), true);
		check('ticking Analyst lists the analyst modules at once', listed().indexOf('analysis') >= 0 && listed().indexOf('edit') >= 0 && listed().indexOf('operations') < 0, listed().join(','));
		check('ticking Analyst offers Analysis and the analyst modules', options().indexOf('analysis') >= 0 && options().indexOf('edit') >= 0 && options().indexOf('operations') < 0, options().join(','));
		tick(moduleBox('analysis'), false);
		check('unticking Analysis takes it off the start list', options().indexOf('analysis') < 0, options().join(','));
		tick(groupBox(ADMIN), true);
		check('with the Admin group, Admin is ticked and cannot be unticked', moduleBox('admin').checked && moduleBox('admin').disabled);
		check('and Operations is listed and can be chosen', listed().indexOf('operations') >= 0 && options().indexOf('operations') >= 0, options().join(','));
		tick(groupBox(ADMIN), false);
		check('without it, Admin can be unticked again', !moduleBox('admin').disabled);
		check('and Operations is no longer listed', listed().indexOf('operations') < 0, listed().join(','));
		tick(moduleBox('analysis'), true);
		tick(moduleBox('reports'), false);
		const start = document.querySelector('#user_start_module');
		start.value = 'workflow';
		start.dispatchEvent(new Event('change', { bubbles: true }));
		tick(groupBox(ADMIN), true);
		tick(groupBox(ADMIN), false);
		check('the chosen start module is kept while the groups change', start.value === 'workflow', start.value);
		document.querySelector('#userDetailsSave').click();
		const closed = await waitFor(() => !document.querySelector('#create_user_popup.show'), 15000, 500);
		check('saved from the dialog', closed, closed ? '' : (document.querySelector('#create_user_popup .alert, .up_alert') || {}).textContent);
	}
} else if (CONFIG.part === 'saved') {
	const u = await findUser(T.testUser);
	check('Reports hidden', u && u.hidden_modules === 'reports', u ? u.hidden_modules : 'missing');
	check('starts in Workflow', u && u.start_module === 'workflow', u ? u.start_module : '');
	check('groups as ticked', u && sorted((u.groups || []).map(g => String(g.id))) === sorted([String(ENUM), String(ANALYST)]), u ? (u.groups || []).map(g => g.id).join(',') : '');
} else if (CONFIG.part === 'cleanup') {
	const u = await findUser(T.testUser);
	const r = u ? await saveUser(asSaved(u, { groups: [{ id: ENUM }], hidden_modules: '', start_module: '' })) : { ok: false, status: 'missing' };
	check('test user back to an enumerator with no hidden or start module', r.ok, r.status);
}
return finish();
