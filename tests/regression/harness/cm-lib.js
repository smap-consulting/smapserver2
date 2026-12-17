// Shared helpers for the case management (cm-*) and task (task-*) harnesses.  Not run on its own: the runner puts this file in
// front of the test's harness, so the harness body can use everything declared here.  CONFIG is
//   {"part": <one of the test's parts>, "project": <project id>, "run": <time in ms, the same for every part>,
//    "user": <the logged in user>, "test": <the test file>, "state": <the state the earlier parts returned>}
// A part returns {part, lines, pending, state}: lines are "PASS ..." or "FAIL ...", pending asks for the part to be
// run again, and state is merged into the state passed to later parts.
const CONFIG = CFG;
const T = CONFIG.test;
const S = CONFIG.state || {};
const H = { 'X-Requested-With': 'XMLHttpRequest' };
const lines = [];
const result = { part: CONFIG.part, state: {} };
const check = (name, ok, detail) => lines.push((ok ? 'PASS ' : 'FAIL ') + name + (detail === undefined || detail === '' ? '' : ' - ' + detail));
const sleep = ms => new Promise(r => setTimeout(r, ms));
const getJson = url => fetch(url, { headers: H, cache: 'no-store' })
	.then(r => { if (!r.ok) throw new Error(url.split('?')[0] + ' ' + r.status); return r.json(); });
// A form post, each value that is not a string sent as JSON
const post = (url, data) => fetch(url, { method: 'POST', headers: { ...H, 'Content-Type': 'application/x-www-form-urlencoded' },
	body: new URLSearchParams(Object.fromEntries(Object.entries(data).map(([k, v]) => [k, typeof v === 'string' ? v : JSON.stringify(v)]))) });
const xmlEsc = s => String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
const inst = label => 'uuid:' + T.prefix + '-' + CONFIG.run + '-' + label;
const sorted = a => (a || []).slice().sort().join(',');
async function waitFor(fn, ms, every) {
	const until = Date.now() + ms;
	for (;;) {
		let v; try { v = await fn(); } catch (e) { v = null; }
		if (v || Date.now() > until) return v;
		await sleep(every || 3000);
	}
}

// An xlsx of the sheets given as {name: rows}, all an upload needs
function xlsx(sheets) {
	const enc = new TextEncoder(), crcTable = [];
	for (let n = 0; n < 256; n++) { let c = n; for (let k = 0; k < 8; k++) c = c & 1 ? 0xEDB88320 ^ (c >>> 1) : c >>> 1; crcTable[n] = c >>> 0; }
	const crc = d => { let c = 0xFFFFFFFF; for (const b of d) c = crcTable[(c ^ b) & 0xFF] ^ (c >>> 8); return (c ^ 0xFFFFFFFF) >>> 0; };
	const esc = s => String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
	const col = j => String.fromCharCode(65 + j);
	const sheet = rows => '<?xml version="1.0" encoding="UTF-8" standalone="yes"?><worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData>'
		+ rows.map((r, i) => '<row r="' + (i + 1) + '">' + r.map((v, j) => '<c r="' + col(j) + (i + 1) + '" t="inlineStr"><is><t>' + esc(v) + '</t></is></c>').join('') + '</row>').join('')
		+ '</sheetData></worksheet>';
	const names = Object.keys(sheets), ns = 'http://schemas.openxmlformats.org/';
	const files = {
		'[Content_Types].xml': `<?xml version="1.0" encoding="UTF-8" standalone="yes"?><Types xmlns="${ns}package/2006/content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/><Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>`
			+ names.map((n, i) => `<Override PartName="/xl/worksheets/sheet${i + 1}.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>`).join('') + '</Types>',
		'_rels/.rels': `<?xml version="1.0" encoding="UTF-8" standalone="yes"?><Relationships xmlns="${ns}package/2006/relationships"><Relationship Id="rId1" Type="${ns}officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/></Relationships>`,
		'xl/workbook.xml': `<?xml version="1.0" encoding="UTF-8" standalone="yes"?><workbook xmlns="${ns}spreadsheetml/2006/main" xmlns:r="${ns}officeDocument/2006/relationships"><sheets>`
			+ names.map((n, i) => `<sheet name="${n}" sheetId="${i + 1}" r:id="rId${i + 1}"/>`).join('') + '</sheets></workbook>',
		'xl/_rels/workbook.xml.rels': `<?xml version="1.0" encoding="UTF-8" standalone="yes"?><Relationships xmlns="${ns}package/2006/relationships">`
			+ names.map((n, i) => `<Relationship Id="rId${i + 1}" Type="${ns}officeDocument/2006/relationships/worksheet" Target="worksheets/sheet${i + 1}.xml"/>`).join('') + '</Relationships>'
	};
	names.forEach((n, i) => { files['xl/worksheets/sheet' + (i + 1) + '.xml'] = sheet(sheets[n]); });
	const parts = [], central = []; let offset = 0;
	for (const [name, text] of Object.entries(files)) {
		const nm = enc.encode(name), d = enc.encode(text), c = crc(d);
		const h = new DataView(new ArrayBuffer(30));
		h.setUint32(0, 0x04034b50, true); h.setUint16(4, 20, true); h.setUint32(14, c, true);
		h.setUint32(18, d.length, true); h.setUint32(22, d.length, true); h.setUint16(26, nm.length, true);
		parts.push(new Uint8Array(h.buffer), nm, d);
		const e = new DataView(new ArrayBuffer(46));
		e.setUint32(0, 0x02014b50, true); e.setUint16(4, 20, true); e.setUint16(6, 20, true); e.setUint32(16, c, true);
		e.setUint32(20, d.length, true); e.setUint32(24, d.length, true); e.setUint16(28, nm.length, true); e.setUint32(42, offset, true);
		central.push(new Uint8Array(e.buffer), nm);
		offset += 30 + nm.length + d.length;
	}
	const size = central.reduce((a, p) => a + p.length, 0);
	const end = new DataView(new ArrayBuffer(22));
	end.setUint32(0, 0x06054b50, true); end.setUint16(8, Object.keys(files).length, true); end.setUint16(10, Object.keys(files).length, true);
	end.setUint32(12, size, true); end.setUint32(16, offset, true);
	return new Blob([...parts, ...central, new Uint8Array(end.buffer)], { type: 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet' });
}

const surveyList = async () => getJson('/surveyKPI/surveys?projectId=' + CONFIG.project + '&blocked=true');
const findSurvey = async name => (await surveyList()).find(s => s.displayName === name);
// The survey from a definition {name, questions: [{type, name, label, ...}], choices: {list: [values or {value, label}]}, settings: {..}},
// uploaded as an xlsx the first time.  With bundleOf (a survey id) it joins that survey's bundle.  Kept.
async function ensureSurvey(def, bundleOf) {
	let s = await findSurvey(def.name);
	if (!s) {
		const cols = ['type', 'name', 'label', 'hint', 'required', 'relevant', 'constraint', 'calculation', 'appearance', 'parameters', 'pii'];
		const used = cols.filter(c => c === 'type' || c === 'name' || c === 'label' || def.questions.some(q => q[c]));
		const sheets = { survey: [used, ...def.questions.map(q => used.map(c => q[c] || ''))] };
		if (def.choices) {
			sheets.choices = [['list_name', 'name', 'label']];
			for (const [list, values] of Object.entries(def.choices)) values.forEach(v => sheets.choices.push(typeof v === 'object' ? [list, v.value, v.label] : [list, v, v]));
		}
		if (def.settings) sheets.settings = [Object.keys(def.settings), Object.values(def.settings)];
		const fd = new FormData();
		fd.append('templateName', def.name);
		fd.append('projectId', String(CONFIG.project));
		if (bundleOf) { fd.append('surveyId', String(bundleOf)); fd.append('action', 'add'); }
		fd.append('file', xlsx(sheets), 'regression.xlsx');
		const r = await fetch('/surveyKPI/upload/surveytemplate', { method: 'POST', headers: H, body: fd });
		const text = await r.text();
		s = await findSurvey(def.name);
		check('survey ' + def.name + ' created', s, s ? '' : 'upload ' + r.status + ' ' + text.slice(0, 160));
	}
	return s ? { id: s.id, ident: s.ident, name: def.name, group: s.groupSurveyIdent || s.ident } : null;
}

// Submit a record the way a device does, so its instance and device ids can be chosen.  opened is the version a
// device opened to update.  Returns true when it was applied within the wait.
async function submit(ident, instanceID, answers, opts) {
	opts = opts || {};
	const key = (await getJson('/surveyKPI/login/key?form=user')).key;
	const body = Object.entries(answers).map(([q, v]) => Array.isArray(v)
		? v.map(row => `<${q}>` + Object.entries(row).map(([k, x]) => `<${k}>${xmlEsc(x)}</${k}>`).join('') + `</${q}>`).join('')
		: `<${q}>${xmlEsc(v)}</${q}>`).join('');
	const xml = `<?xml version="1.0" encoding="UTF-8"?><main id="${ident}"><meta><instanceID>${xmlEsc(instanceID)}</instanceID></meta>${body}</main>`;
	const fd = new FormData();
	fd.append('xml_submission_file', new Blob([xml], { type: 'text/xml' }), 'submission.xml');
	if (opts.assignmentId) fd.append('assignment_id', String(opts.assignmentId));
	let url = '/submission/key/' + encodeURIComponent(key);
	if (opts.opened) url += '/' + encodeURIComponent(opts.opened);
	const r = await fetch(url + '?deviceID=' + encodeURIComponent(opts.deviceID || T.prefix + '-test'), { method: 'POST', body: fd });
	if (r.status !== 201) return false;
	if (opts.noWait) return true;
	return !!(await waitFor(() => record(opts.readIdent || ident, instanceID), 30000, 2000));
}

const rowsOf = r => Array.isArray(r) ? r : (r && (r.data || r.records)) || [];
const pick = (o, n) => { if (!o) return undefined; const k = Object.keys(o).find(x => x.toLowerCase() === n.toLowerCase()); return k === undefined ? undefined : o[k]; };
// One version of a record, as the console API reads it
async function record(ident, instanceId) {
	return rowsOf(await getJson('/surveyKPI/api/data/' + ident + '?meta=yes&instanceid=' + encodeURIComponent(instanceId)))[0] || null;
}
// Every record, as the console reads them; completed false leaves out closed cases nobody has
async function records(ident, completed) {
	return rowsOf(await getJson('/surveyKPI/api/data/' + ident + '?mgmt=true&meta=yes&completed=' + (completed === false ? 'no' : 'yes')));
}
// The latest version of a record, found by its thread (the first version's instance id)
async function latest(ident, thread) {
	const found = (await records(ident)).find(x => pick(x, '_thread') === thread);
	return found ? (pick(found, 'instanceid') || pick(found, 'uuid')) : null;
}
// The console names the case columns by their display names
const closedAt = rec => pick(rec, '_case_closed') || pick(rec, 'Case Closed') || '';
const reopenedAt = rec => pick(rec, '_case_reopened') || pick(rec, 'Case reopened') || '';
const ownersOf = rec => (pick(rec, '_assigned') || '').split(',').map(s => s.trim()).filter(s => s);
async function owners(ident, instanceId) { const r = await record(ident, instanceId); return r ? ownersOf(r) : null; }
const history = (sId, instanceId) => getJson('/surveyKPI/api/data/changes/' + sId + '/' + encodeURIComponent(instanceId) + '?tz=UTC');
const events = async (sId, instanceId, type) => (await history(sId, instanceId)).filter(e => !type || e.event === type);

// Case settings of a bundle, merged with what is there
async function setCase(sId, settings) {
	const cms = await getJson('/surveyKPI/cases/settings/' + sId);
	const r = await post('/surveyKPI/cases/settings/' + encodeURIComponent(cms.group_survey_ident), { settings: { ...(cms.settings || {}), ...settings } });
	return r.ok ? '' : r.status + ' ' + (await r.text()).slice(0, 160);
}
// A case alert on a bundle, once
async function ensureAlert(sId, group, alert) {
	let cms = await getJson('/surveyKPI/cases/settings/' + sId);
	let a = (cms.alerts || []).find(x => x.name === alert.name);
	const since = alert.since || 'start', unassigned = !!alert.unassigned;
	if (!a || (a.since || 'start') !== since || !!a.unassigned !== unassigned) {
		const r = await post('/surveyKPI/cases/settings/alert', { alert: { id: a ? a.id : -1, group_survey_ident: group, name: alert.name,
			period: alert.period, filter: alert.filter || '', since, unassigned } });
		check('alert ' + alert.name + (a ? ' updated' : ' created'), r.ok, r.ok ? '' : r.status);
		cms = await getJson('/surveyKPI/cases/settings/' + sId);
		a = (cms.alerts || []).find(x => x.name === alert.name);
	}
	return a || null;
}
// A notification by name, created the first time with the fields given.  Kept.
const notificationList = () => getJson('/surveyKPI/notifications/' + CONFIG.project + '?tz=UTC');
async function ensureNotification(n) {
	let x = (await notificationList()).find(y => y.name === n.name);
	if (!x) {
		const r = await post('/surveyKPI/notifications/add?tz=UTC', { notification: n });
		check('notification ' + n.name + ' created', r.ok, r.ok ? '' : r.status + ' ' + (await r.text()).slice(0, 160));
		x = (await notificationList()).find(y => y.name === n.name);
	}
	return x || null;
}
const roleId = async name => { const r = (await getJson('/surveyKPI/role/roles')).find(x => x.name === name); return r ? r.id : null; };
// The logged in user's task list as a device downloads it
async function deviceTasks() {
	const key = (await getJson('/surveyKPI/login/key?form=user')).key;
	const d = await getJson('/surveyKPI/myassignments/key/' + encodeURIComponent(key));
	return d.data || [];
}
// The console's update of one record (or several with bulk), as its edit and bulk edit do
async function consoleUpdate(sId, groupIdent, instanceid, updates, bulk) {
	const rec = bulk ? null : await record(groupIdent, instanceid);
	const data = {
		updates: updates.map(u => ({ name: u.name, value: u.value, currentValue: rec ? (pick(rec, u.name) || '') : '', displayName: u.name })),
		instanceid: bulk ? '' : instanceid, prikey: '0', tz: 'UTC'
	};
	if (bulk) data.bulkInstances = bulk;
	const r = await post('/surveyKPI/managed/update_gs/' + sId + '/' + groupIdent, data);
	const text = await r.text();
	let v = null; try { v = JSON.parse(text); } catch (e) { v = null; }
	return { ok: r.ok, status: r.status, text: text.slice(0, 160), instanceid: v && v.instanceid };
}
// Tasks
const userId = async ident => { const u = (await getJson('/surveyKPI/userList')).find(x => x.ident === ident); return u ? u.id : null; };
const utc = d => new Date(d).toISOString().slice(0, 19).replace('T', ' ');
// A task group by name, made the first time from the settings given (see the task management page's dialog).  Kept.
async function ensureTaskGroup(settings) {
	const find = async () => (await getJson('/surveyKPI/tasks/taskgroups/' + CONFIG.project)).find(g => g.name === settings.task_group_name);
	let g = await find();
	if (!g) {
		const r = await post('/surveyKPI/assignments/addSurvey/' + CONFIG.project, { settings: { project_name: 'A project', dl_dist: 0, show_dist: 0, ...settings } });
		check('task group ' + settings.task_group_name + ' created', r.ok, r.ok ? '' : r.status + ' ' + (await r.text()).slice(0, 160));
		g = await find();
	}
	return g ? (g.tg_id || g.id) : null;
}
// Save a task as the Add Task / Edit Task dialog does; props as the dialog sends them.  Returns the response text.
async function saveTask(tgId, props) {
	const r = await post('/surveyKPI/api/tasks?preserveInitialData=true&tz=UTC', { task: { id: 0, p_id: CONFIG.project, tg_id: tgId,
		assign_type: 'tp_user_type', repeat: false, complete_all: false, assign_auto: false, show_dist: 0, lon: 0, lat: 0, ...props } });
	return { ok: r.ok, status: r.status, text: await r.text() };
}
// The task group's tasks as the task management page lists them, all statuses unless given
async function taskList(tgId, opts) {
	opts = opts || {};
	const q = 'tz=UTC' + (opts.user ? '&user=' + opts.user : '') + '&period=' + (opts.period || 'all') + (opts.status ? '&status=' + opts.status : '');
	const d = await getJson('/surveyKPI/tasks/assignments/' + tgId + '?' + q);
	return (d.features || []).map(f => ({ ...f.properties, geometry: f.geometry }));
}
const taskNamed = async (tgId, name) => (await taskList(tgId)).filter(t => t.name === name);
// tasks are [{taskId, assignmentId}], as the task management page selects them
const bulk = (tgId, action, tasks, extra) => post('/surveyKPI/tasks/bulk/' + CONFIG.project + '/' + tgId, { tasks: { action, tasks, ...(extra || {}) } });
// Tasks earlier runs left in a test's own group, deleted before a run makes its own.  They are on the user's
// task list, which holds only as many as the organisation allows, so enough of them push other tasks off it
async function clearTasks(tgId, what) {
	const ts = (await taskList(tgId)).filter(t => t.status !== 'cancelled' && t.status !== 'deleted');
	if (ts.length) {
		const r = await bulk(tgId, 'delete', ts.map(t => ({ taskId: t.id, assignmentId: t.a_id })));
		check(what + ': ' + ts.length + ' left by earlier runs deleted', r.ok, r.status);
	}
}
// Cases earlier runs left open with the user in a test's own survey, closed for the same reason
async function closeMyOpenCases(s, statusQuestion, closedValue, what) {
	let n = 0, ok = true;
	for (const r of await records(s.ident)) {
		if (!closedAt(r) && ownersOf(r).includes(CONFIG.user)) {
			const u = await consoleUpdate(s.id, s.group, pick(r, 'instanceid') || pick(r, 'uuid'), [{ name: statusQuestion, value: closedValue }]);
			n++; ok = ok && u.ok;
		}
	}
	if (n) check(what + ': ' + n + ' closed', ok);
}
// What a device sends back with its changes, as FieldTask does on refresh
async function deviceSends(taskAssignments) {
	const key = (await getJson('/surveyKPI/login/key?form=user')).key;
	const r = await post('/surveyKPI/myassignments/key/' + encodeURIComponent(key), { assignInput: { deviceId: T.prefix + '-test', data: taskAssignments, userTrail: [] } });
	return r.ok ? '' : r.status + ' ' + (await r.text()).slice(0, 120);
}
// My Work's accept and reject
const myWorkStatus = (assignment, status, comment) => post('/surveyKPI/assignments/mine/update_status', { assignment: {
	assignment_id: assignment.assignment.assignment_id, assignment_status: status, task_id: assignment.task.id, task_comment: comment || '',
	type: assignment.task.type, sIdent: assignment.task.form_id, uuid: assignment.task.update_id } });
// Users, as the users page lists and saves them
const userListAll = () => getJson('/surveyKPI/userList');
const findUser = async ident => (await userListAll()).find(u => u.ident === ident) || null;
// The user as the users page sends it back: ids only for groups, projects, roles and organisations
const asSaved = (u, changes) => ({ id: u.id, ident: u.ident, name: u.name, email: u.email || '', language: u.language,
	groups: (u.groups || []).map(g => ({ id: g.id })), projects: (u.projects || []).map(p => ({ id: p.id })),
	roles: (u.roles || []).map(r => ({ id: r.id })), orgs: (u.orgs || []).map(o => ({ id: o.id })),
	hidden_modules: u.hidden_modules || '', start_module: u.start_module || '', ...(changes || {}) });
async function saveUser(user) {
	const r = await fetch('/surveyKPI/userList', { method: 'POST', headers: { ...H, 'Content-Type': 'application/x-www-form-urlencoded' }, body: JSON.stringify([user]) });
	return { ok: r.ok, status: r.status, text: (await r.text()).slice(0, 300) };
}
// A password nobody will know, for a test user that is never logged in as
const throwawayPassword = () => 'Rt-' + crypto.randomUUID() + '-' + crypto.randomUUID().slice(0, 8) + '!Q9';
// The files in an xlsx, by name, as text
async function unzip(blob) {
	const buf = new Uint8Array(await blob.arrayBuffer()), dv = new DataView(buf.buffer);
	let eocd = buf.length - 22;
	while (eocd > 0 && dv.getUint32(eocd, true) !== 0x06054b50) eocd--;
	const count = dv.getUint16(eocd + 10, true);
	let p = dv.getUint32(eocd + 16, true);
	const files = {}, dec = new TextDecoder();
	for (let i = 0; i < count; i++) {
		const method = dv.getUint16(p + 10, true), size = dv.getUint32(p + 20, true);
		const nameLen = dv.getUint16(p + 28, true), extra = dv.getUint16(p + 30, true), comment = dv.getUint16(p + 32, true);
		const local = dv.getUint32(p + 42, true);
		const name = dec.decode(buf.slice(p + 46, p + 46 + nameLen));
		const start = local + 30 + dv.getUint16(local + 26, true) + dv.getUint16(local + 28, true);
		const data = buf.slice(start, start + size);
		files[name] = method === 0 ? dec.decode(data)
			: await new Response(new Blob([data]).stream().pipeThrough(new DecompressionStream('deflate-raw'))).text();
		p += 46 + nameLen + extra + comment;
	}
	return files;
}
// The first sheet of an xlsx as rows of cell text
async function readSheet(blob) {
	const files = await unzip(blob);
	const doc = t => new DOMParser().parseFromString(t, 'application/xml');
	const shared = files['xl/sharedStrings.xml'] ? [...doc(files['xl/sharedStrings.xml']).getElementsByTagName('si')].map(si => si.textContent) : [];
	const sheetName = Object.keys(files).filter(n => /^xl\/worksheets\/sheet\d+\.xml$/.test(n)).sort()[0];
	const col = ref => ref.replace(/\d+$/, '').split('').reduce((n, c) => n * 26 + c.charCodeAt(0) - 64, 0) - 1;
	return [...doc(files[sheetName]).getElementsByTagName('row')].map(row => {
		const cells = [];
		for (const c of row.getElementsByTagName('c')) {
			const v = c.getElementsByTagName('v')[0], is = c.getElementsByTagName('is')[0];
			cells[col(c.getAttribute('r'))] = c.getAttribute('t') === 's' ? shared[Number(v.textContent)] : is ? is.textContent : v ? v.textContent : '';
		}
		return [...cells].map(x => x === undefined ? '' : x);
	});
}
const finish = () => {
	result.lines = lines;
	result.pass = lines.length > 0 && lines.every(l => l.indexOf('PASS') === 0) && !result.pending;
	return JSON.stringify(result);
};
