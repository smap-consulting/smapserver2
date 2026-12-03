// Message conversations, from inbound SMS posted as Vonage posts them.  Parts:
//   setup      (write) the survey, the made-up number linked to it, cases an earlier run left open closed, and a webhook
//              secret if none is set
//   first      the first message from number A makes a case
//   append     A's next message is added to it
//   other      a message from number B makes B's own case
//   hash0      A's message with #0 makes a second case for A
//   ambiguous  A now has two open cases: a message with no reference is added to neither, and no case is made
//   reference  A's message with #<first case> is added to that case only
//   move       a message moved from A's first case to a case of its own
//   closed     B's case closed in the console, then B's next message makes a new case
//   cleanup    (write) this run's open cases closed, and the webhook secret cleared if setup set it
// Messages are applied by a background process, so a part returns pending until its message is in.
const [numA, numB] = T.theirNumbers;
const tag = label => '[' + T.prefix + ' ' + CONFIG.run + ' ' + label + ']';	// Marks this run's messages
const items = rec => { try { const v = pick(rec, 'cv_msg'); return Array.isArray(v) ? v : JSON.parse(v || '[]'); } catch (e) { return []; } };
const texts = rec => items(rec).map(i => i.msg || '');
// Cases from the test's numbers that are still open would take the next messages, so the setup closes any an earlier run
// left and the cleanup closes this run's
async function closeOpenCases(a, what) {
	for (const r of await records(a.ident)) {
		if ([numA, numB].includes(pick(r, 'cv_from')) && !closedAt(r)) {
			const u = await consoleUpdate(a.id, a.group, pick(r, 'instanceid') || pick(r, 'uuid'), [{ name: 'cv_state', value: 'closed' }]);
			check(what, u.ok, u.status);
		}
	}
}
// This run's cases from a number, the oldest first
async function casesOf(num) {
	const rows = await records(S.a.ident);
	return rows.filter(r => pick(r, 'cv_from') === num && texts(r).some(t => t.indexOf(T.prefix + ' ' + CONFIG.run) >= 0))
		.sort((x, y) => Number(pick(x, 'prikey')) - Number(pick(y, 'prikey')));
}
const enc = t => new TextEncoder().encode(t);
const b64url = b => btoa(String.fromCharCode(...new Uint8Array(b))).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
async function inbound(from, text) {
	const head = b64url(enc(JSON.stringify({ alg: 'HS256', typ: 'JWT' })));
	const claims = b64url(enc(JSON.stringify({ iat: Math.floor(Date.now() / 1000) - 10 })));
	const key = await crypto.subtle.importKey('raw', enc(S.secret), { name: 'HMAC', hash: 'SHA-256' }, false, ['sign']);
	const jwt = head + '.' + claims + '.' + b64url(await crypto.subtle.sign('HMAC', key, enc(head + '.' + claims)));
	const ts = new Date().toISOString().slice(0, 19).replace('T', ' ');
	const r = await fetch('/sms/vonage/inbound', { method: 'POST', headers: { 'Content-Type': 'application/json', 'Authorization': 'Bearer ' + jwt },
		body: JSON.stringify({ from, to: T.ourNumber, text, channel: 'sms', message_uuid: crypto.randomUUID(), timestamp: ts }) });
	return r.status;
}
// Send a message once (a pending part is called again), then wait until test(cases) holds
async function sendAndWait(label, from, text, test) {
	const sent = S.sent || {};
	if (!sent[label]) {
		const st = await inbound(from, text);
		check(label + ': message accepted', st === 200, 'status ' + st);
		sent[label] = true;
		result.state = { sent };
	}
	const ok = await waitFor(test, 30000, 4000);
	result.pending = !ok;
	return ok;
}
const caseWith = (cases, label) => cases.find(c => texts(c).some(t => t.indexOf(tag(label)) >= 0));

if (CONFIG.part === 'setup' || CONFIG.part === 'cleanup') {
	if (!CONFIG.write) {
		check(CONFIG.part + ' saves the server settings', false, 'run with write true once the user has agreed');
	} else if (CONFIG.part === 'setup') {
		const a = await ensureSurvey(T.survey);
		if (a) {
			const err = await setCase(a.id, { ...T.survey.caseSettings, multipleAssignees: false });
			check('case settings', !err, err);
			await closeOpenCases(a, 'case left open by an earlier run closed');
			const oId = (await getJson('/surveyKPI/user')).o_id;
			let nums = await getJson('/surveyKPI/smsnumbers');
			if (!nums.some(n => n.ourNumber === T.ourNumber)) {
				const r = await post('/surveyKPI/smsnumbers/number/add', { ourNumber: T.ourNumber, channel: 'sms', waPhoneNumberId: '', oId: String(oId) });
				check('number added', r.ok, r.status + ' ' + (r.ok ? '' : (await r.text()).slice(0, 120)));
			}
			const r = await post('/surveyKPI/smsnumbers/number/edit?tz=UTC', { ourNumber: T.ourNumber, oId: String(oId), sIdent: a.ident, theirNumberQuestion: 'cv_from',
				messageQuestion: 'cv_msg', mcMsg: '', waPhoneNumberId: '', newNumber: T.ourNumber, channel: 'sms' });
			nums = await getJson('/surveyKPI/smsnumbers');
			const n = nums.find(x => x.ourNumber === T.ourNumber);
			check('number linked to the survey, no automatic reply', r.ok && n && n.surveyIdent === a.ident && !n.mcMsg, n ? n.surveyIdent + ' ' + (n.mcMsg || 'no reply') : r.status);
			const server = await getJson('/surveyKPI/server');
			let secret = null;
			if (server.vonage_webhook_secret) {
				check('webhook secret', false, 'already set on this server, the test cannot sign messages with it');
			} else {
				secret = 'regression-' + crypto.randomUUID();
				const s = await post('/surveyKPI/server', { settings: { ...server, vonage_webhook_secret: secret } });
				check('webhook secret set for the test', s.ok, s.status);
			}
			result.state = { a, secret, setSecret: !!secret, sent: {} };
		}
	} else {
		if (S.a) {
			await closeOpenCases(S.a, 'this run\'s open case closed');
		}
		if (S.setSecret) {
			const server = await getJson('/surveyKPI/server');
			const s = await post('/surveyKPI/server', { settings: { ...server, vonage_webhook_secret: '' } });
			const after = await getJson('/surveyKPI/server');
			check('webhook secret cleared', s.ok && !after.vonage_webhook_secret, s.status);
			result.state = { secret: null, setSecret: false };
		} else {
			check('nothing to clear', true);
		}
	}
} else if (!S.secret) {
	check(CONFIG.part, false, 'no webhook secret, run setup first');
} else if (CONFIG.part === 'first') {
	if (await sendAndWait('first', numA, 'Hello ' + tag('a1'), async () => (await casesOf(numA)).length === 1)) {
		const c = (await casesOf(numA))[0];
		check('a case made for the number', c && pick(c, 'cv_from') === numA, c ? pick(c, 'cv_from') : '');
		check('holding the message, inbound', c && items(c).length === 1 && items(c)[0].inbound === true, c ? JSON.stringify(items(c)).slice(0, 120) : '');
	}
} else if (CONFIG.part === 'append') {
	if (await sendAndWait('append', numA, 'Again ' + tag('a2'), async () => { const c = await casesOf(numA); return c.length === 1 && items(c[0]).length === 2; })) {
		const c = await casesOf(numA);
		check('added to the open case', c.length === 1 && texts(c[0]).length === 2, c.length + ' cases');
	}
} else if (CONFIG.part === 'other') {
	if (await sendAndWait('other', numB, 'From B ' + tag('b1'), async () => (await casesOf(numB)).length === 1)) {
		check('another number has its own case', (await casesOf(numB)).length === 1 && (await casesOf(numA)).length === 1);
	}
} else if (CONFIG.part === 'hash0') {
	if (await sendAndWait('hash0', numA, '#0 New topic ' + tag('a3'), async () => (await casesOf(numA)).length === 2)) {
		const c = await casesOf(numA);
		check('#0 starts a new case', c.length === 2 && texts(c[1]).length === 1 && texts(c[0]).length === 2, c.map(x => texts(x).length).join(','));
	}
} else if (CONFIG.part === 'ambiguous') {
	// Nothing changes, so wait a fixed time for the message to be processed
	if (!(S.sent || {}).ambiguous) {
		check('message accepted', (await inbound(numA, 'Which one ' + tag('a4'))) === 200);
		result.state = { sent: { ...(S.sent || {}), ambiguous: true }, ambiguousAt: Date.now() };
		result.pending = true;
	} else if (Date.now() - S.ambiguousAt < 45000) {
		result.pending = true;
	} else {
		const c = await casesOf(numA);
		check('no new case', c.length === 2, c.length + ' cases');
		check('added to neither open case', !caseWith(c, 'a4'), c.map(x => texts(x).length).join(','));
	}
} else if (CONFIG.part === 'reference') {
	const first = (await casesOf(numA))[0];
	const ref = Number(pick(first, 'prikey'));
	if (await sendAndWait('reference', numA, '#' + ref + ' About the first ' + tag('a5'), async () => caseWith(await casesOf(numA), 'a5'))) {
		const c = await casesOf(numA);
		const got = caseWith(c, 'a5');
		check('#' + ref + ' added to that case', got && caseWith([got], 'a1'), got ? texts(got).length + ' messages' : 'not added');
		check('and not the other', !caseWith([c[1]], 'a5'));
		check('no new case', c.length === 2, c.length + ' cases');
	}
} else if (CONFIG.part === 'move') {
	const before = await casesOf(numA);
	const src = caseWith(before, 'a1');
	if (!S.moved && src) {
		const idx = texts(src).findIndex(t => t.indexOf(tag('a2')) >= 0);
		const r = await post('/surveyKPI/message/newcase', { idx: String(idx), sId: String(S.a.id), groupSurvey: S.a.group,
			instanceid: pick(src, 'instanceid') || pick(src, 'uuid'), comment: 'moved by the regression test' });
		check('move saved', r.ok, r.status + ' ' + (r.ok ? '' : (await r.text()).slice(0, 120)));
		result.state = { moved: true };
	}
	const ok = await waitFor(async () => { const c = await casesOf(numA); const m = caseWith(c, 'a2'); return m && !caseWith([m], 'a1') ? c : null; }, 30000, 4000);
	result.pending = !ok;
	if (ok) {
		const m = caseWith(ok, 'a2');
		check('the message is in a case of its own', texts(m).length === 1, texts(m).length + ' messages');
		const from = caseWith(ok, 'a1');
		check('and gone from the case it was in', from && !texts(from).some(t => t.indexOf(tag('a2')) >= 0), from ? texts(from).length + ' messages' : '');
		check('three cases for the number now', ok.length === 3, ok.length + ' cases');
	}
} else if (CONFIG.part === 'closed') {
	const b = (await casesOf(numB))[0];
	if (!S.closedB && b) {
		const u = await consoleUpdate(S.a.id, S.a.group, pick(b, 'instanceid') || pick(b, 'uuid'), [{ name: 'cv_state', value: 'closed' }]);
		check('B\'s case closed', u.ok, u.status);
		result.state = { closedB: true };
	}
	if (await sendAndWait('closed', numB, 'After closing ' + tag('b2'), async () => (await casesOf(numB)).length === 2)) {
		const c = await casesOf(numB);
		check('a message after closing makes a new case', c.length === 2 && caseWith([c[1]], 'b2') && !caseWith([c[0]], 'b2'), c.map(x => texts(x).length).join(','));
	}
}
return finish();
