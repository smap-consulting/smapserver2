#!/usr/bin/env python3
"""
Characters and links in notification emails (26.12.08).  The sanitiser wrote characters such as @ + = and quotes
as numeric references, "&#64;", which a mail client shows correctly but programs reading the email's html did not
expect, and removed phone, text message and WhatsApp links.

  python3 email-characters.py <server> <config json>

Adds an email notification on the test's survey, sent to the address of the administrator in ~/.netrc, submits a
record with those characters in its answer, waits for the server to record the email as sent and deletes the
notification.  Prints one PASS/FAIL line per automatic check and exits 1 on any failure, then CHECK lines: what to
look for in the email, which only a person can do.  Keeps the survey and the record each run adds.
"""
import json, subprocess, sys, time, uuid, urllib.parse
import smap_client

SERVER = sys.argv[1].rstrip('/')
CFG = json.loads(sys.argv[2])
IDENT = CFG['ident']
WAIT = CFG.get('wait', 180)
smap_client.init(SERVER)
fails = 0

# Every character the sanitiser wrote as a reference, in text, in an answer and in links
ANSWER = 'Answer with maria@example.org, +61 400 000 000, "x" = \'y\' `z`'
CONTENT = '''<p>Text: juan@example.com, +57 300 123 4567, "quoted", a=b, it's, `tick`, 5 &gt; 3 &amp; 2 &lt; 4</p>
<p>Note answer: ${ec_note}</p>
<p><a href="https://example.com/page?a=1&e=juan@example.com&n=1+2" title="say 'hi'">Web link</a></p>
<p><a href="mailto:juan@example.com?subject=Hi%20there">Mail link</a></p>
<p><a href="tel:+573001234567">Phone link</a> | <a href="sms:+573001234567">SMS link</a> | <a href="whatsapp://send?phone=573001234567">WhatsApp link</a> | <a href="https://wa.me/573001234567?text=Hola">wa.me link</a></p>
<p><a href="javascript:alert(1)">Blocked link</a> <img src="x" onerror="alert(1)"></p>'''

def line(ok, check, detail=''):
	global fails
	if not ok:
		fails += 1
	print(('PASS ' if ok else 'FAIL ') + check + (' - ' + detail if detail else ''))

def api(path, params=None):
	"""/api/v1 takes basic auth, curl reads the login from ~/.netrc"""
	q = urllib.parse.urlencode(params or {})
	r = subprocess.run(['curl', '-s', '--netrc', '--max-time', '120', '-w', '\n%{http_code}',
		SERVER + path + ('?' + q if q else '')], capture_output=True, text=True)
	body, _, code = r.stdout.rpartition('\n')
	if code != '200':
		raise Exception('%s: HTTP %s %s' % (path, code, body[:200]))
	return json.loads(body)

def submit(iid):
	xml = ('<?xml version="1.0" encoding="UTF-8"?><main id="%s"><meta><instanceID>%s</instanceID></meta>'
		'<ec_note>%s</ec_note></main>') % (IDENT, iid,
		ANSWER.replace('&', '&amp;').replace('<', '&lt;').replace('>', '&gt;'))
	r = subprocess.run(['curl', '-s', '--netrc', '--max-time', '120', '-o', '/dev/null', '-w', '%{http_code}',
		'-F', 'xml_submission_file=@-;filename=submission.xml;type=text/xml',
		SERVER + '/submission?deviceID=regression-email-characters'], input=xml, capture_output=True, text=True)
	return int(r.stdout or 0)

admin = smap_client.Client()
nId = None
subject = 'Email characters test ' + time.strftime('%Y-%m-%d %H:%M:%S')
try:
	sId = pId = None
	for p in admin.json('GET', '/surveyKPI/myProjectList'):
		for s in admin.json('GET', '/surveyKPI/surveys?projectId=%d' % p['id']):
			if s.get('ident') == IDENT:
				sId, pId = s['id'], p['id']
	if not sId:
		raise Exception('survey %s not found in the administrator\'s projects' % IDENT)
	email = (admin.json('GET', '/surveyKPI/user') or {}).get('email')
	if not email:
		raise Exception('the administrator in ~/.netrc has no email address to send the test email to')

	# 1. A notification sending the test content to the administrator
	name = 'Email characters regression ' + uuid.uuid4().hex[:8]
	n = {'name': name, 'trigger': 'submission', 'target': 'email', 'enabled': True, 'filter': '', 'bundle': False,
		's_id': sId, 'notifyDetails': {'emails': [email], 'emailQuestionName': None, 'emailAssigned': False,
		'emailMeta': '', 'subject': subject, 'content': CONTENT, 'attach': 'none',
		'include_references': False, 'launched_only': False}}
	code, body = admin.call('POST', '/surveyKPI/notifications/add?tz=UTC', {'notification': json.dumps(n)})
	line(code == 200, 'notification added', '' if code == 200 else 'HTTP %d %s' % (code, body[:160]))
	nId = next((x['id'] for x in admin.json('GET', '/surveyKPI/notifications/%d?tz=UTC' % pId)
		if x.get('name') == name), None)
	if not nId:
		raise Exception('notification not found after adding it')

	# 2. A record whose answer has the characters
	top = api('/api/v1/log', {'limit': 1})
	since = top[0]['id'] if top else 0
	iid = 'uuid:' + str(uuid.uuid4())
	code = submit(iid)
	line(code in (200, 201, 202), 'record submitted', 'HTTP %d' % code)

	# 3. The server records the email as sent
	sent = None
	waited = 0
	while sent is None and waited < WAIT:
		time.sleep(10)
		waited += 10
		logs = [l for l in api('/api/v1/log', {'limit': 200}) if l['id'] > since and l.get('event') == 'notification']
		fired = [l for l in logs if iid in (l.get('note') or '')]
		if fired:
			after = [l for l in logs if l['id'] > fired[0]['id'] and 'notification email' in (l.get('note') or '')]
			if after:
				sent = after[-1]
	line(sent is not None and (sent.get('note') or '').startswith('success'), 'email sent',
		(sent.get('note') or '')[:120] if sent else 'nothing in the log after %ds' % waited)

except Exception as e:
	line(False, 'run', str(e))
finally:
	if nId:
		code, _ = admin.call('DELETE', '/surveyKPI/notifications/%d' % nId)
		line(code == 200, 'notification deleted', '' if code == 200 else 'HTTP %d' % code)

print('RESULT %s' % ('FAIL' if fails else 'PASS'))
if not fails:
	print('CHECK open the email "%s" sent to the administrator\'s address' % subject)
	print('CHECK shown: Text: juan@example.com, +57 300 123 4567, "quoted", a=b, it\'s, `tick`, 5 > 3 & 2 < 4')
	print('CHECK shown: Note answer: %s' % ANSWER)
	print('CHECK Phone, SMS, WhatsApp and wa.me links are links (hover shows tel:, sms:, whatsapp:, https://wa.me)')
	print('CHECK "Blocked link" is plain text')
	print('CHECK Show original, text/html part: no "&#" anywhere; @ + " = \' and ` appear as themselves')
	print('CHECK Show original: web link href is https://example.com/page?a=1&amp;e=juan@example.com&amp;n=1+2')
	print('CHECK (quoted-printable source shows = as =3D and wraps lines with a trailing =, that is the mail encoding)')
sys.exit(1 if fails else 0)
