#!/usr/bin/env python3
"""
Required two factor authentication (27.01).  Run from the shell.  The administrator's credentials come
from ~/.netrc (machine <host> login <user> password <password>).  Logs on with the form, as /surveyKPI
needs a form logon session.

  python3 two-factor-required.py <server> '{}'

The administrator must be in the organisation administrator and security manager groups.  Uses the
organisation "Two factor test" (made if missing, kept).  Each run makes four users in the administrator's
organisation with random passwords that are never printed, moves them to the test organisation, runs the
checks as them, moves them back and deletes them.  Turns the test organisation's setting on and off;
never changes the server setting.  Prints one PASS/FAIL line per check and exits 1 on any failure.
"""
import base64, hashlib, hmac, json, netrc, os, secrets, struct, subprocess, sys, tempfile, time, urllib.parse
from datetime import datetime, timezone

SERVER = sys.argv[1].rstrip('/')
ORG_NAME = 'Two factor test'
RUN = str(int(time.time()))
fails = 0

# Group ids
ADMIN, ANALYST, ENUM, ORG, SECURITY = 1, 2, 3, 4, 6


def line(ok, check, detail=''):
	global fails
	if not ok:
		fails += 1
	print(('PASS ' if ok else 'FAIL ') + check + (' - ' + detail if detail else ''))


def admin_credentials():
	"""The administrator's login from ~/.netrc, kept in memory only"""
	host = urllib.parse.urlparse(SERVER).hostname
	auth = netrc.netrc().authenticators(host)
	if not auth:
		raise Exception('no ~/.netrc entry for ' + host)
	return auth[0], auth[2]


class Client:
	"""
	A user's form logon session.  Passwords and session cookies go to curl in a private config file
	that is deleted after each call, never on the command line or in the output.
	"""

	def __init__(self, ident=None, password=None):
		self.ident = ident
		self.password = password
		self.cookie = None			# smap_2fa step up cookie
		self.session = None			# Apache form logon session cookie

	def run(self, method, path, config, stdin=None):
		fd, cfg = tempfile.mkstemp(prefix='tfr', text=True)		# mode 600
		try:
			with os.fdopen(fd, 'w') as f:
				f.write(config)
			args = ['curl', '-s', '--max-time', '60', '-w', '\n%{http_code}', '-X', method,
					'-H', 'X-Requested-With: XMLHttpRequest', '-D', '-', '-K', cfg]
			r = subprocess.run(args + [SERVER + path], input=stdin, capture_output=True, text=True)
		finally:
			os.unlink(cfg)
		out, _, code = r.stdout.rpartition('\n')
		out = out.replace('\r\n', '\n')		# text mode keeps \r\n on some platforms only
		head, _, body = out.partition('\n\n')
		while body.startswith('HTTP/'):		# 100 continue, redirects
			head, _, body = body.partition('\n\n')
		for h in head.split('\n'):
			for name in ('smap_2fa', 'session'):
				if h.lower().startswith('set-cookie: ' + name + '='):
					v = h.split('=', 1)[1].split(';', 1)[0]
					if v and name == 'smap_2fa':
						self.cookie = v
					elif v:
						self.session = v
		return int(code or 0), body

	def login(self):
		if not self.ident:
			self.ident, self.password = admin_credentials()
		body = urllib.parse.urlencode({'httpd_username': self.ident, 'httpd_password': self.password})
		code, _ = self.run('POST', '/authenticate/login.txt', 'data = "%s"\n' % body)
		if code != 200 or not self.session:
			raise Exception('logon failed for %s: HTTP %d' % (self.ident, code))

	def call(self, method, path, data=None, raw=None):
		if not self.session:
			self.login()
		cookies = 'session=' + self.session + ('; smap_2fa=' + self.cookie if self.cookie else '')
		config = 'header = "Cookie: %s"\n' % cookies
		stdin = None
		if data is not None:
			config += 'header = "Content-Type: application/x-www-form-urlencoded"\n'
			config += 'data-binary = "%s"\n' % urllib.parse.urlencode(data)
		elif raw is not None:
			config += 'header = "Content-Type: application/x-www-form-urlencoded"\ndata-binary = "@-"\n'
			stdin = raw
		return self.run(method, path, config, stdin)

	def json(self, method, path, data=None, raw=None):
		code, body = self.call(method, path, data, raw)
		if code != 200:
			raise Exception('%s %s: HTTP %d %s' % (method, path, code, body[:200]))
		return json.loads(body) if body.strip() else None


def totp(secret, step):
	key = base64.b32decode(secret.upper() + '=' * (-len(secret) % 8))
	h = hmac.new(key, struct.pack('>Q', step), hashlib.sha1).digest()
	o = h[-1] & 0x0f
	return '%06d' % ((struct.unpack('>I', h[o:o + 4])[0] & 0x7fffffff) % 1000000)


def other_setting(c):
	return c.json('GET', '/surveyKPI/organisationList/other').get('two_factor_required')


admin = Client()
users = {}
adminOrg = None
try:
	me = admin.json('GET', '/surveyKPI/user')
	adminOrg = me['o_id']
	server = admin.json('GET', '/surveyKPI/server')
	grace = server.get('two_factor_grace_days')
	if grace is None:
		raise Exception('the server settings have no two_factor_grace_days: is the server older than 27.01?')
	if server.get('two_factor_required'):
		raise Exception('two factor is required by the server, so the organisation setting cannot be tested')

	# The test organisation
	orgs = admin.json('GET', '/surveyKPI/organisationList')
	org = next((o for o in orgs if o.get('name') == ORG_NAME), None)
	if not org:
		admin.json('POST', '/surveyKPI/organisationList',
				data={'settings': json.dumps([{'id': -1, 'name': ORG_NAME, 'timeZone': 'UTC'}])})
		orgs = admin.json('GET', '/surveyKPI/organisationList')
		org = next(o for o in orgs if o.get('name') == ORG_NAME)
		print('made organisation ' + ORG_NAME)
	orgId = org['id']

	# Users: s security manager and organisation administrator, n administrator only, a analyst, e enumerator
	spec = {'s': [ADMIN, ORG, SECURITY], 'n': [ADMIN], 'a': [ANALYST], 'e': [ENUM]}
	for k, groups in spec.items():
		ident = 'tfr%s%s' % (RUN, k)
		users[k] = Client(ident, secrets.token_urlsafe(24) + 'aA1!')
		admin.json('POST', '/surveyKPI/userList', raw=json.dumps([{
			'id': -1, 'ident': ident, 'name': 'Two factor test ' + k, 'password': users[k].password,
			'groups': [{'id': g} for g in groups], 'projects': [], 'roles': []}]))
	listed = admin.json('GET', '/surveyKPI/userList')
	ids = {u['ident']: u['id'] for u in listed}
	for c in users.values():
		c.id = ids[c.ident]
	admin.json('POST', '/surveyKPI/organisationList/setOrganisation',
			data={'orgId': orgId, 'users': json.dumps([{'id': c.id} for c in users.values()])})
	s, n, a, e = users['s'], users['n'], users['a'], users['e']

	# 1. Off by default: nobody is asked
	line(other_setting(s) is False, 'organisation setting off to start')
	u = a.json('GET', '/surveyKPI/user')
	line(not u.get('twoFactorEnrolRequired') and not u.get('twoFactorDue'), 'analyst not required while off')

	# 2. Only a security manager can turn it on
	n.json('POST', '/surveyKPI/organisationList/other', data={'other': json.dumps({'two_factor_required': True})})
	line(other_setting(s) is False, 'administrator who is not a security manager cannot turn it on')
	s.json('POST', '/surveyKPI/organisationList/other', data={'other': json.dumps({'two_factor_required': True})})
	line(other_setting(s) is True, 'security manager turns it on')
	n.json('POST', '/surveyKPI/organisationList/other', data={'other': json.dumps({'two_factor_required': False})})
	line(other_setting(s) is True, 'administrator who is not a security manager cannot turn it off')

	# 3. Analyst: required, due date the grace period from now, console still works
	u = a.json('GET', '/surveyKPI/user')
	due = u.get('twoFactorDue')
	days = (datetime.fromisoformat(due.replace('Z', '+00:00')) - datetime.now(timezone.utc)).total_seconds() / 86400 if due else None
	line(u.get('twoFactorEnrolRequired') is True and days is not None and abs(days - grace) < 0.1,
			'analyst required, due in grace period', 'due %s, %s days, grace %s' % (due, days and round(days, 2), grace))
	code, _ = a.call('GET', '/surveyKPI/myProjectList')
	line(code == 200, 'analyst console works before the due date', 'HTTP %d' % code)

	# 4. Enumerator: not required
	u = e.json('GET', '/surveyKPI/user')
	line(not u.get('twoFactorEnrolRequired'), 'enumerator not required')

	# 5. Due date: range checked, 0 requires it at once
	code, _ = s.call('POST', '/surveyKPI/twofactor/user/%s/due' % a.ident, data={'days': 91})
	line(code == 400, 'due date over 90 days refused', 'HTTP %d' % code)
	code, _ = s.call('POST', '/surveyKPI/twofactor/user/%s/due' % e.ident, data={'days': 3})
	line(code == 400, 'due date refused for a user who is not required', 'HTTP %d' % code)
	s.json('POST', '/surveyKPI/twofactor/user/%s/due' % a.ident, data={'days': 0})
	code, body = a.call('GET', '/surveyKPI/myProjectList')
	line(code == 403 and '"enrolRequired": true' in body, 'analyst refused once due', 'HTTP %d %s' % (code, body[:120]))
	code, _ = a.call('GET', '/surveyKPI/user')
	line(code == 200, 'analyst can still load their user details', 'HTTP %d' % code)
	st = a.json('GET', '/surveyKPI/twofactor/status')
	line(st.get('required') is True and st.get('mustEnrol') is True, 'status says enrolment needed', json.dumps(st))

	# 6. Enrol, then the console works with the step up cookie and asks for a code without it
	en = a.json('POST', '/surveyKPI/twofactor/enrol')
	secret = en['secret']
	step = int(time.time() // 30)
	code, body = a.call('POST', '/surveyKPI/twofactor/confirm', data={'code': totp(secret, step)})
	line(code == 200 and a.cookie, 'analyst enrols', 'HTTP %d %s' % (code, body[:120]))
	code, _ = a.call('GET', '/surveyKPI/myProjectList')
	line(code == 200, 'analyst console works after enrolling', 'HTTP %d' % code)
	cookie, a.cookie = a.cookie, None
	code, body = a.call('GET', '/surveyKPI/myProjectList')
	line(code == 403 and '"enrolRequired"' not in body, 'code asked for without the cookie', 'HTTP %d %s' % (code, body[:120]))
	a.cookie = cookie
	u = a.json('GET', '/surveyKPI/user')
	line(not u.get('twoFactorEnrolRequired') and not u.get('twoFactorDue'), 'no due date once enrolled')

	# 7. Cannot be turned off while required (a new time step, codes are not accepted twice)
	while int(time.time() // 30) == step:
		time.sleep(1)
	code, body = a.call('POST', '/surveyKPI/twofactor/remove', data={'code': totp(secret, int(time.time() // 30))})
	line(code == 400, 'analyst cannot turn two factor off while required', 'HTTP %d %s' % (code, body[:120]))

	# 8. Turned off: no longer required, due dates cleared
	u = n.json('GET', '/surveyKPI/user')
	line(u.get('twoFactorEnrolRequired') is True, 'administrator required while on')
	s.json('POST', '/surveyKPI/organisationList/other', data={'other': json.dumps({'two_factor_required': False})})
	line(other_setting(s) is False, 'security manager turns it off')
	u = n.json('GET', '/surveyKPI/user')
	line(not u.get('twoFactorEnrolRequired') and not u.get('twoFactorDue'), 'administrator not required once off')

except Exception as ex:
	line(False, 'run', str(ex))

finally:
	# Back to the administrator's organisation and deleted
	if users and adminOrg:
		try:
			s = users['s']
			s.json('POST', '/surveyKPI/organisationList/other', data={'other': json.dumps({'two_factor_required': False})})
			s.json('POST', '/surveyKPI/organisationList/setOrganisation',
					data={'orgId': adminOrg, 'users': json.dumps([{'id': c.id} for c in users.values() if hasattr(c, 'id')])})
			admin.json('DELETE', '/surveyKPI/userList',
					raw=json.dumps([{'id': c.id, 'ident': c.ident} for c in users.values() if hasattr(c, 'id')]))
			print('test users deleted')
		except Exception as ex:
			line(False, 'clean up', str(ex) + ' - delete users tfr%s* by hand' % RUN)

print('%d failure(s)' % fails)
sys.exit(1 if fails else 0)
