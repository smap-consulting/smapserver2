#!/usr/bin/env python3
"""
Security settings are for security managers (27.01).  Run from the shell.  The administrator's credentials come
from ~/.netrc (machine <host> login <user> password <password>).

  python3 security-manager-only.py <server> '{"ident": "<survey ident>"}'

The administrator must be an organisation administrator and security manager.  Each run makes three users in the
administrator's organisation with random passwords that are never printed, with access to the test survey's
project: n (administrator and organisation administrator), s (the same and security manager) and a (analyst).
Checks that n is refused, and s is allowed, for: the audit of erased data, the list of legal holds, changing a
bundle's retention, clearing another user's two factor and setting their due date, and turning redactions on or off.
Administrators and analysts can still see the retention and the legal hold badge.  The organisation's redaction
setting and the survey's retention are put back as they were.  The users are deleted at the end.
"""
import json, secrets, sys, time, urllib.parse
import smap_client
from smap_client import Client

SERVER = sys.argv[1].rstrip('/')
smap_client.init(SERVER)
CFG = json.loads(sys.argv[2])
IDENT = CFG['ident']
RUN = str(int(time.time()))
fails = 0

ADMIN, ANALYST, ORG, SECURITY = 1, 2, 4, 6


def line(ok, check, detail=''):
	global fails
	if not ok:
		fails += 1
	print(('PASS ' if ok else 'FAIL ') + check + (' - ' + detail if detail else ''))


def other(c):
	return c.json('GET', '/surveyKPI/organisationList/other')


def set_retention(c, months, cases=True):
	"""Saves the bundle's case settings with a retention of months, deleting after it, as a bundle of cases or not"""
	settings = {'retentionMonths': months, 'retentionAction': 'delete'}
	if cases:
		settings.update({'statusQuestion': 'smo_status', 'closedStatuses': ['closed'], 'finalStatus': 'closed'})
	return c.call('POST', '/surveyKPI/cases/settings/' + urllib.parse.quote(IDENT), data={'settings': json.dumps(settings)})


def retention_months(c):
	code, body = c.call('GET', '/surveyKPI/retention/%d?tz=UTC' % sId)
	return code, (json.loads(body).get('months') if code == 200 and body.strip() else None)


admin = Client()
users = {}
redactBefore = None
monthsBefore = None
try:
	# The test survey and its project
	sId = pId = None
	for p in admin.json('GET', '/surveyKPI/myProjectList'):
		for s in admin.json('GET', '/surveyKPI/surveys?projectId=%d' % p['id']):
			if s.get('ident') == IDENT:
				sId, pId = s['id'], p['id']
	if not sId:
		raise Exception('survey %s not found in the administrator\'s projects' % IDENT)

	spec = {'n': [ADMIN, ORG], 's': [ADMIN, ORG, SECURITY], 'a': [ANALYST]}
	for k, groups in spec.items():
		ident = 'smo%s%s' % (RUN, k)
		users[k] = Client(ident, secrets.token_urlsafe(24) + 'aA1!')
		admin.json('POST', '/surveyKPI/userList', raw=json.dumps([{
			'id': -1, 'ident': ident, 'name': 'Security manager test ' + k, 'password': users[k].password,
			'groups': [{'id': g} for g in groups], 'projects': [{'id': pId}], 'roles': []}]))
	ids = {u['ident']: u['id'] for u in admin.json('GET', '/surveyKPI/userList')}
	for c in users.values():
		c.id = ids[c.ident]
	n, s, a = users['n'], users['s'], users['a']

	# 1. Audit of erased data
	code, _ = n.call('GET', '/surveyKPI/erased?tz=UTC')
	line(code == 403, 'administrator refused the erased data audit', 'HTTP %d' % code)
	code, _ = s.call('GET', '/surveyKPI/erased?tz=UTC')
	line(code == 200, 'security manager reads the erased data audit', 'HTTP %d' % code)

	# 2. Legal holds: the list is for security managers, the badge for anyone with the survey
	code, _ = n.call('GET', '/surveyKPI/legalhold?sId=%d&tz=UTC' % sId)
	line(code == 403, 'administrator refused the list of legal holds', 'HTTP %d' % code)
	code, _ = s.call('GET', '/surveyKPI/legalhold?sId=%d&tz=UTC' % sId)
	line(code == 200, 'security manager lists legal holds', 'HTTP %d' % code)
	code, _ = a.call('GET', '/surveyKPI/legalhold/status/%d' % sId)
	line(code == 200, 'analyst sees whether the survey is held', 'HTTP %d' % code)

	# 3. Retention: seen by administrators and analysts, changed by security managers only
	code, monthsBefore = retention_months(s)
	monthsBefore = monthsBefore or 0
	new = 7 if monthsBefore != 7 else 8
	for who, c in (('administrator', n), ('analyst', a)):
		code, _ = retention_months(c)
		line(code == 200, who + ' sees the retention', 'HTTP %d' % code)
		code, body = set_retention(c, new)
		after = retention_months(s)[1] or 0
		line(code != 200 and after == monthsBefore, who + ' cannot change the retention',
				'HTTP %d %s, months %s' % (code, body[:100], after))
	code, body = set_retention(s, new, cases=False)
	after = retention_months(s)[1] or 0
	line(code != 200 and after == monthsBefore, 'retention refused for a bundle without a case status',
			'HTTP %d %s, months %s' % (code, body[:100], after))
	code, body = set_retention(s, new)
	after = retention_months(s)[1] or 0
	line(code == 200 and after == new, 'security manager changes the retention', 'HTTP %d %s, months %s' % (code, body[:100], after))
	code, body = set_retention(s, monthsBefore)
	line(code == 200 and (retention_months(s)[1] or 0) == monthsBefore, 'retention put back', 'HTTP %d' % code)

	# 4. Two factor: clearing it and setting the due date
	path = '/surveyKPI/twofactor/user/' + urllib.parse.quote(a.ident)
	code, _ = n.call('DELETE', path)
	line(code == 403, 'administrator refused clearing two factor', 'HTTP %d' % code)
	code, _ = n.call('POST', path + '/due', data={'days': 3})
	line(code == 403, 'administrator refused setting the two factor due date', 'HTTP %d' % code)
	code, body = s.call('DELETE', path)
	line(code != 403, 'security manager can clear two factor', 'HTTP %d %s' % (code, body[:100]))
	code, body = s.call('POST', path + '/due', data={'days': 3})
	# 200 if two factor is required in the organisation, 400 if not
	line(code in (200, 400), 'security manager can set the two factor due date', 'HTTP %d %s' % (code, body[:100]))

	# 5. Redactions
	redactBefore = bool(other(s).get('enable_redact'))
	n.json('POST', '/surveyKPI/organisationList/other', data={'other': json.dumps({'enable_redact': not redactBefore})})
	line(bool(other(s).get('enable_redact')) == redactBefore, 'administrator cannot turn redactions on or off')
	s.json('POST', '/surveyKPI/organisationList/other', data={'other': json.dumps({'enable_redact': not redactBefore})})
	line(bool(other(s).get('enable_redact')) != redactBefore, 'security manager turns redactions on or off')

except Exception as ex:
	line(False, 'run', str(ex))

finally:
	if redactBefore is not None and 's' in users:
		try:
			users['s'].json('POST', '/surveyKPI/organisationList/other',
					data={'other': json.dumps({'enable_redact': redactBefore})})
			line(bool(other(users['s']).get('enable_redact')) == redactBefore, 'redaction setting put back')
		except Exception as ex:
			line(False, 'put back redactions', str(ex) + ' - set it back to %s by hand' % redactBefore)
	created = [c for c in users.values() if hasattr(c, 'id')]
	if created:
		try:
			admin.json('DELETE', '/surveyKPI/userList', raw=json.dumps([{'id': c.id, 'ident': c.ident} for c in created]))
			print('test users deleted')
		except Exception as ex:
			line(False, 'clean up', str(ex) + ' - delete users smo%s* by hand' % RUN)

print('%d failure(s)' % fails)
sys.exit(1 if fails else 0)
