#!/usr/bin/env python3
"""
Limits on the API calls that read a lot (27.01): the FieldTask refresh log, the audit data and the log
return 10,000 records when no limit is given and at most 50,000, and the CSV data API returns every
record, or the number asked for.  Run from the shell, not the browser: /api/v1 takes basic auth only.
Credentials come from ~/.netrc (machine <host> login <user> password <password>), read by curl, so they
never appear on the command line or in the output.

  python3 api-limits.py <server> <config json>

Submits records to the test's survey until it has 3 (kept).  Prints one PASS/FAIL line per check and
exits 1 on any failure.  That memory use stays small cannot be seen from outside; these checks show
the limits are applied and that the calls changed to read in batches still return the right records.
"""
import csv, io, json, subprocess, sys, time, uuid, urllib.parse

SERVER = sys.argv[1].rstrip('/')
CFG = json.loads(sys.argv[2])
IDENT = CFG['ident']
WAIT = CFG.get('wait', 180)
DEFAULT_LIMIT = 10000
MAX_LIMIT = 50000
fails = 0

def line(ok, check, detail=''):
	global fails
	if not ok:
		fails += 1
	print(('PASS ' if ok else 'FAIL ') + check + (' - ' + detail if detail else ''))

def curl(args, stdin=None):
	r = subprocess.run(['curl', '-s', '--netrc', '--max-time', '300', '-w', '\n%{http_code}'] + args,
		input=stdin, capture_output=True, text=True)
	body, _, code = r.stdout.rpartition('\n')
	return int(code or 0), body

def get(path, params=None):
	q = urllib.parse.urlencode(params or {})
	return curl([SERVER + path + ('?' + q if q else '')])

def get_json(path, params=None):
	code, body = get(path, params)
	if code != 200:
		raise Exception('%s %s: HTTP %d %s' % (path, params, code, body[:200]))
	return json.loads(body)

def submit(note):
	iid = 'uuid:' + str(uuid.uuid4())
	xml = ('<?xml version="1.0" encoding="UTF-8"?><main id="%s"><meta><instanceID>%s</instanceID></meta>'
		'<al_note>%s</al_note></main>') % (IDENT, iid, note)
	return curl(['-F', 'xml_submission_file=@-;filename=submission.xml;type=text/xml',
		SERVER + '/submission?deviceID=regression-api-limits'], stdin=xml)[0]

def data_count():
	return len(get_json('/api/v1/data/' + IDENT))

def descending(ids):
	return all(a > b for a, b in zip(ids, ids[1:]))

def limit_checks(name, path, ids_of, inclusive):
	"""
	Default, small, too large, for a call that returns newest first.  Every call starts at the newest
	record when the checks begin, so records added meanwhile by others do not change the answers.
	inclusive: start returns records with id <= start, otherwise id < start
	"""
	top = ids_of(get_json(path, {'limit': 1}))
	base = {'start': top[0] + (0 if inclusive else 1)} if top else {}
	every = ids_of(get_json(path, base))
	line(len(every) <= DEFAULT_LIMIT, name + ': no limit gives at most %d' % DEFAULT_LIMIT, '%d returned' % len(every))
	for bad in (0, -5):
		got = ids_of(get_json(path, dict(base, limit=bad)))
		line(got == every, name + ': limit=%d is the same as no limit' % bad, '%d vs %d' % (len(got), len(every)))
	big = ids_of(get_json(path, dict(base, limit=MAX_LIMIT + 10000)))
	line(len(big) <= MAX_LIMIT, name + ': limit=%d gives at most %d' % (MAX_LIMIT + 10000, MAX_LIMIT), '%d returned' % len(big))
	line(big[:len(every)] == every, name + ': a larger limit starts with the same records', '')
	two = ids_of(get_json(path, dict(base, limit=2)))
	line(len(two) == min(2, len(every)) and two == every[:len(two)], name + ': limit=2 gives the newest 2', str(two))
	line(descending(every), name + ': newest first', '')
	return every, two

try:
	# 0. The survey has 3 records
	have = data_count()
	for n in range(have, 3):
		code = submit('api limits %d' % n)
		if code not in (200, 201, 202):
			raise Exception('submission refused: HTTP %d' % code)
	waited = 0
	while have < 3 and waited < WAIT:
		time.sleep(10)
		waited += 10
		have = data_count()
	if have < 3:
		raise Exception('only %d records after %ds' % (have, waited))
	print('INFO %d records in %s' % (have, IDENT))

	# 1. CSV data API: every record, or the number asked for
	code, body = get('/api/v1/data.csv/' + IDENT)
	rows = list(csv.reader(io.StringIO(body)))[1:] if code == 200 else []
	line(code == 200 and len(rows) == have, 'data.csv: every record', 'HTTP %d, %d rows for %d records' % (code, len(rows), have))
	code, body = get('/api/v1/data.csv/' + IDENT, {'limit': 2})
	rows2 = list(csv.reader(io.StringIO(body)))[1:] if code == 200 else []
	line(code == 200 and len(rows2) == 2, 'data.csv: limit=2 gives 2 rows', 'HTTP %d, %d rows' % (code, len(rows2)))
	code, body = get('/api/v1/data.csv/' + IDENT, {'limit': 2})
	line(code == 200 and list(csv.reader(io.StringIO(body)))[1:] == rows2, 'data.csv: a second call gives the same rows', '')

	# 2. Audit data: GeoJSON, at most the limit; records submitted without timing data have no features
	for params in ({}, {'limit': 1}, {'limit': MAX_LIMIT + 10000}, {'limit': -1}):
		code, body = get('/api/v1/audit/' + IDENT, params)
		try:
			fc = json.loads(body)
			ok = code == 200 and fc.get('type') == 'FeatureCollection' and isinstance(fc.get('features'), list)
		except Exception:
			ok = False
		line(ok, 'audit data %s: FeatureCollection' % (params or 'no limit'), 'HTTP %d %s' % (code, body[:80] if not ok else ''))

	# 3. Refresh log: limits, and older records with start (id <= start)
	ids = lambda recs: [r['id'] for r in recs]
	every, two = limit_checks('refresh log', '/api/v1/audit/refresh/log', ids, True)
	if len(every) >= 3:
		nxt = ids(get_json('/api/v1/audit/refresh/log', {'limit': 2, 'start': two[-1] - 1}))
		line(nxt and all(i < two[-1] for i in nxt) and nxt == every[2:2 + len(nxt)],
			'refresh log: start reads the next older records', str(nxt))
	else:
		print('INFO refresh log has %d records, paging not checked' % len(every))

	# 4. Log: limits, and older entries with start (id < start)
	every, two = limit_checks('log', '/api/v1/log', ids, False)
	if len(every) >= 3:
		nxt = ids(get_json('/api/v1/log', {'limit': 2, 'start': two[-1]}))
		line(nxt and all(i < two[-1] for i in nxt), 'log: start reads older entries', str(nxt))
	else:
		print('INFO log has %d entries, paging not checked' % len(every))

except Exception as e:
	line(False, 'run', str(e))

print('RESULT %s' % ('FAIL' if fails else 'PASS'))
sys.exit(1 if fails else 0)
