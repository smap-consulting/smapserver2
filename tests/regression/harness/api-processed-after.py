#!/usr/bin/env python3
"""
processedAfter on /api/v1/submissions.  Run from the shell, not the browser: /api/v1 takes basic
auth only.  Credentials come from ~/.netrc (machine <host> login <user> password <password>), read by
curl, so they never appear on the command line or in the output.

  python3 api-processed-after.py <server> <config json>

Submits one record to the test's survey each run (kept), through /submission with the same
credentials.  Prints one PASS/FAIL line per check and exits 1 on any failure.
"""
import json, re, subprocess, sys, time, uuid, urllib.parse
from datetime import datetime, timedelta, timezone

SERVER = sys.argv[1].rstrip('/')
CFG = json.loads(sys.argv[2])
IDENT = CFG['ident']
TS_RE = re.compile(r'^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}Z$')
fails = 0

def line(ok, check, detail=''):
	global fails
	if not ok:
		fails += 1
	print(('PASS ' if ok else 'FAIL ') + check + (' - ' + detail if detail else ''))

def curl(args):
	r = subprocess.run(['curl', '-s', '--netrc', '--max-time', '100', '-w', '\n%{http_code}'] + args,
		capture_output=True, text=True)
	body, _, code = r.stdout.rpartition('\n')
	return int(code or 0), body

def get(params, raw=None):
	"""raw: query string appended unencoded, to send what a client that does not encode would"""
	q = urllib.parse.urlencode(params)
	if raw:
		q = (q + '&' if q else '') + raw
	return curl([SERVER + '/api/v1/submissions?' + q])

def records(params, raw=None):
	code, body = get(params, raw)
	if code != 200:
		raise Exception('HTTP %d: %s' % (code, body[:200]))
	return json.loads(body)

def parse(ts):
	return datetime.fromisoformat(ts.replace('Z', '+00:00'))

def iso(dt, sep='T'):
	return dt.isoformat(sep=sep, timespec='microseconds')

def ids(recs):
	return sorted(r['instanceid'] for r in recs)

# curl reads the file part from stdin, so submit runs it with input
def submit(note):
	iid = 'uuid:' + str(uuid.uuid4())
	xml = ('<?xml version="1.0" encoding="UTF-8"?><main id="%s"><meta><instanceID>%s</instanceID></meta>'
		'<pa_note>%s</pa_note></main>') % (IDENT, iid, note)
	r = subprocess.run(['curl', '-s', '--netrc', '--max-time', '60', '-w', '\n%{http_code}',
		'-F', 'xml_submission_file=@-;filename=submission.xml;type=text/xml',
		SERVER + '/submission?deviceID=regression-processed-after'],
		input=xml, capture_output=True, text=True)
	body, _, code = r.stdout.rpartition('\n')
	return iid, int(code or 0)

try:
	base = {'survey_ident': IDENT, 'tz': 'UTC'}

	# 0. The server knows processedAfter: an invalid value is refused
	code, _ = get(dict(base, processedAfter='xyz'))
	if code != 400:
		raise Exception('invalid processedAfter got HTTP %d, not 400: is the server older than 27.01?' % code)

	# 1. Every record carries processed_time, UTC ISO 8601
	before = records(base)
	bad = [r.get('processed_time') for r in before if not TS_RE.match(r.get('processed_time') or '')]
	line(not bad, 'processed_time on every record', '%d records, bad %s' % (len(before), bad[:3]))

	# 2. A record processed after T is the only one returned for processedAfter=T
	t = max((parse(r['processed_time']) for r in before if r.get('processed_time')),
		default=datetime.now(timezone.utc) - timedelta(minutes=1))
	tz_ = iso(t).replace('+00:00', 'Z')
	iid, code = submit('processed after run %d' % int(time.time()))
	line(code in (200, 201, 202), 'submit record', 'HTTP %d' % code)
	newrec = []
	deadline = time.time() + CFG.get('wait', 180)
	while time.time() < deadline:
		newrec = records(dict(base, processedAfter=tz_))
		if iid in ids(newrec):
			break
		time.sleep(10)
	line(ids(newrec) == [iid], 'processedAfter=T returns only the new record', '%d returned' % len(newrec))
	if iid not in ids(newrec):
		raise Exception('new record never processed, stopping')
	tn = newrec[0].get('processed_time') or ''
	line(bool(TS_RE.match(tn)), 'processed_time on the new record', tn or 'missing')
	if not tn:
		raise Exception('no processed_time: is the server older than 27.01?')
	line(parse(tn) > t, 'new processed_time after T', tn)

	# 3. The same time written other ways gives the same result
	bris = t.astimezone(timezone(timedelta(hours=10)))
	forms = [
		('offset +10:00', {'processedAfter': iso(bris)}, None, base),
		('offset +10:00 unencoded', {}, 'processedAfter=' + iso(bris), base),
		('offset -05:00', {'processedAfter': iso(t.astimezone(timezone(timedelta(hours=-5))))}, None, base),
		('space for T', {'processedAfter': iso(t, ' ').replace('+00:00', 'Z')}, None, base),
		('no offset, tz Australia/Brisbane', {'processedAfter': iso(bris).replace('+10:00', '')}, None,
			dict(base, tz='Australia/Brisbane')),
	]
	for name, p, raw, b in forms:
		r = records(dict(b, **p), raw)
		line(ids(r) == [iid], 'same result: ' + name, '%d returned' % len(r))

	# 4. Strictly after: the new record's own time returns nothing; a future time returns nothing
	line(records(dict(base, processedAfter=tn)) == [], 'processedAfter=own time returns none')
	line(records(dict(base, processedAfter='2099-01-01T00:00:00Z')) == [], 'future time returns none')

	# 5. Invalid values: 400, value not repeated in the response
	for name, v in [('markup', '<b>pa-x</b>'), ('date only', '2026-12-01'), ('offset without colon', '2026-12-01T00:00:00+1000')]:
		code, body = get(dict(base, processedAfter=v))
		line(code == 400 and 'pa-x' not in body and '<b>' not in body, 'refused: ' + name, 'HTTP %d' % code)

	# 6. Without processedAfter nothing changes: all the records, the new one included
	after = records(base)
	line(ids(after) == sorted(ids(before) + [iid]), 'no processedAfter returns every record',
		'%d before, %d after' % (len(before), len(after)))

	# 7. Paging with start works with processedAfter
	first = min(parse(r['processed_time']) for r in after) - timedelta(seconds=1)
	got, start = [], 0
	for _ in range(len(after) + 2):
		p = dict(base, processedAfter=iso(first), limit=2)
		if start:
			p['start'] = start
		page = records(p)
		if not page:
			break
		got += page
		start = int(page[-1]['prikey'])
	line(ids(got) == ids(after), 'paging with start and processedAfter', '%d of %d' % (len(got), len(after)))

	# 8. Without survey_ident (whole organisation) the filter still applies
	r = records({'tz': 'UTC', 'processedAfter': tz_, 'limit': 1000})
	line(iid in ids(r) and all(parse(x['processed_time']) > t for x in r),
		'organisation wide processedAfter', '%d returned' % len(r))

except Exception as e:
	line(False, 'run', str(e)[:300])

print('RESULT %s %d failures' % ('PASS' if fails == 0 else 'FAIL', fails))
sys.exit(1 if fails else 0)
