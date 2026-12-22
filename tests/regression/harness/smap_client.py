"""
Form logon client for the Python regression harnesses.  /surveyKPI needs an Apache form logon session, so a client
logs on at /authenticate/login.txt and sends its session cookie.  The administrator's login comes from ~/.netrc;
passwords and cookies go to curl in a private config file deleted after each call, never on the command line or in
the output.
"""
import json, netrc, os, subprocess, tempfile, urllib.parse

SERVER = None


def init(server):
	global SERVER
	SERVER = server.rstrip('/')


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
