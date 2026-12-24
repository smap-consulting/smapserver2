# Rewrites the upgrade SQL so that changes already made are skipped without locking the table.
#
# ALTER TABLE takes a lock that stops every other query on the table, even when the column
# already exists or the owner is already right, and it has to wait for queries already running
# on the table first.  While it waits, new queries queue behind it.  So a single-line
#   alter table T add column [if not exists] C ...;
#   alter table T owner to O;
# is wrapped in a check of the catalogue, which takes no lock on T, and runs only when needed.
# Every other line is passed through unchanged.
#
# Concurrent index builds and drops run with no lock timeout (-v lock_timeout=5s gives the value to
# return to afterwards).  They do not block other queries while they wait, so the timeout gains
# nothing, and a concurrent build that gives up leaves an invalid index that "if not exists" then
# keeps for ever.

function lc_ident(s) {
	return (s ~ /^[a-z_][a-z0-9_.]*$/)
}

{
	line = $0
	stmt = line
	c = index(stmt, "--")
	if (c > 0) {
		stmt = substr(stmt, 1, c - 1)
	}
	sub(/^[ \t]+/, "", stmt)
	sub(/[ \t]+$/, "", stmt)

	# Inside a concurrent index statement that runs over several lines
	if (in_concurrent) {
		print line
		if (stmt ~ /;$/) {
			print "set lock_timeout = '" lock_timeout "';"
			in_concurrent = 0
		}
		next
	}
	if (lock_timeout != "" && tolower(stmt) ~ /^(create (unique )?|drop )index concurrently /) {
		print "set lock_timeout = 0;"
		print line
		if (stmt ~ /;$/) {
			print "set lock_timeout = '" lock_timeout "';"
		} else {
			in_concurrent = 1
		}
		next
	}

	# A complete single statement, with no quoted text that could hold "--" or ";", and no
	# dollar quote that would clash with the one used below
	if (stmt !~ /;$/ || index(substr(stmt, 1, length(stmt) - 1), ";") > 0 || index(line, "'") > 0 || index(line, "$") > 0) {
		print line
		next
	}

	low = tolower(substr(stmt, 1, length(stmt) - 1))
	n = split(low, w, /[ \t]+/)
	if (n < 5 || w[1] != "alter" || w[2] != "table") {
		print line
		next
	}
	i = 3
	if (w[i] == "if" && w[i + 1] == "exists") {
		i += 2
	}
	tbl = w[i]
	if (!lc_ident(tbl)) {
		print line
		next
	}

	if (w[i + 1] == "add" && w[i + 2] == "column") {
		j = i + 3
		if (w[j] == "if" && w[j + 1] == "not" && w[j + 2] == "exists") {
			j += 3
		}
		col = w[j]
		if (j < n && lc_ident(col) && index(col, ".") == 0) {
			print "do $smap$ begin if not exists (select 1 from pg_attribute where attrelid = to_regclass('" tbl "') and attname = '" col "' and not attisdropped) then " stmt " end if; end $smap$;"
			next
		}
	} else if (w[i + 1] == "owner" && w[i + 2] == "to" && n == i + 3) {
		own = w[i + 3]
		if (lc_ident(own) && index(own, ".") == 0) {
			print "do $smap$ begin if not exists (select 1 from pg_class where oid = to_regclass('" tbl "') and pg_get_userbyid(relowner) = '" own "') then " stmt " end if; end $smap$;"
			next
		}
	}
	print line
}
