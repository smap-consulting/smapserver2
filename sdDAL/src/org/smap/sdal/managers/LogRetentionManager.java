package org.smap.sdal.managers;

/*
This file is part of SMAP.

SMAP is free software: you can redistribute it and/or modify
it under the terms of the GNU General Public License as published by
the Free Software Foundation, either version 3 of the License, or
(at your option) any later version.

SMAP is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
GNU General Public License for more details.

You should have received a copy of the GNU General Public License
along with SMAP.  If not, see <http://www.gnu.org/licenses/>.

*/

import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Timestamp;
import java.util.logging.Level;
import java.util.logging.Logger;

import org.smap.sdal.model.ServerData;

/*
 * How long the server's log and user trails are kept, applied daily
 *
 * Log entries move to log_archive after keep_log_days, or after keep_view_log_days for views and other routine
 * entries.  Archived entries are deleted after keep_log_archive_years, never when it is 0.  User trail points are
 * deleted after keep_trail_days.
 *
 * Rows are moved in batches, each its own transaction, so the log is never locked for long.
 */
public class LogRetentionManager {

	private static Logger log = Logger.getLogger(LogRetentionManager.class.getName());

	private static final long LOCK_KEY = 72619044L;
	private static final int BATCH = 50000;

	/*
	 * Routine entries archived sooner.  Erasure, legal hold, retention and data protection searches are not here,
	 * they stay in the log for keep_log_days.
	 */
	private static final String[] VIEW_EVENTS = {
			"view", "dashboard view", "API view", "API CSV view", "API single record view",
			"user location view", "user activity view", "user", "submissions", "create survey",
			"notification", "error", "block", "task", "email task", "create pdf", "import data",
			"delete", "restore", "mailout", "email" };

	private static final String SQL_MOVE_VIEWS = "with moved as ("
			+ "delete from log where id in (select id from log where log_time < ? and event = any(?) limit " + BATCH + ") "
			+ "returning *) "
			+ "insert into log_archive select * from moved";		// log_archive matches log column for column

	private static final String SQL_MOVE_ALL = "with moved as ("
			+ "delete from log where id in (select id from log where log_time < ? limit " + BATCH + ") "
			+ "returning *) "
			+ "insert into log_archive select * from moved";

	private static final String SQL_DELETE_ARCHIVE = "delete from log_archive where id in "
			+ "(select id from log_archive where log_time < ? limit " + BATCH + ")";

	private static final String SQL_DELETE_TRAIL = "delete from user_trail where id in "
			+ "(select id from user_trail where event_time < ? limit " + BATCH + ")";

	/*
	 * Apply the server's settings, return the number of rows moved or deleted
	 */
	public int apply(Connection sd, ServerData s) {

		int total = 0;
		boolean locked = false;
		boolean autoCommit = true;
		try {
			try (PreparedStatement pstmt = sd.prepareStatement("select pg_try_advisory_lock(?)")) {
				pstmt.setLong(1, LOCK_KEY);
				ResultSet rs = pstmt.executeQuery();
				locked = rs.next() && rs.getBoolean(1);
			}
			if(!locked) {
				return 0;		// Another process is doing it
			}
			autoCommit = sd.getAutoCommit();
			sd.setAutoCommit(true);		// Each batch is its own transaction

			long now = System.currentTimeMillis();
			Array views = sd.createArrayOf("text", VIEW_EVENTS);

			int moved = run(sd, SQL_MOVE_VIEWS, daysAgo(now, s.keep_view_log_days), views);
			moved += run(sd, SQL_MOVE_ALL, daysAgo(now, s.keep_log_days), null);
			int archiveDeleted = 0;
			if(s.keep_log_archive_years > 0) {
				archiveDeleted = run(sd, SQL_DELETE_ARCHIVE, daysAgo(now, s.keep_log_archive_years * 365), null);
			}
			int trailDeleted = run(sd, SQL_DELETE_TRAIL, daysAgo(now, s.keep_trail_days), null);

			total = moved + archiveDeleted + trailDeleted;
			if(total > 0) {
				log.info("Log retention: " + moved + " archived, " + archiveDeleted + " archived entries deleted, "
						+ trailDeleted + " trail points deleted");
			}
		} catch (Exception e) {
			log.log(Level.SEVERE, "Log retention", e);
		} finally {
			try {
				sd.setAutoCommit(autoCommit);
			} catch (Exception e) {}
			if(locked) {
				try (PreparedStatement pstmt = sd.prepareStatement("select pg_advisory_unlock(?)")) {
					pstmt.setLong(1, LOCK_KEY);
					pstmt.executeQuery();
				} catch (Exception e) {
					log.log(Level.SEVERE, "Log retention unlock", e);
				}
			}
		}
		return total;
	}

	private int run(Connection sd, String sql, Timestamp before, Array events) throws Exception {
		int total = 0;
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setTimestamp(1, before);
			if(events != null) {
				pstmt.setArray(2, events);
			}
			int count;
			do {
				count = pstmt.executeUpdate();
				total += count;
			} while(count >= BATCH);
		}
		return total;
	}

	private Timestamp daysAgo(long now, int days) {
		return new Timestamp(now - days * 24L * 3600 * 1000);
	}
}
