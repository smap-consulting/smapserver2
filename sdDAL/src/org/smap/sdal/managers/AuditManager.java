package org.smap.sdal.managers;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.logging.Level;
import java.util.logging.Logger;

import org.smap.sdal.Utilities.AttachmentStore;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.model.AuditCaseSummary;
import org.smap.sdal.model.AuditErasure;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.reflect.TypeToken;

/*
 * The audit kept when a survey's data is erased
 *
 * An erasure keeps the fact, not the content.  The record history is kept with what happened, when
 * and who did it, but without answers, messages or task details.  A summary of each case is kept
 * without its key.  The erasure record says what was erased, how and by whom.
 * All of it is removed keep_audit_years after the erasure, or when the organisation is deleted.
 *
 * The tables are protected by a trigger: the audit cannot be deleted, and erased history cannot be
 * changed, except by the purge which sets smap.audit_purge for its transaction.
 */
public class AuditManager {

	private static Logger log = Logger.getLogger(AuditManager.class.getName());

	public static final String ERASE = "erase";
	public static final String AUTO_ERASE = "auto_erase";
	public static final String DELETE_RESULTS = "delete_results";
	public static final String RTBF = "rtbf";
	public static final String DISPOSE_DELETE = "dispose_delete";
	public static final String DISPOSE_ANONYMISE = "dispose_anonymise";

	public static final int DEFAULT_KEEP_YEARS = 7;

	private Gson gson = new Gson();

	/*
	 * Start the record of an erasure, before any data is removed
	 */
	public AuditErasure start(Connection sd, String how, String user, int sId, String reason) throws SQLException {

		AuditErasure e = new AuditErasure();
		e.how = how;
		e.erasedBy = user;
		e.sId = sId;
		e.reason = reason;

		try (PreparedStatement pstmt = sd.prepareStatement("select s.p_id, p.o_id, s.ident, s.display_name, "
				+ "coalesce(s.group_survey_ident, s.ident) "
				+ "from survey s join project p on p.id = s.p_id "
				+ "where s.s_id = ?")) {
			pstmt.setInt(1, sId);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				e.pId = rs.getInt(1);
				e.oId = rs.getInt(2);
				e.surveyIdent = rs.getString(3);
				e.surveyName = rs.getString(4);
				e.groupSurveyIdent = rs.getString(5);
			}
		}

		try (PreparedStatement pstmt = sd.prepareStatement("insert into audit_erasure "
				+ "(o_id, p_id, s_id, survey_ident, survey_name, group_survey_ident, how, reason, erased_by, erased_at) "
				+ "values (?, ?, ?, ?, ?, ?, ?, ?, ?, now()) returning id")) {
			pstmt.setInt(1, e.oId);
			pstmt.setInt(2, e.pId);
			pstmt.setInt(3, sId);
			pstmt.setString(4, e.surveyIdent);
			pstmt.setString(5, e.surveyName);
			pstmt.setString(6, e.groupSurveyIdent);
			pstmt.setString(7, how);
			pstmt.setString(8, reason);
			pstmt.setString(9, user);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				e.id = rs.getInt(1);
			}
		}
		return e;
	}

	/*
	 * Called before a table of the survey is dropped
	 * Counts its records, keeps a summary of each case that has history, then removes the content of the history
	 */
	public void eraseTable(Connection sd, Connection cResults, AuditErasure e, String tableName, String basePath) {

		if(e == null || e.id <= 0 || tableName == null) {
			return;
		}
		if(!e.tables.contains(tableName)) {
			e.tables.add(tableName);
		}

		try {
			if(SurveyManager.isValidTableName(tableName) && GeneralUtilityMethods.tableExists(cResults, tableName)) {
				try (PreparedStatement pstmt = cResults.prepareStatement("select count(*) from " + tableName)) {
					ResultSet rs = pstmt.executeQuery();
					if(rs.next()) {
						e.records += rs.getInt(1);
					}
				}
			}
		} catch (Exception ex) {
			log.log(Level.SEVERE, "Count records of " + tableName, ex);
		}

		try {
			e.cases += writeCaseSummaries(sd, cResults, e.id, tableName, null);
		} catch (Exception ex) {
			log.log(Level.SEVERE, "Case summaries of " + tableName, ex);
		}

		try {
			new CaseLinkManager(null).deleteForTables(sd, java.util.Collections.singletonList(tableName));
			new PersonIndexManager(null).deleteForTables(sd, java.util.Collections.singletonList(tableName));
		} catch (Exception ex) {
			log.log(Level.SEVERE, "Case links of " + tableName, ex);
		}

		/*
		 * The history is erased even if the summary failed, it must not outlive the data
		 */
		try {
			RecordEventManager rem = new RecordEventManager();
			Set<String> attachments = rem.eraseTableEvents(sd, tableName, e.id);
			if(basePath != null) {
				// A survey erase leaves the copies in S3 to the storage purge, so they can still be restored for a while
				boolean fromS3 = !(ERASE.equals(e.how) || AUTO_ERASE.equals(e.how));
				for(String a : attachments) {
					AttachmentStore.delete(basePath, a, fromS3);
				}
			}
		} catch (Exception ex) {
			log.log(Level.SEVERE, "Erase history of " + tableName, ex);
		}
	}

	/*
	 * Finish the record of the erasure, after which it cannot be changed
	 */
	public void complete(Connection sd, AuditErasure e) {
		if(e == null || e.id <= 0) {
			return;
		}
		try {
			if(e.tables.isEmpty() && e.records == 0) {
				// Nothing was erased, such as a survey that never had data
				try (PreparedStatement pstmt = sd.prepareStatement("delete from audit_erasure where id = ? and completed_at is null")) {
					pstmt.setInt(1, e.id);
					pstmt.executeUpdate();
				}
				return;
			}
			if(e.events == 0) {
				try (PreparedStatement pstmt = sd.prepareStatement("select count(*) from record_event where erasure_id = ?")) {
					pstmt.setInt(1, e.id);
					ResultSet rs = pstmt.executeQuery();
					if(rs.next()) {
						e.events = rs.getInt(1);
					}
				}
			}
			try (PreparedStatement pstmt = sd.prepareStatement("update audit_erasure set "
					+ "tables = ?, records = ?, cases = ?, events = ?, completed_at = now() "
					+ "where id = ?")) {
				pstmt.setString(1, gson.toJson(e.tables));
				pstmt.setInt(2, e.records);
				pstmt.setInt(3, e.cases);
				pstmt.setInt(4, e.events);
				pstmt.setInt(5, e.id);
				pstmt.executeUpdate();
			}
		} catch (Exception ex) {
			log.log(Level.SEVERE, "Complete erasure " + e.id, ex);
		}
	}

	/*
	 * A summary of each case of the table that has history, read before the table is dropped and its history erased
	 */
	/*
	 * Called before some cases of a table are deleted: a summary of each, then the content of their history removed
	 * Returns the files the history referred to
	 */
	public Set<String> eraseCases(Connection sd, Connection cResults, AuditErasure e, String tableName, Collection<String> threads) {
		Set<String> attachments = new LinkedHashSet<>();
		if(e == null || e.id <= 0 || tableName == null || threads == null || threads.isEmpty()) {
			return attachments;
		}
		try {
			e.cases += writeCaseSummaries(sd, cResults, e.id, tableName, threads);
		} catch (Exception ex) {
			log.log(Level.SEVERE, "Case summaries of " + tableName, ex);
		}
		try {
			new CaseLinkManager(null).deleteForThreads(sd, tableName, threads);
			new PersonIndexManager(null).deleteForThreads(sd, tableName, threads);
		} catch (Exception ex) {
			log.log(Level.SEVERE, "Case links of cases of " + tableName, ex);
		}
		try {
			attachments.addAll(new RecordEventManager().eraseThreadEvents(sd, tableName, threads, e.id));
		} catch (Exception ex) {
			log.log(Level.SEVERE, "Erase history of cases of " + tableName, ex);
		}
		return attachments;
	}

	private int writeCaseSummaries(Connection sd, Connection cResults, int erasureId, String tableName,
			Collection<String> threads) throws SQLException {

		Map<String, AuditCaseSummary> cases = new LinkedHashMap<>();
		Map<String, Set<String>> ownerIdents = new HashMap<>();
		Map<String, Timestamp> created = new HashMap<>();
		Map<String, Timestamp> lastClosed = new HashMap<>();
		Map<String, Timestamp> lastReopened = new HashMap<>();

		try (PreparedStatement pstmt = sd.prepareStatement("select key, event, count(*), min(event_time), max(event_time) "
				+ "from record_event "
				+ "where table_name = ? and erased_at is null and key is not null "
				+ (threads != null ? "and key = any(?) " : "")
				+ "group by key, event")) {
			pstmt.setString(1, tableName);
			if(threads != null) {
				pstmt.setArray(2, sd.createArrayOf("text", threads.toArray()));
			}
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				String key = rs.getString(1);
				String event = rs.getString(2);
				AuditCaseSummary s = cases.get(key);
				if(s == null) {
					s = new AuditCaseSummary();
					s.tableName = tableName;
					s.thread = key;
					cases.put(key, s);
				}
				s.eventCounts.put(event == null ? "unknown" : event, rs.getInt(3));
				Timestamp first = rs.getTimestamp(4);
				Timestamp last = rs.getTimestamp(5);
				if(first != null && (created.get(key) == null || first.before(created.get(key)))) {
					created.put(key, first);
				}
				if(RecordEventManager.CASE_CLOSED.equals(event)) {
					lastClosed.put(key, last);
				} else if(RecordEventManager.CASE_REOPENED.equals(event)) {
					lastReopened.put(key, last);
				}
			}
		}
		if(cases.isEmpty()) {
			return 0;
		}

		// The status that closed each case and who had it
		Map<String, String> closingStatus = new HashMap<>();
		try (PreparedStatement pstmt = sd.prepareStatement("select distinct on (key) key, changes "
				+ "from record_event "
				+ "where table_name = ? and erased_at is null and event = ? "
				+ (threads != null ? "and key = any(?) " : "")
				+ "order by key, id desc")) {
			pstmt.setString(1, tableName);
			pstmt.setString(2, RecordEventManager.CASE_CLOSED);
			if(threads != null) {
				pstmt.setArray(3, sd.createArrayOf("text", threads.toArray()));
			}
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				String key = rs.getString(1);
				try {
					JsonObject o = JsonParser.parseString(rs.getString(2)).getAsJsonObject();
					if(o.has("to") && !o.get("to").isJsonNull()) {
						closingStatus.put(key, o.get("to").getAsString());
					}
					if(o.has("owners") && o.get("owners").isJsonArray()) {
						ArrayList<String> owners = gson.fromJson(o.get("owners"), new TypeToken<ArrayList<String>>() {}.getType());
						ownerIdents.computeIfAbsent(key, k -> new LinkedHashSet<>()).addAll(owners);
					}
				} catch (Exception ex) {
					// Not a closing record that can be read, the summary goes without it
				}
			}
		}

		// Who has each case now
		try {
			if(SurveyManager.isValidTableName(tableName) && GeneralUtilityMethods.tableExists(cResults, tableName)
					&& GeneralUtilityMethods.hasColumn(cResults, tableName, "_thread")
					&& GeneralUtilityMethods.hasColumn(cResults, tableName, "_assigned")) {
				try (PreparedStatement pstmt = cResults.prepareStatement("select _thread, _assigned from " + tableName
						+ " where not _bad and _assigned is not null")) {
					ResultSet rs = pstmt.executeQuery();
					while(rs.next()) {
						String key = rs.getString(1);
						if(cases.containsKey(key)) {
							ownerIdents.computeIfAbsent(key, k -> new LinkedHashSet<>())
								.addAll(GeneralUtilityMethods.splitAssigned(rs.getString(2)));
						}
					}
				}
			}
		} catch (Exception ex) {
			log.log(Level.SEVERE, "Read owners of " + tableName, ex);
		}

		// Owners are kept as user ids
		Set<String> allIdents = new LinkedHashSet<>();
		for(Set<String> s : ownerIdents.values()) {
			allIdents.addAll(s);
		}
		Map<String, Integer> userIds = new HashMap<>();
		if(!allIdents.isEmpty()) {
			try (PreparedStatement pstmt = sd.prepareStatement("select ident, id from users where ident = any(?)")) {
				pstmt.setArray(1, sd.createArrayOf("text", allIdents.toArray()));
				ResultSet rs = pstmt.executeQuery();
				while(rs.next()) {
					userIds.put(rs.getString(1), rs.getInt(2));
				}
			}
		}

		try (PreparedStatement pstmt = sd.prepareStatement("insert into audit_case_summary "
				+ "(erasure_id, table_name, thread, created, closed, closing_status, owners, event_counts) "
				+ "values (?, ?, ?, ?, ?, ?, ?, ?)")) {
			for(AuditCaseSummary s : cases.values()) {
				Timestamp closed = lastClosed.get(s.thread);
				Timestamp reopened = lastReopened.get(s.thread);
				if(closed != null && reopened != null && reopened.after(closed)) {
					closed = null;
				}
				Set<String> idents = ownerIdents.get(s.thread);
				if(idents != null) {
					for(String ident : idents) {
						Integer id = userIds.get(ident);
						if(id != null && !s.owners.contains(id)) {
							s.owners.add(id);
						}
					}
				}
				pstmt.setInt(1, erasureId);
				pstmt.setString(2, tableName);
				pstmt.setString(3, s.thread);
				pstmt.setTimestamp(4, created.get(s.thread));
				pstmt.setTimestamp(5, closed);
				pstmt.setString(6, closed != null ? closingStatus.get(s.thread) : null);
				pstmt.setString(7, gson.toJson(s.owners));
				pstmt.setString(8, gson.toJson(s.eventCounts));
				pstmt.addBatch();
			}
			pstmt.executeBatch();
		}
		return cases.size();
	}

	/*
	 * Record a redaction for a data subject
	 * No names: it says which survey, how many records and events, who did it and when
	 */
	public void recordRedaction(Connection sd, String user, int sId, ArrayList<String> tables, int records, int events) {
		try {
			AuditErasure e = start(sd, RTBF, user, sId, null);
			e.tables.addAll(tables);
			e.records = records;
			e.events = events;
			complete(sd, e);
		} catch (Exception ex) {
			log.log(Level.SEVERE, "Record redaction", ex);
		}
	}

	/*
	 * The erasures of an organisation, most recent first
	 */
	public ArrayList<AuditErasure> getErasures(Connection sd, int oId, String tz) throws SQLException {
		ArrayList<AuditErasure> list = new ArrayList<>();
		try (PreparedStatement pstmt = sd.prepareStatement("select id, p_id, s_id, survey_ident, survey_name, "
				+ "group_survey_ident, how, reason, erased_by, "
				+ "to_char(timezone(?, erased_at), 'YYYY-MM-DD HH24:MI:SS') as erased_at, "
				+ "tables, records, cases, events "
				+ "from audit_erasure "
				+ "where o_id = ? and completed_at is not null "
				+ "order by erased_at desc")) {
			pstmt.setString(1, tz);
			pstmt.setInt(2, oId);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				AuditErasure e = new AuditErasure();
				e.id = rs.getInt("id");
				e.oId = oId;
				e.pId = rs.getInt("p_id");
				e.sId = rs.getInt("s_id");
				e.surveyIdent = rs.getString("survey_ident");
				e.surveyName = rs.getString("survey_name");
				e.groupSurveyIdent = rs.getString("group_survey_ident");
				e.how = rs.getString("how");
				e.reason = rs.getString("reason");
				e.erasedBy = rs.getString("erased_by");
				e.erasedAt = rs.getString("erased_at");
				String tables = rs.getString("tables");
				if(tables != null) {
					e.tables = gson.fromJson(tables, new TypeToken<ArrayList<String>>() {}.getType());
				}
				e.records = rs.getInt("records");
				e.cases = rs.getInt("cases");
				e.events = rs.getInt("events");
				list.add(e);
			}
		}
		return list;
	}

	/*
	 * The organisation of an erasure, to check access
	 */
	public int getErasureOrganisation(Connection sd, int erasureId) throws SQLException {
		try (PreparedStatement pstmt = sd.prepareStatement("select o_id from audit_erasure where id = ?")) {
			pstmt.setInt(1, erasureId);
			ResultSet rs = pstmt.executeQuery();
			return rs.next() ? rs.getInt(1) : 0;
		}
	}

	/*
	 * The cases kept for an erasure
	 */
	public ArrayList<AuditCaseSummary> getCases(Connection sd, int erasureId, String tz) throws SQLException {
		ArrayList<AuditCaseSummary> list = new ArrayList<>();
		try (PreparedStatement pstmt = sd.prepareStatement("select table_name, thread, "
				+ "to_char(timezone(?, created), 'YYYY-MM-DD HH24:MI:SS') as created, "
				+ "to_char(timezone(?, closed), 'YYYY-MM-DD HH24:MI:SS') as closed, "
				+ "closing_status, owners, event_counts "
				+ "from audit_case_summary "
				+ "where erasure_id = ? "
				+ "order by created desc nulls last, id")) {
			pstmt.setString(1, tz);
			pstmt.setString(2, tz);
			pstmt.setInt(3, erasureId);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				AuditCaseSummary s = new AuditCaseSummary();
				s.tableName = rs.getString("table_name");
				s.thread = rs.getString("thread");
				s.created = rs.getString("created");
				s.closed = rs.getString("closed");
				s.closingStatus = rs.getString("closing_status");
				String owners = rs.getString("owners");
				if(owners != null) {
					s.owners = gson.fromJson(owners, new TypeToken<ArrayList<Integer>>() {}.getType());
				}
				String counts = rs.getString("event_counts");
				if(counts != null) {
					s.eventCounts = gson.fromJson(counts, new TypeToken<HashMap<String, Integer>>() {}.getType());
				}
				list.add(s);
			}
		}
		return list;
	}

	/*
	 * Remove the audit of erasures made more than the kept number of years ago
	 */
	public int purgeOld(Connection sd, int years) throws SQLException {
		if(years <= 0) {
			years = DEFAULT_KEEP_YEARS;
		}
		return purge(sd, "erased_at < now() - make_interval(years => ?)", years, false);
	}

	/*
	 * Remove all the audit of an organisation, when it is deleted
	 */
	public int purgeOrganisation(Connection sd, int oId) throws SQLException {
		new CaseLinkManager(null).deleteForOrganisation(sd, oId);
		new PersonIndexManager(null).deleteForOrganisation(sd, oId);
		return purge(sd, "o_id = ?", oId, true);
	}

	private int purge(Connection sd, String where, int param, boolean holds) throws SQLException {

		boolean autoCommit = sd.getAutoCommit();
		int count = 0;
		try {
			if(autoCommit) {
				sd.setAutoCommit(false);
			}
			try (PreparedStatement pstmt = sd.prepareStatement("select set_config('smap.audit_purge', 'on', true)")) {
				pstmt.execute();
			}
			try (PreparedStatement pstmt = sd.prepareStatement("delete from record_event "
					+ "where erasure_id in (select id from audit_erasure where " + where + ")")) {
				pstmt.setInt(1, param);
				pstmt.executeUpdate();
			}
			try (PreparedStatement pstmt = sd.prepareStatement("delete from audit_erasure where " + where)) {
				pstmt.setInt(1, param);
				count = pstmt.executeUpdate();
			}
			if(holds) {
				// The organisation's legal holds go with it
				try (PreparedStatement pstmt = sd.prepareStatement("delete from legal_hold where " + where)) {
					pstmt.setInt(1, param);
					pstmt.executeUpdate();
				}
				try (PreparedStatement pstmt = sd.prepareStatement("delete from retention_disposed where " + where)) {
					pstmt.setInt(1, param);
					pstmt.executeUpdate();
				}
			}
			try (PreparedStatement pstmt = sd.prepareStatement("select set_config('smap.audit_purge', 'off', true)")) {
				pstmt.execute();
			}
			if(autoCommit) {
				sd.commit();
			}
		} catch (SQLException e) {
			if(autoCommit) {
				try {sd.rollback();} catch (Exception ex) {}
			}
			throw e;
		} finally {
			if(autoCommit) {
				try {sd.setAutoCommit(true);} catch (Exception ex) {}
			}
		}
		if(count > 0) {
			log.info("Removed the audit of " + count + " erasures");
		}
		return count;
	}
}
