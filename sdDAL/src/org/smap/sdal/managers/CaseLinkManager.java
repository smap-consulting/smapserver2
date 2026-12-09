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

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.ResourceBundle;
import java.util.logging.Level;
import java.util.logging.Logger;

import org.smap.sdal.Utilities.ApplicationException;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.model.CaseLink;
import org.smap.sdal.model.CaseLinkCandidate;
import org.smap.sdal.model.CaseLinks;
import org.smap.sdal.model.SqlFrag;

/*
 * Links between cases
 *
 * A link joins the records of two cases, identified by the thread of each, which stays the same as the record
 * is updated.  Its type is related, duplicate (a is a duplicate of b) or parent (a is the parent of b), and both
 * records show it, each from its own side.  A link is removed, not deleted, so its history stays; the change is in
 * the timeline of both records.  Links are deleted with the cases they join: when a case is disposed of, its
 * table erased or its organisation deleted.
 *
 * A user sees a link only when they can see the record at its other end: its survey, and the record itself under
 * their row filters.  Links they cannot see are counted, not shown.
 */
public class CaseLinkManager {

	private static Logger log = Logger.getLogger(CaseLinkManager.class.getName());

	public static final String LINK_ADDED = "link_added";
	public static final String LINK_REMOVED = "link_removed";

	public static final String RELATED = "related";
	public static final String DUPLICATE = "duplicate";
	public static final String PARENT = "parent";

	private static final int SEARCH_LIMIT = 20;
	private static final int SEARCH_COLUMNS = 20;

	private ResourceBundle localisation;

	public CaseLinkManager(ResourceBundle l) {
		localisation = l != null ? l : ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources");
	}

	/*
	 * One end of a link
	 */
	private class End {
		String survey;
		String group;
		String table;
		String thread;
	}

	/*
	 * The links of a case, identified by any version of its record
	 */
	public CaseLinks getLinks(Connection sd, Connection cResults, int sId, String instanceId, String user,
			String tz) throws Exception {

		End me = resolve(sd, cResults, sId, instanceId);
		CaseLinks result = new CaseLinks();
		boolean superUser = GeneralUtilityMethods.isSuperUser(sd, user);
		RoleManager rm = new RoleManager(localisation);

		String sql = "select id, link_type, note, created_by, "
				+ "to_char(timezone(?, created_at), 'YYYY-MM-DD HH24:MI') as created_at, "
				+ "a_survey, a_table, a_thread, b_survey, b_table, b_thread "
				+ "from case_link "
				+ "where removed_at is null "
				+ "and ((a_table = ? and a_thread = ?) or (b_table = ? and b_thread = ?)) "
				+ "order by created_at desc";
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setString(1, tz);
			pstmt.setString(2, me.table);
			pstmt.setString(3, me.thread);
			pstmt.setString(4, me.table);
			pstmt.setString(5, me.thread);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				boolean meIsA = me.table.equals(rs.getString("a_table")) && me.thread.equals(rs.getString("a_thread"));
				String otherSurvey = rs.getString(meIsA ? "b_survey" : "a_survey");
				String otherTable = rs.getString(meIsA ? "b_table" : "a_table");
				String otherThread = rs.getString(meIsA ? "b_thread" : "a_thread");

				CaseLink link = new CaseLink();
				if(!canSeeSurvey(sd, user, otherSurvey, superUser) || !readRecord(cResults, otherTable, otherThread, link)
						|| !rm.canAccessRecord(sd, cResults, otherSurvey, otherTable, link.instanceid, user, tz)) {
					result.hidden++;
					continue;
				}
				link.id = rs.getInt("id");
				link.relation = relation(rs.getString("link_type"), meIsA);
				link.note = rs.getString("note");
				link.createdBy = rs.getString("created_by");
				link.createdAt = rs.getString("created_at");
				link.sId = GeneralUtilityMethods.getSurveyIdFromIdentOrId(sd, otherSurvey);
				link.surveyName = GeneralUtilityMethods.getSurveyNameFromIdent(sd, otherSurvey);
				result.links.add(link);
			}
		}
		return result;
	}

	/*
	 * Records of a survey's bundle that match the search text, to link to
	 */
	public ArrayList<CaseLinkCandidate> search(Connection sd, Connection cResults, int sId, String q, String user,
			String tz) throws Exception {

		ArrayList<CaseLinkCandidate> list = new ArrayList<>();
		String sIdent = GeneralUtilityMethods.getSurveyIdent(sd, sId);
		String groupIdent = GeneralUtilityMethods.getGroupSurveyIdent(sd, sId);
		String table = GeneralUtilityMethods.getMainResultsTableSurveyIdent(sd, cResults, groupIdent);
		if(table == null || !GeneralUtilityMethods.tableExists(cResults, table)) {
			return list;
		}
		q = q == null ? "" : q.trim();

		// The text answers of the main form, named from the database catalogue
		ArrayList<String> cols = new ArrayList<>();
		try (PreparedStatement pstmt = cResults.prepareStatement("select column_name from information_schema.columns "
				+ "where table_schema = 'public' and table_name = ? and data_type in ('text', 'character varying') "
				+ "and column_name not like '\\_%' and column_name not in ('instanceid', 'instancename') "
				+ "order by ordinal_position limit " + SEARCH_COLUMNS)) {
			pstmt.setString(1, table);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				cols.add("\"" + rs.getString(1).replace("\"", "\"\"") + "\"");
			}
		}
		String text = cols.isEmpty() ? "''" : "concat_ws(' ', " + String.join(", ", cols) + ")";
		boolean hasKey = GeneralUtilityMethods.hasColumn(cResults, table, "_hrk");

		RoleManager rm = new RoleManager(localisation);
		ArrayList<SqlFrag> rfArray = GeneralUtilityMethods.isSuperUser(sd, user) ? new ArrayList<>()
				: rm.getSurveyRowFilter(sd, sIdent, user);
		String rFilter = rm.convertSqlFragsToSql(rfArray);

		StringBuilder sql = new StringBuilder("select prikey, instanceid, ")
				.append(hasKey ? "_hrk" : "null").append(" as hrk, ")
				.append("left(").append(text).append(", 200) as summary, ")
				.append("to_char(timezone(?, _upload_time), 'YYYY-MM-DD HH24:MI') as uploaded ")
				.append("from ").append(table).append(" where not _bad ");
		if(!q.isEmpty()) {
			sql.append("and (").append(text).append(" ilike ? escape '\\' ");
			if(hasKey) {
				sql.append("or _hrk ilike ? escape '\\' ");
			}
			sql.append("or instanceid = ? or prikey::text = ?) ");
		}
		if(rFilter.length() > 0) {
			sql.append("and ").append(rFilter).append(" ");
		}
		sql.append("order by prikey desc limit ").append(SEARCH_LIMIT);

		try (PreparedStatement pstmt = cResults.prepareStatement(sql.toString())) {
			int idx = 1;
			pstmt.setString(idx++, tz);
			if(!q.isEmpty()) {
				String like = "%" + q.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%";
				pstmt.setString(idx++, like);
				if(hasKey) {
					pstmt.setString(idx++, like);
				}
				pstmt.setString(idx++, q);
				pstmt.setString(idx++, q);
			}
			if(rFilter.length() > 0) {
				GeneralUtilityMethods.setArrayFragParams(pstmt, rfArray, idx, tz);
			}
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				CaseLinkCandidate c = new CaseLinkCandidate();
				c.prikey = rs.getInt("prikey");
				c.instanceid = rs.getString("instanceid");
				c.key = rs.getString("hrk");
				c.summary = rs.getString("summary");
				c.uploaded = rs.getString("uploaded");
				list.add(c);
			}
		}

		// Survey level roles, which the row filter does not cover
		if(!list.isEmpty()) {
			ArrayList<String> ids = new ArrayList<>();
			for(CaseLinkCandidate c : list) {
				ids.add(c.instanceid);
			}
			HashSet<String> ok = rm.filterAccessibleRecords(sd, cResults, sIdent, table, ids, user, tz);
			list.removeIf(c -> !ok.contains(c.instanceid));
		}
		return list;
	}

	/*
	 * Link two cases, each identified by any version of its record
	 */
	public int add(Connection sd, Connection cResults, int oId, int sId, String instanceId, int toSId,
			String toInstanceId, String type, String note, String user, String tz) throws Exception {

		if(!RELATED.equals(type) && !DUPLICATE.equals(type) && !PARENT.equals(type)) {
			throw new ApplicationException(localisation.getString("cl_type"));
		}
		checkSurveyOrg(sd, oId, sId);
		checkSurveyOrg(sd, oId, toSId);
		End a = resolve(sd, cResults, sId, instanceId);
		End b = resolve(sd, cResults, toSId, toInstanceId);
		checkAccess(sd, cResults, a, user, tz);
		checkAccess(sd, cResults, b, user, tz);
		if(a.table.equals(b.table) && a.thread.equals(b.thread)) {
			throw new ApplicationException(localisation.getString("cl_self"));
		}
		try (PreparedStatement pstmt = sd.prepareStatement("select count(*) from case_link where removed_at is null "
				+ "and ((a_table = ? and a_thread = ? and b_table = ? and b_thread = ?) "
				+ "or (a_table = ? and a_thread = ? and b_table = ? and b_thread = ?))")) {
			pstmt.setString(1, a.table);
			pstmt.setString(2, a.thread);
			pstmt.setString(3, b.table);
			pstmt.setString(4, b.thread);
			pstmt.setString(5, b.table);
			pstmt.setString(6, b.thread);
			pstmt.setString(7, a.table);
			pstmt.setString(8, a.thread);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next() && rs.getInt(1) > 0) {
				throw new ApplicationException(localisation.getString("cl_exists"));
			}
		}
		note = note == null || note.trim().isEmpty() ? null : note.trim();
		if(note != null && note.length() > 1000) {
			note = note.substring(0, 1000);
		}

		int id = 0;
		try (PreparedStatement pstmt = sd.prepareStatement("insert into case_link "
				+ "(o_id, link_type, a_survey, a_group, a_table, a_thread, b_survey, b_group, b_table, b_thread, "
				+ "note, created_by, created_at) "
				+ "values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, now()) returning id")) {
			pstmt.setInt(1, oId);
			pstmt.setString(2, type);
			pstmt.setString(3, a.survey);
			pstmt.setString(4, a.group);
			pstmt.setString(5, a.table);
			pstmt.setString(6, a.thread);
			pstmt.setString(7, b.survey);
			pstmt.setString(8, b.group);
			pstmt.setString(9, b.table);
			pstmt.setString(10, b.thread);
			pstmt.setString(11, note);
			pstmt.setString(12, user);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				id = rs.getInt(1);
			}
		}
		writeEvents(sd, cResults, LINK_ADDED, user, type, a, b, note);
		syncReferences(sd, cResults, a, b, user);
		return id;
	}

	/*
	 * Remove a link, which stays in the history of both cases
	 */
	public void remove(Connection sd, Connection cResults, int oId, int id, String user, String tz) throws Exception {
		String type;
		End a = new End();
		End b = new End();
		try (PreparedStatement pstmt = sd.prepareStatement("select link_type, a_survey, a_group, a_table, a_thread, "
				+ "b_survey, b_group, b_table, b_thread from case_link "
				+ "where id = ? and o_id = ? and removed_at is null")) {
			pstmt.setInt(1, id);
			pstmt.setInt(2, oId);
			ResultSet rs = pstmt.executeQuery();
			if(!rs.next()) {
				throw new ApplicationException(localisation.getString("cl_none"));
			}
			type = rs.getString(1);
			a.survey = rs.getString(2);
			a.group = rs.getString(3);
			a.table = rs.getString(4);
			a.thread = rs.getString(5);
			b.survey = rs.getString(6);
			b.group = rs.getString(7);
			b.table = rs.getString(8);
			b.thread = rs.getString(9);
		}
		// Either record, deleted or not, with the other's survey visible
		boolean superUser = GeneralUtilityMethods.isSuperUser(sd, user);
		if(!canSeeSurvey(sd, user, a.survey, superUser) || !canSeeSurvey(sd, user, b.survey, superUser)
				|| (!canAccess(sd, cResults, a, user, tz) && !canAccess(sd, cResults, b, user, tz))) {
			throw new ApplicationException(localisation.getString("rec_na"));
		}
		try (PreparedStatement pstmt = sd.prepareStatement("update case_link set removed_by = ?, removed_at = now() "
				+ "where id = ? and removed_at is null")) {
			pstmt.setString(1, user);
			pstmt.setInt(2, id);
			pstmt.executeUpdate();
		}
		writeEvents(sd, cResults, LINK_REMOVED, user, type, a, b, null);
		syncReferences(sd, cResults, a, b, user);
	}

	/*
	 * The people the two cases are assigned to may gain or lose a reference to the other
	 */
	private void syncReferences(Connection sd, Connection cResults, End a, End b, String user) {
		new LinkReferenceManager(localisation).syncQuietly(sd, cResults, new LinkReferenceManager.CaseRef[] {
				new LinkReferenceManager.CaseRef(a.group, a.table, a.thread, a.survey),
				new LinkReferenceManager.CaseRef(b.group, b.table, b.thread, b.survey)}, user);
	}

	/*
	 * Delete the links of cases that are disposed of
	 */
	public void deleteForThreads(Connection sd, String table, Collection<String> threads) throws SQLException {
		if(threads == null || threads.isEmpty()) {
			return;
		}
		try (PreparedStatement pstmt = sd.prepareStatement("delete from case_link "
				+ "where (a_table = ? and a_thread = any(?)) or (b_table = ? and b_thread = any(?))")) {
			java.sql.Array arr = sd.createArrayOf("text", threads.toArray());
			pstmt.setString(1, table);
			pstmt.setArray(2, arr);
			pstmt.setString(3, table);
			pstmt.setArray(4, arr);
			pstmt.executeUpdate();
		}
	}

	/*
	 * Delete the links of the cases in tables that are erased
	 */
	public void deleteForTables(Connection sd, Collection<String> tables) throws SQLException {
		if(tables == null || tables.isEmpty()) {
			return;
		}
		try (PreparedStatement pstmt = sd.prepareStatement("delete from case_link "
				+ "where a_table = any(?) or b_table = any(?)")) {
			java.sql.Array arr = sd.createArrayOf("text", tables.toArray());
			pstmt.setArray(1, arr);
			pstmt.setArray(2, arr);
			pstmt.executeUpdate();
		}
	}

	public void deleteForOrganisation(Connection sd, int oId) throws SQLException {
		try (PreparedStatement pstmt = sd.prepareStatement("delete from case_link where o_id = ?")) {
			pstmt.setInt(1, oId);
			pstmt.executeUpdate();
		}
	}

	/*
	 * The relation of the other record to this one
	 */
	private String relation(String type, boolean meIsA) {
		if(DUPLICATE.equals(type)) {
			return meIsA ? "duplicate_of" : "has_duplicate";
		} else if(PARENT.equals(type)) {
			return meIsA ? "parent_of" : "child_of";
		}
		return RELATED;
	}

	private End resolve(Connection sd, Connection cResults, int sId, String instanceId) throws Exception {
		End e = new End();
		e.survey = GeneralUtilityMethods.getSurveyIdent(sd, sId);
		e.group = GeneralUtilityMethods.getGroupSurveyIdent(sd, sId);
		e.table = GeneralUtilityMethods.getMainResultsTableSurveyIdent(sd, cResults, e.group);
		e.thread = e.table == null || instanceId == null ? null
				: GeneralUtilityMethods.getThread(cResults, e.table, instanceId.trim());
		if(e.thread == null) {
			throw new ApplicationException(localisation.getString("rec_na"));
		}
		return e;
	}

	/*
	 * The user must be able to see the survey and the case's current record
	 */
	private void checkAccess(Connection sd, Connection cResults, End e, String user, String tz) throws Exception {
		if(!canSeeSurvey(sd, user, e.survey, GeneralUtilityMethods.isSuperUser(sd, user))
				|| !canAccess(sd, cResults, e, user, tz)) {
			throw new ApplicationException(localisation.getString("rec_na"));
		}
	}

	private boolean canAccess(Connection sd, Connection cResults, End e, String user, String tz) throws Exception {
		CaseLink rec = new CaseLink();
		return readRecord(cResults, e.table, e.thread, rec) && !rec.deleted
				&& new RoleManager(localisation).canAccessRecord(sd, cResults, e.survey, e.table, rec.instanceid, user, tz);
	}

	/*
	 * Whether the survey is in one of the user's projects, and not hidden from them by its roles
	 */
	private boolean canSeeSurvey(Connection sd, String user, String sIdent, boolean superUser) throws SQLException {
		StringBuilder sql = new StringBuilder("select count(*) from survey s, users u, user_project up "
				+ "where u.id = up.u_id and s.p_id = up.p_id and s.ident = ? and u.ident = ? and not s.deleted ");
		if(!superUser) {
			sql.append(GeneralUtilityMethods.getSurveyRBAC());
		}
		try (PreparedStatement pstmt = sd.prepareStatement(sql.toString())) {
			pstmt.setString(1, sIdent);
			pstmt.setString(2, user);
			if(!superUser) {
				pstmt.setString(3, user);
			}
			ResultSet rs = pstmt.executeQuery();
			return rs.next() && rs.getInt(1) > 0;
		}
	}

	/*
	 * The current record of a case, or its last version when it is deleted
	 */
	private boolean readRecord(Connection cResults, String table, String thread, CaseLink link) throws SQLException {
		if(table == null || !GeneralUtilityMethods.tableExists(cResults, table)) {
			return false;
		}
		boolean hasKey = GeneralUtilityMethods.hasColumn(cResults, table, "_hrk");
		boolean hasCase = GeneralUtilityMethods.hasColumn(cResults, table, "_case_closed");
		boolean hasAssigned = GeneralUtilityMethods.hasColumn(cResults, table, "_assigned");
		String sql = "select instanceid, prikey, _bad, "
				+ (hasKey ? "_hrk" : "null") + " as hrk, "
				+ (hasCase ? "_case_closed is not null" : "false") + " as closed, "
				+ (hasAssigned ? "_assigned" : "null") + " as assigned "
				+ "from " + table + " where _thread = ? "
				+ "order by _bad, prikey desc limit 1";
		try (PreparedStatement pstmt = cResults.prepareStatement(sql)) {
			pstmt.setString(1, thread);
			ResultSet rs = pstmt.executeQuery();
			if(!rs.next()) {
				return false;
			}
			link.instanceid = rs.getString("instanceid");
			link.prikey = rs.getInt("prikey");
			link.deleted = rs.getBoolean("_bad");
			link.key = rs.getString("hrk");
			link.closed = rs.getBoolean("closed");
			link.assigned = rs.getString("assigned");
			return true;
		}
	}

	/*
	 * The link shows in the timeline of both cases, saying which survey the other record is in but not its key,
	 * which somebody who can see one record may not be allowed to see
	 */
	private void writeEvents(Connection sd, Connection cResults, String event, String user, String type, End a,
			End b, String note) {
		writeEvent(sd, cResults, event, user, a, relation(type, true), b, note);
		writeEvent(sd, cResults, event, user, b, relation(type, false), a, note);
	}

	private void writeEvent(Connection sd, Connection cResults, String event, String user, End me, String relation,
			End other, String note) {
		try {
			CaseLink rec = new CaseLink();
			if(readRecord(cResults, me.table, me.thread, rec)) {
				String desc = localisation.getString("cl_" + relation).replace("%s1",
						String.valueOf(GeneralUtilityMethods.getSurveyNameFromIdent(sd, other.survey)));
				if(note != null) {
					desc += ": " + note;
				}
				new RecordEventManager().writeEvent(sd, cResults, event, RecordEventManager.STATUS_SUCCESS, user,
						me.table, rec.instanceid, null, null, null, null, desc, 0, me.group, 0, 0);
			}
		} catch (Exception e) {
			log.log(Level.SEVERE, "Case link event", e);
		}
	}

	private void checkSurveyOrg(Connection sd, int oId, int sId) throws SQLException, ApplicationException {
		if(GeneralUtilityMethods.getOrganisationIdForSurvey(sd, sId) != oId) {
			throw new ApplicationException(localisation.getString("rec_na"));
		}
	}
}
