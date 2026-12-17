package org.smap.sdal.managers;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.ResourceBundle;
import java.util.logging.Logger;

import org.smap.sdal.Utilities.ApplicationException;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.model.LegalHold;
import org.smap.sdal.model.LegalHoldStatus;

/*
 * Legal holds
 *
 * A hold is placed on a bundle, or on one case of it, by a security manager.  While it is in place the
 * held data cannot be erased, its results deleted, or a case in it redacted.  Edits and soft deletes still
 * work, as they are kept in the record's history.  A hold is released, not deleted, so the record of it stays.
 * Holds on a case are shown in the case's history.
 */
public class LegalHoldManager {

	private static Logger log = Logger.getLogger(LegalHoldManager.class.getName());

	public static final String HOLD_PLACED = "hold_placed";
	public static final String HOLD_RELEASED = "hold_released";

	private ResourceBundle localisation;

	public LegalHoldManager(ResourceBundle l) {
		localisation = l != null ? l : ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources");
	}

	/*
	 * The holds of an organisation, current first
	 */
	public ArrayList<LegalHold> getHolds(Connection sd, int oId, String groupIdent, boolean includeReleased, String tz) throws SQLException {
		ArrayList<LegalHold> list = new ArrayList<>();
		String sql = "select h.id, h.group_survey_ident, h.table_name, h.thread, h.reason, h.placed_by, "
				+ "to_char(timezone(?, h.placed_at), 'YYYY-MM-DD HH24:MI:SS') as placed_at, h.released_by, "
				+ "to_char(timezone(?, h.released_at), 'YYYY-MM-DD HH24:MI:SS') as released_at, h.release_reason, "
				+ "(select display_name from survey s where s.ident = h.group_survey_ident limit 1) as survey_name "
				+ "from legal_hold h "
				+ "where h.o_id = ? "
				+ (groupIdent != null ? "and h.group_survey_ident = ? " : "")
				+ (includeReleased ? "" : "and h.released_at is null ")
				+ "order by h.released_at is not null, h.placed_at desc";
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			int idx = 1;
			pstmt.setString(idx++, tz);
			pstmt.setString(idx++, tz);
			pstmt.setInt(idx++, oId);
			if(groupIdent != null) {
				pstmt.setString(idx++, groupIdent);
			}
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				LegalHold h = new LegalHold();
				h.id = rs.getInt("id");
				h.groupSurveyIdent = rs.getString("group_survey_ident");
				h.tableName = rs.getString("table_name");
				h.thread = rs.getString("thread");
				h.reason = rs.getString("reason");
				h.placedBy = rs.getString("placed_by");
				h.placedAt = rs.getString("placed_at");
				h.releasedBy = rs.getString("released_by");
				h.releasedAt = rs.getString("released_at");
				h.releaseReason = rs.getString("release_reason");
				h.bundleName = rs.getString("survey_name");
				list.add(h);
			}
		}
		return list;
	}

	/*
	 * Whether a survey's bundle is held, and which of its cases are
	 */
	public LegalHoldStatus getStatus(Connection sd, int sId) throws SQLException {
		LegalHoldStatus status = new LegalHoldStatus();
		String groupIdent = GeneralUtilityMethods.getGroupSurveyIdent(sd, sId);
		try (PreparedStatement pstmt = sd.prepareStatement("select thread from legal_hold "
				+ "where group_survey_ident = ? and released_at is null")) {
			pstmt.setString(1, groupIdent);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				String thread = rs.getString(1);
				if(thread == null) {
					status.bundle = true;
				} else if(!status.threads.contains(thread)) {
					status.threads.add(thread);
				}
			}
		}
		return status;
	}

	/*
	 * The bundles of an organisation with a current hold, on the bundle or on a case of it
	 */
	public ArrayList<String> getHeldBundles(Connection sd, int oId) throws SQLException {
		ArrayList<String> list = new ArrayList<>();
		try (PreparedStatement pstmt = sd.prepareStatement("select distinct group_survey_ident from legal_hold "
				+ "where o_id = ? and released_at is null")) {
			pstmt.setInt(1, oId);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				list.add(rs.getString(1));
			}
		}
		return list;
	}

	/*
	 * Place a hold on a bundle
	 */
	public int placeBundle(Connection sd, int oId, int sId, String reason, String user) throws Exception {
		checkSurveyOrg(sd, oId, sId);
		checkReason(reason);
		String groupIdent = GeneralUtilityMethods.getGroupSurveyIdent(sd, sId);
		if(getStatus(sd, sId).bundle) {
			throw new ApplicationException(localisation.getString("lh_already"));
		}
		int id = insert(sd, oId, groupIdent, null, null, reason, user);
		new LogManager().writeLog(sd, sId, user, LogManager.LEGAL_HOLD, "Legal hold " + id + " placed on the bundle", 0, null);
		return id;
	}

	/*
	 * Place a hold on one case, identified by any version of its record
	 */
	public int placeCase(Connection sd, Connection cResults, int oId, int sId, String instanceId, String reason, String user) throws Exception {
		checkSurveyOrg(sd, oId, sId);
		checkReason(reason);
		String groupIdent = GeneralUtilityMethods.getGroupSurveyIdent(sd, sId);
		String tableName = GeneralUtilityMethods.getMainResultsTableSurveyIdent(sd, cResults, groupIdent);
		String thread = tableName == null ? null : GeneralUtilityMethods.getThread(cResults, tableName, instanceId);
		if(thread == null) {
			throw new ApplicationException(localisation.getString("rec_na"));
		}
		if(getStatus(sd, sId).threads.contains(thread)) {
			throw new ApplicationException(localisation.getString("lh_already"));
		}
		int id = insert(sd, oId, groupIdent, tableName, thread, reason, user);
		writeCaseEvent(sd, cResults, HOLD_PLACED, user, tableName, thread, reason, groupIdent);
		new LogManager().writeLog(sd, sId, user, LogManager.LEGAL_HOLD, "Legal hold " + id + " placed on a case", 0, null);
		return id;
	}

	/*
	 * Release a hold
	 */
	public void release(Connection sd, Connection cResults, int oId, int id, String reason, String user) throws Exception {

		String groupIdent = null;
		String tableName = null;
		String thread = null;
		try (PreparedStatement pstmt = sd.prepareStatement("select group_survey_ident, table_name, thread from legal_hold "
				+ "where id = ? and o_id = ? and released_at is null")) {
			pstmt.setInt(1, id);
			pstmt.setInt(2, oId);
			ResultSet rs = pstmt.executeQuery();
			if(!rs.next()) {
				throw new ApplicationException(localisation.getString("lh_none"));
			}
			groupIdent = rs.getString(1);
			tableName = rs.getString(2);
			thread = rs.getString(3);
		}
		try (PreparedStatement pstmt = sd.prepareStatement("update legal_hold set released_by = ?, released_at = now(), "
				+ "release_reason = ? where id = ? and released_at is null")) {
			pstmt.setString(1, user);
			pstmt.setString(2, reason);
			pstmt.setInt(3, id);
			pstmt.executeUpdate();
		}
		if(thread != null) {
			writeCaseEvent(sd, cResults, HOLD_RELEASED, user, tableName, thread, reason, groupIdent);
		}
		int sId = GeneralUtilityMethods.getSurveyIdFromIdentOrId(sd, groupIdent);
		new LogManager().writeLog(sd, sId, user, LogManager.LEGAL_HOLD, "Legal hold " + id + " released", 0, null);
	}

	/*
	 * Refuse to erase a survey, or delete its results, when its bundle or a case in its tables is held
	 */
	public void checkSurvey(Connection sd, int sId, Collection<String> tables) throws SQLException, ApplicationException {
		LegalHoldStatus status = getStatus(sd, sId);
		if(status.bundle) {
			throw new ApplicationException(localisation.getString("lh_held"));
		}
		if(!status.threads.isEmpty() && tables != null && !tables.isEmpty()) {
			try (PreparedStatement pstmt = sd.prepareStatement("select count(*) from legal_hold "
					+ "where released_at is null and table_name = any(?)")) {
				pstmt.setArray(1, sd.createArrayOf("text", tables.toArray()));
				ResultSet rs = pstmt.executeQuery();
				if(rs.next() && rs.getInt(1) > 0) {
					throw new ApplicationException(localisation.getString("lh_held"));
				}
			}
		}
	}

	/*
	 * Refuse to redact cases that are held
	 */
	public void checkCases(Connection sd, int sId, Collection<String> threads) throws SQLException, ApplicationException {
		LegalHoldStatus status = getStatus(sd, sId);
		if(status.bundle) {
			throw new ApplicationException(localisation.getString("lh_held"));
		}
		if(threads != null) {
			for(String t : threads) {
				if(status.threads.contains(t)) {
					throw new ApplicationException(localisation.getString("lh_held"));
				}
			}
		}
	}

	private int insert(Connection sd, int oId, String groupIdent, String tableName, String thread, String reason, String user) throws SQLException {
		try (PreparedStatement pstmt = sd.prepareStatement("insert into legal_hold "
				+ "(o_id, group_survey_ident, table_name, thread, reason, placed_by, placed_at) "
				+ "values (?, ?, ?, ?, ?, ?, now()) returning id")) {
			pstmt.setInt(1, oId);
			pstmt.setString(2, groupIdent);
			pstmt.setString(3, tableName);
			pstmt.setString(4, thread);
			pstmt.setString(5, reason);
			pstmt.setString(6, user);
			ResultSet rs = pstmt.executeQuery();
			return rs.next() ? rs.getInt(1) : 0;
		}
	}

	/*
	 * The hold shows in the case's history, with its reason
	 */
	private void writeCaseEvent(Connection sd, Connection cResults, String event, String user, String tableName,
			String thread, String reason, String groupIdent) {
		try {
			String instanceId = null;
			if(GeneralUtilityMethods.tableExists(cResults, tableName)) {
				try (PreparedStatement pstmt = cResults.prepareStatement("select instanceid from " + tableName
						+ " where _thread = ? order by _bad, prikey desc limit 1")) {
					pstmt.setString(1, thread);
					ResultSet rs = pstmt.executeQuery();
					if(rs.next()) {
						instanceId = rs.getString(1);
					}
				}
			}
			if(instanceId != null) {
				RecordEventManager rem = new RecordEventManager();
				rem.writeEvent(sd, cResults, event, RecordEventManager.STATUS_SUCCESS, user, tableName, instanceId,
						null, null, null, null, reason, 0, groupIdent, 0, 0);
			}
		} catch (Exception e) {
			log.log(java.util.logging.Level.SEVERE, "Legal hold event", e);
		}
	}

	private void checkSurveyOrg(Connection sd, int oId, int sId) throws SQLException, ApplicationException {
		if(GeneralUtilityMethods.getOrganisationIdForSurvey(sd, sId) != oId) {
			throw new ApplicationException(localisation.getString("rec_na"));
		}
	}

	private void checkReason(String reason) throws ApplicationException {
		if(reason == null || reason.trim().isEmpty()) {
			throw new ApplicationException(localisation.getString("lh_reason"));
		}
	}
}
