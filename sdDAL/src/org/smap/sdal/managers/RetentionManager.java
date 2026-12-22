package org.smap.sdal.managers;

import java.io.File;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.ResourceBundle;
import java.util.Set;
import java.util.logging.Level;
import java.util.logging.Logger;

import javax.xml.parsers.DocumentBuilder;

import org.smap.notifications.interfaces.S3AttachmentUpload;
import org.smap.sdal.Utilities.AttachmentStore;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.model.AuditErasure;
import org.smap.sdal.model.CMS;
import org.smap.sdal.model.CaseManagementSettings;
import org.smap.sdal.model.LegalHoldStatus;
import org.smap.sdal.model.RetentionStatus;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;

import com.google.gson.Gson;

/*
 * Retention of a bundle's records
 *
 * A bundle can keep its cases for a number of months after they close, or, without case statuses, after their last
 * submission.  Then they are disposed of automatically: deleted, with their files and submissions, or anonymised,
 * which redacts their answers flagged as personal data.  Either way their history keeps the fact and loses the
 * content, and the disposal is recorded in the audit of erased data.  Nothing under legal hold is disposed of.
 */
public class RetentionManager {

	private static Logger log = Logger.getLogger(RetentionManager.class.getName());

	public static final String SYSTEM_USER = "retention";
	private static final int BATCH = 500;					// Cases of a bundle disposed of in one run
	private static final long LOCK_KEY = 72619043L;		// Only one server process disposes at a time

	private ResourceBundle localisation;
	private Gson gson = new Gson();

	public RetentionManager(ResourceBundle l) {
		localisation = l != null ? l : ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources");
	}

	/*
	 * A bundle's retention, with the cases due as of now.  months and action, when given, are a setting
	 * being considered rather than the one saved, so the effect of a change can be shown before it is saved.
	 */
	public RetentionStatus getStatus(Connection sd, Connection cResults, int sId, Integer months, String action,
			String tz) throws Exception {

		RetentionStatus status = new RetentionStatus();
		String groupIdent = GeneralUtilityMethods.getGroupSurveyIdent(sd, sId);
		CaseManagementSettings settings = getSettings(sd, groupIdent);
		status.months = months != null ? months : settings.getRetentionMonths();
		status.action = action != null ? (CaseManagementSettings.RETAIN_ANONYMISE.equals(action)
				? CaseManagementSettings.RETAIN_ANONYMISE : CaseManagementSettings.RETAIN_DELETE) : settings.getRetentionAction();
		status.caseStatus = settings.hasCaseStatus();

		LegalHoldStatus holds = new LegalHoldManager(localisation).getStatus(sd, sId);
		status.bundleHeld = holds.bundle;
		status.heldCases = holds.threads.size();
		status.piiQuestions = countPii(sd, groupIdent);

		if(status.months > 0 && status.caseStatus) {
			String table = mainTable(sd, cResults, groupIdent);
			if(table != null) {
				Set<String> skip = new HashSet<>(holds.threads);
				skip.addAll(disposedThreads(sd, groupIdent));
				Timestamp now = new Timestamp(System.currentTimeMillis());
				Timestamp soon = new Timestamp(now.getTime() + 30L * 24 * 3600 * 1000);
				status.dueNow = status.bundleHeld ? 0 : countDue(cResults, table, settings.hasCaseStatus(), status.months, now, skip);
				status.dueSoon = status.bundleHeld ? 0 : countDue(cResults, table, settings.hasCaseStatus(), status.months, soon, skip);
			}
		}

		try (PreparedStatement pstmt = sd.prepareStatement("select to_char(timezone(?, erased_at), 'YYYY-MM-DD HH24:MI'), how, "
				+ "cases, records "
				+ "from audit_erasure where group_survey_ident = ? and how = any(?) and completed_at is not null "
				+ "order by erased_at desc limit 1")) {
			pstmt.setString(1, tz == null ? "UTC" : tz);
			pstmt.setString(2, groupIdent);
			pstmt.setArray(3, sd.createArrayOf("text", new String[] {AuditManager.DISPOSE_DELETE, AuditManager.DISPOSE_ANONYMISE}));
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				status.lastDisposedAt = rs.getString(1);
				status.lastAction = AuditManager.DISPOSE_ANONYMISE.equals(rs.getString(2))
						? CaseManagementSettings.RETAIN_ANONYMISE : CaseManagementSettings.RETAIN_DELETE;
				status.lastCases = rs.getInt(3);
			}
		}
		try (PreparedStatement pstmt = sd.prepareStatement("select count(*) from retention_disposed where group_survey_ident = ?")) {
			pstmt.setString(1, groupIdent);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				status.disposedTotal = rs.getInt(1);
			}
		}
		return status;
	}

	/*
	 * Dispose of the cases that are due in every bundle with a retention period
	 * Run by the batch job.  Returns the number of cases disposed of.
	 */
	public int disposeAll(Connection sd, Connection cResults, String basePath) {

		int total = 0;
		boolean locked = false;
		try {
			try (PreparedStatement pstmt = sd.prepareStatement("select pg_try_advisory_lock(?)")) {
				pstmt.setLong(1, LOCK_KEY);
				ResultSet rs = pstmt.executeQuery();
				locked = rs.next() && rs.getBoolean(1);
			}
			if(!locked) {
				return 0;		// Another process is disposing
			}

			ArrayList<String> bundles = new ArrayList<>();
			try (PreparedStatement pstmt = sd.prepareStatement("select group_survey_ident, settings from cms_setting "
					+ "where settings is not null and settings like '%retentionMonths%'")) {
				ResultSet rs = pstmt.executeQuery();
				while(rs.next()) {
					try {
						CaseManagementSettings s = gson.fromJson(rs.getString(2), CaseManagementSettings.class);
						if(s != null && s.getRetentionMonths() > 0) {
							bundles.add(rs.getString(1));
						}
					} catch (Exception e) {
						log.log(Level.SEVERE, "Retention settings of " + rs.getString(1), e);
					}
				}
			}

			Timestamp now = new Timestamp(System.currentTimeMillis());
			for(String groupIdent : bundles) {
				try {
					total += dispose(sd, cResults, groupIdent, now, SYSTEM_USER, basePath);
				} catch (Exception e) {
					log.log(Level.SEVERE, "Retention of bundle " + groupIdent, e);
				}
			}
		} catch (Exception e) {
			log.log(Level.SEVERE, "Retention", e);
		} finally {
			if(locked) {
				try (PreparedStatement pstmt = sd.prepareStatement("select pg_advisory_unlock(?)")) {
					pstmt.setLong(1, LOCK_KEY);
					pstmt.executeQuery();
				} catch (Exception e) {
					log.log(Level.SEVERE, "Retention unlock", e);
				}
			}
		}
		return total;
	}

	/*
	 * Dispose of the cases of one bundle that are due as of the given time
	 * Returns the number of cases disposed of
	 */
	public int dispose(Connection sd, Connection cResults, String groupIdent, Timestamp asOf, String user,
			String basePath) throws Exception {

		CaseManagementSettings settings = getSettings(sd, groupIdent);
		int months = settings.getRetentionMonths();
		if(months <= 0 || !settings.hasCaseStatus()) {
			return 0;		// Retention is for cases, a bundle without a closed status keeps its records
		}
		int sId = GeneralUtilityMethods.getSurveyIdFromIdentOrId(sd, groupIdent);
		if(sId <= 0) {
			return 0;
		}
		LegalHoldStatus holds = new LegalHoldManager(localisation).getStatus(sd, sId);
		if(holds.bundle) {
			return 0;
		}
		String table = mainTable(sd, cResults, groupIdent);
		if(table == null) {
			return 0;
		}
		Set<String> skip = new HashSet<>(holds.threads);
		skip.addAll(disposedThreads(sd, groupIdent));
		ArrayList<String> threads = dueThreads(cResults, table, settings.hasCaseStatus(), months, asOf, skip, BATCH);
		if(threads.isEmpty()) {
			return 0;
		}

		int oId = GeneralUtilityMethods.getOrganisationIdForSurvey(sd, sId);
		String reason = localisation.getString("rt_reason").replace("%s1", String.valueOf(months));
		String action = settings.getRetentionAction();
		AuditErasure e;
		if(CaseManagementSettings.RETAIN_ANONYMISE.equals(action)) {
			e = anonymise(sd, cResults, oId, sId, table, threads, user, reason, basePath);
		} else {
			e = delete(sd, cResults, sId, groupIdent, table, threads, user, reason, basePath);
		}

		try (PreparedStatement pstmt = sd.prepareStatement("insert into retention_disposed "
				+ "(o_id, group_survey_ident, thread, action, erasure_id, disposed_at) values (?, ?, ?, ?, ?, now())")) {
			for(String t : threads) {
				pstmt.setInt(1, oId);
				pstmt.setString(2, groupIdent);
				pstmt.setString(3, t);
				pstmt.setString(4, action);
				pstmt.setInt(5, e == null ? 0 : e.id);
				pstmt.addBatch();
			}
			pstmt.executeBatch();
		}

		new LogManager().writeLog(sd, sId, user, LogManager.RETENTION,
				"Retention: " + threads.size() + " cases " + (CaseManagementSettings.RETAIN_ANONYMISE.equals(action) ? "anonymised" : "deleted"),
				0, null);
		return threads.size();
	}

	/*
	 * Delete the cases: every version of their records and the records of their sub forms, the files of their
	 * answers, their submissions, and the content of their history
	 */
	private AuditErasure delete(Connection sd, Connection cResults, int sId, String groupIdent, String mainTable,
			ArrayList<String> threads, String user, String reason, String basePath) throws Exception {

		// The bundle's tables, the tables of each one's sub forms, and the columns that hold files
		Map<Integer, String> formTable = new HashMap<>();
		Map<Integer, Integer> formParent = new HashMap<>();
		try (PreparedStatement pstmt = sd.prepareStatement("select f.f_id, f.table_name, f.parentform from form f "
				+ "join survey s on s.s_id = f.s_id "
				+ "where coalesce(s.group_survey_ident, s.ident) = ?")) {
			pstmt.setString(1, groupIdent);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				formTable.put(rs.getInt(1), rs.getString(2));
				formParent.put(rs.getInt(1), rs.getInt(3));
			}
		}
		Map<String, Set<String>> children = new HashMap<>();
		for(Map.Entry<Integer, Integer> f : formParent.entrySet()) {
			String parent = formTable.get(f.getValue());
			String child = formTable.get(f.getKey());
			if(f.getValue() > 0 && parent != null && child != null && !child.equals(parent)) {
				children.computeIfAbsent(parent, k -> new LinkedHashSet<>()).add(child);
			}
		}
		Map<String, Set<String>> mediaCols = new HashMap<>();
		try (PreparedStatement pstmt = sd.prepareStatement("select f.table_name, q.column_name, q.qtype from question q "
				+ "join form f on f.f_id = q.f_id "
				+ "join survey s on s.s_id = f.s_id "
				+ "where coalesce(s.group_survey_ident, s.ident) = ? and q.column_name is not null")) {
			pstmt.setString(1, groupIdent);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				if(GeneralUtilityMethods.isAttachmentType(rs.getString(3))) {
					mediaCols.computeIfAbsent(rs.getString(1), k -> new LinkedHashSet<>()).add(rs.getString(2));
				}
			}
		}

		// The records to delete, table by table, and the files they refer to
		Set<String> files = new LinkedHashSet<>();
		Set<String> instanceIds = new LinkedHashSet<>();
		Map<String, ArrayList<Integer>> rows = new LinkedHashMap<>();
		String threadCol = GeneralUtilityMethods.hasColumn(cResults, mainTable, "_thread") ? "coalesce(_thread, instanceid)" : "instanceid";
		ArrayList<Integer> mainKeys = readRows(cResults, mainTable, threadCol + " = any(?)",
				cResults.createArrayOf("text", threads.toArray()), mediaCols.get(mainTable), files, instanceIds);
		rows.put(mainTable, mainKeys);

		Deque<Object[]> queue = new ArrayDeque<>();
		for(String c : children.getOrDefault(mainTable, new HashSet<>())) {
			queue.add(new Object[] {c, mainKeys});
		}
		Set<String> visited = new HashSet<>();
		while(!queue.isEmpty()) {
			Object[] q = queue.poll();
			String table = (String) q[0];
			@SuppressWarnings("unchecked")
			ArrayList<Integer> parents = (ArrayList<Integer>) q[1];
			if(parents.isEmpty() || !visited.add(table) || !SurveyManager.isValidTableName(table)
					|| !GeneralUtilityMethods.tableExists(cResults, table)) {
				continue;
			}
			ArrayList<Integer> keys = readRows(cResults, table, "parkey = any(?)",
					cResults.createArrayOf("integer", parents.toArray()), mediaCols.get(table), files, null);
			rows.put(table, keys);
			for(String c : children.getOrDefault(table, new HashSet<>())) {
				queue.add(new Object[] {c, keys});
			}
		}

		// The audit, then the content of the history, before the records go
		AuditManager am = new AuditManager();
		AuditErasure e = am.start(sd, AuditManager.DISPOSE_DELETE, user, sId, reason);
		files.addAll(am.eraseCases(sd, cResults, e, mainTable, threads));

		boolean autoCommit = cResults.getAutoCommit();
		try {
			cResults.setAutoCommit(false);
			List<String> tables = new ArrayList<>(rows.keySet());
			for(int i = tables.size() - 1; i >= 0; i--) {		// Sub forms first
				String table = tables.get(i);
				ArrayList<Integer> keys = rows.get(table);
				if(keys.isEmpty() || !SurveyManager.isValidTableName(table)) {
					continue;
				}
				try (PreparedStatement pstmt = cResults.prepareStatement("delete from " + table + " where prikey = any(?)")) {
					pstmt.setArray(1, cResults.createArrayOf("integer", keys.toArray()));
					e.records += pstmt.executeUpdate();
				}
				if(!e.tables.contains(table)) {
					e.tables.add(table);
				}
			}
			cResults.commit();
		} catch (Exception ex) {
			try { cResults.rollback(); } catch (Exception r) {}
			throw ex;
		} finally {
			try { cResults.setAutoCommit(autoCommit); } catch (Exception r) {}
		}

		for(String f : files) {
			AttachmentStore.delete(basePath, f);
		}
		deleteSubmissions(sd, basePath, instanceIds);
		am.complete(sd, e);
		return e;
	}

	/*
	 * Anonymise the cases: their answers flagged as personal data, every version, as a redaction does
	 */
	private AuditErasure anonymise(Connection sd, Connection cResults, int oId, int sId, String mainTable,
			ArrayList<String> threads, String user, String reason, String basePath) throws Exception {

		String threadCol = GeneralUtilityMethods.hasColumn(cResults, mainTable, "_thread") ? "coalesce(_thread, instanceid)" : "instanceid";
		ArrayList<String> targets = new ArrayList<>();
		try (PreparedStatement pstmt = cResults.prepareStatement("select prikey from " + mainTable
				+ " where " + threadCol + " = any(?)")) {
			pstmt.setArray(1, cResults.createArrayOf("text", threads.toArray()));
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				targets.add(mainTable + ":" + rs.getInt(1));
			}
		}
		RTBFManager rtbf = new RTBFManager();
		int records = rtbf.process(sd, cResults, user, oId, targets, basePath, false);

		AuditManager am = new AuditManager();
		AuditErasure e = am.start(sd, AuditManager.DISPOSE_ANONYMISE, user, sId, reason);
		e.tables.add(mainTable);
		e.records = records;
		e.cases = threads.size();
		e.events = rtbf.getEventsRedacted();
		am.complete(sd, e);
		return e;
	}

	/*
	 * The keys of the rows of a table that match, and the files and instance ids they hold
	 */
	private ArrayList<Integer> readRows(Connection cResults, String table, String where, java.sql.Array param,
			Collection<String> mediaCols, Set<String> files, Set<String> instanceIds) throws SQLException {

		ArrayList<Integer> keys = new ArrayList<>();
		ArrayList<String> cols = new ArrayList<>();
		if(mediaCols != null) {
			for(String c : mediaCols) {
				if(GeneralUtilityMethods.isValidQuestionName(c) && GeneralUtilityMethods.hasColumn(cResults, table, c)) {
					cols.add(c);
				}
			}
		}
		boolean hasInstance = instanceIds != null && GeneralUtilityMethods.hasColumn(cResults, table, "instanceid");
		StringBuilder sql = new StringBuilder("select prikey");
		if(hasInstance) {
			sql.append(", instanceid");
		}
		for(String c : cols) {
			sql.append(", ").append(c);
		}
		sql.append(" from ").append(table).append(" where ").append(where);
		try (PreparedStatement pstmt = cResults.prepareStatement(sql.toString())) {
			pstmt.setArray(1, param);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				keys.add(rs.getInt(1));
				int idx = 2;
				if(hasInstance) {
					String id = rs.getString(idx++);
					if(id != null) {
						instanceIds.add(id);
					}
				}
				for(int i = 0; i < cols.size(); i++) {
					String v = rs.getString(idx++);
					if(v != null && v.trim().length() > 0) {
						files.add(v);
					}
				}
			}
		}
		return keys;
	}

	/*
	 * The submissions of the records: the file as received, the files sent with it and its audit file
	 * The upload is kept, marked disposed, so a restore of the survey does not bring the record back
	 */
	private void deleteSubmissions(Connection sd, String basePath, Set<String> instanceIds) throws SQLException {

		if(instanceIds.isEmpty()) {
			return;
		}
		String uploadRoot = basePath + "/uploadedSurveys/";
		ArrayList<Integer> ueIds = new ArrayList<>();
		try (PreparedStatement pstmt = sd.prepareStatement("select ue_id, file_path, audit_file_path from upload_event "
				+ "where instanceid = any(?) and status <> 'disposed'")) {
			pstmt.setArray(1, sd.createArrayOf("text", instanceIds.toArray()));
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				ueIds.add(rs.getInt(1));
				String filePath = rs.getString(2);
				String auditPath = rs.getString(3);
				if(filePath != null && filePath.startsWith(uploadRoot) && !filePath.contains("..")) {
					String rel = filePath.substring(basePath.length() + 1);
					String relDir = rel.substring(0, rel.lastIndexOf('/') + 1);
					try {
						for(String name : submittedFiles(basePath, filePath)) {
							AttachmentStore.deletePath(basePath, relDir + name);
						}
					} catch (Exception e) {
						log.log(Level.SEVERE, "Files of submission " + filePath, e);
					}
					AttachmentStore.deletePath(basePath, rel);
					File dir = new File(filePath).getParentFile();
					if(dir != null) {
						dir.delete();		// Only removed if nothing else is in it
					}
				}
				if(auditPath != null && auditPath.startsWith(uploadRoot) && !auditPath.contains("..")) {
					AttachmentStore.deletePath(basePath, auditPath.substring(basePath.length() + 1));
				}
			}
		}
		if(!ueIds.isEmpty()) {
			try (PreparedStatement pstmt = sd.prepareStatement("update upload_event set status = 'disposed' where ue_id = any(?)")) {
				pstmt.setArray(1, sd.createArrayOf("integer", ueIds.toArray()));
				pstmt.executeUpdate();
			}
		}
	}

	/*
	 * The names of the files sent with a submission, which are the values of its answers that name a file
	 */
	private ArrayList<String> submittedFiles(String basePath, String filePath) throws Exception {
		ArrayList<String> names = new ArrayList<>();
		File f = new File(filePath);
		if(!f.exists() && !S3AttachmentUpload.getToFile(basePath, filePath, f)) {
			return names;
		}
		DocumentBuilder b = GeneralUtilityMethods.getDocumentBuilderFactory().newDocumentBuilder();
		Document doc = b.parse(f);
		NodeList all = doc.getElementsByTagName("*");
		for(int i = 0; i < all.getLength(); i++) {
			Element e = (Element) all.item(i);
			if(e.getElementsByTagName("*").getLength() == 0) {
				String v = e.getTextContent();
				if(v != null) {
					v = v.trim();
					if(v.length() > 0 && v.length() < 256 && v.indexOf('.') > 0 && !v.contains("/")
							&& !v.contains("\\") && !v.contains(" ")) {
						names.add(v);
					}
				}
			}
		}
		return names;
	}

	/*
	 * The cases of a table that are due, oldest first
	 */
	private ArrayList<String> dueThreads(Connection cResults, String table, boolean caseStatus, int months,
			Timestamp asOf, Set<String> skip, int limit) throws SQLException {
		ArrayList<String> list = new ArrayList<>();
		String sql = dueSql(cResults, table, caseStatus, "t");
		if(sql == null) {
			return list;
		}
		sql += " order by up limit ?";
		try (PreparedStatement pstmt = cResults.prepareStatement(sql)) {
			pstmt.setTimestamp(1, asOf);
			pstmt.setInt(2, months);
			pstmt.setArray(3, cResults.createArrayOf("text", skip.toArray()));
			pstmt.setInt(4, limit);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				list.add(rs.getString(1));
			}
		}
		return list;
	}

	private int countDue(Connection cResults, String table, boolean caseStatus, int months, Timestamp asOf,
			Set<String> skip) throws SQLException {
		String sql = dueSql(cResults, table, caseStatus, "count(*)");
		if(sql == null) {
			return 0;
		}
		try (PreparedStatement pstmt = cResults.prepareStatement(sql)) {
			pstmt.setTimestamp(1, asOf);
			pstmt.setInt(2, months);
			pstmt.setArray(3, cResults.createArrayOf("text", skip.toArray()));
			ResultSet rs = pstmt.executeQuery();
			return rs.next() ? rs.getInt(1) : 0;
		}
	}

	/*
	 * A case is due when its record was closed before the cut off, or for a bundle without case statuses when its
	 * last submission was.  A record that was deleted is due from its last submission.
	 */
	private String dueSql(Connection cResults, String table, boolean caseStatus, String select) throws SQLException {
		if(!SurveyManager.isValidTableName(table) || !GeneralUtilityMethods.hasColumn(cResults, table, "_upload_time")) {
			return null;
		}
		boolean hasClosed = GeneralUtilityMethods.hasColumn(cResults, table, "_case_closed");
		if(caseStatus && !hasClosed) {
			return null;
		}
		String thread = GeneralUtilityMethods.hasColumn(cResults, table, "_thread") ? "coalesce(_thread, instanceid)" : "instanceid";
		String due = caseStatus
				? "((cur and closed < cutoff) or (not cur and up < cutoff))"
				: "up < cutoff";
		return "select " + select + " from ("
				+ "select " + thread + " as t, bool_or(not _bad) as cur, "
				+ (hasClosed ? "max(_case_closed) filter (where not _bad)" : "null::timestamptz") + " as closed, "
				+ "max(_upload_time) as up "
				+ "from " + table + " group by 1) x, "
				+ "(select ?::timestamptz - make_interval(months => ?) as cutoff) c "
				+ "where t is not null and " + due + " and not (t = any(?))";
	}

	private CaseManagementSettings getSettings(Connection sd, String groupIdent) throws SQLException {
		CMS cms = new CaseManager(localisation).getCaseManagementSettings(sd, groupIdent);
		return cms != null && cms.settings != null ? cms.settings : new CaseManagementSettings();
	}

	private String mainTable(Connection sd, Connection cResults, String groupIdent) throws SQLException {
		String table = GeneralUtilityMethods.getMainResultsTableSurveyIdent(sd, cResults, groupIdent);
		return table != null && SurveyManager.isValidTableName(table) && GeneralUtilityMethods.tableExists(cResults, table)
				? table : null;
	}

	private Set<String> disposedThreads(Connection sd, String groupIdent) throws SQLException {
		Set<String> threads = new HashSet<>();
		try (PreparedStatement pstmt = sd.prepareStatement("select thread from retention_disposed where group_survey_ident = ?")) {
			pstmt.setString(1, groupIdent);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				threads.add(rs.getString(1));
			}
		}
		return threads;
	}

	private int countPii(Connection sd, String groupIdent) throws SQLException {
		try (PreparedStatement pstmt = sd.prepareStatement("select count(*) from question q "
				+ "join form f on f.f_id = q.f_id "
				+ "join survey s on s.s_id = f.s_id "
				+ "where coalesce(s.group_survey_ident, s.ident) = ? and q.pii is not null and q.pii != '' "
				+ "and not q.soft_deleted and not s.deleted")) {
			pstmt.setString(1, groupIdent);
			ResultSet rs = pstmt.executeQuery();
			return rs.next() ? rs.getInt(1) : 0;
		}
	}
}
