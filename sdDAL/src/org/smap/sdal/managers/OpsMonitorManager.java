package org.smap.sdal.managers;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.ResourceBundle;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Level;
import java.util.logging.Logger;

import java.io.OutputStream;

import org.apache.poi.ss.usermodel.Cell;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.streaming.SXSSFWorkbook;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.model.CMS;
import org.smap.sdal.model.CaseManagementSettings;
import org.smap.sdal.model.CaseCount;
import org.smap.sdal.model.OpsAlert;
import org.smap.sdal.model.OpsCase;
import org.smap.sdal.model.OpsField;
import org.smap.sdal.model.OpsSettings;
import org.smap.sdal.model.User;
import org.smap.sdal.model.OpsBacklogPoint;
import org.smap.sdal.model.OpsItem;
import org.smap.sdal.model.OpsKpi;
import org.smap.sdal.model.OpsOverview;
import org.smap.sdal.model.OpsTrendPoint;
import org.smap.sdal.model.OpsBundle;
import org.smap.sdal.model.OpsUnit;
import org.smap.sdal.model.OpsUnitDetail;
import org.smap.sdal.model.OpsWorkload;

/*
 * Builds the senior-manager Operations Overview (L0).
 *
 * Aggregates workload, trends, overdue / stale work and per-unit (role) performance
 * across an organisation, reusing existing tables only.  See
 * docs/manager-reporting-solution.md (Part C) for the design.
 */
public class OpsMonitorManager {

	private static Logger log = Logger.getLogger(OpsMonitorManager.class.getName());

	ResourceBundle localisation;

	// Defaults (B.0.1) - overridden per organisation by ops_settings (see loadSettings)
	private static final int DEFAULT_TREND_DAYS = 30;
	private static final int DEFAULT_STALE_DAYS = 14;
	private static final double DEFAULT_RAG_AMBER = 10.0;
	private static final double DEFAULT_RAG_RED = 25.0;
	private static final int ALERT_LIST_LIMIT = 20;

	// Effective per-org settings, loaded at the start of each build (defaults until then)
	private int trendDays = DEFAULT_TREND_DAYS;
	private int staleDays = DEFAULT_STALE_DAYS;
	private double ragAmber = DEFAULT_RAG_AMBER;
	private double ragRed = DEFAULT_RAG_RED;

	// Request context for RBAC. A security manager (SECURITY group) sees all surveys;
	// everyone else is restricted to bundles they have unfiltered role access to.
	private String requestingUser;
	private boolean securityManager;
	private ArrayList<Integer> projectIds;		// Projects the requesting user is in; null for the org digest (no user)

	private String staleInterval() {
		return staleDays + " days";
	}

	/*
	 * Load per-org settings and the RBAC context for the requesting user.
	 * fullAccess (or a null user, e.g. the scheduled digest) grants security-manager access.
	 */
	private void loadContext(Connection sd, int oId, String user, boolean fullAccess) {
		loadSettings(sd, oId);
		requestingUser = user;
		projectIds = user == null ? null : getUserProjects(sd, oId, user);
		if(fullAccess || user == null) {
			securityManager = true;
		} else {
			try {
				securityManager = GeneralUtilityMethods.hasSecurityGroup(sd, user, Authorise.SECURITY_ID);
			} catch (Exception e) {
				securityManager = false;
			}
		}
	}

	/*
	 * The projects in the organisation the user is a member of.  Everybody, security managers too, only sees
	 * the work of their own projects.  On an error the list is empty, so nothing is shown.
	 */
	private ArrayList<Integer> getUserProjects(Connection sd, int oId, String user) {
		ArrayList<Integer> ids = new ArrayList<>();
		try (PreparedStatement pstmt = sd.prepareStatement("select up.p_id from user_project up "
				+ "join users u on u.id = up.u_id join project p on p.id = up.p_id "
				+ "where u.ident = ? and p.o_id = ?")) {
			pstmt.setString(1, user);
			pstmt.setInt(2, oId);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				ids.add(rs.getInt(1));
			}
		} catch (Exception e) {
			log.log(Level.SEVERE, "Ops: getting projects for " + user, e);
		}
		return ids;
	}

	/*
	 * SQL fragment restricting a project id column to the user's projects.  Inlines the ids, which are
	 * integers read from the database, so it adds no parameter.  "" when there is no user (org digest).
	 */
	private String projectSql(String pIdCol) {
		if(projectIds == null) {
			return "";
		}
		StringBuilder b = new StringBuilder(" and ").append(pIdCol).append(" in (");
		if(projectIds.isEmpty()) {
			b.append("-1");
		}
		for(int i = 0; i < projectIds.size(); i++) {
			if(i > 0) b.append(",");
			b.append(projectIds.get(i).intValue());
		}
		return b.append(") ").toString();
	}

	/*
	 * SQL fragment restricting a group-survey-ident column to bundles the requesting user
	 * may see: not protected by enabled roles, or the user holds a matching role that has
	 * no row filter. Adds one '?' (the user ident) to the statement when applied.
	 * Returns "" for a security manager (no restriction).
	 */
	private String bundleRbacSql(String col) {
		if(securityManager) {
			return "";
		}
		return " and ( not exists (select 1 from survey_role sr where (sr.survey_ident = " + col
				+ " or sr.group_survey_ident = " + col + ") and sr.enabled) "
				+ "or exists (select 1 from survey_role sr2, user_role ur2, users u2 "
				+ "where (sr2.survey_ident = " + col + " or sr2.group_survey_ident = " + col + ") and sr2.enabled "
				+ "and sr2.r_id = ur2.r_id and ur2.u_id = u2.id and u2.ident = ? "
				+ "and (sr2.row_filter is null or sr2.row_filter = '')) ) ";
	}

	/*
	 * True if the requesting user may see the given bundle (security manager, or unfiltered role access).
	 */
	private boolean isBundleAccessible(Connection sd, String groupSurveyIdent) throws SQLException {
		if(projectIds != null) {
			try (PreparedStatement p = sd.prepareStatement("select 1 from survey s where s.group_survey_ident = ? "
					+ "and not s.deleted" + projectSql("s.p_id") + "limit 1")) {
				p.setString(1, groupSurveyIdent);
				if(!p.executeQuery().next()) {
					return false;
				}
			}
		}
		if(securityManager) {
			return true;
		}
		String sql = "select ( not exists (select 1 from survey_role sr where (sr.survey_ident = ? or sr.group_survey_ident = ?) and sr.enabled) "
				+ "or exists (select 1 from survey_role sr2, user_role ur2, users u2 "
				+ "where (sr2.survey_ident = ? or sr2.group_survey_ident = ?) and sr2.enabled "
				+ "and sr2.r_id = ur2.r_id and ur2.u_id = u2.id and u2.ident = ? "
				+ "and (sr2.row_filter is null or sr2.row_filter = ''))) as ok";
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setString(1, groupSurveyIdent);
			pstmt.setString(2, groupSurveyIdent);
			pstmt.setString(3, groupSurveyIdent);
			pstmt.setString(4, groupSurveyIdent);
			pstmt.setString(5, requestingUser);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				return rs.getBoolean("ok");
			}
		} finally {
			try { if(pstmt != null) pstmt.close(); } catch(Exception e) {}
		}
		return false;
	}

	/*
	 * SQL fragment restricting a role id column to roles the requesting user is a member of.
	 * Adds one '?' (user ident). Returns "" for a security manager (all roles visible).
	 */
	private String roleMembershipSql(String roleIdCol) {
		if(securityManager) {
			return "";
		}
		return " and " + roleIdCol + " in (select ur_m.r_id from user_role ur_m "
				+ "join users u_m on u_m.id = ur_m.u_id where u_m.ident = ?) ";
	}

	/*
	 * True if the requesting user is a member of the named role (or a security manager).
	 */
	private boolean isRoleMember(Connection sd, int oId, String role) throws SQLException {
		if(securityManager) {
			return true;
		}
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement("select 1 from role r join user_role ur on ur.r_id = r.id "
					+ "join users u on u.id = ur.u_id where r.o_id = ? and r.name = ? and u.ident = ? limit 1");
			pstmt.setInt(1, oId);
			pstmt.setString(2, role);
			pstmt.setString(3, requestingUser);
			return pstmt.executeQuery().next();
		} finally {
			try { if(pstmt != null) pstmt.close(); } catch(Exception e) {}
		}
	}

	/*
	 * Survey-level RBAC on a survey-ident column (e.g. tasks.survey_ident): not role-protected,
	 * or the user has a matching role with no row filter. Adds one '?' (user ident). "" for security manager.
	 */
	private String surveyIdentRbacSql(String identCol) {
		if(securityManager) {
			return "";
		}
		return " and ( " + identCol + " is null "
				+ "or not exists (select 1 from survey_role sr where sr.survey_ident = " + identCol + " and sr.enabled) "
				+ "or exists (select 1 from survey_role sr2, user_role ur2, users u2 "
				+ "where sr2.survey_ident = " + identCol + " and sr2.enabled and sr2.r_id = ur2.r_id and ur2.u_id = u2.id "
				+ "and u2.ident = ? and (sr2.row_filter is null or sr2.row_filter = '')) ) ";
	}

	/*
	 * Survey-level RBAC on a survey-id column (e.g. upload_event.s_id). Adds one '?' (user ident).
	 */
	private String surveyIdRbacSql(String sIdCol) {
		if(securityManager) {
			return "";
		}
		return " and ( " + sIdCol + " is null "
				+ "or not exists (select 1 from survey sv, survey_role sr where sv.s_id = " + sIdCol
				+ " and sr.survey_ident = sv.ident and sr.enabled) "
				+ "or exists (select 1 from survey sv2, survey_role sr2, user_role ur2, users u2 "
				+ "where sv2.s_id = " + sIdCol + " and sr2.survey_ident = sv2.ident and sr2.enabled "
				+ "and sr2.r_id = ur2.r_id and ur2.u_id = u2.id and u2.ident = ? and (sr2.row_filter is null or sr2.row_filter = '')) ) ";
	}

	// Per-org cache so reloads / polling do not re-scan results tables
	private static final long CACHE_TTL_MS = 60_000;
	private static class Cached {
		long builtAt;
		String json;		// the serialised OpsOverview
	}
	// Cache keys include the user ident so an RBAC-filtered view is never served to another user
	private static final ConcurrentHashMap<String, Cached> cache = new ConcurrentHashMap<>();
	private static final ConcurrentHashMap<String, Cached> unitCache = new ConcurrentHashMap<>();

	private static final int ATRISK_LIMIT = 100;

	// Result tables we have already ensured have the case-monitoring indexes (per process)
	private static final java.util.Set<String> indexedTables =
			java.util.Collections.synchronizedSet(new java.util.HashSet<String>());

	public OpsMonitorManager(ResourceBundle l) {
		localisation = l;
	}

	/*
	 * Return a cached serialised overview if it is still fresh, else null.
	 */
	public String getCachedOverview(int oId, String user) {
		Cached c = cache.get(oId + ":" + user);
		if(c != null && (System.currentTimeMillis() - c.builtAt) < CACHE_TTL_MS) {
			return c.json;
		}
		return null;
	}

	public void putCachedOverview(int oId, String user, String json) {
		Cached c = new Cached();
		c.builtAt = System.currentTimeMillis();
		c.json = json;
		cache.put(oId + ":" + user, c);
	}

	public String getCachedUnit(int oId, String role, String user) {
		Cached c = unitCache.get(oId + ":" + role + ":" + user);
		if(c != null && (System.currentTimeMillis() - c.builtAt) < CACHE_TTL_MS) {
			return c.json;
		}
		return null;
	}

	public void putCachedUnit(int oId, String role, String user, String json) {
		Cached c = new Cached();
		c.builtAt = System.currentTimeMillis();
		c.json = json;
		unitCache.put(oId + ":" + role + ":" + user, c);
	}

	/*
	 * Build the complete overview for an organisation.
	 */
	public OpsOverview getOverview(Connection sd, Connection cResults, int oId, String user, String tz) throws SQLException {

		loadContext(sd, oId, user, false);

		OpsOverview ov = new OpsOverview();
		ov.generatedAt = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss").format(new Date());

		// 1. Case figures (open / stale / unassigned) and backlog trend, summed over the org's case bundles
		ArrayList<String> bundles = getCaseBundles(sd, oId);
		int openCases = 0;
		int staleCases = 0;
		ov.unassignedCases = 0;
		int[][] trend = new int[trendDays + 1][2];		// [day][0]=opened [day][1]=closed
		String[] trendDayLabels = new String[trendDays + 1];

		CaseManager cm = new CaseManager(localisation);
		for(String groupSurveyIdent : bundles) {
			try {
				int[] counts = getCaseCounts(sd, cResults, groupSurveyIdent);
				openCases += counts[0];
				staleCases += counts[1];
				ov.unassignedCases += counts[2];

				// Per-bundle breakdown (alternative to the per-unit rollup)
				if(counts[0] > 0 || counts[1] > 0 || counts[2] > 0) {
					// Bundle (topic) name is held in cms_setting.settings; fall back to the
					// group survey display name, then the raw ident.
					String bName = null;
					try {
						CMS cms = cm.getCaseManagementSettings(sd, groupSurveyIdent);
						if(cms != null && cms.settings != null && cms.settings.name != null
								&& cms.settings.name.trim().length() > 0) {
							bName = cms.settings.name;
						}
					} catch (Exception e) {
						// fall back below
					}
					if(bName == null) {
						bName = GeneralUtilityMethods.getSurveyNameFromIdent(sd, groupSurveyIdent);
					}
					OpsBundle b = new OpsBundle(bName != null ? bName : groupSurveyIdent);
					b.bundleIdent = groupSurveyIdent;
					b.openCases = counts[0];
					b.stale = counts[1];
					b.unassigned = counts[2];
					b.rag = counts[1] > 0 ? "red" : (counts[2] > 0 ? "amber" : "none");
					ov.bundles.add(b);
				}

				ArrayList<CaseCount> cc = cm.getOpenClosed(sd, cResults, groupSurveyIdent, "day", trendDays, "day", tz);
				for(int i = 0; i < cc.size() && i <= trendDays; i++) {
					trendDayLabels[i] = cc.get(i).day;
					trend[i][0] += cc.get(i).opened;
					trend[i][1] += cc.get(i).closed;
				}
			} catch (Exception e) {
				// One problem bundle should not break the whole overview
				log.log(Level.WARNING, "Ops overview: skipping bundle " + groupSurveyIdent + ": " + e.getMessage());
			}
		}

		// Build the cumulative backlog series.
		// Seed the running total with the opening balance - cases already open before the
		// trend window started - so the series ends at the current open-case count rather
		// than at zero plus only the activity seen inside the window.
		int windowNet = 0;
		for(int i = 0; i <= trendDays; i++) {
			if(trendDayLabels[i] == null) {
				continue;
			}
			windowNet += (trend[i][0] - trend[i][1]);
		}
		int net = openCases - windowNet;	// opening balance (open cases at start of window)
		for(int i = 0; i <= trendDays; i++) {
			if(trendDayLabels[i] == null) {
				continue;
			}
			net += (trend[i][0] - trend[i][1]);
			ov.backlog.add(new OpsBacklogPoint(trendDayLabels[i], trend[i][0], trend[i][1], net));
		}

		// 2. Task totals (org level)
		int[] taskTotals = getTaskTotals(sd, oId);	// [0]=inProgress [1]=overdue [2]=stale
		int staleItems = staleCases + taskTotals[2];

		// 3. Open alerts (case-management alerts whose case is still open)
		AlertSummary alertSummary = getOpenAlertSummary(sd, cResults, oId, ALERT_LIST_LIMIT);
		int openAlertCount = alertSummary.count;
		ov.alerts = alertSummary.list;
		boolean anyHighAlert = false;
		for(OpsAlert al : ov.alerts) {
			if(al.priority == 1) { anyHighAlert = true; break; }
		}

		// 4. Submissions (30 day trend, value = last 7 days)
		ArrayList<OpsTrendPoint> subsTrend = getSubmissionsTrend(sd, oId);
		long subs7 = 0;
		int from = Math.max(0, subsTrend.size() - 7);
		for(int i = from; i < subsTrend.size(); i++) {
			subs7 += subsTrend.get(i).value;
		}

		// 5. KPI tiles
		ov.kpis.add(new OpsKpi("open_cases", localise("ops_open_cases", "Open cases"), openCases, "none"));
		OpsKpi unassignedKpi = new OpsKpi("unassigned_cases", localise("ops_unassigned", "Unassigned cases"),
				ov.unassignedCases, ov.unassignedCases > 0 ? "amber" : "green");
		ov.kpis.add(unassignedKpi);
		ov.kpis.add(new OpsKpi("tasks_in_progress", localise("ops_tasks_in_progress", "Tasks in progress"),
				taskTotals[0], "none"));
		ov.kpis.add(new OpsKpi("tasks_overdue", localise("ops_tasks_overdue", "Tasks overdue"),
				taskTotals[1], taskTotals[1] > 0 ? "red" : "green"));
		ov.kpis.add(new OpsKpi("stale_items", localise("ops_stale_items", "Stale items"),
				staleItems, staleItems > 0 ? "red" : "green"));
		OpsKpi alertKpi = new OpsKpi("open_alerts", localise("ops_open_alerts", "Open alerts"),
				openAlertCount, openAlertCount == 0 ? "green" : (anyHighAlert ? "red" : "amber"));
		ov.kpis.add(alertKpi);
		OpsKpi subsKpi = new OpsKpi("submissions_7d", localise("ops_submissions_7d", "Submissions (7 days)"),
				subs7, "none");
		subsKpi.trend = subsTrend;
		ov.kpis.add(subsKpi);

		// 6. Per-unit (role) rollup - only roles that own open work (incl. a "No unit" row)
		Map<String, long[]> ownerCases = getOwnerCases(sd, cResults, oId);
		ov.units = getUnits(sd, cResults, oId, ownerCases);
		ov.people = getPeople(sd, oId, ownerCases);

		// Unassigned reconciliation row so the unit table accounts for the open-cases total
		if(ov.unassignedCases > 0) {
			OpsUnit ua = new OpsUnit(localise("ops_unit_unassigned", "Unassigned"));
			ua.openCases = ov.unassignedCases;
			ua.aggregate = true;
			ua.itemType = "unassigned";
			ua.rag = "none";
			ov.units.add(ua);
		}

		return ov;
	}

	/*
	 * Distinct case bundles (group survey idents) that belong to the organisation.
	 */
	private ArrayList<String> getCaseBundles(Connection sd, int oId) throws SQLException {
		ArrayList<String> bundles = new ArrayList<>();
		// cms_setting is shared between case-management config (settings populated) and
		// record key/duplicate policy (KeyManager - settings null). Only rows with case
		// settings are real bundles; without this filter, key-only surveys would be counted
		// as bundles and every open record on them would inflate the open-case totals.
		// Settings with no status question are a bundle whose case management was turned off.
		String sql = "select cs.group_survey_ident, cs.settings "		// group_survey_ident is unique
				+ "from cms_setting cs "
				+ "where cs.group_survey_ident is not null "
				+ "and cs.settings is not null "
				+ "and exists (select 1 from survey s, project p "
				+ "  where s.group_survey_ident = cs.group_survey_ident "
				+ "  and s.p_id = p.id and p.o_id = ? and not s.deleted" + projectSql("s.p_id") + ")"
				+ bundleRbacSql("cs.group_survey_ident");
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setInt(1, oId);
			if(!securityManager) {
				pstmt.setString(2, requestingUser);
			}
			ResultSet rs = pstmt.executeQuery();
			Gson gson = new Gson();
			while(rs.next()) {
				CaseManagementSettings settings = null;
				try {
					settings = gson.fromJson(rs.getString(2), CaseManagementSettings.class);
				} catch (Exception e) {
					log.log(Level.SEVERE, "Case settings for " + rs.getString(1), e);
				}
				if(settings != null && settings.statusQuestion != null
						&& settings.statusQuestion.trim().length() > 0) {
					bundles.add(rs.getString(1));
				}
			}
		} finally {
			try { if(pstmt != null) pstmt.close(); } catch(Exception e) {}
		}
		return bundles;
	}

	/*
	 * Open / stale / unassigned open-case counts for one bundle from its results table.
	 * Returns [open, stale, unassigned].
	 */
	private int[] getCaseCounts(Connection sd, Connection cResults, String groupSurveyIdent) throws SQLException {
		int[] counts = new int[3];
		String table = GeneralUtilityMethods.getMainResultsTableSurveyIdent(sd, cResults, groupSurveyIdent);
		if(table == null) {
			return counts;
		}
		GeneralUtilityMethods.ensureTableCurrent(cResults, table, true);
		ensureCaseIndexes(cResults, table);

		String sql = "select "
				+ "count(*) filter (where _case_closed is null and not _bad) as open_count, "
				+ "count(*) filter (where _case_closed is null and not _bad and _thread_created < now() - ?::interval) as stale_count, "
				+ "count(*) filter (where _case_closed is null and not _bad and (_assigned is null or _assigned = '')) as unassigned_count "
				+ "from " + table;
		PreparedStatement pstmt = null;
		try {
			pstmt = cResults.prepareStatement(sql);
			pstmt.setString(1, staleInterval());
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				counts[0] = rs.getInt("open_count");
				counts[1] = rs.getInt("stale_count");
				counts[2] = rs.getInt("unassigned_count");
			}
		} finally {
			try { if(pstmt != null) pstmt.close(); } catch(Exception e) {}
		}
		return counts;
	}

	/*
	 * Org-level task totals. Returns [inProgress, overdue, stale].
	 */
	private int[] getTaskTotals(Connection sd, int oId) throws SQLException {
		int[] totals = new int[3];
		String sql = "select "
				+ "count(*) filter (where a.status in ('unsent','accepted')) as in_progress, "
				+ "count(*) filter (where a.status in ('unsent','accepted') and t.schedule_finish is not null and t.schedule_finish < now()) as overdue, "
				+ "count(*) filter (where a.status in ('unsent','accepted') and t.created_at < now() - ?::interval) as stale_tasks "
				+ "from assignments a "
				+ "join tasks t on t.id = a.task_id and not t.deleted "
				+ "join project p on p.id = t.p_id and p.o_id = ?"
				+ projectSql("t.p_id")
				+ surveyIdentRbacSql("t.survey_ident");
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setString(1, staleInterval());
			pstmt.setInt(2, oId);
			if(!securityManager) {
				pstmt.setString(3, requestingUser);
			}
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				totals[0] = rs.getInt("in_progress");
				totals[1] = rs.getInt("overdue");
				totals[2] = rs.getInt("stale_tasks");
			}
		} finally {
			try { if(pstmt != null) pstmt.close(); } catch(Exception e) {}
		}
		return totals;
	}

	// Open alerts = case-management alerts (cms_alert) that have fired (case_alert_triggered)
	// for a case that is still open. cms_alert lives in the SD db, case_alert_triggered and the
	// results tables in the results db, so the two are combined per bundle in Java.
	private static class AlertSummary {
		int count;								// total open alerts (uncapped)
		ArrayList<OpsAlert> list = new ArrayList<>();	// up to listLimit, newest-fired first
	}

	private AlertSummary getOpenAlertSummary(Connection sd, Connection cResults, int oId, int listLimit) throws SQLException {
		AlertSummary out = new AlertSummary();
		for(String gsi : getCaseBundles(sd, oId)) {
			try {
				String table = GeneralUtilityMethods.getMainResultsTableSurveyIdent(sd, cResults, gsi);
				if(table == null) {
					continue;
				}
				Map<Integer, String> alertNames = getAlertNames(sd, gsi);
				if(alertNames.isEmpty()) {
					continue;	// no alert rules defined for this bundle
				}
				GeneralUtilityMethods.ensureTableCurrent(cResults, table, true);
				ensureCaseIndexes(cResults, table);
				String bundleName = getSurveyDisplayName(sd, gsi);

				// Drive from case_alert_triggered (small, esp. once closed-case guards are pruned)
				// and confirm the case is still open via the join.
				String sql = "select cat.a_id, cat.thread, t.instanceid, t.instancename, t._hrk, t._assigned, "
						+ "extract(epoch from (now() - cat.alert_sent)) as since "
						+ "from case_alert_triggered cat "
						+ "join " + table + " t on t._thread = cat.thread "
						+ "where cat.table_name = ? and not t._bad and t._case_closed is null "
						+ "order by cat.alert_sent desc";
				PreparedStatement pstmt = null;
				try {
					pstmt = cResults.prepareStatement(sql);
					pstmt.setString(1, table);
					ResultSet rs = pstmt.executeQuery();
					while(rs.next()) {
						String name = alertNames.get(rs.getInt("a_id"));
						if(name == null) {
							continue;	// alert rule deleted since it fired
						}
						out.count++;
						if(out.list.size() < listLimit) {
							out.list.add(new OpsAlert(0, alertMessage(name, rs), 2, bundleName,
									(long) rs.getDouble("since"), caseLink(gsi, rs.getString("instanceid"))));
						}
					}
				} finally {
					try { if(pstmt != null) pstmt.close(); } catch(Exception e) {}
				}
			} catch (Exception e) {
				log.log(Level.WARNING, "Ops alerts: skipping bundle " + gsi + ": " + e.getMessage());
			}
		}
		return out;
	}

	// a_id -> alert (rule) name for a bundle, from cms_alert (SD db)
	private Map<Integer, String> getAlertNames(Connection sd, String groupSurveyIdent) throws SQLException {
		Map<Integer, String> names = new HashMap<>();
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement("select id, name from cms_alert where group_survey_ident = ?");
			pstmt.setString(1, groupSurveyIdent);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				names.put(rs.getInt("id"), rs.getString("name"));
			}
		} finally {
			try { if(pstmt != null) pstmt.close(); } catch(Exception e) {}
		}
		return names;
	}

	// "<alert name> - <case label>", where the case label is the instance name or HRK if present
	private String alertMessage(String alertName, ResultSet rs) throws SQLException {
		String inst = rs.getString("instancename");
		String hrk = rs.getString("_hrk");
		String caseLabel = (inst != null && inst.trim().length() > 0) ? inst
				: (hrk != null && hrk.trim().length() > 0 ? hrk : null);
		return caseLabel != null ? (alertName + " - " + caseLabel) : alertName;
	}

	private ArrayList<OpsTrendPoint> getSubmissionsTrend(Connection sd, int oId) throws SQLException {
		ArrayList<OpsTrendPoint> trend = new ArrayList<>();
		String sql = "with days as (select generate_series("
				+ "date_trunc('day', now()) - '" + trendDays + " day'::interval, "
				+ "date_trunc('day', now()), '1 day'::interval) as day) "
				+ "select to_char(days.day, 'YYYY-MM-DD') as day, count(ue.ue_id) as cnt "
				+ "from days left join upload_event ue "
				+ "on date_trunc('day', ue.upload_time) = days.day "
				+ "and ue.o_id = ? and ue.status = 'success' and not ue.incomplete "
				+ projectSql("ue.p_id")
				+ surveyIdRbacSql("ue.s_id")
				+ "group by 1 order by 1 asc";
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setInt(1, oId);
			if(!securityManager) {
				pstmt.setString(2, requestingUser);
			}
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				trend.add(new OpsTrendPoint(rs.getString("day"), rs.getLong("cnt")));
			}
		} finally {
			try { if(pstmt != null) pstmt.close(); } catch(Exception e) {}
		}
		return trend;
	}

	/*
	 * Per-unit (role) workload. Open cases come from the results tables (same population as the
	 * KPI - excludes closed/bad), attributed to roles via each owner's user_role; tasks come from
	 * assignments. An owner in several roles contributes to each. Owners in no role roll up into a
	 * synthetic "No unit" row. Only roles that currently own open work are returned.
	 */
	/*
	 * Open cases in the accessible bundles, grouped by their owners (the _assigned list).  For each list of
	 * owners: [0] the number of open cases, [1] the age in seconds of the oldest.
	 */
	private Map<String, long[]> getOwnerCases(Connection sd, Connection cResults, int oId) throws SQLException {
		Map<String, long[]> ownerCases = new HashMap<>();
		for(String gsi : getCaseBundles(sd, oId)) {
			try {
				String table = GeneralUtilityMethods.getMainResultsTableSurveyIdent(sd, cResults, gsi);
				if(table == null) {
					continue;
				}
				GeneralUtilityMethods.ensureTableCurrent(cResults, table, true);
				ensureCaseIndexes(cResults, table);
				try (PreparedStatement p = cResults.prepareStatement("select _assigned, count(*) as cnt, "
						+ "coalesce(extract(epoch from (now() - min(_thread_created))), 0) as oldest from " + table
						+ " where not _bad and _case_closed is null and _assigned is not null and _assigned <> '' "
						+ "group by _assigned")) {
					ResultSet rs = p.executeQuery();
					while(rs.next()) {
						long[] v = ownerCases.computeIfAbsent(rs.getString("_assigned"), k -> new long[2]);
						v[0] += rs.getLong("cnt");
						v[1] = Math.max(v[1], (long) rs.getDouble("oldest"));
					}
				}
			} catch (Exception e) {
				log.log(Level.WARNING, "Ops units: skipping bundle " + gsi + ": " + e.getMessage());
			}
		}
		return ownerCases;
	}

	/*
	 * Owner ident -> roles held, for the organisation
	 */
	private Map<String, ArrayList<String>> getOwnerRoles(Connection sd, int oId) throws SQLException {
		Map<String, ArrayList<String>> ownerRoles = new HashMap<>();
		try (PreparedStatement pstmt = sd.prepareStatement("select u.ident, r.name from users u "
				+ "join user_role ur on ur.u_id = u.id join role r on r.id = ur.r_id where u.o_id = ?")) {
			pstmt.setInt(1, oId);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				ownerRoles.computeIfAbsent(rs.getString("ident"), k -> new ArrayList<>()).add(rs.getString("name"));
			}
		}
		return ownerRoles;
	}

	/*
	 * True if the viewer may see a person's own figures: a security manager, or somebody who shares a role with them
	 */
	private boolean canSeePerson(java.util.Set<String> viewerRoles, ArrayList<String> personRoles) {
		if(viewerRoles == null) {
			return true;
		}
		if(personRoles != null) {
			for(String r : personRoles) {
				if(viewerRoles.contains(r)) {
					return true;
				}
			}
		}
		return false;
	}

	/*
	 * Open work by person: the cases they are an owner of and their open tasks.  Only people with open work are
	 * returned, most overdue first.  A case with several owners counts once for each of them.  A viewer who is not a
	 * security manager only sees people who share one of their roles.
	 */
	private ArrayList<OpsWorkload> getPeople(Connection sd, int oId, Map<String, long[]> ownerCases) throws SQLException {

		Map<String, OpsWorkload> people = new HashMap<>();
		Map<String, Long> oldest = new HashMap<>();

		for(Map.Entry<String, long[]> e : ownerCases.entrySet()) {
			for(String owner : GeneralUtilityMethods.splitAssigned(e.getKey())) {
				people.computeIfAbsent(owner, OpsWorkload::new).openCases += (int) e.getValue()[0];
				oldest.merge(owner, e.getValue()[1], Math::max);
			}
		}

		String sql = "select u.ident, "
				+ "count(*) as open_tasks, "
				+ "count(*) filter (where t.schedule_finish is not null and t.schedule_finish < now()) as overdue, "
				+ "coalesce(extract(epoch from (now() - min(t.created_at))), 0) as oldest "
				+ "from assignments a "
				+ "join tasks t on t.id = a.task_id and not t.deleted "
				+ "join project p on p.id = t.p_id and p.o_id = ? "
				+ "join users u on u.id = a.assignee "
				+ "where a.status in ('unsent','accepted') "
				+ projectSql("t.p_id")
				+ surveyIdentRbacSql("t.survey_ident")
				+ "group by u.ident";
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setInt(1, oId);
			if(!securityManager) {
				pstmt.setString(2, requestingUser);
			}
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				String ident = rs.getString("ident");
				OpsWorkload w = people.computeIfAbsent(ident, OpsWorkload::new);
				w.openTasks = rs.getInt("open_tasks");
				w.overdue = rs.getInt("overdue");
				oldest.merge(ident, (long) rs.getDouble("oldest"), Math::max);
			}
		}

		Map<String, ArrayList<String>> ownerRoles = getOwnerRoles(sd, oId);
		java.util.Set<String> viewerRoles = securityManager ? null : getViewerRoleNames(sd, oId);
		Map<String, String> names = new HashMap<>();
		try (PreparedStatement pstmt = sd.prepareStatement("select ident, name from users where o_id = ?")) {
			pstmt.setInt(1, oId);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				names.put(rs.getString(1), rs.getString(2));
			}
		}

		ArrayList<OpsWorkload> out = new ArrayList<>();
		for(OpsWorkload w : people.values()) {
			if(!canSeePerson(viewerRoles, ownerRoles.get(w.ident))) {
				continue;
			}
			w.name = names.get(w.ident);
			if(w.name == null || w.name.trim().isEmpty()) {
				w.name = w.ident;
			}
			if(w.openTasks > 0) {
				w.overduePct = (w.overdue * 100.0) / w.openTasks;
			}
			w.rag = ragForPct(w.overduePct);
			w.oldestDays = oldest.getOrDefault(w.ident, 0L) / 86400;
			out.add(w);
		}
		out.sort((x, y) -> {
			if(x.overdue != y.overdue) return y.overdue - x.overdue;
			int wx = x.openCases + x.openTasks, wy = y.openCases + y.openTasks;
			if(wx != wy) return wy - wx;
			return x.name.compareToIgnoreCase(y.name);
		});
		return out;
	}

	private ArrayList<OpsUnit> getUnits(Connection sd, Connection cResults, int oId, Map<String, long[]> ownerCases) throws SQLException {

		Map<String, OpsUnit> units = new LinkedHashMap<>();

		// 1. Open-case counts per owner list, from the results tables (accessible bundles only)
		Map<String, Integer> ownerCounts = new HashMap<>();
		for(Map.Entry<String, long[]> e : ownerCases.entrySet()) {
			ownerCounts.put(e.getKey(), (int) e.getValue()[0]);
		}

		// 2. Owner ident -> roles held (org)
		Map<String, ArrayList<String>> ownerRoles = getOwnerRoles(sd, oId);
		PreparedStatement pstmt = null;

		// 3. Roles the viewer may see (non security manager only)
		java.util.Set<String> viewerRoles = securityManager ? null : getViewerRoleNames(sd, oId);

		// 4. Attribute owner case counts to roles; owners in no role -> "No unit"
		//    ownerCounts is keyed by _assigned, which lists every owner of a case.  A case counts once in each
		//    unit any of its owners is in, so a team of two in the same unit is one case for that unit.
		int noUnit = 0;
		for(Map.Entry<String, Integer> e : ownerCounts.entrySet()) {
			java.util.Set<String> roles = new java.util.LinkedHashSet<>();
			for(String owner : GeneralUtilityMethods.splitAssigned(e.getKey())) {
				ArrayList<String> r = ownerRoles.get(owner);
				if(r != null) roles.addAll(r);
			}
			if(roles.isEmpty()) {
				noUnit += e.getValue();
			} else {
				for(String role : roles) {
					if(viewerRoles != null && !viewerRoles.contains(role)) {
						continue;	// hide roles the viewer is not in
					}
					units.computeIfAbsent(role, OpsUnit::new).openCases += e.getValue();
				}
			}
		}

		// 5. Open / overdue tasks by role (restricted to the viewer's roles unless security manager)
		String taskSql = "select r.name as role, "
				+ "count(*) filter (where a.status in ('unsent','accepted')) as open_tasks, "
				+ "count(*) filter (where a.status in ('unsent','accepted') and t.schedule_finish is not null and t.schedule_finish < now()) as overdue "
				+ "from assignments a "
				+ "join tasks t on t.id = a.task_id and not t.deleted "
				+ "join project p on p.id = t.p_id and p.o_id = ? " + projectSql("t.p_id")
				+ "join users u on u.id = a.assignee "
				+ "join user_role ur on ur.u_id = u.id "
				+ "join role r on r.id = ur.r_id "
				+ "where true "
				+ roleMembershipSql("r.id")
				+ "group by r.name";
		pstmt = null;
		try {
			pstmt = sd.prepareStatement(taskSql);
			int tIdx = 1;
			pstmt.setInt(tIdx++, oId);
			if(!securityManager) {
				pstmt.setString(tIdx++, requestingUser);	// roleMembershipSql
			}
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				OpsUnit unit = units.computeIfAbsent(rs.getString("role"), OpsUnit::new);
				unit.openTasks = rs.getInt("open_tasks");
				unit.overdue = rs.getInt("overdue");
			}
		} finally {
			try { if(pstmt != null) pstmt.close(); } catch(Exception e) {}
		}

		// 6. Build output (hide idle roles)
		ArrayList<OpsUnit> out = new ArrayList<>();
		for(OpsUnit unit : units.values()) {
			if(unit.openCases == 0 && unit.openTasks == 0) {
				continue;
			}
			if(unit.openTasks > 0) {
				unit.overduePct = (unit.overdue * 100.0) / unit.openTasks;
			}
			unit.rag = ragForPct(unit.overduePct);
			out.add(unit);
		}

		// 7. No-unit reconciliation row (owners in no role)
		if(noUnit > 0) {
			OpsUnit nu = new OpsUnit(localise("ops_unit_none", "No unit"));
			nu.openCases = noUnit;
			nu.aggregate = true;
			nu.itemType = "no_unit";
			nu.rag = "none";
			out.add(nu);
		}

		return out;
	}

	private java.util.Set<String> getViewerRoleNames(Connection sd, int oId) throws SQLException {
		java.util.Set<String> names = new java.util.HashSet<>();
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement("select r.name from role r join user_role ur on ur.r_id = r.id "
					+ "join users u on u.id = ur.u_id where r.o_id = ? and u.ident = ?");
			pstmt.setInt(1, oId);
			pstmt.setString(2, requestingUser);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				names.add(rs.getString(1));
			}
		} finally {
			try { if(pstmt != null) pstmt.close(); } catch(Exception e) {}
		}
		return names;
	}

	// ---------------------------------------------------------------------------
	// Operations Summary XLSX (scheduled email digest - Phase 4)
	// ---------------------------------------------------------------------------

	/*
	 * Write the org Operations Summary as an XLSX workbook (Summary, Units, People, At-risk, Alerts).
	 * Reuses getOverview + getItems. Used by the periodic notification digest.
	 */
	public void writeSummaryXlsx(Connection sd, Connection cResults, int oId, OutputStream out) throws Exception {

		// Background digest has no browser tz, so bucket the backlog by the org's timezone.
		String tz = GeneralUtilityMethods.getOrganisationTZ(sd, oId);
		OpsOverview ov = getOverview(sd, cResults, oId, null, tz);		// digest: org-level report, full access
		ArrayList<OpsItem> items = getItems(sd, cResults, oId, "all", null);

		SXSSFWorkbook wb = new SXSSFWorkbook(10);
		try {
			// Summary (KPIs)
			Sheet summary = wb.createSheet(localise("ops_xls_summary", "Summary"));
			int r = 0;
			Row gen = summary.createRow(r++);
			setCell(gen, 0, localise("ops_generated", "Updated"));
			setCell(gen, 1, ov.generatedAt);
			r++;
			Row sh = summary.createRow(r++);
			setCell(sh, 0, localise("ops_item", "Item"));
			setCell(sh, 1, localise("ops_xls_value", "Value"));
			setCell(sh, 2, localise("ops_xls_status", "Status"));
			for(OpsKpi k : ov.kpis) {
				Row row = summary.createRow(r++);
				setCell(row, 0, k.label);
				setCell(row, 1, k.value);
				setCell(row, 2, k.rag);
			}

			// Units
			Sheet units = wb.createSheet(localise("ops_units", "Units (roles)"));
			r = 0;
			Row uh = units.createRow(r++);
			setCell(uh, 0, localise("ops_role", "Role"));
			setCell(uh, 1, localise("ops_open_cases", "Open cases"));
			setCell(uh, 2, localise("ops_open_tasks", "Open tasks"));
			setCell(uh, 3, localise("ops_tasks_overdue", "Overdue"));
			setCell(uh, 4, localise("ops_overdue_pct", "Overdue %"));
			setCell(uh, 5, localise("ops_xls_status", "Status"));
			for(OpsUnit u : ov.units) {
				Row row = units.createRow(r++);
				setCell(row, 0, u.role);
				setCell(row, 1, u.openCases);
				setCell(row, 2, u.openTasks);
				setCell(row, 3, u.overdue);
				setCell(row, 4, Math.round(u.overduePct));
				setCell(row, 5, u.rag);
			}

			// People: each person's open work, for a weekly review by prosecutor or officer
			Sheet people = wb.createSheet(localise("ops_people", "People"));
			r = 0;
			Row ph = people.createRow(r++);
			setCell(ph, 0, localise("ops_person", "Person"));
			setCell(ph, 1, localise("c_name", "Name"));
			setCell(ph, 2, localise("ops_open_cases", "Open cases"));
			setCell(ph, 3, localise("ops_open_tasks", "Open tasks"));
			setCell(ph, 4, localise("ops_tasks_overdue", "Overdue"));
			setCell(ph, 5, localise("ops_overdue_pct", "Overdue %"));
			setCell(ph, 6, localise("ops_oldest_days", "Oldest (days)"));
			setCell(ph, 7, localise("ops_xls_status", "Status"));
			if(ov.people != null) {
				for(OpsWorkload w : ov.people) {
					Row row = people.createRow(r++);
					setCell(row, 0, w.ident);
					setCell(row, 1, w.name);
					setCell(row, 2, w.openCases);
					setCell(row, 3, w.openTasks);
					setCell(row, 4, w.overdue);
					setCell(row, 5, Math.round(w.overduePct));
					setCell(row, 6, w.oldestDays);
					setCell(row, 7, w.rag);
				}
			}

			// At-risk
			Sheet atRisk = wb.createSheet(localise("ops_at_risk", "At-risk items"));
			r = 0;
			Row ah = atRisk.createRow(r++);
			setCell(ah, 0, localise("ops_xls_type", "Type"));
			setCell(ah, 1, localise("ops_item", "Item"));
			setCell(ah, 2, localise("ops_xls_bundle", "Bundle"));
			setCell(ah, 3, localise("ops_assignee", "Assignee"));
			setCell(ah, 4, localise("ops_age_days", "Age (days)"));
			setCell(ah, 5, localise("ops_xls_status", "Status"));
			for(OpsItem it : items) {
				Row row = atRisk.createRow(r++);
				setCell(row, 0, it.type);
				setCell(row, 1, it.title);
				setCell(row, 2, it.bundle);
				setCell(row, 3, it.assignee);
				setCell(row, 4, it.ageDays);
				setCell(row, 5, it.status);
			}

			// Alerts
			Sheet alerts = wb.createSheet(localise("ops_alerts", "Open alerts"));
			r = 0;
			Row alh = alerts.createRow(r++);
			setCell(alh, 0, localise("ops_xls_priority", "Priority"));
			setCell(alh, 1, localise("ops_xls_message", "Message"));
			setCell(alh, 2, localise("ops_xls_bundle", "Bundle"));
			setCell(alh, 3, localise("ops_age_days", "Age (days)"));
			for(OpsAlert al : ov.alerts) {
				Row row = alerts.createRow(r++);
				setCell(row, 0, al.priority);
				setCell(row, 1, al.message);
				setCell(row, 2, al.bundle);
				setCell(row, 3, al.sinceSeconds / 86400);
			}

			wb.write(out);
		} finally {
			try { wb.dispose(); } catch (Exception e) {}
			try { wb.close(); } catch (Exception e) {}
		}
	}

	private void setCell(Row row, int col, String value) {
		Cell c = row.createCell(col);
		c.setCellValue(value == null ? "" : value);
	}

	private void setCell(Row row, int col, long value) {
		Cell c = row.createCell(col);
		c.setCellValue(value);
	}

	// ---------------------------------------------------------------------------
	// Org settings
	// ---------------------------------------------------------------------------

	private void loadSettings(Connection sd, int oId) {
		OpsSettings s = getSettings(sd, oId);
		trendDays = s.trendDays > 0 ? s.trendDays : DEFAULT_TREND_DAYS;
		staleDays = s.staleIntervalDays > 0 ? s.staleIntervalDays : DEFAULT_STALE_DAYS;
		ragAmber = s.ragAmberPct;
		ragRed = s.ragRedPct;
	}

	public OpsSettings getSettings(Connection sd, int oId) {
		OpsSettings s = new OpsSettings();
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement("select settings from ops_settings where o_id = ?");
			pstmt.setInt(1, oId);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				String j = rs.getString(1);
				if(j != null) {
					OpsSettings parsed = new Gson().fromJson(j, OpsSettings.class);
					if(parsed != null) {
						s = parsed;
					}
				}
			}
		} catch (Exception e) {
			log.log(Level.WARNING, "Ops settings read failed: " + e.getMessage());
		} finally {
			try { if(pstmt != null) pstmt.close(); } catch(Exception e) {}
		}
		return s;
	}

	public void saveSettings(Connection sd, int oId, OpsSettings s, String user) throws SQLException {
		String json = new GsonBuilder().disableHtmlEscaping().create().toJson(s);
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement("insert into ops_settings (o_id, settings, changed_by, changed_ts) "
					+ "values (?, ?::jsonb, ?, now()) "
					+ "on conflict (o_id) do update set settings = excluded.settings, "
					+ "changed_by = excluded.changed_by, changed_ts = excluded.changed_ts");
			pstmt.setInt(1, oId);
			pstmt.setString(2, json);
			pstmt.setString(3, user);
			pstmt.executeUpdate();
		} finally {
			try { if(pstmt != null) pstmt.close(); } catch(Exception e) {}
		}
		// Invalidate any cached snapshots for this org (all users)
		cache.keySet().removeIf(k -> k.startsWith(oId + ":"));
		unitCache.keySet().removeIf(k -> k.startsWith(oId + ":"));
	}

	// ---------------------------------------------------------------------------
	// L2 - org-wide at-risk record list
	// ---------------------------------------------------------------------------

	/*
	 * Org-wide record list behind an L0 tile. type =
	 *   overdue       - overdue tasks
	 *   in_progress   - open (unsent/accepted) tasks
	 *   stale         - open cases older than the stale interval
	 *   open_cases    - all open cases
	 *   unassigned    - open cases with no owner
	 *   alerts        - open case-management alerts
	 *   all (default) - overdue tasks + stale cases (used by the digest)
	 */
	public ArrayList<OpsItem> getItems(Connection sd, Connection cResults, int oId, String type, String user) throws SQLException {
		return getItems(sd, cResults, oId, type, user, null);
	}

	/*
	 * type "person" lists the open cases and tasks of one person, given as person
	 */
	public ArrayList<OpsItem> getItems(Connection sd, Connection cResults, int oId, String type, String user,
			String person) throws SQLException {
		loadContext(sd, oId, user, false);
		if("person".equals(type)) {
			ArrayList<OpsItem> items = new ArrayList<>();
			getPersonItems(sd, cResults, oId, person, items);
			countReferences(sd, items);
			return items;
		}
		ArrayList<OpsItem> items = new ArrayList<>();
		if(type == null) {
			type = "all";
		}

		if(type.equals("overdue")) {
			getTaskItems(sd, oId, items, true);
		} else if(type.equals("in_progress")) {
			getTaskItems(sd, oId, items, false);
		} else if(type.equals("alerts")) {
			getAlertItemsOrg(sd, cResults, oId, items);
		} else if(type.equals("no_unit")) {
			getNoUnitItems(sd, cResults, oId, items);
		} else if(type.equals("stale") || type.equals("open_cases") || type.equals("unassigned")) {
			collectCasesAllBundles(sd, cResults, oId, items, type);
		} else {	// all (legacy / digest)
			getTaskItems(sd, oId, items, true);
			collectCasesAllBundles(sd, cResults, oId, items, "stale");
		}
		countReferences(sd, items);
		return items;
	}

	private void collectCasesAllBundles(Connection sd, Connection cResults, int oId,
			java.util.List<OpsItem> items, String mode) throws SQLException {
		ArrayList<String> bundles = getCaseBundles(sd, oId);
		for(String gsi : bundles) {
			try {
				String table = GeneralUtilityMethods.getMainResultsTableSurveyIdent(sd, cResults, gsi);
				if(table == null) {
					continue;
				}
				GeneralUtilityMethods.ensureTableCurrent(cResults, table, true);
				ensureCaseIndexes(cResults, table);
				collectCaseItemsOrg(sd, cResults, table, gsi, items, mode);
			} catch (Exception e) {
				log.log(Level.WARNING, "Ops items: skipping bundle " + gsi + ": " + e.getMessage());
			}
		}
	}

	/*
	 * Tasks for the org. overdueOnly=true -> past due; false -> all in-progress.
	 */
	private void getTaskItems(Connection sd, int oId, java.util.List<OpsItem> items, boolean overdueOnly) throws SQLException {
		StringBuilder sql = new StringBuilder("select t.title, t.tg_id, t.p_id, t.survey_name, a.assignee_name, "
				+ "(t.schedule_finish is not null and t.schedule_finish < now()) as overdue, "
				+ "extract(epoch from (now() - t.schedule_finish)) as overdue_age, "
				+ "extract(epoch from (now() - t.created_at)) as created_age "
				+ "from assignments a join tasks t on t.id = a.task_id and not t.deleted "
				+ "join project p on p.id = t.p_id and p.o_id = ? "
				+ "where a.status in ('unsent','accepted') " + projectSql("t.p_id"));
		if(overdueOnly) {
			sql.append("and t.schedule_finish is not null and t.schedule_finish < now() ");
		}
		sql.append(surveyIdentRbacSql("t.survey_ident"));
		sql.append("order by t.schedule_finish asc nulls last limit " + ATRISK_LIMIT);
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql.toString());
			pstmt.setInt(1, oId);
			if(!securityManager) {
				pstmt.setString(2, requestingUser);
			}
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				String title = rs.getString("title");
				String surveyName = rs.getString("survey_name");
				if(title == null || title.trim().isEmpty()) {
					title = surveyName;
				}
				boolean overdue = rs.getBoolean("overdue");
				long ageDays = (long) ((overdue ? rs.getDouble("overdue_age") : rs.getDouble("created_age")) / 86400);
				String link = "/app/tasks/taskManagement.html?tg_id=" + rs.getInt("tg_id") + "&project=" + rs.getInt("p_id");
				OpsItem it = new OpsItem("task", title, surveyName, rs.getString("assignee_name"), ageDays, overdue, link);
				it.status = overdue ? "overdue" : "in_progress";
				items.add(it);
			}
		} finally {
			try { if(pstmt != null) pstmt.close(); } catch(Exception e) {}
		}
	}

	/*
	 * One person's open tasks and the open cases they are an owner of, if the viewer may see that person
	 */
	private void getPersonItems(Connection sd, Connection cResults, int oId, String person,
			java.util.List<OpsItem> items) throws SQLException {
		if(person == null || person.trim().isEmpty()) {
			return;
		}
		java.util.Set<String> viewerRoles = securityManager ? null : getViewerRoleNames(sd, oId);
		if(!canSeePerson(viewerRoles, getOwnerRoles(sd, oId).get(person))) {
			return;
		}

		String sql = "select t.title, t.tg_id, t.p_id, t.survey_name, a.assignee_name, "
				+ "(t.schedule_finish is not null and t.schedule_finish < now()) as overdue, "
				+ "extract(epoch from (now() - t.schedule_finish)) as overdue_age, "
				+ "extract(epoch from (now() - t.created_at)) as created_age "
				+ "from assignments a join tasks t on t.id = a.task_id and not t.deleted "
				+ "join project p on p.id = t.p_id and p.o_id = ? "
				+ "join users u on u.id = a.assignee and u.ident = ? "
				+ "where a.status in ('unsent','accepted') "
				+ projectSql("t.p_id")
				+ surveyIdentRbacSql("t.survey_ident")
				+ "order by t.schedule_finish asc nulls last limit " + ATRISK_LIMIT;
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setInt(1, oId);
			pstmt.setString(2, person);
			if(!securityManager) {
				pstmt.setString(3, requestingUser);
			}
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				String title = rs.getString("title");
				String surveyName = rs.getString("survey_name");
				if(title == null || title.trim().isEmpty()) {
					title = surveyName;
				}
				boolean overdue = rs.getBoolean("overdue");
				long ageDays = (long) ((overdue ? rs.getDouble("overdue_age") : rs.getDouble("created_age")) / 86400);
				String link = "/app/tasks/taskManagement.html?tg_id=" + rs.getInt("tg_id") + "&project=" + rs.getInt("p_id");
				OpsItem it = new OpsItem("task", title, surveyName, rs.getString("assignee_name"), ageDays, overdue, link);
				it.status = overdue ? "overdue" : "in_progress";
				items.add(it);
			}
		}

		ArrayList<String> idents = new ArrayList<>();
		idents.add(person);
		for(String gsi : getCaseBundles(sd, oId)) {
			try {
				String table = GeneralUtilityMethods.getMainResultsTableSurveyIdent(sd, cResults, gsi);
				if(table == null) {
					continue;
				}
				GeneralUtilityMethods.ensureTableCurrent(cResults, table, true);
				ensureCaseIndexes(cResults, table);
				collectOpenCasesForRole(sd, cResults, table, gsi, idents, items);
			} catch (Exception e) {
				log.log(Level.WARNING, "Ops person items: skipping bundle " + gsi + ": " + e.getMessage());
			}
		}
	}

	/*
	 * Open cases for one bundle. mode = stale | open_cases | unassigned.
	 */
	private void collectCaseItemsOrg(Connection sd, Connection cResults, String table, String gsi,
			java.util.List<OpsItem> items, String mode) throws SQLException {
		String bundleName = getSurveyDisplayName(sd, gsi);
		StringBuilder sql = new StringBuilder("select prikey, instancename, _hrk, _assigned, instanceid, _s_id, _thread, "
				+ "extract(epoch from (now() - _thread_created)) as age "
				+ "from " + table + " where not _bad and _case_closed is null ");
		boolean stale = mode.equals("stale");
		if(stale) {
			sql.append("and _thread_created < now() - ?::interval ");
		} else if(mode.equals("unassigned")) {
			sql.append("and (_assigned is null or _assigned = '') ");
		}
		sql.append("order by _thread_created asc limit " + ATRISK_LIMIT);
		PreparedStatement pstmt = null;
		try {
			pstmt = cResults.prepareStatement(sql.toString());
			if(stale) {
				pstmt.setString(1, staleInterval());
			}
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				String instanceName = rs.getString("instancename");
				String hrk = rs.getString("_hrk");
				int prikey = rs.getInt("prikey");
				String label = (bundleName == null ? "" : bundleName) + " - ";
				if(instanceName != null && instanceName.trim().length() > 0) {
					label += instanceName;
				} else if(hrk != null && hrk.trim().length() > 0) {
					label += hrk;
				} else {
					label += prikey;
				}
				long ageDays = (long) (rs.getDouble("age") / 86400);
				OpsItem it = new OpsItem("case", label, bundleName, rs.getString("_assigned"),
						ageDays, false, caseLink(gsi, rs.getString("instanceid")));
				it.gsi = gsi;
				it.thread = rs.getString("_thread");
				if(mode.equals("unassigned")) {
					it.status = "unassigned";
				} else if(stale) {
					it.status = "stale";
				} else {	// open_cases - flag the old ones as stale
					it.status = ageDays >= staleDays ? "stale" : "open";
				}
				items.add(it);
			}
		} finally {
			try { if(pstmt != null) pstmt.close(); } catch(Exception e) {}
		}
	}

	/*
	 * Open cases (org-wide) whose owner is in no role - the records behind the "No unit" row.
	 */
	private void getNoUnitItems(Connection sd, Connection cResults, int oId, java.util.List<OpsItem> items) throws SQLException {
		java.util.Set<String> withRole = getUsersWithRole(sd, oId);
		for(String gsi : getCaseBundles(sd, oId)) {
			try {
				String table = GeneralUtilityMethods.getMainResultsTableSurveyIdent(sd, cResults, gsi);
				if(table == null) {
					continue;
				}
				GeneralUtilityMethods.ensureTableCurrent(cResults, table, true);
				ensureCaseIndexes(cResults, table);
				String bundleName = getSurveyDisplayName(sd, gsi);
				PreparedStatement p = null;
				try {
					p = cResults.prepareStatement("select prikey, instancename, _hrk, _assigned, instanceid, _thread, "
							+ "extract(epoch from (now() - _thread_created)) as age "
							+ "from " + table + " where not _bad and _case_closed is null "
							+ "and _assigned is not null and _assigned <> '' "
							+ "order by _thread_created asc limit " + ATRISK_LIMIT);
					ResultSet rs = p.executeQuery();
					while(rs.next()) {
						String owner = rs.getString("_assigned");
						boolean inUnit = false;
						for(String o : GeneralUtilityMethods.splitAssigned(owner)) {
							if(withRole.contains(o)) inUnit = true;
						}
						if(inUnit) {
							continue;	// an owner has a role -> belongs to a unit, not "No unit"
						}
						String instanceName = rs.getString("instancename");
						String hrk = rs.getString("_hrk");
						int prikey = rs.getInt("prikey");
						String label = (bundleName == null ? "" : bundleName) + " - ";
						if(instanceName != null && instanceName.trim().length() > 0) {
							label += instanceName;
						} else if(hrk != null && hrk.trim().length() > 0) {
							label += hrk;
						} else {
							label += prikey;
						}
						long ageDays = (long) (rs.getDouble("age") / 86400);
						OpsItem it = new OpsItem("case", label, bundleName, owner,
								ageDays, false, caseLink(gsi, rs.getString("instanceid")));
						it.gsi = gsi;
						it.thread = rs.getString("_thread");
						it.status = ageDays >= staleDays ? "stale" : "open";
						items.add(it);
					}
				} finally {
					try { if(p != null) p.close(); } catch(Exception e) {}
				}
			} catch (Exception e) {
				log.log(Level.WARNING, "Ops no-unit items: skipping bundle " + gsi + ": " + e.getMessage());
			}
		}
	}

	private java.util.Set<String> getUsersWithRole(Connection sd, int oId) throws SQLException {
		java.util.Set<String> idents = new java.util.HashSet<>();
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement("select distinct u.ident from users u "
					+ "join user_role ur on ur.u_id = u.id where u.o_id = ?");
			pstmt.setInt(1, oId);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				idents.add(rs.getString(1));
			}
		} finally {
			try { if(pstmt != null) pstmt.close(); } catch(Exception e) {}
		}
		return idents;
	}

	/*
	 * Open case-management alerts presented as items.
	 */
	private void getAlertItemsOrg(Connection sd, Connection cResults, int oId, java.util.List<OpsItem> items) throws SQLException {
		for(String gsi : getCaseBundles(sd, oId)) {
			if(items.size() >= ATRISK_LIMIT) {
				break;
			}
			try {
				String table = GeneralUtilityMethods.getMainResultsTableSurveyIdent(sd, cResults, gsi);
				if(table == null) {
					continue;
				}
				Map<Integer, String> alertNames = getAlertNames(sd, gsi);
				if(alertNames.isEmpty()) {
					continue;
				}
				GeneralUtilityMethods.ensureTableCurrent(cResults, table, true);
				ensureCaseIndexes(cResults, table);
				String bundleName = getSurveyDisplayName(sd, gsi);

				String sql = "select cat.a_id, cat.thread, t.instanceid, t.instancename, t._hrk, t._assigned, "
						+ "extract(epoch from (now() - cat.alert_sent)) as since "
						+ "from case_alert_triggered cat "
						+ "join " + table + " t on t._thread = cat.thread "
						+ "where cat.table_name = ? and not t._bad and t._case_closed is null "
						+ "order by cat.alert_sent desc limit " + ATRISK_LIMIT;
				PreparedStatement pstmt = null;
				try {
					pstmt = cResults.prepareStatement(sql);
					pstmt.setString(1, table);
					ResultSet rs = pstmt.executeQuery();
					while(rs.next() && items.size() < ATRISK_LIMIT) {
						String name = alertNames.get(rs.getInt("a_id"));
						if(name == null) {
							continue;
						}
						long ageDays = (long) (rs.getDouble("since") / 86400);
						OpsItem it = new OpsItem("alert", alertMessage(name, rs), bundleName,
								rs.getString("_assigned"), ageDays, false, caseLink(gsi, rs.getString("instanceid")));
						it.gsi = gsi;
						it.thread = rs.getString("thread");
						it.status = "alert";
						items.add(it);
					}
				} finally {
					try { if(pstmt != null) pstmt.close(); } catch(Exception e) {}
				}
			} catch (Exception e) {
				log.log(Level.WARNING, "Ops alert items: skipping bundle " + gsi + ": " + e.getMessage());
			}
		}
	}

	// ---------------------------------------------------------------------------
	// L1 - single unit (role) drill-down
	// ---------------------------------------------------------------------------

	private static class RoleMembers {
		ArrayList<String> idents = new ArrayList<>();
		ArrayList<Integer> ids = new ArrayList<>();
	}

	/*
	 * Build the L1 detail for one role: open figures, throughput (cases + tasks),
	 * average cycle times, 30-day trend and the at-risk item list.
	 */
	public OpsUnitDetail getUnitDetail(Connection sd, Connection cResults, int oId, String role, String user) throws SQLException {

		loadContext(sd, oId, user, false);

		OpsUnitDetail d = new OpsUnitDetail(role);
		d.generatedAt = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss").format(new Date());

		// A non security manager may only view a unit (role) they belong to
		if(!isRoleMember(sd, oId, role)) {
			d.rag = ragForPct(0);
			return d;
		}

		RoleMembers m = getRoleMembers(sd, oId, role);

		// Tasks: open / overdue / avg cycle / completed trend / overdue at-risk items
		if(!m.ids.isEmpty()) {
			getUnitTaskFigures(sd, d, m);
		}

		// Cases: per-bundle results scans filtered to the role's user idents
		int n = trendDays + 1;
		long[] opened = new long[n];
		long[] closed = new long[n];
		String[] daysArr = new String[n];
		long cycleSumSec = 0;
		long cycleCnt = 0;

		if(!m.idents.isEmpty()) {
			ArrayList<String> bundles = getCaseBundles(sd, oId);
			for(String gsi : bundles) {
				try {
					String table = GeneralUtilityMethods.getMainResultsTableSurveyIdent(sd, cResults, gsi);
					if(table == null) {
						continue;
					}
					GeneralUtilityMethods.ensureTableCurrent(cResults, table, true);
					ensureCaseIndexes(cResults, table);

					d.openCases += countOpenCasesForUsers(cResults, table, m.idents);
					accumulateCaseSeries(cResults, table, m.idents, daysArr, opened, closed);
					long[] cyc = caseCycleForUsers(cResults, table, m.idents);
					cycleSumSec += cyc[0];
					cycleCnt += cyc[1];
					collectOpenCasesForRole(sd, cResults, table, gsi, m.idents, d.atRisk);
				} catch (Exception e) {
					log.log(Level.WARNING, "Ops unit: skipping bundle " + gsi + ": " + e.getMessage());
				}
			}
		}

		int net = 0;
		for(int i = 0; i < n; i++) {
			if(daysArr[i] == null) {
				continue;
			}
			d.casesClosed.add(new OpsTrendPoint(daysArr[i], closed[i]));
			net += (int) (opened[i] - closed[i]);
			d.backlog.add(new OpsBacklogPoint(daysArr[i], (int) opened[i], (int) closed[i], net));
		}
		if(cycleCnt > 0) {
			d.avgCycleDaysCases = (cycleSumSec / (double) cycleCnt) / 86400.0;
		}

		if(d.openTasks > 0) {
			d.overduePct = (d.overdue * 100.0) / d.openTasks;
		}
		d.rag = ragForPct(d.overduePct);

		if(d.atRisk.size() > ATRISK_LIMIT) {
			d.atRisk = new ArrayList<>(d.atRisk.subList(0, ATRISK_LIMIT));
		}

		countReferences(sd, d.atRisk);
		return d;
	}

	private RoleMembers getRoleMembers(Connection sd, int oId, String role) throws SQLException {
		RoleMembers m = new RoleMembers();
		String sql = "select u.id, u.ident from users u "
				+ "join user_role ur on ur.u_id = u.id "
				+ "join role r on r.id = ur.r_id "
				+ "where r.o_id = ? and r.name = ?";
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setInt(1, oId);
			pstmt.setString(2, role);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				m.ids.add(rs.getInt(1));
				m.idents.add(rs.getString(2));
			}
		} finally {
			try { if(pstmt != null) pstmt.close(); } catch(Exception e) {}
		}
		return m;
	}

	private void getUnitTaskFigures(Connection sd, OpsUnitDetail d, RoleMembers m) throws SQLException {
		String ph = placeholders(m.ids.size());

		// counts + avg cycle
		String sql = "select "
				+ "count(*) filter (where a.status in ('unsent','accepted')) as open_tasks, "
				+ "count(*) filter (where a.status in ('unsent','accepted') and t.schedule_finish is not null and t.schedule_finish < now()) as overdue, "
				+ "coalesce(extract(epoch from avg(a.completed_date - a.assigned_date) "
				+ "  filter (where a.status = 'submitted' and a.completed_date is not null and a.assigned_date is not null)), 0) as cyc_sec "
				+ "from assignments a join tasks t on t.id = a.task_id and not t.deleted "
				+ "where a.assignee in (" + ph + ")" + projectSql("t.p_id");
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			setInts(pstmt, 1, m.ids);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				d.openTasks = rs.getInt("open_tasks");
				d.overdue = rs.getInt("overdue");
				d.avgCycleDaysTasks = rs.getLong("cyc_sec") / 86400.0;
			}
			pstmt.close();

			// completed trend (30 days)
			String trendSql = "with days as (select generate_series("
					+ "date_trunc('day', now()) - '" + trendDays + " day'::interval, "
					+ "date_trunc('day', now()), '1 day'::interval) as day) "
					+ "select to_char(days.day, 'YYYY-MM-DD') as day, count(a.id) as cnt "
					+ "from days left join assignments a "
					+ "on date_trunc('day', a.completed_date) = days.day and a.status = 'submitted' and a.assignee in (" + ph + ") "
					+ (projectIds == null ? "" : "and a.task_id in (select t2.id from tasks t2 where true" + projectSql("t2.p_id") + ") ")
					+ "group by 1 order by 1 asc";
			pstmt = sd.prepareStatement(trendSql);
			setInts(pstmt, 1, m.ids);
			rs = pstmt.executeQuery();
			while(rs.next()) {
				d.tasksCompleted.add(new OpsTrendPoint(rs.getString("day"), rs.getLong("cnt")));
			}
			pstmt.close();

			// All open tasks for the unit (overdue ones flagged) - listed in full so the list
			// reconciles with the open-task / overdue counts above
			String itemSql = "select t.title, t.tg_id, t.p_id, t.survey_name, a.assignee_name, "
					+ "(t.schedule_finish is not null and t.schedule_finish < now()) as overdue, "
					+ "extract(epoch from (now() - t.schedule_finish)) as overdue_age, "
					+ "extract(epoch from (now() - t.created_at)) as created_age "
					+ "from assignments a join tasks t on t.id = a.task_id and not t.deleted "
					+ "where a.assignee in (" + ph + ") and a.status in ('unsent','accepted') " + projectSql("t.p_id")
					+ "order by t.schedule_finish asc nulls last limit " + ATRISK_LIMIT;
			pstmt = sd.prepareStatement(itemSql);
			setInts(pstmt, 1, m.ids);
			rs = pstmt.executeQuery();
			while(rs.next()) {
				String title = rs.getString("title");
				String surveyName = rs.getString("survey_name");
				if(title == null || title.trim().isEmpty()) {
					title = surveyName;
				}
				boolean overdue = rs.getBoolean("overdue");
				long ageDays = (long) ((overdue ? rs.getDouble("overdue_age") : rs.getDouble("created_age")) / 86400);
				String link = "/app/tasks/taskManagement.html?tg_id=" + rs.getInt("tg_id") + "&project=" + rs.getInt("p_id");
				OpsItem it = new OpsItem("task", title, surveyName, rs.getString("assignee_name"), ageDays, overdue, link);
				it.status = overdue ? "overdue" : "in_progress";
				d.atRisk.add(it);
			}
		} finally {
			try { if(pstmt != null) pstmt.close(); } catch(Exception e) {}
		}
	}

	private int countOpenCasesForUsers(Connection cResults, String table, ArrayList<String> idents) throws SQLException {
		String ph = placeholders(idents.size());
		String sql = "select count(*) from " + table + " where not _bad and _case_closed is null and string_to_array(replace(_assigned, ', ', ','), ',') && array[" + ph + "]::text[]";
		PreparedStatement pstmt = null;
		try {
			pstmt = cResults.prepareStatement(sql);
			setStrings(pstmt, 1, idents);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				return rs.getInt(1);
			}
		} finally {
			try { if(pstmt != null) pstmt.close(); } catch(Exception e) {}
		}
		return 0;
	}

	private void accumulateCaseSeries(Connection cResults, String table, ArrayList<String> idents,
			String[] daysArr, long[] opened, long[] closed) throws SQLException {
		String ph = placeholders(idents.size());
		String cte = "with days as (select generate_series("
				+ "date_trunc('day', now()) - '" + trendDays + " day'::interval, "
				+ "date_trunc('day', now()), '1 day'::interval) as day) ";
		// not t._bad: count only the surviving version per thread so case edits (which copy
		// _thread_created onto a new row and mark the old one _bad) are not counted as new cases.
		String openedSql = cte + "select to_char(days.day,'YYYY-MM-DD') as day, count(t.prikey) as cnt from days left join "
				+ table + " t on date_trunc('day', t._thread_created) = days.day and not t._bad and string_to_array(replace(t._assigned, ', ', ','), ',') && array[" + ph + "]::text[] group by 1 order by 1 asc";
		String closedSql = cte + "select to_char(days.day,'YYYY-MM-DD') as day, count(t.prikey) as cnt from days left join "
				+ table + " t on date_trunc('day', t._case_closed) = days.day and not t._bad and string_to_array(replace(t._assigned, ', ', ','), ',') && array[" + ph + "]::text[] group by 1 order by 1 asc";
		PreparedStatement pstmt = null;
		try {
			pstmt = cResults.prepareStatement(openedSql);
			setStrings(pstmt, 1, idents);
			ResultSet rs = pstmt.executeQuery();
			int i = 0;
			while(rs.next() && i <= trendDays) {
				daysArr[i] = rs.getString("day");
				opened[i] += rs.getLong("cnt");
				i++;
			}
			pstmt.close();
			pstmt = cResults.prepareStatement(closedSql);
			setStrings(pstmt, 1, idents);
			rs = pstmt.executeQuery();
			i = 0;
			while(rs.next() && i <= trendDays) {
				closed[i] += rs.getLong("cnt");
				i++;
			}
		} finally {
			try { if(pstmt != null) pstmt.close(); } catch(Exception e) {}
		}
	}

	private long[] caseCycleForUsers(Connection cResults, String table, ArrayList<String> idents) throws SQLException {
		String ph = placeholders(idents.size());
		String sql = "select coalesce(extract(epoch from sum(_case_closed - _thread_created)),0) as sum_sec, count(*) as cnt "
				+ "from " + table + " where not _bad and string_to_array(replace(_assigned, ', ', ','), ',') && array[" + ph + "]::text[] and _case_closed is not null and _thread_created is not null";
		PreparedStatement pstmt = null;
		try {
			pstmt = cResults.prepareStatement(sql);
			setStrings(pstmt, 1, idents);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				return new long[] { (long) rs.getDouble("sum_sec"), rs.getLong("cnt") };
			}
		} finally {
			try { if(pstmt != null) pstmt.close(); } catch(Exception e) {}
		}
		return new long[] { 0, 0 };
	}

	/*
	 * List ALL open cases owned by the role's members in one bundle (status open, or stale when
	 * older than the stale interval). Listing every open case keeps the list consistent with the
	 * unit's open-case count.
	 */
	private void collectOpenCasesForRole(Connection sd, Connection cResults, String table, String gsi,
			ArrayList<String> idents, java.util.List<OpsItem> items) throws SQLException {
		String bundleName = getSurveyDisplayName(sd, gsi);
		String ph = placeholders(idents.size());
		String sql = "select prikey, instancename, _hrk, _assigned, instanceid, _thread, "
				+ "extract(epoch from (now() - _thread_created)) as age "
				+ "from " + table + " where not _bad and _case_closed is null and string_to_array(replace(_assigned, ', ', ','), ',') && array[" + ph + "]::text[] "
				+ "order by _thread_created asc limit " + ATRISK_LIMIT;
		PreparedStatement pstmt = null;
		try {
			pstmt = cResults.prepareStatement(sql);
			setStrings(pstmt, 1, idents);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				String instanceName = rs.getString("instancename");
				String hrk = rs.getString("_hrk");
				int prikey = rs.getInt("prikey");
				String label = (bundleName == null ? "" : bundleName) + " - ";
				if(instanceName != null && instanceName.trim().length() > 0) {
					label += instanceName;
				} else if(hrk != null && hrk.trim().length() > 0) {
					label += hrk;
				} else {
					label += prikey;
				}
				long ageDays = (long) (rs.getDouble("age") / 86400);
				OpsItem it = new OpsItem("case", label, bundleName, rs.getString("_assigned"),
						ageDays, false, caseLink(gsi, rs.getString("instanceid")));
				it.gsi = gsi;
				it.thread = rs.getString("_thread");
				it.status = ageDays >= staleDays ? "stale" : "open";
				items.add(it);
			}
		} finally {
			try { if(pstmt != null) pstmt.close(); } catch(Exception e) {}
		}
	}

	/*
	 * How many people have each case in a list as a reference (read only), one query per bundle
	 */
	private void countReferences(Connection sd, java.util.List<OpsItem> items) {
		Map<String, java.util.List<OpsItem>> byBundle = new HashMap<>();
		for(OpsItem it : items) {
			if(it.gsi != null && it.thread != null) {
				byBundle.computeIfAbsent(it.gsi, k -> new ArrayList<>()).add(it);
			}
		}
		for(Map.Entry<String, java.util.List<OpsItem>> e : byBundle.entrySet()) {
			try (PreparedStatement pstmt = sd.prepareStatement("select thread, count(*) from record_user "
					+ "where group_survey_ident = ? and access = 'reference' and thread = any(?) group by thread")) {
				java.util.Set<String> threads = new java.util.HashSet<>();
				for(OpsItem it : e.getValue()) threads.add(it.thread);
				pstmt.setString(1, e.getKey());
				pstmt.setArray(2, sd.createArrayOf("text", threads.toArray()));
				ResultSet rs = pstmt.executeQuery();
				Map<String, Integer> counts = new HashMap<>();
				while(rs.next()) counts.put(rs.getString(1), rs.getInt(2));
				for(OpsItem it : e.getValue()) {
					it.references = counts.getOrDefault(it.thread, 0);
				}
			} catch (Exception ex) {
				log.log(Level.WARNING, "Ops: counting references for " + e.getKey() + ": " + ex.getMessage());
			}
		}
		countReopened(sd, items);
	}

	/*
	 * How many times each case in a list has been opened again after closing, from its history
	 */
	private void countReopened(Connection sd, java.util.List<OpsItem> items) {
		java.util.Set<String> threads = new java.util.HashSet<>();
		for(OpsItem it : items) {
			if(it.thread != null) threads.add(it.thread);
		}
		if(threads.isEmpty()) {
			return;
		}
		try (PreparedStatement pstmt = sd.prepareStatement("select key, count(*) from record_event "
				+ "where event = ? and key = any(?) and erased_at is null group by key")) {
			pstmt.setString(1, RecordEventManager.CASE_REOPENED);
			pstmt.setArray(2, sd.createArrayOf("text", threads.toArray()));
			ResultSet rs = pstmt.executeQuery();
			Map<String, Integer> counts = new HashMap<>();
			while(rs.next()) counts.put(rs.getString(1), rs.getInt(2));
			for(OpsItem it : items) {
				if(it.thread != null) {
					it.reopened = counts.getOrDefault(it.thread, 0);
				}
			}
		} catch (Exception ex) {
			log.log(Level.WARNING, "Ops: counting reopened cases: " + ex.getMessage());
		}
	}

	/*
	 * Deep link to a specific case record in the managed-forms console.
	 * managed_forms.html parses id (survey) + instanceid and opens the single-record view,
	 * deriving the project from the survey. Falls back to the console list if either is missing.
	 */
	private String caseLink(String groupSurveyIdent, String instanceid) {
		if(groupSurveyIdent != null && instanceid != null && !instanceid.isEmpty()) {
			return "/app/operations_case.html?survey=" + groupSurveyIdent + "&instanceid=" + instanceid;
		}
		return "/app/operations_case.html";
	}

	// ---------------------------------------------------------------------------
	// Org-scoped single-case viewer (Phase 5)
	// ---------------------------------------------------------------------------

	// Result-table columns not shown as data fields in the case viewer
	private static final java.util.Set<String> CASE_SKIP_COLS = new java.util.HashSet<>(java.util.Arrays.asList(
			"prikey", "parkey", "instanceid", "the_geom"));

	/*
	 * Fetch one case record (org membership must be validated by the caller).
	 */
	public OpsCase getCase(Connection sd, Connection cResults, int oId, String groupSurveyIdent, String instanceid, String user) throws Exception {
		loadContext(sd, oId, user, false);
		if(!isBundleAccessible(sd, groupSurveyIdent)) {
			throw new org.smap.sdal.Utilities.AuthorisationException();
		}
		OpsCase c = new OpsCase(groupSurveyIdent, instanceid);
		c.bundle = getSurveyDisplayName(sd, groupSurveyIdent);

		String table = GeneralUtilityMethods.getMainResultsTableSurveyIdent(sd, cResults, groupSurveyIdent);
		if(table == null) {
			return c;
		}
		GeneralUtilityMethods.ensureTableCurrent(cResults, table, true);

		String instanceName = null;
		String hrk = null;
		PreparedStatement pstmt = null;
		try {
			pstmt = cResults.prepareStatement("select * from " + table + " where instanceid = ? and not _bad limit 1");
			pstmt.setString(1, instanceid);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				ResultSetMetaData md = rs.getMetaData();
				for(int i = 1; i <= md.getColumnCount(); i++) {
					String col = md.getColumnName(i);
					String val = rs.getString(i);
					if(col.equals("_assigned")) {
						c.assignee = val;
						c.assignees = GeneralUtilityMethods.splitAssigned(val);
					} else if(col.equals("_case_survey")) {
						c.caseSurveyIdent = val;
					} else if(col.equals("_thread")) {
						c.thread = val;
					} else if(col.equals("_case_closed")) {
						c.closed = val != null;
					} else if(col.equals("prikey")) {
						c.prikey = rs.getInt(i);
					} else if(col.equals("instancename")) {
						instanceName = val;
					} else if(col.equals("_hrk")) {
						hrk = val;
					}
					if(!CASE_SKIP_COLS.contains(col) && !col.startsWith("_") && val != null && !val.isEmpty()) {
						c.fields.add(new OpsField(col, val));
					}
				}
			}
		} finally {
			try { if(pstmt != null) pstmt.close(); } catch(Exception e) {}
		}

		String t = (c.bundle == null ? "" : c.bundle) + " - ";
		if(instanceName != null && instanceName.trim().length() > 0) {
			t += instanceName;
		} else if(hrk != null && hrk.trim().length() > 0) {
			t += hrk;
		} else {
			t += c.prikey;
		}
		c.title = t;
		if(c.caseSurveyIdent == null) {
			c.caseSurveyIdent = groupSurveyIdent;
		}

		// Who has the case: owners first, then references
		if(c.thread != null) {
			String tz = GeneralUtilityMethods.getOrganisationTZ(sd, oId);
			try (PreparedStatement p = sd.prepareStatement("select ru.assignee_ident, u.name, ru.access, ru.source, ru.via_role, "
					+ "ru.created_by, to_char(timezone(?, ru.created_at), 'YYYY-MM-DD HH24:MI') as added, "
					+ "(select s.display_name from survey s where s.ident = ru.via_link) as via_link "
					+ "from record_user ru left join users u on u.ident = ru.assignee_ident "
					+ "where ru.group_survey_ident = ? and ru.thread = ? "
					+ "order by case when ru.access = 'owner' then 0 else 1 end, ru.assignee_ident")) {
				p.setString(1, tz == null ? "UTC" : tz);
				p.setString(2, groupSurveyIdent);
				p.setString(3, c.thread);
				ResultSet rs = p.executeQuery();
				while(rs.next()) {
					org.smap.sdal.model.OpsPerson person = new org.smap.sdal.model.OpsPerson();
					person.ident = rs.getString(1);
					person.name = rs.getString(2);
					person.access = rs.getString(3);
					person.source = rs.getString(4);
					person.viaRole = rs.getString(5);
					person.addedBy = rs.getString(6);
					person.added = rs.getString(7);
					person.viaLink = rs.getString(8);
					c.people.add(person);
				}
			}
		}
		return c;
	}

	/*
	 * Assign or release a case (org membership validated by the caller).
	 * type = assign | release.
	 */
	public int assignCase(Connection sd, Connection cResults, int oId, String groupSurveyIdent, String instanceid,
			String assignTo, String type, String requestingUser) throws Exception {
		loadContext(sd, oId, requestingUser, false);
		if(!isBundleAccessible(sd, groupSurveyIdent)) {
			throw new org.smap.sdal.Utilities.AuthorisationException();
		}
		String table = GeneralUtilityMethods.getMainResultsTableSurveyIdent(sd, cResults, groupSurveyIdent);
		if(table == null) {
			return 0;
		}
		String caseSurvey = groupSurveyIdent;
		PreparedStatement pstmt = null;
		try {
			pstmt = cResults.prepareStatement("select _case_survey from " + table + " where instanceid = ? limit 1");
			pstmt.setString(1, instanceid);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next() && rs.getString(1) != null) {
				caseSurvey = rs.getString(1);
			}
		} finally {
			try { if(pstmt != null) pstmt.close(); } catch(Exception e) {}
		}

		// Record level security: both the requester authorising the assignment and the assignee
		// must be permitted to access this record by any row filter (RBAC) rules.
		if("assign".equals(type) && assignTo != null && !assignTo.equals("_none")) {
			RoleManager roleMgr = new RoleManager(localisation);
			String tz = GeneralUtilityMethods.getOrganisationTZ(sd, oId);
			if(!roleMgr.canAccessRecord(sd, cResults, caseSurvey, table, instanceid, requestingUser, tz)) {
				throw new org.smap.sdal.Utilities.AuthorisationException();
			}
			// The assignee needs project membership, not access to the record
			if(!roleMgr.assignmentAllowed(sd, cResults, caseSurvey, instanceid, assignTo,
					requestingUser, tz, null)) {
				throw new org.smap.sdal.Utilities.ApplicationException(localisation.getString("rec_na_assignee_project"));
			}
		}

		CaseManager cm = new CaseManager(localisation);
		if("unreference".equals(type)) {		// Stop somebody having the case as a reference
			if(assignTo == null || assignTo.trim().isEmpty()) {
				return 0;
			}
			return new ReferenceManager(localisation).removeReferences(sd, cResults, table, instanceid,
					java.util.List.of(assignTo.trim()), requestingUser);
		}
		if("remove".equals(type)) {
			if(assignTo == null || assignTo.trim().isEmpty()) {
				return 0;
			}
			return cm.removeOwners(sd, cResults, localisation, table, instanceid, java.util.List.of(assignTo.trim()),
					requestingUser, null);
		}
		return cm.assignRecord(sd, cResults, localisation, table, instanceid, assignTo, type, caseSurvey, null, requestingUser, true,
				CaseManager.SOURCE_OPS);
	}

	/*
	 * Org users that a case can be assigned to.
	 */
	public ArrayList<User> getAssignableUsers(Connection sd, int oId) throws SQLException {
		ArrayList<User> users = new ArrayList<>();
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement("select ident, name from users where o_id = ? order by name asc");
			pstmt.setInt(1, oId);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				User u = new User();
				u.ident = rs.getString("ident");
				u.name = rs.getString("name");
				users.add(u);
			}
		} finally {
			try { if(pstmt != null) pstmt.close(); } catch(Exception e) {}
		}
		return users;
	}

	private String getSurveyDisplayName(Connection sd, String ident) throws SQLException {
		String name = null;
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement("select display_name from survey where ident = ? limit 1");
			pstmt.setString(1, ident);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				name = rs.getString(1);
			}
		} finally {
			try { if(pstmt != null) pstmt.close(); } catch(Exception e) {}
		}
		return name;
	}

	private String placeholders(int n) {
		StringBuilder sb = new StringBuilder();
		for(int i = 0; i < n; i++) {
			sb.append(i == 0 ? "?" : ",?");
		}
		return sb.toString();
	}

	private void setStrings(PreparedStatement p, int start, ArrayList<String> vals) throws SQLException {
		for(int i = 0; i < vals.size(); i++) {
			p.setString(start + i, vals.get(i));
		}
	}

	private void setInts(PreparedStatement p, int start, ArrayList<Integer> vals) throws SQLException {
		for(int i = 0; i < vals.size(); i++) {
			p.setInt(start + i, vals.get(i));
		}
	}

	/*
	 * Lazily index the date columns the trend / stale queries aggregate on, once per table
	 * per process. CREATE INDEX IF NOT EXISTS is a cheap catalog check when already present.
	 */
	private void ensureCaseIndexes(Connection cResults, String table) {
		if(indexedTables.contains(table)) {
			return;
		}
		PreparedStatement pstmt = null;
		try {
			String tc = "create index if not exists " + table + "_tc_idx on " + table + " (_thread_created)";
			String cc = "create index if not exists " + table + "_cc_idx on " + table + " (_case_closed)";
			pstmt = cResults.prepareStatement(tc);
			pstmt.executeUpdate();
			pstmt.close();
			pstmt = cResults.prepareStatement(cc);
			pstmt.executeUpdate();
		} catch (Exception e) {
			log.log(Level.WARNING, "Ops overview: could not ensure indexes on " + table + ": " + e.getMessage());
		} finally {
			try { if(pstmt != null) pstmt.close(); } catch(Exception e) {}
		}
		indexedTables.add(table);
	}

	private String ragForPct(double pct) {
		if(pct >= ragRed) {
			return "red";
		} else if(pct >= ragAmber) {
			return "amber";
		}
		return "green";
	}

	private String localise(String key, String fallback) {
		try {
			if(localisation != null && localisation.containsKey(key)) {
				return localisation.getString(key);
			}
		} catch (Exception e) {
		}
		return fallback;
	}
}
