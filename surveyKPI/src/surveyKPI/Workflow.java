package surveyKPI;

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
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.ResourceBundle;
import java.util.logging.Level;
import java.util.logging.Logger;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.DELETE;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.PUT;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.Application;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;

import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.Utilities.SDDataSource;
import org.smap.sdal.managers.LogManager;
import org.smap.sdal.managers.InterfaceNotifyManager;
import org.smap.sdal.managers.NotificationManager;
import org.smap.sdal.managers.TaskManager;
import org.smap.sdal.managers.WorkflowManager;
import org.smap.sdal.model.Notification;
import org.smap.sdal.model.NotifyDetails;
import org.smap.sdal.model.PeriodicTime;
import org.smap.sdal.model.WorkflowData;
import org.smap.sdal.model.WorkflowItem;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.reflect.TypeToken;

@Path("/workflow")
public class Workflow extends Application {

	Authorise a = null;

	private static Logger log = Logger.getLogger(Workflow.class.getName());
	LogManager lm = new LogManager();

	public Workflow() {
		ArrayList<String> authorisations = new ArrayList<String>();
		authorisations.add(Authorise.ANALYST);
		authorisations.add(Authorise.ADMIN);
		a = new Authorise(authorisations, null);
	}

	// ============================================================
	// Inner model classes for edit operations
	// ============================================================

	static class WorkflowEditNotif {
		public int    id;
		public String name;
		public String trigger;
		public int    srcSurveyId;
		public String srcSurveyName;
		public String target;
		public String remoteUser;
		public String filter;
		public boolean enabled;
		public int    projectId;
		public boolean bundle;
		// email
		public String emailTo;
		public String emailSubject;
		public String emailContent;
		// sms
		public String smsTo;
		public String smsMessage;
		// case
		public String caseSurveyIdent;
		public String caseSurveyName;
		// sharepoint_list, stored as a notification to a SharePoint interface
		public int    interfaceId;
		public String spListTitle;
		public String spOperation;
		public String spMatchColumn;
		public String spMatchField;
		public ArrayList<org.smap.sdal.model.SharePointColumnMap> spColumnMap;
		// periodic (scheduled) trigger — local schedule values, only set when trigger=periodic
		public Integer rId;
		public String  reportType;
		public String  periodicPeriod;
		public String  periodicTime;
		public Integer periodicWeekDay;
		public Integer periodicMonthDay;
		public Integer periodicMonth;
		// workflow sequencing
		public String wfPrevNodeId;
	}

	static class WorkflowEditTG {
		public int    tgId;
		public String name;
		public int    sourceSurveyId;
		public String sourceSurveyName;
		public int    targetSurveyId;
		public String targetSurveyName;
		public String filter;
		public String remoteUser;   // "_data" or email string (display / legacy)
		public String assignData;   // The rule that takes the assignee from the data, shown only, kept when saved
		public int    userId;       // direct user assignment (> 0 means assign to this user)
		public int    roleId;       // role assignment (> 0 means assign to first user with this role)
		public int    projectId;
		// workflow sequencing
		public String wfPrevNodeId;
	}

	static class WorkflowEditForm {
		public String sIdent;
	}

	// Scheduled (periodic) start step: a periodic trigger that emails a report.
	// Persisted as a single forward record (trigger=periodic, target=email) with
	// no recipients yet; the email node's recipients are set afterwards.
	static class WorkflowEditScheduled {
		public int    id;             // forward record id (update only)
		public int    projectId;
		public String label;          // user-entered step label, distinguishes schedules for the same report
		public int    rId;            // report id (0 when reportType is a fixed report)
		public String reportType;     // e.g. "ops_summary" (empty = custom report identified by rId)
		public String reportName;     // report display name (fallback label if none entered)
		public String periodicPeriod; // daily | weekly | monthly | quarterly | yearly
		public String periodicTime;   // "HH:MM" local time
		public int    periodicWeekDay;
		public int    periodicMonthDay;
		public int    periodicMonth;
		public String tz;             // user timezone for local->UTC conversion
	}

	static class WorkflowSurvey {
		public int    sId;
		public String name;
		public String ident;
		public int    projectId;
		public String projectName;
	}

	// ============================================================
	// GET /workflow/items
	// Returns WorkflowData (items + links) with server-layout merged with saved positions.
	// ============================================================
	@Path("/items")
	@GET
	@Produces(MediaType.APPLICATION_JSON)
	public Response getWorkflowItems(@Context HttpServletRequest request) {

		Response response = null;
		String connectionString = "surveyKPI-Workflow-items";

		Connection sd = SDDataSource.getConnection(connectionString);
		a.isAuthorised(sd, request, request.getRemoteUser());

		try {
			WorkflowManager wm = new WorkflowManager();
			WorkflowData data = wm.getWorkflowItems(sd, request.getRemoteUser());

			Gson gson = new GsonBuilder().disableHtmlEscaping().create();
			response = Response.ok(gson.toJson(data)).build();

		} catch (SQLException e) {
			log.log(Level.SEVERE, "No data available", e);
			response = Response.serverError().entity("No data available").build();
		} catch (Exception e) {
			log.log(Level.SEVERE, "Error getting workflow items", e);
			response = Response.serverError().entity(e.getMessage()).build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
		}

		return response;
	}

	// ============================================================
	// PUT /workflow/positions  — save full node positions map
	// ============================================================
	@Path("/positions")
	@PUT
	@Consumes(MediaType.APPLICATION_JSON)
	public Response savePositions(@Context HttpServletRequest request, String body) {

		Response response = null;
		String connectionString = "surveyKPI-Workflow-savePositions";

		Connection sd = SDDataSource.getConnection(connectionString);
		a.isAuthorised(sd, request, request.getRemoteUser());

		try {
			Map<String, WorkflowItem> positions = new Gson().fromJson(body,
					new TypeToken<Map<String, WorkflowItem>>(){}.getType());
			WorkflowManager wm = new WorkflowManager();
			wm.savePositions(sd, request.getRemoteUser(), positions);
			response = Response.ok().build();
		} catch (Exception e) {
			log.log(Level.SEVERE, "Error saving workflow positions", e);
			response = Response.serverError().entity(e.getMessage()).build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
		}

		return response;
	}

	// ============================================================
	// DELETE /workflow/positions  — revert to server-computed defaults
	// ============================================================
	@Path("/positions")
	@DELETE
	public Response resetPositions(@Context HttpServletRequest request) {

		Response response = null;
		String connectionString = "surveyKPI-Workflow-resetPositions";

		Connection sd = SDDataSource.getConnection(connectionString);
		a.isAuthorised(sd, request, request.getRemoteUser());

		try {
			WorkflowManager wm = new WorkflowManager();
			wm.resetPositions(sd, request.getRemoteUser());
			response = Response.ok().build();
		} catch (Exception e) {
			log.log(Level.SEVERE, "Error resetting workflow positions", e);
			response = Response.serverError().entity(e.getMessage()).build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
		}

		return response;
	}

	// ============================================================
	// GET /workflow/edit/surveys
	// Returns all surveys accessible to the user (for dropdowns).
	// ============================================================
	@Path("/edit/surveys")
	@GET
	@Produces(MediaType.APPLICATION_JSON)
	public Response getEditSurveys(@Context HttpServletRequest request) {

		Response response = null;
		String connectionString = "surveyKPI-Workflow-editSurveys";
		Connection sd = SDDataSource.getConnection(connectionString);
		a.isAuthorised(sd, request, request.getRemoteUser());

		String sql = "select s.s_id, s.display_name, s.ident, s.p_id, p.name as project_name "
				+ "from survey s "
				+ "join project p on p.id = s.p_id "
				+ "join user_project up on p.id = up.p_id "
				+ "join users u on up.u_id = u.id "
				+ "where u.ident = ? and not s.deleted and s.data_survey = true and p.o_id = u.o_id "
				+ "order by p.name, s.display_name";

		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setString(1, request.getRemoteUser());
			ResultSet rs = pstmt.executeQuery();
			List<WorkflowSurvey> surveys = new ArrayList<>();
			while (rs.next()) {
				WorkflowSurvey ws = new WorkflowSurvey();
				ws.sId         = rs.getInt("s_id");
				ws.name        = rs.getString("display_name");
				ws.ident       = rs.getString("ident");
				ws.projectId   = rs.getInt("p_id");
				ws.projectName = rs.getString("project_name");
				surveys.add(ws);
			}
			response = Response.ok(new GsonBuilder().disableHtmlEscaping().create().toJson(surveys)).build();
		} catch (Exception e) {
			log.log(Level.SEVERE, "Error getting surveys for workflow edit", e);
			response = Response.serverError().entity(e.getMessage()).build();
		} finally {
			try { if (pstmt != null) pstmt.close(); } catch (SQLException e) {}
			SDDataSource.closeConnection(connectionString, sd);
		}
		return response;
	}

	// ============================================================
	// GET /workflow/edit/notifications?ids=1,2,3
	// Returns notification details for the edit drawer.
	// ============================================================
	@Path("/edit/notifications")
	@GET
	@Produces(MediaType.APPLICATION_JSON)
	public Response getEditNotifications(@Context HttpServletRequest request,
			@QueryParam("ids") String idsParam,
			@QueryParam("tz") String tz) {

		Response response = null;
		// Periodic times are stored as UTC; convert back using the user's timezone
		// (matching the notifications page) so the displayed time round-trips on save
		if (tz == null || tz.trim().isEmpty()) {
			tz = "UTC";
		}
		String connectionString = "surveyKPI-Workflow-editNotifications-get";
		Connection sd = SDDataSource.getConnection(connectionString);
		a.isAuthorised(sd, request, request.getRemoteUser());

		String sql = "select f.id, f.name, f.trigger, f.s_id, "
				+ "s.display_name as src_survey_name, "
				+ "f.target, f.remote_user, f.filter, f.enabled, f.p_id, "
				+ "f.notify_details, "
				+ "f.r_id, f.periodic_period, f.periodic_time, f.periodic_day_of_week, "
				+ "f.periodic_local_day_of_month, f.periodic_local_month, "
				+ "s_case.display_name as case_survey_name "
				+ "from forward f "
				+ "left join survey s on s.s_id = f.s_id "
				+ "left join survey s_case on (f.target = 'escalate' or f.target = 'reference') "
				+ "  and f.notify_details is not null "
				+ "  and s_case.ident = (f.notify_details::json->>'survey_case') "
				+ "where f.id = any(?) "
				+ "and (f.p_id in (select p.id from project p, user_project up, users u "
				+ "    where p.id = up.p_id and up.u_id = u.id and u.ident = ? and p.o_id = u.o_id) "
				+ "  or f.s_id in (select s2.s_id from survey s2, project p, user_project up, users u "
				+ "    where s2.p_id = p.id and p.id = up.p_id and up.u_id = u.id and u.ident = ? and not s2.deleted and p.o_id = u.o_id) "
				+ "  or f.bundle_ident in (select s3.group_survey_ident from survey s3, project p, user_project up, users u "
				+ "    where s3.p_id = p.id and p.id = up.p_id and up.u_id = u.id and u.ident = ? and not s3.deleted and p.o_id = u.o_id)) "
				+ "order by f.id";

		PreparedStatement pstmt = null;
		Gson gson = new GsonBuilder().disableHtmlEscaping().create();
		try {
			Integer[] ids = parseIds(idsParam);
			if (ids.length == 0) {
				return Response.ok("[]").build();
			}
			Array arr = sd.createArrayOf("integer", ids);
			pstmt = sd.prepareStatement(sql);
			pstmt.setArray(1, arr);
			pstmt.setString(2, request.getRemoteUser());
			pstmt.setString(3, request.getRemoteUser());
			pstmt.setString(4, request.getRemoteUser());
			ResultSet rs = pstmt.executeQuery();
			List<WorkflowEditNotif> list = new ArrayList<>();
			while (rs.next()) {
				WorkflowEditNotif n = new WorkflowEditNotif();
				n.id            = rs.getInt("id");
				n.name          = rs.getString("name");
				n.trigger       = rs.getString("trigger");
				n.srcSurveyId   = rs.getInt("s_id");
				n.srcSurveyName = rs.getString("src_survey_name");
				n.target        = rs.getString("target");
				n.remoteUser    = rs.getString("remote_user");
				n.filter        = rs.getString("filter");
				n.enabled       = rs.getBoolean("enabled");
				n.projectId     = rs.getInt("p_id");
				// Extract relevant notify_details fields
				String ndJson = rs.getString("notify_details");
				n.target = InterfaceNotifyManager.workflowTarget(n.target, ndJson);
				if (ndJson != null) {
					NotifyDetails nd = gson.fromJson(ndJson, NotifyDetails.class);
					if (nd != null) {
						if ("periodic".equals(n.trigger)) {
							n.reportType = nd.report_type;
						}
						if ("email".equals(n.target)) {
							if (nd.emails != null && !nd.emails.isEmpty()) {
								n.emailTo = String.join(", ", nd.emails);
							}
							n.emailSubject = nd.subject;
							n.emailContent = nd.content;
						} else if ("sms".equals(n.target)) {
							n.smsTo      = nd.ourNumber;
							n.smsMessage = nd.content;
						} else if ("escalate".equals(n.target) || "reference".equals(n.target)) {
							n.caseSurveyIdent = nd.survey_case;
							n.caseSurveyName  = rs.getString("case_survey_name");
						} else if ("sharepoint_list".equals(n.target)) {
							n.interfaceId   = nd.interface_id;
							n.spListTitle   = nd.if_resource;
							n.spOperation   = nd.if_operation;
							n.spMatchColumn = nd.if_match_external;
							n.spMatchField  = nd.if_match_question;
							n.spColumnMap   = InterfaceNotifyManager.getSharePointColumns(nd);
						}
					}
				}
				if ("periodic".equals(n.trigger)) {
					n.rId            = rs.getInt("r_id");
					n.periodicPeriod = rs.getString("periodic_period");
					// Stored time/weekday are UTC; convert back to the org's local time
					PeriodicTime pt = new PeriodicTime(n.periodicPeriod, tz);
					pt.setUtcTime(rs.getTime("periodic_time"), rs.getInt("periodic_day_of_week"));
					n.periodicTime     = pt.getLocalTime();
					n.periodicWeekDay  = pt.getLocalWeekday();
					n.periodicMonthDay = rs.getInt("periodic_local_day_of_month");
					n.periodicMonth    = rs.getInt("periodic_local_month");
				}
				list.add(n);
			}
			response = Response.ok(gson.toJson(list)).build();
		} catch (Exception e) {
			log.log(Level.SEVERE, "Error getting notifications for edit", e);
			response = Response.serverError().entity(e.getMessage()).build();
		} finally {
			try { if (pstmt != null) pstmt.close(); } catch (SQLException e) {}
			SDDataSource.closeConnection(connectionString, sd);
		}
		return response;
	}

	// ============================================================
	// PUT /workflow/edit/notifications
	// Saves a batch of updated notifications (shared fields + per-connection filters).
	// ============================================================
	@Path("/edit/notifications")
	@PUT
	@Consumes(MediaType.APPLICATION_JSON)
	public Response updateNotifications(@Context HttpServletRequest request, String body) {

		Response response = null;
		String connectionString = "surveyKPI-Workflow-editNotifications-put";
		Connection sd = SDDataSource.getConnection(connectionString);
		a.isAuthorised(sd, request, request.getRemoteUser());

		Gson gson = new GsonBuilder().disableHtmlEscaping().create();
		List<WorkflowEditNotif> notifs = gson.fromJson(body,
				new TypeToken<List<WorkflowEditNotif>>(){}.getType());

		PreparedStatement pstmtGet = null;
		PreparedStatement pstmtUpd = null;
		try {
			// For each notification: fetch existing notify_details, merge changes, save.
			String sqlGet = "select notify_details, target from forward where id = ? "
					+ "and (p_id in (select p.id from project p, user_project up, users u "
					+ "    where p.id = up.p_id and up.u_id = u.id and u.ident = ? and p.o_id = u.o_id) "
					+ "  or s_id in (select s2.s_id from survey s2, project p, user_project up, users u "
					+ "    where s2.p_id = p.id and p.id = up.p_id and up.u_id = u.id and u.ident = ? and not s2.deleted and p.o_id = u.o_id) "
				+ "  or bundle_ident in (select s3.group_survey_ident from survey s3, project p, user_project up, users u "
				+ "    where s3.p_id = p.id and p.id = up.p_id and up.u_id = u.id and u.ident = ? and not s3.deleted and p.o_id = u.o_id))";

			String sqlUpd = "update forward set name = ?, remote_user = ?, filter = ?, enabled = ?, "
					+ "notify_details = ?, updated = true "
					+ "where id = ? "
					+ "and (p_id in (select p.id from project p, user_project up, users u "
					+ "    where p.id = up.p_id and up.u_id = u.id and u.ident = ? and p.o_id = u.o_id) "
					+ "  or s_id in (select s2.s_id from survey s2, project p, user_project up, users u "
					+ "    where s2.p_id = p.id and p.id = up.p_id and up.u_id = u.id and u.ident = ? and not s2.deleted and p.o_id = u.o_id) "
				+ "  or bundle_ident in (select s3.group_survey_ident from survey s3, project p, user_project up, users u "
				+ "    where s3.p_id = p.id and p.id = up.p_id and up.u_id = u.id and u.ident = ? and not s3.deleted and p.o_id = u.o_id))";

			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);

			pstmtGet = sd.prepareStatement(sqlGet);
			pstmtUpd = sd.prepareStatement(sqlUpd);

			NotificationManager nm = new NotificationManager(localisation);

			for (WorkflowEditNotif n : notifs) {
				// Fetch existing notify_details to preserve unedited fields
				pstmtGet.setInt(1, n.id);
				pstmtGet.setString(2, request.getRemoteUser());
				pstmtGet.setString(3, request.getRemoteUser());
				pstmtGet.setString(4, request.getRemoteUser());
				ResultSet rs = pstmtGet.executeQuery();
				NotifyDetails nd = new NotifyDetails();
				if (rs.next()) {
					String existing = rs.getString("notify_details");
					if (existing != null) {
						NotifyDetails parsed = gson.fromJson(existing, NotifyDetails.class);
						if (parsed != null) nd = parsed;
					}
				}
				rs.close();

				// Merge edited fields into notify_details
				String target = n.target != null ? n.target : "";
				if ("email".equals(target)) {
					if (n.emailTo != null) {
						nd.emails = new ArrayList<>();
						for (String e : n.emailTo.split(",")) {
							String trimmed = e.trim();
							if (!trimmed.isEmpty()) nd.emails.add(trimmed);
						}
					}
					if (n.emailSubject != null) nd.subject = n.emailSubject;
					if (n.emailContent != null) nd.content  = n.emailContent;
				} else if ("sms".equals(target)) {
					if (n.smsTo      != null) nd.ourNumber = n.smsTo;
					if (n.smsMessage != null) nd.content   = n.smsMessage;
				} else if ("escalate".equals(target) || "reference".equals(target)) {
					if (n.caseSurveyIdent != null) nd.survey_case = n.caseSurveyIdent;
				} else if ("sharepoint_list".equals(target)) {
					int oId = GeneralUtilityMethods.getOrganisationId(sd, request.getRemoteUser());
					InterfaceNotifyManager inm = new InterfaceNotifyManager();
					int ifId = n.interfaceId > 0 ? n.interfaceId
							: (nd.interface_id > 0 ? nd.interface_id : inm.defaultSharePoint(sd, oId));
					InterfaceNotifyManager.setSharePoint(nd, ifId,
							n.spListTitle   != null ? n.spListTitle   : nd.if_resource,
							n.spOperation   != null ? n.spOperation   : nd.if_operation,
							n.spMatchColumn != null ? n.spMatchColumn : nd.if_match_external,
							n.spMatchField  != null ? n.spMatchField  : nd.if_match_question,
							n.spColumnMap   != null ? n.spColumnMap   : InterfaceNotifyManager.getSharePointColumns(nd));
					inm.validate(sd, oId, n.id, nd);
				}

				// Get the stored notification so that the detail of the change can be logged
				Notification before = nm.getNotification(sd, n.id, "UTC");
				if(before != null && n.filter != null && !n.filter.equals(before.filter)) {
					nm.checkFilter(sd, before.bundle ? before.bundle_ident
							: GeneralUtilityMethods.getGroupSurveyIdent(sd, before.s_id), before.trigger, n.filter);
				}

				pstmtUpd.setString(1, n.name);
				pstmtUpd.setString(2, n.remoteUser);
				pstmtUpd.setString(3, n.filter);
				pstmtUpd.setBoolean(4, n.enabled);
				pstmtUpd.setString(5, gson.toJson(nd));
				pstmtUpd.setInt(6, n.id);
				pstmtUpd.setString(7, request.getRemoteUser());
				pstmtUpd.setString(8, request.getRemoteUser());
				pstmtUpd.setString(9, request.getRemoteUser());
				pstmtUpd.executeUpdate();

				lm.writeLog(sd, n.srcSurveyId, request.getRemoteUser(), LogManager.CREATE,
						localisation.getString("lm_wf_update_notification")
							.replace("%s1", n.name != null ? n.name : "")
							.replace("%s2", nm.getNotificationChanges(sd, before,
									nm.getNotification(sd, n.id, "UTC"))), 0, null);
			}
			response = Response.ok().build();
		} catch (Exception e) {
			log.log(Level.SEVERE, "Error updating notifications", e);
			response = Response.serverError().entity(e.getMessage()).build();
		} finally {
			try { if (pstmtGet != null) pstmtGet.close(); } catch (SQLException e) {}
			try { if (pstmtUpd != null) pstmtUpd.close(); } catch (SQLException e) {}
			SDDataSource.closeConnection(connectionString, sd);
		}
		return response;
	}

	// ============================================================
	// DELETE /workflow/edit/notification/{id}
	// Deletes a single forward record.
	// ============================================================
	@Path("/edit/notification/{id}")
	@DELETE
	public Response deleteNotification(@Context HttpServletRequest request,
			@PathParam("id") int id) {

		Response response = null;
		String connectionString = "surveyKPI-Workflow-editNotification-delete";
		Connection sd = SDDataSource.getConnection(connectionString);
		a.isAuthorised(sd, request, request.getRemoteUser());

		String sql = "delete from forward where id = ? "
				+ "and (p_id in (select p.id from project p, user_project up, users u "
				+ "    where p.id = up.p_id and up.u_id = u.id and u.ident = ? and p.o_id = u.o_id) "
				+ "  or s_id in (select s2.s_id from survey s2, project p, user_project up, users u "
				+ "    where s2.p_id = p.id and p.id = up.p_id and up.u_id = u.id and u.ident = ? and not s2.deleted and p.o_id = u.o_id) "
				+ "  or bundle_ident in (select s3.group_survey_ident from survey s3, project p, user_project up, users u "
				+ "    where s3.p_id = p.id and p.id = up.p_id and up.u_id = u.id and u.ident = ? and not s3.deleted and p.o_id = u.o_id))";

		PreparedStatement pstmt = null;
		try {
			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
			pstmt = sd.prepareStatement(sql);
			pstmt.setInt(1, id);
			pstmt.setString(2, request.getRemoteUser());
			pstmt.setString(3, request.getRemoteUser());
			pstmt.setString(4, request.getRemoteUser());
			pstmt.executeUpdate();
			lm.writeLog(sd, 0, request.getRemoteUser(), LogManager.DELETE,
					localisation.getString("lm_wf_delete_notification").replace("%s1", String.valueOf(id)), 0, null);
			response = Response.ok().build();
		} catch (Exception e) {
			log.log(Level.SEVERE, "Error deleting notification " + id, e);
			response = Response.serverError().entity(e.getMessage()).build();
		} finally {
			try { if (pstmt != null) pstmt.close(); } catch (SQLException e) {}
			SDDataSource.closeConnection(connectionString, sd);
		}
		return response;
	}

	// ============================================================
	// POST /workflow/edit/notification
	// Creates a new forward record from the simplified edit model.
	// ============================================================
	@Path("/edit/notification")
	@POST
	@Consumes(MediaType.APPLICATION_JSON)
	@Produces(MediaType.APPLICATION_JSON)
	public Response createNotification(@Context HttpServletRequest request, String body) {

		Response response = null;
		String connectionString = "surveyKPI-Workflow-editNotification-post";
		Connection sd = SDDataSource.getConnection(connectionString);
		a.isAuthorised(sd, request, request.getRemoteUser());

		Gson gson = new GsonBuilder().disableHtmlEscaping().create();
		WorkflowEditNotif n = gson.fromJson(body, WorkflowEditNotif.class);

		// Derive p_id and bundle_ident from source survey if needed
		PreparedStatement pstmtPid = null;
		PreparedStatement pstmtIns = null;
		String bundleIdent = null;
		try {
			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
			if (n.srcSurveyId > 0) {
				pstmtPid = sd.prepareStatement(
						"select s.p_id, s.group_survey_ident from survey s "
						+ "join project p on p.id = s.p_id "
						+ "join users u on u.o_id = p.o_id "
						+ "where s.s_id = ? and u.ident = ? and not s.deleted");
				pstmtPid.setInt(1, n.srcSurveyId);
				pstmtPid.setString(2, request.getRemoteUser());
				ResultSet rs = pstmtPid.executeQuery();
				if (rs.next()) {
					n.projectId = rs.getInt("p_id");
					if (n.bundle) bundleIdent = rs.getString("group_survey_ident");
				} else {
					return Response.status(Response.Status.FORBIDDEN).entity("Survey not accessible").build();
				}
				rs.close();
			}

			// Build notify_details
			NotifyDetails nd = new NotifyDetails();
			String target = n.target != null ? n.target : "task";
			if ("email".equals(target)) {
				nd.emails = new ArrayList<>();
				if (n.emailTo != null) {
					for (String e : n.emailTo.split(",")) {
						String trimmed = e.trim();
						if (!trimmed.isEmpty()) nd.emails.add(trimmed);
					}
				}
				nd.subject = n.emailSubject;
				nd.content  = n.emailContent;
			} else if ("sms".equals(target)) {
				nd.ourNumber = n.smsTo;
				nd.content   = n.smsMessage;
			} else if ("escalate".equals(target) || "reference".equals(target)) {
				nd.survey_case = n.caseSurveyIdent;
			} else if ("sharepoint_list".equals(target)) {
				// Stored as a notification to a SharePoint interface
				int oId = GeneralUtilityMethods.getOrganisationId(sd, request.getRemoteUser());
				InterfaceNotifyManager inm = new InterfaceNotifyManager();
				InterfaceNotifyManager.setSharePoint(nd,
						n.interfaceId > 0 ? n.interfaceId : inm.defaultSharePoint(sd, oId),
						n.spListTitle, n.spOperation, n.spMatchColumn, n.spMatchField, n.spColumnMap);
				inm.validate(sd, oId, 0, nd);
				target = InterfaceNotifyManager.TARGET;
			}

			new NotificationManager(localisation).checkFilter(sd, n.bundle ? bundleIdent
					: GeneralUtilityMethods.getGroupSurveyIdent(sd, n.srcSurveyId), "submission", n.filter);

			String sql = "insert into forward(s_id, enabled, trigger, target, filter, name, p_id, "
					+ "remote_user, notify_details, bundle, bundle_ident, wf_prev_node_id, updated) "
					+ "values(?, ?, 'submission', ?, ?, ?, ?, ?, ?::jsonb, ?, ?, ?, true) "
					+ "returning id";
			pstmtIns = sd.prepareStatement(sql);
			// For bundle notifications the survey is identified via bundle_ident, not s_id
			if (n.bundle) {
				pstmtIns.setNull(1, java.sql.Types.INTEGER);
			} else {
				pstmtIns.setInt(1, n.srcSurveyId);
			}
			pstmtIns.setBoolean(2, true);
			pstmtIns.setString(3, target);
			pstmtIns.setString(4, n.filter);
			pstmtIns.setString(5, n.name != null ? n.name : "");
			pstmtIns.setInt(6, n.projectId);
			pstmtIns.setString(7, n.remoteUser);
			pstmtIns.setString(8, gson.toJson(nd));
			pstmtIns.setBoolean(9, n.bundle);
			pstmtIns.setString(10, bundleIdent);
			pstmtIns.setString(11, n.wfPrevNodeId);
			ResultSet rs = pstmtIns.executeQuery();
			int newId = rs.next() ? rs.getInt(1) : 0;
			lm.writeLog(sd, n.srcSurveyId, request.getRemoteUser(), LogManager.CREATE,
					localisation.getString("lm_wf_create_notification")
						.replace("%s1", n.name != null ? n.name : ""), 0, null);
			response = Response.ok("{\"id\":" + newId + "}").build();
		} catch (Exception e) {
			log.log(Level.SEVERE, "Error creating notification", e);
			response = Response.serverError().entity(e.getMessage()).build();
		} finally {
			try { if (pstmtPid != null) pstmtPid.close(); } catch (SQLException e) {}
			try { if (pstmtIns != null) pstmtIns.close(); } catch (SQLException e) {}
			SDDataSource.closeConnection(connectionString, sd);
		}
		return response;
	}

	// ============================================================
	// GET /workflow/edit/taskgroups?ids=1,2
	// Returns task group details for the edit drawer.
	// ============================================================
	@Path("/edit/taskgroups")
	@GET
	@Produces(MediaType.APPLICATION_JSON)
	public Response getEditTaskGroups(@Context HttpServletRequest request,
			@QueryParam("ids") String idsParam) {

		Response response = null;
		String connectionString = "surveyKPI-Workflow-editTaskGroups-get";
		Connection sd = SDDataSource.getConnection(connectionString);
		a.isAuthorised(sd, request, request.getRemoteUser());

		String sql = "select tg.tg_id, tg.name, tg.source_s_id, tg.target_s_id, tg.rule, tg.p_id, "
				+ "s_src.display_name as src_survey_name, "
				+ "s_tgt.display_name as tgt_survey_name "
				+ "from task_group tg "
				+ "left join survey s_src on s_src.s_id = tg.source_s_id "
				+ "left join survey s_tgt on s_tgt.s_id = tg.target_s_id "
				+ "where tg.tg_id = any(?) "
				+ "and tg.p_id in (select p.id from project p, user_project up, users u "
				+ "    where p.id = up.p_id and up.u_id = u.id and u.ident = ? and p.o_id = u.o_id) "
				+ "order by tg.tg_id";

		PreparedStatement pstmt = null;
		Gson gson = new GsonBuilder().disableHtmlEscaping().create();
		try {
			Integer[] ids = parseIds(idsParam);
			if (ids.length == 0) {
				return Response.ok("[]").build();
			}
			Array arr = sd.createArrayOf("integer", ids);
			pstmt = sd.prepareStatement(sql);
			pstmt.setArray(1, arr);
			pstmt.setString(2, request.getRemoteUser());
			ResultSet rs = pstmt.executeQuery();
			List<WorkflowEditTG> list = new ArrayList<>();
			while (rs.next()) {
				WorkflowEditTG tg = new WorkflowEditTG();
				tg.tgId            = rs.getInt("tg_id");
				tg.name            = rs.getString("name");
				tg.sourceSurveyId  = rs.getInt("source_s_id");
				tg.sourceSurveyName = rs.getString("src_survey_name");
				tg.targetSurveyId  = rs.getInt("target_s_id");
				tg.targetSurveyName = rs.getString("tgt_survey_name");
				tg.projectId       = rs.getInt("p_id");
				// Derive filter and assignee from rule JSON
				String ruleJson = rs.getString("rule");
				if (ruleJson != null) {
					org.smap.sdal.model.AssignFromSurvey afs =
						gson.fromJson(ruleJson, org.smap.sdal.model.AssignFromSurvey.class);
					if (afs != null) {
						if (afs.filter != null) {
							tg.filter = afs.filter.advanced != null
									? afs.filter.advanced : afs.filter.qText;
						}
						// Derive assignee fields
						if (afs.assign_data != null && !afs.assign_data.trim().isEmpty()) {
							tg.remoteUser = "_data";
							tg.assignData = afs.assign_data;
						} else if (afs.emails != null && !afs.emails.trim().isEmpty()) {
							tg.remoteUser = afs.emails.trim();
						} else if (afs.role_id > 0) {
							tg.roleId     = afs.role_id;
							tg.remoteUser = lookupRole(sd, afs.role_id);
						} else if (afs.user_id > 0) {
							tg.userId     = afs.user_id;
							tg.remoteUser = lookupUser(sd, afs.user_id);
						}
					}
				}
				list.add(tg);
			}
			response = Response.ok(gson.toJson(list)).build();
		} catch (Exception e) {
			log.log(Level.SEVERE, "Error getting task groups for edit", e);
			response = Response.serverError().entity(e.getMessage()).build();
		} finally {
			try { if (pstmt != null) pstmt.close(); } catch (SQLException e) {}
			SDDataSource.closeConnection(connectionString, sd);
		}
		return response;
	}

	// ============================================================
	// PUT /workflow/edit/taskgroups
	// Saves a batch of updated task groups (filter only; use Advanced for assignee).
	// ============================================================
	@Path("/edit/taskgroups")
	@PUT
	@Consumes(MediaType.APPLICATION_JSON)
	public Response updateTaskGroups(@Context HttpServletRequest request, String body) {

		Response response = null;
		String connectionString = "surveyKPI-Workflow-editTaskGroups-put";
		Connection sd = SDDataSource.getConnection(connectionString);
		a.isAuthorised(sd, request, request.getRemoteUser());

		Gson gson = new GsonBuilder().disableHtmlEscaping().create();
		List<WorkflowEditTG> tgs = gson.fromJson(body,
				new TypeToken<List<WorkflowEditTG>>(){}.getType());

		PreparedStatement pstmtGet = null;
		PreparedStatement pstmtUpd = null;
		PreparedStatement pstmtGetPid = null;
		try {
			String sqlGet = "select rule, target_s_id, source_s_id from task_group where tg_id = ? "
					+ "and p_id in (select p.id from project p, user_project up, users u "
					+ "    where p.id = up.p_id and up.u_id = u.id and u.ident = ? and p.o_id = u.o_id)";
			String sqlUpd = "update task_group set name = ?, rule = ?, target_s_id = ?, p_id = ? where tg_id = ? "
					+ "and p_id in (select p.id from project p, user_project up, users u "
					+ "    where p.id = up.p_id and up.u_id = u.id and u.ident = ? and p.o_id = u.o_id)";

			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);

			pstmtGet    = sd.prepareStatement(sqlGet);
			pstmtUpd    = sd.prepareStatement(sqlUpd);
			pstmtGetPid = sd.prepareStatement(
					"select s.p_id from survey s "
					+ "join project p on p.id = s.p_id "
					+ "join users u on u.o_id = p.o_id "
					+ "where s.s_id = ? and u.ident = ? and not s.deleted");

			for (WorkflowEditTG tg : tgs) {
				// Fetch and update the rule JSON (preserving fields we don't edit)
				pstmtGet.setInt(1, tg.tgId);
				pstmtGet.setString(2, request.getRemoteUser());
				ResultSet rs = pstmtGet.executeQuery();
				org.smap.sdal.model.AssignFromSurvey afs = new org.smap.sdal.model.AssignFromSurvey();
				int existingTargetSId = 0;
				int sourceSId = 0;
				if (rs.next()) {
					String existing = rs.getString("rule");
					existingTargetSId = rs.getInt("target_s_id");
					sourceSId = rs.getInt("source_s_id");
					if (existing != null) {
						org.smap.sdal.model.AssignFromSurvey parsed =
							gson.fromJson(existing, org.smap.sdal.model.AssignFromSurvey.class);
						if (parsed != null) afs = parsed;
					}
				}
				rs.close();

				// Update filter in the rule
				if (tg.filter != null && !tg.filter.trim().isEmpty()) {
					if (afs.filter == null) {
						afs.filter = new org.smap.sdal.model.SqlWhereClause();
					}
					afs.filter.advanced = tg.filter;
				} else {
					afs.filter = null;
				}

				// Update target survey if provided
				int newTargetSId = tg.targetSurveyId > 0 ? tg.targetSurveyId : existingTargetSId;
				afs.target_survey_id = newTargetSId;

				// Update assignee — clear all and set only the selected type
				String existingAssignData = afs.assign_data;
				afs.role_id    = 0;
				afs.user_id    = 0;
				afs.emails     = null;
				afs.assign_data = null;
				if (tg.roleId > 0) {
					afs.role_id = tg.roleId;
				} else if (tg.userId > 0) {
					afs.user_id = tg.userId;
				} else if ("_data".equals(tg.remoteUser)) {
					// This page does not edit the rule that takes the assignee from the data, so keep it
					afs.assign_data = existingAssignData;
				} else if (tg.remoteUser != null && !tg.remoteUser.trim().isEmpty()) {
					afs.emails = tg.remoteUser.trim();
				}
				// If none set → unassigned (all cleared above)

				// Resolve the project from the target survey (may differ from source project)
				int newProjectId = tg.projectId;
				if (newTargetSId > 0) {
					pstmtGetPid.setInt(1, newTargetSId);
					pstmtGetPid.setString(2, request.getRemoteUser());
					ResultSet rsp = pstmtGetPid.executeQuery();
					if (rsp.next()) newProjectId = rsp.getInt(1);
					rsp.close();
				}

				String ruleJson = gson.toJson(afs);
				new TaskManager(localisation, "UTC").checkRule(sd, ruleJson, sourceSId, tg.tgId);

				pstmtUpd.setString(1, tg.name);
				pstmtUpd.setString(2, ruleJson);
				pstmtUpd.setInt(3, newTargetSId);
				pstmtUpd.setInt(4, newProjectId);
				pstmtUpd.setInt(5, tg.tgId);
				pstmtUpd.setString(6, request.getRemoteUser());
				pstmtUpd.executeUpdate();
				lm.writeLog(sd, tg.sourceSurveyId, request.getRemoteUser(), LogManager.CREATE,
						localisation.getString("lm_wf_update_taskgroup")
							.replace("%s1", tg.name != null ? tg.name : "")
							.replace("%s2", String.valueOf(tg.tgId)), 0, null);
			}
			response = Response.ok().build();
		} catch (Exception e) {
			log.log(Level.SEVERE, "Error updating task groups", e);
			response = Response.serverError().entity(e.getMessage()).build();
		} finally {
			try { if (pstmtGet    != null) pstmtGet.close();    } catch (SQLException e) {}
			try { if (pstmtUpd    != null) pstmtUpd.close();    } catch (SQLException e) {}
			try { if (pstmtGetPid != null) pstmtGetPid.close(); } catch (SQLException e) {}
			SDDataSource.closeConnection(connectionString, sd);
		}
		return response;
	}

	// ============================================================
	// DELETE /workflow/edit/taskgroup/{id}
	// Deletes a task group and its associated forward record(s).
	// ============================================================
	@Path("/edit/taskgroup/{id}")
	@DELETE
	public Response deleteTaskGroup(@Context HttpServletRequest request,
			@PathParam("id") int id) {

		Response response = null;
		String connectionString = "surveyKPI-Workflow-editTaskGroup-delete";
		Connection sd = SDDataSource.getConnection(connectionString);
		a.isAuthorised(sd, request, request.getRemoteUser());

		PreparedStatement pstmtFwd = null;
		PreparedStatement pstmtTG  = null;
		try {
			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
			// Delete forward records linked to this task group (scoped to user's projects)
			pstmtFwd = sd.prepareStatement(
					"delete from forward where tg_id = ? "
					+ "and tg_id in (select tg_id from task_group where p_id in "
					+ "  (select p.id from project p, user_project up, users u "
					+ "   where p.id = up.p_id and up.u_id = u.id and u.ident = ? and p.o_id = u.o_id))");
			pstmtFwd.setInt(1, id);
			pstmtFwd.setString(2, request.getRemoteUser());
			pstmtFwd.executeUpdate();

			// Delete the task group itself (checking project access)
			pstmtTG = sd.prepareStatement(
					"delete from task_group where tg_id = ? "
					+ "and p_id in (select p.id from project p, user_project up, users u "
					+ "    where p.id = up.p_id and up.u_id = u.id and u.ident = ? and p.o_id = u.o_id)");
			pstmtTG.setInt(1, id);
			pstmtTG.setString(2, request.getRemoteUser());
			pstmtTG.executeUpdate();
			lm.writeLog(sd, 0, request.getRemoteUser(), LogManager.DELETE,
					localisation.getString("lm_wf_delete_taskgroup").replace("%s1", String.valueOf(id)), 0, null);
			response = Response.ok().build();
		} catch (Exception e) {
			log.log(Level.SEVERE, "Error deleting task group " + id, e);
			response = Response.serverError().entity(e.getMessage()).build();
		} finally {
			try { if (pstmtFwd != null) pstmtFwd.close(); } catch (SQLException e) {}
			try { if (pstmtTG  != null) pstmtTG.close();  } catch (SQLException e) {}
			SDDataSource.closeConnection(connectionString, sd);
		}
		return response;
	}

	// ============================================================
	// POST /workflow/edit/taskgroup
	// Creates a new task group from the simplified edit model.
	// ============================================================
	@Path("/edit/taskgroup")
	@POST
	@Consumes(MediaType.APPLICATION_JSON)
	@Produces(MediaType.APPLICATION_JSON)
	public Response createTaskGroup(@Context HttpServletRequest request, String body) {

		Response response = null;
		String connectionString = "surveyKPI-Workflow-editTaskGroup-post";
		Connection sd = SDDataSource.getConnection(connectionString);
		a.isAuthorised(sd, request, request.getRemoteUser());

		Gson gson = new GsonBuilder().disableHtmlEscaping().create();
		WorkflowEditTG tg = gson.fromJson(body, WorkflowEditTG.class);

		PreparedStatement pstmtPid = null;
		PreparedStatement pstmtIns = null;
		try {
			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
			// Project comes from the target survey, not the source — validate org membership
			String sqlOrgSurvey = "select s.p_id from survey s "
					+ "join project p on p.id = s.p_id "
					+ "join users u on u.o_id = p.o_id "
					+ "where s.s_id = ? and u.ident = ? and not s.deleted";
			if (tg.targetSurveyId > 0) {
				pstmtPid = sd.prepareStatement(sqlOrgSurvey);
				pstmtPid.setInt(1, tg.targetSurveyId);
				pstmtPid.setString(2, request.getRemoteUser());
				ResultSet rs = pstmtPid.executeQuery();
				if (rs.next()) tg.projectId = rs.getInt(1);
				else { return Response.status(Response.Status.FORBIDDEN).entity("Survey not accessible").build(); }
				rs.close();
			} else if (tg.sourceSurveyId > 0) {
				pstmtPid = sd.prepareStatement(sqlOrgSurvey);
				pstmtPid.setInt(1, tg.sourceSurveyId);
				pstmtPid.setString(2, request.getRemoteUser());
				ResultSet rs = pstmtPid.executeQuery();
				if (rs.next()) tg.projectId = rs.getInt(1);
				else { return Response.status(Response.Status.FORBIDDEN).entity("Survey not accessible").build(); }
				rs.close();
			}

			org.smap.sdal.model.AssignFromSurvey afs = new org.smap.sdal.model.AssignFromSurvey();
			afs.task_group_name  = tg.name;
			afs.source_survey_id = tg.sourceSurveyId;
			afs.target_survey_id = tg.targetSurveyId;
			afs.add_future       = true;
			afs.add_current      = false;
			if (tg.roleId > 0) {
				afs.role_id = tg.roleId;
			} else if (tg.userId > 0) {
				afs.user_id = tg.userId;
			} else if (tg.remoteUser != null && !tg.remoteUser.trim().isEmpty()) {
				if ("_data".equals(tg.remoteUser)) {
					// There is no rule to take the assignee from, the step is left unassigned
				} else {
					afs.emails = tg.remoteUser;
				}
			}
			if (tg.filter != null && !tg.filter.trim().isEmpty()) {
				afs.filter = new org.smap.sdal.model.SqlWhereClause();
				afs.filter.advanced = tg.filter;
			}

			new TaskManager(localisation, "UTC").checkRule(sd, gson.toJson(afs), tg.sourceSurveyId, 0);

			String sql = "insert into task_group(name, p_id, source_s_id, target_s_id, rule, "
					+ "address_params, dl_dist, complete_all, assign_auto, wf_prev_node_id) "
					+ "values(?, ?, ?, ?, ?::jsonb, '[]', 0, false, false, ?) returning tg_id";
			pstmtIns = sd.prepareStatement(sql);
			pstmtIns.setString(1, tg.name != null ? tg.name : "");
			pstmtIns.setInt(2, tg.projectId);
			pstmtIns.setInt(3, tg.sourceSurveyId);
			pstmtIns.setInt(4, tg.targetSurveyId);
			pstmtIns.setString(5, gson.toJson(afs));
			pstmtIns.setString(6, tg.wfPrevNodeId);
			ResultSet rs = pstmtIns.executeQuery();
			int newId = rs.next() ? rs.getInt(1) : 0;
			lm.writeLog(sd, tg.sourceSurveyId, request.getRemoteUser(), LogManager.CREATE,
					localisation.getString("lm_wf_create_taskgroup")
						.replace("%s1", tg.name != null ? tg.name : ""), 0, null);
			response = Response.ok("{\"tgId\":" + newId + "}").build();
		} catch (Exception e) {
			log.log(Level.SEVERE, "Error creating task group", e);
			response = Response.serverError().entity(e.getMessage()).build();
		} finally {
			try { if (pstmtPid != null) pstmtPid.close(); } catch (SQLException e) {}
			try { if (pstmtIns != null) pstmtIns.close(); } catch (SQLException e) {}
			SDDataSource.closeConnection(connectionString, sd);
		}
		return response;
	}

	// ============================================================
	// POST /workflow/edit/form
	// Creates an explicit workflow start node for the given survey ident.
	// ============================================================
	@Path("/edit/form")
	@POST
	@Consumes(MediaType.APPLICATION_JSON)
	@Produces(MediaType.APPLICATION_JSON)
	public Response createForm(@Context HttpServletRequest request, String body) {

		Response response = null;
		String connectionString = "surveyKPI-Workflow-editForm-post";
		Connection sd = SDDataSource.getConnection(connectionString);
		a.isAuthorised(sd, request, request.getRemoteUser());

		Gson gson = new GsonBuilder().disableHtmlEscaping().create();
		WorkflowEditForm f = gson.fromJson(body, WorkflowEditForm.class);

		PreparedStatement pstmt = null;
		try {
			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
			String sql = "insert into workflow_start(s_ident, p_id) "
					+ "select s.ident, s.p_id from survey s "
					+ "join project p on p.id = s.p_id "
					+ "join user_project up on up.p_id = s.p_id "
					+ "join users u on u.id = up.u_id "
					+ "where s.ident = ? and u.ident = ? and not s.deleted and p.o_id = u.o_id "
					+ "returning id";
			pstmt = sd.prepareStatement(sql);
			pstmt.setString(1, f.sIdent);
			pstmt.setString(2, request.getRemoteUser());
			ResultSet rs = pstmt.executeQuery();
			int newId = rs.next() ? rs.getInt(1) : 0;
			lm.writeLog(sd, 0, request.getRemoteUser(), LogManager.CREATE,
					localisation.getString("lm_wf_create_form").replace("%s1", f.sIdent != null ? f.sIdent : ""), 0, null);
			response = Response.ok("{\"id\":" + newId + "}").build();
		} catch (Exception e) {
			log.log(Level.SEVERE, "Error creating workflow start form", e);
			response = Response.serverError().entity(e.getMessage()).build();
		} finally {
			try { if (pstmt != null) pstmt.close(); } catch (SQLException e) {}
			SDDataSource.closeConnection(connectionString, sd);
		}
		return response;
	}

	// ============================================================
	// POST /workflow/edit/scheduled
	// Creates a periodic start step: a forward record with trigger=periodic and
	// target=email (no recipients yet) that emails the chosen report on schedule.
	// Rendered on the canvas as a Scheduled node linked to an Email node.
	// ============================================================
	@Path("/edit/scheduled")
	@POST
	@Consumes(MediaType.APPLICATION_JSON)
	@Produces(MediaType.APPLICATION_JSON)
	public Response createScheduled(@Context HttpServletRequest request, String body) {

		Response response = null;
		String connectionString = "surveyKPI-Workflow-editScheduled-post";
		Connection sd = SDDataSource.getConnection(connectionString);
		a.isAuthorised(sd, request, request.getRemoteUser());

		Gson gson = new GsonBuilder().disableHtmlEscaping().create();
		WorkflowEditScheduled s = gson.fromJson(body, WorkflowEditScheduled.class);

		try {
			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);

			Notification n = new Notification();
			n.trigger          = "periodic";
			n.target           = "email";
			n.enabled          = true;
			n.p_id             = s.projectId;
			// forward.name holds the user label; the report is identified by r_id / report_type
			n.name             = (s.label != null && !s.label.trim().isEmpty()) ? s.label.trim()
					: (s.reportName != null ? s.reportName : "");
			n.r_id             = s.rId;
			n.periodic_period  = s.periodicPeriod;
			n.periodic_time    = s.periodicTime;
			n.periodic_week_day  = s.periodicWeekDay;
			n.periodic_month_day = s.periodicMonthDay;
			n.periodic_month     = s.periodicMonth;

			NotifyDetails nd = new NotifyDetails();
			nd.report_type = s.reportType;
			nd.emails      = new ArrayList<>();   // recipients added later via the Email node
			n.notifyDetails = nd;

			String tz = (s.tz != null && !s.tz.trim().isEmpty()) ? s.tz : "UTC";
			NotificationManager nm = new NotificationManager(localisation);
			int newId = nm.addNotification(sd, null, request.getRemoteUser(), n, tz);

			lm.writeLog(sd, 0, request.getRemoteUser(), LogManager.CREATE,
					localisation.getString("lm_wf_create_notification").replace("%s1", n.name), 0, null);
			response = Response.ok("{\"id\":" + newId + "}").build();
		} catch (Exception e) {
			log.log(Level.SEVERE, "Error creating scheduled workflow step", e);
			response = Response.serverError().entity(e.getMessage()).build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
		}
		return response;
	}

	// ============================================================
	// PUT /workflow/edit/scheduled
	// Updates an existing periodic start step: schedule, label and report.
	// Recipients (notify_details.emails) are preserved — they are owned by the
	// linked email node and edited separately.
	// ============================================================
	@Path("/edit/scheduled")
	@PUT
	@Consumes(MediaType.APPLICATION_JSON)
	public Response updateScheduled(@Context HttpServletRequest request, String body) {

		Response response = null;
		String connectionString = "surveyKPI-Workflow-editScheduled-put";
		Connection sd = SDDataSource.getConnection(connectionString);
		a.isAuthorised(sd, request, request.getRemoteUser());

		Gson gson = new GsonBuilder().disableHtmlEscaping().create();
		WorkflowEditScheduled s = gson.fromJson(body, WorkflowEditScheduled.class);

		PreparedStatement pstmtGet = null;
		PreparedStatement pstmtUpd = null;
		try {
			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);

			// Auth clause: forward must belong to a project the user can access
			String authClause = "and (p_id in (select p.id from project p, user_project up, users u "
					+ "    where p.id = up.p_id and up.u_id = u.id and u.ident = ? and p.o_id = u.o_id) "
					+ "  or s_id in (select s2.s_id from survey s2, project p, user_project up, users u "
					+ "    where s2.p_id = p.id and p.id = up.p_id and up.u_id = u.id and u.ident = ? and not s2.deleted and p.o_id = u.o_id))";

			// Preserve recipients: merge report_type into existing notify_details
			pstmtGet = sd.prepareStatement("select notify_details from forward where id = ? and trigger = 'periodic' " + authClause);
			pstmtGet.setInt(1, s.id);
			pstmtGet.setString(2, request.getRemoteUser());
			pstmtGet.setString(3, request.getRemoteUser());
			ResultSet rs = pstmtGet.executeQuery();
			NotifyDetails nd = new NotifyDetails();
			boolean found = false;
			if (rs.next()) {
				found = true;
				String existing = rs.getString("notify_details");
				if (existing != null) {
					NotifyDetails parsed = gson.fromJson(existing, NotifyDetails.class);
					if (parsed != null) nd = parsed;
				}
			}
			rs.close();
			if (!found) {
				return Response.status(Response.Status.NOT_FOUND).entity("scheduled step not found").build();
			}
			nd.report_type = s.reportType;

			String name = (s.label != null && !s.label.trim().isEmpty()) ? s.label.trim()
					: (s.reportName != null ? s.reportName : "");

			String tz = (s.tz != null && !s.tz.trim().isEmpty()) ? s.tz : "UTC";

			// Get the stored notification so that the detail of the change can be logged
			NotificationManager nm = new NotificationManager(localisation);
			Notification before = nm.getNotification(sd, s.id, tz);

			PeriodicTime pt = new PeriodicTime(s.periodicPeriod, tz);
			pt.setLocalTime(s.periodicTime, s.periodicWeekDay, s.periodicMonthDay, s.periodicMonth);

			String sqlUpd = "update forward set name = ?, r_id = ?, notify_details = ?, "
					+ "periodic_period = ?, periodic_time = ?, periodic_day_of_week = ?, "
					+ "periodic_day_of_month = ?, periodic_local_day_of_month = ?, "
					+ "periodic_month = ?, periodic_local_month = ?, updated = true "
					+ "where id = ? and trigger = 'periodic' " + authClause;
			pstmtUpd = sd.prepareStatement(sqlUpd);
			int idx = 1;
			pstmtUpd.setString(idx++, name);
			pstmtUpd.setInt(idx++, s.rId);
			pstmtUpd.setString(idx++, gson.toJson(nd));
			pstmtUpd.setString(idx++, s.periodicPeriod);
			pstmtUpd.setTime(idx++, pt.getUtcTime());
			pstmtUpd.setInt(idx++, pt.getUtcWeekday());
			pstmtUpd.setInt(idx++, pt.getUtcMonthday());	// UTC month day
			pstmtUpd.setInt(idx++, s.periodicMonthDay);		// local month day
			pstmtUpd.setInt(idx++, pt.getUtcMonth());		// UTC month
			pstmtUpd.setInt(idx++, s.periodicMonth);		// local month
			pstmtUpd.setInt(idx++, s.id);
			pstmtUpd.setString(idx++, request.getRemoteUser());
			pstmtUpd.setString(idx++, request.getRemoteUser());
			pstmtUpd.executeUpdate();

			lm.writeLog(sd, 0, request.getRemoteUser(), LogManager.CREATE,
					localisation.getString("lm_wf_update_notification")
						.replace("%s1", name)
						.replace("%s2", nm.getNotificationChanges(sd, before,
								nm.getNotification(sd, s.id, tz))), 0, null);
			response = Response.ok().build();
		} catch (Exception e) {
			log.log(Level.SEVERE, "Error updating scheduled workflow step", e);
			response = Response.serverError().entity(e.getMessage()).build();
		} finally {
			try { if (pstmtGet != null) pstmtGet.close(); } catch (SQLException e) {}
			try { if (pstmtUpd != null) pstmtUpd.close(); } catch (SQLException e) {}
			SDDataSource.closeConnection(connectionString, sd);
		}
		return response;
	}

	// ============================================================
	// DELETE /workflow/edit/form/{id}
	// Deletes a workflow_start record.
	// ============================================================
	@Path("/edit/form/{id}")
	@DELETE
	public Response deleteForm(@Context HttpServletRequest request,
			@PathParam("id") int id) {

		Response response = null;
		String connectionString = "surveyKPI-Workflow-editForm-delete";
		Connection sd = SDDataSource.getConnection(connectionString);
		a.isAuthorised(sd, request, request.getRemoteUser());

		PreparedStatement pstmt = null;
		try {
			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
			String sql = "delete from workflow_start where id = ? "
					+ "and p_id in (select p.id from project p, user_project up, users u "
					+ "    where p.id = up.p_id and up.u_id = u.id and u.ident = ? and p.o_id = u.o_id)";
			pstmt = sd.prepareStatement(sql);
			pstmt.setInt(1, id);
			pstmt.setString(2, request.getRemoteUser());
			pstmt.executeUpdate();
			lm.writeLog(sd, 0, request.getRemoteUser(), LogManager.DELETE,
					localisation.getString("lm_wf_delete_form").replace("%s1", String.valueOf(id)), 0, null);
			response = Response.ok().build();
		} catch (Exception e) {
			log.log(Level.SEVERE, "Error deleting workflow start form " + id, e);
			response = Response.serverError().entity(e.getMessage()).build();
		} finally {
			try { if (pstmt != null) pstmt.close(); } catch (SQLException e) {}
			SDDataSource.closeConnection(connectionString, sd);
		}
		return response;
	}

	// ============================================================
	// Helpers
	// ============================================================

	private static Integer[] parseIds(String idsParam) {
		if (idsParam == null || idsParam.trim().isEmpty()) return new Integer[0];
		String[] parts = idsParam.split(",");
		Integer[] ids = new Integer[parts.length];
		for (int i = 0; i < parts.length; i++) {
			try { ids[i] = Integer.parseInt(parts[i].trim()); }
			catch (NumberFormatException e) { ids[i] = 0; }
		}
		return ids;
	}

	private String lookupRole(Connection sd, int roleId) {
		try (PreparedStatement ps = sd.prepareStatement("select name from roles where id = ?")) {
			ps.setInt(1, roleId);
			ResultSet rs = ps.executeQuery();
			return rs.next() ? rs.getString(1) : null;
		} catch (SQLException e) { return null; }
	}

	private String lookupUser(Connection sd, int userId) {
		try (PreparedStatement ps = sd.prepareStatement("select ident from users where id = ?")) {
			ps.setInt(1, userId);
			ResultSet rs = ps.executeQuery();
			return rs.next() ? rs.getString(1) : null;
		} catch (SQLException e) { return null; }
	}
}
