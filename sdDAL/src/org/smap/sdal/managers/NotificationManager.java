package org.smap.sdal.managers;

import java.io.File;
import java.io.FileOutputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.sql.Connection;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDateTime;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.ResourceBundle;
import java.util.TimeZone;
import java.util.UUID;
import java.util.logging.Level;
import java.util.logging.Logger;

import jakarta.mail.internet.InternetAddress;
import org.codehaus.jettison.json.JSONArray;
import org.smap.notifications.interfaces.EmitAwsSMS;
import org.smap.notifications.interfaces.EmitSMS;
import org.smap.sdal.Utilities.EmailDeferredException;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.Utilities.PdfUtilities;
import org.smap.sdal.Utilities.ResultsDataSource;
import org.smap.sdal.Utilities.UtilityMethodsEmail;
import org.smap.sdal.constants.SmapServerMeta;
import org.smap.sdal.model.Action;
import org.smap.sdal.model.CaseConversation;
import org.smap.sdal.model.ConversationItemDetails;
import org.smap.sdal.model.EmailServer;
import org.smap.sdal.model.Notification;
import org.smap.sdal.model.NotifyDetails;
import org.smap.sdal.model.Organisation;
import org.smap.sdal.model.ServerData;
import org.smap.sdal.model.PeriodicTime;
import org.smap.sdal.model.ReportParameters;
import org.smap.sdal.model.SendEmailResponse;
import org.smap.sdal.model.SubmissionMessage;
import org.smap.sdal.model.SubscriptionStatus;
import org.smap.sdal.model.Survey;
import org.smap.sdal.model.TaskListGeoJson;
import org.smap.sdal.model.TaskProperties;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

/*****************************************************************************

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

 ******************************************************************************/

/*
 * Manage the table that stores details on the forwarding of data onto other systems
 */
public class NotificationManager {

	public static final String TRIGGER_SUBMISSION = "submission";
	public static final String TRIGGER_CONFLICT = "conflict";
	public static final String TRIGGER_REOPENED = "case_reopened";	// A change of status opened a closed case again		// A save changed answers somebody else had changed since the record was opened
	public static String TOPIC_CM_ALERT = "cm_alert";			// Data: SubmissionMessage
	public static String TOPIC_SUBMISSION = "submission";		// Data: SubmissionMessage
	public static String TOPIC_PERIODIC = "periodic";			// Data: PeriodicMessage
	public static String TOPIC_EMAIL_TASK = "email_task";		// Data: EmailTaskMessage
	public static String TOPIC_TASK = "task";					// Data: TaskMessage
	public static String TOPIC_PROJECT = "project";				// Data: ProjectMessage
	public static String TOPIC_RESOURCE = "resource";			// Data: OrgResourceMessage
	public static String TOPIC_SERVER_CALC = "server_calc";		// Data: SubmissionMessage
	public static String TOPIC_SURVEY = "survey";				// Data: SurveyMessage
	public static String TOPIC_USER = "user";					// Data: String: user ident
	public static String TOPIC_REMINDER = "reminder";			// Data: SubmissionMessage
	public static String TOPIC_MAILOUT = "mailout";				// Data: MailoutMessage

	/*
	 * Notification log statuses.  Success and error are outcomes; waiting is a notification
	 * that has not been sent yet and has not failed either, which is what a message that is
	 * being deferred by a relay looks like from the monitor.
	 */
	public static String STATUS_SUCCESS = "success";
	public static String STATUS_ERROR = "error";
	public static String STATUS_WAITING = "waiting";
	
	private static Logger log =
			Logger.getLogger(NotificationManager.class.getName());

	LogManager lm = new LogManager();		// Application log

	private static int MAX_LOG_VALUE = 100;		// Truncate long values written to the log

	// Columns and joins needed by addToList().  Callers add their own where clause
	private static String SQL_SELECT_NOTIFICATION = "select f.id, f.s_id, f.enabled, "
			+ "f.remote_host, f.remote_user,"
			+ "f.trigger, f.target, s.display_name, f.notify_details, f.filter, f.name,"
			+ "f.tg_id, f.period, f.update_survey, f.update_question, f.update_value, f.alert_id,"
			+ "f.p_id, f.periodic_time, f.periodic_period, f.periodic_day_of_week, "
			+ "f.periodic_day_of_month, "
			+ "f.periodic_local_day_of_month,"
			+ "f.periodic_month, "
			+ "f.periodic_local_month,"
			+ "f.r_id,"
			+ "f.bundle, f.bundle_ident,"
			+ "a.name as alert_name,"
			+ "s2.display_name as bundle_name "
			+ "from forward f "
			+ "left outer join survey s "
			+ "on s.s_id = f.s_id "
			+ "left outer join survey s2 "
			+ "on s2.ident = f.bundle_ident "
			+ "left outer join cms_alert a "
			+ "on a.id = f.alert_id ";

	private ResourceBundle localisation;

	public NotificationManager(ResourceBundle l) {
		localisation = l;
	}

	/*
	 * Refuse a filter that will not work.  A filter that has not changed is left for the operational
	 * issues report, so a notification whose filter a survey change broke can still be turned off.
	 */
	private void checkFilter(Connection sd, Notification n, Notification existing) throws Exception {
		if(n.filter == null || n.filter.trim().length() == 0) {
			return;
		}
		if(existing != null && n.filter.equals(existing.filter) && n.s_id == existing.s_id
				&& n.bundle == existing.bundle && Objects.equals(n.bundle_ident, existing.bundle_ident)) {
			return;
		}
		String groupSurveyIdent = n.bundle ? n.bundle_ident : GeneralUtilityMethods.getGroupSurveyIdent(sd, n.s_id);
		checkFilter(sd, groupSurveyIdent, n.trigger, n.filter);
	}

	/*
	 * Refuse a filter that will not work against a bundle, for pages that save notifications themselves
	 */
	public void checkFilter(Connection sd, String groupSurveyIdent, String trigger, String filter) throws Exception {
		if(groupSurveyIdent == null || filter == null || filter.trim().length() == 0) {
			return;		// Not for a survey, nothing to check it against
		}
		String requester = "NotificationManager - check filter";
		Connection cResults = ResultsDataSource.getConnection(requester);
		try {
			// A server calculation notification looks at the main form only
			new ServerExpressionValidator(localisation).validate(sd, cResults, groupSurveyIdent,
					"server_calc".equals(trigger), filter, ServerExpressionValidator.CONDITION,
					localisation.getString("se_w_notification"));
		} finally {
			ResultsDataSource.closeConnection(requester, cResults);
		}
	}

	/*
	 * Add a record to the notification table
	 */
	public int addNotification(Connection sd, PreparedStatement pstmt, String user,
			Notification n, String tz) throws Exception {

		checkFilter(sd, n, null);

		String sql = "insert into forward(" +
				" s_id, enabled, " +
				" remote_host, remote_user, remote_password, notify_details, "
				+ "trigger, target, filter, name, tg_id, period, update_survey, update_question, update_value,"
				+ "alert_id, "
				+ "p_id, periodic_time, periodic_period, periodic_day_of_week, "
				+ "periodic_day_of_month, periodic_local_day_of_month,"
				+ "periodic_month, periodic_local_month,"
				+ "r_id, updated,"
				+ "bundle, bundle_ident) " +
				" values (?, ?, ?, ?, ?, ?"
				+ ", ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,"
				+ "?, ?, ?, ?, ?, ?, ?, ?, ?, 'true',"
				+ "?, ?)";

		try {if (pstmt != null) { pstmt.close();}} catch (SQLException e) {}

		Gson gson = new GsonBuilder().disableHtmlEscaping().create();
		String notifyDetails = gson.toJson(n.notifyDetails);

		int idx = 1;
		pstmt = sd.prepareStatement(sql, Statement.RETURN_GENERATED_KEYS);
		pstmt.setInt(idx++, n.s_id);
		pstmt.setBoolean(idx++, n.enabled);
		pstmt.setString(idx++, n.remote_host);
		pstmt.setString(idx++, n.remote_user);
		pstmt.setString(idx++, n.remote_password);
		pstmt.setString(idx++, notifyDetails);
		pstmt.setString(idx++, n.trigger);
		pstmt.setString(idx++, n.target);
		pstmt.setString(idx++, n.filter);
		pstmt.setString(idx++, n.name);
		pstmt.setInt(idx++, n.tgId);
		pstmt.setString(idx++, n.period);
		pstmt.setString(idx++, n.updateSurvey);
		pstmt.setString(idx++, n.updateQuestion);
		pstmt.setString(idx++, n.updateValue);
		pstmt.setInt(idx++, n.alert_id);
		
		/*
		 * Periodic Values
		 */
		PeriodicTime pt = new PeriodicTime(n.periodic_period, tz);
		pt.setLocalTime(n.periodic_time, n.periodic_week_day, n.periodic_month_day, n.periodic_month);
		
		pstmt.setInt(idx++, n.p_id);
		pstmt.setTime(idx++, pt.getUtcTime());
		pstmt.setString(idx++, n.periodic_period);
		pstmt.setInt(idx++, pt.getUtcWeekday());
		pstmt.setInt(idx++, pt.getUtcMonthday());		// Save UTC month day
		pstmt.setInt(idx++, n.periodic_month_day);		// Save local month day
		pstmt.setInt(idx++, pt.getUtcMonth());
		pstmt.setInt(idx++, n.periodic_month);			// Save local month
		pstmt.setInt(idx++, n.r_id);
		pstmt.setBoolean(idx++, n.bundle);
		pstmt.setString(idx++, n.bundle_ident);
		
		pstmt.executeUpdate();

		int newId = -1;
		ResultSet generatedKeys = pstmt.getGeneratedKeys();
		if (generatedKeys.next()) {
			newId = generatedKeys.getInt(1);
		}

		// Log the add event
		String logMessage = localisation.getString("lm_added_notification");
		if(n.name == null) {
			n.name = "";
		}
		logMessage = logMessage.replace("%s1", n.name);
		lm.writeLog(sd, n.s_id, user, LogManager.CREATE, logMessage, 0, null);

		return newId;
	}

	/*
	 * Update a record to the forwarding table
	 * A password may need to be updated if the target is a webhook
	 */
	public void updateNotification(Connection sd, PreparedStatement pstmt, String user,
			Notification n, String tz) throws Exception {

		Notification existing = getNotification(sd, n.id, tz);		// Get the current values so that changes can be logged
		checkFilter(sd, n, existing);

		String sql = null;
		if(n.update_password) {
			sql = "update forward set "
					+ "s_id = ?, "
					+ "enabled = ?, "
					+ "remote_host = ?, "
					+ "remote_user = ?, "
					+ "notify_details = ?, "
					+ "trigger = ?, "
					+ "target = ?, "
					+ "filter = ?, "
					+ "name = ?, "
					+ "tg_id = ?, "
					+ "period = ?, "
					+ "update_survey = ?, "
					+ "update_question = ?, "
					+ "update_value = ?,"
					+ "alert_id = ?,"
					+ "remote_password = ?, "
					+ "p_id = ?, "
					+ "periodic_time = ?, "
					+ "periodic_period = ?, "
					+ "periodic_day_of_week = ?, "
					+ "periodic_day_of_month = ?, "
					+ "periodic_local_day_of_month = ?, "
					+ "periodic_month = ?, "
					+ "periodic_local_month = ?, "
					+ "r_id = ?, "
					+ "updated = 'true',"
					+ "bundle = ?,"
					+ "bundle_ident = ? "
					+ "where id = ?";
		} else {
			sql = "update forward set "
					+ "s_id = ?, "
					+ "enabled = ?, "
					+ "remote_host = ?, "
					+ "remote_user = ?, "
					+ "notify_details = ?, "
					+ "trigger = ?, "
					+ "target = ?, "
					+ "filter = ?, "
					+ "name = ?, "
					+ "tg_id = ?, "
					+ "period = ?, "
					+ "update_survey = ?, "
					+ "update_question = ?, "
					+ "update_value = ?, "
					+ "alert_id = ?, "
					+ "p_id = ?, "
					+ "periodic_time = ?, "
					+ "periodic_period = ?, "
					+ "periodic_day_of_week = ?, "
					+ "periodic_day_of_month = ?, "
					+ "periodic_local_day_of_month = ?, "
					+ "periodic_month = ?, "
					+ "periodic_local_month = ?, "
					+ "r_id = ?,"
					+ "updated = 'true',"
					+ "bundle = ?,"
					+ "bundle_ident = ? "
					+ "where id = ?";
		}

		Gson gson = new GsonBuilder().disableHtmlEscaping().create();
		String notifyDetails = gson.toJson(n.notifyDetails);

		int idx = 1;
		try {if (pstmt != null) { pstmt.close();}} catch (SQLException e) {}
		pstmt = sd.prepareStatement(sql);	 			
		pstmt.setInt(idx++, n.s_id);
		pstmt.setBoolean(idx++, n.enabled);
		pstmt.setString(idx++, n.remote_host);
		pstmt.setString(idx++, n.remote_user);
		pstmt.setString(idx++, notifyDetails);
		pstmt.setString(idx++, n.trigger);
		pstmt.setString(idx++, n.target);
		pstmt.setString(idx++, n.filter);
		pstmt.setString(idx++, n.name);
		pstmt.setInt(idx++, n.tgId);
		pstmt.setString(idx++, n.period);
		pstmt.setString(idx++, n.updateSurvey);
		pstmt.setString(idx++, n.updateQuestion);
		pstmt.setString(idx++, n.updateValue);
		pstmt.setInt(idx++, n.alert_id);
		if(n.update_password) {
			pstmt.setString(idx++, n.remote_password);
		} 
		
		/*
		 * Periodic Values
		 */
		PeriodicTime pt = new PeriodicTime(n.periodic_period, tz);
		pt.setLocalTime(n.periodic_time, n.periodic_week_day, n.periodic_month_day, n.periodic_month);
		
		pstmt.setInt(idx++, n.p_id);
		pstmt.setTime(idx++, pt.getUtcTime());
		pstmt.setString(idx++, n.periodic_period);
		pstmt.setInt(idx++, pt.getUtcWeekday());
		pstmt.setInt(idx++, pt.getUtcMonthday());
		pstmt.setInt(idx++, n.periodic_month_day);	// Original local value
		pstmt.setInt(idx++, pt.getUtcMonth());	
		pstmt.setInt(idx++, n.periodic_month);		// Original local value
		pstmt.setInt(idx++, n.r_id);	
		pstmt.setBoolean(idx++, n.bundle);	
		pstmt.setString(idx++, n.bundle_ident);
		pstmt.setInt(idx++, n.id);
		
		log.fine("Update Notifications: " + pstmt.toString());
		pstmt.executeUpdate();

		// Log the change event including the detail of what was changed
		String logMessage = localisation.getString("lm_change_notification");
		if(n.name == null) {
			n.name = "";
		}
		logMessage = logMessage.replace("%s1", n.name);
		logMessage = logMessage.replace("%s2", getNotificationChanges(sd, existing, n));
		lm.writeLog(sd, n.s_id, user, LogManager.CREATE, logMessage, 0, null);
	}

	/*
	 * Describe the difference between the stored notification and the updated version so that
	 * the log shows what the user changed rather than just that a change was made
	 * Callers that do not update via updateNotification() can get the two versions by calling
	 * getNotification() before and after their update
	 */
	public String getNotificationChanges(Connection sd, Notification o, Notification n) {

		StringBuilder sb = new StringBuilder();

		if(o == null) {
			return localisation.getString("lm_nf_unknown");
		}

		NotifyDetails od = o.notifyDetails == null ? new NotifyDetails() : o.notifyDetails;
		NotifyDetails nd = n.notifyDetails == null ? new NotifyDetails() : n.notifyDetails;

		addChange(sb, "name", o.name, n.name);
		addChange(sb, "lm_nf_enabled", o.enabled, n.enabled);
		addChange(sb, "ar_survey", o.s_name, getSurveyName(sd, n.s_id));
		addChange(sb, "lm_nf_any_in_bundle", o.bundle, n.bundle);
		addChange(sb, "lm_nf_bundle", o.bundle_name, getSurveyNameFromIdent(sd, n.bundle_ident));
		addChange(sb, "a_trigger", o.trigger, n.trigger);
		addChange(sb, "a_target", o.target, n.target);
		addChange(sb, "filters", o.filter, n.filter);
		addChange(sb, "a_alert", o.alert_name, getAlertName(sd, n.alert_id));

		// Trigger specific
		if(isTrigger(o, n, "task_reminder")) {
			addChange(sb, "t_tg", getTaskGroupName(sd, o.tgId), getTaskGroupName(sd, n.tgId));
			addChange(sb, "lm_nf_period", o.period, n.period);
		}
		if(isTrigger(o, n, "periodic")) {
			addChange(sb, "lm_nf_schedule", getSchedule(o), getSchedule(n));
			addChange(sb, "lm_nf_report", o.r_id, n.r_id);
			addChange(sb, "lm_nf_report_type", od.report_type, nd.report_type);
		}
		if(isTrigger(o, n, "server_calc")) {
			addChange(sb, "lm_nf_calc_question", o.updateQuestion, n.updateQuestion);
			addChange(sb, "lm_nf_calc_value", o.updateValue, n.updateValue);
		}

		// Target specific
		if(isTarget(o, n, "email") || isTarget(o, n, "escalate")) {
			addChange(sb, "email", getList(od.emails), getList(nd.emails));
			addChange(sb, "a_eq", od.emailQuestionName, nd.emailQuestionName);
			addChange(sb, "a_eq2", od.emailMeta, nd.emailMeta);
			addChange(sb, "c_from", od.from, nd.from);
			addChange(sb, "lm_nf_subject", od.subject, nd.subject);
			addChange(sb, "lm_nf_content", od.content, nd.content);
			addChange(sb, "attach", od.attach, nd.attach);
			addChange(sb, "lm_nf_pdf_template", od.pdfTemplateId, nd.pdfTemplateId);
			addChange(sb, "lm_nf_references", od.include_references, nd.include_references);
			addChange(sb, "a_eqa", od.emailAssigned, nd.emailAssigned);
			addChange(sb, "lm_nf_launched", od.launched_only, nd.launched_only);
		}
		if(isTarget(o, n, "sms") || isTarget(o, n, "conversation")) {
			addChange(sb, "lm_nf_number", od.ourNumber, nd.ourNumber);
			addChange(sb, "lm_nf_channel", od.msgChannel, nd.msgChannel);
			addChange(sb, "lm_nf_content", od.content, nd.content);
		}
		if(isTarget(o, n, "webhook")) {
			addChange(sb, "lm_nf_callback", od.callback_url, nd.callback_url);
			addChange(sb, "lm_nf_host", o.remote_host, n.remote_host);
			if(n.update_password) {
				addDetail(sb, localisation.getString("lm_nf_password"));
			}
		}
		if(isTarget(o, n, "escalate") || isTarget(o, n, "reference")) {
			addChange(sb, "a_cs", getSurveyNameFromIdent(sd, od.survey_case),
					getSurveyNameFromIdent(sd, nd.survey_case));
			addChange(sb, "lm_nf_assign", getRemoteUserName(sd, o.remote_user), getRemoteUserName(sd, n.remote_user));
			addChange(sb, "lm_nf_assign_question", od.assign_question, nd.assign_question);
		}
		if(isTarget(o, n, "sharepoint_list")) {
			addChange(sb, "lm_nf_sp_list", od.sp_list_title, nd.sp_list_title);
			addChange(sb, "lm_nf_sp_operation", od.sp_operation, nd.sp_operation);
			addChange(sb, "lm_nf_sp_match_column", od.sp_match_column, nd.sp_match_column);
			addChange(sb, "lm_nf_sp_match_field", od.sp_match_field, nd.sp_match_field);
			Gson gson = new GsonBuilder().disableHtmlEscaping().create();
			addChange(sb, "lm_nf_sp_columns", gson.toJson(od.sp_column_map), gson.toJson(nd.sp_column_map));
		}

		return sb.length() == 0 ? localisation.getString("lm_nf_no_changes") : sb.toString();
	}

	private boolean isTrigger(Notification o, Notification n, String trigger) {
		return trigger.equals(o.trigger) || trigger.equals(n.trigger);
	}

	private boolean isTarget(Notification o, Notification n, String target) {
		return target.equals(o.target) || target.equals(n.target);
	}

	/*
	 * Add "label: old -> new" to the change list if the value has changed
	 */
	private void addChange(StringBuilder sb, String labelKey, String o, String n) {
		String oldValue = o == null ? "" : o.trim();
		String newValue = n == null ? "" : n.trim();
		if(!oldValue.equals(newValue)) {
			addDetail(sb, localisation.getString(labelKey) + ": \"" + abbreviate(oldValue)
					+ "\" -> \"" + abbreviate(newValue) + "\"");
		}
	}

	private void addChange(StringBuilder sb, String labelKey, boolean o, boolean n) {
		if(o != n) {
			addChange(sb, labelKey, localisation.getString(o ? "rep_yes" : "rep_no"),
					localisation.getString(n ? "rep_yes" : "rep_no"));
		}
	}

	private void addChange(StringBuilder sb, String labelKey, int o, int n) {
		if(o != n) {
			addChange(sb, labelKey, String.valueOf(o), String.valueOf(n));
		}
	}

	private void addDetail(StringBuilder sb, String detail) {
		if(sb.length() > 0) {
			sb.append("; ");
		}
		sb.append(detail);
	}

	/*
	 * Keep long values, such as the email content, readable in the log
	 */
	private String abbreviate(String in) {
		if(in != null && in.length() > MAX_LOG_VALUE) {
			return in.substring(0, MAX_LOG_VALUE) + "...";
		}
		return in;
	}

	private String getList(ArrayList<String> in) {
		return in == null ? "" : String.join(", ", in);
	}

	/*
	 * The periodic schedule is reported as a single value as the individual settings
	 * only make sense together
	 */
	private String getSchedule(Notification n) {
		StringBuilder sb = new StringBuilder();
		sb.append(n.periodic_period == null ? "" : n.periodic_period);
		sb.append(" ").append(n.periodic_time == null ? "" : n.periodic_time);
		if("weekly".equals(n.periodic_period)) {
			sb.append(" day of week: ").append(n.periodic_week_day);
		} else if("monthly".equals(n.periodic_period)) {
			sb.append(" day of month: ").append(n.periodic_month_day);
		} else if("yearly".equals(n.periodic_period) || "quarterly".equals(n.periodic_period)) {
			sb.append(" month: ").append(n.periodic_month).append(" day of month: ").append(n.periodic_month_day);
		}
		return sb.toString();
	}

	/*
	 * Get the name that the user sees for a user, role or one of the special assignment values
	 */
	private String getRemoteUserName(Connection sd, String remoteUser) {

		String name = null;

		if(remoteUser == null || remoteUser.equals("_none")) {
			return "";
		} else if(remoteUser.equals("_submitter")) {
			return "Submitter";
		} else if(remoteUser.equals("_data")) {
			return "From data";
		} else if(remoteUser.startsWith("_role:")) {
			int roleId = 0;
			try { roleId = Integer.parseInt(remoteUser.substring(6)); } catch(NumberFormatException ignored) {}
			if(roleId > 0) {
				name = getName(sd, "select name from role where id = ?", roleId);
			}
		} else {
			name = getName(sd, "select name from users where ident = ?", remoteUser);
			if(name == null) {
				name = remoteUser;
			}
		}
		return name;
	}

	private String getSurveyName(Connection sd, int sId) {
		return sId > 0 ? getName(sd, "select display_name from survey where s_id = ?", sId) : null;
	}

	private String getSurveyNameFromIdent(Connection sd, String ident) {
		return getName(sd, "select display_name from survey where ident = ?", ident);
	}

	private String getAlertName(Connection sd, int alertId) {
		return alertId > 0 ? getName(sd, "select name from cms_alert where id = ?", alertId) : null;
	}

	private String getTaskGroupName(Connection sd, int tgId) {
		return tgId > 0 ? getName(sd, "select name from task_group where tg_id = ?", tgId) : null;
	}

	/*
	 * Get a single name value.  Only used to make log messages readable hence errors are ignored
	 */
	private String getName(Connection sd, String sql, Object key) {

		String name = null;
		PreparedStatement pstmt = null;

		if(key == null) {
			return null;
		}
		try {
			pstmt = sd.prepareStatement(sql);
			if(key instanceof Integer) {
				pstmt.setInt(1, (Integer) key);
			} else {
				pstmt.setString(1, key.toString());
			}
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				name = rs.getString(1);
			}
		} catch (SQLException e) {
			log.info("Error getting name for log message: " + e.getMessage());
		} finally {
			try {if (pstmt != null) {pstmt.close();}} catch (SQLException e) {}
		}
		return name;
	}

	/*
	 * Get a single notification.  Used to compare the stored notification with an updated
	 * version so that the log can record what was changed
	 */
	public Notification getNotification(Connection sd, int id, String tz) throws Exception {

		ArrayList<Notification> notifications = new ArrayList<Notification>();
		PreparedStatement pstmt = null;

		try {
			pstmt = sd.prepareStatement(SQL_SELECT_NOTIFICATION + "where f.id = ?");
			pstmt.setInt(1, id);
			addToList(sd, pstmt.executeQuery(), notifications, false, false, tz);
		} finally {
			try {if (pstmt != null) {pstmt.close();}} catch (SQLException e) {}
		}

		return notifications.size() > 0 ? notifications.get(0) : null;
	}

	/*
	 * Get all Notifications that are accessible by the requesting user and in a specific project
	 */
	public ArrayList<Notification> getProjectNotifications(Connection sd, PreparedStatement pstmt,
			String user,
			int projectId,
			String tz) throws Exception {

		ArrayList<Notification> notifications = new ArrayList<Notification>();	// Results of request

		ResultSet resultSet = null;
		String sql = SQL_SELECT_NOTIFICATION
				+ "where (f.p_id = ? "
				+ "or f.s_id in (select s_id from survey s where s.p_id = ? and not s.deleted) "
				+ "or f.bundle_ident in (select group_survey_ident from survey s where s.p_id = ? and not s.deleted)) "
				+ "order by f.name, s.display_name asc";

		try {if (pstmt != null) { pstmt.close();}} catch (SQLException e) {}
		pstmt = sd.prepareStatement(sql);	 			

		pstmt.setInt(1, projectId);
		pstmt.setInt(2, projectId);
		pstmt.setInt(3, projectId);
		log.fine("Project Notifications: " + pstmt.toString());
		resultSet = pstmt.executeQuery();

		addToList(sd, resultSet, notifications, false, false, tz);

		return notifications;

	}

	/*
	 * Get all Notifications in the users organisation
	 */
	public ArrayList<Notification> getOrganisationNotifications(
			Connection sd, 
			PreparedStatement pstmt,
			int oId,
			String tz) throws Exception {

		ArrayList<Notification> notifications = new ArrayList<Notification>();	// Results of request

		ResultSet resultSet = null;
		String sql = "select f.id, f.s_id, f.enabled, "
				+ "f.remote_host, f.remote_user,"
				+ "f.trigger, f.target, s.display_name, f.notify_details, f.filter, f.name,"
				+ "f.tg_id, f.period, f.update_survey,"
				+ "f.update_question, f.update_value,"
				+ "p.name as project_name, f.alert_id, a.name as alert_name, "
				+ "f.p_id, f.periodic_time, f.periodic_period, f.periodic_day_of_week, "
				+ "f.periodic_day_of_month, "
				+ "f.periodic_local_day_of_month,"
				+ "f.periodic_month, "
				+ "f.periodic_local_month, "
				+ "f.r_id,"
				+ "f.bundle, f.bundle_ident,"
				+ "s2.display_name as bundle_name "
				+ "from forward f "
				+ "left outer join survey s "
				+ "on s.s_id = f.s_id "
				+ "left outer join survey s2 "
				+ "on s2.ident = f.bundle_ident "
				+ "left outer join project p "
				+ "on s.p_id = p.id "
				+ "left outer join cms_alert a "
				+ "on a.id = f.alert_id "
				+ "where f.p_id in (select id from project where o_id = ?) "
					+ "or f.s_id in (select s.s_id from survey s, project p where s.p_id = p.id and p.o_id = ?) "
				+ "and s.deleted = 'false' "
				+ "order by p.name, f.name, s.display_name asc";

		try {if (pstmt != null) { pstmt.close();}} catch (SQLException e) {}
		pstmt = sd.prepareStatement(sql);	 			

		pstmt.setInt(1, oId);
		pstmt.setInt(2, oId);
		log.fine("All Notifications: " + pstmt.toString());
		resultSet = pstmt.executeQuery();

		addToList(sd, resultSet, notifications, false, true, tz);

		return notifications;

	}

	/*
	 * Get all notifications accessible to the user across all their projects
	 */
	public ArrayList<Notification> getUserNotifications(Connection sd, PreparedStatement pstmt,
			String user,
			String tz) throws Exception {

		ArrayList<Notification> notifications = new ArrayList<Notification>();

		ResultSet resultSet = null;
		String sql = SQL_SELECT_NOTIFICATION
				+ "where (f.p_id in (select p.id from project p, user_project up, users u "
				+ "  where p.id = up.p_id and up.u_id = u.id and u.ident = ?) "
				+ "or f.s_id in (select s.s_id from survey s, project p, user_project up, users u "
				+ "  where s.p_id = p.id and p.id = up.p_id and up.u_id = u.id and u.ident = ? and not s.deleted) "
				+ "or f.bundle_ident in (select s.group_survey_ident from survey s, project p, user_project up, users u "
				+ "  where s.p_id = p.id and p.id = up.p_id and up.u_id = u.id and u.ident = ? and not s.deleted)) "
				+ "order by f.name, s.display_name asc";

		try {if (pstmt != null) { pstmt.close();}} catch (SQLException e) {}
		pstmt = sd.prepareStatement(sql);

		pstmt.setString(1, user);
		pstmt.setString(2, user);
		pstmt.setString(3, user);
		log.fine("User Notifications: " + pstmt.toString());
		resultSet = pstmt.executeQuery();

		addToList(sd, resultSet, notifications, false, false, tz);

		return notifications;

	}

	/*
	 * Get a list of notification types
	 */
	public ArrayList<String> getNotificationTypes(Connection sd, String user, String page) throws SQLException {

		ArrayList<String> types = new ArrayList<>();

		PreparedStatement pstmt = null;
		String sql = "select s.sms_url, s.document_sync from server s";

		PreparedStatement orgLevelPstmt = null;
		String sqlOrgLevel = "select o.can_sms from organisation o, users u "
				+ "where o.id = u.o_id "
				+ "and u.ident = ?";

		types.add("email");
		if("notifications".equals(page)) {
			types.add("webhook");
			types.add("escalate");
			types.add("reference");
			types.add("sharepoint_list");
			types.add("dhis2");
		}

		boolean awsSMS = false;

		try {

			pstmt = sd.prepareStatement(sql);	 			
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				String smsUrl = rs.getString("sms_url");
				if(smsUrl != null) {
					if(smsUrl.trim().length() > 0  && !smsUrl.equals("aws")) {
						types.add("sms");
					} else if(smsUrl.equals("aws")) {
						awsSMS = true;
					}
				}
				if(rs.getBoolean("document_sync")) {
					types.add("document");
				}
			}

			// If SMS is enabled using AWS then check users organisation for SMS being enabled
			if(awsSMS) {
				orgLevelPstmt = sd.prepareStatement(sqlOrgLevel);
				orgLevelPstmt.setString(1, user);
				log.fine("Check for SMS: " + orgLevelPstmt.toString());
				rs = orgLevelPstmt.executeQuery();
				if(rs.next()) {
					if(rs.getBoolean(1)) {
						types.add("sms");
					}
				}
			}

		} finally {
			try {if (pstmt != null) {pstmt.close();}} catch (SQLException e) {}
			try {if (orgLevelPstmt != null) {orgLevelPstmt.close();}} catch (SQLException e) {}
		}

		return types;

	}

	/*
	 * Delete the notification
	 */
	public void deleteNotification
	(Connection sd,
			String user,
			int id,
			int sId) throws SQLException {

		String nName = GeneralUtilityMethods.getNotificationName(sd, id);

		String sql = "delete from forward where id = ?";
		PreparedStatement pstmt = null;

		try {

			// Delete
			pstmt = sd.prepareStatement(sql);	 			
			pstmt.setInt(1, id);
			log.fine("Delete: " + pstmt.toString());
			pstmt.executeUpdate();

			// Log the delete event
			String logMessage = localisation.getString("lm_del_notification");
			if(nName == null) {
				nName = "";
			}
			logMessage = logMessage.replace("%s1", nName);
			lm.writeLog(sd, sId, user, LogManager.DELETE, logMessage, 0, null);
		} finally {
			if(pstmt != null) try {pstmt.close();} catch(Exception e) {}
		}

	}

	private void addToList(Connection sd, 
			ResultSet resultSet, 
			ArrayList<Notification> notifications, 
			boolean getPassword,
			boolean getProject,
			String tz) throws Exception {

		while (resultSet.next()) {								

			Notification n = new Notification();
			n.id = resultSet.getInt("id");
			n.bundle = resultSet.getBoolean("bundle");
			n.s_id = resultSet.getInt("s_id");
			n.bundle_ident = resultSet.getString("bundle_ident");
			n.bundle_name = resultSet.getString("bundle_name");
			n.enabled = resultSet.getBoolean("enabled");
			n.remote_host = resultSet.getString("remote_host");
			n.remote_user = resultSet.getString("remote_user");
			n.trigger = resultSet.getString("trigger");
			n.target = resultSet.getString("target");
			n.s_name = resultSet.getString("display_name");
			String notifyDetailsString = resultSet.getString("notify_details");
			n.notifyDetails = new Gson().fromJson(notifyDetailsString, NotifyDetails.class);
			// Temporary - set question name from question id if this is set
			if(n.notifyDetails != null && (n.notifyDetails.emailQuestionName == null || n.notifyDetails.emailQuestionName.equals("-1")) && n.notifyDetails.emailQuestion > 0) {
				n.notifyDetails.emailQuestionName = GeneralUtilityMethods.getQuestionNameFromId(sd, n.s_id, n.notifyDetails.emailQuestion);
			}

			// Resolve human-readable names for escalate notifications
			if("escalate".equals(n.target) && n.notifyDetails != null) {
				// Case survey display name
				if(n.notifyDetails.survey_case != null && !n.notifyDetails.survey_case.isEmpty()) {
					PreparedStatement pstmtCase = null;
					try {
						pstmtCase = sd.prepareStatement(
							"select display_name from survey where ident = ? and not deleted limit 1");
						pstmtCase.setString(1, n.notifyDetails.survey_case);
						ResultSet rsCase = pstmtCase.executeQuery();
						if(rsCase.next()) n.notifyDetails.survey_case_name = rsCase.getString(1);
					} finally {
						try { if(pstmtCase != null) pstmtCase.close(); } catch(SQLException ignored) {}
					}
				}
				// Remote user readable name
				n.remote_user_name = getRemoteUserName(sd, n.remote_user);
			}

			n.filter = resultSet.getString("filter");
			n.name = resultSet.getString("name");
			n.tgId = resultSet.getInt("tg_id");
			n.period = resultSet.getString("period");
			n.updateSurvey = resultSet.getString("update_survey");
			n.updateQuestion = resultSet.getString("update_question");
			n.updateValue = resultSet.getString("update_value");
			n.alert_id = resultSet.getInt("alert_id");
			n.alert_name = resultSet.getString("alert_name");
			n.p_id = resultSet.getInt("p_id");
			
			n.periodic_period = resultSet.getString("periodic_period");
			PeriodicTime pt = new PeriodicTime(n.periodic_period, tz);
			pt.setUtcTime(resultSet.getTime("periodic_time"), 
					resultSet.getInt("periodic_day_of_week"));
			
			n.periodic_time = pt.getLocalTime();			
			n.periodic_week_day = pt.getLocalWeekday();
			n.periodic_month_day = resultSet.getInt("periodic_local_day_of_month");
			n.periodic_month = resultSet.getInt("periodic_local_month");
			n.r_id = resultSet.getInt("r_id");
			if(getPassword) {
				n.remote_password = resultSet.getString("remote_password");
			}
			if(getProject) {
				n.project = resultSet.getString("project_name");
				if(n.project == null & n.p_id > 0) {
					/*
					 * This is a hack because previously it was assumed that all notification entries and that is the path
					 * by which the project name is determined.  However not all do now. For example periodic notifications. 
					 */
					n.project = GeneralUtilityMethods.getProjectName(sd, n.p_id);
				}
			}

			if(n.trigger.equals("task_reminder")) {
				n.tg_name = GeneralUtilityMethods.getTaskGroupName(sd, n.tgId);
			}

			notifications.add(n);

		}
	}

	/*
	 * Apply any notification for the passed in submission
	 * or console update
	 */
	public void notifyForSubmission(
			Connection sd, 
			Connection cResults,
			int ue_id,
			String submittingUser,
			boolean temporaryUser,
			String scheme,
			String serverName,
			String basePath,
			String serverRoot,
			String ident,			// Survey Ident
			String instanceId,
			String updateSurvey,
			String updateQuestion,
			String updateValue,
			String thread) throws Exception {
		notify(sd, cResults, ue_id, submittingUser, temporaryUser, scheme, serverName, basePath, serverRoot,
				ident, instanceId, updateSurvey, updateQuestion, updateValue, thread, TRIGGER_SUBMISSION);
	}
	
	/*
	 * Apply any notification for a submission that changed answers somebody else had changed 
	 * since the record was opened
	 * Sent for every conflict, not once per case
	 */
	/*
	 * The log reference for the notification a message came from, null for a message queued before
	 * messages carried it
	 */
	// The name of the role an escalation assigns, null if it assigns somebody by name
	private String escalationRole(Connection sd, String remoteUser) throws SQLException {
		if(remoteUser == null || !remoteUser.startsWith("_role:")) {
			return null;
		}
		try {
			return CaseManager.roleName(sd, Integer.parseInt(remoteUser.substring(6)));
		} catch (NumberFormatException e) {
			return null;
		}
	}

	private String notificationRef(SubmissionMessage msg) {
		return msg != null && msg.notificationId > 0 ? LogManager.REF_NOTIFICATION + msg.notificationId : null;
	}

	public void notifyForConflict(
			Connection sd, 
			Connection cResults,
			int ue_id,
			String submittingUser,
			boolean temporaryUser,
			String scheme,
			String serverName,
			String basePath,
			String serverRoot,
			String ident,			// Survey Ident
			String instanceId) throws Exception {
		notify(sd, cResults, ue_id, submittingUser, temporaryUser, scheme, serverName, basePath, serverRoot,
				ident, instanceId, null, null, null, null, TRIGGER_CONFLICT);
	}
	
	/*
	 * Send the notifications of a survey, or its bundle, that are triggered by a case being opened again
	 */
	public void notifyForReopen(
			Connection sd, 
			Connection cResults,
			int ue_id,
			String submittingUser,
			boolean temporaryUser,
			String scheme,
			String serverName,
			String basePath,
			String serverRoot,
			String ident,			// Survey Ident
			String instanceId) throws Exception {
		notify(sd, cResults, ue_id, submittingUser, temporaryUser, scheme, serverName, basePath, serverRoot,
				ident, instanceId, null, null, null, null, TRIGGER_REOPENED);
	}

	private void notify(
			Connection sd, 
			Connection cResults,
			int ue_id,
			String submittingUser,
			boolean temporaryUser,
			String scheme,
			String serverName,
			String basePath,
			String serverRoot,
			String ident,			// Survey Ident
			String instanceId,
			String updateSurvey,
			String updateQuestion,
			String updateValue,
			String thread,
			String trigger) throws Exception {

		/*
		 * 1. Get notifications that may apply to the passed in upload event.
		 * 		Notifications can be re-applied so the the notifications flag in upload event is ignored
		 * 2. Apply any additional filtering
		 * 3. Invoke each notification
		 *    3a) Create document
		 *    3b) Send document to target
		 *    3c) Update notification log
		 * 4. Update upload event table to show that notifications have been applied
		 */

		ResultSet rsNotifications = null;
		PreparedStatement pstmtNotified = null;
		PreparedStatement pstmtGetNotifications = null;
		PreparedStatement pstmtUpdateUploadEvent = null;

		int sId = GeneralUtilityMethods.getSurveyId(sd, ident);
		String bundleIdent = GeneralUtilityMethods.getGroupSurveyIdentFromIdent(sd, ident);

		try {

			Gson gson = new GsonBuilder().disableHtmlEscaping().create();
			MessagingManager mm = new MessagingManager(localisation);
			int oId = GeneralUtilityMethods.getOrganisationIdForSurvey(sd, sId);

			String sqlNotified = "insert into notified_record (n_id, thread) values(?, ?)";
			pstmtNotified = sd.prepareStatement(sqlNotified);
			
			StringBuilder sqlGetNotifications = 
					new StringBuilder("select n.id, n.name, n.target, n.notify_details, n.filter, "
					+ "n.remote_user, n.remote_password, n.p_id "
					+ "from forward n "
					+ "where ((n.s_id = ? and not n.bundle) or (n.bundle_ident = ? and n.bundle)) " 
					+ "and n.target != 'forward' "
					+ "and n.target != 'document' "
					+ "and n.enabled = 'true' ");

			if(TRIGGER_CONFLICT.equals(trigger) || TRIGGER_REOPENED.equals(trigger)) {
				sqlGetNotifications.append(" and n.trigger = '" + trigger + "' ");
			} else if(updateQuestion == null) {
				sqlGetNotifications.append(" and n.trigger = 'submission' ");
				if(thread != null) {
					/*
					 * A notification fires once per thread, so a case that is updated does not
					 * alert someone a second time about the same case.
					 *
					 * DHIS2 is exempt because it is not telling anyone anything, it is keeping a
					 * total in step.  A case admitted and later closed as died has to send twice
					 * or the death is never counted, which is the whole of the case management
					 * argument for the integration
					 */
					sqlGetNotifications.append(" and (n.target = 'dhis2' "
							+ "or n.id not in (select n_id from notified_record where thread = ?)) ");
				}
			} else {
				sqlGetNotifications.append(" and n.trigger = 'console_update'");	// Only used for bulk updates
				sqlGetNotifications.append(" and n.update_survey = ?");
				sqlGetNotifications.append(" and n.update_question = ?");
				sqlGetNotifications.append(" and n.update_value = ?");
			}
			pstmtGetNotifications = sd.prepareStatement(sqlGetNotifications.toString());

			String tz = "UTC";		// Set default time to UTC

			int idx = 1;
			pstmtGetNotifications.setInt(idx++, sId);
			pstmtGetNotifications.setString(idx++, bundleIdent);
			if(updateQuestion == null && thread != null) {
				pstmtGetNotifications.setString(idx++, thread);
			} if(updateQuestion != null) {
				pstmtGetNotifications.setString(idx++, updateSurvey);
				pstmtGetNotifications.setString(idx++, updateQuestion);
				pstmtGetNotifications.setString(idx++, updateValue);
			}
			log.fine("Get notifications:: " + pstmtGetNotifications.toString());
			rsNotifications = pstmtGetNotifications.executeQuery();
			while(rsNotifications.next()) {

				int nId = rsNotifications.getInt("id");
				String notificationName = rsNotifications.getString("name");
				String target = rsNotifications.getString("target");
				String notifyDetailsString = rsNotifications.getString("notify_details");
				String filter = rsNotifications.getString("filter");
				String remoteUser = rsNotifications.getString("remote_user");
				String remotePassword = rsNotifications.getString("remote_password");
				int pId = rsNotifications.getInt("p_id");
				NotifyDetails nd = new Gson().fromJson(notifyDetailsString, NotifyDetails.class);

				/*
				 * Get survey details
				 */
				SurveyManager sm = new SurveyManager(localisation, "UTC");
				Survey survey = sm.getById(
						sd, 
						cResults, 
						submittingUser,
						temporaryUser,
						sId, 
						true, 
						basePath, 
						instanceId, true, false, true, false, true, "real", 
						false, false, 
						true, 			// pretend to be super user
						"geojson",
						false,			// Do not follow links to child surveys
						false,	// launched only
						false		// Don't merge set value into default values
						);	

				/*
				 * Test the filter
				 */
				boolean proceed = true;
				if(filter != null && filter.trim().length() > 0) {
					try {
						proceed = GeneralUtilityMethods.testFilter(sd, cResults, submittingUser, localisation, survey, filter, instanceId, tz, "PdfTemplate Selection");
					} catch(Exception e) {
						String msg = e.getMessage();
						if(msg == null) {
							msg = "";
						}
						log.log(Level.SEVERE, e.getMessage(), e);
						lm.writeLogRef(sd, sId, "subscriber", LogManager.NOTIFICATION_ERROR, 
								localisation.getString("filter_error")
								.replace("%s1", filter)
								.replace("%s2", msg), 0, null, null, LogManager.REF_NOTIFICATION + nId);
					}
				}

				if(!proceed) {
					log.fine("Notification not sent because of filter rule: " + filter);
				} else {

					if(nd.attach != null && nd.attach.equals("pdf")) {
						// Get the id of a PDF template that matches the template rules or set it to 0
						nd.pdfTemplateId = GeneralUtilityMethods.testForPdfTemplate(sd, cResults, localisation, survey, submittingUser,
								instanceId, tz);
					}
					SubmissionMessage subMsg = new SubmissionMessage(
							notificationName,
							"Submission",	// Title
							0,				// Task Id - ignore, only relevant for a reminder
							pId,
							ident,			// Survey Ident
							updateSurvey,
							instanceId, 
							nd.from,
							nd.subject, 
							nd.content,
							nd.attach,
							nd.include_references,
							nd.launched_only,
							nd.emailQuestion,
							nd.emailQuestionName,
							nd.emailMeta,
							nd.emailAssigned,
							nd.emails,
							target,
							submittingUser,
							scheme,
							nd.callback_url,
							remoteUser,
							remotePassword,
							nd.pdfTemplateId,
							nd.survey_case,
							nd.assign_question,
							null,					// Report Period
							0,						// Report Id
							nd.ourNumber,
							nd.msgChannel,
							nd.ts
							);
					subMsg.sp_list_title = nd.sp_list_title;
					subMsg.sp_operation = nd.sp_operation;
					subMsg.sp_match_column = nd.sp_match_column;
					subMsg.sp_match_field = nd.sp_match_field;
					subMsg.sp_column_map = nd.sp_column_map;
					subMsg.notificationId = nId;

					mm.createMessage(sd, oId, NotificationManager.TOPIC_SUBMISSION, "", gson.toJson(subMsg));

					if(localisation != null) {
						lm.writeLog(sd, sId, "subscriber", LogManager.NOTIFICATION, 
								localisation.getString("filter_applied")
								.replace("%s1", survey.surveyData.displayName)
								.replace("%s2", filter == null ? "" : filter)
								.replace("%s3", instanceId), 0, null);
					} else {
						log.log(Level.WARNING, "localisation is null.");
					}
					
					/*
					 * Save the information that this thread has triggered this notification
					 * Not recorded for DHIS2, which fires on every update, so the row would only
					 * accumulate one per change and never be read
					 */
					if(thread != null && !"dhis2".equals(target)) {
						pstmtNotified.setInt(1, nId);
						pstmtNotified.setString(2, thread);
						pstmtNotified.executeUpdate();
					}
				}
			}

			/*
			 * Update upload event to record application of notifications
			 */
			if(updateQuestion == null) {
				String sqlUpdateUploadEvent = "update upload_event set notifications_applied = 'true' where ue_id = ?; ";
				pstmtUpdateUploadEvent = sd.prepareStatement(sqlUpdateUploadEvent);
				pstmtUpdateUploadEvent.setInt(1, ue_id);
				pstmtUpdateUploadEvent.executeUpdate();
			}
		} finally {
			try {if (pstmtGetNotifications != null) {pstmtGetNotifications.close();}} catch (SQLException e) {}
			try {if (pstmtUpdateUploadEvent != null) {pstmtUpdateUploadEvent.close();}} catch (SQLException e) {}
			try {if (pstmtNotified != null) {pstmtNotified.close();}} catch (SQLException e) {}
		}

	}
	
	/*
	 * Process a submission notification
	 * Has access to the data from the submitted survey
	 */
	public void processSubmissionNotification(Connection sd, 
			Connection cResults, 
			MessageSender messageSender,
			Organisation organisation,
			String queueName,
			String tz,
			SubmissionMessage msg,
			int messageId,
			String topic,
			boolean createPending,
			String serverName,
			String basePath,
			String urlprefix,
			String attachmentPrefix,
			String hyperlinkPrefix) throws Exception {

		String docURL = null;
		String filePath = null;
		String attachPath = null;			// The pdf to attach, dropped if it is too big to send
		String originalFilePath = null;		// Track uncompressed file for cleanup
		String filename = "instance";
		String logContent = null;

		boolean writeToMonitor = true;
		Gson gson = new GsonBuilder().disableHtmlEscaping().setDateFormat("yyyy-MM-dd HH:mm:ss").create();

		boolean generateBlank =  (msg.instanceId == null) ? true : false;	// If false only show selected options

		PreparedStatement pstmtGetSMSUrl = null;

		SurveyManager sm = new SurveyManager(localisation, "UTC");
		DataManager dm = new DataManager(localisation, "UTC");
		int surveyId = GeneralUtilityMethods.getSurveyId(sd, msg.survey_ident);

		Survey survey = sm.getById(sd, cResults, null, false, surveyId, true, basePath, 
				msg.instanceId, true, generateBlank, true, false, true, "real", 
				false, false, true, "geojson",
				msg.include_references,	// For PDFs follow links to referenced surveys
				msg.launchedOnly,			// launched only
				false		// Don't merge set value into default values
				);

		Survey updateSurvey = null;
		if(msg.update_ident != null) {
			int oversightId = GeneralUtilityMethods.getSurveyId(sd, msg.update_ident);
			updateSurvey = sm.getById(sd, cResults, null, false, oversightId, true, basePath, 
					msg.instanceId, true, generateBlank, true, false, true, "real", 
					false, false, true, "geojson",
					msg.include_references,		// For PDFs follow links to referenced surveys
					msg.launchedOnly,			// launched only
					false		// Don't merge set value into default values
					);
		}

		PDFSurveyManager pm = new PDFSurveyManager(localisation, sd, cResults, survey, msg.user, organisation.timeZone);

		try {

			// Notification log
			ArrayList<String> unsubscribedList  = new ArrayList<> ();
			String error_details = null;
			String notify_details = null;
			String status = null;

			if(organisation.can_notify) {

				/*
				 * A copy of the message as it was configured, before the details below are filled
				 * in.  An email waiting for its recipient to opt in is saved from this and filled
				 * in again when it is sent.  Saving the filled in message would send the plain text
				 * content, with its unescaped answers, as the body of the email.
				 */
				SubmissionMessage templateMsg = new SubmissionMessage(msg);
				
				/*
				 * Add details from the survey to the subject and content
				 * The subject, and the content for sms and conversations, are plain text.  Email
				 * gets its own copy of the content, which is HTML, with the answers escaped
				 */
				String htmlContent = sm.fillStringTemplate(survey,
						msg.contentIsText ? GeneralUtilityMethods.htmlText(msg.content) : msg.content, true);
				msg.subject = sm.fillStringTemplate(survey, msg.subject);
				msg.content = sm.fillStringTemplate(survey, msg.content);
				TextManager tm = new TextManager(localisation, organisation.timeZone);
				ArrayList<String> text = new ArrayList<> ();
				text.add(msg.subject);
				text.add(msg.content);
				text.add(htmlContent);
				boolean[] html = {false, false, true};
				try {
					tm.createTextOutput(sd,
							cResults,
							text,
							basePath,
							msg.user,
							survey,
							"none",
							organisation.id,
							html);
					// Update text with oversight data if it exists
					if(updateSurvey != null) {
						tm.createTextOutput(sd,
								cResults,
								text,
								basePath,
								msg.user,
								updateSurvey,
								"none",
								organisation.id,
								html);
					}
				} catch(Exception e) {
					String note = localisation.getString("msg_err_notification_text");
					note = note.replace("%s1", msg.survey_ident == null ? "" : msg.survey_ident);
					note = note.replace("%s2", e.getMessage() == null ? "" : e.getMessage());
					LogManager lm = new LogManager();
					lm.writeLogRef(sd, GeneralUtilityMethods.getSurveyId(sd, msg.survey_ident),
							msg.user, LogManager.NOTIFICATION_ERROR, note, 0, null, null, notificationRef(msg));
					throw e;
				}
				msg.subject = text.get(0);
				msg.content = text.get(1);
				htmlContent = text.get(2);

				if(msg.attach != null && !msg.attach.equals("none")) {

					if(msg.attach.startsWith("pdf")) {
						docURL = null;

						// Create temporary PDF and get file name
						filePath = basePath + "/temp/" + String.valueOf(UUID.randomUUID()) + ".pdf";
						FileOutputStream outputStream = null;
						try {
							outputStream = new FileOutputStream(filePath); 
						} catch (Exception e) {
							log.log(Level.SEVERE, "Error creating temporary PDF file", e);
						}

						// Split orientation from nd.attach
						boolean landscape = false;
						if(msg.attach != null && msg.attach.startsWith("pdf")) {
							landscape = msg.attach.equals("pdf_landscape");
							msg.attach = "pdf";
						}

						filename = pm.createPdf(
								outputStream,
								basePath, 
								attachmentPrefix,
								hyperlinkPrefix,
								msg.user,
								"none", 
								msg.pdfTemplateId,
								generateBlank,
								null,
								landscape,
								null);

						outputStream.close();
						originalFilePath = filePath;
						if(survey.surveyData.compress_pdf) {
							// Compress the temporary file and write it to a new temporary file
							String compressedPath = basePath + "/temp/" + String.valueOf(UUID.randomUUID()) + ".pdf";	// New temporary file
							try {
								outputStream = new FileOutputStream(compressedPath); 
							} catch (Exception e) {
								log.log(Level.SEVERE, "Error creating temporary PDF file", e);
							}
							PdfUtilities.resizePdf(filePath, outputStream);
							outputStream.close();
							filePath = compressedPath;
						}
						logContent = filePath;

						// Save a permanent copy for the record timeline
						String savedFragment = null;		// Where that copy went, for the log below
						if(msg.instanceId != null) {
							try {
								String attachUuid = UUID.randomUUID().toString();
								String attachDir = basePath + "/attachments/" + msg.survey_ident;
								new File(attachDir).mkdirs();
								String attachDest = attachDir + "/" + attachUuid + ".pdf";
								Files.copy(new File(filePath).toPath(),
										new File(attachDest).toPath(),
										StandardCopyOption.REPLACE_EXISTING);
								String fragment = "attachments/" + msg.survey_ident + "/" + attachUuid + ".pdf";
								GeneralUtilityMethods.sendToS3(sd, attachDest, organisation.id, true);
								if(msg.attachments == null) msg.attachments = new ArrayList<>();
								msg.attachments.add(fragment);
								savedFragment = fragment;
							} catch(Exception e) {
								log.log(Level.WARNING, "Failed to save notification PDF attachment", e);
							}
						}

						/*
						 * Attach the pdf only if a relay will take it.  Anything larger is
						 * refused, but only after the whole file has been pushed at the relay,
						 * which holds a connection for minutes and spends the day's sending
						 * allowance on a message that cannot arrive.  Send the record's link
						 * instead so the recipient can still see it.  The permanent copy above
						 * is already saved, so the record timeline keeps its pdf either way.
						 */
						attachPath = filePath;
						long pdfBytes = new File(filePath).length();
						if(pdfBytes > EmailManager.getMaxAttachmentBytes()) {
							/*
							 * Name everything needed to find the culprit without going back to the
							 * logs a second time: which survey and record, which notification
							 * asked for the pdf, whether the survey even has compression turned
							 * on, and where the copy of the oversized file was kept so it can be
							 * opened and looked at.
							 */
							int pdfMb = (int) (pdfBytes / (1024 * 1024));
							String tooBig = "Notification pdf too large:"
									+ " survey=" + surveyId + " (" + msg.survey_ident + ")"
									+ " '" + survey.surveyData.displayName + "'"
									+ " project='" + survey.surveyData.projectName + "'"
									+ " instance=" + msg.instanceId
									+ " notification='" + msg.notificationName + "'"
									+ " size=" + pdfMb + "mb"
									+ " limit=" + (EmailManager.getMaxAttachmentBytes() / (1024 * 1024)) + "mb"
									+ " compress_pdf=" + survey.surveyData.compress_pdf
									+ " saved=" + (savedFragment == null ? "not kept" : savedFragment);
							log.log(Level.WARNING, tooBig + ", sending a link instead of the attachment");
							/*
							 * Also to the application log, under the limit topic so these can be
							 * found and counted from the console.  The email itself still goes,
							 * so nothing else records that this happened.
							 */
							lm.writeLog(sd, surveyId, "subscriber", LogManager.LIMIT, tooBig, pdfMb, null);
							attachPath = null;
							docURL = "/app/myWork/webForm/" + msg.survey_ident +
									"?datakey=instanceid&datakeyvalue=" + msg.instanceId;
							logContent = docURL;
							htmlContent = (htmlContent == null ? "" : htmlContent)
									+ "<p>" + localisation.getString("email_att_lg") + "</p>";
						}

					} else {
						docURL = "/app/myWork/webForm/" + msg.survey_ident +
								"?datakey=instanceid&datakeyvalue=" + msg.instanceId;
						logContent = docURL;
					}
				}

/*
				 * Send document to target
				 */
				status = "success";					// Notification log
				notify_details = null;				// Notification log
				error_details = null;				// Notification log
				if(msg.target.equals("email")) {
					ConversationManager conversationMgr = new ConversationManager(localisation, tz);
					EmailManager em = new EmailManager(localisation);
					String emails = em.getEmails(sd, cResults, surveyId, msg);
					
					try {
						/*
						 * Update the conversation
						 */
						int prikey = conversationMgr.writeConversationToResults(sd, 
								cResults, 
								msg.instanceId, msg.survey_ident,  
								msg.ourNumber,
								emails,
								false, 
								ConversationItemDetails.EMAIL_CHANNEL,
								msg.subject + " - " + msg.content);
						String caseReference = null;
						if(prikey > 0) {
							caseReference = "#" + surveyId + "-" + prikey;
						}
	 
						SendEmailResponse resp = em.sendEmails(sd, cResults, log, emails, organisation, surveyId,
								logContent, docURL, survey.surveyData.displayName, unsubscribedList,
								attachPath, filename, messageId, createPending, topic, msg.user, serverName,
								survey.surveyData.displayName, survey.surveyData.projectName, msg.subject, msg.from, 
								htmlContent, 
								caseReference,
								msg.scheme, templateMsg);
										
						notify_details = resp.notify_details;
						status = resp.status;
						error_details = resp.error_details;
						writeToMonitor = resp.writeToMonitor;
						if(writeToMonitor) {
							writeToLog(sd, organisation.id, msg.pId, surveyId, notify_details, status,
									error_details, messageId, msg.target, resp.awsSesMessageId);
							String logTopic = (status != null && status.toLowerCase().equals("error"))
									? LogManager.NOTIFICATION_ERROR : LogManager.NOTIFICATION;
							lm.writeLogRef(sd, surveyId, "subscriber", logTopic,
									status + " : " + notify_details + (error_details == null ? "" : error_details), 0, null, null, notificationRef(msg));
							writeToMonitor = false;
						}
					} catch (EmailDeferredException e) {
						throw e;		// Requeue rather than record a failure, see EmailManager
					} catch (Exception e) {
						status = "error";
						error_details = e.getMessage();
					}

				} else if(msg.target.equals("sms")) {   // SMS URL notification - SMS message is posted to an arbitrary URL

					// Get the URL to use in sending the SMS
					HashMap<String, String> sentEndPoints = new HashMap<> ();
					
					String sql = "select s.sms_url "
							+ "from server s";

					String sms_url = null;
					pstmtGetSMSUrl = sd.prepareStatement(sql);
					ResultSet rs = pstmtGetSMSUrl.executeQuery();
					if(rs.next()) {
						sms_url = rs.getString("sms_url");	
					}

					if(sms_url != null) {
						ArrayList<String> smsList = null;
						ArrayList<String> responseList = new ArrayList<> ();
						log.fine("SMS question: " + msg.getEmailQuestionName(sd));
						if(msg.emailQuestionSet()) {
							smsList = GeneralUtilityMethods.getResponseForQuestion(sd, cResults, surveyId, msg.getEmailQuestionName(sd), msg.instanceId);
						} else {
							smsList = new ArrayList<String> ();
						}

						// Add the static sms numbers to the per question sms numbers
						for(String sms : msg.emails) {
							if(sms.length() > 0) {
								log.fine("Adding static sms: " + sms); 
								smsList.add(sms);
							}
						}

						// Write the combined list back into the emails field, if something goes wrong this is the 
						// list of numbers that we attempted to contact
						msg.emails = smsList;

						if(smsList.size() > 0) {

							EmitSMS smsMgr = null;
							if(sms_url.equals("aws")) {
								String sender_id = "Smap";
								if(msg.subject != null && msg.subject.trim().length() > 0) {
									sender_id = msg.subject;
								}
								smsMgr = new EmitAwsSMS(sender_id, localisation);
							} else {
								smsMgr = new SMSExternalManager(sms_url, localisation);
							}

							for(String sms : smsList) {

								if(sentEndPoints.get(sms) == null) {
									log.fine("userevent: " + msg.user + " sending sms of '" + msg.content + "' to " + sms);
									try {
										responseList.add(smsMgr.sendSMS(sms, msg.content));
									} catch (Exception e) {
										status = "error";
										error_details = e.getMessage();
									}
									sentEndPoints.put(sms, sms);
								} else {
									log.fine("Duplicate phone number: " + sms);
								}

							} 
						} else {
							log.fine("No phone numbers to send to");
							writeToMonitor = false;
						}

						notify_details = "Sending sms " + smsList.toString() 
						+ ((logContent == null || logContent.equals("null")) ? "" :" containing link " + logContent)
						+ " with response " + responseList.toString();

					} else {
						status = "error";
						error_details = "SMS URL not set";
						log.log(Level.SEVERE, "Error: Attempt to do SMS notification but SMS URL not set");
					}


				} else if(msg.target.equals("webhook")) {   // webhook call

					log.fine("+++++ webhook call");
					notify_details = localisation.getString("cb_nd");
					notify_details = notify_details.replace("%s1", msg.callback_url);
					notify_details = notify_details.replace("%s2", survey.surveyData.displayName);
					notify_details = notify_details.replace("%s3", survey.surveyData.projectName);

					try {
						JSONArray data = dm.getInstanceData(
								sd,
								cResults,
								survey,
								survey.getFirstForm(),
								0,
								null,
								msg.instanceId,
								sm,
								true,
								urlprefix,
								attachmentPrefix,
								false);
						String resp = "{}";
						if(data.length() > 0) {
							resp = data.getString(0).toString();
						}

						WebhookManager wm = new WebhookManager(localisation);
						wm.callRemoteUrl(msg.callback_url, resp, msg.remoteUser, msg.remotePassword);

					} catch (Exception e) {
						status = "error";
						error_details = e.getMessage();
						log.log(Level.SEVERE, e.getMessage(), e);
					}
					
				} else if(msg.target.equals("escalate")) {   // Assign a user to a case

					String escTable = GeneralUtilityMethods.getMainResultsTableSurveyIdent(sd, cResults, msg.survey_ident);
					CaseManager escCm = new CaseManager(localisation);
					String escCaseName = escCm.getCaseName(cResults, escTable, msg.instanceId);
					if(escTable != null && msg.instanceId != null && escCm.isClosed(cResults, escTable, msg.instanceId)) {
						// A closed case is never escalated
						notify_details = localisation.getString("esc_closed")
								.replace("%s1", escCaseName)
								.replace("%s2", survey.surveyData.displayName);
						log.info("Escalate notification " + msg.notificationName + ": " + notify_details);
					} else if(escTable != null && msg.instanceId != null && escCm.allowsMultipleAssignees(sd, escTable)) {

						/*
						 * The bundle allows a case several assignees.  The escalation adds its people and takes back
						 * the people any earlier escalation added, leaving those assigned another way
						 */
						ArrayList<String> candidates = new ArrayList<>();
						if(msg.remoteUser.equals("_submitter")) {
							if(msg.user != null) candidates.add(msg.user);
						} else if(msg.remoteUser.equals("_data")) {
							// Several people only from a select multiple question, otherwise the one answer
							ArrayList<String> values = GeneralUtilityMethods.getResponseForQuestion(sd, cResults, surveyId, msg.assignQuestion, msg.instanceId);
							boolean selectMultiple = "select".equals(GeneralUtilityMethods.getQuestionType(sd, surveyId, msg.assignQuestion));
							for(String v : values) {
								if(v != null && v.trim().length() > 0 && !candidates.contains(v.trim())) {
									candidates.add(v.trim());
									if(!selectMultiple) break;
								}
							}
						} else if(msg.remoteUser.startsWith("_role:")) {
							int roleId = 0;
							try { roleId = Integer.parseInt(msg.remoteUser.substring(6)); } catch(NumberFormatException ignored) {}
							if(roleId > 0) {
								try (PreparedStatement pstmtRole = sd.prepareStatement(
										"select u.ident from users u "
										+ "join user_role ur on u.id = ur.u_id "
										+ "where ur.r_id = ? and u.o_id = ? and u.temporary = false "
										+ "order by u.ident")) {
									pstmtRole.setInt(1, roleId);
									pstmtRole.setInt(2, organisation.id);
									ResultSet rsRole = pstmtRole.executeQuery();
									while(rsRole.next()) candidates.add(rsRole.getString(1));
								}
							}
						} else {
							candidates.add(msg.remoteUser);
						}

						// Record level security: nobody is given a record the row filter (RBAC) rules hide from them
						RoleManager roleMgr = new RoleManager(localisation);
						ArrayList<String> assignees = new ArrayList<>();
						ArrayList<String> refused = new ArrayList<>();
						for(String c : candidates) {
							if(roleMgr.canAccessRecord(sd, cResults, msg.survey_ident, escTable, msg.instanceId, c, organisation.timeZone)) {
								assignees.add(c);
							} else {
								refused.add(c);
							}
						}
						if(!refused.isEmpty()) {
							lm.writeLog(sd, surveyId, msg.user, LogManager.SECURITY, "Case " + msg.instanceId + " in "
									+ survey.surveyData.displayName + " not assigned to " + String.join(", ", refused)
									+ ": not permitted to access this record", 0, null);
						}

						String surveyCase = msg.survey_case != null ? msg.survey_case : msg.survey_ident;
						List<String> before = escCm.getOwners(sd, cResults, escTable, msg.instanceId);
						notify_details = localisation.getString("esc_nd")
								.replace("%s1", escCaseName)
								.replace("%s2", survey.surveyData.displayName)
								.replace("%s3", survey.surveyData.projectName)
								.replace("%s4", assignees.isEmpty() ? "-" : String.join(", ", assignees));
						List<String> removed = new ArrayList<>();
						try {
							String requester = localisation.getString("c_notify") + " " + msg.notificationName;
							int count = escCm.replaceOwnersFrom(sd, cResults, localisation, escTable, msg.instanceId, assignees,
									surveyCase, CaseManager.SOURCE_ESCALATION, escalationRole(sd, msg.remoteUser), requester, notify_details);
							if(count == 0) {
								status = "error";
								error_details = "case not found, attempting: " + notify_details;
								log.log(Level.SEVERE, "Error: " + error_details);
							}
							List<String> after = escCm.getOwners(sd, cResults, escTable, msg.instanceId);
							for(String b : before) {
								if(!after.contains(b)) removed.add(b);
							}
						} catch (Exception e) {
							status = "error";
							error_details = e.getMessage();
							log.log(Level.SEVERE, e.getMessage(), e);
						}

						/*
						 * Send emails associated with this escalation.  Those sent to the assigned users also go to
						 * the people the escalation took off the case
						 */
						EmailManager em = new EmailManager(localisation);
						String emails = em.getEmails(sd, cResults, surveyId, msg);
						if(msg.emailAssigned && !removed.isEmpty()) {
							UserManager umRemoved = new UserManager(localisation);
							StringBuilder removedEmails = new StringBuilder();
							for(String r : removed) {
								String e = umRemoved.getUserEmailByIdent(sd, r);
								if(e != null) {
									if(removedEmails.length() > 0) removedEmails.append(",");
									removedEmails.append(e);
								}
							}
							emails = em.mergeEmailLists(emails, removedEmails.toString());
							if(emails == null) emails = "";
						}
						em.sendEmails(sd, cResults, log, emails, organisation, surveyId, logContent, docURL, survey.surveyData.displayName, unsubscribedList,
								filePath, filename, messageId, createPending, topic, msg.user, serverName,
								survey.surveyData.displayName, survey.surveyData.projectName,
								msg.subject, msg.from, htmlContent, null, msg.scheme, templateMsg);

					} else {		// One assignee, as cases have always worked

					String assignTo = msg.remoteUser;
					if(msg.remoteUser.equals("_submitter")) {
						assignTo = msg.user;
					} else if(msg.remoteUser.equals("_data")) {
						ArrayList<String> userList = GeneralUtilityMethods.getResponseForQuestion(sd, cResults, surveyId, msg.assignQuestion, msg.instanceId);
						if(userList.size() > 0) {
							assignTo = userList.get(0);	// Only one user can be assigned
						}
					} else if(msg.remoteUser.startsWith("_role:")) {
						// Assign to the first user (alphabetically) who has the specified role and
						// is permitted to access the record by the row filter (RBAC) rules.
						// If no such user is found leave it unassigned (do not assign to the role placeholder)
						assignTo = null;
						int roleId = 0;
						try { roleId = Integer.parseInt(msg.remoteUser.substring(6)); } catch(NumberFormatException ignored) {}
						if(roleId > 0) {
							PreparedStatement pstmtRole = null;
							try {
								pstmtRole = sd.prepareStatement(
									"select u.ident from users u "
									+ "join user_role ur on u.id = ur.u_id "
									+ "where ur.r_id = ? and u.o_id = ? and u.temporary = false "
									+ "order by u.ident");
								pstmtRole.setInt(1, roleId);
								pstmtRole.setInt(2, organisation.id);
								ResultSet rsRole = pstmtRole.executeQuery();
								RoleManager roleRoleMgr = new RoleManager(localisation);
								String roleTable = GeneralUtilityMethods.getMainResultsTableSurveyIdent(sd, cResults, msg.survey_ident);
								while(rsRole.next()) {
									String candidate = rsRole.getString(1);
									if(roleTable == null || roleRoleMgr.canAccessRecord(sd, cResults, msg.survey_ident,
											roleTable, msg.instanceId, candidate, organisation.timeZone)) {
										assignTo = candidate;
										break;
									}
								}
							} finally {
								try { if(pstmtRole != null) pstmtRole.close(); } catch(SQLException ignored) {}
							}
						}
					}

					/*
					 * Record level security: an assignment must not give a user access to a record
					 * that the row filter (RBAC) rules hide from them.  Assignment rules are written
					 * without knowledge of the RBAC rules, so where the resolved user may not access
					 * this record the case is left unassigned and the refusal logged.  Unassigned
					 * cases can be found from the console
					 */
					boolean refusedByRbac = false;
					if(assignTo != null) {
						RoleManager roleMgr = new RoleManager(localisation);
						String rbacTable = GeneralUtilityMethods.getMainResultsTableSurveyIdent(sd, cResults, msg.survey_ident);
						if(rbacTable != null && !roleMgr.canAccessRecord(sd, cResults, msg.survey_ident,
								rbacTable, msg.instanceId, assignTo, organisation.timeZone)) {
							refusedByRbac = true;
							assignTo = null;
						}
					}
					
					log.fine("+++++ escalate notification");

					if(assignTo == null) {
						// No user resolved - leave the case unassigned
						notify_details = "Case " + msg.instanceId + " in " + survey.surveyData.displayName
								+ " left unassigned: "
								+ (refusedByRbac ? "the user is not permitted to access this record"
										: "no user holds the configured role");
						log.info("Escalate notification " + msg.notificationName + ": " + notify_details);
						if(refusedByRbac) {
							lm.writeLog(sd, surveyId, msg.user, LogManager.SECURITY, notify_details, 0, null);
						}
					} else {
						notify_details = localisation.getString("esc_nd");
						notify_details = notify_details.replace("%s1", escCaseName);
						notify_details = notify_details.replace("%s2", survey.surveyData.displayName);
						notify_details = notify_details.replace("%s3", survey.surveyData.projectName);
						notify_details = notify_details.replace("%s4", assignTo);

						try {
							String tableName = GeneralUtilityMethods.getMainResultsTableSurveyIdent(sd, cResults, msg.survey_ident);
							String surveyCase = msg.survey_case;
							if(surveyCase == null) {	// if no survey to complete has been specified then complete with the submitting survey
								surveyCase = msg.survey_ident;
							}

							CaseManager cm = new CaseManager(localisation);
							String requester = localisation.getString("c_notify") + " " + msg.notificationName;
							String viaRole = escalationRole(sd, msg.remoteUser);
							int count = viaRole != null
									? cm.replaceOwners(sd, cResults, localisation, tableName, msg.instanceId, List.of(assignTo), surveyCase,
											CaseManager.SOURCE_ESCALATION, viaRole, requester, notify_details)
									: cm.assignRecord(sd, cResults, localisation, tableName, msg.instanceId, assignTo, "assign", surveyCase,
											notify_details, requester, false, CaseManager.SOURCE_ESCALATION);
							if(count == 0) {
								status = "error";
								error_details = "case not found, attempting: " + notify_details;
								log.log(Level.SEVERE, "Error: " + error_details);
							}
						} catch (Exception e) {
							status = "error";
							error_details = e.getMessage();
							log.log(Level.SEVERE, e.getMessage(), e);
						}
					}
					
					/*
					 * Send emails associated with this escalation
					 */
					EmailManager em = new EmailManager(localisation);
					String emails = em.getEmails(sd, cResults, surveyId, msg);
					// To force the sending of an email to the assigned user enable the following lines of code
					//String  emailsAssigned = em.getAssignedUserEmails(sd, cResults, surveyId, msg.instanceId);
					//if(emailsAssigned != null) {
					//	emails = em.mergeEmailLists(emails, emailsAssigned);
					//}
					em.sendEmails(sd, cResults, log, emails, organisation, surveyId, logContent, docURL, survey.surveyData.displayName, unsubscribedList,
							filePath, filename, messageId, createPending, topic, msg.user, serverName,
							survey.surveyData.displayName, survey.surveyData.projectName,
							msg.subject, msg.from, htmlContent, null, msg.scheme, templateMsg);		// reference is null therefore cannot reply
					
					}		// End of one assignee
				} else if(msg.target.equals("reference")) {   // Give one or more users read only access to a record

					log.fine("+++++ reference notification");

					// Resolve the list of users who should reference this record.
					// Unlike escalate (single assignee) a reference can be held by many users,
					// so a role resolves to all of its members (snapshot at trigger time).
					ArrayList<String> refUsers = new ArrayList<>();
					if(msg.remoteUser != null) {
						if(msg.remoteUser.equals("_submitter")) {
							if(msg.user != null) {
								refUsers.add(msg.user);
							}
						} else if(msg.remoteUser.equals("_data")) {
							refUsers.addAll(GeneralUtilityMethods.getResponseForQuestion(sd, cResults, surveyId, msg.assignQuestion, msg.instanceId));
						} else if(msg.remoteUser.startsWith("_role:")) {
							int roleId = 0;
							try { roleId = Integer.parseInt(msg.remoteUser.substring(6)); } catch(NumberFormatException ignored) {}
							if(roleId > 0) {
								PreparedStatement pstmtRole = null;
								try {
									pstmtRole = sd.prepareStatement(
										"select u.ident from users u "
										+ "join user_role ur on u.id = ur.u_id "
										+ "where ur.r_id = ? and u.o_id = ? and u.temporary = false "
										+ "order by u.ident");
									pstmtRole.setInt(1, roleId);
									pstmtRole.setInt(2, organisation.id);
									ResultSet rsRole = pstmtRole.executeQuery();
									while(rsRole.next()) {
										refUsers.add(rsRole.getString(1));
									}
								} finally {
									try { if(pstmtRole != null) pstmtRole.close(); } catch(SQLException ignored) {}
								}
							}
						} else {
							refUsers.add(msg.remoteUser);
						}
					}

					/*
					 * Record level security: a reference must not give a user access to a record
					 * that the row filter (RBAC) rules hide from them.  Reference rules are written
					 * without knowledge of the RBAC rules so users who may not access this record
					 * are dropped from the list and the refusal logged
					 */
					if(refUsers.size() > 0) {
						RoleManager refRoleMgr = new RoleManager(localisation);
						String refTable = GeneralUtilityMethods.getMainResultsTableSurveyIdent(sd, cResults, msg.survey_ident);
						if(refTable != null) {
							ArrayList<String> allowedUsers = new ArrayList<>();
							for(String refUser : refUsers) {
								if(refRoleMgr.canAccessRecord(sd, cResults, msg.survey_ident, refTable,
										msg.instanceId, refUser, organisation.timeZone)) {
									allowedUsers.add(refUser);
								} else {
									String refused = "Reference of record " + msg.instanceId + " in "
											+ survey.surveyData.displayName + " to " + refUser
											+ " dropped: the user is not permitted to access this record";
									log.info("Reference notification " + msg.notificationName + ": " + refused);
									lm.writeLog(sd, surveyId, refUser, LogManager.SECURITY, refused, 0, null);
								}
							}
							refUsers = allowedUsers;
						}
					}

					if(refUsers.size() == 0) {
						notify_details = "Record " + msg.instanceId + " in " + survey.surveyData.displayName
								+ " not referenced: no users resolved, or none permitted to access the record";
						log.info("Reference notification " + msg.notificationName + ": " + notify_details);
					} else {
						try {
							String tableName = GeneralUtilityMethods.getMainResultsTableSurveyIdent(sd, cResults, msg.survey_ident);
							String surveyCase = msg.survey_case;
							if(surveyCase == null) {	// if no survey to reference has been specified then use the submitting survey
								surveyCase = msg.survey_ident;
							}

							ReferenceManager refm = new ReferenceManager(localisation);
							String requester = localisation.getString("c_notify") + " " + msg.notificationName;
							int count = refm.addReferences(sd, cResults, tableName, msg.instanceId, surveyCase, refUsers, requester);

							notify_details = localisation.getString("esc_nd");
							notify_details = notify_details.replace("%s1", new CaseManager(localisation).getCaseName(cResults, tableName, msg.instanceId));
							notify_details = notify_details.replace("%s2", survey.surveyData.displayName);
							notify_details = notify_details.replace("%s3", survey.surveyData.projectName);
							notify_details = notify_details.replace("%s4", String.join(", ", refUsers));
							if(count == 0) {
								log.info("Reference notification " + msg.notificationName + ": no new references added (record not found or already referenced)");
							}
						} catch (Exception e) {
							status = "error";
							error_details = e.getMessage();
							log.log(Level.SEVERE, e.getMessage(), e);
						}
					}

				} else if(msg.target.equals("conversation")) {
					log.fine("+++++ conversation notification");

					/*
					 * Only reply to the number that established the case, from the number linked to its survey
					 * Numbers sent by the client are ignored
					 */
					ConversationManager conversationMgr = new ConversationManager(localisation, tz);
					CaseConversation caseConv = conversationMgr.getCaseConversation(sd, cResults, msg.survey_ident, msg.instanceId);
					String toNumber = null;
					if(caseConv != null) {
						toNumber = caseConv.theirNumber;
						msg.ourNumber = caseConv.ourNumber;
						msg.msgChannel = caseConv.channel;
					}

					if(caseConv == null) {
						status = "error";
						error_details = localisation.getString("msg_no_conv");
						notify_details = error_details;
						log.info("Conversation message for " + msg.instanceId + " not sent: the case has no conversation");
					} else if(messageSender != null) {

						/*
						 * Update the conversation
						 * Get the primary key in response to use as the case reference
						 */
						int prikey = conversationMgr.writeConversationToResults(sd, 
								cResults, 
								msg.instanceId, 
								msg.survey_ident,  
								msg.ourNumber,
								toNumber,
								false, 
								msg.msgChannel,
								msg.content);
						String msgText = msg.content;
						if(prikey > 0) {
							msgText += " #" + prikey;
						}
						
						/*
						 * Send message
						 */
						String sentId = null;
						error_details = "";
						try {
							sentId = messageSender.send(sd,
									msg.msgChannel,
									msg.ourNumber,
									toNumber,
									msgText);
						} catch (Exception e) {
							log.log(Level.SEVERE, e.getMessage(), e);
							error_details = e.getMessage();
						}
			
						status = sentId == null ?  "error" : "success";
						
						if("success".equals(status)) {
							notify_details = localisation.getString("msg_sms_sent");
							notify_details = notify_details.replace("%s1", msg.content);
							notify_details = notify_details.replace("%s2", msg.ourNumber);
							notify_details = notify_details.replace("%s3", toNumber);
							notify_details = notify_details.replace("%s4", sentId);
							log.fine(notify_details);
						} else {
							notify_details = localisation.getString("msg_sms_not_updated");
							notify_details = notify_details.replace("%s1", msg.content);
							notify_details = notify_details.replace("%s2", msg.ourNumber);
							notify_details = notify_details.replace("%s3", toNumber);
						}
					} else {
						status = "error";
						error_details = "Messaging has not been set up";
						
						notify_details = localisation.getString("msg_sms_not_sent");
						notify_details = notify_details.replace("%s1", msg.content != null ? msg.content : "");
						notify_details = notify_details.replace("%s2", msg.ourNumber != null ? msg.ourNumber : "");
						notify_details = notify_details.replace("%s3", toNumber != null ? toNumber : "");
						
						log.log(Level.SEVERE, "Messaging has not been set up");
					}
				} else if(msg.target.equals("sharepoint_list")) {

					try {
						ServerManager serverMgr = new ServerManager();
						ServerData serverData = serverMgr.getServer(sd, localisation);

						Map<String, Object> fields = new java.util.LinkedHashMap<>();
						if(msg.sp_column_map != null) {
							for(org.smap.sdal.model.SharePointColumnMap cm : msg.sp_column_map) {
								ArrayList<String> values = GeneralUtilityMethods.getResponseForQuestion(
										sd, cResults, surveyId, cm.smap_field, msg.instanceId);
								fields.put(cm.sp_column, values.size() > 0 ? values.get(0) : "");
							}
						}

						if("update".equals(msg.sp_operation) && msg.sp_match_field != null) {
							ArrayList<String> matchValues = GeneralUtilityMethods.getResponseForQuestion(
									sd, cResults, surveyId, msg.sp_match_field, msg.instanceId);
							String matchValue = matchValues.size() > 0 ? matchValues.get(0) : "";
							SharePointManager.updateListItem(serverData, msg.sp_list_title,
									msg.sp_match_column, matchValue, fields);
						} else {
							String submitterIdent = getSubmitterIdent(sd, cResults, surveyId, msg.instanceId);
							SharePointManager.postListItem(serverData, msg.sp_list_title, fields, submitterIdent);
						}

						notify_details = "SharePoint: wrote to list '" + msg.sp_list_title + "'";

					} catch(Exception e) {
						status = "error";
						error_details = e.getMessage();
						log.log(Level.SEVERE, e.getMessage(), e);
					}

				} else if(msg.target.equals("dhis2")) {

					/*
					 * Rather than sending this submission as a value, recalculate the totals for
					 * the period and organisation unit it belongs to and send those.  A DHIS2 data
					 * value is keyed by data element, period, org unit and category combo, so this
					 * corrects the total rather than adding to it, and the figure in DHIS2
					 * converges on the right answer as submissions arrive.
					 *
					 * A correction, or a submission weeks late, then needs no special handling: it
					 * is the same operation
					 */
					try {
						notify_details = new Dhis2ExportManager().exportForSubmission(
								sd, cResults, organisation.id, surveyId, msg.instanceId);

					} catch(Exception e) {
						status = "error";
						error_details = e.getMessage();
						log.log(Level.SEVERE, "DHIS2 notification: " + e.getMessage(), e);
					}

				} else {
					status = "error";
					error_details = "Invalid target: " + msg.target;
					log.log(Level.SEVERE, "Error: Invalid target" + msg.target);
				}

			} else {
				notify_details = organisation.name;
				status = "error";
				error_details = localisation.getString("susp_notify");
				log.log(Level.SEVERE, "Error: notification services suspended");
			}

			// Write log message
			if(writeToMonitor) {
				if(!unsubscribedList.isEmpty()) {
					if(error_details == null) {
						error_details = "";
					}
					error_details += localisation.getString("c_unsubscribed") + ": " + String.join(",", unsubscribedList);
				}
				writeToLog(sd, organisation.id, msg.pId, surveyId, notify_details, status, 
						error_details, messageId, msg.target);

				/*
				 * Write log entry
				 */
				String logTopic;
				if(status != null && status.toLowerCase().equals("error")) {
					logTopic = LogManager.NOTIFICATION_ERROR;
				} else {
					logTopic = LogManager.NOTIFICATION;
				}

				lm.writeLogRef(sd, surveyId, "subscriber", logTopic, status + " : " + notify_details + (error_details == null ? "" : error_details), 0, null, null, notificationRef(msg));
			}

			/*
			 * If this notification is for a record then update the Record Event Manager
			 * Skip escalate/reference: assignRecord()/addReferences() already wrote an "assigned" event
			 */
			if(msg.instanceId != null && !"escalate".equals(msg.target) && !"reference".equals(msg.target)) {
				RecordEventManager rem = new RecordEventManager();
				String tableName = GeneralUtilityMethods.getMainResultsTableSurveyIdent(sd, cResults, msg.survey_ident);

				rem.writeEvent(
						sd, 
						cResults, 
						RecordEventManager.NOTIFICATION, 
						status, 
						msg.user, 
						tableName, 
						msg.instanceId, 
						null, 
						null, 
						null,				// Inbound message object
						gson.toJson(msg),
						error_details, 
						0, 
						msg.survey_ident,
						0,
						0);
			}

		} finally {
			try {if (pstmtGetSMSUrl != null) {pstmtGetSMSUrl.close();}} catch (SQLException e) {}

			// Clean up temp files
			if(filePath != null) {
				try { new File(filePath).delete(); } catch (Exception e) {}
			}
			if(originalFilePath != null && !originalFilePath.equals(filePath)) {
				try { new File(originalFilePath).delete(); } catch (Exception e) {}
			}
		}
	}

	/*
	 * Process a notification that was triggered by a periodic timer
	 * No survey data is available, these generate reports
	 * Note time zone is not passed as the time zone of the report is used
	 */
	public void processPeriodicNotification(Connection sd, 
			Connection cResults, 
			Organisation organisation,
			SubmissionMessage msg,
			int messageId,
			String topic,
			boolean createPending,
			String serverName,
			String basePath,
			String urlprefix,
			String attachmentPrefix) throws Exception {

		String docURL = null;
		String filePath = null;
		String filename = msg.title + ".xlsx";
		String logContent = null;

		boolean writeToMonitor = true;

		boolean opsSummary = "ops_summary".equals(msg.reportType);
		int sId = 0;

		File file = new File(basePath + "/temp/periodic_" + UUID.randomUUID() + ".xlsx");
		filePath = file.getAbsolutePath();
		OutputStream outputStream = new FileOutputStream(file);

		try {

		if(opsSummary) {

			// Pre-configured organisation-level Operations Summary - no survey data
			OpsMonitorManager omm = new OpsMonitorManager(localisation);
			omm.writeSummaryXlsx(sd, cResults, organisation.id, outputStream);

		} else {

			String userIdent = GeneralUtilityMethods.getUserIdent(sd, msg.reportId);	// Temporary user ident
			ActionManager am = new ActionManager(localisation, "UTC");		// Time zone should be ignored, real time zone will be retrieved from the action
			Action a = am.getAction(sd, userIdent);
			ReportParameters p = new ReportParameters();
			p.setParameters(a.parameters);
			sId = GeneralUtilityMethods.getSurveyId(sd, a.surveyIdent);

			/*
			 * Set start and end time of the report based on report period
			 * End date is the previous day
			 * The date used is submission date
			 */
			int dateId = SmapServerMeta.UPLOAD_TIME_ID;
			LocalDateTime utcDateTime = LocalDateTime.now();
			ZonedDateTime utcZdt = ZonedDateTime.of(utcDateTime, TimeZone.getTimeZone("UTC").toZoneId());
			ZonedDateTime lZdtEnd = utcZdt.withZoneSameInstant(TimeZone.getTimeZone(p.tz).toZoneId()).minusDays(1);	// Report up to yesterday in local time
			ZonedDateTime lZdtStart = getStartZDT(lZdtEnd, msg.period);

			Date endDate = Date.valueOf(lZdtEnd.toLocalDate());
			Date startDate = Date.valueOf(lZdtStart.toLocalDate());

			XLSXReportsManager rm = new XLSXReportsManager(localisation);
			rm.getNewReport(
					sd,
					cResults,
					userIdent,
					"https:",
					serverName,
					urlprefix,
					attachmentPrefix,
					basePath,
					outputStream,
					sId,
					a.surveyIdent,
					p.split_locn,
					p.meta,		// Get altitude and location
					p.merge_select_multiple,
					p.language,
					p.exp_ro,
					p.embedImages,
					p.excludeParents,
					p.hxl,
					p.fId,
					startDate,		// Override start date question specified in report
					endDate,		// Override end date question specified in report
					dateId,			// Override date question specified in report
					p.filter,
					p.meta,
					p.tz);		// Use the report time zone
		}


		// Notification log
		ArrayList<String> unsubscribedList  = new ArrayList<> ();
		String error_details = null;
		String notify_details = null;
		String status = null;

		if(organisation.can_notify) {

			/*
			 * Send document to target
			 */
			status = "success";					// Notification log
			notify_details = null;				// Notification log
			error_details = null;				// Notification log
			String surveyName = GeneralUtilityMethods.getSurveyName(sd, sId);	// For Notification log
			String projectName = GeneralUtilityMethods.getProjectNameFromSurvey(sd, sId);  // For Notification log

			if(msg.target.equals("email")) {
				EmailManager em = new EmailManager(localisation);
				String emails = em.getEmails(sd, cResults, sId, msg);
				SendEmailResponse resp = em.sendEmails(sd, cResults, log, 
						emails, organisation, sId, logContent, docURL, msg.title, unsubscribedList,
						filePath, filename, messageId, createPending, topic, msg.user, serverName, surveyName, projectName,
						msg.subject, msg.from, msg.content, null, msg.scheme, msg);		// Reference is null therefore cannot reply

				notify_details = resp.notify_details;
				status = resp.status;
				error_details = resp.error_details;
				writeToMonitor = resp.writeToMonitor;

			} else {
				status = "error";
				error_details = "Invalid target: " + msg.target;
				log.log(Level.SEVERE, "Error: Invalid target" + msg.target);
			}

		} else {
			notify_details = organisation.name;
			status = "error";
			error_details = localisation.getString("susp_notify");
			log.log(Level.SEVERE, "Error: notification services suspended");
		}

		// Write log message
		if(writeToMonitor) {
			if(!unsubscribedList.isEmpty()) {
				if(error_details == null) {
					error_details = "";
				}
				error_details += localisation.getString("c_unsubscribed") + ": " + String.join(",", unsubscribedList);
			}
			writeToLog(sd, organisation.id, msg.pId, sId, notify_details, status, 
					error_details, messageId, msg.target);

			/*
			 * Write application log entry
			 */
			String logTopic;
			if(status != null && status.toLowerCase().equals("error")) {
				logTopic = LogManager.NOTIFICATION_ERROR;
			} else {
				logTopic = LogManager.NOTIFICATION;
			}

			lm.writeLogOrganisation(sd, organisation.id, "subscriber", logTopic, status + " : " + notify_details + (error_details == null ? "" : error_details), 0);
		}

		} finally {
			try { outputStream.close(); } catch (Exception e) {}
			if(filePath != null) {
				try { new File(filePath).delete(); } catch (Exception e) {}
			}
		}
	}

	/*
	 * Process a reminder
	 * Has access to data from the task
	 */
	public void processReminderNotification(Connection sd, 
			Connection cResults, 
			Organisation organisation,
			int o_id,
			String tz,
			SubmissionMessage msg,
			int messageId,
			String topic,
			boolean createPending,
			String serverName,
			String basePath) throws Exception {

		String logContent = null;

		log.fine("----------- Process Reminder Notification");
		
		boolean writeToMonitor = true;

		MessagingManager mm = new MessagingManager(localisation);
		PreparedStatement pstmtGetSMSUrl = null;


		String urlprefix = msg.scheme + "://" + serverName;
		TaskManager tm = new TaskManager(localisation, tz);
		TaskListGeoJson t = tm.getTasks(
				sd, 
				urlprefix,
				0,		// Organisation id 
				0, 		// task group id
				msg.taskId,
				0,		// Assignment id
				true, 
				0,		// userId 
				null, 
				null,	// period 
				0,		// start 
				0,		// limit
				null,	// sort
				null,
				false);	// sort direction	

		TaskProperties task = null;
		if(t != null && t.features.size() > 0) {
			task = t.features.get(0).properties;
		}

		try {

			// Notification log
			ArrayList<String> unsubscribedList  = new ArrayList<> ();
			String error_details = null;
			String notify_details = null;
			String status = null;

			int surveyId = GeneralUtilityMethods.getSurveyId(sd, msg.survey_ident);
			
			SurveyManager sm = new SurveyManager(localisation, "UTC");
			EmailManager em = new EmailManager(localisation);

			Survey survey = sm.getById(sd, cResults, null, false, surveyId, true, basePath, 
					msg.instanceId, true, false, true, false, true, "real", 
					false, false, true, "geojson",
					msg.include_references,	// For PDFs follow links to referenced surveys
					msg.launchedOnly,			// launched only
					false		// Don't merge set value into default values
					);

			if(organisation.can_notify) {

				/*
				 * The message as configured, saved if the email has to wait for an opt in, see
				 * processSubmissionNotification.  The subject and the sms content are plain text, email
				 * gets its own HTML copy of the content with the values escaped
				 */
				SubmissionMessage templateMsg = new SubmissionMessage(msg);
				String htmlContent = tm.fillStringTaskTemplate(task, msg, msg.content, serverName, true);
				msg.subject = tm.fillStringTaskTemplate(task, msg, msg.subject, serverName);
				msg.content = tm.fillStringTaskTemplate(task, msg, msg.content, serverName);

				/*
				 * Send document to target
				 */
				status = "success";					// Notification log
				notify_details = null;				// Notification log
				error_details = null;				// Notification log
				if(msg.target.equals("email")) {
					EmailServer emailServer = UtilityMethodsEmail.getEmailServer(sd, localisation, null, msg.user, o_id);
					if(emailServer != null) {

						String emails = em.getEmails(sd, cResults, surveyId, msg);   // Get the email addresses from the message

						if(emails.trim().length() > 0) {
							log.fine("userevent: " + msg.user + " sending email of '" + logContent + "' to " + emails);

							// Set the subject
							String subject = "";
							if(msg.subject != null && msg.subject.trim().length() > 0) {
								subject = msg.subject;
							} else {
								if(serverName != null && serverName.contains("smap")) {
									subject = "Smap ";
								}
								subject += localisation.getString("c_notify");
							}

							String from = "smap";
							if(msg.from != null && msg.from.trim().length() > 0) {
								from = msg.from;
							}
							StringBuilder content = null;
							if(htmlContent != null && htmlContent.trim().length() > 0) {
								content = new StringBuilder(htmlContent);
							} else {
								content = new StringBuilder(organisation.default_email_content);
							}

							notify_details = localisation.getString("msg_er");
							notify_details = notify_details.replaceAll("%s1", emails);
							notify_details = notify_details.replaceAll("%s3", survey.surveyData.displayName);
							notify_details = notify_details.replaceAll("%s4", survey.surveyData.projectName);

							log.fine("+++ emailing reminder to: " + emails + " docUrl: " + logContent + 
									" from: " + from + 
									" subject: " + subject +
									" smtp_host: " + emailServer.smtpHost +
									" email_domain: " + emailServer.emailDomain);
							try {
								PeopleManager peopleMgr = new PeopleManager(localisation);
								InternetAddress[] emailArray = InternetAddress.parse(emails);

								for(InternetAddress ia : emailArray) {		
									SubscriptionStatus subStatus = peopleMgr.getEmailKey(sd, organisation.id, ia.getAddress());						
									if(subStatus.unsubscribed) {
										unsubscribedList.add(ia.getAddress());		// Person has unsubscribed
									} else {
										if(subStatus.optedIn || !organisation.send_optin) {
											em.sendEmailHtml(
													null,
													organisation.name,
													null,
													null,
													ia.getAddress(),
													"bcc",
													subject,
													content.toString(),
													null,
													null,
													emailServer,
													serverName,
													subStatus.emailKey,
													localisation,
													null,
													organisation.getAdminEmail(),
													organisation.getEmailFooter(),
													GeneralUtilityMethods.getNextEmailId(sd, null),
													null);
										} else {
											/*
											 * User needs to opt in before email can be sent
											 * Move message to pending messages and send opt in message if needed
											 */ 
											mm.saveToPending(sd, organisation.id, ia.getAddress(), topic, templateMsg,
													null,
													null,
													subStatus.optedInSent,
													organisation.getAdminEmail(),
													emailServer,
													subStatus.emailKey,
													createPending,
													msg.scheme,
													serverName,
													messageId);
										}
									}
								}
							} catch(Exception e) {
								status = "error";
								error_details = e.getMessage();
							}
						} else {
							log.log(Level.INFO, "Info: List of email recipients is empty");
							lm.writeLog(sd, surveyId, "subscriber", LogManager.EMAIL, localisation.getString("email_nr"), 0, null);
							writeToMonitor = false;
						}
					} else {
						status = "error";
						error_details = localisation.getString("email_ns");
						log.log(Level.SEVERE, "Error: Notification, Attempt to do email notification but email server not set");
					}

				} else if(msg.target.equals("sms")) {   // SMS URL notification - SMS message is posted to an arbitrary URL 

					HashMap<String, String> sentEndPoints = new HashMap<> ();
					
					// Get the URL to use in sending the SMS
					String sql = "select s.sms_url "
							+ "from server s";

					String sms_url = null;
					pstmtGetSMSUrl = sd.prepareStatement(sql);
					ResultSet rs = pstmtGetSMSUrl.executeQuery();
					if(rs.next()) {
						sms_url = rs.getString("sms_url");	
					}

					if(sms_url != null) {
						ArrayList<String> smsList = null;
						ArrayList<String> responseList = new ArrayList<> ();
						log.fine("SMS question: " + msg.getEmailQuestionName(sd));
						if(msg.emailQuestionSet()) {
							smsList = GeneralUtilityMethods.getResponseForQuestion(sd, cResults, surveyId, msg.getEmailQuestionName(sd), msg.instanceId);
						} else {
							smsList = new ArrayList<String> ();
						}

						// Add the static sms numbers to the per question sms numbers
						for(String sms : msg.emails) {
							if(sms.length() > 0) {
								log.fine("Adding static sms: " + sms); 
								smsList.add(sms);
							}
						}

						if(smsList.size() > 0) {

							EmitSMS smsMgr = null;
							if(sms_url.equals("aws")) {
								String sender_id = "Smap";
								if(msg.subject != null && msg.subject.trim().length() > 0) {
									sender_id = msg.subject;
								}
								smsMgr = new EmitAwsSMS(sender_id, localisation);
							} else {
								smsMgr = new SMSExternalManager(sms_url, localisation);
							}

							for(String sms : smsList) {

								if(sentEndPoints.get(sms) == null) {
									log.fine("userevent: " + msg.user + " sending sms of '" + msg.content + "' to " + sms);
									responseList.add(smsMgr.sendSMS(sms, msg.content));
									sentEndPoints.put(sms, sms);
								} else {
									log.fine("Duplicate phone number: " + sms);
								}

							} 
						} else {
							log.fine("No phone numbers to send to");
							writeToMonitor = false;
						}

						notify_details = "Sending sms " + smsList.toString() 
						+ ((logContent == null || logContent.equals("null")) ? "" :" containing link " + logContent)
						+ " with response " + responseList.toString();

					} else {
						status = "error";
						error_details = "SMS URL not set";
						log.log(Level.SEVERE, "Error: Attempt to do SMS notification but SMS URL not set");
					}


				} else {
					status = "error";
					error_details = "Invalid target: " + msg.target;
					log.log(Level.SEVERE, "Error: Invalid target" + msg.target);
				}
			} else {
				notify_details = organisation.name;
				status = "error";
				error_details = localisation.getString("susp_notify");
				log.log(Level.SEVERE, "Error: notification services suspended");
			}

			// Write log message
			if(writeToMonitor) {
				if(!unsubscribedList.isEmpty()) {
					if(error_details == null) {
						error_details = "";
					}
					error_details += localisation.getString("c_unsubscribed") + ": " + String.join(",", unsubscribedList);
				}
				writeToLog(sd, organisation.id, msg.pId, surveyId, notify_details, status, 
						error_details, messageId, msg.target);
			}
		} finally {
			try {if (pstmtGetSMSUrl != null) {pstmtGetSMSUrl.close();}} catch (SQLException e) {}

		}
	}

	public void writeToLog(Connection sd, int oId, int pId, int surveyId, String notify_details,
			String status, String error_details, int messageId, String target) throws SQLException {
		writeToLog(sd, oId, pId, surveyId, notify_details, status, error_details, messageId, target, null);
	}

	public void writeToLog(Connection sd, int oId, int pId, int surveyId, String notify_details,
			String status, String error_details, int messageId, String target, String awsSesMessageId) throws SQLException {
		PreparedStatement pstmt = null;
		String sql = "insert into notification_log " +
				"(o_id, p_id, s_id, notify_details, status, status_details, event_time, message_id, type, aws_message_id) " +
				"values( ?, ?, ?, ?, ?, ?, now(), ?, ?, ?); ";

		/*
		 * Project Ids in notifications are no longer reliable as the survey Id is used to idnetify the project
		 * Hence set the project if it is missing
		 */
		if(pId <= 0 && surveyId > 0) {
			pId = GeneralUtilityMethods.getProjectId(sd, surveyId);
		}

		try {
			/*
			 * The outcome replaces whatever the message was last saying about itself.  A
			 * message that was waiting on a relay has a row on the monitor already, and it
			 * would otherwise stay there beside this one, still saying it is waiting.
			 */
			clearWaitingLog(sd, messageId);

			pstmt = sd.prepareStatement(sql);
			pstmt.setInt(1, oId);
			pstmt.setInt(2, pId);
			pstmt.setInt(3, surveyId);
			pstmt.setString(4, notify_details);
			pstmt.setString(5, status);
			pstmt.setString(6, error_details);
			pstmt.setInt(7, messageId);
			pstmt.setString(8, target);
			pstmt.setString(9, awsSesMessageId);

			pstmt.executeUpdate();
		} finally {
			try {if (pstmt != null) {pstmt.close();}} catch (SQLException e) {}
		}
	}

	/*
	 * Show a notification that cannot be sent yet on the monitor, so a message being deferred
	 * by a relay is visible while it waits instead of appearing nowhere until it either goes
	 * or is given up on.
	 *
	 * One row per message, refreshed on each attempt with the latest reason, then replaced by
	 * the outcome when there is one.
	 */
	public void writeWaitingToLog(Connection sd, int oId, int pId, int surveyId,
			String notify_details, String reason, int messageId, String target) throws SQLException {

		String sqlUpdate = "update notification_log "
				+ "set status_details = ?, "
				+ "notify_details = coalesce(?, notify_details), "
				+ "event_time = now() "
				+ "where message_id = ? "
				+ "and status = '" + STATUS_WAITING + "'";

		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sqlUpdate);
			pstmt.setString(1, reason);
			pstmt.setString(2, notify_details);
			pstmt.setInt(3, messageId);
			if(pstmt.executeUpdate() == 0) {
				writeToLog(sd, oId, pId, surveyId, notify_details, STATUS_WAITING, reason,
						messageId, target);
			}
		} finally {
			try {if (pstmt != null) {pstmt.close();}} catch (SQLException e) {}
		}
	}

	/*
	 * The message is not waiting any more.  Give the row the outcome rather than deleting it
	 * and writing another, so that what the monitor showed while it waited keeps its place.
	 */
	public void failWaitingLog(Connection sd, int oId, int pId, int surveyId,
			String notify_details, String reason, int messageId, String target) throws SQLException {

		String sql = "update notification_log "
				+ "set status = '" + STATUS_ERROR + "', "
				+ "status_details = ?, "
				+ "notify_details = coalesce(notify_details, ?), "
				+ "event_time = now() "
				+ "where message_id = ? "
				+ "and status = '" + STATUS_WAITING + "'";

		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setString(1, reason);
			pstmt.setString(2, notify_details);
			pstmt.setInt(3, messageId);
			if(pstmt.executeUpdate() == 0) {
				writeToLog(sd, oId, pId, surveyId, notify_details, STATUS_ERROR, reason,
						messageId, target);
			}
		} finally {
			try {if (pstmt != null) {pstmt.close();}} catch (SQLException e) {}
		}
	}

	private void clearWaitingLog(Connection sd, int messageId) throws SQLException {
		if(messageId <= 0) {
			return;
		}
		String sql = "delete from notification_log "
				+ "where message_id = ? "
				+ "and status = '" + STATUS_WAITING + "'";
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setInt(1, messageId);
			pstmt.executeUpdate();
		} finally {
			try {if (pstmt != null) {pstmt.close();}} catch (SQLException e) {}
		}
	}
	
	/*
	 * Get the start date for a period that ends on the provided end date
	 * Data is returned from the beginning of start to the end of end
	 * Hence for a period of one day, start and end date are the same 
	 * For a period of 1 week start date is 6 days before end date and so on
	 */
	ZonedDateTime getStartZDT(ZonedDateTime endDate, String period) throws Exception {
		if(period.equals(PeriodicTime.DAILY)) {
			return endDate;								
		} else if(period.equals(PeriodicTime.WEEKLY)) {
			return endDate.minusDays(6);
		} else if(period.equals(PeriodicTime.MONTHLY)) {
			return endDate.minusMonths(1).plusDays(1);
		} else if(period.equals(PeriodicTime.QUARTERLY)) {
			return endDate.minusMonths(3).plusDays(1);
		} else if(period.equals(PeriodicTime.YEARLY)) {
			return endDate.minusMonths(12).plusDays(1);
		} else {
			throw new Exception("Invalid report period: " + period);
		}
	}

	/*
	 * Look up the _user meta-column for the given submission from the results database.
	 * Returns null if the value cannot be determined.
	 */
	private String getSubmitterIdent(Connection sd, Connection cResults, int surveyId, String instanceId) {
		if (instanceId == null) return null;
		String table = GeneralUtilityMethods.getMainResultsTable(sd, cResults, surveyId);
		if (table == null) return null;
		String sql = "select _user from " + table + " where instanceid = ?";
		PreparedStatement pstmt = null;
		try {
			pstmt = cResults.prepareStatement(sql);
			pstmt.setString(1, instanceId);
			ResultSet rs = pstmt.executeQuery();
			if (rs.next()) return rs.getString(1);
		} catch (Exception e) {
			log.warning("Could not retrieve _user for instanceId " + instanceId + ": " + e.getMessage());
		} finally {
			try { if (pstmt != null) pstmt.close(); } catch (Exception ignored) {}
		}
		return null;
	}
}
