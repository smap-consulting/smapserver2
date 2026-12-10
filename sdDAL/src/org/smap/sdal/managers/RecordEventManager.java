package org.smap.sdal.managers;

import java.sql.Connection;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.logging.Logger;

import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.model.ConversationItemDetails;
import org.smap.sdal.model.DataItemChange;
import org.smap.sdal.model.UpdateConflicts;
import org.smap.sdal.model.DataItemChangeEvent;
import org.smap.sdal.model.EmailReplyData;
import org.smap.sdal.model.RecordUpdateEvent;
import org.smap.sdal.model.SubmissionMessage;
import org.smap.sdal.model.TaskEventChange;
import org.smap.sdal.model.TaskItemChange;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.reflect.TypeToken;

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
 * records changes to data records
 */
public class RecordEventManager {
	
	private static Logger log =
			 Logger.getLogger(RecordEventManager.class.getName());
	
	public static String CREATED = "created";
	public static String CHANGES = "changes";
	public static String TASK = "task";
	public static String ALERT = "alert";
	public static String ASSIGNED = "assigned";
	public static String NOTIFICATION = "notification";
	public static String DELETED = "deleted";
	public static String RESTORED = "restored";
	public static String INBOUND_MESSAGE = "inbound_msg";
	public static String OUTBOUND_MESSAGE = "outbound_msg";
	public static String NEW_CASE = "new_case";
	public static String EMAIL_REPLY = "email_reply";
	public static String CONFLICT = "conflict";				// Somebody else changed the same answers after the record was opened
	public static String CASE_CLOSED = "case_closed";		// A change of status closed the case
	public static String CASE_REOPENED = "case_reopened";	// A change of status opened a closed case again
	
	// Events that count as activity on a case, for alerts timed from the last activity.  Alerts,
	// notifications and messages sent by the server are not activity
	public static final String[] ACTIVITY_EVENTS = {"created", "changes", "assigned", "task", "inbound_msg",
			"email_reply", "restored", "new_case", "case_reopened"};

	public static String STATUS_SUCCESS = "success";
	public static String STATUS_NEW = "new";
	public static String STATUS_UNRESOLVED = "unresolved";
	public static String STATUS_RESOLVED = "resolved";
	
	/*
	 * The application acting, or null when a person is working directly.
	 *
	 * Carried on the manager rather than added to writeEvent, whose signature already has sixteen
	 * parameters and twenty six callers, none of which has an agent to declare.
	 */
	private String agent;

	public RecordEventManager() {
		
	}

	/*
	 * For a change made by something acting on a person's behalf.
	 *
	 * The pair is what makes the trail answerable: changed_by is the person, who for an agent is
	 * whoever approved the change, and agent is the program that made it. Either alone leaves a
	 * question that cannot be settled later - the person's name on its own cannot say whether they
	 * typed it or approved it, and the program's cannot say who let it.
	 */
	public RecordEventManager(String agent) {
		this.agent = agent;
	}

	/*
	 * For one change out of many made together.
	 *
	 * The identifier is the same on every record the change touched, which is what lets the whole
	 * thing be undone as the one action it was. Without it a bulk change is only a pile of unrelated
	 * edits that happen to share a timestamp.
	 */
	public RecordEventManager(String agent, String changeSet) {
		this.agent = agent;
		this.changeSet = changeSet;
	}

	private String changeSet;
	
	/*
	 * Save a change
	 */
	public void writeEvent(
			Connection sd, 
			Connection cResults,
			String event,
			String status,
			String user,
			String tableName, 
			String newInstance, 
			String changes,
			String task,
			String msg,
			String notification,
			String description,
			int sId,						// legacy
			String sIdent,
			int taskId,
			int assignmentId
			) throws SQLException {
		
		String sql = "insert into record_event ("
				+ "key,	"
				+ "table_name, "
				+ "event,"
				+ "status, "
				+ "instanceid,	"
				+ "changes, "
				+ "task, "
				+ "message, "
				+ "notification, "
				+ "description, "
				+ "success, "
				+ "msg, "
				+ "changed_by, "
				+ "change_survey, "
				+ "change_survey_version, "
				+ "task_id, "
				+ "assignment_id, "
				+ "agent, "
				+ "change_set, "
				+ "event_time) "
				+ "values(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, now())";
		PreparedStatement pstmt = null;
		
		String sqlSurvey = "select version " 
				+ " from survey " 
				+ " where ident = ?";
		PreparedStatement pstmtSurvey = null;
		
		// Don't use the actual instance id as it will change with every update
		String key = GeneralUtilityMethods.getThread(cResults, tableName, newInstance);
		
		// Set user id
		int uId = GeneralUtilityMethods.getUserId(sd, user);
		
		// Set survey ident and version
		int sVersion = 0;
		if(sIdent == null) {
			sIdent = GeneralUtilityMethods.getSurveyIdent(sd, sId);
		}
		
		pstmtSurvey = sd.prepareStatement(sqlSurvey);
		pstmtSurvey.setString(1, sIdent);
		ResultSet rs = pstmtSurvey.executeQuery();
		if(rs.next()) {
			sVersion = rs.getInt(1);
		}
		
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setString(1, key);
			pstmt.setString(2,  tableName);
			pstmt.setString(3,  event);
			pstmt.setString(4,  status);
			pstmt.setString(5,  newInstance);
			pstmt.setString(6,  changes);
			pstmt.setString(7,  task);
			pstmt.setString(8,  msg);
			pstmt.setString(9,  notification);
			pstmt.setString(10,  description);
			pstmt.setBoolean(11,  true);	// success
			pstmt.setString(12,  null);
			pstmt.setInt(13, uId);
			pstmt.setString(14,  sIdent);
			pstmt.setInt(15,  sVersion);
			pstmt.setInt(16,  taskId);
			pstmt.setInt(17,  assignmentId);
			pstmt.setString(18, agent);		// null unless something acted for the person
			pstmt.setString(19, changeSet);	// null unless this was one of many changes made together
			log.fine("Update history: " + pstmt.toString());
			pstmt.executeUpdate();
			
			/*
			 * Alert the user previously assigned to this record and the new user
			 */
			if(event.equals(RecordEventManager.ASSIGNED)) {
				MessagingManager mm = new MessagingManager(null);	// Assume no messages will require localisation!
				// Notify the users assigned to the record, there can be more than one
				java.util.List<String> owners = GeneralUtilityMethods.getAssignedUsers(cResults, tableName, key);
				for(String a : owners) {
					mm.userChange(sd, a);
				}
				// An assigned event - notify the newly assigned user
				if(user != null && !owners.contains(user)) {
					mm.userChange(sd, user);
				}
				
			}
			
		} finally {
			if(pstmt != null) try{pstmt.close();}catch(Exception e) {};
			if(pstmtSurvey != null) try{pstmtSurvey.close();}catch(Exception e) {};
		}
	}
	
	/*
	 * Save a change to task status 
	 */
	public void writeTaskStatusEvent(
			Connection sd, 
			Connection cResults,
			int taskId,
			int assignmentId,
			String status,
			String assigned,
			String taskName,
			boolean assign_auto
			) throws SQLException {
		
		log.fine("####################### TASK STATUS EVENT DISABLED FOR PERFORMANCE REASONS ##########################");
		if(true) {
			return;
		}
		
		String sqlUsingAssignment = "select t.update_id, f.table_name, t.id, t.schedule_at, t.schedule_finish "
				+ "from assignments a, tasks t, form f, survey s "
				+ "where t.survey_ident = s.ident "
				+ "and f.s_id = s.s_id "
				+ "and a.task_id = t.id "
				+ "and f.parentform = 0 "
				+ "and a.id = ?";
		String sqlUsingTask = "select t.update_id, f.table_name, t.id, t.schedule_at, t.schedule_finish "
				+ "from tasks t, form f, survey s "
				+ "where t.survey_ident = s.ident "
				+ "and f.s_id = s.s_id "
				+ "and f.parentform = 0 "
				+ "and t.id = ?";
		
		PreparedStatement pstmt = null;
		
		String sqlGetUsingAssignment = "select task, status from record_event "
				+ "where key = ? "
				+ "and event = 'task' "
				+ "and assignment_id = ?";
		
		String sqlGetUsingTask = "select task, status from record_event "
				+ "where key = ? "
				+ "and event = 'task' "
				+ "and task_id = ?";
		PreparedStatement pstmtGet = null;
		
		String sqlSetUsingAssignment = "update record_event "
				+ "set task = ?, "
				+ "assignment_id = ?, "
				+ "status = ? "
				+ "where key = ? "
				+ "and event = 'task' "
				+ "and assignment_id = ?";
		
		String sqlSetUsingTask = "update record_event "
				+ "set task = ?, "
				+ "assignment_id = ?, "
				+ "status = ? "
				+ "where key = ? "
				+ "and event = 'task' "
				+ "and task_id = ?";
		PreparedStatement pstmtSet = null;
		
		try {
			/*
			 * Get record information from the task
			 */
			
			if(assignmentId > 0) {
				pstmt = sd.prepareStatement(sqlUsingAssignment);
				pstmt.setInt(1, assignmentId);
			} else {
				pstmt = sd.prepareStatement(sqlUsingTask);
				pstmt.setInt(1, taskId);
			}
			log.fine("Get task info: " + pstmt.toString());
			
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				Gson gson = new GsonBuilder().disableHtmlEscaping().setDateFormat("yyyy-MM-dd HH:mm:ss").create();
				
				String updateId = rs.getString(1);
				String  tableName = rs.getString(2);
				taskId = rs.getInt(3);
				Timestamp scheduleAt = rs.getTimestamp(4);
				Timestamp scheduleFinish = rs.getTimestamp(5);
				
				if(updateId != null) {
					// Get the current Task Item Change and update it
					String key = GeneralUtilityMethods.getThread(cResults, tableName, updateId);
					if(key != null) {
						if(assignmentId > 0) {
							pstmtGet = sd.prepareStatement(sqlGetUsingAssignment);
							pstmtGet.setString(1,  key);
							pstmtGet.setInt(2,  assignmentId);
						} else {
							pstmtGet = sd.prepareStatement(sqlGetUsingTask);
							pstmtGet.setString(1,  key);
							pstmtGet.setInt(2, taskId);
						}
	
						// log.fine("Set autocommit false");
						sd.setAutoCommit(false);
						ResultSet rs2 = pstmtGet.executeQuery();
						if(rs2.next()) {
							String itemString = rs2.getString(1);
							String oldStatus = rs2.getString(2);
							if(itemString != null) {
								TaskItemChange tic = gson.fromJson(itemString, TaskItemChange.class);
								tic.taskEvents.add(new TaskEventChange(taskName, status, assigned, 
										null,		// comment
										scheduleAt,
										scheduleFinish,
										assign_auto
										));
								
								if(status == null) {
									status = oldStatus;
								}
								// Write the changed event back to the database
								if(assignmentId > 0) {
									pstmtSet = sd.prepareStatement(sqlSetUsingAssignment);
									pstmtSet.setInt(5, assignmentId);
								} else {
									pstmtSet = sd.prepareStatement(sqlSetUsingTask);
									pstmtSet.setInt(5, taskId);
								}
								pstmtSet.setString(1,gson.toJson(tic));
								pstmtSet.setInt(2, assignmentId);
								pstmtSet.setString(3, status);
								pstmtSet.setString(4, key);
								pstmtSet.executeUpdate();
							}	
						}
					}
					
					// log.fine("Set autocommit true");
					sd.setAutoCommit(true);
				}
			}
				
		} catch (Exception e) {
			try {sd.setAutoCommit(true);} catch(Exception ex) {};
			throw(e);
		} finally {
			if(pstmt != null) {try{pstmt.close();}catch(Exception e) {}}
			if(pstmtGet != null) {try{pstmtGet.close();}catch(Exception e) {}}
			if(pstmtSet != null) {try{pstmtSet.close();}catch(Exception e) {}}
		}
	}
	
	/*
	 * Get a list of event changes for a thread
	 */
	public ArrayList<DataItemChangeEvent> getChangeEvents(Connection sd, String tz, String tableName, 
			String key,
			boolean forDevice) throws SQLException {
		return getEvents(sd, tz, tableName, key, 0, forDevice);
	}

	/*
	 * The events kept for a case whose data was erased, without their content
	 */
	public ArrayList<DataItemChangeEvent> getErasedEvents(Connection sd, String tz, int erasureId, String key) throws SQLException {
		return getEvents(sd, tz, null, key, erasureId, false);
	}

	private ArrayList<DataItemChangeEvent> getEvents(Connection sd, String tz, String tableName, 
			String key,
			int erasureId,
			boolean forDevice) throws SQLException {
		
		ArrayList<DataItemChangeEvent> events = new ArrayList<DataItemChangeEvent> ();
		
		/*
		 * Every column is qualified because of the join below.  oauth_client has a status of its
		 * own, so an unqualified one is ambiguous and the whole query fails - which is what happened
		 * the first time this join was added.
		 */
		String sql = "select "
				+ "re.id, "
				+ "re.event, "
				+ "re.status,"
				+ "re.changes,"
				+ "re.task, "
				+ "re.message, "
				+ "re.notification, "
				+ "re.description, "
				+ "re.changed_by, "
				+ "re.change_survey, "
				+ "re.change_survey_version, "
				+ "re.agent, "
				+ "re.change_set, "
				+ "re.redacted_at is not null as redacted, "
				/*
				 * The application's name if it is still registered, so a person reading a record's
				 * history sees what acted rather than an identifier. The id stays in the column and
				 * is returned beside the name: the name is how somebody recognises it, the id is
				 * what the trail is actually anchored to, and a client that has since been removed
				 * still has to be identifiable.
				 */
				+ "c.client_name, "
				+ "to_char(timezone(?, re.event_time), 'YYYY-MM-DD HH24:MI:SS') as event_time "
				+ "from record_event re "
				+ "left join oauth_client c on c.client_id = re.agent "
				+ (erasureId > 0 ? "where re.erasure_id = ? " : "where re.table_name = ? and re.erased_at is null ")
				+ "and re.key = ? "
				+ "order by re.event_time desc";
		PreparedStatement pstmt = null;
		
		Gson gson = new GsonBuilder().disableHtmlEscaping().setDateFormat("yyyy-MM-dd HH:mm:ss").create();
		
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setString(1, tz);
			if(erasureId > 0) {
				pstmt.setInt(2, erasureId);
			} else {
				pstmt.setString(2, tableName);
			}
			pstmt.setString(3, key);
			log.fine("Get changes: " + pstmt.toString());
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				DataItemChangeEvent event = new DataItemChangeEvent();
				event.id = rs.getInt("id");
				event.event = rs.getString("event");
				event.userName = GeneralUtilityMethods.getUserName(sd, rs.getInt("changed_by"));
				event.redacted = rs.getBoolean("redacted");
				
				String changes = rs.getString("changes");
				if(changes != null) {
					if(CONFLICT.equals(event.event)) {
						event.conflict = gson.fromJson(changes, UpdateConflicts.class);
					} else if(CASE_CLOSED.equals(event.event) || CASE_REOPENED.equals(event.event)) {
						// Who had the case, kept to give it back; the description says what happened
					} else {
						event.changes = gson.fromJson(changes, new TypeToken<ArrayList<DataItemChange>>() {}.getType());
					}
				}
				String task = rs.getString("task");
				long scheduledFinish = 0;
				if(task != null) {
					event.task = gson.fromJson(task, TaskItemChange.class);
					if(event.task.taskEvents != null) {
						TaskEventChange lastEvent = event.task.taskEvents.get(event.task.taskEvents.size() - 1);
						if(lastEvent != null && lastEvent.schedule_finish != null) {
							scheduledFinish = lastEvent.schedule_finish.getTime();
						}
					}
				}
				String message = rs.getString("message");
				if(message != null) {
					event.message = gson.fromJson(message, ConversationItemDetails.class);
				}
				event.status = rs.getString("status");
				if(scheduledFinish > 0) {
					if(event.status.equals(TaskManager.STATUS_T_ACCEPTED) && (scheduledFinish < Calendar.getInstance().getTime().getTime())) {
						event.status = TaskManager.STATUS_T_LATE;
					}
				}
				
				String notification = rs.getString("notification");
				if(notification != null) {
					event.notification = gson.fromJson(notification, SubmissionMessage.class);
				}

				if(EMAIL_REPLY.equals(event.event)) {
					String replyMsg = rs.getString("message");
					if(replyMsg != null) {
						event.emailReply = gson.fromJson(replyMsg, EmailReplyData.class);
					}
				}

				event.description = rs.getString("description");
				/*
				 * Null for a change a person made directly, which is most of them, so the field is
				 * simply absent rather than saying "none" in every entry.
				 */
				event.changeSet = rs.getString("change_set");
				event.agentId = rs.getString("agent");
				if(event.agentId != null) {
					String clientName = rs.getString("client_name");
					event.agent = clientName != null ? clientName : event.agentId;
				}
				
				String sIdent = rs.getString("change_survey");
				if(sIdent != null) {				
					event.surveyName = GeneralUtilityMethods.getSurveyNameFromIdent(sd, sIdent);
					event.surveyVersion = rs.getInt("change_survey_version");
				}
				
				event.eventTime = rs.getString("event_time");
				event.tz = tz;
				
				/*
				 * If this data is destined for the client correct the URL of media files so they are authenticated using sessions
				 */
				if(!forDevice) {
					if(event.changes != null) {
						for(DataItemChange change : event.changes) {
							if(GeneralUtilityMethods.isAttachmentType(change.type)) {
								if(change.newVal != null && change.newVal.startsWith("attachments/")) {
									change.newVal = "app/" + change.newVal;
								}
								if(change.oldVal != null && change.oldVal.startsWith("attachments/")) {
									change.oldVal = "app/" + change.oldVal;
								}
							}
						}
					}
				}
				events.add(event);
				
			}
		} finally {
			if(pstmt != null) try{pstmt.close();}catch(Exception e) {};
		}
		
		return events;
	}
	
	/*
	 * Get a list of changes to a survey's data made by a second survey
	 * Initial event: created
	 * Change event: changes
	 */
	public ArrayList<ArrayList<RecordUpdateEvent>> getDataChanges(
			Connection sd, 
			String tz, 
			String tableName, 
			String creatingSurveyIdent, 
			String changingSurveyIdent,
			Date startDate,
			Date endDate) throws SQLException {
		
		ArrayList<ArrayList<RecordUpdateEvent>> events = new ArrayList<> ();
		HashMap<String, ArrayList<RecordUpdateEvent>> eventMap = new HashMap<> ();
		
		StringBuilder sql = new StringBuilder("select "
				+ "key, "				
				+ "event, "
				+ "status,"
				+ "to_char(timezone(?, event_time), 'YYYY-MM-DD HH24:MI:SS') as event_time "
				+ "from record_event "
				+ "where table_name = ? "
				+ "and erased_at is null "
				+ "and ((event = 'created' and change_survey = ?) or (event = 'changes' and change_survey = ?)) ");
		PreparedStatement pstmt = null;
		
		String sqlRestrictToDateRange = GeneralUtilityMethods.getDateRange(startDate, endDate, "event_time");
		if(sqlRestrictToDateRange.trim().length() > 0) {
			sql.append(" and " + sqlRestrictToDateRange);
		}
		
		sql.append("order by event_time asc");
		
		try {
			pstmt = sd.prepareStatement(sql.toString());
			int idx = 1;
			pstmt.setString(idx++, tz);
			pstmt.setString(idx++, tableName);
			pstmt.setString(idx++, creatingSurveyIdent);
			pstmt.setString(idx++, changingSurveyIdent);
			
			// if date filter is set then add it
			if(sqlRestrictToDateRange != null && sqlRestrictToDateRange.trim().length() > 0) {
				if(startDate != null) {
					pstmt.setTimestamp(idx++, GeneralUtilityMethods.startOfDay(startDate, tz));
				}
				if(endDate != null) {
					pstmt.setTimestamp(idx++, GeneralUtilityMethods.endOfDay(endDate, tz));
				}
			}	
			
			log.fine("Get data changes: " + pstmt.toString());
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				
				RecordUpdateEvent item = new RecordUpdateEvent();
				
				String key = rs.getString("key");
				item.event = rs.getString("event");
				item.status = rs.getString("status");
				item.eventTime = rs.getString("event_time");
 				ArrayList<RecordUpdateEvent> record = eventMap.get(key);
				if(record == null) {
					record = new ArrayList<RecordUpdateEvent> ();
					eventMap.put(key, record);
					events.add(record);
				}
				record.add(item);
					
			}
		} finally {
			if(pstmt != null) try{pstmt.close();}catch(Exception e) {};
		}
		
		return events;
	}
	
	public void writeEmailReply(Connection sd, Connection cResults,
			String instanceId, String surveyIdent, int messageId, EmailReplyData reply) throws SQLException {

		String tableName = GeneralUtilityMethods.getMainResultsTableSurveyIdent(sd, cResults, surveyIdent);
		if(tableName == null) {
			log.warning("writeEmailReply: no table found for survey " + surveyIdent);
			return;
		}
		String key = GeneralUtilityMethods.getThread(cResults, tableName, instanceId);
		if(key == null) {
			log.warning("writeEmailReply: no thread key for instance " + instanceId);
			return;
		}

		Gson gson = new GsonBuilder().disableHtmlEscaping().setDateFormat("yyyy-MM-dd HH:mm:ss").create();

		String sql = "insert into record_event ("
				+ "key, table_name, event, status, instanceid, message, description, "
				+ "success, ses_message_id, event_time) "
				+ "values(?, ?, ?, ?, ?, ?, ?, true, ?, "
				+ "?::timestamptz)";
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setString(1, key);
			pstmt.setString(2, tableName);
			pstmt.setString(3, EMAIL_REPLY);
			pstmt.setString(4, STATUS_SUCCESS);
			pstmt.setString(5, instanceId);
			pstmt.setString(6, gson.toJson(reply));
			pstmt.setString(7, "Reply from " + reply.fromAddress);
			pstmt.setString(8, reply.replyMessageId);
			pstmt.setString(9, reply.sentAt != null ? reply.sentAt : "1970-01-01T00:00:00Z");
			log.fine("Write email reply: " + pstmt.toString());
			pstmt.executeUpdate();
		} finally {
			if(pstmt != null) try{pstmt.close();}catch(Exception e){}
		}
	}

	/*
	 * What is kept of an event when its content is removed.  Kept: what happened, when, by whom, which
	 * questions changed and the state of tasks.  Removed: answer values, message text and addresses,
	 * task names and comments, notification content and free text.  Anything not listed here goes,
	 * so a field added to these objects later is removed until it is added to a list.
	 */
	private static final Set<String> KEEP_CHANGES = new HashSet<>(java.util.Arrays.asList(
			"col", "displayName", "type", "rows", "changes", "items", "kind", "name", "repeat", "repeatTable",
			"table", "openedInstance", "savedInstance", "theirsInstance", "theirsUser", "theirsTime",
			"resolvedBy", "resolvedTime"));
	private static final Set<String> KEEP_TASK = new HashSet<>(java.util.Arrays.asList(
			"taskId", "assignmentId", "taskEvents", "when", "status", "assigned", "schedule_at",
			"schedule_finish", "assign_auto"));
	private static final Set<String> KEEP_MESSAGE = new HashSet<>(java.util.Arrays.asList(
			"channel", "inbound", "ts", "sentAt"));
	private static final Set<String> KEEP_NOTIFICATION = new HashSet<>(java.util.Arrays.asList(
			"target"));
	private static final Set<String> KEEP_CASE_STATE = new HashSet<>(java.util.Arrays.asList(
			"instance", "from", "to", "caseSurvey"));
	private static final Pattern ATTACHMENT = Pattern.compile("attachments/[A-Za-z0-9_\\-]+/[A-Za-z0-9_\\-]+(\\.[A-Za-z0-9]+)?");

	/*
	 * Remove the content of the events of some records of a table, keeping the facts of what happened
	 * Records are identified by their thread, which is the key of their events
	 * Returns the attachments the events referred to, such as files sent with notifications and email
	 *  replies, so the caller can remove them
	 */
	public Set<String> redactEvents(Connection sd, String tableName, Collection<String> threads) throws SQLException {
		if(threads == null || threads.isEmpty()) {
			redactedCount = 0;
			return new LinkedHashSet<>();
		}
		return redact(sd, tableName, threads, 0);
	}

	/*
	 * Remove the content of every event of a table whose data is being erased
	 * The events are kept, marked as erased and linked to the record of the erasure, and can no longer be changed
	 * Who had a closed case is also removed, the case summary keeps them as user ids
	 */
	public Set<String> eraseTableEvents(Connection sd, String tableName, int erasureId) throws SQLException {
		return redact(sd, tableName, null, erasureId);
	}

	/*
	 * As eraseTableEvents, for some cases of the table
	 */
	public Set<String> eraseThreadEvents(Connection sd, String tableName, Collection<String> threads, int erasureId) throws SQLException {
		return redact(sd, tableName, threads, erasureId);
	}

	/*
	 * The number of events the last redaction changed
	 */
	public int getRedactedCount() {
		return redactedCount;
	}
	private int redactedCount = 0;

	private Set<String> redact(Connection sd, String tableName, Collection<String> threads, int erasureId) throws SQLException {

		Set<String> attachments = new LinkedHashSet<>();
		boolean erase = erasureId > 0;

		String sql = "select id, event, changes, task, message, notification, description "
				+ "from record_event "
				+ "where table_name = ? "
				+ (threads != null ? "and key = any(?) " : "")
				+ (erase ? "and erased_at is null" : "and redacted_at is null and erased_at is null");
		String sqlUpdate = "update record_event set "
				+ "changes = ?, "
				+ "task = ?, "
				+ "message = ?, "
				+ "notification = ?, "
				+ "description = ?, "
				+ "msg = null, "
				+ "redacted_at = coalesce(redacted_at, now()) "
				+ (erase ? ", erased_at = now(), erasure_id = ? " : "")
				+ "where id = ?";

		try (PreparedStatement pstmt = sd.prepareStatement(sql);
				PreparedStatement pstmtUpdate = sd.prepareStatement(sqlUpdate)) {

			pstmt.setString(1, tableName);
			if(threads != null) {
				pstmt.setArray(2, sd.createArrayOf("text", threads.toArray()));
			}
			ResultSet rs = pstmt.executeQuery();
			int count = 0;
			while(rs.next()) {
				String event = rs.getString("event");
				String changes = rs.getString("changes");
				String task = rs.getString("task");
				String message = rs.getString("message");
				String notification = rs.getString("notification");
				String description = rs.getString("description");

				findAttachments(message, attachments);
				findAttachments(notification, attachments);

				/*
				 * The close and reopen events hold who had the case, so it can be given back on reopen,
				 * and their description says which status closed it.  Neither is about the subject.
				 * When the data is erased the case cannot be reopened so who had it is removed.
				 */
				boolean caseState = CASE_CLOSED.equals(event) || CASE_REOPENED.equals(event);
				String keptChanges;
				if(caseState) {
					keptChanges = erase ? keepOnly(changes, KEEP_CASE_STATE) : changes;
				} else {
					keptChanges = keepOnly(changes, KEEP_CHANGES);
				}

				int idx = 1;
				pstmtUpdate.setString(idx++, keptChanges);
				pstmtUpdate.setString(idx++, keepOnly(task, KEEP_TASK));
				pstmtUpdate.setString(idx++, keepOnly(message, KEEP_MESSAGE));
				pstmtUpdate.setString(idx++, keepOnly(notification, KEEP_NOTIFICATION));
				pstmtUpdate.setString(idx++, caseState ? description : null);
				if(erase) {
					pstmtUpdate.setInt(idx++, erasureId);
				}
				pstmtUpdate.setInt(idx++, rs.getInt("id"));
				pstmtUpdate.executeUpdate();
				count++;
			}
			redactedCount = count;
			log.info((erase ? "Erased" : "Removed") + " the content of " + count + " events of " + tableName);
		}
		return attachments;
	}

	private void findAttachments(String json, Set<String> attachments) {
		if(json != null) {
			Matcher m = ATTACHMENT.matcher(json);
			while(m.find()) {
				attachments.add(m.group());
			}
		}
	}

	/*
	 * Keep only the listed members of a JSON value, at every level
	 * Null if the value is empty or cannot be read, as content that cannot be read cannot be checked
	 */
	private String keepOnly(String json, Set<String> keep) {
		if(json == null) {
			return null;
		}
		try {
			JsonElement e = JsonParser.parseString(json);
			JsonElement out = keepOnly(e, keep);
			return out == null ? null : out.toString();
		} catch (Exception e) {
			return null;
		}
	}

	private JsonElement keepOnly(JsonElement e, Set<String> keep) {
		if(e == null || e.isJsonNull()) {
			return null;
		} else if(e.isJsonObject()) {
			JsonObject out = new JsonObject();
			for(Map.Entry<String, JsonElement> m : e.getAsJsonObject().entrySet()) {
				if(keep.contains(m.getKey())) {
					JsonElement v = m.getValue();
					if(v.isJsonObject() || v.isJsonArray()) {
						v = keepOnly(v, keep);
					}
					if(v != null) {
						out.add(m.getKey(), v);
					}
				}
			}
			return out;
		} else if(e.isJsonArray()) {
			JsonArray out = new JsonArray();
			for(JsonElement v : e.getAsJsonArray()) {
				if(v.isJsonObject() || v.isJsonArray()) {
					JsonElement k = keepOnly(v, keep);
					if(k != null) {
						out.add(k);
					}
				}
				// A bare value in a list is content, such as an address or a file, not structure
			}
			return out;
		}
		return null;		// A bare value at the top is content
	}

}
