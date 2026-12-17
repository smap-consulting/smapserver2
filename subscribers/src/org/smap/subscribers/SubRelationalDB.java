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

package org.smap.subscribers;

import java.io.File;
import java.io.InputStream;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.ResourceBundle;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.logging.Level;
import java.util.logging.Logger;

import javax.xml.parsers.DocumentBuilderFactory;
import org.smap.sdal.Utilities.AdvisoryLock;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.Utilities.UtilityMethodsEmail;
import org.smap.sdal.constants.SmapServerMeta;
import org.smap.sdal.legacy.IE;
import org.smap.sdal.legacy.SurveyInstance;
import org.smap.sdal.legacy.UtilityMethods;
import org.smap.sdal.managers.CaseManager;
import org.smap.sdal.model.CaseManagementSettings;
import org.smap.sdal.managers.CaseStatusManager;
import org.smap.sdal.managers.ForeignKeyManager;
import org.smap.sdal.managers.KeyManager;
import org.smap.sdal.managers.UploadEventManager;
import org.smap.sdal.managers.RecordEventManager;
import org.smap.sdal.managers.RecordVersionManager;
import org.smap.sdal.managers.SubmissionEventManager;
import org.smap.sdal.managers.SurveyManager;
import org.smap.sdal.managers.TaskManager;
import org.smap.sdal.managers.UserManager;
import org.smap.sdal.managers.MessagingManager;
import org.smap.sdal.managers.ConversationManager;
import org.smap.sdal.managers.NotificationManager;
import org.smap.sdal.model.Organisation;
import org.smap.sdal.model.CaseConversation;
import org.smap.sdal.model.AuditData;
import org.smap.sdal.model.AuditItem;
import org.smap.sdal.model.CMS;
import org.smap.sdal.model.DataItemChange;
import org.smap.sdal.model.SubFormRowChange;
import org.smap.sdal.model.DatabaseConnections;
import org.smap.sdal.model.ForeignKey;
import org.smap.sdal.model.MediaChange;
import org.smap.sdal.model.SubmissionMessage;
import org.smap.sdal.model.SubscriberEvent;
import org.smap.sdal.model.Survey;
import org.smap.sdal.model.UniqueKey;
import org.smap.sdal.model.UpdateConflict;
import org.smap.sdal.model.UpdateConflicts;
import org.smap.sdal.Utilities.SQLInsertException;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

public class SubRelationalDB extends Subscriber {

	private Logger log;
	
	private class Keys {
		ArrayList<Integer> duplicateKeys = new ArrayList<Integer>();
		int newKey = 0;
	}

	String gBasePath = null;
	String gFilePath = null;
	String gAuditFilePath = null;

	/*
	 * The application that submitted this, when it was not a person filling in a form.
	 *
	 * Held as a field rather than passed down, because the record's created event is written four
	 * calls deep and every signature on the way already carries a dozen arguments. Set from the
	 * upload before the work starts, alongside the base path and the survey.
	 */
	private String agent = null;

	public void setAgent(String agent) {
		this.agent = agent;
	}
	AdvisoryLock lockTableChange;
	AdvisoryLock lockRecordUpdate;

	/*
	 * Batch mode: several records applied as one transaction by applyBatch (the Ingest module).  The
	 * caller holds the connections, the locks and the transaction, so nothing here commits or releases a lock
	 */
	private boolean batchMode = false;

	/*
	 * Set for a record from a report file: the columns of the main form the file supplied.  An update keeps
	 * the existing value of every other column, keeps the record's repeat rows, and never replaces the record
	 * whatever the survey's key policy.  Null for every other submission
	 */
	private Set<String> presentCols = null;
	private static final String ROW_ID = "_row_id";	// Identifies a repeat row across versions of a record
	private String savedInstanceId = null;	// The instance id of the version being saved
	boolean isCaseClosed = false;		// Set to true if this update closes a case /(the case may already be closed)
	
	private Survey survey = null;
	private Gson gson =  new GsonBuilder().disableHtmlEscaping().setDateFormat("yyyy-MM-dd").create();
	
	/**
	 * @param args
	 */
	public SubRelationalDB() {
		super();

	}

	@Override
	public String getDest() {
		return "upload";

	}

	@Override
	public ArrayList<MediaChange> upload(Logger log, SurveyInstance instance, InputStream is, String submittingUser, 
			boolean temporaryUser,
			String server, String device, SubscriberEvent se, String confFilePath, String formStatus,
			String basePath, String filePath, String updateId, int ue_id, Date uploadTime,
			String surveyNotes, String locationTrigger, String auditFilePath, ResourceBundle l, Survey survey) {

		localisation = l;
		tz = "UTC";			// Default default time zone
		gBasePath = basePath;
		gFilePath = filePath;
		gAuditFilePath = auditFilePath;
		this.log = log;

		if(gBasePath == null || gBasePath.equals("/ebs1")) {
			gBasePath = "/ebs1/servers/" + server.toLowerCase();
		}
		formStatus = (formStatus == null) ? "complete" : formStatus;

		// Open the configuration file
		DocumentBuilderFactory dbf = GeneralUtilityMethods.getDocumentBuilderFactory();
		DatabaseConnections dbc = new DatabaseConnections();
	
		SubmissionEventManager sem = new SubmissionEventManager();
		
		try {

			GeneralUtilityMethods.getDatabaseConnections(dbf, dbc, confFilePath);			
			lockTableChange = new AdvisoryLock(dbc.sd, 1, survey.getId());	// If necessary lock at the survey level - must be closed on exit
			/*
			 * Changes to records are locked across the bundle, as any survey in it can change a record,
			 * and with the console, which makes a new version of a record when it changes one
			 */
			int bundleSurveyId = survey.getId();
			if(survey.surveyData.groupSurveyIdent != null && !survey.surveyData.groupSurveyIdent.equals(survey.getIdent())) {
				int id = GeneralUtilityMethods.getSurveyId(dbc.sd, survey.surveyData.groupSurveyIdent);
				if(id > 0) {
					bundleSurveyId = id;
				}
			}
			lockRecordUpdate = new AdvisoryLock(dbc.sd, RecordVersionManager.RECORD_LOCK, bundleSurveyId);
			this.survey = survey;

			int assignmentId = getAssignmentId(dbc.sd, ue_id);
			
			String thread = writeAllTableContent(dbc.sd, dbc.results, instance, submittingUser, server, device, 
					formStatus, updateId, uploadTime, surveyNotes, 
					locationTrigger, assignmentId, survey.surveyData.o_id);	
			
			/*
			 * Create an item in the submission event queue for the processing of
			 * notifications, Tasks and Linkage events associated with this submission
			 */
			sem.writeToQueue(log, dbc.sd, ue_id, null, thread);

			/*
			 * Process any webform notifications stored alongside the submission
			 */
			processWebformNotifications(log, dbc.sd, dbc.results, filePath, instance, survey, submittingUser,
					temporaryUser, updateId);

			/*
			 * Update the assignment status
			 */
			if(assignmentId > 0) {
				String id = updateId;
				if(id == null) {
					id = instance.getUuid();
				}
				applyAssignmentStatus(dbc.sd, dbc.results, assignmentId, id);
			}
			
			se.setStatus("success");			

		} catch (SQLInsertException e) {  

			se.setStatus("error");
			se.setReason(e.getMessage());

		} catch (Exception e) {
			e.printStackTrace();
			se.setStatus("error");
			se.setReason("Configuration File:" + e.getMessage());
			
		} finally {
			try {
				lockTableChange.release("top level");    // Ensure lock is released before closing
				lockRecordUpdate.release("top level");
				lockTableChange.close("top level");
				lockRecordUpdate.close("top level");
			} catch (Exception e) {
				log.log(Level.SEVERE, e.getMessage(), e);
			}
			try {
				if (dbc.sd != null) {
					dbc.sd.close();
				}
			} catch (SQLException e) {
				log.log(Level.SEVERE, e.getMessage(), e);
			}
			
			try {
				if (dbc.results != null) {
					dbc.results.close();
				}
			} catch (SQLException e) {
				log.log(Level.SEVERE, e.getMessage(), e);
			}
			

		}

		return mediaChanges;
	}

	/*
	 * A record of a batch: its instance, the survey, the record it updates (null to create one) and the main
	 * form columns supplied.  thread is set once the batch has been applied
	 */
	public static class BatchItem {
		public SurveyInstance instance;
		public Survey survey;
		public String updateId;
		public Set<String> presentCols;
		public String thread;
	}

	/*
	 * Apply several records, of one or more surveys, as one transaction: every record is written or none is.
	 * Used for report files (the Ingest module).  The record history written to the survey definitions database
	 * is in a transaction of its own, committed straight after the records, so it is kept or rolled back with them.
	 *
	 * Tables are brought up to date first, outside the transaction, as a normal submission does.  The record locks
	 * of every bundle are then taken, in order of survey id so that two batches cannot wait on each other, and held
	 * to the end.  Notifications are not sent here: the caller queues each record's submission event once this returns
	 */
	public void applyBatch(Logger log, List<BatchItem> items, String user, String server, String device,
			String confFilePath, String basePath, Date uploadTime, ResourceBundle l) throws Exception {

		this.log = log;
		localisation = l;
		tz = "UTC";
		gBasePath = basePath;
		gFilePath = null;
		gAuditFilePath = null;
		agent = device;

		DocumentBuilderFactory dbf = GeneralUtilityMethods.getDocumentBuilderFactory();
		DatabaseConnections dbc = new DatabaseConnections();
		HashMap<Integer, AdvisoryLock> tableLocks = new HashMap<> ();
		TreeMap<Integer, AdvisoryLock> recordLocks = new TreeMap<> ();
		boolean inTransaction = false;

		try {
			GeneralUtilityMethods.getDatabaseConnections(dbf, dbc, confFilePath);

			// Tables, and a lock for each survey's table changes and each bundle's records
			for(BatchItem item : items) {
				int sId = item.survey.getId();
				if(!tableLocks.containsKey(sId)) {
					AdvisoryLock tl = new AdvisoryLock(dbc.sd, 1, sId);
					tableLocks.put(sId, tl);
					UtilityMethods.createSurveyTables(dbc.sd, dbc.results, localisation, sId, item.survey.getIdent(), tz, tl);
				}
				int bundleSurveyId = sId;
				String groupIdent = item.survey.surveyData.groupSurveyIdent;
				if(groupIdent != null && !groupIdent.equals(item.survey.getIdent())) {
					int id = GeneralUtilityMethods.getSurveyId(dbc.sd, groupIdent);
					if(id > 0) {
						bundleSurveyId = id;
					}
				}
				if(!recordLocks.containsKey(bundleSurveyId)) {
					recordLocks.put(bundleSurveyId, new AdvisoryLock(dbc.sd, RecordVersionManager.RECORD_LOCK, bundleSurveyId));
				}
			}
			for(AdvisoryLock rl : recordLocks.values()) {
				rl.lock("batch");
			}

			dbc.sd.setAutoCommit(false);
			dbc.results.setAutoCommit(false);
			inTransaction = true;
			batchMode = true;

			for(BatchItem item : items) {
				survey = item.survey;
				presentCols = item.presentCols;
				lockTableChange = tableLocks.get(item.survey.getId());
				lockRecordUpdate = null;		// Not used in batch mode
				item.thread = writeAllTableContent(dbc.sd, dbc.results, item.instance, user, server, device,
						"complete", item.updateId, uploadTime, null, null, 0, item.survey.surveyData.o_id);
			}

			dbc.results.commit();
			dbc.sd.commit();
			inTransaction = false;

		} catch (Exception e) {
			if(inTransaction) {
				try {dbc.results.rollback();} catch (Exception ex) {}
				try {dbc.sd.rollback();} catch (Exception ex) {}
			}
			throw e;
		} finally {
			batchMode = false;
			presentCols = null;
			survey = null;
			try {if(dbc.results != null) {dbc.results.setAutoCommit(true);}} catch (Exception e) {}
			try {if(dbc.sd != null) {dbc.sd.setAutoCommit(true);}} catch (Exception e) {}
			if(!recordLocks.isEmpty()) {
				recordLocks.firstEntry().getValue().release("batch");		// Releases every lock of the connection
			}
			for(AdvisoryLock lk : recordLocks.values()) {
				lk.close("batch");
			}
			for(AdvisoryLock lk : tableLocks.values()) {
				lk.close("batch");
			}
			try {if (dbc.sd != null) {dbc.sd.close();}} catch (SQLException e) {}
			try {if (dbc.results != null) {dbc.results.close();}} catch (SQLException e) {}
		}
	}

	private static class WebformNotification {
		String target;
		ArrayList<String> emails;
		String subject;
		String content;
		String attach;
		String ourNumber;
		String toNumber;
		String msgChannel;
		ArrayList<String> extraFileNames;
	}

	/*
	 * Send the messages a user queued in the webform while editing a record
	 *
	 * The messages arrive with the submission, so they are whatever the client sent.  Apply the
	 * rules the webform applies when it offers the panel, as anything can be sent here: only an
	 * organisation that allows it, only when editing an existing record, never from an anonymous
	 * public link, only the message types the user is offered, and a conversation message only
	 * to the case's own conversation, whose numbers come from the record and not the client.
	 * Without this any submission could send email, sms and whatsapp messages to anyone.
	 */
	private void processWebformNotifications(Logger log, Connection sd, Connection cResults, String filePath,
			SurveyInstance instance, Survey survey, String submittingUser,
			boolean temporaryUser, String updateId) {
		File xmlFile = new File(filePath);
		File notifFile = new File(xmlFile.getParent(), "notifications.json");
		if (!notifFile.exists()) {
			return;
		}
		try {
			Organisation organisation = GeneralUtilityMethods.getOrganisation(sd, survey.surveyData.o_id);
			String refused = null;
			if(organisation == null || !organisation.notification_webform) {
				refused = "the organisation does not allow notifications from the webform";
			} else if(updateId == null) {
				refused = "the submission does not edit an existing record";
			} else if(temporaryUser) {
				refused = "the submission is from a temporary user";
			}
			if(refused != null) {
				log.warning("Webform notifications from " + submittingUser + " for " + survey.surveyData.ident 
						+ " not sent: " + refused);
				return;
			}
			ArrayList<String> allowedTypes = new NotificationManager(localisation)
					.getNotificationTypes(sd, submittingUser, "console");

			String json = org.apache.commons.io.FileUtils.readFileToString(notifFile, java.nio.charset.StandardCharsets.UTF_8);
			java.lang.reflect.Type listType = new com.google.gson.reflect.TypeToken<ArrayList<WebformNotification>>(){}.getType();
			ArrayList<WebformNotification> notifications = gson.fromJson(json, listType);
			if (notifications == null || notifications.isEmpty()) {
				return;
			}
			MessagingManager mm = new MessagingManager(localisation);
			int pId = GeneralUtilityMethods.getProjectId(sd, survey.surveyData.id);
			for (WebformNotification wn : notifications) {
				
				String ourNum = null;
				String toNum = null;
				String channel = null;
				if("conversation".equals(wn.target)) {
					ConversationManager convMgr = new ConversationManager(localisation, tz);
					// The edit is now the record, fall back to the record it replaced in case it is not visible yet
					CaseConversation conv = convMgr.getCaseConversation(sd, cResults, survey.surveyData.ident, instance.getUuid());
					if(conv == null) {
						conv = convMgr.getCaseConversation(sd, cResults, survey.surveyData.ident, updateId);
					}
					if(conv == null) {
						log.warning("Webform conversation message from " + submittingUser + " not sent: the case has no conversation");
						continue;
					}
					ourNum = conv.ourNumber;
					toNum = conv.theirNumber;
					channel = conv.channel;
				} else if(wn.target == null || !(wn.target.equals("email") || wn.target.equals("sms")) 
						|| !allowedTypes.contains(wn.target)) {
					log.warning("Webform notification from " + submittingUser + " not sent: type " + wn.target + " is not allowed");
					continue;
				} else if(wn.target.equals("sms")) {
					ourNum = wn.ourNumber;
					toNum = wn.toNumber;
					channel = wn.msgChannel;
				}
				ArrayList<String> emails = wn.target.equals("email") ? wn.emails : null;
				// For sms/conversation: treat toNumber as single email-like recipient in the emails list
				if (toNum != null && emails == null) {
					emails = new ArrayList<>();
					emails.add(toNum);
				}
				SubmissionMessage subMsg = new SubmissionMessage(
						null,
						"Webform Notification",
						0,
						pId,
						survey.surveyData.ident,
						null,
						instance.getUuid(),
						null,
						wn.subject,
						wn.content,
						wn.attach,
						false,
						false,
						0,
						null,
						null,
						false,
						emails,
						wn.target,
						submittingUser,
						"https",		// Scheme, used to create links in emails such as the opt in link
						null,
						null,
						null,
						0,
						null,
						null,
						null,
						0,
						ourNum,
						channel,
						new java.sql.Timestamp(new java.util.Date().getTime()));
				subMsg.contentIsText = true;		// Typed into a text box, not an HTML template
				if (wn.extraFileNames != null && !wn.extraFileNames.isEmpty()) {
					subMsg.extraFilePaths = new ArrayList<>();
					subMsg.extraFileNames = new ArrayList<>();
					subMsg.extraAttachmentUrls = new ArrayList<>();
					log.fine("Processing " + wn.extraFileNames.size() + " notification attachment(s). basePath=" + gBasePath + " sIdent=" + survey.surveyData.ident);
					File xmlDir = xmlFile.getParentFile();
					String[] dirFiles = xmlDir.list();		// Also used to match a name below
					for (String fn : wn.extraFileNames) {
						File extraFile = new File(xmlFile.getParent(), fn);
						// If not found, try to match by normalizing Unicode spaces (e.g. U+202F vs U+0020)
						if (!extraFile.exists() && dirFiles != null) {
							String normFn = fn.replaceAll("[\\p{Zs}\\u00A0\\u202F\\u00E2\\u0080\\u00AF]", " ").trim();
							for (String df : dirFiles) {
								String normDf = df.replaceAll("[\\p{Zs}\\u00A0\\u202F\\u00E2\\u0080\\u00AF]", " ").trim();
								if (normDf.equals(normFn)) {
									extraFile = new File(xmlDir, df);
									// Rare, and says the submission and the disk disagree on the name
									log.info("Notification attachment matched by normalised name: " + df);
									break;
								}
							}
						}
						log.fine("Notification attachment: " + fn + " exists=" + extraFile.exists() + " path=" + extraFile.getAbsolutePath());
						if (extraFile.exists()) {
							try {
								String fragment = GeneralUtilityMethods.createAttachments(
										log, sd, fn, extraFile, gBasePath,
										survey.surveyData.ident, null, null, survey.surveyData.o_id);
								log.fine("createAttachments returned: " + fragment);
								if (fragment != null) {
									String absPath = gBasePath + "/" + fragment;
									log.fine("Attachment processed: absPath=" + absPath + " exists=" + new java.io.File(absPath).exists());
									subMsg.extraFilePaths.add(absPath);
									subMsg.extraFileNames.add(fn.startsWith("notif_") ? fn.substring(6) : fn);
									subMsg.extraAttachmentUrls.add(fragment);
								}
							} catch (Exception e) {
								log.log(Level.WARNING, "Failed to process notification attachment: " + fn, e);
								subMsg.extraFilePaths.add(extraFile.getAbsolutePath());
								subMsg.extraFileNames.add(fn.startsWith("notif_") ? fn.substring(6) : fn);
							}
						} else {
							/*
							 * The name in the submission matches nothing on disk, even after
							 * normalising the unicode spaces.  This is the one place the
							 * directory listing and the character codes of the name earn their
							 * keep, so report them here rather than for every attachment.
							 */
							log.warning("Extra notification file not found: " + extraFile.getAbsolutePath()
									+ " name=" + describeChars(fn)
									+ " dir=" + (dirFiles == null ? "unreadable" : java.util.Arrays.toString(dirFiles)));
						}
					}
					log.fine("Notification attachments result: extraFilePaths=" + subMsg.extraFilePaths + " extraAttachmentUrls=" + subMsg.extraAttachmentUrls);
				}
				mm.createMessage(sd, survey.surveyData.o_id, NotificationManager.TOPIC_SUBMISSION, "", gson.toJson(subMsg),
						MessagingManager.getOrderingKey(wn.target, instance.getUuid()));
				log.info("Queued webform notification: target=" + wn.target);
			}
		} catch (Exception e) {
			log.log(Level.WARNING, "Error processing webform notifications: " + e.getMessage(), e);
		}
	}

	/*
	 * Apply any changes to assignment status
	 */
	private void applyAssignmentStatus(Connection sd, Connection cResults, int assignmentId,
			String updateId) {

		PreparedStatement pstmt = null;
		PreparedStatement pstmtRepeats = null;
		PreparedStatement pstmtUpdateId = null;
		PreparedStatement pstmtUsers = null;

		String sql = "update assignments set status = 'submitted', completed_date = now() "
				+ "where id = ? ";

		String sqlRepeats = "update tasks set repeat_count = repeat_count + 1 "
				+ "where id = (select task_id from assignments where id = ?)";
		
		String sqlUpdateId = "update tasks set update_id = ? "
				+ "where id = (select task_id from assignments where id = ?) "
				+ "and update_id is null";

		String sqlGetAssignedUser = "select u.ident from users u, assignments a, tasks t "
				+ "where u.temporary = false "
				+ "and u.id = a.assignee "
				+ "and a.task_id = t.id "
				+ "and not t.repeat "
				+ "and a.id = ?"; 
		try {

			UserManager um = new UserManager(null);
			
			pstmt = sd.prepareStatement(sql);
			pstmtRepeats = sd.prepareStatement(sqlRepeats);
			pstmtUpdateId = sd.prepareStatement(sqlUpdateId);
			pstmtUsers = sd.prepareStatement(sqlGetAssignedUser);
			
			if(assignmentId > 0) {
				pstmt.setInt(1, assignmentId);
				log.fine("Updating assignment status: " + pstmt.toString());
				pstmt.executeUpdate();

				pstmtRepeats.setInt(1, assignmentId);
				log.fine("Updating task repeats: " + pstmtRepeats.toString());
				pstmtRepeats.executeUpdate();

				// Decrement the task totals for the assigned user if this is not a repeating task
				pstmtUsers.setInt(1, assignmentId);
				ResultSet rs = pstmtUsers.executeQuery();
				if(rs.next()) {
					um.decrementTotalTasks(sd, rs.getString("ident"));
				}
				
				// Cancel other assignments if complete_all is not set for the task
				TaskManager tm = new TaskManager(localisation, tz);
				tm.cancelOtherAssignments(sd, cResults, assignmentId);
				
				// If this task created new data then set its updateId to point to that new data
				pstmtUpdateId.setString(1, updateId);
				pstmtUpdateId.setInt(2, assignmentId);
				log.fine("Updating task updateId: " + pstmtUpdateId.toString());
				pstmtUpdateId.executeUpdate();
				
				// Write a message to the record event manager
				RecordEventManager rem = new RecordEventManager();
				rem.writeTaskStatusEvent(
						sd, 
						cResults,
						0,
						assignmentId,
						TaskManager.STATUS_T_SUBMITTED,
						null,			// Assigned not changed
						null,
						false);			// Task Title not changed
			}


		} catch (SQLException e) {
			e.printStackTrace();
		} finally {

			try {if (pstmt != null) {pstmt.close();}} catch (SQLException e) {}
			try {if (pstmtRepeats != null) {pstmtRepeats.close();}} catch (SQLException e) {}
			try {if (pstmtUpdateId != null) {pstmtUpdateId.close();}} catch (SQLException e) {}
			try {if (pstmtUsers != null) {pstmtUsers.close();}} catch (SQLException e) {}

		}
	}
	
	/*
	 * Get the assignment ID
	 */
	private int getAssignmentId(Connection sd, int ue_id) {

		int assignmentId = 0;
		PreparedStatement pstmt = null;
		ResultSet rs = null;

		String sql = "select ue.assignment_id " +
				" from upload_event ue " +
				" where ue.ue_id = ? and ue.assignment_id is not null";

		try {
			
			pstmt = sd.prepareStatement(sql);
			pstmt.setInt(1, ue_id);
			rs = pstmt.executeQuery();

			if(rs.next()) {
				assignmentId = rs.getInt(1);
				log.fine("Assignment id: " + assignmentId);
				
			}

		} catch (SQLException e) {
			e.printStackTrace();
		} finally {
			try {if (pstmt != null) {pstmt.close();}} catch (SQLException e) {}
			try {if (rs != null) {rs.close();}} catch (SQLException e) {}
		}
		return assignmentId;
	}

	/*
	 * Write the submission to the database
	 * Return the thread of the record
	 */
	private String writeAllTableContent(Connection sd, Connection cResults, SurveyInstance instance, 
			String remoteUser, 
			String server, String device, String formStatus, String updateId,
			Date uploadTime, String surveyNotes, String locationTrigger,
			int assignmentId, int oId) throws SQLInsertException {

		String thread = null;
		int existingKey = 0;
		int sId = survey.surveyData.id;
		
		PreparedStatement pstmt = null;
		boolean resAutoCommitSetFalse = false;
		ArrayList<ForeignKey> foreignKeys = new ArrayList<> ();

		try {

			if(cResults.getAutoCommit()) {
				log.fine("Set autocommit results false");
				resAutoCommitSetFalse = true;
				cResults.setAutoCommit(false);
			}
			IE topElement = instance.getTopElement();
			savedInstanceId = instance.getUuid();

			// Make sure the top element matched a form in the template
			if(topElement.getType() == null) {
				String msg = "Error: Top element name " + topElement.getName() + " in survey did not match a form in the template";
				throw new Exception(msg);
			}
			
			KeyManager km = new KeyManager(localisation);
			UniqueKey uk = km.get(sd, survey.surveyData.groupSurveyIdent);
			boolean hasHrk = (uk.key.trim().length() > 0);
			
			Keys keys = writeTableContent(
					topElement, 
					0, 
					instance.getTemplateName(), 
					remoteUser, 
					server, 
					device, 
					instance.getUuid(), 
					formStatus, 
					instance.getVersion(), 
					surveyNotes,
					locationTrigger,
					cResults,
					sd,
					sId,
					uploadTime,
					"/main",
					assignmentId,
					foreignKeys,
					null,				// audit data
					1,		// record counter
					oId);

			// Commit so that we have the data
			if(!batchMode) {
				cResults.commit();
			}
			
			/*
			 * Add advisory lock if existing data is to be updated
			 */
			if((updateId != null || hasHrk) && !batchMode) {	// In a batch the caller holds the lock for the whole batch
				lockRecordUpdate.lock("merge");
			}
			
			/*
			 * Update existing records
			 *
			 * Key policy is applied if the table has an HRK
			 */
			org.smap.sdal.model.Form topLevelForm = null;
			topLevelForm = GeneralUtilityMethods.getTopLevelForm(sd, sId);
			String keyPolicy = uk.key_policy;
			
			// Make sure the key policy is valid
			if(!SurveyManager.isValidSurveyKeyPolicy(keyPolicy)) {
				keyPolicy = SurveyManager.KP_NONE;
			}
			log.fine("################### Processing key policy:" + keyPolicy + ": " + hasHrk + " : " + assignmentId );
			
			String hrkSql = GeneralUtilityMethods.convertAllxlsNamesToQuery(uk.key, survey.surveyData.groupSurveyIdent, sd, topLevelForm.tableName);
			if(updateId != null) {
				// Direct update to a record
				log.fine("Direct update with Existing unique id:" + updateId);
				existingKey = getKeyFromId(cResults, topElement, updateId);
	
				if(existingKey != 0) {
					log.fine("Existing key:" + existingKey);
					
					/*
					 * If somebody else has saved the record since this version was opened then the 
					 * version opened is needed to tell what the person saving changed
					 */
					int openedKey = getOpenedKey(cResults, topLevelForm.tableName, updateId);
					int baseKey = (openedKey > 0 && openedKey != existingKey) ? openedKey : 0;
					if(baseKey > 0) {
						log.info("Record " + updateId + " was saved by somebody else after it was opened, merging the changes");
					}
					
					combineTableContent(sd, cResults, sId, hrkSql, topLevelForm.tableName, keys.newKey, 
							topLevelForm.id,
							existingKey, 
							baseKey,
							presentCols == null && keyPolicy.equals(SurveyManager.KP_REPLACE),	// A report file only adds to a record
							remoteUser, updateId, survey.surveyData.groupSurveyIdent, survey.surveyData.ident, 
							localisation);		// Use updateId as the instance in order to get the thread.  The new instance will not have been committed yet
				} 
			} else if(hasHrk && !keyPolicy.equals(SurveyManager.KP_NONE)) {
				if(keyPolicy.equals(SurveyManager.KP_MERGE) || keyPolicy.equals(SurveyManager.KP_REPLACE)) {					
					log.fine("Apply merge-replace policy");
					combineTableContent(sd, cResults, sId, hrkSql, topLevelForm.tableName, keys.newKey, 
							topLevelForm.id, 
							0,		// existing key 
							0,		// No version opened
							keyPolicy.equals(SurveyManager.KP_REPLACE), 
							remoteUser, instance.getUuid(), survey.surveyData.groupSurveyIdent, survey.surveyData.ident, localisation);
				} else if(keyPolicy.equals(SurveyManager.KP_DISCARD)) {
					log.fine("Apply discard policy");
					discardTableContent(cResults, hrkSql, topLevelForm.tableName, keys.newKey);
				} 
				
			}  

			/*
			 * Update the Human readable keys if this survey has them
			 * This has to happen after merge so that previous HRK's are preserved
			 */
			if(hasHrk) {
				km.updateExistingData(sd, cResults, uk.key, survey.surveyData.groupSurveyIdent, topLevelForm.tableName, keys.newKey);	
			}
			
			/*
			 * Record any foreign keys that need to be set between forms
			 */
			if(foreignKeys.size() > 0) {
				ForeignKeyManager fkm = new ForeignKeyManager();
				fkm.saveKeys(sd, updateId, foreignKeys, sId); 
			}
			
			if(!batchMode) {
				cResults.commit();
				lockRecordUpdate.release("merge done");   // Release lock - merging of records finished and committed
			}

			GeneralUtilityMethods.clearLinkedForms(sd, sId, localisation);  // Clear any entries in linked_forms for this survey - The CSV files will need to be refreshed
			
			/*
			 * Get the thread so that it can be used to enforce the rule of 
			 * one notification sent per thread
			 */
			thread = getThreadFromPrimaryKey(cResults, topElement, keys.newKey);
			
			/*
			 * If this is a simple create without an HRK then write to the record event manager
			 */
			if(updateId == null && (!hasHrk || hasHrk && keyPolicy.equals(SurveyManager.KP_NONE))) {
				/*
				 * The application that submitted this, if it was not a person filling in a form.
				 * Carried on the upload rather than looked up, because by the time this runs the
				 * request that made the submission is long finished.
				 */
				RecordEventManager rem = new RecordEventManager(agent);
				rem.writeEvent(sd, cResults, 
						RecordEventManager.CREATED, 
						RecordEventManager.STATUS_SUCCESS,
						remoteUser, 
						topLevelForm.tableName, 
						instance.getUuid(), 
						null, 					// Change object
						null, 					// Task object
						null,					// Inbound message object
						null,					// Notification object
						null, 
						sId, 
						null,
						0,
						0);	

				// A case can be closed by the submission that creates it
				closeNewCase(sd, cResults, localisation, topLevelForm.tableName, keys.newKey, remoteUser,
						survey.surveyData.ident, !batchMode);		// The record is already committed, unless in a batch
			}

		} catch (Exception e) {
			if(cResults != null) {
				try {

					e.printStackTrace();
					cResults.rollback();
					throw new SQLInsertException(e.getMessage());

				} catch (SQLException ex) {

					log.fine(ex.getMessage());
					throw new SQLInsertException(e.getMessage());

				}

			} else {

				String mesg = "Error: Connection to the database is null";
				log.fine("        " + mesg);
				throw new SQLInsertException(mesg);

			}

		} finally {

			if(resAutoCommitSetFalse) {
				log.fine("Set autocommit results true");
				resAutoCommitSetFalse = false;
				try {cResults.setAutoCommit(true);} catch(Exception e) {}
			}
			
			if(pstmt != null) try{pstmt.close();}catch(Exception e) {};
		}	
		
		return thread;
	}

	/*
	 * Method to write the table content
	 */
	private  Keys writeTableContent(
			IE element, 
			int parent_key, 
			String sIdent, 
			String remoteUser, 
			String server, 
			String device, 
			String uuid, 
			String formStatus, 
			int version,
			String surveyNotes,
			String locationTrigger,
			Connection cResults,
			Connection sd,
			int sId,
			Date uploadTime,
			String auditPath,
			int assignmentId,
			ArrayList<ForeignKey> foreignKeys,
			AuditData auditData,
			int recCounter,
			int oId) throws SQLException, Exception {

		Keys keys = new Keys();
		PreparedStatement pstmt = null;

		try {
			/*
			 * Write the Instance element to a table if it is a form type The sub elements
			 * of a complex question will be written to their own table as well as being
			 * handled as a composite/complex question by the parent form
			 */
			if (element.getType() != null && (element.getType().equals("form")
					|| (element.getQType() != null && element.getQType().equals("geopolygon"))
					|| (element.getQType() != null && element.getQType().equals("geolinestring")))) {
				// Write form
				String tableName = element.getTableName();
				List<IE> columns = element.getQuestions();
			
				/*
				 * If this is the top level form then 1) create all the tables for this survey
				 * if they do not already exist 2) Check if this survey is a duplicate
				 */
				keys.duplicateKeys = new ArrayList<Integer>();
				CMS cms = null;
				if (parent_key == 0) { // top level survey has a parent key of 0	
					
					/*
					 * Ensure tables are fully published
					 */			
					UtilityMethods.createSurveyTables(sd, cResults, localisation, 
							sId, sIdent, tz, lockTableChange);
					
					
					/*
					 * Duplicate check — serialise concurrent threads on the same uuid so that
					 * the check-then-insert is atomic under READ COMMITTED isolation.
					 */
					acquireAdvisoryLock(cResults, uuid);
					keys.duplicateKeys = checkDuplicate(cResults, tableName, uuid);
					if (keys.duplicateKeys.size() > 0 && getDuplicatePolicy() == DUPLICATE_DROP) {
						throw new Exception(UploadEventManager.DUPLICATE_REASON + " " + uuid);
					}
					
					/*
					 * Get Case Management Settings
					 */
					CaseManager cm = new CaseManager(localisation);				
					String groupSurveyIdent = GeneralUtilityMethods.getGroupSurveyIdent(sd, sId);
					cms = cm.getCaseManagementSettings(sd, groupSurveyIdent);
				}

				boolean isBad = false;
				boolean complete = true;
				String bad_reason = null;
				if (formStatus != null && (formStatus.equals("incomplete") || formStatus.equals("draft"))) {
					isBad = true;
					bad_reason = "incomplete";
					complete = false;
				}

				/*
				 * Write the record
				 */
				if (columns.size() > 0 || parent_key == 0) {
					
					// Every survey should have the above columns
					GeneralUtilityMethods.ensureTableCurrent(cResults, tableName, parent_key == 0);

					/*
					 * Process audit data
					 */
					if(parent_key == 0 && gAuditFilePath != null) {
						File auditFile = new File(gAuditFilePath);
						auditData = GeneralUtilityMethods.getAuditHashMap(auditFile, auditPath, localisation);
					}			
					String auditString = null;
					if (auditData != null) {
						HashMap<String, AuditItem> auditValues = 
								GeneralUtilityMethods.getAuditValues(auditData,
								getColNames(columns), localisation);

						auditString = gson.toJson(auditValues);
					}
					// Raw audit data
					String rawAuditString = null;
					if(auditData != null && auditData.rawAudit != null) {
						rawAuditString = auditData.rawAudit.toString();
					}
					
					log.fine("Prepare statement for table " + tableName);
					ArrayList<ForeignKey> thisTableKeys = new ArrayList<> ();
					pstmt = getSubmissionStatement(sd, cResults, 
							sIdent,
							device,
							server,
							tableName, 
							columns, 
							thisTableKeys,
							parent_key,
							remoteUser,
							cms,
							complete,
							uploadTime,
							sId,
							version,
							surveyNotes,
							locationTrigger,
							assignmentId,
							isBad, 
							bad_reason,
							auditString,
							rawAuditString,
							parent_key == 0 ? null : element.getRowId(),
							oId);
					
					log.fine("1111111111: " + pstmt.toString());
					pstmt.executeUpdate();
					ResultSet rs = pstmt.getGeneratedKeys();
					
					try {
						if (rs.next()) {
							parent_key = rs.getInt(1);
							keys.newKey = parent_key;
						}
					} finally {
						if (rs != null) {
							try {rs.close();} catch (Exception e) {}
						}
					}
					// Add primary key, instanceId and table name to the foreign keys for this table
					for(ForeignKey fk : thisTableKeys) {
						fk.primaryKey = parent_key;
						fk.tableName = tableName;
						fk.instanceIdLaunchingForm  = uuid;
					}
					foreignKeys.addAll(thisTableKeys);
					
				}
				/*
				 * Write into the points table of geocompound types
				 */
				for(IE col : columns) {
					if(col.getQType().equals("geocompound")) {
						if (pstmt != null) try {	pstmt.close();} catch (Exception e) {}
						
						String compoundSql = "insert into " + tableName + "_" + col.getColumnName()
								+ "(parkey, properties, locn) "
								+ "values(?, ?, ST_GeomFromText(?, 4326))";
						pstmt = cResults.prepareStatement(compoundSql);
						
						String compoundValue = col.getValue();
						log.fine("------------------------------ Adding compound Value: " + compoundValue);
						if(compoundValue != null) {
							String components[] = compoundValue.split("#");
							for(int i = 0; i < components.length; i++) {
								if(components[i].startsWith("marker:")) {
									String pointComponents [] = components[i].split(":");
									HashMap<String, String> propObj = new HashMap<>();
									String locnText = null;
									if(pointComponents.length > 1) {
										String locn = pointComponents[1];
										String pLocn[] = locn.split(" ");
										if(pLocn.length > 1) { 
											locnText = "POINT(" + pLocn[1] + " " + pLocn[0] + ")";
										} else {
											locnText = "POINT(0 0)";
										}
										
										String props;
										if(pointComponents.length > 2) {
											props = pointComponents[2];	
										} else {
											props = pointComponents[1];		// old versions of webforms could miss out on the point coords
										}
										
										String pComp [] = props.split(";");
										for(int k = 0; k < pComp.length; k++) {
											String pe [] = pComp[k].split("=");
											propObj.put(pe[0].trim(), pe[1].trim());
										}
									}
									pstmt.setInt(1, parent_key);
									pstmt.setString(2, gson.toJson(propObj));
									pstmt.setString(3, locnText);
									log.fine("Update compound points: " + pstmt.toString());
									pstmt.executeUpdate();
								}
							}
							
						}
					}
				}
			}

			// Write any child forms
			List<IE> childElements = element.getChildren();
			int childRecCounter = 1;
			for (IE child : childElements) {

				if (child.getType() != null && (child.getType().equals("form")
						|| (child.getQType() != null && child.getQType().equals("geopolygon"))
						|| (child.getQType() != null && child.getQType().equals("geolinestring"))
						|| (child.getQType() != null && child.getQType().equals("begin group")))) {
					
					writeTableContent(child, parent_key, sIdent, remoteUser, server, device, uuid, formStatus, version,
							surveyNotes, locationTrigger, cResults, sd, sId, uploadTime,
							auditPath + "/" + child.getName() + "[" + childRecCounter + "]", assignmentId,
							foreignKeys, auditData, childRecCounter, oId);
					recCounter++;
				}
			}
			
		} finally {
			if (pstmt != null) try {	pstmt.close();} catch (Exception e) {}
		}

		return keys;

	}
	
	private class TableColumn {
		String colName;
		String value;
		String type;
		public TableColumn(String colName, String value, String type) {
			this.colName = colName;
			this.value = value;
			this.type = type;
		}
	}
	
	private class DynamicMetaValues {
		public Timestamp case_closed = null;
	}
	
	/*
	 * Get a prepared statement to insert the submission into the database
	 */
	private PreparedStatement getSubmissionStatement(
			Connection sd, 
			Connection cResults, 
			String sIdent,
			String device,
			String server,
			String tableName,
			List<IE> columns,
			ArrayList<ForeignKey> foreignKeys,
			int parentKey,
			String remoteUser,
			CMS cms,
			boolean complete,
			Date uploadTime,
			int sId,
			int version,
			String surveyNotes,
			String locationTrigger,
			int assignmentId,
			boolean isBad,
			String badReason,
			String audit,
			String auditRaw,
			String rowId,
			int oId) throws SQLException {
		
		PreparedStatement pstmt = null;
		
		StringBuilder sql = new StringBuilder("");
		StringBuilder cols = new StringBuilder("");
		StringBuilder vals = new StringBuilder("");
		
		/*
		 * Convert the submission column names into 
		 * actual column names
		 */
		ArrayList<TableColumn> tableCols = new ArrayList<>();
		
		// Meta columns
		addTableCol(cols, vals, tableCols, "parkey", String.valueOf(parentKey), "int");
		if(parentKey == 0) {
			addTableCol(cols, vals, tableCols, "_user", remoteUser, "string");
			addTableCol(cols, vals, tableCols, "_complete", String.valueOf(complete), "boolean");
			addTableCol(cols, vals, tableCols, SmapServerMeta.UPLOAD_TIME_NAME, String.valueOf(new Timestamp(uploadTime.getTime())), "timestamp");
			addTableCol(cols, vals, tableCols, SmapServerMeta.THREAD_CREATED, String.valueOf(new Timestamp(uploadTime.getTime())), "timestamp");
			addTableCol(cols, vals, tableCols, SmapServerMeta.SURVEY_ID_NAME, String.valueOf(sId), "int");
			addTableCol(cols, vals, tableCols, "_version", String.valueOf(version), "int");
			addTableCol(cols, vals, tableCols, "_survey_notes", surveyNotes, "string");
			addTableCol(cols, vals, tableCols, "_location_trigger", locationTrigger, "string");
			if(assignmentId == 0) {
				addTableCol(cols, vals, tableCols, SmapServerMeta.SCHEDULED_START_NAME, null, "timestamp");
			} else {
				addTableCol(cols, vals, tableCols, SmapServerMeta.SCHEDULED_START_NAME, String.valueOf(GeneralUtilityMethods.getScheduledStart(sd, assignmentId)), "timestamp");
			}
			addTableCol(cols, vals, tableCols, "_bad", String.valueOf(isBad), "boolean");
			addTableCol(cols, vals, tableCols, "_bad_reason", badReason, "string");
			// TODO case closed
		}
		addTableCol(cols, vals, tableCols, "_audit", audit, "string");
		addTableCol(cols, vals, tableCols, "_audit_raw", auditRaw, "string");
		if(parentKey != 0) {
			addTableCol(cols, vals, tableCols, ROW_ID, rowId, "string");		// Identifies a repeat row across versions
		}
		
		/*
		 * Add the survey columns
		 */
		DynamicMetaValues dmv = addSurveyColumns(sd, cResults, sIdent, cms, device, server, tableName, columns, cols, vals, tableCols, foreignKeys, false, oId);		
		
		/*
		 * Add dynamic meta value columns
		 */
		if(parentKey == 0) {
			if(dmv.case_closed != null) {
				isCaseClosed = true;
				addTableCol(cols, vals, tableCols, "_case_closed", String.valueOf(dmv.case_closed), "timestamp");
			} else {
				addTableCol(cols, vals, tableCols, "_case_closed", null, "timestamp");
			}
		}
		
		/*
		 * Construct sql
		 */
		sql.append("insert into ")
			.append(tableName)
			.append(" (")
			.append(cols)
			.append(") values (")
			.append(vals)
			.append(")");
		
		/*
		 * Prepare the statement
		 */
		pstmt = cResults.prepareStatement(sql.toString(), Statement.RETURN_GENERATED_KEYS);
		
		int idx = 1;
		for(TableColumn c : tableCols) {
			
			if(c.type.equals("int")) {	// int
				if(c.value == null) {
					pstmt.setNull(idx++, java.sql.Types.INTEGER);
				} else {
					pstmt.setInt(idx++, Integer.valueOf(c.value));
				}
				
			} else if(c.type.equals("double") || c.type.equals("decimal") || c.type.equals("range")) {	// decimal
				if(c.value == null) {
					pstmt.setNull(idx++, java.sql.Types.DOUBLE);
				} else {
					pstmt.setDouble(idx++, Double.valueOf(c.value));
				}
				
			} else if(c.type.equals("boolean")) {	// boolean
				if(c.value == null) {
					pstmt.setBoolean(idx++, false);
				} else {
					pstmt.setBoolean(idx++, Boolean.valueOf(c.value));
				}
				
			} else if(c.type.equals("timestamp") || c.type.equals("dateTime")) {	// Timestamp
				if(c.value == null) {
					pstmt.setTimestamp(idx++, null);
				} else {
					pstmt.setTimestamp(idx++, GeneralUtilityMethods.getTimestamp(c.value));
				}
			} else if(c.type.equals("date")) {	// Date
				if(c.value == null) {
					pstmt.setDate(idx++, null);
				} else {
					pstmt.setDate(idx++, java.sql.Date.valueOf(LocalDate.parse(c.value)));
				}
			} else if(c.type.equals("time")) {	// Time
				if(c.value == null) {
					pstmt.setTime(idx++, null);
				} else {
					String t = c.value;
					if(c.value.indexOf(".") > 0) {
						t = c.value.substring(0, c.value.indexOf("."));
					}
					
					pstmt.setTime(idx++, java.sql.Time.valueOf(t));
				}
			} else if(c.colName.equals("_hrk")) {	// Forcing an hrk value, ensure null if blank
				String value = c.value;
				if(value != null) {
					if(value.trim().length() == 0) {
						value = null;
					}
				} 
				pstmt.setString(idx++, value);
			}else {
				pstmt.setString(idx++, c.value);	// Default is String
			}

		} 
		
		return pstmt;
	}
	
	/*
	 * Add the survey columns to be used in a submission insert
	 */
	private DynamicMetaValues addSurveyColumns(
			Connection sd,
			Connection cResults,
			String sIdent,
			CMS cms,
			String device,
			String server,
			String tableName,
			List<IE> columns, 
			StringBuilder cols, 
			StringBuilder vals, 
			ArrayList<TableColumn> tableCols,
			ArrayList<ForeignKey> foreignKeys,
			boolean phoneOnly,
			int oId) {	
		
		DynamicMetaValues dmv = new DynamicMetaValues();
		
		/*
		 * Prepare for checking for case closed
		 */
		String statusQuestion = null;
		String finalStatus = null;
		if(cms != null && cms.settings != null && cms.settings.hasClosedStatus()) {
			statusQuestion = cms.settings.statusQuestion;
			finalStatus = cms.settings.finalStatus;
		}
		
		for(IE col : columns) {
			String colType = col.getQType();
			String colName = col.getColumnName();
			boolean colPhoneOnly = phoneOnly || col.isPhoneOnly();	// Set phone only if the group is phone only or just this column
			
			// TODO Deprecate this all select questions are now stored compressed
			if(colType.equals("select") && !col.isCompressed()) {
				List<IE> options = col.getChildren();
				UtilityMethods.sortElements(options);
				HashMap<String, String> uniqueColumns = new HashMap<String, String> (); 
				for(IE option : options) {
					if(uniqueColumns.get(option.getColumnName()) == null) {
						uniqueColumns.put(option.getColumnName(), option.getColumnName());
						addTableCol(cols, vals, tableCols, option.getColumnName(), colPhoneOnly ? "" : option.getValue(), "int");
					}		
				}
			} else if(colType.equals("geopoint")) {
				
				GeopointComponents components = getGeopointComponents(col.getValue());
				addTableCol(cols, vals, tableCols, col.getColumnName(), components.value, "geopoint");

				if(GeneralUtilityMethods.hasColumn(cResults, tableName, col.getColumnName() + "_alt")) {
					// Geopoint also has altitude and accuracy
					addTableCol(cols, vals, tableCols, col.getColumnName() + "_alt", components.alt, "double");
					addTableCol(cols, vals, tableCols, col.getColumnName() + "_acc", components.acc, "double");
				}
			} else if(colType.equals("geopolygon") || colType.equals("geolinestring")
					|| colType.equals("geoshape") || colType.equals("geotrace") || colType.equals("geocompound")) {
				
				addTableCol(cols, vals, tableCols, col.getColumnName(), 
						getDbValue(sd, col, sIdent, device, server, colPhoneOnly, cResults, tableName, oId), colType);

			} else if(colType.equals("begin group")) {
				// Non repeating group, process these child columns at the same level as the parent
				addSurveyColumns(sd, cResults, sIdent, cms, device, server, tableName, col.getQuestions(), cols, vals, tableCols, foreignKeys, phoneOnly, oId);	
			} else {
				String value = getDbValue(sd, col, sIdent, device, server, colPhoneOnly, cResults, tableName, oId);
				addTableCol(cols, vals, tableCols, colName, value, colType);
				if(colName.equals("instanceid")) {
					addTableCol(cols, vals, tableCols, "_thread", value, colType);		// Initialise the _thread value
				}
				
				// Check for a foreign key, the value will start with :::::
				if(col.getValue() != null && col.getValue().startsWith(":::::") && col.getValue().length() > 5) {
					ForeignKey fl = new ForeignKey();
					fl.instanceId = col.getValue().substring(5);
					fl.qName = col.getName();
					foreignKeys.add(fl);
				}
				
				// Check for case closed
				if(statusQuestion != null && colName.equals(statusQuestion) && cms.settings.isClosed(value)) {
					dmv.case_closed = new Timestamp(new java.util.Date().getTime());
					log.fine("ccccccccccc: case marked closed.  Status question: " + statusQuestion + "Final status: " + finalStatus);
				}
			}

		}
		
		return dmv;
	}
	
	/*
	 * Create a table column
	 */
	private void addTableCol(StringBuilder cols, 
			StringBuilder vals, 
			ArrayList<TableColumn> tableCols, 
			String colName, String value, String type) {
		
		// Add column name sql
		if(cols.length() > 0) {
			cols.append(",");
		}
		cols.append(colName);
		
		// Add value sql
		if(vals.length() > 0) {
			vals.append(",");
		}
		if(type.equals("geopoint")) {
			vals.append("ST_GeomFromText('POINT(' || ? || ')', 4326)");
		} else if(type.equals("geoshape")) {
			vals.append("ST_GeomFromText('POLYGON((' || ? || '))', 4326)");
		} else if(type.equals("geotrace") || type.equals("geocompound")) {
			vals.append("ST_GeomFromText('LINESTRING(' || ? || ')', 4326)");
		} else {
			vals.append("?");
		}
		
		// Add a table entry to allow insertion of value into value string
		tableCols.add(new TableColumn(colName, value, type));
		
	}
	/*
	 * True if the repeat's parameters limit the records loaded into a form for an update
	 */
	private boolean limitedInstances(String parameters) {
		if(parameters == null || parameters.trim().isEmpty()) {
			return false;
		}
		return GeneralUtilityMethods.getSurveyParameter("instance_count",
				GeneralUtilityMethods.convertParametersToArray(parameters)) != null;
	}

	/*
	 * Method to merge a previous records content into this new record
	 * Source = the old records
	 */
	/*
	 * Record a new case that its first submission closed, as any other closing is recorded
	 */
	private void closeNewCase(Connection sd, Connection cResults, ResourceBundle localisation, String table, int prikey,
			String user, String surveyIdent, boolean commit) throws SQLException {
		CaseStatusManager csm = new CaseStatusManager(localisation);
		CaseManagementSettings caseSettings = csm.settingsForTable(sd, table);
		if(caseSettings != null) {
			String change = csm.apply(sd, cResults, table, prikey, null, caseSettings, user, surveyIdent);
			if(commit && !cResults.getAutoCommit()) {
				cResults.commit();
			}
			log.fine("New case status: " + change);
		}
	}

	private void combineTableContent(
			Connection sd,
			Connection cResults,
			int sId,
			String hrkSql,
			String table,
			int prikey,
			int f_id,
			int sourceKey,
			int baseKey,
			boolean replace,
			String user,
			String newInstance,
			String groupSurveyIdent,
			String ident,
			ResourceBundle localisation) throws SQLException, Exception {

		String sqlHrk = "select _hrk from " + table + " m where m.prikey = ?";
		PreparedStatement pstmtHrk = null;
		
		String sql = "select " + hrkSql + " from " + table + " m where m.prikey = ?";
		PreparedStatement pstmt = null;
		
		String sqlSource = "select prikey from " + table + " where _hrk = ? "
				+ "and prikey != ? "
				+ "and _bad = 'false' "
				+ "order by prikey desc limit 1";
		PreparedStatement pstmtSource = null;

		/*
		 * The repeat tables of this survey and of every survey in its bundle.  All of them, whichever
		 * survey of the bundle submitted, so that rows recorded by another survey are kept on the record
		 */
		String sqlChildTables = "select distinct table_name from form "
				+ "where reference = 'false' "
				+ "and parentform in (select f_id from form where parentform = 0 "
				+ "and (s_id = ? or s_id in (select s_id from survey where group_survey_ident = ? and deleted='false'))) ";
		PreparedStatement pstmtChildTables = null;
		
		String sqlGetFormDetails = "select distinct f_id, name  from form "
				+ "where reference = 'false' "
				+ "and table_name = ? "
				+ "and s_id = ?";
		PreparedStatement pstmtFormDetails = null;

		String sqlTableMerge = "select f.table_name, f.merge, f.replace, f.append, q.parameters, "
				+ "coalesce(q.soft_deleted, false) as repeat_deleted "
				+ "from form f "
				+ "left outer join question q on q.q_id = f.parentquestion "
				+ "where f.s_id = ? "
				+ "and f.reference = 'false' ";
		PreparedStatement pstmtTableMerge = null;
		
		PreparedStatement pstmtChildKeys = null;
		PreparedStatement pstmtCopyChild = null;
		PreparedStatement pstmtCopyBack = null;
		
		ArrayList<DataItemChange> changes = null;
		
		/*
		 * A record updated directly, by a webform edit, a task or a later stage of a case, rather than
		 * one matched by its key.  The person submitting had the existing sub form records in front of them
		 */
		boolean directUpdate = sourceKey > 0 && presentCols == null;	// A report file has no repeat rows, those the record has are kept
		
		/*
		 * Answers and repeat rows changed by two people at the same time
		 */
		ArrayList<UpdateConflict> conflictList = new ArrayList<> ();
		HashSet<String> threeWayTables = new HashSet<> ();
		try {

			String hrk = null;
			if(sourceKey == 0) {
				/*
				 * Get the HRK - this is the key for the record
				 * First try to get the _hrk value as it may have been set directly, otherwise try and get the hrk
				 * value from the hrk expression
				 */
				pstmtHrk = cResults.prepareStatement(sqlHrk);
				pstmtHrk.setInt(1, prikey);
				log.fine("Get HRK1: " + pstmtHrk.toString());
				ResultSet rs = pstmtHrk.executeQuery();
				if(rs.next()) {
					hrk = rs.getString(1);
				}
				if(hrk == null) {	// Try getting the hrk from the data
					pstmt = cResults.prepareStatement(sql);
					pstmt.setInt(1, prikey);
					log.fine("Get HRK: " + pstmt.toString());
					rs = pstmt.executeQuery();
					if(rs.next()) {
						hrk = rs.getString(1);
					}
				}
				
				// Get the prikey of the source record
				pstmtSource = cResults.prepareStatement(sqlSource);
				pstmtSource.setString(1, hrk);
				pstmtSource.setInt(2, prikey);
				rs = pstmtSource.executeQuery();
				
				if(rs.next()) {
					sourceKey = rs.getInt(1);
				}
			} 
			
			log.fine("++++++++++++++ Merge Begins - Source Key: " + sourceKey );
			RecordEventManager rem = new RecordEventManager();
			if(sourceKey > 0) {

				changes = mergeRecords(sd, cResults, table, prikey, sourceKey, replace, f_id, false, groupSurveyIdent,
						baseKey, conflictList, null, null);

				// Get the per table merge policy for this survey
				pstmtTableMerge = sd.prepareStatement(sqlTableMerge);
				pstmtTableMerge.setInt(1, sId);
				log.fine("Get table merge policy: " + pstmtTableMerge.toString());
				ResultSet rtm = pstmtTableMerge.executeQuery();
				ArrayList<String> mergeTables = new ArrayList<> ();
				ArrayList<String> replaceTables = new ArrayList<> ();
				ArrayList<Integer> copiedSourceKeys = new ArrayList<> ();
				while(rtm.next()) {
					if(rtm.getBoolean("replace")) {
						replaceTables.add(rtm.getString(1));
						log.fine("Need to replace table " + rtm.getString(1));
					} else if(rtm.getBoolean("merge")) {
						mergeTables.add(rtm.getString(1));
						log.fine("Need to merge table " + rtm.getString(1));
					} else if(rtm.getBoolean("append")) {
						// No need to do anything
						log.fine("Appending " + rtm.getString(1));
					} else if(directUpdate && !rtm.getBoolean("repeat_deleted") && !limitedInstances(rtm.getString(5))) {
						/*
						 * Default for a direct update.  The existing records were loaded into the form
						 * and submitted with it so they are replaced rather than added a second time.
						 * Not when instance_count limited the records loaded, as those not loaded would be lost,
						 * and not when the repeat has been deleted from this survey, as it did not show the records
						 */
						log.fine("Direct update, replacing " + rtm.getString(1));
						replaceTables.add(rtm.getString(1));
						if(baseKey > 0) {
							threeWayTables.add(rtm.getString(1));	// Merge the rows with those saved by somebody else
						}
					} else {
						// Default
						if(replace) {
							log.fine("Defaulting to replace " + rtm.getString(1));
							replaceTables.add(rtm.getString(1));
						} else {
							// No need to do anything
							log.fine("Defaulting to append " + rtm.getString(1));
						}
					}
				}
				
				// Add the child records from the merged survey to the new survey
				pstmtChildTables = sd.prepareStatement(sqlChildTables);
				pstmtChildTables.setInt(1,  sId);
				pstmtChildTables.setString(2,  groupSurveyIdent);
				log.fine("Get child tables: " + pstmtChildTables.toString());
				ResultSet rsc = pstmtChildTables.executeQuery();
			
				pstmtFormDetails = sd.prepareStatement(sqlGetFormDetails);
				pstmtFormDetails.setInt(2, sId);
				
				while(rsc.next()) {
					String tableName = rsc.getString(1);
					
					// Get the child id and form name which are needed for console history of merges
					int child_f_id = 0;
					String formname = null;
					
					pstmtFormDetails.setString(1, tableName);
					ResultSet rsFD = pstmtFormDetails.executeQuery();
					if(rsFD.next()) {
						child_f_id = rsFD.getInt(1);
						formname = rsFD.getString(2);
					}
					if(GeneralUtilityMethods.tableExists(cResults, tableName)) {
						
						log.fine("++++++++++++++ Table: " + tableName );
						
						ArrayList<SubFormRowChange> subFormChanges = new ArrayList<SubFormRowChange>();
						
						/*
						 * Get the source keys and the target primary keys
						 */
						String sqlGetChildKeys = "select prikey from " + tableName + " where parkey = ? order by prikey asc";
						pstmtChildKeys = cResults.prepareStatement(sqlGetChildKeys);
						ArrayList<Integer> childPrikeys = new ArrayList<> ();
						ArrayList<Integer> childSourcekeys = new ArrayList<> ();
						
						pstmtChildKeys.setInt(1, prikey);
						ResultSet gk = pstmtChildKeys.executeQuery();
						while(gk.next()) {
							childPrikeys.add(gk.getInt(1));
						}
						pstmtChildKeys.setInt(1, sourceKey);
						gk = pstmtChildKeys.executeQuery();
						while(gk.next()) {
							childSourcekeys.add(gk.getInt(1));
						}
						String sqlCopyChild = "update " + tableName + " set parkey = ? where prikey = ?";
						pstmtCopyChild = cResults.prepareStatement(sqlCopyChild);
						
						if(threeWayTables.contains(tableName)) {
							mergeRepeatRows(sd, cResults, tableName, child_f_id, formname, prikey, sourceKey, baseKey,
									subFormChanges, conflictList, groupSurveyIdent);
						} else if(mergeTables.contains(tableName)) {

							log.fine("====================== Merging " + childSourcekeys.size() + " records from " + tableName + " to " + childPrikeys.size() + " records");

							for(int i = 0; i < childSourcekeys.size(); i++) {

								if(i < childPrikeys.size()) {
									// merge
									log.fine("Merge from " + childSourcekeys.get(i) + " to " + childPrikeys.get(i));
									if(child_f_id > 0) {
										subFormChanges.add(new SubFormRowChange(SubFormRowChange.CHANGED,
												mergeRecords(sd, cResults, tableName,
												childPrikeys.get(i), childSourcekeys.get(i),
												false, child_f_id, true, groupSurveyIdent)));
									}
								} else {
									// copy
									pstmtCopyChild.setInt(1, prikey);
									pstmtCopyChild.setInt(2, childSourcekeys.get(i));
									log.fine("Copy from " + childSourcekeys.get(i) + " to new parent " + prikey + " : " + pstmtCopyChild.toString());
									pstmtCopyChild.executeUpdate();
									copiedSourceKeys.add(childSourcekeys.get(i));
								}

							}
							if(childPrikeys.size() > childSourcekeys.size()) {
								for(int i = childSourcekeys.size(); i < childPrikeys.size(); i++) {
									if(child_f_id > 0) {
										subFormChanges.add(new SubFormRowChange(SubFormRowChange.NEW_RECORD,
												getChangeRecord(sd, cResults, tableName, childPrikeys.get(i), false, child_f_id)));
									}
								}
							}

						} else if(replaceTables.contains(tableName)) {
							log.fine("==================== Replacing " + childSourcekeys.size() + " records from " + tableName + " to " + childPrikeys.size() + " records");

							for(int i = 0; i < childSourcekeys.size(); i++) {
								if(i < childPrikeys.size()) {
									log.fine("Replace from " + childSourcekeys.get(i) + " to " + childPrikeys.get(i));
									if(child_f_id > 0) {
										subFormChanges.add(new SubFormRowChange(SubFormRowChange.CHANGED,
												mergeRecords(sd, cResults, tableName,
												childPrikeys.get(i), childSourcekeys.get(i),
												true, child_f_id, true, groupSurveyIdent)));
									}
								} else {
									if(child_f_id > 0) {
										subFormChanges.add(new SubFormRowChange(SubFormRowChange.DELETED_RECORD,
												getChangeRecord(sd, cResults, tableName, childSourcekeys.get(i), false, child_f_id)));
									}
								}
							}
							if(childPrikeys.size() > childSourcekeys.size()) {
								for(int i = childSourcekeys.size(); i < childPrikeys.size(); i++) {
									if(child_f_id > 0) {
										subFormChanges.add(new SubFormRowChange(SubFormRowChange.NEW_RECORD,
												getChangeRecord(sd, cResults, tableName, childPrikeys.get(i), false, child_f_id)));
									}
								}
							}
							
						} else {
							// Add. Therefore append old records to new
							for(int i = 0; i < childSourcekeys.size(); i++) {
								pstmtCopyChild.setInt(1, prikey);
								pstmtCopyChild.setInt(2, childSourcekeys.get(i));
								pstmtCopyChild.executeUpdate();
								copiedSourceKeys.add(childSourcekeys.get(i));
							}
							for(int i = 0; i < childPrikeys.size(); i++) {
								if(child_f_id > 0) {
									subFormChanges.add(new SubFormRowChange(SubFormRowChange.NEW_RECORD,
											getChangeRecord(sd, cResults, tableName, childPrikeys.get(i), false, child_f_id)));
								}
							}

						} 
						
						// Give rows merged for the first time an id so they can be matched on later merges
						assignRowIds(cResults, tableName, prikey);

						// Add the subform changes to the change record
						if(hasSubFormChanges(subFormChanges)) {
							changes.add(new DataItemChange(formname, formname != null ? formname : tableName, subFormChanges));
						}
						
						/*
						 * Restore child entries for source survey
						 * We do it in this way, ie move children to the new parent then copy back
						 *  so that we can preserve order of children which is determined by their primary keys
						 *  However if the record was merged then the order of the old records will be wrong
						 *  Deprecate -- source surveys will be deleted when change is working correctly
						 */
						pstmtCopyBack = cResults.prepareStatement(getCopyBackSql(cResults, tableName, sourceKey));
						for(int i = childSourcekeys.size() - 1; i >= 0; i--) {
							if(copiedSourceKeys.contains(childSourcekeys.get(i))) {
								pstmtCopyBack.setInt(1, childSourcekeys.get(i));
								log.fine("Copy back: " + pstmtCopyBack.toString());
								pstmtCopyBack.executeUpdate();
							}
						}
						
					} else {
						log.fine("Skipping update of parent keys for non existent table: " + tableName);
					}
				}
				
				if(changes != null) {
					
					/*
					 * Record the answers two people changed at the same time
					 * Before this change is recorded, so the latest change in the history is the other person's
					 */
					if(conflictList.size() > 0) {
						writeConflicts(sd, cResults, rem, user, table, newInstance, sourceKey, conflictList, sId);
					}
					
					// Save the changes
					Gson gson = new GsonBuilder().disableHtmlEscaping().setDateFormat("yyyy-MM-dd HH:mm:ss").create();
					rem.writeEvent(sd, cResults, 
							RecordEventManager.CHANGES, 
							RecordEventManager.STATUS_SUCCESS,
							user, table, 
							newInstance, 
							gson.toJson(changes), 	// Change object
							null, 					// Task object
							null,					// Inbound message object
							null,					// Notification object
							null, 
							sId, 
							null,
							0,
							0);

				}
				
			} else {
				rem.writeEvent(sd, cResults, 
						RecordEventManager.CREATED, 
						RecordEventManager.STATUS_SUCCESS,
						user, table, 
						newInstance, 
						null, 					// Change object
						null, 					// Task object
						null,					// Inbound message object
						null,					// Notification object
						null, 
						sId, 
						null,
						0,
						0);	

				// A case can be closed by the submission that creates it
				closeNewCase(sd, cResults, localisation, table, prikey, user, ident, false);	// Committed with the merge
			}
			

			if(sourceKey > 0) {
				String value = (replace) ? localisation.getString("sub_rb") : localisation.getString("sub_mw");
				value +=  " " + prikey;
				
				UtilityMethodsEmail.markRecord(cResults, sd, localisation, table, 
						true, value, sourceKey, sId, f_id, true, false, user, true, tz, false, false);

				/*
				 * Close or open the case again if the status, as merged, says so.  The status may have come from
				 * the earlier version when this survey does not ask it.
				 */
				CaseStatusManager csm = new CaseStatusManager(localisation);
				CaseManagementSettings caseSettings = csm.settingsForTable(sd, table);
				if(caseSettings != null) {
					String change = csm.apply(sd, cResults, table, prikey, csm.read(cResults, table, sourceKey, caseSettings),
							caseSettings, user, ident);
					log.fine("Case status change: " + change);
				}
			}

		} finally {
			if(pstmt != null) try{pstmt.close();}catch(Exception e) {}
			if(pstmtHrk != null) try{pstmtHrk.close();}catch(Exception e) {}
			if(pstmtSource != null) try{pstmtSource.close();}catch(Exception e) {}
			if(pstmtChildTables != null) try{pstmtChildTables.close();}catch(Exception e) {}
			if(pstmtTableMerge != null) try{pstmtTableMerge.close();}catch(Exception e) {}
			if(pstmtChildKeys != null) try{pstmtChildKeys.close();}catch(Exception e) {}
			if(pstmtCopyChild != null) try{pstmtCopyChild.close();}catch(Exception e) {}
			if(pstmtCopyBack != null) try{pstmtCopyBack.close();}catch(Exception e) {}
			if(pstmtFormDetails != null) try{pstmtFormDetails.close();}catch(Exception e) {}
		}

	}

	private boolean hasSubFormChanges(ArrayList<SubFormRowChange> subFormChanges) {
		for(SubFormRowChange row : subFormChanges) {
			if(!SubFormRowChange.CHANGED.equals(row.type)) {
				return true;  // new_record and deleted_record always count
			}
			if(row.changes != null && row.changes.size() > 0) {
				return true;
			}
		}
		return false;
	}
	
	/*
	 * Merge records in a table
	 * If replace is set then for questions that are in the submitting survey the merge is not applied
	 *  - This would mean that an update can set a value to null within its own scope
	 */
	private ArrayList<DataItemChange> mergeRecords(
			Connection sd,
			Connection cRel, 
			String table, 
			int prikey, 
			int sourceKey, 
			boolean replace,
			int f_id,
			boolean subform,
			String groupSurveyIdent) throws SQLException {
		return mergeRecords(sd, cRel, table, prikey, sourceKey, replace, f_id, subform, groupSurveyIdent, 0, null, null, null);
	}
	
	/*
	 * Merge a new version of a record (prikey) with the latest version (sourceKey)
	 * If baseKey is set the person saving had opened that version, and somebody else has saved 
	 * since.  Then each answer is merged three ways: an answer the person saving left as it was 
	 * keeps the other change, and an answer both changed differently is a conflict, which the 
	 * person saving wins
	 */
	private ArrayList<DataItemChange> mergeRecords(
			Connection sd,
			Connection cRel, 
			String table, 
			int prikey, 
			int sourceKey, 
			boolean replace,
			int f_id,
			boolean subform,
			String groupSurveyIdent,
			int baseKey,
			ArrayList<UpdateConflict> conflictList,
			String repeat,
			String rowId) throws SQLException {
		
		ArrayList<DataItemChange> changes = new ArrayList<DataItemChange>();
		
		// Merge the non meta data and the human readable key (HRK)
		StringBuffer sqlCols = new StringBuffer("select column_name from information_schema.columns where table_name = ? "
				+ "and (column_name not like '\\_%' or column_name = '_hrk') "
				+ "and column_name != 'prikey' "
				+ "and column_name != 'parkey' "
				+ "and column_name != 'instanceid'");
		PreparedStatement pstmtCols = null;
		
		String sqlSubmissionCols = "select column_name, qtype, qName from question where f_id = ? and not soft_deleted";
		PreparedStatement pstmtSubmissionCols = null;
		
		PreparedStatement pstmtGetTarget = null;
		PreparedStatement pstmtGetSource = null;
		PreparedStatement pstmtGetTargetGeom = null;
		PreparedStatement pstmtGetSourceGeom = null;
		PreparedStatement pstmtUpdateTarget = null;
		
		HashMap<String, String> subCols = new HashMap<> (); 
		HashMap<String, String> subColNames = new HashMap<> (); 
		
		ResultSet rsSubs = null;
		ResultSet rsCols = null;
		try {
			/*
			 * Get details on the columns that are in the submitting survey
			 */
			pstmtSubmissionCols = sd.prepareStatement(sqlSubmissionCols);
			pstmtSubmissionCols.setInt(1, f_id);
			rsSubs = pstmtSubmissionCols.executeQuery();
			while(rsSubs.next()) {
				subCols.put(rsSubs.getString("column_name"), rsSubs.getString("qtype"));
				subColNames.put(rsSubs.getString("column_name"), rsSubs.getString("qName"));
			}
			
			/*
			 * For each column in the table apply merge / replace and get changes
			 */
			pstmtCols = cRel.prepareStatement(sqlCols.toString());
			pstmtCols.setString(1, table);
			
			rsCols = pstmtCols.executeQuery();
			int count = 0;
			while(rsCols.next()) {
				String col = rsCols.getString(1);

				String sqlGetTarget = "select " + col + " from " + table + " where prikey = ?";
				String sqlGetTargetGeom = "select ST_AsGeoJSON(" + col + ") from " + table + " where prikey = ?";
	
				if(pstmtGetTarget != null) try{pstmtGetTarget.close();}catch(Exception e) {}
				pstmtGetTarget = cRel.prepareStatement(sqlGetTarget);
				
				if(pstmtGetSource != null) try{pstmtGetSource.close();}catch(Exception e) {}
				pstmtGetSource = cRel.prepareStatement(sqlGetTarget);
				
				pstmtGetTarget.setInt(1, prikey);
				ResultSet rsGetTarget = null;
				try {
					rsGetTarget = pstmtGetTarget.executeQuery();
					if(rsGetTarget.next()) {
						String val = rsGetTarget.getString(1);
						String subColType = subCols.get(col);
						String qName = subColNames.get(col);
		
						/*
						 * Copy the value from the old table if the policy is not replace (that is merge) and
						 *  this is a question that is not in the submitting form (subColType will be null)
						 * Always copy a conversation, whatever the policy, as submissions never change it
						 */
						boolean notSupplied = presentCols != null && !subform && !presentCols.contains(col);	// Left out of a report file
						if((!replace && (subColType == null || notSupplied)) || "conversation".equals(subColType)) {
		
							String sqlUpdateTarget = "update " + table 
									+ " set " + col + " = (select " + col 
										+ " from " + table 
										+ " where prikey = ?) "
									+ "where prikey = ?";
							if(pstmtUpdateTarget != null) try{pstmtUpdateTarget.close();}catch(Exception e) {}
							pstmtUpdateTarget = cRel.prepareStatement(sqlUpdateTarget);
							pstmtUpdateTarget.setInt(1, sourceKey);
							pstmtUpdateTarget.setInt(2, prikey);
							if(count++ == 0) {		// Only log the first merge
								log.fine(("Merging col: " + pstmtUpdateTarget.toString()));
							}
							pstmtUpdateTarget.executeUpdate();
						}
						
						/*
						 * Get the change value if this question is in the submitting form
						 * A conversation was copied across above, a submission never changes it, nor a column a report file left out
						 */
						if(subColType != null && !"conversation".equals(subColType) && !notSupplied) {
							
							String oldVal = null;
							
							// If this is a geo question then replace values with geoJson
							if(GeneralUtilityMethods.isGeometry(subColType)) {
								if(pstmtGetSourceGeom != null) try{pstmtGetSourceGeom.close();}catch(Exception e) {}
								pstmtGetSourceGeom = cRel.prepareStatement(sqlGetTargetGeom);						
								if(pstmtGetTargetGeom != null) try{pstmtGetTargetGeom.close();}catch(Exception e) {}
								pstmtGetTargetGeom = cRel.prepareStatement(sqlGetTargetGeom);
								
								ResultSet rsGetSourceGeom = null;
								ResultSet rsGetTargetGeom = null;
								try {
									pstmtGetSourceGeom.setInt(1, sourceKey);
									rsGetSourceGeom = pstmtGetSourceGeom.executeQuery();						
									if(rsGetSourceGeom.next()) {
										oldVal = rsGetSourceGeom.getString(1);
									}
									
									pstmtGetTargetGeom.setInt(1, prikey);
									rsGetTargetGeom = pstmtGetTargetGeom.executeQuery();						
									if(rsGetTargetGeom.next()) {
										val = rsGetTargetGeom.getString(1);
									}
								} finally {
									if(rsGetSourceGeom != null) try{rsGetSourceGeom.close();}catch(Exception e) {}
									if(rsGetTargetGeom != null) try{rsGetTargetGeom.close();}catch(Exception e) {}
								}
								
							} else {
								// Just get the source in raw string format
								ResultSet rsGetSource = null;
								try {
									pstmtGetSource.setInt(1, sourceKey);
									rsGetSource = pstmtGetSource.executeQuery();
									if(rsGetSource.next()) {
										oldVal = rsGetSource.getString(1);
									}
								} finally {
									if(rsGetSource != null) try{rsGetSource.close();}catch(Exception e) {}
								}
							}
							
							if(baseKey > 0) {
								String baseVal = getColumnValue(cRel, table, col, baseKey, GeneralUtilityMethods.isGeometry(subColType));
								if(sameValue(val, baseVal)) {
									// Left as it was by the person saving, keep any change made by somebody else
									if(!sameValue(val, oldVal)) {
										copyColumn(cRel, table, col, sourceKey, prikey);
									}
									continue;
								} else if(!sameValue(oldVal, baseVal) && !sameValue(val, oldVal) && conflictList != null) {
									// Both changed it, the person saving wins
									UpdateConflict c = UpdateConflict.value(col, qName, subColType, baseVal, oldVal, val);
									c.repeat = repeat;
									c.repeatTable = repeat == null ? null : table;
									c.rowId = rowId;
									c.mineKey = prikey;
									c.theirsKey = sourceKey;
									conflictList.add(c);
								}
							}
							
							if(oldVal == null && val == null) {
								continue;
							} else if(oldVal == null || val == null || !oldVal.equals(val)) {
								changes.add(new DataItemChange(col, qName, subColType, val, oldVal));
							} else {
								continue;
							}
						}
					}
				} finally {
					if(rsGetTarget != null) try{rsGetTarget.close();}catch(Exception e) {}
				}
	
			}

			if(!subform) {
				GeneralUtilityMethods.continueThread(cRel, table, prikey, sourceKey);
			}

			
		} finally {
			if(rsSubs != null) try{rsSubs.close();}catch(Exception e) {}
			if(rsCols != null) try{rsCols.close();}catch(Exception e) {}
			if(pstmtCols != null) try{pstmtCols.close();}catch(Exception e) {}
			if(pstmtSubmissionCols != null) try{pstmtSubmissionCols.close();}catch(Exception e) {}
			if(pstmtGetTargetGeom != null) try{pstmtGetTargetGeom.close();}catch(Exception e) {}
			if(pstmtGetSourceGeom != null) try{pstmtGetSourceGeom.close();}catch(Exception e) {}
			if(pstmtGetTarget != null) try{pstmtGetTarget.close();}catch(Exception e) {}
			if(pstmtGetSource != null) try{pstmtGetSource.close();}catch(Exception e) {}
			if(pstmtUpdateTarget != null) try{pstmtUpdateTarget.close();}catch(Exception e) {}
		}
		
		return changes;

	}
	
	/*
	 * Get a change record for either a new subform record or deletion of a subform record
	 */
	private ArrayList<DataItemChange> getChangeRecord(
			Connection sd,
			Connection cRel,
			String table,
			int prikey,
			boolean replace,
			int f_id) throws SQLException {

		ArrayList<DataItemChange> changes = new ArrayList<DataItemChange>();

		String sqlCols = "select column_name, qtype, qName from question where f_id = ? and not soft_deleted "
				+ "and qtype != 'begin group' "
				+ "and qtype != 'end group' "
				+ "and qtype != 'begin repeat'";
		PreparedStatement pstmtCols = null;
		PreparedStatement pstmtGetValue = null;

		try {
			pstmtCols = sd.prepareStatement(sqlCols);
			pstmtCols.setInt(1, f_id);
			ResultSet rsCols = pstmtCols.executeQuery();
			while(rsCols.next()) {
				String col = rsCols.getString("column_name");
				String type = rsCols.getString("qtype");
				String name = rsCols.getString("qName");
				if(col == null || type == null) continue;

				String sqlGetValue;
				if(GeneralUtilityMethods.isGeometry(type)) {
					sqlGetValue = "select ST_AsGeoJSON(" + col + ") from " + table + " where prikey = ?";
				} else {
					sqlGetValue = "select " + col + " from " + table + " where prikey = ?";
				}
				ResultSet rsVal = null;
				try {
					pstmtGetValue = cRel.prepareStatement(sqlGetValue);
					pstmtGetValue.setInt(1, prikey);
					rsVal = pstmtGetValue.executeQuery();
					if(rsVal.next()) {
						String val = rsVal.getString(1);
						if(val != null) {
							changes.add(new DataItemChange(col, name, type, val, null));
						}
					}
				} finally {
					if(rsVal != null) try{rsVal.close();}catch(Exception e){}
					if(pstmtGetValue != null) try{pstmtGetValue.close();}catch(Exception e){}
					pstmtGetValue = null;
				}
			}
		} finally {
			if(pstmtCols != null) try{pstmtCols.close();}catch(Exception e){}
		}

		return changes;

	}
	
	/*
	 * Method to discard new submission
	 * Called if the policy is discard
	 */
	private void discardTableContent(
			Connection cRel,
			String hrkSql,
			String table,
			int prikey) throws SQLException, Exception {

		String sqlHrk = "select _hrk from " + table + " where prikey = ?";
		PreparedStatement pstmtHrk = null;

		// The new record's key is not stored yet unless it was set directly, so work it out from its data
		String sqlHrkData = "select " + hrkSql + " from " + table + " m where m.prikey = ?";
		PreparedStatement pstmtHrkData = null;

		String sqlSource = "select prikey from " + table + " where _hrk = ? "
				+ "and prikey != ? "
				+ "and _bad = 'false' "
				+ "order by prikey desc";
		PreparedStatement pstmtSource = null;

		String sqlCloseNew = "update " + table + " set _bad = 'true', _bad_reason = ? "
				+ "where prikey = ? ";
		PreparedStatement pstmtCloseNew = null;

		try {
			boolean exists = false;

			// Get the HRK that identifies duplicates
			String hrk = null;
			pstmtHrk = cRel.prepareStatement(sqlHrk);
			pstmtHrk.setInt(1, prikey);
			ResultSet rs = pstmtHrk.executeQuery();
			if(rs.next()) {
				hrk = rs.getString(1);
			}
			if(hrk == null) {
				pstmtHrkData = cRel.prepareStatement(sqlHrkData);
				pstmtHrkData.setInt(1, prikey);
				rs = pstmtHrkData.executeQuery();
				if(rs.next()) {
					hrk = rs.getString(1);
				}
			}

			// Get the prikey of existing data
			int sourceKey = 0;
			pstmtSource = cRel.prepareStatement(sqlSource);
			pstmtSource.setString(1, hrk);
			pstmtSource.setInt(2, prikey);
			rs = pstmtSource.executeQuery();
			if(rs.next()) {
				sourceKey = rs.getInt(1);
				exists = true;

			}

			if(exists) {
				pstmtCloseNew = cRel.prepareStatement(sqlCloseNew);
				pstmtCloseNew.setString(1, localisation.getString("sub_dif") + " " + sourceKey);
				pstmtCloseNew.setInt(2, prikey);
				log.fine(("Discarding new: " + pstmtCloseNew.toString()));
				pstmtCloseNew.executeUpdate();
			}


		} finally {
			if(pstmtHrk != null) try{pstmtHrk.close();}catch(Exception e) {}
			if(pstmtHrkData != null) try{pstmtHrkData.close();}catch(Exception e) {}
			if(pstmtSource != null) try{pstmtSource.close();}catch(Exception e) {}
			if(pstmtCloseNew != null) try{pstmtCloseNew.close();}catch(Exception e) {}
		}

	}

	/*
	 * Get the latest primary key from the unique instance id
	 */
	private  int getKeyFromId(Connection connection, IE element, String instanceId) throws SQLException {

		int key = 0;	
		String tableName = element.getTableName();

		String sql = "select prikey, _bad, _thread from " + tableName + " where instanceid = ?";
		PreparedStatement pstmt = null;
		
		String sqlGetLatest = "select prikey from " + tableName 
				+ " where _thread = ? order by prikey desc limit 1";
		PreparedStatement pstmtGetLatest = null;
		
		try {
			pstmt = connection.prepareStatement(sql);
			pstmt.setString(1, instanceId);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				key = rs.getInt(1);
				boolean bad = rs.getBoolean(2);
				String thread = rs.getString(3);
				
				if(bad) {
					// Try to get the latest good version of the thread.  
					// During transition this may not happen so ignore errors and fall back to the old
					// way which was to create a new entry
					try {

						if(thread != null) {
							pstmtGetLatest = connection.prepareStatement(sqlGetLatest);
							pstmtGetLatest.setString(1, thread);
							ResultSet rsl = pstmtGetLatest.executeQuery();
							if(rsl.next()) {
								key = rsl.getInt(1);
							}
						}

					} catch (Exception ex) {
						// Report and ignore
						log.log(Level.SEVERE, ex.getMessage(), ex);
					}
				}
			}
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(Exception e) {}}
			if(pstmtGetLatest != null) {try{pstmtGetLatest.close();} catch(Exception e) {}}
		}

		return key;

	}
	
	/*
	 * Get the latest primary key from the unique instance id
	 */
	private  String getThreadFromPrimaryKey(Connection connection, IE element, int prikey) throws SQLException {

		String thread = null;	
		String tableName = element.getTableName();

		String sql = "select _thread from " + tableName + " where prikey = ?";
		PreparedStatement pstmt = null;
		
		try {
			pstmt = connection.prepareStatement(sql);
			pstmt.setInt(1, prikey);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				thread = rs.getString(1);
			}
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(Exception e) {}}
		}

		return thread;

	}

	/*
	 * Generate the sql for the column names
	 * delete
	 */
	String addSqlColumns(List<IE> columns, Connection cResults, String tableName) {
		StringBuffer sql = new StringBuffer("");

		for(IE col : columns) {
			String colType = col.getQType();
			if(colType.equals("select") && !col.isCompressed()) {
				List<IE> options = col.getChildren();
				UtilityMethods.sortElements(options);
				HashMap<String, String> uniqueColumns = new HashMap<String, String> (); 
				for(IE option : options) {
					if(uniqueColumns.get(option.getColumnName()) == null) {
						uniqueColumns.put(option.getColumnName(), option.getColumnName());
						sql.append(",").append(option.getColumnName());
					}		
				}
			} else if(colType.equals("geopolygon") || colType.equals("geolinestring") || colType.equals("geopoint")
					|| colType.equals("geoshape") || colType.equals("geotrace") || colType.equals("geocompound")) {
				sql.append(",").append(col.getColumnName());
				if(colType.equals("geopoint") && GeneralUtilityMethods.hasColumn(cResults, tableName, col.getColumnName() + "_alt")) {
					// Geopoint also has altitude and accuracy
					sql.append(",").append(col.getColumnName()).append("_alt,").append(col.getColumnName()).append("_acc");
				}
			} else if(colType.equals("begin group")) {
				// Non repeating group, process these child columns at the same level as the parent
				sql.append(addSqlColumns(col.getQuestions(), cResults, tableName));
			} else {
				String colName = col.getColumnName();
				sql.append(",").append(colName);
			}				
		}

		return sql.toString();
	}

	/*
	 * Format the value into a string appropriate to its type
	 */
	String getDbValue(Connection sd, IE col, String sIdent, String device, String server, 
			boolean phoneOnly, Connection cResults, String tableName, int oId) {

		String qType = col.getQType();
		String value = col.getValue();	
		String colName = col.getColumnName();

		// If the deviceId is not in the form results add it from the form meta data
		if(colName != null && colName.equals("_device")) {
			if(value == null || value.trim().length() == 0 || value.equals("deviceid not found")) {
				value = device;			
			}
		}

		/*
		 * A conversation is only changed by an inbound message or an outbound notification, never by a submission
		 * An update keeps the conversation of the record it replaces, see mergeRecords
		 */
		if(qType.equals("conversation")) {
			return null;
		}

		if(phoneOnly) {
			if(qType.equals("string")) {
				value = "'xxxx'";			// Provide feedback to user that this value was withheld
			} else {
				value = null;				// For non string types will just set to null
			}
		} else {

			if(value != null) {			

				if(qType.equals("string") || qType.equals("calculate") || qType.equals("select1") || qType.equals("barcode") 
						|| qType.equals("acknowledge")
						|| qType.equals("note")
						|| qType.equals("select")
						|| qType.equals("rank")) {		// Compressed select
					// No change to value

				} else if(qType.equals("int") || qType.equals("decimal")) {
					if(value.length() == 0) {
						value = null;
					}

				} else if(qType.equals("date") || qType.equals("dateTime") || qType.equals("time") ) {
					
					// Hack to fix badly formatted types
					if(qType.equals("time")) {
						if(value.contains("T")) {
							String v[] = value.split("T");
							if(v.length > 1) {
								value = v[1];
							} else {
								value = "";
							}
						}
					}
					if(value.length() == 0) {
						value = null;
					}

				} else if(qType.equals("range") ) {
					if(value.length() == 0) {
						value = null;
					}

				} else if(GeneralUtilityMethods.isAttachmentType(qType)) {

					log.fine("Processing media. Value: " + value);
					if(value.length() == 0) {
						value = null;
					
					} else {
						/*
						 * If this is a new file then rename the attachment to use a UUID
						 * Where this is an update to an existing survey and the file has not been re-submitted then 
						 * leave its value unchanged
						 */
						String srcName = value;

						log.fine("Creating file: " + srcName);				

						File srcXmlFile = new File(gFilePath);
						File srcXmlDirFile = srcXmlFile.getParentFile();
						File srcPathFile = new File(srcXmlDirFile.getAbsolutePath() + "/" + srcName);

						value = GeneralUtilityMethods.createAttachments(
								log,
								sd,
								srcName, 
								srcPathFile, 
								gBasePath, 
								sIdent,
								null,
								mediaChanges,
								oId);		

					}
				} else if(qType.equals("geoshape") || qType.equals("geotrace") || qType.equals("geocompound")) { // TODO
					/*
					 * Extract the linestring from geocompound types
					 */
					if(qType.equals("geocompound")) {
						String components[] = value.split("#");
						for(int i = 0; i < components.length; i++) {
							if(components[i].startsWith("line:")) {
								String lineComponents [] = components[i].split(":");
								if(lineComponents.length > 1) {
									value = lineComponents[1];
									break;
								}
								
							}
						}
					}
					
					/*
					 * ODK polygon / linestring
					 * The coordinates are in a String separated by ;
					 * Each coordinate consists of space separated lat lon height accuracy
					 *   Actually I'm not sure about the last two but they will be ignored anyway
					 *   To store as a Point in the db this order needs to be reversed to (lon lat)
					 */
					int min_points = 3;
					StringBuilder ptString = new StringBuilder("");
					if(qType.equals("geotrace") || qType.equals("geocompound")) {
						min_points = 2;
					}

					String coords[] = value.split(";");
					if(coords.length >= min_points) {
						
						for(int i = 0; i < coords.length; i++) {
							String [] points = coords[i].trim().split(" ");
							if(points.length > 1) {
								if(i > 0) {
									ptString.append(",");
								}
								ptString.append(points[1]);
								ptString.append(" ");
								ptString.append(points[0]);
							} else {
								log.fine("Error: " + qType + " Badly formed point." + coords[i]);
							}
						}
						
						value = ptString.toString();

					} else {
						value = null;
						log.fine("Error: " + qType + " Insufficient points for " + qType + ": " + coords.length);
					}

				} else if(qType.equals("geopolygon") || qType.equals("geolinestring")) {
					// Complex types
					IE firstPoint = null;
					String ptString = "";
					List<IE> points = col.getChildren();
					int number_points = points.size();
					if(number_points < 3 && qType.equals("geopolygon")) {
						value = null;
						log.fine("Error: Insufficient points for polygon." + number_points);
					} else if(number_points < 2 && qType.equals("geolinestring")) {
						value = null;
						log.fine("Error: Insufficient points for line." + number_points);
					} else {
						for(IE point : points) {

							String params[] = point.getValue().split(" ");
							if(params.length > 1) {
								if(firstPoint == null) {
									firstPoint = point;		// Used to loop back for a polygon
								} else {
									ptString += ",";
								}
								ptString += params[1] + " " + params[0];
							}
						}
						if(ptString.length() > 0) {
							if(qType.equals("geopolygon")) {
								if(firstPoint != null) {
									String params[] = firstPoint.getValue().split(" ");
									if(params.length > 1) {
										ptString += "," + params[1] + " " + params[0];
									}
								}
								value = "ST_GeomFromText('POLYGON((" + ptString + "))', 4326)";
							} else if(qType.equals("geolinestring")) {
								value = "ST_GeomFromText('LINESTRING(" + ptString + ")', 4326)";
							}
						} else {
							value = null;
						}
					}

				}
			} 
		}

		return value;
	}

	private class GeopointComponents {
		String value = null;
		String alt = null;
		String acc = null;
	}
	private GeopointComponents getGeopointComponents(String in) {
		
		GeopointComponents components = new GeopointComponents();
		
		if(in != null) {
			String params[] = in.split(" ");
			
			if(params.length > 1) {
				try {
					components.value = String.valueOf(Double.parseDouble(params[1])) + " "
							+ String.valueOf(Double.parseDouble(params[0]));
	
					// Add altitude and accuracy
					if(params.length > 3) {
						components.alt = String.valueOf(Double.parseDouble(params[2]));
						components.acc = String.valueOf(Double.parseDouble(params[3]));
						
					}
	
				} catch (Exception e) {
					log.fine("Error: Invalid geometry point detected: "  + in);
				}
	
			} else {
				log.fine("Info: Empty geometry point detected: " + in);
			}
		}
		return components;
	}
	
	/*
	 * Acquire a transaction-level advisory lock keyed on the instanceid so that
	 * concurrent threads processing the same uuid serialise here. The lock is
	 * automatically released when the surrounding cResults transaction commits
	 * or rolls back.
	 */
	private void acquireAdvisoryLock(Connection cResults, String uuid) throws SQLException {
		String sql = "select pg_advisory_xact_lock(hashtext(?))";
		try (PreparedStatement pstmt = cResults.prepareStatement(sql)) {
			pstmt.setString(1, uuid);
			pstmt.execute();
		}
	}

	/*
	 * Check for duplicates specified using a column named instanceid or _instanceid
	 * Return true if this instance has already been uploaded
	 */
	private ArrayList<Integer> checkDuplicate(Connection cResults, String tableName, String uuid) {

		ArrayList<Integer> duplicateKeys = new ArrayList<Integer> ();
		PreparedStatement pstmt = null;
		

		if(uuid != null && uuid.trim().length() > 0) {
			try {

				// Legacy tables have _instanceid instead of instanceid
				String col = GeneralUtilityMethods.hasColumn(cResults, tableName, "instanceid") ? "instanceid"
						: GeneralUtilityMethods.hasColumn(cResults, tableName, "_instanceid") ? "_instanceid" : null;
				if(col != null) {
					pstmt = cResults.prepareStatement("select prikey from " + tableName + " where " + col + " = ? order by prikey asc");
					pstmt.setString(1, uuid);
					ResultSet res = pstmt.executeQuery();
					while(res.next()) {
						duplicateKeys.add(res.getInt(1));
					}
				}

				if(duplicateKeys.size() > 0) {
					log.fine("Submission has " + duplicateKeys.size() + " duplicates for uuid: " + uuid);
				} 

			} catch (SQLException e) {
				log.log(Level.SEVERE, e.getMessage(), e);
			} finally {
				try {if (pstmt != null) {pstmt.close();	}} catch (SQLException e) {	}
			}
		}

		return duplicateKeys;
	}


	/*
	 * A file name with the character codes spelled out.  A name that will not match anything
	 * on disk usually differs by an invisible character, a narrow no break space for a plain
	 * one say, which the name alone does not show.
	 */
	private String describeChars(String name) {
		StringBuilder sb = new StringBuilder(name).append(" [");
		for(char c : name.toCharArray()) {
			sb.append(String.format("%04X ", (int) c));
		}
		return sb.toString().trim() + "]";
	}

	private ArrayList<String> getColNames(List<IE> cols) {
		ArrayList<String> colNames = new ArrayList<String> ();
		for(IE col : cols) {
			
			String colType = col.getQType();
			if(colType != null) {
				if(colType.equals("begin group")) {
					colNames.addAll(getColNames(col.getChildren()));
				} else {
					colNames.add(col.getName());
				}
			}
		}
		return colNames;	
	}
	
	/*
	 * The primary key of the version of a record that was opened for editing
	 */
	private int getOpenedKey(Connection cRel, String table, String instanceId) throws SQLException {
		int key = 0;
		String sql = "select prikey from " + table + " where instanceid = ? order by prikey desc limit 1";
		PreparedStatement pstmt = null;
		try {
			pstmt = cRel.prepareStatement(sql);
			pstmt.setString(1, instanceId);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				key = rs.getInt(1);
			}
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(Exception e) {}}
		}
		return key;
	}

	/*
	 * Get the value of one column of a record, geometries as GeoJSON
	 */
	private String getColumnValue(Connection cRel, String table, String col, int key, boolean geom) throws SQLException {
		String value = null;
		String sql = geom
				? "select ST_AsGeoJSON(" + col + ") from " + table + " where prikey = ?"
				: "select " + col + " from " + table + " where prikey = ?";
		PreparedStatement pstmt = null;
		try {
			pstmt = cRel.prepareStatement(sql);
			pstmt.setInt(1, key);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				value = rs.getString(1);
			}
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(Exception e) {}}
		}
		return value;
	}

	/*
	 * Copy the value of one column from one record to another in the same table
	 */
	private void copyColumn(Connection cRel, String table, String col, int fromKey, int toKey) throws SQLException {
		String sql = "update " + table
				+ " set " + col + " = (select " + col + " from " + table + " where prikey = ?) "
				+ "where prikey = ?";
		PreparedStatement pstmt = null;
		try {
			pstmt = cRel.prepareStatement(sql);
			pstmt.setInt(1, fromKey);
			pstmt.setInt(2, toKey);
			pstmt.executeUpdate();
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(Exception e) {}}
		}
	}

	/*
	 * An empty answer is the same as no answer
	 */
	private boolean sameValue(String a, String b) {
		if(a != null && a.length() == 0) {
			a = null;
		}
		if(b != null && b.length() == 0) {
			b = null;
		}
		return a == null ? b == null : a.equals(b);
	}

	/*
	 * A row of a repeat
	 */
	private class RepeatRow {
		int key;
		String rowId;
		HashMap<String, String> values = new HashMap<>();
	}

	/*
	 * The columns of a repeat table that hold answers, with their database type
	 */
	private LinkedHashMap<String, String> getDataColumns(Connection cRel, String table) throws SQLException {
		LinkedHashMap<String, String> cols = new LinkedHashMap<>();
		String sql = "select column_name, udt_name from information_schema.columns where table_name = ? "
				+ "and column_name not like '\\_%' "
				+ "and column_name != 'prikey' "
				+ "and column_name != 'parkey' "
				+ "and column_name != 'instanceid' "
				+ "order by ordinal_position asc";
		PreparedStatement pstmt = null;
		try {
			pstmt = cRel.prepareStatement(sql);
			pstmt.setString(1, table);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				cols.put(rs.getString(1), rs.getString(2));
			}
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(Exception e) {}}
		}
		return cols;
	}

	/*
	 * The columns of the questions in a form
	 */
	private HashSet<String> getFormColumns(Connection sd, int f_id) throws SQLException {
		HashSet<String> cols = new HashSet<>();
		String sql = "select column_name from question where f_id = ? and not soft_deleted and column_name is not null";
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setInt(1, f_id);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				cols.add(rs.getString(1));
			}
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(Exception e) {}}
		}
		return cols;
	}

	/*
	 * Get the rows of a repeat in the order they were entered
	 */
	private ArrayList<RepeatRow> getRepeatRows(Connection cRel, String table, int parkey,
			LinkedHashMap<String, String> dataCols, boolean hasRowId) throws SQLException {

		ArrayList<RepeatRow> rows = new ArrayList<>();
		ArrayList<String> cols = new ArrayList<>(dataCols.keySet());
		StringBuilder sql = new StringBuilder("select prikey");
		sql.append(hasRowId ? ", " + ROW_ID : ", null");
		for(String col : cols) {
			if("geometry".equals(dataCols.get(col))) {
				sql.append(", ST_AsGeoJSON(").append(col).append(")");
			} else {
				sql.append(", ").append(col);
			}
		}
		sql.append(" from ").append(table).append(" where parkey = ? order by prikey asc");

		PreparedStatement pstmt = null;
		try {
			pstmt = cRel.prepareStatement(sql.toString());
			pstmt.setInt(1, parkey);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				RepeatRow r = new RepeatRow();
				r.key = rs.getInt(1);
				r.rowId = rs.getString(2);
				if(r.rowId != null && r.rowId.trim().length() == 0) {
					r.rowId = null;
				}
				for(int i = 0; i < cols.size(); i++) {
					r.values.put(cols.get(i), rs.getString(i + 3));
				}
				rows.add(r);
			}
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(Exception e) {}}
		}
		return rows;
	}

	private boolean sameRow(RepeatRow a, RepeatRow b, Collection<String> cols) {
		for(String col : cols) {
			if(!sameValue(a.values.get(col), b.values.get(col))) {
				return false;
			}
		}
		return true;
	}

	/*
	 * Match the rows of a version of a repeat to the rows of the version that was opened
	 * Rows are matched by their id, and rows without an id, saved before ids were given to rows or
	 * by a copy of the form that does not have them, are matched by their answers
	 * Returns the matched rows keyed by the primary key of the opened row
	 */
	private HashMap<Integer, RepeatRow> matchRows(ArrayList<RepeatRow> base, ArrayList<RepeatRow> others,
			Collection<String> cols, ArrayList<RepeatRow> unmatched) {

		HashMap<Integer, RepeatRow> matched = new HashMap<>();
		ArrayList<RepeatRow> rest = new ArrayList<>();

		for(RepeatRow o : others) {
			RepeatRow found = null;
			if(o.rowId != null) {
				for(RepeatRow b : base) {
					if(o.rowId.equals(b.rowId) && !matched.containsKey(b.key)) {
						found = b;
						break;
					}
				}
			}
			if(found != null) {
				matched.put(found.key, o);
			} else {
				rest.add(o);
			}
		}

		for(RepeatRow o : rest) {
			RepeatRow found = null;
			for(RepeatRow b : base) {
				if(!matched.containsKey(b.key) && (b.rowId == null || o.rowId == null) && sameRow(b, o, cols)) {
					found = b;
					break;
				}
			}
			if(found != null) {
				matched.put(found.key, o);
			} else {
				unmatched.add(o);
			}
		}
		return matched;
	}

	/*
	 * Merge the rows of a repeat when somebody else saved the record after the person saving opened it
	 * The rows of the version opened (base), the version saved since (theirs) and the version being
	 * saved (mine) are matched.  Rows added on either side are kept, a row changed on one side takes
	 * that change, and a row changed on both is merged answer by answer.  A row deleted on one side
	 * and changed on the other is a conflict, which the person saving wins
	 */
	private void mergeRepeatRows(Connection sd, Connection cRel, String tableName, int f_id, String formName,
			int prikey, int sourceKey, int baseKey,
			ArrayList<SubFormRowChange> subFormChanges,
			ArrayList<UpdateConflict> conflictList,
			String groupSurveyIdent) throws SQLException {

		boolean hasRowId = GeneralUtilityMethods.hasColumn(cRel, tableName, ROW_ID);
		LinkedHashMap<String, String> dataCols = getDataColumns(cRel, tableName);
		HashSet<String> formCols = getFormColumns(sd, f_id);
		formCols.retainAll(dataCols.keySet());

		ArrayList<RepeatRow> baseRows = getRepeatRows(cRel, tableName, baseKey, dataCols, hasRowId);
		ArrayList<RepeatRow> mineRows = getRepeatRows(cRel, tableName, prikey, dataCols, hasRowId);
		ArrayList<RepeatRow> theirsRows = getRepeatRows(cRel, tableName, sourceKey, dataCols, hasRowId);

		ArrayList<RepeatRow> mineNew = new ArrayList<>();
		ArrayList<RepeatRow> theirsNew = new ArrayList<>();
		HashMap<Integer, RepeatRow> mineMatch = matchRows(baseRows, mineRows, formCols, mineNew);
		HashMap<Integer, RepeatRow> theirsMatch = matchRows(baseRows, theirsRows, dataCols.keySet(), theirsNew);

		/*
		 * Give the rows being saved an id now, if they do not have one, so a conflict on a row 
		 * names the row in the new version
		 */
		if(hasRowId) {
			for(RepeatRow m : mineRows) {
				if(m.rowId == null) {
					m.rowId = UUID.randomUUID().toString();
					try(PreparedStatement pstmt = cRel.prepareStatement("update " + tableName + " set " + ROW_ID + " = ? where prikey = ?")) {
						pstmt.setString(1, m.rowId);
						pstmt.setInt(2, m.key);
						pstmt.executeUpdate();
					}
				}
			}
		}
		
		log.fine("Merging repeat " + tableName + " opened: " + baseRows.size() + " theirs: " + theirsRows.size() + " mine: " + mineRows.size());

		for(RepeatRow b : baseRows) {
			RepeatRow m = mineMatch.get(b.key);
			RepeatRow t = theirsMatch.get(b.key);

			if(m != null && t != null) {
				ArrayList<DataItemChange> rowChanges = mergeRecords(sd, cRel, tableName, m.key, t.key, false, f_id, true,
						groupSurveyIdent, b.key, conflictList, formName, m.rowId);
				if(rowChanges.size() > 0) {
					subFormChanges.add(new SubFormRowChange(SubFormRowChange.CHANGED, rowChanges));
				}

			} else if(m != null) {
				// Deleted by somebody else
				if(sameRow(b, m, formCols)) {
					RecordVersionManager.deleteRow(sd, cRel, tableName, m.key);
				} else {
					ArrayList<DataItemChange> values = getChangeRecord(sd, cRel, tableName, m.key, false, f_id);
					conflictList.add(UpdateConflict.row(UpdateConflict.THEIRS_DELETED, formName, tableName, m.rowId, m.key, 0, values));
					subFormChanges.add(new SubFormRowChange(SubFormRowChange.NEW_RECORD, values));
				}

			} else if(t != null) {
				// Deleted by the person saving
				ArrayList<DataItemChange> values = getChangeRecord(sd, cRel, tableName, t.key, false, f_id);
				if(!sameRow(b, t, dataCols.keySet())) {
					conflictList.add(UpdateConflict.row(UpdateConflict.MINE_DELETED, formName, tableName, t.rowId, 0, t.key, values));
				}
				subFormChanges.add(new SubFormRowChange(SubFormRowChange.DELETED_RECORD, values));
			}
		}

		/*
		 * Rows added by the person saving
		 * A row with the same id as one added by somebody else is the same row saved twice
		 */
		HashSet<Integer> theirsUsed = new HashSet<>();
		for(RepeatRow m : mineNew) {
			RepeatRow t = null;
			if(m.rowId != null) {
				for(RepeatRow x : theirsNew) {
					if(m.rowId.equals(x.rowId)) {
						t = x;
						break;
					}
				}
			}
			if(t != null) {
				theirsUsed.add(t.key);
				ArrayList<DataItemChange> rowChanges = mergeRecords(sd, cRel, tableName, m.key, t.key, false, f_id, true, groupSurveyIdent);
				if(rowChanges.size() > 0) {
					subFormChanges.add(new SubFormRowChange(SubFormRowChange.CHANGED, rowChanges));
				}
			} else {
				subFormChanges.add(new SubFormRowChange(SubFormRowChange.NEW_RECORD,
						getChangeRecord(sd, cRel, tableName, m.key, false, f_id)));
			}
		}

		/*
		 * Rows added by somebody else are copied to the end of the repeat
		 * Their own repeats move with them
		 */
		for(RepeatRow t : theirsNew) {
			if(!theirsUsed.contains(t.key)) {
				RecordVersionManager.copyRow(sd, cRel, tableName, t.key, prikey);
			}
		}
	}

	/*
	 * Give an id to the rows of a repeat that do not have one
	 */
	private void assignRowIds(Connection cRel, String tableName, int parkey) throws SQLException {
		if(GeneralUtilityMethods.hasColumn(cRel, tableName, ROW_ID)) {
			PreparedStatement pstmt = null;
			try {
				pstmt = cRel.prepareStatement("update " + tableName + " set " + ROW_ID + " = gen_random_uuid()::text "
						+ "where parkey = ? and (" + ROW_ID + " is null or " + ROW_ID + " = '')");
				pstmt.setInt(1, parkey);
				pstmt.executeUpdate();
			} finally {
				if(pstmt != null) {try{pstmt.close();} catch(Exception e) {}}
			}
		}
	}

	/*
	 * Record the answers two people changed at the same time
	 */
	private void writeConflicts(Connection sd, Connection cRel, RecordEventManager rem, String user, String table,
			String instance, int sourceKey, ArrayList<UpdateConflict> conflictList, int sId) throws SQLException {

		UpdateConflicts uc = new UpdateConflicts();
		uc.table = table;
		uc.openedInstance = instance;
		uc.savedInstance = savedInstanceId;
		uc.items = conflictList;

		PreparedStatement pstmt = null;
		try {
			pstmt = cRel.prepareStatement("select instanceid, _user, _upload_time from " + table + " where prikey = ?");
			pstmt.setInt(1, sourceKey);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				uc.theirsInstance = rs.getString(1);
				uc.theirsUser = rs.getString(2);
				uc.theirsTime = rs.getString(3);
			}
			
			/*
			 * The latest change in the history is who made the version saved in the meantime, 
			 * which may have been a change in the console rather than a submission
			 */
			pstmt.close();
			pstmt = sd.prepareStatement("select u.ident, to_char(re.event_time, 'YYYY-MM-DD HH24:MI:SS TZ') "
					+ "from record_event re left outer join users u on u.id = re.changed_by "
					+ "where re.key = ? and re.event in ('created', 'changes') and re.erased_at is null "
					+ "order by re.id desc limit 1");
			pstmt.setString(1, GeneralUtilityMethods.getThread(cRel, table, instance));
			rs = pstmt.executeQuery();
			if(rs.next()) {
				if(rs.getString(1) != null) {
					uc.theirsUser = rs.getString(1);
				}
				if(rs.getString(2) != null) {
					uc.theirsTime = rs.getString(2);
				}
			}
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(Exception e) {}}
		}

		Gson gson = new GsonBuilder().disableHtmlEscaping().setDateFormat("yyyy-MM-dd HH:mm:ss").create();
		rem.writeEvent(sd, cRel,
				RecordEventManager.CONFLICT,
				RecordEventManager.STATUS_UNRESOLVED,
				user, table,
				instance,
				gson.toJson(uc), 		// Change object
				null, 					// Task object
				null,					// Inbound message object
				null,					// Notification object
				null,
				sId,
				null,
				0,
				0);

		log.info("Conflicting changes to record " + instance + ": " + conflictList.size());
	}

	private String getCopyBackSql(Connection cRel, String tableName, int parkey) throws SQLException {
		StringBuffer sql = new StringBuffer("");
		StringBuffer cols = new StringBuffer("");
		
		String sqlCols = "select column_name from information_schema.columns where table_name = ? "
				+ "and column_name != 'prikey' "
				+ "and column_name != 'parkey' ";
		PreparedStatement pstmt = null;
		
		try {
			pstmt = cRel.prepareStatement(sqlCols);
			pstmt.setString(1, tableName);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				cols.append(",").append(rs.getString(1));
			}
			sql.append("insert into ").append(tableName).append(" (parkey").append(cols).append(")");
			sql.append(" select ").append(parkey).append(cols).append(" from ").append(tableName).append(" where prikey = ?");
			
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(Exception e) {}}
		}
		
		return sql.toString();
	}
	
	
}
