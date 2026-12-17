import java.io.File;
import java.io.FileInputStream;
import java.io.FileNotFoundException;
import java.io.InputStream;
import java.nio.file.Files;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Time;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.ResourceBundle;
import java.util.logging.Level;
import java.util.logging.Logger;

import javax.xml.parsers.DocumentBuilderFactory;

import org.apache.commons.io.FileUtils;
import org.smap.notifications.interfaces.S3AttachmentUpload;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.legacy.IE;
import org.smap.sdal.legacy.SurveyInstance;
import org.smap.sdal.legacy.SurveyTemplate;
import org.smap.sdal.Utilities.ApplicationException;
import org.smap.sdal.managers.AuditManager;
import org.smap.sdal.managers.LogRetentionManager;
import org.smap.sdal.managers.RetentionManager;
import org.smap.sdal.managers.StoragePurgeManager;
import org.smap.sdal.managers.ActionManager;
import org.smap.sdal.managers.ForeignKeyManager;
import org.smap.sdal.managers.KeyManager;
import org.smap.sdal.managers.LogManager;
import org.smap.sdal.managers.MailoutManager;
import org.smap.sdal.managers.OAuthManager;
import org.smap.sdal.managers.MessagingManager;
import org.smap.sdal.managers.MessagingManagerApply;
import org.smap.sdal.managers.NotificationManager;
import org.smap.sdal.managers.RecordEventManager;
import org.smap.sdal.model.CaseManagementAlert;
import org.smap.sdal.managers.ServerManager;
import org.smap.sdal.managers.Dhis2ExportManager;
import org.smap.sdal.managers.Dhis2MapManager;
import org.smap.sdal.managers.SharePointListMapManager;
import org.smap.sdal.managers.SurveyManager;
import org.smap.sdal.managers.TaskManager;
import org.smap.sdal.managers.TimeZoneManager;
import org.smap.sdal.managers.UserManager;
import org.smap.sdal.model.Action;
import org.smap.sdal.model.CaseManagementSettings;
import org.smap.sdal.model.DatabaseConnections;
import org.smap.sdal.model.Instance;
import org.smap.sdal.model.MailoutMessage;
import org.smap.sdal.model.NotifyDetails;
import org.smap.sdal.model.Organisation;
import org.smap.sdal.model.ServerCalculation;
import org.smap.sdal.model.ServerData;
import org.smap.sdal.model.SqlFrag;
import org.smap.sdal.model.SubmissionMessage;
import org.smap.sdal.model.Survey;
import org.smap.sdal.model.UploadEvent;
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

public class SubscriberBatch {

	String confFilePath;

	DocumentBuilderFactory dbf = GeneralUtilityMethods.getDocumentBuilderFactory();
	DatabaseConnections dbc = new DatabaseConnections();

	private static Logger log = Logger.getLogger(SubscriberBatch.class.getName());

	private static LogManager lm = new LogManager();		// Application log
	
	HashMap<String, String> autoErrorCheck = new HashMap<> ();
	int autoErrorCheckDay = -1;  // Track day for cache cleanup

	HashSet<Integer> deferredLogged = new HashSet<> ();	// ue_ids already reported as blocked by a duplicate instanceid

	boolean mediaCheckDone = false;
	boolean forDevice = false;			// URL prefixes should be in the client format
	int infrequentRefreshInterval = 0;	// Only refresh timezone when this gets to 0, do it first time the batch job is run
	long lastRetentionRun = 0;			// Retention is applied once a day, the first time soon after start
	int deviceRefreshInterval = 10;		// Only refresh devices once every 10 times through
	String reportedDeviceServerNames = null;	// Report the device host names only when they change
	ArrayList<String> cachedDeviceServerNames = null;	// Host names derived from submissions
	long deviceServerNamesCachedAt = 0;
	static final long DEVICE_SERVER_NAMES_TTL_MS = 3600000L;	// Host names change very rarely
	static final int DEVICE_SERVER_NAMES_SAMPLE = 10000;	// Recent uploads to take the host names from

	/**
	 * @param args
	 */
	public void go(String smapId, String basePath, String subscriberType) {

		confFilePath = "./" + smapId;

		// Clear error check cache daily to prevent memory leak
		int today = Calendar.getInstance().get(Calendar.DAY_OF_YEAR);
		if(autoErrorCheckDay != today) {
			autoErrorCheck.clear();
			deferredLogged.clear();
			autoErrorCheckDay = today;
		}

		// Get the connection details for the meta data database

		Gson gson = new GsonBuilder().disableHtmlEscaping().setDateFormat("yyyy-MM-dd HH:mm:ss").create();
		
		String serverName = null;
		String urlprefix = null;
		String attachmentPrefix = null;
		String hyperlinkPrefix = null;

		/*
		 * SQL to get pending uploads with lock (multi-server safe, batch)
		 */
		int UPLOAD_BATCH_SIZE = 100;
		String sqlGetPendingUpload = "select ue_id, upload_time, user_name, file_name, survey_name, "
				+ "imei, orig_survey_ident, update_id, ident, instanceid, status, reason, location, "
				+ "server_name, s_id, p_id, o_id, e_id, form_status, file_path, "
				+ "temporary_user, survey_notes, location_trigger, assignment_id, restore, submission_type, "
				+ "audit_file_path, agent, payload "
				+ "from upload_event ue "
				+ "where ue.status = 'success' "
				+ "and ue.s_id is not null "
				+ "and not ue.incomplete "
				+ "and not ue.results_db_applied "
				+ "and not ue.queued "
				// Skip entries whose instanceid is already in the queue. Without this they
				// hold the head of the batch window and no other upload can be enqueued.
				+ "and not exists (select 1 from submission_queue q where q.instanceid = ue.instanceid) "
				+ "order by ue.ue_id asc "
				+ "for update of ue skip locked "
				+ "limit " + UPLOAD_BATCH_SIZE;
		PreparedStatement pstmtGetPendingUpload = null;

		/*
		 * SQL to enqueue the submission. ON CONFLICT DO NOTHING provides atomic duplicate
		 * prevention across concurrent SubscriberBatch instances without a separate check.
		 */
		String sqlEnqueue = "insert into submission_queue(element_identifier, time_inserted, ue_id, instanceid, restore, payload) "
				+ "values(gen_random_uuid(), current_timestamp, ?, ?, ?, ?::jsonb) "
				+ "on conflict (instanceid) do nothing";
		PreparedStatement pstmtEnqueue = null;

		/*
		 * SQL to identify the queue entry that is blocking a duplicate instanceid
		 */
		String sqlBlocker = "select ue_id, restore, time_inserted "
				+ "from submission_queue "
				+ "where instanceid = ?";
		PreparedStatement pstmtBlocker = null;

		/*
		 * SQL to inform the upload event table that the submission has been moved to the queue
		 */
		String sqlQueueDone = "update upload_event "
				+ "set queued = 'true' "
				+ "where ue_id = ?";
		PreparedStatement pstmtQueueDone = null;

		/*
		 * SQL to get pending messages with lock (multi-server safe, batch)
		 */
		int MESSAGE_BATCH_SIZE = 100;
		String sqlGetMessages = "select id, "
				+ "o_id, "
				+ "topic, "
				+ "description, "
				+ "data, "
				+ "ordering_key "
				+ "from message "
				+ "where outbound "
				+ "and not queued "
				+ "and processed_time is null "
				// A deferred message says when it is worth trying again.  Leave it alone until then
				+ "and (retry_after is null or retry_after <= now()) "
				+ "and topic != 'task' and topic != 'survey' and topic != 'user' and topic != 'project' and topic != 'resource' "
				+ "order by id asc "
				+ "for update skip locked "
				+ "limit " + MESSAGE_BATCH_SIZE;
		PreparedStatement pstmtGetMessages = null;

		String sqlEnqueueMessages = "insert into message_queue(element_identifier, time_inserted, "
				+ "m_id, o_id, topic, description, data, ordering_key) "
				+ "values(gen_random_uuid(), current_timestamp, ?, ?, ?, ?, ?, ?)";
		PreparedStatement pstmtEnqueueMessages = null;

		String sqlMessageQueueDone = "update message "
				+ "set queued = 'true' "
				+ "where id = ?";
		PreparedStatement pstmtQueueMessagesDone = null;
		
		try {
			GeneralUtilityMethods.getDatabaseConnections(dbf, dbc, confFilePath);
			serverName = GeneralUtilityMethods.getSubmissionServer(dbc.sd);
			urlprefix = GeneralUtilityMethods.getUrlPrefixBatch(serverName);
			attachmentPrefix = GeneralUtilityMethods.getAttachmentPrefixBatch(serverName, forDevice);
			// hyperlink prefix assumes that the hyperlink will be used by a human, hence always use client authentication
			hyperlinkPrefix = GeneralUtilityMethods.getAttachmentPrefixBatch(serverName, false);

			pstmtGetPendingUpload = dbc.sd.prepareStatement(sqlGetPendingUpload);
			pstmtEnqueue = dbc.sd.prepareStatement(sqlEnqueue);
			pstmtBlocker = dbc.sd.prepareStatement(sqlBlocker);
			pstmtQueueDone = dbc.sd.prepareStatement(sqlQueueDone);

			pstmtGetMessages = dbc.sd.prepareStatement(sqlGetMessages);
			pstmtEnqueueMessages = dbc.sd.prepareStatement(sqlEnqueueMessages);
			pstmtQueueMessagesDone = dbc.sd.prepareStatement(sqlMessageQueueDone);

			// Default to English though we could get the locales from a server level setting
			Locale locale = new Locale("en");
			ResourceBundle localisation;
			try {
				localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
			} catch(Exception e) {
				localisation = ResourceBundle.getBundle("src.org.smap.sdal.resources.SmapResources", locale);
			}
			serverName = GeneralUtilityMethods.getSubmissionServer(dbc.sd);

			Date timeNow = new Date();
			
			if(subscriberType.equals("upload")) {

				/*
				 * Process pending uploads in batches with row locking (multi-server safe)
				 */
				boolean foundUpload = false;
				dbc.sd.setAutoCommit(false);
				try {
					while (true) {
						ResultSet rs = pstmtGetPendingUpload.executeQuery();
						int batchCount = 0;
						int enqueuedCount = 0;

						while (rs.next()) {
							batchCount++;
							foundUpload = true;

							// Build UploadEvent from locked row
							UploadEvent ue = new UploadEvent();
							ue.setId(rs.getInt("ue_id"));
							ue.setUploadTime(rs.getTimestamp("upload_time"));
							ue.setUserName(rs.getString("user_name"));
							ue.setFileName(rs.getString("file_name"));
							ue.setSurveyName(rs.getString("survey_name"));
							ue.setImei(rs.getString("imei"));
							/*
							 * Which application submitted this, if it was not a person filling in a
							 * form.  Read back out of the upload event because the queue payload is
							 * built from it here, and the record's history is written later still.
							 */
							ue.setAgent(rs.getString("agent"));
							ue.setOrigSurveyIdent(rs.getString("orig_survey_ident"));
							ue.setUpdateId(rs.getString("update_id"));
							ue.setIdent(rs.getString("ident"));
							ue.setInstanceId(rs.getString("instanceid"));
							ue.setStatus(rs.getString("status"));
							ue.setReason(rs.getString("reason"));
							ue.setLocation(rs.getString("location"));
							ue.setServerName(rs.getString("server_name"));
							ue.setSurveyId(rs.getInt("s_id"));
							ue.setProjectId(rs.getInt("p_id"));
							ue.setOrganisationId(rs.getInt("o_id"));
							ue.setEnterpriseId(rs.getInt("e_id"));
							ue.setFormStatus(rs.getString("form_status"));
							ue.setFilePath(rs.getString("file_path"));
							ue.setTemporaryUser(rs.getBoolean("temporary_user"));
							ue.setSurveyNotes(rs.getString("survey_notes"));
							ue.setLocationTrigger(rs.getString("location_trigger"));
							ue.setAssignmentId(rs.getInt("assignment_id"));
							ue.setRestore(rs.getBoolean("restore"));
							ue.setType(rs.getString("submission_type"));
							ue.setPayload(rs.getString("payload"));		// The message for an SMS or WhatsApp event
							ue.setAuditFilePath(rs.getString("audit_file_path"));

							pstmtEnqueue.setInt(1, ue.getId());
							pstmtEnqueue.setString(2, ue.getInstanceId());
							pstmtEnqueue.setBoolean(3, ue.getRestore());
							pstmtEnqueue.setString(4, gson.toJson(ue));
							int enqueued = pstmtEnqueue.executeUpdate();
							if (enqueued > 0) {
								enqueuedCount++;
								deferredLogged.remove(ue.getId());
								log.fine("Enqueue new submission: " + ue.getId());
								pstmtQueueDone.setInt(1, ue.getId());
								pstmtQueueDone.executeUpdate();
							} else {
								/*
								 * Another submission with the same instanceid is still in the queue.
								 * Leave queued = false so this one is retried on a later pass. Report
								 * once per ue_id, with the blocking entry, so a permanently blocked
								 * submission is visible without flooding the log every few seconds.
								 */
								if (deferredLogged.add(ue.getId())) {
									String blocker = "no queue entry found";
									pstmtBlocker.setString(1, ue.getInstanceId());
									ResultSet rsBlocker = pstmtBlocker.executeQuery();
									if (rsBlocker.next()) {
										blocker = "blocked by ue_id " + rsBlocker.getInt("ue_id")
												+ ", restore " + rsBlocker.getBoolean("restore")
												+ ", in queue since " + rsBlocker.getTimestamp("time_inserted");
									}
									rsBlocker.close();
									log.info("Deferred ue_id " + ue.getId()
											+ " instanceid " + ue.getInstanceId() + ": " + blocker);
								}
							}
						}

						dbc.sd.commit();  // Release locks for this batch

						if (batchCount < UPLOAD_BATCH_SIZE || enqueuedCount == 0) {
							break;  // No more pending uploads, or the whole batch is waiting on duplicates
						}
						// Full batch processed, check for more
					}
				} catch (Exception e) {
					try { dbc.sd.rollback(); } catch (SQLException ex) {}
					throw e;
				} finally {
					dbc.sd.setAutoCommit(true);
				}

				if (foundUpload) {
					log.fine("Uploading: " + timeNow.toString());
				}

				/*
				 * Process pending messages in batches with row locking (multi-server safe)
				 */
				dbc.sd.setAutoCommit(false);
				try {
					while (true) {
						ResultSet rs = pstmtGetMessages.executeQuery();
						int batchCount = 0;

						while (rs.next()) {
							batchCount++;

							int mId = rs.getInt("id");
							pstmtEnqueueMessages.setInt(1, mId);
							pstmtEnqueueMessages.setInt(2, rs.getInt("o_id"));
							pstmtEnqueueMessages.setString(3, rs.getString("topic"));
							pstmtEnqueueMessages.setString(4, rs.getString("description"));
							pstmtEnqueueMessages.setString(5, rs.getString("data"));
							pstmtEnqueueMessages.setString(6, rs.getString("ordering_key"));

							log.fine("Enqueue message: " + mId);

							pstmtEnqueueMessages.executeUpdate();

							// Mark as queued
							pstmtQueueMessagesDone.setInt(1, mId);
							pstmtQueueMessagesDone.executeUpdate();
						}

						dbc.sd.commit();  // Release locks for this batch

						if (batchCount < MESSAGE_BATCH_SIZE) {
							break;  // No more pending messages
						}
						// Full batch processed, check for more
					}
				} catch (Exception e) {
					try { dbc.sd.rollback(); } catch (SQLException ex) {}
					throw e;
				} finally {
					dbc.sd.setAutoCommit(true);
				}

			} 

			/*
			 * Apply any other subscriber type dependent processing
			 */
			if(subscriberType.equals("forward")) {		// Note forward is just another batch process, it no longer forwards surveys to other servers
				
				applyCaseManagementReminders(dbc.sd, dbc.results, basePath, serverName);
				applyPeriodicNotifications(dbc.sd, dbc.results, basePath, serverName);
				applyServerCalculateNotifications(dbc.sd, dbc.results, basePath, serverName);
				syncSharePointLists(dbc.sd, localisation);
				syncDhis2Resources(dbc.sd, localisation);

				// Dispose of cases whose bundle's retention period has passed, once a day
				if(System.currentTimeMillis() - lastRetentionRun > 24L * 3600 * 1000) {
					lastRetentionRun = System.currentTimeMillis();
					int disposed = new RetentionManager(localisation).disposeAll(dbc.sd, dbc.results, basePath);
					if(disposed > 0) {
						log.info("Retention: " + disposed + " cases disposed of");
					}
					applyLogRetention(dbc.sd, localisation);
					purgeErasedStorage(dbc.sd, localisation, basePath);
				}
				exportDhis2Data(dbc.sd, dbc.results);
				
				// Delete linked csv files logically deleted more than 10 minutes age
				deleteOldLinkedCSVFiles(dbc.sd, dbc.results, localisation, basePath);
				
				applyReminderNotifications(dbc.sd, dbc.results, basePath, serverName);
				sendMailouts(dbc.sd, basePath, serverName);
				expireTemporaryUsers(localisation, dbc.sd);
				setEmptyHrkValues(localisation, dbc.sd, dbc.results);
				
				// Restore missing images on S3
				//restoreMissingImages(dbc.sd, dbc.results, localisation, basePath);
				
				/*
				 * Apply foreign keys
				 */
				ForeignKeyManager fkm = new ForeignKeyManager();
				fkm.apply(dbc.sd, dbc.results);
				
				/*
				 * Apply pending messages held until a user opts in
				 */
				MessagingManagerApply mma = new MessagingManagerApply();
				try {
					mma.applyPendingEmailMessages(dbc.sd, dbc.results, 
							serverName, basePath, 
							urlprefix, 
							attachmentPrefix,
							hyperlinkPrefix);
				} catch (Exception e) {
					log.log(Level.SEVERE, e.getMessage(), e);
				}
				
				/*
				 * Send device messages
				 */
				if(deviceRefreshInterval-- <= 0) {		// TODO this is a temporary salve to high load caused by these refreshes
					try {
						String awsPropertiesFile = null;
						File pFile = new File(basePath + "_bin/resources/properties/aws.properties");
						if (pFile.exists()) {
							awsPropertiesFile = pFile.getAbsolutePath();
							mma.applyDeviceMessages(dbc.sd, dbc.results, 
									getDeviceServerNames(basePath, dbc.sd, serverName), 
									awsPropertiesFile);
						} else {
							GeneralUtilityMethods.log(log, 
								"Skipping Message Processing. No aws properties file at: " + pFile.getAbsolutePath(),
								"device_message",
								null);
							/*
							 * Discard the messages rather than leaving them unprocessed.  This
							 * server cannot send device notifications, and nothing else consumes
							 * these topics, so without this they accumulate for ever.
							 */
							int skipped = mma.skipDeviceMessages(dbc.sd);
							if(skipped > 0) {
								GeneralUtilityMethods.log(log,
									"Discarded " + skipped + " device messages that cannot be sent",
									"device_message",
									null);
							}
						}
					} catch (Exception e) {
						log.log(Level.SEVERE, e.getMessage(), e);
					}
					deviceRefreshInterval = 10;
				}
				
				/*
				 * Refresh timezones and other operations that should be done occasionally
				 */
				if(infrequentRefreshInterval-- <= 0) {
					
					log.fine("xxxxxxxxxxxxxxxx: Infrequent refresh");
					
					// Refresh timezone
					TimeZoneManager tmz = new TimeZoneManager();
					tmz.refresh(dbc.sd);
					
					// Erase any templates that were deleted more than a set time ago
					eraseOldSurveyTemplates(dbc.sd, dbc.results, localisation, basePath);

					// Delete any case management alerts not linked to by a survey
					deleteOldCaseManagementAlerts(dbc.sd,localisation);
					
					// Erase any bundle settings not linked to by a survey
					deleteOldBundleSettings(dbc.sd);

					// Prune fire-once alert guards for cases that are now closed
					pruneClosedCaseAlerts(dbc.results);

					// Remove the audit of erasures older than the server keeps it
					purgeOldAudit(dbc.sd, localisation);

					// Clear out OAuth clients that registered and were never used, and spent codes
					reapOAuth(dbc.sd);

					infrequentRefreshInterval = 2000;	// Every 2,000 times through these operations will be done, about 1.5 days
				}
				
			}


		} catch (Exception e) {
			e.printStackTrace();
		} finally {
			try {if (pstmtGetPendingUpload != null) { pstmtGetPendingUpload.close();}} catch (SQLException e) {}
			try {if (pstmtEnqueue != null) { pstmtEnqueue.close();}} catch (SQLException e) {}
			try {if (pstmtBlocker != null) { pstmtBlocker.close();}} catch (SQLException e) {}
			try {if (pstmtQueueDone != null) { pstmtQueueDone.close();}} catch (SQLException e) {}

			try {if (pstmtGetMessages != null) { pstmtGetMessages.close();}} catch (SQLException e) {}
			try {if (pstmtEnqueueMessages != null) { pstmtEnqueueMessages.close();}} catch (SQLException e) {}
			try {if (pstmtQueueMessagesDone != null) { pstmtQueueMessagesDone.close();}} catch (SQLException e) {}

			try {				
				if (dbc.sd != null) {
					dbc.sd.close();
					dbc.sd = null;
				}
			} catch (SQLException e) {
				log.log(Level.SEVERE, "Failed to close connection");
				e.printStackTrace();
			}

			try {
				if (dbc.results != null) {
					dbc.results.close();
					dbc.results = null;
				}
			} catch (SQLException e) {
				log.log(Level.SEVERE, "Failed to close results connection");
				e.printStackTrace();
			}
		}

	}
	
	/*
	 * The host names that devices registered themselves under
	 *
	 * A device records the host from its configured server URL, so a server reachable by
	 * more than one name has its devices split across those names and every one has to be
	 * looked up.  Derived from the hosts that have actually received submissions, so a new
	 * name works as soon as one device uploads to it and nobody has to maintain a list.
	 *
	 * settings/device_hostnames overrides that, for a host that only ever serves downloads
	 * or that differs in case or port from what devices recorded.  One per line or
	 * separated by commas.  Not settings/hostname: that is this process's own identity for
	 * worker_host, and Manager.getHostname and bu.sh both read it as a single value.
	 */
	private ArrayList<String> getDeviceServerNames(String basePath, Connection sd, String submissionServer) {

		ArrayList<String> names = readDeviceHostnamesFile(basePath);
		String source = "settings/device_hostnames";

		if(names.size() == 0) {
			names = getSubmissionServerNames(sd);
			source = "the last " + DEVICE_SERVER_NAMES_SAMPLE + " submissions";
		}

		if(names.size() == 0) {
			/*
			 * Nothing has submitted, so fall back to the server name of the most recent
			 * upload.  That is what this used to do always, and on a server with more than
			 * one name it is whichever host submitted last.
			 */
			names.add(submissionServer);
			source = "the last upload, no other source available";
		}

		// Report on the first run and whenever the set changes, not every time through
		String report = source + ": " + String.join(", ", names);
		if(!report.equals(reportedDeviceServerNames)) {
			GeneralUtilityMethods.log(log, "Device host names from " + report, "device_message", null);
			reportedDeviceServerNames = report;
		}

		return names;
	}

	/*
	 * Host names listed by an administrator, empty if the file is absent or blank
	 */
	private ArrayList<String> readDeviceHostnamesFile(String basePath) {

		ArrayList<String> names = new ArrayList<> ();

		try {
			File hostFile = new File(basePath + "/settings/device_hostnames");
			if(hostFile.exists()) {
				for(String line : Files.readAllLines(hostFile.toPath())) {
					for(String name : line.split(",")) {
						name = name.trim();
						// A host may be listed twice, and one lookup for it is enough
						if(name.length() > 0 && !names.contains(name)) {
							names.add(name);
						}
					}
				}
			}
		} catch (Exception e) {
			log.log(Level.SEVERE, "Reading " + basePath + "/settings/device_hostnames", e);
		}

		return names;
	}

	/*
	 * The hosts that devices have submitted to recently
	 *
	 * Taken from a fixed number of the most recent uploads rather than from a period, so
	 * the work does not grow with the submission history.  A distinct over even a few days
	 * of uploads is a scan of most of a large upload_event; walking the primary key
	 * backwards for a bounded sample costs the same on any size of database.
	 *
	 * A host that appears in fewer than one in DEVICE_SERVER_NAMES_SAMPLE uploads may be
	 * missed.  That is what settings/device_hostnames is for.
	 *
	 * Cached, as the answer changes only when a server gains or loses a name.
	 */
	private ArrayList<String> getSubmissionServerNames(Connection sd) {

		long now = System.currentTimeMillis();
		if(cachedDeviceServerNames != null && now - deviceServerNamesCachedAt < DEVICE_SERVER_NAMES_TTL_MS) {
			return cachedDeviceServerNames;
		}

		ArrayList<String> names = new ArrayList<> ();
		String sql = "select distinct server_name from ("
				+ "select server_name "
				+ "from upload_event "
				+ "order by ue_id desc "
				+ "limit ?"
				+ ") as recent "
				+ "where server_name is not null";
		PreparedStatement pstmt = null;

		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setInt(1, DEVICE_SERVER_NAMES_SAMPLE);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				String name = rs.getString(1);
				if(name != null) {
					name = name.trim();
					if(name.length() > 0 && !names.contains(name)) {
						names.add(name);
					}
				}
			}
			cachedDeviceServerNames = names;
			deviceServerNamesCachedAt = now;
		} catch (Exception e) {
			log.log(Level.SEVERE, "Reading submission host names", e);
			// Leave any earlier answer in place rather than losing notifications on one bad query
			if(cachedDeviceServerNames != null) {
				return cachedDeviceServerNames;
			}
		} finally {
			try {if (pstmt != null) {pstmt.close();}} catch (Exception e) {}
		}

		return names;
	}

	/*
	 * OAuth housekeeping.
	 *
	 * Client registration is open, so without this the client table is somewhere anyone on the
	 * internet can write to for ever.  A registration that never led to a grant is of no use to
	 * anybody after a week.  Authorization codes live for a minute and are single use, so a spent
	 * one is only kept long enough to be useful in a log.
	 */
	private void reapOAuth(Connection sd) {
		try {
			OAuthManager om = new OAuthManager();
			int clients = om.reapUnusedClients(sd);
			int codes = om.reapExpiredCodes(sd);
			if(clients > 0 || codes > 0) {
				log.info("Reaped " + clients + " unused oauth clients and " + codes + " spent codes");
			}
		} catch (Exception e) {
			log.log(Level.SEVERE, "Reaping oauth records", e);
		}
	}

	/*
	 * Erase deleted Survey templates more than a specified number of days old
	 */
	private void eraseOldSurveyTemplates(Connection sd, Connection cResults, ResourceBundle localisation, String basePath) {

		PreparedStatement pstmt = null;
		PreparedStatement pstmtTemp = null;
		PreparedStatement pstmtFix = null;

		try {
			
			ServerManager server = new ServerManager();
			ServerData sdata = server.getServer(sd, localisation);
			if(!sdata.allow_erase) {
				return;		// Erasing is turned off, deleted surveys are kept until it is turned on
			}
			int interval = sdata.keep_erased_days;
			if(interval <= 0) {
				interval = 100;		// Default to 100
			}

			ServerManager sm = new ServerManager();
			String sql = "select s_id, "
					+ "p_id, "
					+ "last_updated_time, "
					+ "ident,"
					+ "display_name "
					+ "from survey where deleted "
					+ "and hidden = 'false' "
					+ "and (last_updated_time < now() - interval '" + interval + " days') "
					+ "order by last_updated_time;";
			pstmt = sd.prepareStatement(sql);
			
			String sqlFix = "select s_id, "
					+ "p_id, "
					+ "last_updated_time, "
					+ "ident,"
					+ "display_name "
					+ "from survey where deleted "
					+ "and hidden = 'false' "
					+ "and last_updated_time is null";
			pstmtFix = sd.prepareStatement(sqlFix);

			String sqlTemp = "update survey set last_updated_time = ? where s_id = ?";
			pstmtTemp = sd.prepareStatement(sqlTemp);

			/*
			 * Temporary fix for lack of accurate date when a survey was deleted
			 */
			ResultSet rs = pstmtFix.executeQuery();
			while(rs.next()) {
				int sId = rs.getInt("s_id");
				String deletedDate = rs.getString("last_updated_time");
				String surveyDisplayName = rs.getString("display_name");

				// Get deleted date from the display name
				int idx1 = surveyDisplayName.indexOf("(20");
				String date = null;
				if(idx1 > -1) {
					int idx2 = surveyDisplayName.lastIndexOf(")");
					if(idx2 > -1 && idx2 > idx1) {
						String d = surveyDisplayName.substring(idx1 +1, idx2);
						String [] da = d.split(" ");
						if(da.length > 0) {
							date = da[0].replaceAll("_", "-");
						}
					}
				}

				if(date == null) {
					idx1 = surveyDisplayName.lastIndexOf("_20");
					if(idx1 > -1) {
						String d = surveyDisplayName.substring(idx1 +1);
						String [] da = d.split("_");
						int year = -1;
						int month = -1;
						int day = -1;
						if(da.length > 0) {
							try {
								year = Integer.parseInt(da[0]);
								month = Integer.parseInt(da[1]);
								String [] dd = da[2].split(" ");
								day = Integer.parseInt(dd[0]);
							} catch (Exception e) {

							}
						}
						if(year > -1 && month > -1 && day > -1) {
							date = year + "-" + month + "-" + day;
						}
					}
				}
				if(date == null) {
					log.fine("******** Failed to get date from: " + surveyDisplayName + " deleted date was: " + deletedDate);
				} else {
					try {
						java.sql.Date dx = java.sql.Date.valueOf(date);
						pstmtTemp.setDate(1, dx);
						pstmtTemp.setInt(2,  sId);
						pstmtTemp.executeUpdate();	
					} catch (Exception e) {
						log.log(Level.SEVERE, "Error: " + surveyDisplayName + " : " + e.getMessage());
					}
				}

			}

			/*
			 * Process surveys to be deleted for real now
			 */
			rs = pstmt.executeQuery();	
			while(rs.next()) {
				int sId = rs.getInt("s_id");
				int projectId = rs.getInt("p_id");
				String deletedDate = rs.getString("last_updated_time");
				String surveyIdent = rs.getString("ident");
				String surveyDisplayName = rs.getString("display_name");

				log.fine("######### Erasing: " + surveyDisplayName + " which was deleted on " +  deletedDate);
				try {
					sm.deleteSurvey(sd, cResults, "auto erase", projectId, sId, surveyIdent, surveyDisplayName, basePath, true, "yes");
				} catch (ApplicationException e) {
					// Under legal hold, it is erased once the hold is released
					log.info("Not erased: " + surveyDisplayName + " : " + e.getMessage());
				}
			}


		} catch (Exception e) {
			log.log(Level.SEVERE, e.getMessage(), e);
		} finally {			
			try {if (pstmt != null) {pstmt.close();}} catch (SQLException e) {}	
			try {if (pstmtTemp != null) {pstmtTemp.close();}} catch (SQLException e) {}
			try {if (pstmtFix != null) {pstmtFix.close();}} catch (SQLException e) {}	
		}
	}
	
	/*
	 * Delete old case management alerts
	 * These are attached to a survey group so it is easier to delete them here
	 *  when they are no longer referenced than to delete them when the last survey in the
	 *  group is deleted
	 */
	private void deleteOldCaseManagementAlerts(Connection sd, ResourceBundle localisation) {

		PreparedStatement pstmt = null;

		try {
			
			String sql = "delete from cms_alert where group_survey_ident not in (select group_survey_ident from survey)";					
			pstmt = sd.prepareStatement(sql);		
			pstmt.executeUpdate();	
			
			sql = "delete from cms_setting where group_survey_ident not in (select group_survey_ident from survey)";
			try {if (pstmt != null) {pstmt.close();}} catch (SQLException e) {}	
			pstmt = sd.prepareStatement(sql);		
			pstmt.executeUpdate();
			
		} catch (Exception e) {
			log.log(Level.SEVERE, e.getMessage(), e);
		} finally {			
			try {if (pstmt != null) {pstmt.close();}} catch (SQLException e) {}	
			
		}
	}
	
	/*
	 * Delete old bundle settings
	 * These are attached to a survey group so it is easier to delete them here
	 *  when they are no longer referenced than to delete them when the last survey in the
	 *  group is deleted
	 */
	private void deleteOldBundleSettings(Connection sd) {

		PreparedStatement pstmt = null;

		try {

			String sql = "delete from bundle where group_survey_ident not in (select group_survey_ident from survey)";
			pstmt = sd.prepareStatement(sql);
			pstmt.executeUpdate();

		} catch (Exception e) {
			log.log(Level.SEVERE, e.getMessage(), e);
		} finally {
			try {if (pstmt != null) {pstmt.close();}} catch (SQLException e) {}

		}
	}

	/*
	 * Archive and remove log entries, user trails and report files older than the server keeps them
	 */
	private void applyLogRetention(Connection sd, ResourceBundle localisation) {
		try {
			ServerData sdata = new ServerManager().getServer(sd, localisation);
			new LogRetentionManager().apply(sd, sdata);
			int reports = new org.smap.sdal.ingest.ReportUploadManager().purgeFiles(sd, sdata.keep_report_days);
			if(reports > 0) {
				log.info("Report retention: " + reports + " report files removed");
			}
		} catch (Exception e) {
			log.log(Level.SEVERE, e.getMessage(), e);
		}
	}

	/*
	 * Remove the S3 copies of files of surveys and organisations erased more than keep_purge_days ago
	 */
	private void purgeErasedStorage(Connection sd, ResourceBundle localisation, String basePath) {
		try {
			ServerData sdata = new ServerManager().getServer(sd, localisation);
			StoragePurgeManager spm = new StoragePurgeManager();
			spm.purge(sd, basePath, sdata.keep_purge_days);
			spm.sweep(sd, basePath, sdata.keep_purge_days);
		} catch (Exception e) {
			log.log(Level.SEVERE, e.getMessage(), e);
		}
	}

	/*
	 * Remove the audit of erased data once it is older than the server's keep_audit_years
	 */
	private void purgeOldAudit(Connection sd, ResourceBundle localisation) {
		try {
			ServerData sdata = new ServerManager().getServer(sd, localisation);
			new AuditManager().purgeOld(sd, sdata.keep_audit_years);
		} catch (Exception e) {
			log.log(Level.SEVERE, e.getMessage(), e);
		}
	}

	/*
	 * Prune case_alert_triggered rows whose case is now closed.
	 *
	 * The table exists only as a fire-once guard for the case-alert matcher, which never
	 * matches closed cases, so a closed case's guard rows are dead weight - they bloat the
	 * table and its unique index and slow the matcher's NOT-IN anti-join and the operations
	 * overview alert query, both of which then scan history rather than live work. The audit
	 * trail of fired alerts lives in record_event, so removing these rows loses no history.
	 *
	 * Removing the guard also means a later reopen of the case re-alerts (the guard is gone).
	 * Note: a case reopened before this pass runs keeps its guard until it next closes; add an
	 * inline delete at close time if reopen-re-alert must be immediate.
	 */
	private void pruneClosedCaseAlerts(Connection cResults) {

		PreparedStatement pstmtTables = null;
		PreparedStatement pstmtPrune = null;
		try {
			// Results tables referenced by triggered alerts
			ArrayList<String> tables = new ArrayList<>();
			pstmtTables = cResults.prepareStatement("select distinct table_name from case_alert_triggered");
			ResultSet rs = pstmtTables.executeQuery();
			while(rs.next()) {
				tables.add(rs.getString(1));
			}

			for(String table : tables) {
				if(table == null || !GeneralUtilityMethods.tableExists(cResults, table)) {
					continue;	// table dropped - deleteTableEvents handles full removal
				}
				// Delete guards for cases whose current (not _bad) version is closed.
				// Table name comes from the system, not user input, and is validated above.
				String sql = "delete from case_alert_triggered cat "
						+ "where cat.table_name = ? "
						+ "and exists (select 1 from " + table + " r "
						+ "where r._thread = cat.thread and not r._bad and r._case_closed is not null)";
				pstmtPrune = cResults.prepareStatement(sql);
				pstmtPrune.setString(1, table);
				int n = pstmtPrune.executeUpdate();
				pstmtPrune.close();
				pstmtPrune = null;
				if(n > 0) {
					log.fine("Pruned " + n + " closed-case alert guard(s) from " + table);
				}
			}

		} catch (Exception e) {
			log.log(Level.SEVERE, e.getMessage(), e);
		} finally {
			try {if (pstmtTables != null) {pstmtTables.close();}} catch (SQLException e) {}
			try {if (pstmtPrune != null) {pstmtPrune.close();}} catch (SQLException e) {}
		}
	}
	
	/*
	 * When a new linked CSV file is generated the old one is marked for deletion
	 * Allow 10 minutes which should give any web services that are downloading it time to complete and then delete it
	 */
	private void deleteOldLinkedCSVFiles(Connection sd, Connection cResults, ResourceBundle localisation, String basePath) {

		PreparedStatement pstmt = null;
		PreparedStatement pstmtFix = null;
		PreparedStatement pstmtDel = null;

		try {

			String sql = "select id, file, to_char(deleted_time, 'YYYY-MM-DD HH24:MI:SS') as deleted_time "
					+ "from linked_files_old "
					+ "where deleted_time  < (now() - interval '600 seconds') "
					+ "and erase_time is null ";
			pstmt = sd.prepareStatement(sql);
			
			String sqlFix = "update linked_files_old set erase_time = now() where id = ?";
			pstmtFix = sd.prepareStatement(sqlFix);

			/*
			 * Delete the files that have expired
			 */
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				int id = rs.getInt("id");
				String filePath = rs.getString("file");
				String logicalDelDate = rs.getString("deleted_time");
				
				File f = new File(filePath);
				if(f.exists()) {
					log.fine("Delete linked CSV file: " + f.getAbsolutePath() + " logical delete date was " + logicalDelDate);
					f.delete();
				}
				pstmtFix.setInt(1,  id);
				pstmtFix.executeUpdate();
			}
			
			/*
			 * Erase record of files older than 7 days
			 * The last 7 days can be kept for performance analysis
			 */
			String sqlDel = "delete from linked_files_old where erase_time < (now() - interval '7 days')";
			pstmtDel = sd.prepareStatement(sqlDel);
			pstmtDel.executeUpdate();

		} catch (Exception e) {
			e.printStackTrace();
		} finally {			
			try {if (pstmt != null) {pstmt.close();}} catch (SQLException e) {}	
			try {if (pstmtFix != null) {pstmtFix.close();}} catch (SQLException e) {}
			try {if (pstmtDel != null) {pstmtDel.close();}} catch (SQLException e) {}
		}
	}

	/*
	 * This can happen sometimes after a bad upgrade
	 * Needs to be initiated from a management console
	 */
	private void restoreMissingImages(Connection sd, Connection cResults, ResourceBundle localisation, String basePath) {

		PreparedStatement pstmt = null;

		if(mediaCheckDone) {
			return;
		}
		mediaCheckDone = true;
		
		log.fine("############## Restore missing images start");
		
		try {
			
			String sql = "select ue_id, db_reason, s_id, file_path, instanceid from upload_event "
					+ "where db_status = 'success' "
					//+ "and processed_time > '2024-06-17 22:42:13.476596+00' "
					+ "and (ue_id = '29087833') "	
					+ "order by ue_id asc";
			pstmt = sd.prepareStatement(sql);
			
			ResultSet rs = pstmt.executeQuery();
			while (rs.next()) {
				UploadEvent ue = new UploadEvent();
				ue.setId(rs.getInt("ue_id"));
				ue.setSurveyId(rs.getInt("s_id"));
				ue.setFilePath(rs.getString("file_path"));
				ue.setInstanceId(rs.getString("instanceid"));
				
				// Get the organisation locales
				int oId = GeneralUtilityMethods.getOrganisationIdForSurvey(dbc.sd, ue.getSurveyId());
				Organisation organisation = GeneralUtilityMethods.getOrganisation(dbc.sd, oId);
				if(organisation == null) {
					log.fine("######### Deleted survey ignore" );
					continue;
				}
				Locale orgLocale = new Locale(organisation.locale);
				ResourceBundle orgLocalisation;
				try {
					orgLocalisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", orgLocale);
				} catch(Exception e) {
					orgLocalisation = ResourceBundle.getBundle("src.org.smap.sdal.resources.SmapResources", orgLocale);
				}
				
				String uploadFile = ue.getFilePath();
				InputStream is = null;
				InputStream is3 = null;
				
				try {
					// Get the submitted results as an XML document
					try {
						is = new FileInputStream(uploadFile);
					} catch (FileNotFoundException e) {
						// Possibly we are re-trying an upload and the XML file has been archived to S3
						// Retrieve the file and try again
						File f = new File(uploadFile);
						FileUtils.forceMkdir(f.getParentFile());
						S3AttachmentUpload.get(basePath, uploadFile);
						is = new FileInputStream(uploadFile);
					}

					// Convert the file into a survey instance object
					SurveyInstance instance = new SurveyInstance(is);
					
					String templateName = instance.getTemplateName();
					SurveyTemplate template = new SurveyTemplate(orgLocalisation);

					SurveyManager sm = new SurveyManager(localisation, "UTC");
					Survey sdalSurvey = sm.getSurveyId(dbc.sd, templateName);	// Get the survey from the templateName / ident

					template.readDatabase(dbc.sd, dbc.results, templateName, false);					
					template.extendInstance(dbc.sd, instance, true, sdalSurvey);	// Extend the instance with information from the template
					
					is3 = new FileInputStream(uploadFile);
					
					mediaCheck(log, sd, cResults, basePath, uploadFile, ue.getId(),instance, is3, ue.getFilePath(), ue.getId(), 
							sdalSurvey,
							ue.getInstanceId());
					
				} catch (Exception e) {

					e.printStackTrace();

				} finally {

					try {
						if(is != null) {is.close();}						
						if(is3 != null) {is3.close();}
						
					} catch (Exception e) {

					}
				}
			}
			
			log.fine("############## Restore missing images end ##############");
			
		} catch (Exception e) {
			e.printStackTrace();
		} finally {			
			try {if (pstmt != null) {pstmt.close();}} catch (SQLException e) {}		
		}
	}
	
	/*
	 * Process a survey where potentially there are media issues
	 */
	private void mediaCheck(Logger log, Connection sd, Connection cResults, 
			String basePath,
			String uploadFile,
			int ueId,
			SurveyInstance instance, 
			InputStream is, String filePath, int ue_id, Survey survey,
			String instanceid) {


		try {
			IE element = instance.getTopElement();

			if (element.getType() != null && (element.getType().equals("form"))) {
				
				mediaCheckForm(cResults, basePath, uploadFile, ueId, 
						element.getTableName(), instanceid, element.getQuestions(),
						survey.getIdent());
				
			}
		} catch (Exception e) {
			log.log(Level.SEVERE, e.getMessage(), e);
		}
			
	}
	
	private void mediaCheckForm(Connection cResults, 
			String basePath,
			String uploadFile,
			int ueId,
			String tableName, String instanceid, List<IE> columns,
			String sIdent) {
		
		for(IE col : columns) {
			String qType = col.getQType();
			String value = col.getValue();	
			String colName = col.getColumnName();
			
			if (col.getType() != null && (col.getType().equals("form"))) {
				//mediaCheckForm(col.getQuestions());  TODO sub forms
			} else if(GeneralUtilityMethods.isAttachmentType(qType)) {
						
				if(value != null) {
					log.fine("############## Upload Event: " + ueId);
					log.fine("############## Upload file for media recovery: " + uploadFile);
					log.fine("################ Processing media. Value: " + value);
					
					/*
					 * Check if database value points to a valid file
					 */
					String sql = "select " + colName + " from " + tableName +
							" where instanceid = ?";
					PreparedStatement pstmt = null;
					
					String sql2 = "update " + tableName + " set " + colName +
							" = ? where instanceid = ?";
					PreparedStatement pstmt2 = null;
					
					try {
						pstmt = cResults.prepareStatement(sql);
						pstmt.setString(1, instanceid);
						
						log.fine(pstmt.toString());
						ResultSet rs = pstmt.executeQuery();
						if(rs.next()) {
							String dbValue = rs.getString(1);
							if(dbValue != null) {
								log.fine("################ DB value is: " + dbValue);
								
								/*
								 * Check file
								 */
								String path = basePath + "/" + dbValue;
								File f = new File(path);
								
								// Check to see if the file exists in S3
								boolean exists = S3AttachmentUpload.exists(basePath, path);
								if(!exists) {
									log.fine("################ %%%%%%%%%%%%%% ");
									log.fine("################ %%%%%%%%%%%%%% " + dbValue + " does not exist in bucket ");	
									log.fine("################ %%%%%%%%%%%%%% File does not exist upload appropriate attachment");
									log.fine("################ %%%%%%%%%%%%%% instanceId: " + instanceid);
									log.fine("################ %%%%%%%%%%%%%% Submitted value: " + value);	
									log.fine("############## %%%%%%%%%%%%%% XML file: " + uploadFile);
									log.fine("################ %%%%%%%%%%%%%% File Path: " + f.getAbsolutePath());
									
									int idx = uploadFile.lastIndexOf("/");
									String submittedImagePath = uploadFile.substring(0, idx) + "/" + value;
									File sFile = new File(submittedImagePath);
									log.fine("################ %%%%%%%%%%%%%% Submitted File Path: " + sFile.getAbsolutePath());
									
									if(f.exists() || sFile.exists()) {
										log.fine("################ %%%%%%%%%%%%%% Submitted File Exists");
										
										// Copy the uploaded file to attachments folder
										if(!f.exists()) {
											FileUtils.copyFile(sFile, f);
											log.fine("################ %%%%%%%%%%%%%% File copied from submissions directory");
										}
										log.fine("################ %%%%%%%%%%%%%% ^^^^^^^^^^^  Sending local file " + f.getAbsolutePath() + " to bucket ");
										//S3AttachmentUpload.put(basePath, f.getAbsolutePath());
										
									} else {
										log.fine("################ %%%%%%%%%%%%%% Submitted File Does not Exist skipping");
									}
									
									
									//String newValue = value.substring(4);
									//pstmt2 = cResults.prepareStatement(sql2);
									//pstmt2.setString(1, newValue);
									//pstmt2.setString(2, instanceid);
									
									//log.fine("############### %%%%%%%%%%%%%% " + pstmt2.toString());
									//pstmt2.executeUpdate();
								} else {
									log.fine("################ File exists Skipping");
								}
							}
							
						}
					} catch (Exception e) {
						log.log(Level.SEVERE, e.getMessage(), e);
					} finally {
						if(pstmt != null) {try {pstmt.close();}catch (Exception e) {}}
						if(pstmt2 != null) {try {pstmt2.close();}catch (Exception e) {}}
					}
				}
			}
		}
	}
	
	/*
	 * Apply Reminder notifications (multi-server safe with row locking)
	 * Triggered by a time period
	 */
	private void applyReminderNotifications(Connection sd, Connection cResults, String basePath, String serverName) {

		// SQL to get one notification needing a reminder with lock on assignment
		String sql = "select "
				+ "t.id as t_id, "
				+ "n.id as f_id, "
				+ "a.id as a_id, "
				+ "t.survey_ident, "
				+ "t.update_id,"
				+ "t.p_id,"
				+ "n.target,"
				+ "n.remote_user,"
				+ "n.notify_details,"
				+ "n.remote_password,"
				+ "n.s_id as source_s_id "
				+ "from tasks t, assignments a, forward n "
				+ "where t.tg_id = n.tg_id "
				+ "and t.id = a.task_id "
				+ "and n.enabled "
				+ "and n.trigger = 'task_reminder' "
				+ "and a.status = 'accepted' "
				+ "and t.schedule_at < now() - cast(n.period as interval) "
				+ "and a.id not in (select a_id from reminder where n_id = n.id) "
				+ "order by a.id asc "
				+ "for update of a skip locked "
				+ "limit 1";
		PreparedStatement pstmt = null;

		// SQL to record a reminder being sent
		String sqlSent = "insert into reminder (n_id, a_id, reminder_date) values (?, ?, now())";
		PreparedStatement pstmtSent = null;

		try {

			pstmt = sd.prepareStatement(sql);
			pstmtSent = sd.prepareStatement(sqlSent);

			Gson gson=  new GsonBuilder().disableHtmlEscaping().setDateFormat("yyyy-MM-dd").create();
			HashMap<Integer, ResourceBundle> locMap = new HashMap<> ();

			sd.setAutoCommit(false);
			int idx = 0;
			while (true) {
				ResultSet rs = pstmt.executeQuery();
				if (!rs.next()) {
					sd.commit();
					break;  // No more pending reminders
				}

				if(idx++ == 0) {
					log.fine("\n-------------");
				}
				int tId = rs.getInt(1);
				int nId = rs.getInt(2);
				int aId = rs.getInt(3);
				//String surveyIdent = rs.getString(4);
				String instanceId = rs.getString(5);
				int pId = rs.getInt(6);
				String target = rs.getString(7);
				String remoteUser = rs.getString(8);
				String notifyDetailsString = rs.getString(9);
				String remotePassword = rs.getString(10);
				int sourceSurveyId = rs.getInt(11);
				NotifyDetails nd = new Gson().fromJson(notifyDetailsString, NotifyDetails.class);

				int oId = GeneralUtilityMethods.getOrganisationIdForNotification(sd, nId);
				String sourceSurveyIdent = GeneralUtilityMethods.getSurveyIdent(sd, sourceSurveyId);

				// Send the reminder
				SubmissionMessage subMgr = new SubmissionMessage(
						null,
						"reminder title",	// todo
						tId,
						pId,
						sourceSurveyIdent,
						null,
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
						remoteUser,
						"https",
						nd.callback_url,
						remoteUser,
						remotePassword,
						0,
						null,
						nd.assign_question,
						null,					// Report Period
						0,						// report id
						null,					// SMS Conversation from number
						null,					// Message Channel
						null					// SMS timestamp
						);

				ResourceBundle localisation = locMap.get(oId);
				if(localisation == null) {
					Organisation organisation = GeneralUtilityMethods.getOrganisation(sd, oId);
					Locale orgLocale = new Locale(organisation.locale);
					try {
						localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", orgLocale);
					} catch(Exception e) {
						localisation = ResourceBundle.getBundle("src.org.smap.sdal.resources.SmapResources", orgLocale);
					}
					locMap.put(oId, localisation);
				}
				MessagingManager mm = new MessagingManager(localisation);
				subMgr.notificationId = nId;
				mm.createMessage(sd, oId, "reminder", "", gson.toJson(subMgr));

				// record the sending of the notification
				pstmtSent.setInt(1, nId);
				pstmtSent.setInt(2, aId);
				pstmtSent.executeUpdate();

				// Write to the log
				String logMessage = "Reminder sent for: " + nId;
				if(localisation != null) {
					logMessage = localisation.getString("lm_reminder");
					logMessage = logMessage.replaceAll("%s1", GeneralUtilityMethods.getNotificationName(sd, nId));
				}
				lm.writeLogOrganisation(sd, oId, "subscriber", LogManager.REMINDER, logMessage, 0);

				sd.commit();  // Release lock, process next
			}


		} catch (Exception e) {
			e.printStackTrace();
			try { sd.rollback(); } catch (SQLException ex) {}
		} finally {
			try { sd.setAutoCommit(true); } catch (SQLException e) {}
			try {if (pstmt != null) {pstmt.close();}} catch (SQLException e) {}
			try {if (pstmtSent != null) {pstmtSent.close();}} catch (SQLException e) {}

		}
	}
	
	/*
	 * Apply Reminder notifications
	 * Set up on cases
	 */
	private void applyCaseManagementReminders(Connection sd, Connection cResults, String basePath, String serverName) {

		String tz = null;
		
		/*
		 * SQL to get the alerts
		 */
		String sql = "select distinct a.id as a_id, a.group_survey_ident, a.name, a.period, a.filter,"
				+ "a.since, a.unassigned, "
				+ "f.table_name "
				+ "from cms_alert a, survey s, form f "
				+ "where f.s_id = s.s_id "
				+ "and f.parentform = 0 "
				+ "and s.group_survey_ident = a.group_survey_ident "
				+ "and not s.deleted";	
		
		PreparedStatement pstmt = null;	
		
		/*
		 * Get the notifications associated with an alert
		 */
		String sqlNotifications = "select name as notification_name,"
				+ "id,"
				+ "target,"
				+ "remote_user,"
				+ "notify_details, "
				+ "p_id "
				+ "from forward "
				+ "where trigger = 'cm_alert' "
				+ "and enabled "
				+ "and alert_id = ? ";
		PreparedStatement pstmtNotifications = null;
		
		String sqlSettings = "select settings from cms_setting "
				+ "where group_survey_ident = ? "
				+ "and settings is not null";
		PreparedStatement pstmtSettings = null;
		
		PreparedStatement pstmtMatches = null;
		PreparedStatement pstmtCaseUpdated = null;

		Gson gson =  new GsonBuilder().disableHtmlEscaping().setDateFormat("yyyy-MM-dd").create();
		HashMap<String, CaseManagementSettings> settingsCache = new HashMap<>();
		HashMap<Integer, ResourceBundle> locMap = new HashMap<> ();
		
		// SQL to record an alert being triggered (multi-server safe with ON CONFLICT)
		// Requires unique constraint: CREATE UNIQUE INDEX IF NOT EXISTS case_alert_triggered_unique ON case_alert_triggered(a_id, table_name, thread);
		String sqlTriggered = "insert into case_alert_triggered (a_id, table_name, thread, final_status, alert_sent) "
				+ "values (?, ?, ?, ?, now()) "
				+ "on conflict (a_id, table_name, thread) do nothing";
		PreparedStatement pstmtTriggered = null;

		// An alert timed from the last activity fires again once there has been activity since it last fired
		// The where clause stops a second server firing it again for the same quiet spell
		String sqlRearm = "insert into case_alert_triggered (a_id, table_name, thread, final_status, alert_sent) "
				+ "values (?, ?, ?, ?, now()) "
				+ "on conflict (a_id, table_name, thread) do update set alert_sent = now(), final_status = excluded.final_status "
				+ "where case_alert_triggered.alert_sent < ?";
		PreparedStatement pstmtRearm = null;

		// The last activity recorded in each case's history
		String sqlActivity = "select key, max(event_time) from record_event "
				+ "where table_name = ? and key = any(?) and event = any(?) "
				+ "group by key";
		PreparedStatement pstmtActivity = null;
		
		try {
			
			pstmtSettings = sd.prepareStatement(sqlSettings);
			pstmtTriggered = cResults.prepareStatement(sqlTriggered);
			pstmtRearm = cResults.prepareStatement(sqlRearm);
			pstmtActivity = sd.prepareStatement(sqlActivity);
			pstmtNotifications = sd.prepareStatement(sqlNotifications);
			
			// 1. Get case management alerts 
			pstmt = sd.prepareStatement(sql);
			//log.fine("Cm alerts: " + pstmt.toString());
			ResultSet rs = pstmt.executeQuery();
			
			while(rs.next()) {
				
				int aId = rs.getInt("a_id");
				String alertName = rs.getString("name");
				String groupSurveyIdent = rs.getString("group_survey_ident");
				String table = rs.getString("table_name");
				String period = rs.getString("period");	
				String filter = rs.getString("filter");
				boolean fromActivity = CaseManagementAlert.SINCE_ACTIVITY.equals(rs.getString("since"));
				boolean unassignedOnly = rs.getBoolean("unassigned");
				int oId = GeneralUtilityMethods.getOrganisationIdForGroupSurveyIdent(sd, groupSurveyIdent);
				
				if(!isValidPeriod(period)) {
					log.fine("Error: ++++++ : Invalid Period: " + period);
					continue;
				}
				if(GeneralUtilityMethods.tableExists(cResults, table)) {
					
					ResourceBundle localisation = locMap.get(oId);
					if(localisation == null) {
						Organisation organisation = GeneralUtilityMethods.getOrganisation(sd, oId);
						Locale orgLocale = new Locale(organisation.locale);
						try {
							localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", orgLocale);
						} catch(Exception e) {
							localisation = ResourceBundle.getBundle("src.org.smap.sdal.resources.SmapResources", orgLocale);
						}
						locMap.put(oId, localisation);
					}
					
					/*
					 * Get the case management settings for this case (group survey)
					 */
					CaseManagementSettings settings = settingsCache.get(groupSurveyIdent);
					if(settings == null) {
						pstmtSettings.setString(1,groupSurveyIdent);
						//log.fine("CMS Settings: " + pstmtSettings.toString());
						ResultSet srs = pstmtSettings.executeQuery();
						if(srs.next()) {
							settings = gson.fromJson(srs.getString("settings"), CaseManagementSettings.class);
							settingsCache.put(groupSurveyIdent, settings);
						}						
					}
					if(settings != null && settings.hasClosedStatus() &&
							GeneralUtilityMethods.hasColumn(cResults, table, settings.statusQuestion)) {

						// A reopened case is timed from when it reopened
						String since = GeneralUtilityMethods.hasColumn(cResults, table, "_case_reopened")
								? "coalesce(_case_reopened, _thread_created)" : "_thread_created";
						
						/*
						 * Find records in the case that match this alert
						 * An alert timed from the last activity looks first at the last submission, then at the case's history
						 */
						StringBuilder sqlMatch = new StringBuilder("select t.prikey, t.instanceid, t._thread, t._upload_time, now() - ?::interval as cutoff, ")
							.append("(select cat.alert_sent from case_alert_triggered cat where cat.table_name = ? and cat.a_id = ? and cat.thread = t._thread) as alert_sent ")
							.append("from ").append(table).append(" t");
						sqlMatch.append(" where not t._bad and (")
							.append(settings.statusQuestion)
							.append(" is null or ")
							.append("not (cast (").append(settings.statusQuestion).append(" as text)").append(" = any(?)) ) ");
						if(fromActivity) {
							sqlMatch.append("and t._upload_time < now() - ?::interval ")
								.append("and coalesce((select cat.alert_sent from case_alert_triggered cat where cat.table_name = ? and cat.a_id = ? and cat.thread = t._thread), '-infinity') < now() - ?::interval ");
						} else {
							sqlMatch.append("and t._thread not in (select thread from case_alert_triggered where table_name = ? and a_id = ?) ")
								.append("and ").append(since).append(" < now() - ?::interval ");
						}
						if(unassignedOnly) {
							if(GeneralUtilityMethods.hasColumn(cResults, table, "_assigned")) {
								sqlMatch.append("and (t._assigned is null or t._assigned = '') ");
							}
						}
						
						/*
						 * Add context filter
						 */
						SqlFrag filterFrag = null;
						if(filter != null && filter.length() > 0) {			
							filterFrag = new SqlFrag(GeneralUtilityMethods.getColumnMap(sd, groupSurveyIdent));
							filterFrag.addSqlFragment(filter, false, localisation, 0);
						}
						if(filterFrag != null) {
							sqlMatch.append(" and (").append(filterFrag.sql).append(")");
						}
						
						pstmtMatches = cResults.prepareStatement(sqlMatch.toString());
						int idx = 1;
						pstmtMatches.setString(idx++, period);
						pstmtMatches.setString(idx++, table);
						pstmtMatches.setInt(idx++, aId);
						pstmtMatches.setArray(idx++, cResults.createArrayOf("text", settings.getClosedStatuses().toArray()));
						if(fromActivity) {
							pstmtMatches.setString(idx++, period);
							pstmtMatches.setString(idx++, table);
							pstmtMatches.setInt(idx++, aId);
							pstmtMatches.setString(idx++, period);
						} else {
							pstmtMatches.setString(idx++, table);
							pstmtMatches.setInt(idx++, aId);
							pstmtMatches.setString(idx++, period);
						}
						
						if(filterFrag != null) {
							idx = GeneralUtilityMethods.setFragParams(pstmtMatches, filterFrag, idx, tz);
						}
						
						try {
							ResultSet mrs = null;
							try {
								mrs = pstmtMatches.executeQuery();
							} catch(Exception e) {
								log.fine("Error in search for case reminder for survey: "+ groupSurveyIdent + " check the alerts for this survey to find the error " + pstmtMatches.toString());
								throw e;
							}
							
							ArrayList<AlertMatch> matches = new ArrayList<>();
							while(mrs.next()) {
								matches.add(new AlertMatch(mrs.getInt("prikey"), mrs.getString("instanceid"), mrs.getString("_thread"),
										mrs.getTimestamp("_upload_time"), mrs.getTimestamp("cutoff"), mrs.getTimestamp("alert_sent")));
							}
							if(fromActivity) {
								matches = quietCases(pstmtActivity, table, matches);
							}

							for(AlertMatch m : matches) {
								
								int prikey = m.prikey;						
								String instanceid = m.instanceid;
								String thread = m.thread;
								
								// Try to record the alert - ON CONFLICT ensures only one server processes it
								PreparedStatement pstmtRecord = fromActivity ? pstmtRearm : pstmtTriggered;
								pstmtRecord.setInt(1, aId);
								pstmtRecord.setString(2, table);
								pstmtRecord.setString(3, thread);
								pstmtRecord.setString(4, String.join(",", settings.getClosedStatuses()));
								if(fromActivity) {
									pstmtRecord.setTimestamp(5, m.lastActivity);
								}

								int insertCount = pstmtRecord.executeUpdate();
								if (insertCount == 0) {
									// Another server already processed this alert, skip
									continue;
								}

								/*
								 * Record the triggering of the alert in the case history, once
								 */
								String details = localisation.getString(NotificationManager.TOPIC_CM_ALERT);
								details = details.replace("%s1", alertName);
								RecordEventManager rem = new RecordEventManager();
								rem.writeEvent(
										sd, 
										cResults, 
										RecordEventManager.ALERT, 
										"success",
										null, 
										table, 
										instanceid, 
										null,				// Change object
										null,				// Task Object
										null,				// Inbound message object
										null,				// Notification object
										details, 
										0,					// sId (don't care legacy)
										groupSurveyIdent,
										0,					// Don't need task id if we have an assignment id
										0					// Assignment id
										);

								// Update the case so that the alert status can be charted
								StringBuilder sqlUpdate = new StringBuilder("update ")
										.append(table)
										.append(" set _alert = ? where prikey = ?");

								pstmtCaseUpdated = cResults.prepareStatement(sqlUpdate.toString());
								pstmtCaseUpdated.setString(1, alertName);
								pstmtCaseUpdated.setInt(2, prikey);
								pstmtCaseUpdated.executeUpdate();

								/*
								 * Process notifications associated with this alert
								 */
								pstmtNotifications.setInt(1, aId);
								log.fine("Notifications to be triggered: " + pstmtNotifications.toString());

								ResultSet notrs = pstmtNotifications.executeQuery();

								while(notrs.next()) {

									int nId = notrs.getInt("id");
									String notificationName = notrs.getString("notification_name");
									String notifyDetailsString = notrs.getString("notify_details");
									NotifyDetails nd = new Gson().fromJson(notifyDetailsString, NotifyDetails.class);
									String target = notrs.getString("target");
									String user = notrs.getString("remote_user");
									int pId  = notrs.getInt("p_id");

									SubmissionMessage subMgr = new SubmissionMessage(
											null,
											"Case Management",		// TODO title
											0,
											pId,
											groupSurveyIdent,
											null,
											instanceid,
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
											user,
											"https",
											nd.callback_url,
											user,
											null,
											0,
											nd.survey_case,
											nd.assign_question,
											null,					// Report Period
											0,						// report id
											null,					// SMS Conversation from number
											null,					// Message Channel
											null);					// SMS timestamp

									MessagingManager mm = new MessagingManager(localisation);
									subMgr.notificationId = nId;
									mm.createMessage(sd, oId, NotificationManager.TOPIC_CM_ALERT, "", gson.toJson(subMgr));

									// Write to the log
									String logMessage = "Notification triggered by alert id " + aId + " for notification: " + nId;
									if(localisation != null) {
										logMessage = localisation.getString(NotificationManager.TOPIC_CM_ALERT);
										logMessage = logMessage.replaceAll("%s1", alertName);
										logMessage = logMessage.replaceAll("%s2", notificationName);
									}
									lm.writeLogOrganisation(sd, oId, "subscriber", LogManager.REMINDER, logMessage, 0);
								}
	
							}
						} catch (Exception e) {
							int sId = GeneralUtilityMethods.getSurveyId(sd, groupSurveyIdent);
							String msg = e.getMessage();
							if(msg == null) {
								msg = "";
							}
							if(!duplicateLogEntry(sId + "alert" + LogManager.CASE_MANAGEMENT + msg)) {
								lm.writeLogRef(sd, sId, "alert", LogManager.CASE_MANAGEMENT, msg, 0, serverName, null, LogManager.REF_ALERT + aId);
							}
							log.log(Level.SEVERE, e.getMessage(), e);
						}
					 
					} else {
						//log.fine("cm: no status settings");
					}
				}
			}
			

		} catch (Exception e) {
			e.printStackTrace();
		} finally {

			try {if (pstmt != null) {pstmt.close();}} catch (SQLException e) {}
			try {if (pstmtTriggered != null) {pstmtTriggered.close();}} catch (SQLException e) {}
			try {if (pstmtRearm != null) {pstmtRearm.close();}} catch (SQLException e) {}
			try {if (pstmtActivity != null) {pstmtActivity.close();}} catch (SQLException e) {}
			try {if (pstmtSettings != null) {pstmtSettings.close();}} catch (SQLException e) {}
			try {if (pstmtMatches != null) {pstmtMatches.close();}} catch (SQLException e) {}
			try {if (pstmtNotifications != null) {pstmtNotifications.close();}} catch (SQLException e) {}
			try {if (pstmtCaseUpdated != null) {pstmtCaseUpdated.close();}} catch (SQLException e) {}
		}
	}
	
	/*
	 * A case found by an alert's query
	 */
	private static class AlertMatch {
		int prikey;
		String instanceid;
		String thread;
		java.sql.Timestamp lastActivity;	// The last submission, then the later of that and the case's history
		java.sql.Timestamp cutoff;			// Activity after this is too recent for the alert
		java.sql.Timestamp alertSent;		// When the alert last fired on the case, null if never

		AlertMatch(int prikey, String instanceid, String thread, java.sql.Timestamp uploaded,
				java.sql.Timestamp cutoff, java.sql.Timestamp alertSent) {
			this.prikey = prikey;
			this.instanceid = instanceid;
			this.thread = thread;
			this.lastActivity = uploaded;
			this.cutoff = cutoff;
			this.alertSent = alertSent;
		}
	}

	/*
	 * The cases with no activity since the cutoff, that the alert has not already fired on since their last activity
	 */
	private ArrayList<AlertMatch> quietCases(PreparedStatement pstmtActivity, String table,
			ArrayList<AlertMatch> matches) throws SQLException {
		ArrayList<AlertMatch> quiet = new ArrayList<>();
		if(matches.isEmpty()) {
			return quiet;
		}
		HashMap<String, AlertMatch> byThread = new HashMap<>();
		for(AlertMatch m : matches) {
			if(m.thread != null) {
				byThread.put(m.thread, m);
			}
		}
		pstmtActivity.setString(1, table);
		pstmtActivity.setArray(2, pstmtActivity.getConnection().createArrayOf("text", byThread.keySet().toArray()));
		pstmtActivity.setArray(3, pstmtActivity.getConnection().createArrayOf("text", RecordEventManager.ACTIVITY_EVENTS));
		try (ResultSet rs = pstmtActivity.executeQuery()) {
			while(rs.next()) {
				AlertMatch m = byThread.get(rs.getString(1));
				java.sql.Timestamp t = rs.getTimestamp(2);
				if(m != null && t != null && (m.lastActivity == null || t.after(m.lastActivity))) {
					m.lastActivity = t;
				}
			}
		}
		for(AlertMatch m : byThread.values()) {
			if(m.lastActivity == null || m.cutoff == null || !m.lastActivity.before(m.cutoff)) {
				continue;		// Active within the period
			}
			if(m.alertSent != null && !m.alertSent.before(m.lastActivity)) {
				continue;		// Already fired for this quiet spell
			}
			quiet.add(m);
		}
		return quiet;
	}

	/*
	 * Apply notifications resulting from a server calculate change
	 */
	private void applyServerCalculateNotifications(Connection sd, Connection cResults, String basePath, String serverName) {

		String tz = null;
		
		PreparedStatement pstmtMatches = null;
		
		/*
		 * Get the notifications associated with a server calculate change
		 */
		String sqlNotifications = "select n.name as notification_name,"
				+ "n.update_question as calculate_question,"
				+ "n.update_value as calculate_value,"
				+ "n.id,"
				+ "n.s_id,"
				+ "n.target,"
				+ "n.remote_user,"
				+ "notify_details, "
				+ "n.p_id,"
				+ "n.filter,"
				+ "f.table_name,"
				+ "q.server_calculate,"
				+ "n.updated "
				+ "from forward n, form f, question q "
				+ "where n.trigger = 'server_calc' "
				+ "and n.enabled "
				+ "and n.s_id = f.s_id "
				+ "and f.f_id = q.f_id "
				+ "and q.qname = n.update_question "
				+ "and q.qtype = 'server_calculate' ";
		PreparedStatement pstmtNotifications = null;

		Gson gson =  new GsonBuilder().disableHtmlEscaping().setDateFormat("yyyy-MM-dd").create();
		HashMap<Integer, ResourceBundle> locMap = new HashMap<> ();

		// SQL to record an alert being triggered (multi-server safe with ON CONFLICT)
		// Requires unique constraint: CREATE UNIQUE INDEX IF NOT EXISTS server_calc_triggered_unique ON server_calc_triggered(n_id, table_name, question_name, value, thread);
		String sqlTriggered = "insert into server_calc_triggered "
				+ "(n_id, table_name, question_name, value, thread, updated_value, notification_sent) "
				+ "values (?, ?, ?, ?, ?, ?, now()) "
				+ "on conflict (n_id, table_name, question_name, value, thread) do nothing";
		PreparedStatement pstmtTriggered = null;
	
		String sqlUpdateNot = "update forward set updated = false where id = ?";
		PreparedStatement pstmtUpdateNot = null;
		
		int sId = 0;
		String notificationName = null;
		int currentNId = 0;			// The notification being processed, for the log if it fails
		
		try {
			pstmtTriggered = cResults.prepareStatement(sqlTriggered);
			pstmtUpdateNot = sd.prepareStatement(sqlUpdateNot);
			pstmtNotifications = sd.prepareStatement(sqlNotifications);
			//log.fine("Server Calculate Notifications to be triggered: " + pstmtNotifications.toString());

			ResultSet notrs = pstmtNotifications.executeQuery();

			while(notrs.next()) {
				
				int nId = notrs.getInt("id");
				currentNId = nId;
				sId = notrs.getInt("s_id");
				notificationName = notrs.getString("notification_name");
				String notifyDetailsString = notrs.getString("notify_details");
				NotifyDetails nd = new Gson().fromJson(notifyDetailsString, NotifyDetails.class);
				String target = notrs.getString("target");
				String user = notrs.getString("remote_user");
				int pId  = notrs.getInt("p_id");
				String table = notrs.getString("table_name");
				String calculateQuestion = notrs.getString("calculate_question");
				String calculateValue = notrs.getString("calculate_value");
				String filter = notrs.getString("filter");
				String serverCalculate = notrs.getString("server_calculate");	
				boolean updated = notrs.getBoolean("updated");
				
				int oId = GeneralUtilityMethods.getOrganisationIdForSurvey(sd, sId);
				
				//log.fine("xxxxxxxxxxxxx server calculate notification for " + notificationName + " on table " + table);
				
				ResourceBundle localisation = locMap.get(oId);
				if(localisation == null) {
					Organisation organisation = GeneralUtilityMethods.getOrganisation(sd, oId);
					Locale orgLocale = new Locale(organisation.locale);
					try {
						localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", orgLocale);
					} catch(Exception e) {
						localisation = ResourceBundle.getBundle("src.org.smap.sdal.resources.SmapResources", orgLocale);
					}
					locMap.put(oId, localisation);
				}
				
				String surveyIdent = GeneralUtilityMethods.getSurveyIdent(sd, sId);
				
				SqlFrag calculationFrag = null;
				HashMap<String, String> columnMap = null;
				if(serverCalculate != null && GeneralUtilityMethods.tableExists(cResults, table)) {
					ServerCalculation sc = gson.fromJson(serverCalculate, ServerCalculation.class);
					columnMap = GeneralUtilityMethods.getColumnMap(sd, sId);
					calculationFrag = new SqlFrag(columnMap);
					sc.populateSql(calculationFrag, localisation);
						
					/*
					 * Find records that match this server calculation
					 */
					StringBuilder sqlMatch = new StringBuilder("select prikey, instanceid, _thread from "); 
					sqlMatch.append(table); 
					sqlMatch.append(" where not _bad and cast(")
						.append(calculationFrag.sql)
						.append(" as text) = ? ")
						.append("and  _thread not in "
								+ "(select thread from server_calc_triggered "
								+ "where table_name = ? "
								+ "and question_name = ? "
								+ "and value = ?) ");	
					
					/*
					 * Add context filter
					 */
					SqlFrag filterFrag = null;
					if(filter != null && filter.length() > 0) {			
						filterFrag = new SqlFrag(columnMap != null ? columnMap : GeneralUtilityMethods.getColumnMap(sd, sId));
						filterFrag.addSqlFragment(filter, false, localisation, 0);
					}
					if(filterFrag != null) {
						sqlMatch.append(" and (").append(filterFrag.sql).append(")");
					}
					
					pstmtMatches = cResults.prepareStatement(sqlMatch.toString());
					int idx = 1;
					if(calculationFrag != null) {
						idx = GeneralUtilityMethods.setFragParams(pstmtMatches, calculationFrag, idx, tz);
					}
					pstmtMatches.setString(idx++, calculateValue);
					pstmtMatches.setString(idx++, table);
					pstmtMatches.setString(idx++, calculateQuestion);	
					pstmtMatches.setString(idx++, calculateValue);	
					
					if(filterFrag != null) {
						idx = GeneralUtilityMethods.setFragParams(pstmtMatches, filterFrag, idx, tz);
					}
					
					log.fine(pstmtMatches.toString());
					ResultSet rs = pstmtMatches.executeQuery();
					while (rs.next()) {
						String instanceid = rs.getString("instanceid");		// TODO - get these in a loop checking the server calculations in a survey
						String thread = rs.getString("_thread");
						log.fine("Server Calculation Triggered for Instance: " + instanceid + " in table " + table);

						// Try to record the trigger - ON CONFLICT ensures only one server processes it
						pstmtTriggered.setInt(1, nId);
						pstmtTriggered.setString(2, table);
						pstmtTriggered.setString(3, calculateQuestion);
						pstmtTriggered.setString(4, calculateValue);
						pstmtTriggered.setString(5, thread);
						pstmtTriggered.setBoolean(6, updated);

						int insertCount = pstmtTriggered.executeUpdate();
						if (insertCount == 0) {
							// Another server already processed this, skip
							continue;
						}

						/*
						 * Only send the notification if this is a new change that happened after the notification was
						 * created or updated
						 */
						if(!updated) {
							SubmissionMessage subMgr = new SubmissionMessage(
									notificationName,
									"Server Calculation",
									0,
									pId,
									surveyIdent,
									null,
									instanceid,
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
									user,
									"https",
									nd.callback_url,
									user,
									null,
									0,
									nd.survey_case,
									nd.assign_question,
									null,					// Report Period
									0,						// report id
									null,					// SMS Conversation from number
									null,					// Message Channel
									null);					// SMS Timestamp

							MessagingManager mm = new MessagingManager(localisation);
							subMgr.notificationId = nId;
							mm.createMessage(sd, oId, NotificationManager.TOPIC_SERVER_CALC, "", gson.toJson(subMgr));
						} else {
							log.fine("Message not send as the notification has been newly created ");
						}

						// Write to the log
						String logMessage = "Notification triggered by server calculation for notification: " + notificationName;
						if(localisation != null) {
							logMessage = localisation.getString(NotificationManager.TOPIC_SERVER_CALC);
							logMessage = logMessage.replaceAll("%s1", notificationName);
						}
						lm.writeLogOrganisation(sd, oId, "subscriber", LogManager.REMINDER, logMessage, 0);
					}
				} else {
					log.fine("Error: Server calculation is null or data table has not been created: " + notificationName);
				}
				
				/*
				 * Mark the notification as not updated so that events can be sent
				 */
				if(updated) {
					pstmtUpdateNot.setInt(1, nId);
					pstmtUpdateNot.executeUpdate();
				}
			}

		} catch (Exception e) {
			String msg = e.getMessage();
			if(msg == null) {
				msg = "";
			}
			msg += " - " + notificationName;
			if(!duplicateLogEntry(sId + "notification" + LogManager.NOTIFICATION_ERROR + msg)) {
				lm.writeLogRef(sd, sId, "notification", LogManager.NOTIFICATION_ERROR, msg, 0, serverName, null,
						currentNId > 0 ? LogManager.REF_NOTIFICATION + currentNId : null);
			}
			log.log(Level.SEVERE, e.getMessage(), e);
		} finally {
			try {if (pstmtNotifications != null) {pstmtNotifications.close();}} catch (SQLException e) {}
			try {if (pstmtMatches != null) {pstmtMatches.close();}} catch (SQLException e) {}
			try {if (pstmtTriggered != null) {pstmtTriggered.close();}} catch (SQLException e) {}
			try {if (pstmtUpdateNot != null) {pstmtUpdateNot.close();}} catch (SQLException e) {}
		}
	}
	
	/*
	 * Return true if this error has already been reported today
	 */
	private boolean duplicateLogEntry(String entry) {
		entry = entry + Calendar.getInstance().get(Calendar.DAY_OF_YEAR);
		boolean dup = true;
		if(autoErrorCheck.get(entry) == null) {
			autoErrorCheck.put(entry, entry);
			dup = false;
		} 
		return dup;
	}
	
	/*
	 * Apply Periodic notifications (multi-server safe with row locking)
	 * Lock the periodic table row to serialize across servers
	 */
	private void applyPeriodicNotifications(Connection sd, Connection cResults, String basePath, String serverName) {

		HashMap<Integer, ResourceBundle> locMap = new HashMap<> ();

		/*
		 * Lock the periodic row and get last_checked_time + current_time atomically
		 */
		String sqlLockAndGetTimes = "select last_checked_time, current_time as now_time from periodic for update";
		PreparedStatement pstmtLockAndGetTimes = null;

		/*
		 * Get the notifications that send a response at fixed periods and where the time is due
		 */
		String sql = "select name,"
				+ "target,"
				+ "notify_details, "
				+ "periodic_time, "
				+ "periodic_period, "
				+ "r_id, "
				+ "p_id "
				+ "from forward "
				+ "where trigger = 'periodic' "
				+ "and enabled "
				+ "and periodic_time > ? and periodic_time < ? "
				+ "and ("
				+ "(periodic_period = 'daily') "
				+ "or (periodic_period = 'weekly' and periodic_day_of_week = extract('DOW' from current_date)) "
				+ "or (periodic_period = 'monthly' and periodic_day_of_month = extract('Day' from current_date)) "
				+ "or (periodic_period = 'quarterly' and periodic_day_of_month = extract('Day' from current_date) and (periodic_month = extract('Month' from current_date) or periodic_month = 3 + extract('Month' from current_date) or periodic_month = 6 + extract('Month' from current_date) or periodic_month = 9 + extract('Month' from current_date))) "
				+ "or (periodic_period = 'yearly' and periodic_day_of_month = extract('Day' from current_date) and periodic_month = extract('Month' from current_date)) "
				+ ")";
		PreparedStatement pstmt = null;

		/*
		 * Update last checked time
		 */
		String sqlUpdate = "update periodic set last_checked_time = ?";
		PreparedStatement pstmtUpdate = null;
		String sqlInsert = "insert into periodic(last_checked_time) values(?)";
		PreparedStatement pstmtInsert = null;
		String sqlDelete = "truncate periodic";
		PreparedStatement pstmtDelete = null;

		Gson gson =  new GsonBuilder().disableHtmlEscaping().setDateFormat("yyyy-MM-dd").create();

		try {
			sd.setAutoCommit(false);

			/*
			 * Lock the periodic row and get times - this serializes across servers
			 */
			Time lastCheckedTime = null;
			Time currentTime = null;
			pstmtLockAndGetTimes = sd.prepareStatement(sqlLockAndGetTimes);
			ResultSet rsLock = pstmtLockAndGetTimes.executeQuery();
			if(rsLock.next()) {
				lastCheckedTime = rsLock.getTime("last_checked_time");
				currentTime = rsLock.getTime("now_time");
			} else {
				// No periodic row exists, create one and commit to release lock attempt
				currentTime = new Time(System.currentTimeMillis());
				pstmtInsert = sd.prepareStatement(sqlInsert);
				pstmtInsert.setTime(1, currentTime);
				pstmtInsert.executeUpdate();
				sd.commit();
				sd.setAutoCommit(true);
				return;
			}

			pstmt = sd.prepareStatement(sql);
			pstmt.setTime(1, lastCheckedTime);
			pstmt.setTime(2, currentTime);
			ResultSet rs = pstmt.executeQuery();

			/*
			 * Get periodic notifications that have a time between the last check and now
			 */
			while(rs.next()) {

				String name = rs.getString("name");
				String target = rs.getString("target");
				String notifyDetailsString = rs.getString("notify_details");
				String period = rs.getString("periodic_period");
				int rId = rs.getInt("r_id");
				int pId = rs.getInt("p_id");

				NotifyDetails nd = gson.fromJson(notifyDetailsString, NotifyDetails.class);

				boolean opsSummary = nd != null && "ops_summary".equals(nd.report_type);

				int oId;
				if(opsSummary) {
					oId = GeneralUtilityMethods.getOrganisationIdForProject(sd, pId);	// Org-level report, resolve org from project
				} else {
					oId = GeneralUtilityMethods.getOrganisationIdForReport(sd, rId);
				}
				log.fine("----- Organisation for report is: " + oId);
				if(oId <= 0) {	// If the report / project is not valid and hence the organisation is not valid then continue
					continue;
				}

				ResourceBundle localisation = locMap.get(oId);
				if(localisation == null) {
					Organisation organisation = GeneralUtilityMethods.getOrganisation(sd, oId);
					Locale orgLocale = new Locale(organisation.locale);
					try {
						localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", orgLocale);
					} catch(Exception e) {
						localisation = ResourceBundle.getBundle("src.org.smap.sdal.resources.SmapResources", orgLocale);
					}
				}

				MessagingManager mm = new MessagingManager(localisation);

				SubmissionMessage msg = new SubmissionMessage(
						name,			// Notification Name
						name,			// title
						0,				// task id
						pId,
						null,			// Survey ident
						null,			// Update ident
						null,			// instance id
						nd.from,
						nd.subject,
						nd.content,
						nd.attach,
						false,			// include references (not used)
						false,			// launched only (not used)
						0,				// email question (deprecated)
						null,			// email question name
						null,			// email meta
						false,			// email assigned (not used)
						nd.emails,		// Email addresses
						target,
						null,
						"https",		// scheme
						null,			// callback URL
						null,			// remote user
						null,			// remote password
						0,				// PDF template ID
						null,			// Survey case
						null,			// Assign Question
						period,			// Report Period
						rId,
						null,			// SMS Conversation from number
						null,			// Message Channel
						null);

				if(opsSummary) {
					msg.reportType = "ops_summary";
				}

				mm.createMessage(sd, oId, NotificationManager.TOPIC_PERIODIC, "", gson.toJson(msg));
			}

			/*
			 * Store the current time as the last checked time
			 */
			pstmtUpdate = sd.prepareStatement(sqlUpdate);
			pstmtUpdate.setTime(1, currentTime);
			int count = pstmtUpdate.executeUpdate();
			if(count != 1) {
				pstmtDelete = sd.prepareStatement(sqlDelete);
				pstmtDelete.executeUpdate();

				if(pstmtInsert == null) {
					pstmtInsert = sd.prepareStatement(sqlInsert);
				}
				pstmtInsert.setTime(1, currentTime);
				pstmtInsert.executeUpdate();
			}

			sd.commit();  // Release lock

		} catch (Exception e) {
			e.printStackTrace();
			try { sd.rollback(); } catch (SQLException ex) {}
		} finally {
			try { sd.setAutoCommit(true); } catch (SQLException e) {}
			try {if (pstmt != null) {pstmt.close();}} catch (SQLException e) {}
			try {if (pstmtLockAndGetTimes != null) {pstmtLockAndGetTimes.close();}} catch (SQLException e) {}
			try {if (pstmtUpdate != null) {pstmtUpdate.close();}} catch (SQLException e) {}
			try {if (pstmtInsert != null) {pstmtInsert.close();}} catch (SQLException e) {}
			try {if (pstmtDelete != null) {pstmtDelete.close();}} catch (SQLException e) {}
		}
	}
	
	/*
	 * Send Mailouts (multi-server safe with row locking)
	 */
	private void sendMailouts(Connection sd, String basePath,
			String serverName) {

		// SQL to get one pending mailout with lock
		String sql = "select "
				+ "mp.id, "
				+ "p.o_id, "
				+ "m.survey_ident, "
				+ "m.multiple_submit,"
				+ "p.id as p_id, "
				+ "ppl.email, "
				+ "ppl.name, "
				+ "m.content, "
				+ "m.subject,"
				+ "mp.initial_data, "
				+ "mp.link, "
				+ "m.name as campaign_name, "
				+ "m.anonymous "
				+ "from mailout_people mp, mailout m, people ppl, survey s, project p "
				+ "where mp.m_id = m.id "
				+ "and mp.p_id = ppl.id "
				+ "and m.survey_ident = s.ident "
				+ "and s.p_id = p.id "
				+ "and mp.status = '" + MailoutManager.STATUS_PENDING + "' "
				+ "and mp.processed is null "
				+ "order by mp.id asc "
				+ "for update of mp skip locked "
				+ "limit 1";
		PreparedStatement pstmt = null;

		// SQL to record a mailout being sent
		String sqlSent = "update mailout_people set processed = now(), link = ? where id = ?";
		PreparedStatement pstmtSent = null;

		try {

			pstmt = sd.prepareStatement(sql);
			pstmtSent = sd.prepareStatement(sqlSent);

			Gson gson = new GsonBuilder().disableHtmlEscaping().create();
			HashMap<String, ResourceBundle> locMap = new HashMap<> ();

			sd.setAutoCommit(false);
			while (true) {
				ResultSet rs = pstmt.executeQuery();
				if (!rs.next()) {
					sd.commit();
					break;  // No more pending mailouts
				}

				log.fine("----- Sending mailout");
				int id = rs.getInt("id");
				int oId = rs.getInt("o_id");
				String surveyIdent = rs.getString("survey_ident");
				int pId = rs.getInt("p_id");
				String email = rs.getString("email");
				String name = rs.getString("name");
				String content = rs.getString("content");
				String subject = rs.getString("subject");
				String initialData = rs.getString("initial_data");
				String link = rs.getString("link");
				boolean single = !rs.getBoolean("multiple_submit");
				String campaignName = rs.getString("campaign_name");
				boolean anonymousCampaign = rs.getBoolean("anonymous");

				ResourceBundle localisation = locMap.get(surveyIdent);

				if(link == null) {
					// Create an action to complete the mailed out form if a link does not already exist
					ActionManager am = new ActionManager(localisation, "UTC");
					Action action = new Action("mailout");
					action.surveyIdent = surveyIdent;
					action.pId = pId;
					action.single = single;
					action.mailoutPersonId = id;
					action.email = email;
					action.campaignName = campaignName;
					action.anonymousCampaign = anonymousCampaign;

					if(initialData != null) {
						action.initialData = gson.fromJson(initialData, Instance.class);
					}

					link = "https://" + serverName + "/webForm" + am.getLink(sd, action, oId, action.single);
				}

				// Add user name to content
				log.fine("Add username to content: " + name);
				String messageLink = link;
				if(content == null) {
					content = "Mailout";
				} else {
					if(name != null) {
						content = content.replaceAll("\\$\\{name\\}", name);
					}
					if(content.contains("${url}")) {
						content = content.replaceAll("\\$\\{url\\}", link);
						messageLink = null;	// Default link replaced
					}
				}

				// Send the Mailout Message
				log.fine("Create send message");
				MailoutMessage msg = new MailoutMessage(
						id,
						surveyIdent,
						pId,
						"from",
						subject,
						content,
						email,
						"email",
						"user",
						"https",
						serverName,
						basePath,
						messageLink);

				if(localisation == null) {
					Organisation organisation = GeneralUtilityMethods.getOrganisation(sd, oId);
					Locale orgLocale = new Locale(organisation.locale);
					try {
						localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", orgLocale);
					} catch(Exception e) {
						localisation = ResourceBundle.getBundle("src.org.smap.sdal.resources.SmapResources", orgLocale);
					}
					locMap.put(surveyIdent, localisation);
				}
				MessagingManager mm = new MessagingManager(localisation);
				mm.createMessage(sd, oId, NotificationManager.TOPIC_MAILOUT, "", gson.toJson(msg));

				// record the sending of the notification
				pstmtSent.setString(1, link);
				pstmtSent.setInt(2, id);
				log.fine("Record sending of message: " + pstmtSent.toString());
				pstmtSent.executeUpdate();

				sd.commit();  // Release lock, process next
			}

		} catch (Exception e) {
			log.log(Level.SEVERE, e.getMessage(), e);
			try { sd.rollback(); } catch (SQLException ex) {}
		} finally {
			try { sd.setAutoCommit(true); } catch (SQLException e) {}
			try {if (pstmt != null) {pstmt.close();}} catch (SQLException e) {}
			try {if (pstmtSent != null) {pstmtSent.close();}} catch (SQLException e) {}

		}
	}
	
	/*
	 * If an HRK is set on a table that already has data we want this key to be applied to the existing rows
	 * This will be done in 2 stages
	 *   a) If there are no HRKs in the queue then a list of all HRK's that may need to be applied will be stored into the queue table
	 *   b) If there are HRKs in the queue then 1 of them will be processed
	 * This approach is an attempt to speed up processing of submissions and make the update of old HRK's a background task
	 */
	private void setEmptyHrkValues(ResourceBundle localisation, Connection sd, Connection cResults) throws SQLException {
		
		String sql = "select count(*) from key_queue"; 
		PreparedStatement pstmt = null;
		
		String sqlGetKeys = "delete from key_queue q "
				+ "where q.element_identifier = "
				+ "(select q_inner.element_identifier "
				+ "from key_queue q_inner "
				+ "for update skip locked "
				+ "limit 1) "
				+ "returning q.element_identifier, q.key, q.group_survey_ident";
		PreparedStatement pstmtGetKeys = null;
		
		String sqlAddKeys = "insert into key_queue (element_identifier, key, group_survey_ident) "
				+ "select gen_random_uuid(), key, group_survey_ident from cms_setting where key is not null and key != ''";
		PreparedStatement pstmtAddKeys = null;
		
		ResultSet rs = null;
		ResultSet rsGetKeys = null;
		try {
			pstmtGetKeys = sd.prepareStatement(sqlGetKeys);
			
			pstmt = sd.prepareStatement(sql);
			rs = pstmt.executeQuery();
			if(rs.next() && rs.getInt(1) > 0) {
				/*
				 * Process Queue
				 */
				KeyManager km = new KeyManager(localisation);
				rsGetKeys = pstmtGetKeys.executeQuery();
				while(rsGetKeys.next()) {
					 String key = rsGetKeys.getString("key");
					 String groupSurveyIdent = rsGetKeys.getString("group_survey_ident");
					 try {
						 String tableName = GeneralUtilityMethods.getMainResultsTableSurveyIdent(sd, cResults, groupSurveyIdent);
						 km.updateExistingData(sd, cResults, key, groupSurveyIdent, tableName, 0);
					 } catch(Exception e) {
						 log.log(Level.SEVERE, "Failed to apply HRK key: " + key + " for survey: " + groupSurveyIdent + " - skipping", e);
					 }
				}
			} else {
				/*
				 * Fill Queue
				 */
				pstmtAddKeys = sd.prepareStatement(sqlAddKeys);
				pstmtAddKeys.executeUpdate();
			}
		} catch(Exception e) {
			log.log(Level.SEVERE, e.getMessage(), e);
		} finally {
			try {if (rs != null) {rs.close();}} catch (SQLException e) {}
			try {if (rsGetKeys != null) {rsGetKeys.close();}} catch (SQLException e) {}
			try {if (pstmt != null) {pstmt.close();}} catch (SQLException e) {}
			try {if (pstmtAddKeys != null) {pstmtAddKeys.close();}} catch (SQLException e) {}
			try {if (pstmtGetKeys != null) {pstmtGetKeys.close();}} catch (SQLException e) {}
		}
	}
	
	/*
	 * Expire temporary users (multi-server safe with row locking)
	 */
	private void expireTemporaryUsers(ResourceBundle localisation, Connection sd) throws SQLException {

		int interval = 30;	// Expire after 30 days
		String sql = "select ident, action_details, o_id from users "
				+ "where temporary "
				+ "and single_submission "
				+ "and (created < now() - interval '" + interval + " days') "
				+ "order by id asc "
				+ "for update skip locked "
				+ "limit 1";

		PreparedStatement pstmt = null;

		Gson gson=  new GsonBuilder().disableHtmlEscaping().setDateFormat("yyyy-MM-dd").create();
		MailoutManager mm = new MailoutManager(localisation);
		UserManager um = new UserManager(localisation);
		TaskManager tm = new TaskManager(localisation, null);

		try {
			pstmt = sd.prepareStatement(sql);

			sd.setAutoCommit(false);
			while (true) {
				ResultSet rs = pstmt.executeQuery();
				if (!rs.next()) {
					sd.commit();
					break;  // No more users to expire
				}

				String userIdent = rs.getString("ident");
				Action action = GeneralUtilityMethods.getAction(sd, gson, rs.getString("action_details"));
				int oId = rs.getInt("o_id");

				// Record the expiry of this action
				if(action.assignmentId > 0) {
					// Assignment
					tm.setTaskStatusCancelled(sd, action.assignmentId);
				} else if(action.mailoutPersonId > 0) {
					// Mailout
					mm.setMailoutStatus(sd, action.mailoutPersonId,
							MailoutManager.STATUS_EXPIRED, null);
				}

				um.deleteSingleSubmissionTemporaryUser(sd, userIdent, UserManager.STATUS_EXPIRED);
				String modIdent = action.email != null ? action.email : userIdent;
				lm.writeLogOrganisation(sd, oId, modIdent, LogManager.EXPIRED, localisation.getString("msg_expired")
						+ ": " + userIdent, 0);

				sd.commit();  // Release lock, process next
			}
		} catch (Exception e) {
			try { sd.rollback(); } catch (SQLException ex) {}
			throw e;
		} finally {
			try { sd.setAutoCommit(true); } catch (SQLException e) {}
			try {if (pstmt != null) {pstmt.close();}} catch (SQLException e) {}
		}
	}
	
	private boolean isValidPeriod(String period) {
		boolean valid = false;
		
		if(period != null) {
			String[] comp = period.split(" ");
			if(comp.length > 1) {
				try {
					int iValue = Integer.valueOf(comp[0]);
					if(iValue > 0) {
						valid = true;
					}
				} catch(Exception e) {
					
				}
			}
		}
		return valid;
	}

	/*
	 * Sync all SharePoint list mappings whose cache has expired.
	 */
	private void syncSharePointLists(Connection sd, ResourceBundle localisation) {
		try {
			ServerManager serverManager = new ServerManager();
			org.smap.sdal.model.ServerData serverData = serverManager.getServer(sd, localisation);
			if(serverData.sharepoint_url == null || serverData.sharepoint_url.isEmpty()) {
				return;  // SharePoint not configured
			}
			new SharePointListMapManager().syncDue(sd, serverData, localisation);
		} catch(Exception e) {
			log.log(Level.SEVERE, "SharePoint list sync error: " + e.getMessage(), e);
		}
	}

	/*
	 * Send any DHIS2 export that is due to run unattended
	 * Only exports switched on for it run here, so a mapping is proved by hand first
	 */
	private void exportDhis2Data(Connection sd, Connection cResults) {
		try {
			/*
			 * Slices whose last send failed are retried regardless of any schedule, because a
			 * mapping with automatic sending switched off would otherwise have no way back
			 */
			new Dhis2ExportManager().retryPendingSlices(sd, cResults);
		} catch(Exception e) {
			log.log(Level.SEVERE, "DHIS2 retry error: " + e.getMessage(), e);
		}
		try {
			new Dhis2ExportManager().exportDue(sd, cResults);
		} catch(Exception e) {
			log.log(Level.SEVERE, "DHIS2 export error: " + e.getMessage(), e);
		}
	}

	/*
	 * Refresh any DHIS2 reference data whose cache has expired
	 * Each organisation holds its own connection, so there is nothing server wide to check first
	 */
	private void syncDhis2Resources(Connection sd, ResourceBundle localisation) {
		try {
			new Dhis2MapManager().syncDue(sd, localisation);
		} catch(Exception e) {
			log.log(Level.SEVERE, "DHIS2 reference data sync error: " + e.getMessage(), e);
		}
	}
}
