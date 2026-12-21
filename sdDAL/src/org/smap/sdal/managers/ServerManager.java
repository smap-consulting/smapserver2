package org.smap.sdal.managers;

import java.io.File;
import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.ResourceBundle;
import java.util.logging.Level;
import java.util.logging.Logger;

import org.apache.commons.io.FileUtils;
import org.smap.sdal.Utilities.TwoFactorSession;
import org.smap.sdal.Utilities.ApplicationException;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.model.AuditErasure;
import org.smap.sdal.model.ServerData;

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
 * Manage the server table
 */
public class ServerManager {

	private static Logger log =
			Logger.getLogger(ServerManager.class.getName());

	LogManager lm = new LogManager();		// Application log
	
	ResourceBundle localisation;

	/*
	 * Is the MCP server switched on
	 *
	 * Read on every MCP and OAuth request so that turning it off stops sessions and tokens that are
	 * already live, and consulted wherever the mcp access group could be granted.  A server with no
	 * row in the server table, or one that predates the column, is off.
	 */
	public static boolean isMcpEnabled(Connection sd) {

		boolean enabled = false;
		String sql = "select mcp_enabled from server";

		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				enabled = rs.getBoolean(1);
			}
		} catch (Exception e) {
			log.log(Level.SEVERE, "Reading mcp_enabled", e);
		}

		return enabled;
	}

	/*
	 * Change the server's operational limits, and only those.
	 *
	 * The settings row holds the mail relay password, the SMS and map keys, the Turnstile secret and a
	 * SharePoint private key, and the console's save writes every column from one object.  Nudging a
	 * rate limit through that would mean sending every credential back with it - and a caller that did
	 * not have them to send would blank them.
	 *
	 * The MCP settings are deliberately not here either, and that is not about credentials.  A client
	 * that could set mcp_allow_access could switch on the permission to change permissions and then
	 * ask for it, which is the whole of what that switch is for.  It is changed in the console by a
	 * person, or not at all.
	 */
	public void updateOperationalLimits(Connection sd,
			int ratePerMinute,
			int apiMaxRecords,
			double passwordStrength,
			int keepErasedDays,
			int keepAuditYears,
			String userIdent) throws SQLException {

		String sql = "update server set "
				+ "max_rate = ?, "
				+ "api_max_records = ?, "
				+ "password_strength = ?, "
				+ "keep_erased_days = ?, "
				+ "keep_audit_years = ?";

		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setInt(1, ratePerMinute);
			pstmt.setInt(2, apiMaxRecords);
			pstmt.setDouble(3, passwordStrength);
			pstmt.setInt(4, keepErasedDays);
			pstmt.setInt(5, keepAuditYears);
			log.info("Update server limits by " + userIdent + ": " + pstmt.toString());
			pstmt.executeUpdate();
		} finally {
			try {if (pstmt != null) {pstmt.close();}} catch (SQLException e) {}
		}
	}

	/*
	 * How long log entries and user trails are kept, checked by the caller with ServerData.checkLogRetention
	 */
	public void updateLogRetention(Connection sd, ServerData data, String userIdent) throws SQLException {

		String sql = "update server set "
				+ "keep_log_days = ?, "
				+ "keep_view_log_days = ?, "
				+ "keep_log_archive_years = ?, "
				+ "keep_trail_days = ?, "
				+ "keep_report_days = ?";

		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setInt(1, data.keep_log_days);
			pstmt.setInt(2, data.keep_view_log_days);
			pstmt.setInt(3, data.keep_log_archive_years);
			pstmt.setInt(4, data.keep_trail_days);
			pstmt.setInt(5, data.keep_report_days);
			log.info("Update log retention by " + userIdent + ": " + pstmt.toString());
			pstmt.executeUpdate();
		}
	}

	/*
	 * Whether data can be erased and how long the files of erased data stay in S3.  Set in the console
	 * only, keep_purge_days is checked by the caller with ServerData.checkLogRetention
	 */
	public void updateEraseSettings(Connection sd, ServerData data, String userIdent) throws SQLException {

		String sql = "update server set "
				+ "allow_erase = ?, "
				+ "keep_purge_days = ?";

		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setBoolean(1, data.allow_erase);
			pstmt.setInt(2, data.keep_purge_days);
			log.info("Update erase settings by " + userIdent + ": " + pstmt.toString());
			pstmt.executeUpdate();
		}
	}

	public static final int TWO_FACTOR_MAX_GRACE_DAYS = 90;

	/*
	 * Whether administrative users must set up two factor authentication, and how many days they have.
	 * Set in the console by the server owner only.  Returns true if the requirement was turned on or off.
	 */
	public boolean updateTwoFactorSettings(Connection sd, ServerData data, String userIdent) throws SQLException {

		boolean before = false;
		try (PreparedStatement pstmt = sd.prepareStatement("select coalesce(two_factor_required, false) from server")) {
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				before = rs.getBoolean(1);
			}
		}

		String sql = "update server set "
				+ "two_factor_required = ?, "
				+ "two_factor_grace_days = ?";

		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setBoolean(1, data.two_factor_required);
			pstmt.setInt(2, data.two_factor_grace_days);
			log.info("Update two factor settings by " + userIdent + ": " + pstmt.toString());
			pstmt.executeUpdate();
		}
		TwoFactorSession.clearStaleDueDates(sd);
		return before != data.two_factor_required;
	}

	/*
	 * True unless erasing data has been turned off for the server
	 */
	public static boolean isEraseAllowed(Connection sd) throws SQLException {
		try (PreparedStatement pstmt = sd.prepareStatement("select coalesce(allow_erase, true) from server")) {
			ResultSet rs = pstmt.executeQuery();
			return !rs.next() || rs.getBoolean(1);
		}
	}

	/*
	 * Refuse with a message if erasing data has been turned off for the server
	 */
	public static void checkEraseAllowed(Connection sd, ResourceBundle localisation) throws SQLException, ApplicationException {
		if(!isEraseAllowed(sd)) {
			throw new ApplicationException(localisation.getString("erase_off"));
		}
	}

	public ServerData getServer(Connection sd, ResourceBundle l) {

		localisation = l;
		
		String sql = "select email_type,"
				+ "aws_region,"
				+ "smtp_host,"
				+ "email_domain,"
				+ "email_user,"
				+ "email_password,"
				+ "email_port,"
				+ "version,"
				+ "mapbox_default,"
				+ "google_key,"
				+ "maptiler_key,"
				+ "vonage_application_id,"
				+ "vonage_webhook_secret,"
				+ "wa_access_token,"
				+ "wa_app_secret,"
				+ "wa_verify_token,"
				+ "wa_api_version,"
				+ "sms_url,"
				+ "max_rate,"
				+ "password_strength,"
				+ "keep_erased_days,"
				+ "coalesce(keep_audit_years, 7) as keep_audit_years,"
				+ "coalesce(keep_log_days, 365) as keep_log_days,"
				+ "coalesce(keep_view_log_days, 100) as keep_view_log_days,"
				+ "coalesce(keep_log_archive_years, 7) as keep_log_archive_years,"
				+ "coalesce(keep_trail_days, 100) as keep_trail_days,"
				+ "coalesce(allow_erase, true) as allow_erase,"
				+ "coalesce(keep_purge_days, 100) as keep_purge_days,"
				+ "coalesce(keep_report_days, 365) as keep_report_days,"
				+ "css,"
				+ "email_type,"
				+ "sec_mgr_del,"
				+ "api_max_records,"
				+ "turnstile_site_key,"
				+ "turnstile_secret_key,"
				+ "sharepoint_url,"
				+ "sharepoint_client_id,"
				+ "sharepoint_realm,"
				+ "sharepoint_cert_pem,"
				+ "coalesce(sharepoint_auth_type, 's2s') as sharepoint_auth_type,"
				+ "sharepoint_username,"
				+ "sharepoint_password,"
				+ "sharepoint_domain,"
				+ "mcp_enabled,"
				+ "mcp_client_registration,"
				+ "mcp_max_rows,"
				+ "mcp_token_ttl,"
				+ "mcp_allow_access,"
				+ "self_registration,"
				+ "coalesce(two_factor_required, false) as two_factor_required,"
				+ "coalesce(two_factor_grace_days, 14) as two_factor_grace_days "
				+ "from server;";
		PreparedStatement pstmt = null;
		ServerData data = new ServerData();

		try {
			pstmt = sd.prepareStatement(sql);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				data.email_type = rs.getString("email_type");
				data.aws_region = rs.getString("aws_region");
				data.smtp_host = rs.getString("smtp_host");
				data.email_domain = rs.getString("email_domain");
				data.email_user = rs.getString("email_user");
				data.email_password = rs.getString("email_password");
				data.email_port = rs.getInt("email_port");
				data.version = rs.getString("version");
				data.mapbox_default = rs.getString("mapbox_default");
				data.google_key = rs.getString("google_key");
				data.maptiler_key = rs.getString("maptiler_key");
				data.vonage_application_id = rs.getString("vonage_application_id");
				data.vonage_webhook_secret = rs.getString("vonage_webhook_secret");
				data.wa_access_token = rs.getString("wa_access_token");
				data.wa_app_secret = rs.getString("wa_app_secret");
				data.wa_verify_token = rs.getString("wa_verify_token");
				data.wa_api_version = rs.getString("wa_api_version");
				data.sms_url = rs.getString("sms_url");
				data.ratelimit = rs.getInt("max_rate");
				data.password_strength = rs.getDouble("password_strength");
				data.keep_erased_days = rs.getInt("keep_erased_days");
				data.keep_audit_years = rs.getInt("keep_audit_years");
				data.keep_log_days = rs.getInt("keep_log_days");
				data.keep_view_log_days = rs.getInt("keep_view_log_days");
				data.keep_log_archive_years = rs.getInt("keep_log_archive_years");
				data.keep_trail_days = rs.getInt("keep_trail_days");
				data.allow_erase = rs.getBoolean("allow_erase");
				data.keep_purge_days = rs.getInt("keep_purge_days");
				data.keep_report_days = rs.getInt("keep_report_days");
				data.css = rs.getString("css");
				data.email_type = rs.getString("email_type");
				data.sec_mgr_del = rs.getBoolean("sec_mgr_del");
				data.setMaxRecords(rs.getInt("api_max_records"));
				data.turnstile_site_key = rs.getString("turnstile_site_key");
				data.turnstile_secret_key = rs.getString("turnstile_secret_key");
				data.sharepoint_url = rs.getString("sharepoint_url");
				data.sharepoint_client_id = rs.getString("sharepoint_client_id");
				data.sharepoint_realm = rs.getString("sharepoint_realm");
				data.sharepoint_cert_pem = rs.getString("sharepoint_cert_pem");
				data.sharepoint_auth_type = rs.getString("sharepoint_auth_type");
				data.sharepoint_username = rs.getString("sharepoint_username");
				data.sharepoint_password = rs.getString("sharepoint_password");
				data.sharepoint_domain = rs.getString("sharepoint_domain");
				data.mcp_enabled = rs.getBoolean("mcp_enabled");
				data.mcp_client_registration = rs.getString("mcp_client_registration");
				data.mcp_max_rows = rs.getInt("mcp_max_rows");
				data.mcp_token_ttl = rs.getInt("mcp_token_ttl");
				data.mcp_allow_access = rs.getBoolean("mcp_allow_access");
				data.self_registration = rs.getBoolean("self_registration");
				data.two_factor_required = rs.getBoolean("two_factor_required");
				data.two_factor_grace_days = rs.getInt("two_factor_grace_days");
			}

		}  catch (Exception e) {
			log.log(Level.SEVERE, "Exception", e);
		} finally {

			try {if (pstmt != null) {pstmt.close();}} catch (SQLException e) {}

		}

		return data;
	}

	/*
	 * Hard delete a survey
	 */
	public void deleteSurvey(
			Connection sd, 
			Connection rel, 
			String user,
			int projectId,
			int sId, 
			String surveyIdent,
			String surveyDisplayName,
			String basePath,
			boolean delData,
			String delTables) throws Exception {

		// Every erase comes through here, by hand, automatic, or of a replaced survey
		checkEraseAllowed(sd, localisation != null ? localisation
				: ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources"));

		/*
		 * Get the tables associated with this survey
		 */
		String sql = null;
		PreparedStatement pstmt = null;
		PreparedStatement pstmtCompound = null;
		ResultSet resultSet = null;
		
		SurveyManager surveyManager = new SurveyManager(localisation, "UTC");
		AuditManager am = new AuditManager();
		AuditErasure erasure = null;

		try {

			boolean nonEmptyDataTables = false;

			if(delTables != null && delTables.equals("yes")) {

				// Nothing is erased while it is under legal hold
				ArrayList<String> surveyTables = new ArrayList<>();
				try (PreparedStatement pstmtTables = sd.prepareStatement("select table_name from form where s_id = ?")) {
					pstmtTables.setInt(1, sId);
					ResultSet rsTables = pstmtTables.executeQuery();
					while(rsTables.next()) {
						surveyTables.add(rsTables.getString(1));
					}
				}
				new LegalHoldManager(localisation).checkSurvey(sd, sId, surveyTables);

				// The erasure is recorded, and the history of its records kept without content
				erasure = am.start(sd, "auto erase".equals(user) ? AuditManager.AUTO_ERASE : AuditManager.ERASE, user, sId, null);

				lm.writeLog(sd, sId, user, LogManager.ERASE, "Delete survey " + surveyDisplayName + " and its results", 0, null);
				log.fine("userevent: " + user + " : hard delete survey : " + surveyDisplayName);

				// Get any tables that are shared with other surveys
				HashMap<String, ArrayList<String>> sharedTables = surveyManager.getSharedTables(sd, sId);
				
				sql = "select f.table_name from form f " +
						"where f.s_id = ? " +
						"order by f.table_name;";						

				pstmt = sd.prepareStatement(sql);	
				pstmt.setInt(1, sId);
				log.fine("Get tables for deletion: " + pstmt.toString());
				resultSet = pstmt.executeQuery();

				while (resultSet.next() && (delData || !nonEmptyDataTables)) {		

					String tableName = resultSet.getString(1);
					
					ArrayList<String> surveys = sharedTables.get(tableName);
					if(surveys != null && surveys.size() > 0) {
						log.fine("Table " + tableName + " not erased as it is used by " + surveys.toString());
						lm.writeLog(sd, sId, user, LogManager.ERASE, "Table " + tableName + " not erased as it is used by " + surveys.toString(), 0, null);
					} else {				
					
						int rowCount = 0;
	
						// Ensure the table is empty
						if(!delData) {
							try {
								// Validate table name to prevent SQL injection
								if(!SurveyManager.isValidTableName(tableName)) {
									throw new Exception("Invalid table name: " + tableName);
								}
								sql = "SELECT COUNT(*) FROM " + tableName + ";";
								if(pstmtCompound != null) try {pstmtCompound.close();}catch(Exception e) {}
								pstmtCompound = rel.prepareStatement(sql);
								ResultSet resultSetCount = pstmtCompound.executeQuery();
								resultSetCount.next();							
								rowCount = resultSetCount.getInt(1);
							} catch (Exception e) {
								log.severe("failed to get count from table");
							}
						}
	
						Statement stmtRel = null;
						try {
							if(delData || (rowCount == 0)) {
								/*
								 * Keep a summary of its cases and remove the content of their history
								 */
								am.eraseTable(sd, rel, erasure, tableName, basePath);

								if(GeneralUtilityMethods.tableExists(sd, tableName)) {
									// Validate table name to prevent SQL injection
									if(!SurveyManager.isValidTableName(tableName)) {
										throw new Exception("Invalid table name: " + tableName);
									}
									sql = "DROP TABLE IF EXISTS " + tableName + ";";
									log.fine(sql + " : " + tableName);
									stmtRel = rel.createStatement();
									stmtRel.executeUpdate(sql);	
								}
								
								/*
								 * Delete records of notifications for this table
								 */
								MessagingManager mm = new MessagingManager(localisation);
								mm.deleteTableEvents(rel, tableName);
								/*
								 * Drop any tables for compound data
								 */
								if(tableName.length() > 3) {
									sql = "select table_name from information_schema.tables where table_name like '" + tableName + "_%'";
									if(pstmtCompound != null) try {pstmtCompound.close();}catch(Exception e) {}
									pstmtCompound = rel.prepareStatement(sql);
									ResultSet rs = pstmtCompound.executeQuery();
									while (rs.next()) {
										
										String markerTable = rs.getString(1);
										// Check that this looks like a marker table
										if(GeneralUtilityMethods.hasColumn(rel, markerTable, "properties") 
												&& GeneralUtilityMethods.hasColumn(rel, markerTable, "locn")) {
											
											if(stmtRel != null) try{stmtRel.close();} catch(Exception e) {}
	
											// Validate table name to prevent SQL injection
											if(!SurveyManager.isValidTableName(markerTable)) {
												throw new Exception("Invalid table name: " + markerTable);
											}
											sql = "DROP TABLE IF EXISTS " + markerTable;
											stmtRel = rel.createStatement();
											stmtRel.executeUpdate(sql);	
										}
									}
								}
								
							} else {
								nonEmptyDataTables = true;
							}
						} catch (Exception e) {
							log.log(Level.SEVERE, e.getMessage(), e);
						} finally {
							if(stmtRel != null) try{stmtRel.close();} catch(Exception e) {}
						}
					}

				}		
			} 

			if(delData || !nonEmptyDataTables) {

				/*
				 * Delete any attachments
				 */
				String fileFolder = basePath + "/attachments/" + surveyIdent;
				File folder = new File(fileFolder);
				try {
					log.fine("Deleting attachments folder: " + fileFolder);
					FileUtils.deleteDirectory(folder);
				} catch (IOException e) {
					log.fine("Error deleting attachments directory:" + fileFolder + " : " + e.getMessage());
				}

				/*
				 * Delete any raw upload data
				 */
				fileFolder = basePath + "/uploadedSurveys/" + surveyIdent;
				folder = new File(fileFolder);
				try {
					log.fine("Deleting uploaded files for survey: " + surveyDisplayName + " in folder: " + fileFolder);
					FileUtils.deleteDirectory(folder);
				} catch (IOException e) {
					log.fine("Error deleting uploaded instances: " + fileFolder + " : " + e.getMessage());
				}

				/*
				 * Delete any media files
				 */
				fileFolder = basePath + "/media/" + surveyIdent;
				folder = new File(fileFolder);
				try {
					log.fine("Deleting media files for survey: " + surveyDisplayName + " in folder: " + fileFolder);
					FileUtils.deleteDirectory(folder);
				} catch (IOException e) {
					log.fine("Error deleting media files: " + fileFolder + " : " + e.getMessage());
				}


				// Delete the survey  resources 
				int oId = GeneralUtilityMethods.getOrganisationIdForSurvey(sd, sId);

				// The copies in S3 are removed later, so the files can be restored with a database backup until then
				new StoragePurgeManager().recordSurvey(sd, oId, surveyIdent);
			    CsvTableManager tm = new CsvTableManager(sd, localisation);
			    tm.delete(oId, sId, null);		

				// Delete survey definition
				String groupIdent = RegionManager.getBundleIdent(sd, sId);
				sql = "delete from survey where s_id = ?;";	
				if(pstmt != null) try {pstmt.close();}catch(Exception e) {}
				pstmt = sd.prepareStatement(sql);
				pstmt.setInt(1, sId);
				log.fine("Delete survey definition: " + pstmt.toString());
				pstmt.execute();

				// Delete the bundle's map grids once its last survey has gone
				if(groupIdent != null) {
					sql = "select count(*) from survey where coalesce(group_survey_ident, ident) = ?";
					if(pstmt != null) try {pstmt.close();}catch(Exception e) {}
					pstmt = sd.prepareStatement(sql);
					pstmt.setString(1, groupIdent);
					ResultSet rsBundle = pstmt.executeQuery();
					if(rsBundle.next() && rsBundle.getInt(1) == 0) {
						new RegionManager(localisation).deleteBundleRegions(sd, rel, groupIdent);
					}
				}

				// Delete changeset data, this is an audit trail of modifications to the data
				sql = "delete from changeset where s_id = ?;";	
				if(pstmt != null) try {pstmt.close();}catch(Exception e) {}
				pstmt = rel.prepareStatement(sql);
				pstmt.setInt(1, sId);
				log.fine("Delete changeset data: " + pstmt.toString());
				pstmt.execute();
				
				
				/*
				 * Delete survey templates
				 */
				sql = "delete from survey_template where ident = ?";	
				try {if (pstmt != null) {pstmt.close();}} catch (SQLException e) {}
				pstmt = sd.prepareStatement(sql);
				pstmt.setString(1, surveyIdent);
				log.fine("Delete survey templates: " + pstmt.toString());
				pstmt.executeUpdate();

				// Delete any workflow start records for this survey
				sql = "delete from workflow_start where s_ident = ?";
				try {if (pstmt != null) {pstmt.close();}} catch (SQLException e) {}
				pstmt = sd.prepareStatement(sql);
				pstmt.setString(1, surveyIdent);
				log.fine("Delete workflow start records: " + pstmt.toString());
				pstmt.executeUpdate();

				// Delete the template files
				// No longer required but keep this to delete legacy
				try {
					GeneralUtilityMethods.deleteTemplateFiles(surveyDisplayName, basePath, projectId );
				} catch (Exception e) {
					log.fine("Error deleting templates: " + surveyDisplayName + " : " + e.getMessage());
				}
				try {
					GeneralUtilityMethods.deleteDirectory(basePath + "/templates/survey/" + surveyIdent);
				} catch (Exception e) {
					log.fine("Error deleting pdf templates: " + surveyDisplayName + " : " + e.getMessage());
				}
				
			}


		} finally {
			am.complete(sd, erasure);
			try {if (pstmt != null) {pstmt.close();}} catch (SQLException e) {}
			try {if (pstmtCompound != null) {pstmtCompound.close();}} catch (SQLException e) {}
		}
	}

}