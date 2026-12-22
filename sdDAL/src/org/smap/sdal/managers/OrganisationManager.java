package org.smap.sdal.managers;

import java.io.File;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashMap;
import java.util.ResourceBundle;
import java.util.logging.Level;
import java.util.logging.Logger;

import org.apache.commons.fileupload2.core.FileItem;
import org.smap.sdal.Utilities.ApplicationException;
import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.Utilities.HtmlSanitise;
import org.smap.sdal.Utilities.TwoFactorSession;
import org.smap.sdal.Utilities.MediaInfo;
import org.smap.sdal.Utilities.UtilityMethodsEmail;
import org.smap.sdal.model.AppearanceOptions;
import org.smap.sdal.model.EmailServer;
import org.smap.sdal.model.MySensitiveData;
import org.smap.sdal.model.Organisation;
import org.smap.sdal.model.OrgAccessData;
import org.smap.sdal.model.OtherOrgData;
import org.smap.sdal.model.SensitiveData;
import org.smap.sdal.model.SubscriptionStatus;
import org.smap.sdal.model.WebformOptions;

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
 * This class supports access to User and Organsiation information in the database
 */
public class OrganisationManager {
	
	LogManager lm = new LogManager();		// Application log
	
	private static Logger log =
			 Logger.getLogger(OrganisationManager.class.getName());
	
	private HtmlSanitise sanitise = new HtmlSanitise();
	
	private ResourceBundle localisation;
	
	public OrganisationManager(ResourceBundle l) {
		localisation = l;
	}

	/*
	 * Update the settings that only an organisation administrator may change
	 * The administrator of the organisation is emailed if access has been suspended or restored
	 */
	public void updateOrganisationAccess(
			Connection sd,
			int oId,
			OrgAccessData a,
			String userIdent,
			String serverName) throws SQLException, ApplicationException {

		String sql = "update organisation set "
				+ "can_notify = ?, "
				+ "can_use_api = ?, "
				+ "can_submit = ?, "
				+ "can_sms = ?, "
				+ "email_task = ?, "
				+ "refresh_rate = ?, "
				+ "limits = ?, "
				+ "changed_by = ?, "
				+ "changed_ts = now() "
				+ "where id = ?";

		PreparedStatement pstmt = null;

		try {
			Gson gson = new GsonBuilder().disableHtmlEscaping().create();

			// Get the current settings in case we need to notify the administrator of a change
			Organisation originalOrg = GeneralUtilityMethods.getOrganisation(sd, oId);
			if(originalOrg == null) {
				throw new ApplicationException("Organisation not found: " + oId);
			}

			// A setting the client did not send keeps its current value
			if(a.can_notify == null) a.can_notify = originalOrg.can_notify;
			if(a.can_use_api == null) a.can_use_api = originalOrg.can_use_api;
			if(a.can_submit == null) a.can_submit = originalOrg.can_submit;
			if(a.can_sms == null) a.can_sms = originalOrg.can_sms;
			if(a.email_task == null) a.email_task = originalOrg.email_task;
			if(a.refresh_rate == null) a.refresh_rate = originalOrg.refresh_rate;
			if(a.limits == null) a.limits = originalOrg.limits;

			pstmt = sd.prepareStatement(sql);
			pstmt.setBoolean(1, a.can_notify);
			pstmt.setBoolean(2, a.can_use_api);
			pstmt.setBoolean(3, a.can_submit);
			pstmt.setBoolean(4, a.can_sms);
			pstmt.setBoolean(5, a.email_task);
			pstmt.setInt(6, a.refresh_rate);
			pstmt.setString(7, a.limits == null ? null : gson.toJson(a.limits));
			pstmt.setString(8, userIdent);
			pstmt.setInt(9, oId);

			log.fine("Update organisation access: " + pstmt.toString());
			pstmt.executeUpdate();

			notifyAccessChange(sd, originalOrg, a, userIdent, serverName);

		} finally {
			try {if (pstmt != null) {pstmt.close();} } catch (SQLException e) {	}
		}
	}

	/*
	 * Notify the administrator if access permissions to the organisation have been changed
	 */
	private void notifyAccessChange(
			Connection sd,
			Organisation originalOrg,
			OrgAccessData o,
			String userIdent,
			String serverName) throws SQLException, ApplicationException {

		if(originalOrg.can_notify != o.can_notify 
				|| originalOrg.can_use_api != o.can_use_api 
				|| originalOrg.can_submit != o.can_submit
				|| originalOrg.email_task != o.email_task
				|| originalOrg.can_sms != o.can_sms) {
			
			EmailManager em = new EmailManager(localisation);			
			EmailServer emailServer = null;
			SubscriptionStatus subStatus = null;
			
			if(originalOrg.admin_email != null) {
				emailServer = UtilityMethodsEmail.getEmailServer(sd, localisation, null, userIdent, 0);
				if(emailServer.smtpHost != null) {
					
					PeopleManager pm = new PeopleManager(localisation);
					subStatus = pm.getEmailKey(sd, originalOrg.id, originalOrg.getAdminEmail());
					if(subStatus.unsubscribed) {
						// Person has unsubscribed
						String msg = localisation.getString("email_us");
						msg = msg.replaceFirst("%s1", originalOrg.getAdminEmail());
						log.fine(msg);
					} else {
						String subject = localisation.getString("email_org_change");
						subject = subject.replaceAll("%s1", serverName);
						subject = subject.replaceAll("%s2", originalOrg.name);
						log.fine("Sending email confirmation: Header = " + subject);
						
						String content = localisation.getString("org_change");
						content = content.replaceAll("%s1", originalOrg.name);
						StringBuilder contentBuilder = new StringBuilder(content);
						if(originalOrg.can_notify != o.can_notify) {
							contentBuilder.append("<br/>    ").append(o.can_notify ? localisation.getString("en_notify") : localisation.getString("susp_notify"));
						}
						if(originalOrg.can_use_api != o.can_use_api) {
							contentBuilder.append("<br/>    ").append(o.can_use_api ? localisation.getString("en_api") : localisation.getString("susp_api"));
						}
						if(originalOrg.can_submit != o.can_submit) {
							contentBuilder.append("<br/>    ").append(o.can_submit ? localisation.getString("en_submit") : localisation.getString("susp_submit"));
						}
						if(originalOrg.can_sms != o.can_sms) {
							contentBuilder.append("<br/>    ").append(o.can_sms ? localisation.getString("en_sms") : localisation.getString("susp_sms"));
						}
						if(originalOrg.email_task != o.email_task) {
							contentBuilder.append("<br/>    ").append(o.email_task ? localisation.getString("en_email_tasks") : localisation.getString("susp_email_tasks"));
						}
						
						// Catch and log exceptions
						try {
							em.sendEmailHtml(
									null,
									originalOrg.name,
									null,
									null,
									originalOrg.getAdminEmail(),
									"bcc",
									subject,
									contentBuilder.toString(),
									null,
									null,
									emailServer,
									serverName,
									subStatus.emailKey,
									localisation,
									null,
									null,
									null,
									GeneralUtilityMethods.getNextEmailId(sd, null),
									null);
						} catch(Exception e) {
							lm.writeLogOrganisation(sd, originalOrg.id, userIdent, LogManager.ORGANISATION_UPDATE, e.getMessage(), 0);
						}
					}
				}
			}
			
		}
	}

	/*
	 * Change an organisation's descriptive details, and nothing else.
	 *
	 * Each group of organisation settings has its own update that writes only its own columns.  An
	 * update that writes every column out of one object is dangerous: handing it a part filled object
	 * writes whatever the object happens to hold, and for a boolean nobody set that is false.
	 *
	 * So this writes the named columns only.  Everything deciding what the organisation is allowed to
	 * do, and every credential it holds, is out of reach here rather than merely left unmentioned.
	 */
	public void updateOrganisationDetails(
			Connection sd,
			int oId,
			String name,
			String companyName,
			String companyAddress,
			String companyPhone,
			String companyEmail,
			String website,
			String locale,
			String timeZone,
			String userIdent) throws SQLException, ApplicationException {

		String sql = "update organisation set "
				+ "name = ?, "
				+ "company_name = ?, "
				+ "company_address = ?, "
				+ "company_phone = ?, "
				+ "company_email = ?, "
				+ "website = ?, "
				+ "locale = ?, "
				+ "timezone = ?, "
				+ "changed_by = ?, "
				+ "changed_ts = now() "
				+ "where id = ?";

		/*
		 * Read first so the log can say what actually changed.  A log line saying only that somebody
		 * updated the organisation is no use to whoever is asking later why the time zone moved.
		 */
		Organisation original = GeneralUtilityMethods.getOrganisation(sd, oId);

		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setString(1, HtmlSanitise.checkCleanName(name, localisation));
			pstmt.setString(2, HtmlSanitise.checkCleanName(companyName, localisation));
			pstmt.setString(3, HtmlSanitise.checkCleanName(companyAddress, localisation));
			pstmt.setString(4, HtmlSanitise.checkCleanName(companyPhone, localisation));
			pstmt.setString(5, HtmlSanitise.checkCleanName(companyEmail, localisation));
			pstmt.setString(6, website);
			pstmt.setString(7, HtmlSanitise.checkCleanName(locale, localisation));
			pstmt.setString(8, HtmlSanitise.checkCleanName(timeZone, localisation));
			pstmt.setString(9, userIdent);
			pstmt.setInt(10, oId);

			log.fine("Update organisation details: " + pstmt.toString());
			pstmt.executeUpdate();
		} finally {
			try {if (pstmt != null) {pstmt.close();} } catch (SQLException e) {	}
		}

		StringBuilder note = new StringBuilder();
		if(original != null) {
			addChange(note, "name", original.name, name);
			addChange(note, "company name", original.company_name, companyName);
			addChange(note, "address", original.company_address, companyAddress);
			addChange(note, "phone", original.company_phone, companyPhone);
			addChange(note, "email", original.company_email, companyEmail);
			addChange(note, "website", original.website, website);
			addChange(note, "locale", original.locale, locale);
			addChange(note, "time zone", original.timeZone, timeZone);
		}
		if(note.length() == 0) {
			note.append("details updated");
		}
		lm.writeLogOrganisation(sd, oId, userIdent, LogManager.ORGANISATION_UPDATE, note.toString(), 0);
	}

	private void addChange(StringBuilder note, String what, String from, String to) {
		if(from == null ? to == null : from.equals(to)) {
			return;
		}
		if(note.length() > 0) {
			note.append(", ");
		}
		note.append(what).append(": ")
				.append(from == null || from.isEmpty() ? "(none)" : from)
				.append(" to ")
				.append(to == null || to.isEmpty() ? "(none)" : to);
	}
	
	/*
	 * Create a new organisation
	 */
	public int createOrganisation(
			Connection sd,
			Organisation o,
			String userIdent,
			String bannerFileName,
			String mainFileName,
			String requestUrl,
			String basePath,
			FileItem bannerLogoItem,
			FileItem mainLogoItem,
			String email
			) throws SQLException, ApplicationException {
		
		int o_id = 0;
		
		String sqlAddOrgList = "insert into user_organisation (u_id, o_id) values (?,?)";
		PreparedStatement pstmtAddOrgList = null;
		
		String sqlCheckExists = "select id from organisation "
				+ "where lower(name) = lower(?) ";		
		PreparedStatement pstmtCheckExists = null;
		
		String sql = "insert into organisation (name, company_name, "
				+ "company_address, "
				+ "company_phone, "
				+ "company_email, "
				+ "allow_email, allow_facebook, allow_twitter, can_edit, email_task, "
				+ "changed_by, admin_email, email_type, aws_region, smtp_host, email_domain, email_user, email_password, "
				+ "email_port, default_email_content, website, locale, timezone, "
				+ "can_notify, can_use_api, can_submit, set_as_theme, e_id, ft_backward_navigation, ft_navigation, "
				+ "ft_guidance, ft_image_size, ft_send, ft_delete, "
				+ "ft_send_location, ft_pw_policy, navbar_color, can_sms, send_optin, enable_redact, limits, "
				+ "ft_high_res_video, refresh_rate, password_strength, map_source, "
				+ "ft_input_method, ft_im_ri, ft_im_acc, notification_webform, changed_ts, owner) "
				+ "values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, "
				+ "?, ?, ?, ?, ?, ?, ?, ?, "
				+ "?, ?, ?, ?, ?, ?, "
				+ "?, ?, ?, ?, ?, ?, ?, ?, ?, ?, "
				+ "?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, now(), ?)";
		PreparedStatement pstmt = null;
		
		try {
			
			Gson gson = new GsonBuilder().disableHtmlEscaping().setDateFormat("yyyy-MM-dd").create();
			o.name = o.name.trim();
			/*
			 * Check to see if this organisation name is already taken
			 */
			pstmtCheckExists = sd.prepareStatement(sqlCheckExists);
			pstmtCheckExists.setString(1,  o.name);
			log.fine("Check for existing organisations with same name " + pstmtCheckExists.toString());
			ResultSet rs = pstmtCheckExists.executeQuery();			
			if(rs.next()) {
				throw new ApplicationException(localisation.getString("msg_org_exists"));
			} 
			
			// Initialise limits
			if(o.limits == null) {
				o.limits = new HashMap<String, Integer> ();
				o.limits.put(LogManager.TRANSCRIBE, Organisation.DEFAULT_TRANSCRIBE_LIMIT);
				o.limits.put(LogManager.TRANSLATE, Organisation.DEFAULT_TRANSLATE_LIMIT);
				o.limits.put(LogManager.REKOGNITION, Organisation.DEFAULT_REKOGNITION_LIMIT);
				o.limits.put(LogManager.SENTIMENT, Organisation.DEFAULT_SENTIMENT_LIMIT);
			}
			
			pstmt = sd.prepareStatement(sql, Statement.RETURN_GENERATED_KEYS);
			pstmt.setString(1, HtmlSanitise.checkCleanName(o.name, localisation));
			pstmt.setString(2, HtmlSanitise.checkCleanName(o.company_name, localisation));
			pstmt.setString(3, HtmlSanitise.checkCleanName(o.company_address, localisation));
			pstmt.setString(4, HtmlSanitise.checkCleanName(o.company_phone, localisation));
			pstmt.setString(5, HtmlSanitise.checkCleanName(o.company_email, localisation));
			pstmt.setBoolean(6, o.allow_email);
			pstmt.setBoolean(7, o.allow_facebook);
			pstmt.setBoolean(8, o.allow_twitter);
			pstmt.setBoolean(9, o.can_edit);
			pstmt.setBoolean(10, o.email_task);
			pstmt.setString(11, HtmlSanitise.checkCleanName(userIdent, localisation));
			pstmt.setString(12, HtmlSanitise.checkCleanName(o.admin_email, localisation));
			pstmt.setString(13, o.email_type);
			pstmt.setString(14, o.aws_region);
			pstmt.setString(15, HtmlSanitise.checkCleanName(o.smtp_host, localisation));
			pstmt.setString(16, HtmlSanitise.checkCleanName(o.email_domain, localisation));
			pstmt.setString(17, HtmlSanitise.checkCleanName(o.email_user, localisation));
			pstmt.setString(18, o.email_password);
			pstmt.setInt(19, o.email_port);
			pstmt.setString(20, sanitise.cleanText(o.default_email_content));
			pstmt.setString(21, o.website);			// Allowed to have https: - leave unchecked
			pstmt.setString(22, HtmlSanitise.checkCleanName(o.locale, localisation));
			
			if(o.timeZone == null || o.timeZone.trim().length() == 0) {
				o.timeZone = "UTC";			// Default time zone for organisation
			}
			pstmt.setString(23, HtmlSanitise.checkCleanName(o.timeZone, localisation));
			
			pstmt.setBoolean(24, o.can_notify);
			pstmt.setBoolean(25, o.can_use_api);
			pstmt.setBoolean(26, o.can_submit);
			pstmt.setBoolean(27, o.appearance.set_as_theme);
			pstmt.setInt(28, o.e_id);
			pstmt.setString(29, "not set");		// backward navigation
			pstmt.setString(30, "not set");		// screen navigation
			pstmt.setString(31, "not set");		// Guidance
			pstmt.setString(32, "not set");		// image size
			pstmt.setString(33, "not set");		// send automatically
			pstmt.setString(34, "not set");		// FT delete after sending
			pstmt.setString(35, "not set");		// Send location
			pstmt.setInt(36, -1);				// Never require re-entry of FT password
			String navBarColor = o.appearance.navbar_color;
			if(navBarColor == null) {
				navBarColor =  Organisation.DEFAULT_NAVBAR_COLOR;
			}
			pstmt.setString(37,navBarColor);
			pstmt.setBoolean(38, o.can_sms);
			pstmt.setBoolean(39, o.send_optin);
			pstmt.setBoolean(40, o.enable_redact);
			pstmt.setString(41, o.limits == null ? null : gson.toJson(o.limits));
			pstmt.setString(42, "not set");		// High Resolution Video
			pstmt.setInt(43, o.refresh_rate);
			pstmt.setDouble(44, o.password_strength);
			pstmt.setString(45, HtmlSanitise.checkCleanName(o.map_source, localisation));
			pstmt.setString(46, "not set");		// send automatically
			pstmt.setInt(47, 20);		// FT Geo Recording interval
			pstmt.setInt(48, 10);		// FT Geo Accuracy distance
			pstmt.setBoolean(49, o.notification_webform);

			/*
			 * Set the owner only if this is a personal organisation.
			 * If it is being created by an organisational administrator then they do
			 * not get to keep ownership of the organisations if they lose org admin privilege, hence
			 * the owner would be set to zero.  In other words they are creating community organisations that
			 * will need to be maintained by whichever user has organisational admin privilege
			 */
			pstmt.setInt(50, GeneralUtilityMethods.hasSecurityGroup(sd, userIdent, Authorise.ORG_ID) ? 0 : GeneralUtilityMethods.getUserId(sd, userIdent));
			log.fine("Insert organisation: " + pstmt.toString());
			pstmt.executeUpdate();
			
			rs = pstmt.getGeneratedKeys();
            if (rs.next()) {
            	o_id = rs.getInt(1);
            }
            rs.close();
            
			// Save the banner logo, if it has been passed
			if(bannerFileName != null) {			
				writeLogo(bannerFileName, bannerLogoItem, o_id, basePath, userIdent, requestUrl, "bannerLogo");
	        } 
			// Save the main logo, if it has been passed
			if(mainFileName != null) {			
				writeLogo(mainFileName, mainLogoItem, o_id, basePath, userIdent, requestUrl, "mainLogo");
			} 
			// Add this new organisation to the requesting users list of organisations
			if(userIdent != null) {
				int u_id = GeneralUtilityMethods.getUserId(sd, userIdent);
				if(u_id > 0) {
					pstmtAddOrgList = sd.prepareStatement(sqlAddOrgList);
					pstmtAddOrgList.setInt(1, u_id);
					pstmtAddOrgList.setInt(2, o_id);
					pstmtAddOrgList.executeUpdate();	
				}
			}
	            
		} finally {
			
			try {if (pstmt != null) {pstmt.close();} } catch (SQLException e) {}
			try {if (pstmtCheckExists != null) {pstmtCheckExists.close();} } catch (SQLException e) {}
			try {if (pstmtAddOrgList != null) {pstmtAddOrgList.close();} } catch (SQLException e) {}	
		}
		
		return o_id;
		
	}
	
	public void writeLogo( 
			String fileName, 
			FileItem logoItem,
			int oId,
			String basePath,
			String userIdent,
			String requestUrl,
			String storageName) {
		
		MediaInfo mediaInfo = new MediaInfo();
		mediaInfo.setFolder(basePath, userIdent, oId, true);				 
		mediaInfo.setServer(requestUrl);
		
		String folderPath = mediaInfo.getPath();
		fileName = mediaInfo.getFileName(fileName);
		if(folderPath != null) {						
			String filePath = folderPath + "/" + storageName;
		    File savedFile = new File(filePath);
		    log.fine("Saving file to: " + filePath);
		    try {
				logoItem.write(savedFile.toPath());
				savedFile.setReadable(true);
				savedFile.setWritable(true);
				
				// Set access writes to the new file
				Process proc = Runtime.getRuntime().exec(new String [] {"/bin/sh", "-c", "chmod -R 777 " + filePath});
				int code = proc.waitFor();					        	
				if(code > 0) {
					int len;
					if ((len = proc.getErrorStream().available()) > 0) {
						byte[] buf = new byte[len];
						proc.getErrorStream().read(buf);
						log.fine("Command error:\t\"" + new String(buf) + "\"");
					}
				} else {
					int len;
					if ((len = proc.getInputStream().available()) > 0) {
						byte[] buf = new byte[len];
						proc.getInputStream().read(buf);
						log.fine("Completed setting access rights to new file process:\t\"" + new String(buf) + "\"");
					}
				}
	            
			} catch (Exception e) {
				e.printStackTrace();
			}
            
		} else {
			log.log(Level.SEVERE, "Media folder not found");
		}
	}
	
	public void deleteLogo( 		
			int oId,
			String basePath,
			String userIdent,
			String requestUrl,
			String storageName) {
		
		MediaInfo mediaInfo = new MediaInfo();
		mediaInfo.setFolder(basePath, userIdent, oId, true);				 
		mediaInfo.setServer(requestUrl);
		
		String folderPath = mediaInfo.getPath();

		if(folderPath != null) {						
			String filePath = folderPath + "/" + storageName;
		    File savedFile = new File(filePath);
		    log.fine("Deleting file: " + filePath);
		    savedFile.delete();
		            
		} else {
			log.log(Level.SEVERE, "Logo to delete not found");
		}
	}

	public void updateSensitiveData( 
			Connection sd, 
			int oId,
			SensitiveData sensitiveData) throws SQLException {
		
		String sql = "update organisation set "
				+ "sensitive_data = ? "
				+ "where id = ?";
		PreparedStatement pstmt = null;
		
		try {
			Gson gson=  new GsonBuilder().disableHtmlEscaping().setDateFormat("yyyy-MM-dd").create();
			String data = gson.toJson(sensitiveData);
			
			pstmt = sd.prepareStatement(sql);
			pstmt.setString(1, data);
			pstmt.setInt(2, oId);
			pstmt.executeUpdate();
		} finally {
			if(pstmt != null) {try{pstmt.close();}catch(Exception e) {}}
		}
	}
	
	public void updateOtherOrgData( 
			Connection sd, 
			int oId,
			OtherOrgData otherData,
			boolean isSecurityManager,
			String userIdent) throws SQLException, ApplicationException {

		// Password strength, required two factor and redactions are security settings
		boolean setPasswordStrength = isSecurityManager;
		
		// A setting the client did not send keeps its current value
		Organisation current = GeneralUtilityMethods.getOrganisation(sd, oId);
		if(current == null) {
			throw new ApplicationException("Organisation not found: " + oId);
		}
		if(otherData.locale == null) otherData.locale = current.locale;
		if(otherData.timeZone == null) otherData.timeZone = current.timeZone;
		if(otherData.map_source == null) otherData.map_source = current.map_source;
		if(otherData.can_edit == null) otherData.can_edit = current.can_edit;
		if(otherData.send_optin == null) otherData.send_optin = current.send_optin;
		if(!isSecurityManager || otherData.enable_redact == null) otherData.enable_redact = current.enable_redact;
		if(otherData.notification_webform == null) otherData.notification_webform = current.notification_webform;
		if(otherData.password_strength == null) setPasswordStrength = false;
		if(!isSecurityManager || otherData.two_factor_required == null) otherData.two_factor_required = current.two_factor_required;
		boolean twoFactorChanged = otherData.two_factor_required != current.two_factor_required;

		String sql = "update organisation set "
				+ "locale = ?, "
				+ "timezone = ?, "
				+ "map_source = ?, "
				+ "can_edit = ?, "
				+ "send_optin = ?, "
				+ "enable_redact = ?, "
				+ "notification_webform = ?, "
				+ (setPasswordStrength ? "password_strength = ?, " : "")
				+ "two_factor_required = ?, "
				+ "changed_by = ?, "
				+ "changed_ts = now() "
				+ "where id = ?";
		PreparedStatement pstmt = null;

		try {
			int idx = 1;
			pstmt = sd.prepareStatement(sql);
			pstmt.setString(idx++, HtmlSanitise.checkCleanName(otherData.locale, localisation));
			pstmt.setString(idx++, HtmlSanitise.checkCleanName(otherData.timeZone, localisation));
			pstmt.setString(idx++, HtmlSanitise.checkCleanName(otherData.map_source, localisation));
			pstmt.setBoolean(idx++, otherData.can_edit);
			pstmt.setBoolean(idx++, otherData.send_optin);
			pstmt.setBoolean(idx++, otherData.enable_redact);
			pstmt.setBoolean(idx++, otherData.notification_webform);
			if(setPasswordStrength) {
				pstmt.setInt(idx++, otherData.password_strength);
			}
			pstmt.setBoolean(idx++, otherData.two_factor_required);
			pstmt.setString(idx++, userIdent);
			pstmt.setInt(idx++, oId);
			log.fine("Update other organisation data: " + pstmt.toString());
			pstmt.executeUpdate();
		} finally {
			if(pstmt != null) {try{pstmt.close();}catch(Exception e) {}}
		}

		if(twoFactorChanged) {
			TwoFactorSession.clearStaleDueDates(sd);
			lm.writeLogOrganisation(sd, oId, userIdent, LogManager.TWO_FACTOR,
					localisation.getString(otherData.two_factor_required ? "c_2fa_log_org_on" : "c_2fa_log_org_off"), 0);
		}
	}

	
	public MySensitiveData getMySensitiveData( 
			Connection sd, 
			String user) throws SQLException {
		
		MySensitiveData msd = new MySensitiveData();
		
		String sql = "select sensitive_data "
				+ "from organisation "
				+ "where "
				+ "id = (select o_id from users where ident = ?)";	
		PreparedStatement pstmt = null;
		
		try {
			pstmt = sd.prepareStatement(sql);	
			pstmt.setString(1, user);
			ResultSet rs = pstmt.executeQuery();
			
			Gson gson = new GsonBuilder().disableHtmlEscaping().create();
			if(rs.next()) {
				SensitiveData sensData = gson.fromJson(rs.getString(1), SensitiveData.class);
				if(sensData != null && sensData.signature != null && !sensData.signature.equals("none")) {
					if(sensData.signature.equals("admin_only")) {
						boolean isAdmin = GeneralUtilityMethods.hasSecurityGroup(sd, user, Authorise.ADMIN_ID);
						if(!isAdmin) {
							msd.signature = true;
						}
					}
				}
			}
			
		} finally {
			if(pstmt != null) {try{pstmt.close();}catch(Exception e) {}}
		}
		return msd;
	}
	
	/*
	 * Get webform options
	 */
	public WebformOptions getWebform(Connection sd, String user) throws SQLException {
		
		WebformOptions webform = null;
		
		Gson gson = new GsonBuilder().disableHtmlEscaping().create();
		
		String sql = "select webform "
				+ "from organisation "
				+ "where "
				+ "id = (select o_id from users where ident = ?)";
	
		PreparedStatement pstmt = null;
		
		try {
			pstmt = sd.prepareStatement(sql);	
			pstmt.setString(1, user);
					
			log.fine("Get organisation webform options: " + pstmt.toString());
			ResultSet rs = pstmt.executeQuery();
			
			if(rs.next()) {
				
				String wfString =  rs.getString("webform");
				if(wfString != null && wfString.trim().startsWith("{")) {
					webform = gson.fromJson(rs.getString("webform"), WebformOptions.class);
				}									
			} 
			if(webform == null) {
				webform = new WebformOptions();
			}
			
		} finally {			
			try {if (pstmt != null) {pstmt.close();} } catch (SQLException e) {	}	
		}
		
		return webform;
	}
	
	/*
	 * Get appearance options
	 */
	public AppearanceOptions getAppearance(Connection sd, String user) throws SQLException {
		
		String sql = "select set_as_theme, navbar_color, navbar_text_color, css "
				+ "from organisation "
				+ "where "
				+ "id = (select o_id from users where ident = ?)";
	
		PreparedStatement pstmt = null;
		
		AppearanceOptions ao = new AppearanceOptions();
		try {
			pstmt = sd.prepareStatement(sql);	
			pstmt.setString(1, user);
					
			log.fine("Get organisation appearance options: " + pstmt.toString());
			ResultSet rs = pstmt.executeQuery();
			
			if(rs.next()) {
				
				ao.set_as_theme = rs.getBoolean(1);
				ao.navbar_color = rs.getString(2);
				ao.navbar_text_color = rs.getString(3);
				ao.css = rs.getString(4);
			} 
			if(ao.navbar_color == null) {
				ao.navbar_color = Organisation.DEFAULT_NAVBAR_COLOR;
			}
			if(ao.navbar_text_color == null) {
				ao.navbar_text_color = Organisation.DEFAULT_NAVBAR_TEXT_COLOR;
			}
			
		} finally {			
			try {if (pstmt != null) {pstmt.close();} } catch (SQLException e) {	}	
		}
		
		return ao;
	}
	
	
}
