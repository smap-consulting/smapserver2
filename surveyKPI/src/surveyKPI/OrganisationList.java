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

import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.DELETE;
import jakarta.ws.rs.FormParam;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.Application;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.Response.Status;

import org.apache.commons.fileupload2.core.FileItem;
import org.apache.commons.fileupload2.core.FileUploadException;
import org.apache.commons.fileupload2.core.DiskFileItemFactory;
import org.apache.commons.fileupload2.jakarta.servlet6.JakartaServletFileUpload;
import org.apache.commons.io.FileUtils;
import org.smap.sdal.Utilities.ApplicationException;
import org.smap.sdal.Utilities.AuthorisationException;
import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.Utilities.HtmlSanitise;
import org.smap.sdal.Utilities.SDDataSource;
import org.smap.sdal.Utilities.Secrets;
import org.smap.sdal.managers.AuditManager;
import org.smap.sdal.managers.CssManager;
import org.smap.sdal.managers.CsvTableManager;
import org.smap.sdal.managers.LogManager;
import org.smap.sdal.managers.OrganisationManager;
import org.smap.sdal.managers.ResourceManager;
import org.smap.sdal.managers.UserManager;
import org.smap.sdal.model.AppearanceOptions;
import org.smap.sdal.model.DeviceSettings;
import org.smap.sdal.model.EmailSettings;
import org.smap.sdal.model.Organisation;
import org.smap.sdal.model.OrgAccessData;
import org.smap.sdal.model.OtherOrgData;
import org.smap.sdal.model.Project;
import org.smap.sdal.model.SensitiveData;
import org.smap.sdal.model.User;
import org.smap.sdal.model.WebformOptions;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.reflect.TypeToken;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Type;
import java.sql.*;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.ResourceBundle;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/*
 * Returns a list of all projects that are in the same organisation as the user making the request
 */
@Path("/organisationList")
public class OrganisationList extends Application {
	
	Authorise a = null;
	Authorise aAdminAnalyst = null;
	Authorise aAdmin = null;
	Authorise aAdminOrg = null;
	Authorise aSecurity = null;
	Authorise aAdminOrgSecurity = null;

	private static Logger log =
			 Logger.getLogger(OrganisationList.class.getName());
	
	LogManager lm = new LogManager();		// Application log
	
	private HtmlSanitise sanitise = new HtmlSanitise();
	
	public OrganisationList() {
		
		a = new Authorise(null, Authorise.ORG);
		
		ArrayList<String> authorisations = new ArrayList<String> ();	
		authorisations.add(Authorise.ORG);
		authorisations.add(Authorise.ADMIN);
		aAdminOrg = new Authorise(authorisations, null);
		
		authorisations = new ArrayList<String> ();	
		authorisations.add(Authorise.ANALYST);
		authorisations.add(Authorise.ADMIN);
		aAdminAnalyst = new Authorise(authorisations, null);
		
		aAdmin = new Authorise(null, Authorise.ADMIN);
		
		aSecurity = new Authorise(null, Authorise.SECURITY);
		
		authorisations = new ArrayList<String> ();	
		authorisations.add(Authorise.ORG);
		authorisations.add(Authorise.ADMIN);
		authorisations.add(Authorise.SECURITY);
		aAdminOrgSecurity = new Authorise(authorisations, null);
	}
	
	@GET
	@Produces("application/json")
	public Response getOrganisations(@Context HttpServletRequest request,
			@QueryParam("enterprise") int e_id) { 

		Response response = null;
		
		// Authorisation - Access
		Connection sd = SDDataSource.getConnection("surveyKPI-OrganisationList-getOrganisations");
		aAdminOrg.isAuthorised(sd, request, request.getRemoteUser());
		// End Authorisation
		
		PreparedStatement pstmt = null;
		ArrayList<Organisation> organisations = new ArrayList<Organisation> ();
		
		try {
			
			if(e_id > 0) {
				// Check that the user is an enterprise administrator
				if(!GeneralUtilityMethods.hasSecurityGroup(sd, request.getRemoteUser(), Authorise.ENTERPRISE_ID)) {
					e_id = 0;
				}
			}
			
			// Use the users enterprise id if one was not specified
			if(e_id == 0) {
				e_id = GeneralUtilityMethods.getEnterpriseId(sd, request, request.getRemoteUser());
			}
			
			// Add a restriction to personal organsiations if the user is not an org administrator
			int personalUserId = GeneralUtilityMethods.hasSecurityGroup(sd, request.getRemoteUser(), Authorise.ORG_ID) ? 0 : GeneralUtilityMethods.getUserId(sd, request, request.getRemoteUser());

			ResultSet resultSet = null;
			Gson gson = new GsonBuilder().disableHtmlEscaping().create();
			
			/*
			 * Get the organisations
			 */
			StringBuilder sql = new StringBuilder("select id, name, "
					+ "company_name, "
					+ "company_address, "
					+ "company_phone, "
					+ "company_email, "
					+ "allow_email, "
					+ "allow_facebook, "
					+ "allow_twitter, "
					+ "can_edit, "
					+ "can_notify, "
					+ "can_use_api, "
					+ "can_submit, "
					+ "can_sms, "
					+ "send_optin, "
					+ "enable_redact, "
					+ "set_as_theme, "
					+ "navbar_color,"
					+ "navbar_text_color, "
					+ "email_task, "
					+ "notification_webform, "
					+ "changed_by, "
					+ "changed_ts,"
					+ "admin_email, "
					+ "email_type, "
					+ "aws_region, "
					+ "smtp_host, "
					+ "email_domain, "
					+ "email_user, "
					+ "email_password, "
					+ "email_port, "
					+ "default_email_content, "
					+ "website, "
					+ "locale,"
					+ "timezone,"
					+ "server_description,"
					+ "limits,"
					+ "refresh_rate, "
					+ "password_strength,"
					+ "map_source "
					+ "from organisation "
					+ "where organisation.e_id = ? ");			
			
			if(personalUserId > 0) {
				sql.append("and organisation.owner = ? ");
			}
			sql.append("order by name asc");
			
			int idx = 1;
			pstmt = sd.prepareStatement(sql.toString());
			pstmt.setInt(idx++, e_id);
			if(personalUserId > 0) {
				pstmt.setInt(idx++, personalUserId);
			}
			log.info("Get organisation list: " + pstmt.toString());
			resultSet = pstmt.executeQuery();
			
			while(resultSet.next()) {
				Organisation org = new Organisation();
				org.id = resultSet.getInt("id");
				org.name = resultSet.getString("name");
				org.company_name = resultSet.getString("company_name");
				org.company_address = resultSet.getString("company_address");
				org.company_phone = resultSet.getString("company_phone");
				org.company_email = resultSet.getString("company_email");
				org.allow_email = resultSet.getBoolean("allow_email");
				org.allow_facebook = resultSet.getBoolean("allow_facebook");
				org.allow_twitter = resultSet.getBoolean("allow_twitter"); 
				org.can_edit = resultSet.getBoolean("can_edit");
				org.can_notify = resultSet.getBoolean("can_notify");
				org.can_use_api = resultSet.getBoolean("can_use_api");
				org.can_submit = resultSet.getBoolean("can_submit");
				org.can_sms = resultSet.getBoolean("can_sms");
				org.send_optin = resultSet.getBoolean("send_optin");
				org.enable_redact = resultSet.getBoolean("enable_redact");
				org.appearance.set_as_theme = resultSet.getBoolean("set_as_theme");
				org.appearance.navbar_color = resultSet.getString("navbar_color");
				org.appearance.navbar_text_color = resultSet.getString("navbar_text_color");
				org.email_task = resultSet.getBoolean("email_task");
				org.notification_webform = resultSet.getBoolean("notification_webform");
				org.changed_by = resultSet.getString("changed_by");
				org.changed_ts = resultSet.getString("changed_ts");
				org.admin_email = resultSet.getString("admin_email");
				org.email_type = resultSet.getString("email_type");
				org.aws_region = resultSet.getString("aws_region");
				org.smtp_host = resultSet.getString("smtp_host");
				org.email_domain = resultSet.getString("email_domain");
				org.email_user = resultSet.getString("email_user");
				org.email_password = Secrets.hide(resultSet.getString("email_password"));		// Never sent to the browser
				org.email_port = resultSet.getInt("email_port");
				org.default_email_content = resultSet.getString("default_email_content");
				org.website = resultSet.getString("website");
				org.locale = resultSet.getString("locale");
				if(org.locale == null) {
					org.locale = "en";	// Default english
				}
				org.timeZone = resultSet.getString("timeZone");
				if(org.timeZone == null) {
					org.timeZone = "UTC";
				}
				org.server_description = resultSet.getString("server_description");
				
				String limits = resultSet.getString("limits");
				org.limits = (limits == null) ? null : gson.fromJson(limits, new TypeToken<HashMap<String, Integer>>() {}.getType());	
				org.refresh_rate = resultSet.getInt("refresh_rate");
				org.password_strength = resultSet.getInt("password_strength");
				org.map_source = resultSet.getString("map_source");
				organisations.add(org);
			}
	
			String resp = gson.toJson(organisations);
			response = Response.ok(resp).build();
			
				
		} catch (Exception e) {
			
			log.log(Level.SEVERE,"Error: ", e);
		    response = Response.serverError().build();
		    
		} finally {
			try {if (pstmt != null) {pstmt.close();} } catch (SQLException e) {}
			SDDataSource.closeConnection("surveyKPI-OrganisationList-getOrganisations", sd);
		}

		return response;
	}
	
	/*
	 * Update the organisation details or create a new organisation
	 */
	@POST
	public Response updateOrganisation(@Context HttpServletRequest request, @FormParam("settings") String settings) throws Exception { 
		
		// Check for Ajax and reject if not
		if (!"XMLHttpRequest".equals(request.getHeader("X-Requested-With")) ){
			log.info("Error: Non ajax request");
	        throw new AuthorisationException();   
		} 
		
		Response response = null;
		
		// Authorisation - Access
		Connection sd = SDDataSource.getConnection("surveyKPI-OrganisationList-updateOrganisation");
		aAdminOrg.isAuthorised(sd, request, request.getRemoteUser());
		// End Authorisation

		try {
			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
			
			Type type = new TypeToken<ArrayList<Organisation>>(){}.getType();		
			ArrayList<Organisation> oArray = new Gson().fromJson(settings, type);
				
			String requestUrl = request.getRequestURL().toString();
			String userIdent = request.getRemoteUser();
			String basePath = GeneralUtilityMethods.getBasePath(request);
				
			OrganisationManager om = new OrganisationManager(localisation);
			for(int i = 0; i < oArray.size(); i++) {
				Organisation o = oArray.get(i);
				
				if(o.timeZone != null && !o.timeZone.equals("UTC")) {
					if(!GeneralUtilityMethods.isValidTimezone(sd, o.timeZone)) {
						throw new ApplicationException("Invalid Timezone: " + o.timeZone);
					}
				}
				if(o.id == -1) {
					// New organisation
						
					o.e_id = GeneralUtilityMethods.getEnterpriseId(sd, request, request.getRemoteUser());
					o.email_password = Secrets.keep(o.email_password, null);		// A placeholder copied from another organisation is not a password

					/*
					 * An administrator who is not an organisation administrator creates a personal organisation.
					 * Its access settings are copied from their current organisation, not taken from the request,
					 * otherwise creating an organisation would get around the restrictions on the current one
					 */
					if(!GeneralUtilityMethods.hasSecurityGroup(sd, userIdent, Authorise.ORG_ID)) {
						int currentOrgId = GeneralUtilityMethods.getOrganisationId(sd, request, userIdent);
						Organisation current = GeneralUtilityMethods.getOrganisation(sd, currentOrgId);
						if(current == null) {
							throw new ApplicationException("Organisation not found: " + currentOrgId);
						}
						o.can_notify = current.can_notify;
						o.can_use_api = current.can_use_api;
						o.can_submit = current.can_submit;
						o.can_sms = current.can_sms;
						o.email_task = current.email_task;
						o.refresh_rate = current.refresh_rate;
						o.limits = current.limits;
					}

					om.createOrganisation(
							sd, 
							o, 
							userIdent, 
							null,
							null,
							requestUrl,
							basePath,
							null,
							null,
							null);
					
						 
				} else {
					// Existing organisation

					aAdminOrg.isOrganisationInEnterprise(sd, request.getRemoteUser(), o.id);
					aAdminOrg.canUserUpdateOrganisation(sd, request.getRemoteUser(), o.id);
					
					/*
					 * Only the descriptive details are edited here.  Other settings are edited in the
					 * settings page and are left as they are
					 */
					Organisation original = GeneralUtilityMethods.getOrganisation(sd, o.id);
					if(original == null) {
						throw new ApplicationException("Organisation not found: " + o.id);
					}
					om.updateOrganisationDetails(
							sd, 
							o.id,
							o.name,
							o.company_name,
							o.company_address,
							o.company_phone,
							o.company_email,
							original.website,
							original.locale,
							original.timeZone,
							userIdent);	
				}
			
				response = Response.ok().build();
			}
				
		} catch (SQLException e) {
			String state = e.getSQLState();
			log.info("Update Organisation: sql state:" + state);
			if(state.startsWith("23")) {
				response = Response.status(Status.CONFLICT).entity(e.getMessage()).build();
			} else {
				response = Response.serverError().entity(e.getMessage()).build();
				log.log(Level.SEVERE,"Error", e);
			}
		} catch (FileUploadException ex) {
			response = Response.serverError().entity(ex.getMessage()).build();
			log.log(Level.SEVERE,"Error", ex);
			
		} catch (ApplicationException ax) {
			response = Response.serverError().entity(ax.getMessage()).build();
			
		} finally {
			
			SDDataSource.closeConnection("surveyKPI-OrganisationList-updateOrganisation", sd);
		}
		
		return response;
	}
	
	/*
	 * Update the sensitive data for for an organisation
	 */
	@POST
	@Path("/sensitive")
	public Response updateOrganisationSensitiveData(@Context HttpServletRequest request, @FormParam("sensitive") String sensitive) { 
		
		// Check for Ajax and reject if not
		if (!"XMLHttpRequest".equals(request.getHeader("X-Requested-With")) ){
			log.info("Error: Non ajax request");
	        throw new AuthorisationException();   
		} 
		
		Response response = null;	
		
		String connectionString = "surveyKPI-updateSensitiveData";
		// Authorisation - Access
		Connection sd = SDDataSource.getConnection(connectionString);
		aSecurity.isAuthorised(sd, request, request.getRemoteUser());
		// End Authorisation

		try {
			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
			
			SensitiveData sensitiveData = new Gson().fromJson(sensitive, SensitiveData.class);	
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());		
			OrganisationManager om = new OrganisationManager(localisation);
			om.updateSensitiveData(sd, oId, sensitiveData);		
			
			response = Response.ok().build();
				
		} catch (SQLException e) {
			response = Response.serverError().entity(e.getMessage()).build();
			log.log(Level.SEVERE,"Error", e);
		} finally {
			
			SDDataSource.closeConnection(connectionString, sd);
		}
		
		return response;
	}
	
	/*
	 * Update miscellaneous data for an organisation
	 */
	@POST
	@Path("/other")
	public Response updateOtherSensitiveData(@Context HttpServletRequest request, @FormParam("other") String other) { 
			
		// Check for Ajax and reject if not
		if (!"XMLHttpRequest".equals(request.getHeader("X-Requested-With")) ){
			log.info("Error: Non ajax request");
	        throw new AuthorisationException();   
		} 
		
		Response response = null;	
		
		String connectionString = "surveyKPI-updateOtherData";
		// Authorisation - Access
		Connection sd = SDDataSource.getConnection(connectionString);
		aAdminOrgSecurity.isAuthorised(sd, request, request.getRemoteUser());
		// End Authorisation

		try {
			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
			
			OtherOrgData otherData = new Gson().fromJson(other, OtherOrgData.class);	
			if(otherData == null) {
				throw new ApplicationException("No settings sent");
			}
			/*
			 * A security manager who is not an administrator can only set the security settings,
			 * everything else is left as it is
			 */
			if(!GeneralUtilityMethods.hasSecurityGroup(sd, request.getRemoteUser(), Authorise.ADMIN_ID)
					&& !GeneralUtilityMethods.hasSecurityGroup(sd, request.getRemoteUser(), Authorise.ORG_ID)) {
				Integer strength = otherData.password_strength;
				Boolean twoFactor = otherData.two_factor_required;
				Boolean redact = otherData.enable_redact;
				otherData = new OtherOrgData();
				otherData.password_strength = strength;
				otherData.two_factor_required = twoFactor;
				otherData.enable_redact = redact;
			}
			
			if(otherData.timeZone != null && !otherData.timeZone.equals("UTC")
					&& !GeneralUtilityMethods.isValidTimezone(sd, otherData.timeZone)) {
				throw new ApplicationException("Invalid Timezone: " + otherData.timeZone);
			}
			
			// Password strength, required two factor and redactions are security settings
			boolean setPasswordStrength = GeneralUtilityMethods.hasSecurityGroup(sd, request.getRemoteUser(), Authorise.SECURITY_ID);
			
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());		
			OrganisationManager om = new OrganisationManager(localisation);
			om.updateOtherOrgData(sd, oId, otherData, setPasswordStrength, request.getRemoteUser());		
			
			response = Response.ok().build();
				
		} catch (SQLException e) {
			response = Response.serverError().entity(e.getMessage()).build();
			log.log(Level.SEVERE,"Error", e);
		} catch (ApplicationException e) {
			response = Response.serverError().entity(e.getMessage()).build();
		} catch (Exception e) {
			response = Response.serverError().entity(e.getMessage()).build();
			log.log(Level.SEVERE,"Error", e);
		} finally {
			
			SDDataSource.closeConnection(connectionString, sd);
		}
		
		return response;
	}
	
	/*
	 * Get the settings for the user's organisation that only an organisation administrator can change
	 */
	@GET
	@Path("/access")
	public Response getAccessSettings(@Context HttpServletRequest request) {
		Response response = null;
		
		String connectionString = "surveyKPI-OrganisationList-getAccessSettings";
		
		// Authorisation - Access
		Connection sd = SDDataSource.getConnection(connectionString);
		a.isAuthorised(sd, request, request.getRemoteUser());
		// End Authorisation
		
		Gson gson = new GsonBuilder().disableHtmlEscaping().create();
		
		try {
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());
			Organisation o = GeneralUtilityMethods.getOrganisation(sd, oId);
			if(o != null) {
				OrgAccessData data = new OrgAccessData();
				data.can_notify = o.can_notify;
				data.can_use_api = o.can_use_api;
				data.can_submit = o.can_submit;
				data.can_sms = o.can_sms;
				data.email_task = o.email_task;
				data.refresh_rate = o.refresh_rate;
				data.limits = o.limits;
				
				response = Response.ok(gson.toJson(data)).build();
			} else {
				response = Response.serverError().entity("{}").build();
			}
		} catch (SQLException e) {
			log.log(Level.SEVERE, "Exception", e);
			response = Response.serverError().entity(e.getMessage()).build();
		} finally {			
			SDDataSource.closeConnection(connectionString, sd);
		}
		
		return response;
	}
	
	/*
	 * Update the settings for the user's organisation that only an organisation administrator can change
	 */
	@POST
	@Path("/access")
	public Response updateAccessSettings(@Context HttpServletRequest request, @FormParam("access") String access) { 
			
		// Check for Ajax and reject if not
		if (!"XMLHttpRequest".equals(request.getHeader("X-Requested-With")) ){
			log.info("Error: Non ajax request");
	        throw new AuthorisationException();   
		} 
		
		Response response = null;	
		
		String connectionString = "surveyKPI-updateAccessSettings";
		// Authorisation - Access
		Connection sd = SDDataSource.getConnection(connectionString);
		a.isAuthorised(sd, request, request.getRemoteUser());
		// End Authorisation

		try {
			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
			
			OrgAccessData accessData = new Gson().fromJson(access, OrgAccessData.class);	
			if(accessData == null) {
				throw new ApplicationException("No settings sent");
			}
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());		
			OrganisationManager om = new OrganisationManager(localisation);
			om.updateOrganisationAccess(sd, oId, accessData, request.getRemoteUser(), request.getServerName());		
			
			response = Response.ok().build();
				
		} catch (SQLException e) {
			response = Response.serverError().entity(e.getMessage()).build();
			log.log(Level.SEVERE,"Error", e);
		} catch (ApplicationException e) {
			response = Response.serverError().entity(e.getMessage()).build();
		} finally {
			
			SDDataSource.closeConnection(connectionString, sd);
		}
		
		return response;
	}
	
	@GET
	@Path("/device")
	public Response getDeviceSettings(@Context HttpServletRequest request) {
		Response response = null;
		
		String connectionString = "surveyKPI-OrganisationList-getDeviceSettings";
		
		// Authorisation - Access
		Connection sd = SDDataSource.getConnection(connectionString);
		aAdminAnalyst.isAuthorised(sd, request, request.getRemoteUser());
		// End Authorisation
		
		String sql = "select ft_delete, ft_send_location, ft_odk_style_menus, "
				+ "ft_specify_instancename, ft_mark_finalized,"
				+ "ft_prevent_disable_track, ft_enable_geofence, ft_admin_menu, "
				+ "ft_exit_track_menu, "
				+ "ft_bg_stop_menu, "
				+ "ft_review_final, "
				+ "ft_force_token, "
				+ "ft_send, "
				+ "ft_number_tasks, ft_image_size, ft_backward_navigation,"
				+ "ft_navigation,"
				+ "ft_pw_policy,"
				+ "ft_high_res_video,"
				+ "ft_guidance,"
				+ "ft_server_menu,"
				+ "ft_meta_menu,"
				+ "ft_input_method,"
				+ "ft_im_ri,"
				+ "ft_im_acc,"
				+ "ft_offline_maps "
				+ "from organisation "
				+ "where "
				+ "id = (select o_id from users where ident = ?)";
	
		PreparedStatement pstmt = null;
		
		try {
			pstmt = sd.prepareStatement(sql);	
			pstmt.setString(1, request.getRemoteUser());
					
			log.info("Get organisation device details: " + pstmt.toString());
			ResultSet rs = pstmt.executeQuery();
			
			if(rs.next()) {
				DeviceSettings d = new DeviceSettings();
				d.ft_delete = rs.getString("ft_delete");
				d.ft_send_location = rs.getString("ft_send_location");
				d.ft_odk_style_menus = rs.getBoolean("ft_odk_style_menus");
				d.ft_specify_instancename = rs.getBoolean("ft_specify_instancename");
				d.ft_mark_finalized = rs.getBoolean("ft_mark_finalized");
				d.ft_prevent_disable_track = rs.getBoolean("ft_prevent_disable_track");
				d.ft_enable_geofence = rs.getBoolean("ft_enable_geofence");
				d.ft_admin_menu = rs.getBoolean("ft_admin_menu");
				d.ft_exit_track_menu = rs.getBoolean("ft_exit_track_menu");
				d.ft_bg_stop_menu = rs.getBoolean("ft_bg_stop_menu");
				d.ft_review_final = rs.getBoolean("ft_review_final");
				d.ft_force_token = rs.getBoolean("ft_force_token");
				d.ft_send = rs.getString("ft_send");
				d.ft_number_tasks = rs.getInt("ft_number_tasks");
				d.ft_image_size = rs.getString("ft_image_size");
				d.ft_backward_navigation = rs.getString("ft_backward_navigation");
				d.ft_navigation = rs.getString("ft_navigation");
				d.ft_pw_policy = rs.getInt("ft_pw_policy");
				d.ft_high_res_video = rs.getString("ft_high_res_video");
				d.ft_guidance = rs.getString("ft_guidance");
				d.ft_server_menu = rs.getBoolean("ft_server_menu");
				d.ft_meta_menu = rs.getBoolean("ft_meta_menu");
				d.ft_input_method = rs.getString("ft_input_method");
				d.ft_im_ri = rs.getInt("ft_im_ri");
				d.ft_im_acc = rs.getInt("ft_im_acc");
				d.ft_offline_maps = rs.getBoolean("ft_offline_maps");

				Gson gson = new GsonBuilder().disableHtmlEscaping().create();
				String resp = gson.toJson(d);
				response = Response.ok(resp).build();
			} else {
				response = Response.serverError().entity("Organisation device details not found").build();
			}
			
		} catch (SQLException e) {
			log.log(Level.SEVERE, "Exception", e);
			response = Response.serverError().entity(e.getMessage()).build();
		} finally {			
			try {if (pstmt != null) {pstmt.close();} } catch (SQLException e) {	}	
			SDDataSource.closeConnection(connectionString, sd);
		}
		
		return response;
	}
	
	@GET
	@Path("/email")
	public Response getEmailSettings(@Context HttpServletRequest request) {
		Response response = null;
		
		String connectionString = "surveyKPI-OrganisationList-getEmailSettings";
		
		// Authorisation - Access
		Connection sd = SDDataSource.getConnection(connectionString);
		aAdminAnalyst.isAuthorised(sd, request, request.getRemoteUser());
		// End Authorisation
		
		String sql = "select email_type, aws_region, admin_email, smtp_host, email_domain, "
				+ "email_user, email_password,"
				+ "email_port, default_email_content,"
				+ "server_description "
				+ "from organisation "
				+ "where "
				+ "id = (select o_id from users where ident = ?)";
	
		PreparedStatement pstmt = null;
		
		try {
			pstmt = sd.prepareStatement(sql);	
			pstmt.setString(1, request.getRemoteUser());
					
			log.info("Get organisation email details: " + pstmt.toString());
			ResultSet rs = pstmt.executeQuery();
			
			if(rs.next()) {
				EmailSettings e = new EmailSettings();
				e.email_type = rs.getString("email_type");
				e.aws_region = rs.getString("aws_region");
				e.admin_email = rs.getString("admin_email");
				e.smtp_host = rs.getString("smtp_host");
				e.email_domain = rs.getString("email_domain");
				e.email_user = rs.getString("email_user");
				e.email_password = Secrets.hide(rs.getString("email_password"));		// Never sent to the browser
				e.email_port = rs.getInt("email_port");
				e.default_email_content  = rs.getString("default_email_content");
				e.server_description = rs.getString("server_description");
				
				
				Gson gson = new GsonBuilder().disableHtmlEscaping().create();
				String resp = gson.toJson(e);
				response = Response.ok(resp).build();
			} else {
				response = Response.serverError().entity("Email settings not found").build();
			}
			
		} catch (SQLException e) {
			log.log(Level.SEVERE, "Exception", e);
			response = Response.serverError().entity(e.getMessage()).build();
		} finally {			
			try {if (pstmt != null) {pstmt.close();} } catch (SQLException e) {	}	
			SDDataSource.closeConnection(connectionString, sd);
		}
		
		return response;
	}
	
	@GET
	@Path("/webform")
	public Response getWebformSettings(@Context HttpServletRequest request) {
		Response response = null;
		
		String connectionString = "surveyKPI-OrganisationList-getWebformSettings";
		
		// Authorisation - Access
		Connection sd = SDDataSource.getConnection(connectionString);
		aAdminAnalyst.isAuthorised(sd, request, request.getRemoteUser());
		// End Authorisation
		
		Gson gson = new GsonBuilder().disableHtmlEscaping().create();

		try {
			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
			
			OrganisationManager om = new OrganisationManager(localisation);		
			WebformOptions webform = om.getWebform(sd, request.getRemoteUser());
			
			String resp = gson.toJson(webform);
			response = Response.ok(resp).build();
			
		} catch (SQLException e) {
			log.log(Level.SEVERE, "Exception", e);
			response = Response.serverError().entity(e.getMessage()).build();
		} finally {			
			SDDataSource.closeConnection(connectionString, sd);
		}
		
		return response;
	}
	
	// Get appearance settings for an organisation
	@GET
	@Path("/appearance")
	public Response getAppearanceSettings(@Context HttpServletRequest request) {
		Response response = null;
		
		String connectionString = "surveyKPI-OrganisationList-getAppearanceSettings";
		
		// Authorisation - Access
		Connection sd = SDDataSource.getConnection(connectionString);
		aAdminAnalyst.isAuthorised(sd, request, request.getRemoteUser());
		// End Authorisation
		
		Gson gson = new GsonBuilder().disableHtmlEscaping().create();

		try {
			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
			
			OrganisationManager om = new OrganisationManager(localisation);		
			AppearanceOptions ao = om.getAppearance(sd, request.getRemoteUser());
			
			String resp = gson.toJson(ao);
			response = Response.ok(resp).build();
			
		} catch (SQLException e) {
			log.log(Level.SEVERE, "Exception", e);
			response = Response.serverError().entity(e.getMessage()).build();
		} finally {			
			SDDataSource.closeConnection(connectionString, sd);
		}
		
		return response;
	}
	
	@GET
	@Path("/sensitive")
	public Response getSensitivitySettings(@Context HttpServletRequest request) {
		Response response = null;
		
		String connectionString = "surveyKPI-OrganisationList-getSensitivitySettings";
		
		// Authorisation - Access
		Connection sd = SDDataSource.getConnection(connectionString);
		aAdminAnalyst.isAuthorised(sd, request, request.getRemoteUser());
		// End Authorisation
		
		String sql = "select sensitive_data "
				+ "from organisation "
				+ "where "
				+ "id = (select o_id from users where ident = ?)";	
		PreparedStatement pstmt = null;
		
		try {
			pstmt = sd.prepareStatement(sql);	
			pstmt.setString(1, request.getRemoteUser());
			ResultSet rs = pstmt.executeQuery();
			
			if(rs.next()) {
				String resp = rs.getString(1);
				if(resp == null || resp.length() == 0) {
					resp = "{}";
				}
				response = Response.ok(resp).build();
			} else {
				response = Response.serverError().entity("{}").build();
			}
			
	
		} catch (SQLException e) {
			log.log(Level.SEVERE, "Exception", e);
			response = Response.serverError().entity(e.getMessage()).build();
		} finally {			
			try {if (pstmt != null) {pstmt.close();} } catch (SQLException e) {	}	
			SDDataSource.closeConnection(connectionString, sd);
		}
		
		return response;
	}

	@GET
	@Path("/other")
	public Response getOtherSettings(@Context HttpServletRequest request) {
		Response response = null;
		
		String connectionString = "surveyKPI-OrganisationList-getOtherSettings";
		
		// Authorisation - Access
		Connection sd = SDDataSource.getConnection(connectionString);
		aAdminAnalyst.isAuthorised(sd, request, request.getRemoteUser());
		// End Authorisation
		
		String sql = "select password_strength, locale, timezone, map_source, "
				+ "can_edit, send_optin, enable_redact, notification_webform, "
				+ "coalesce(two_factor_required, false) as two_factor_required "
				+ "from organisation "
				+ "where "
				+ "id = (select o_id from users where ident = ?)";	
		PreparedStatement pstmt = null;
		
		Gson gson = new GsonBuilder().disableHtmlEscaping().create();
		
		try {
			pstmt = sd.prepareStatement(sql);	
			pstmt.setString(1, request.getRemoteUser());
			ResultSet rs = pstmt.executeQuery();
			
			if(rs.next()) {
				OtherOrgData data = new OtherOrgData();
				data.password_strength = rs.getInt("password_strength");
				data.locale = rs.getString("locale");
				if(data.locale == null) {
					data.locale = "en";
				}
				data.timeZone = rs.getString("timezone");
				data.map_source = rs.getString("map_source");
				data.can_edit = rs.getBoolean("can_edit");
				data.send_optin = rs.getBoolean("send_optin");
				data.enable_redact = rs.getBoolean("enable_redact");
				data.notification_webform = rs.getBoolean("notification_webform");
				data.two_factor_required = rs.getBoolean("two_factor_required");
				
				response = Response.ok(gson.toJson(data)).build();
			} else {
				response = Response.serverError().entity("{}").build();
			}
			
	
		} catch (SQLException e) {
			log.log(Level.SEVERE, "Exception", e);
			response = Response.serverError().entity(e.getMessage()).build();
		} finally {			
			try {if (pstmt != null) {pstmt.close();} } catch (SQLException e) {	}	
			SDDataSource.closeConnection(connectionString, sd);
		}
		
		return response;
	}

	
	@POST
	@Path("/device")
	public Response updateDeviceSettings(
			@Context HttpServletRequest request, 
			@FormParam("settings") String settings) throws ApplicationException {
		
		// Check for Ajax and reject if not
		if (!"XMLHttpRequest".equals(request.getHeader("X-Requested-With")) ){
			log.info("Error: Non ajax request");
	        throw new AuthorisationException();   
		} 
		
		Response response = null;
		
		String connectionString = "surveyKPI-OrganisationList-updateDeviceSettings";
		// Authorisation - Access
		Connection sd = SDDataSource.getConnection(connectionString);
		aAdminAnalyst.isAuthorised(sd, request, request.getRemoteUser());
		// End Authorisation
		
		String sql = "update organisation set "
			
				+ "ft_delete = ?, "
				+ "ft_send_location = ?, "
				+ "ft_odk_style_menus = ?, "
				+ "ft_specify_instancename = ?, "
				+ "ft_mark_finalized = ?, "
				+ "ft_prevent_disable_track = ?, "
				+ "ft_enable_geofence = ?, "
				+ "ft_admin_menu = ?, "
				+ "ft_exit_track_menu = ?, "
				+ "ft_bg_stop_menu = ?, "
				+ "ft_review_final = ?, "
				+ "ft_force_token = ?, "
				+ "ft_send = ?, "
				+ "ft_number_tasks = ?, "
				+ "ft_image_size = ?, "
				+ "ft_backward_navigation = ?, "
				+ "ft_navigation = ?, "
				+ "ft_pw_policy = ?, "
				+ "ft_high_res_video = ?, "
				+ "ft_guidance = ?, "
				+ "ft_server_menu = ?, "
				+ "ft_meta_menu = ?, "
				+ "ft_input_method = ?,"
				+ "ft_im_ri = ?,"
				+ "ft_im_acc = ?,"
				+ "ft_offline_maps = ?,"
				+ "changed_by = ?, "
				+ "changed_ts = now() "
				+ "where "
				+ "id = ?";
	
		PreparedStatement pstmt = null;
		
		try {
			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
	
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());
			
			DeviceSettings d = new Gson().fromJson(settings, DeviceSettings.class);
			
			if(d.ft_send_location != null && d.ft_send_location.equals("on")) {
				d.ft_enable_geofence = true;
			}
			pstmt = sd.prepareStatement(sql);
			pstmt.setString(1, HtmlSanitise.checkCleanName(d.ft_delete, localisation));
			pstmt.setString(2, HtmlSanitise.checkCleanName(d.ft_send_location, localisation));
			pstmt.setBoolean(3, d.ft_odk_style_menus);
			pstmt.setBoolean(4, d.ft_specify_instancename);
			pstmt.setBoolean(5, d.ft_mark_finalized);
			pstmt.setBoolean(6, d.ft_prevent_disable_track);
			pstmt.setBoolean(7, d.ft_enable_geofence);
			pstmt.setBoolean(8, d.ft_admin_menu);
			pstmt.setBoolean(9, d.ft_exit_track_menu);
			pstmt.setBoolean(10, d.ft_bg_stop_menu);
			pstmt.setBoolean(11, d.ft_review_final);
			pstmt.setBoolean(12, d.ft_force_token);
			pstmt.setString(13, HtmlSanitise.checkCleanName(d.ft_send, localisation));
			pstmt.setInt(14, d.ft_number_tasks);
			pstmt.setString(15, HtmlSanitise.checkCleanName(d.ft_image_size, localisation));
			pstmt.setString(16, HtmlSanitise.checkCleanName(d.ft_backward_navigation, localisation));
			pstmt.setString(17, HtmlSanitise.checkCleanName(d.ft_navigation, localisation));
			pstmt.setInt(18, d.ft_pw_policy);
			pstmt.setString(19, HtmlSanitise.checkCleanName(d.ft_high_res_video, localisation));
			pstmt.setString(20, HtmlSanitise.checkCleanName(d.ft_guidance, localisation));
			pstmt.setBoolean(21, d.ft_server_menu);
			pstmt.setBoolean(22, d.ft_meta_menu);
			pstmt.setString(23, HtmlSanitise.checkCleanName(d.ft_input_method, localisation));
			pstmt.setInt(24, d.ft_im_ri);
			pstmt.setInt(25, d.ft_im_acc);
			pstmt.setBoolean(26, d.ft_offline_maps);
			pstmt.setString(27, request.getRemoteUser());
			pstmt.setInt(28, oId);
					
			log.info("Update organisation with device details: " + pstmt.toString());
			pstmt.executeUpdate();
			
			String orgName = GeneralUtilityMethods.getOrganisationName(sd, oId);
			String msg = localisation.getString("org_device");
			msg = msg.replace("%s1", orgName);
			lm.writeLog(sd, -1, request.getRemoteUser(), LogManager.ORGANISATION_UPDATE, msg, 0, request.getServerName());

			response = Response.ok().build();
	
		} catch (SQLException e) {
			log.log(Level.SEVERE, "Exception", e);
			response = Response.serverError().entity(e.getMessage()).build();
		} finally {			
			try {if (pstmt != null) {pstmt.close();} } catch (SQLException e) {	}		
			SDDataSource.closeConnection(connectionString, sd);
		}
		
		return response;
	}
	
	@POST
	@Path("/email")
	public Response updateEmailSettings(
			@Context HttpServletRequest request, 
			@FormParam("settings") String settings) throws ApplicationException {
		
		// Check for Ajax and reject if not
		if (!"XMLHttpRequest".equals(request.getHeader("X-Requested-With")) ){
			log.info("Error: Non ajax request");
	        throw new AuthorisationException();   
		} 
		
		Response response = null;
		
		String connectionString = "surveyKPI-OrganisationList-updateEmailSettings";
		// Authorisation - Access
		Connection sd = SDDataSource.getConnection(connectionString);
		aAdminAnalyst.isAuthorised(sd, request, request.getRemoteUser());
		// End Authorisation
		
		String sql = "update organisation set "
				+ "email_type = ?, "
				+ "aws_region = ?, "
				+ "admin_email = ?, "
				+ "smtp_host = ?, "
				+ "email_domain = ?, "
				+ "email_user = ?, "
				+ "email_password = ?, "
				+ "email_port = ?, "
				+ "default_email_content = ?, "
				+ "server_description = ?, "
				+ "changed_by = ?, "
				+ "changed_ts = now() "
				+ "where "
				+ "id = ?";
	
		PreparedStatement pstmt = null;
		
		try {
			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
	
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());
			
			EmailSettings e = new Gson().fromJson(settings, EmailSettings.class);
			
			// The browser only has a placeholder for a password that it did not change
			Organisation stored = GeneralUtilityMethods.getOrganisation(sd, oId);
			e.email_password = Secrets.keep(e.email_password, stored == null ? null : stored.email_password);
			
			pstmt = sd.prepareStatement(sql);
			pstmt.setString(1, e.email_type);
			pstmt.setString(2, e.aws_region);
			pstmt.setString(3, HtmlSanitise.checkCleanName(e.admin_email, localisation));
			pstmt.setString(4, HtmlSanitise.checkCleanName(e.smtp_host, localisation));
			pstmt.setString(5, HtmlSanitise.checkCleanName(e.email_domain, localisation));
			pstmt.setString(6, HtmlSanitise.checkCleanName(e.email_user, localisation));
			pstmt.setString(7, e.email_password);
			pstmt.setInt(8, e.email_port);
			pstmt.setString(9, sanitise.cleanText(e.default_email_content));
			pstmt.setString(10, HtmlSanitise.checkCleanName(e.server_description, localisation));
			pstmt.setString(11, request.getRemoteUser());
			pstmt.setInt(12, oId);
					
			log.info("Update organisation " + oId + " email details");		// Not the statement, it has the password
			pstmt.executeUpdate();
			
			String orgName = GeneralUtilityMethods.getOrganisationName(sd, oId);
			String msg = localisation.getString("org_device");
			msg = msg.replace("%s1", orgName);
			lm.writeLog(sd, -1, request.getRemoteUser(), LogManager.ORGANISATION_UPDATE, msg, 0, request.getServerName());

			response = Response.ok().build();
	
		} catch (SQLException e) {
			log.log(Level.SEVERE, "Exception", e);
			response = Response.serverError().entity(e.getMessage()).build();
		} catch (ApplicationException e) {
			response = Response.serverError().entity(e.getMessage()).build();
		} finally {			
			try {if (pstmt != null) {pstmt.close();} } catch (SQLException e) {	}		
			SDDataSource.closeConnection(connectionString, sd);
		}
		
		return response;
	}

	@POST
	@Path("/webform")
	public Response updateWebformSettings(@Context HttpServletRequest request) throws ApplicationException {
		
		// Check for Ajax and reject if not
		if (!"XMLHttpRequest".equals(request.getHeader("X-Requested-With")) ){
			log.info("Error: Non ajax request");
	        throw new AuthorisationException();   
		} 
		
		Response response = null;
		
		DiskFileItemFactory  fileItemFactory = DiskFileItemFactory.builder().get();	
		JakartaServletFileUpload uploadHandler = new JakartaServletFileUpload(fileItemFactory);

		String connectionString = "surveyKPI-OrganisationList-updateWebformSettings";
		// Authorisation - Access
		Connection sd = SDDataSource.getConnection(connectionString);
		aAdminAnalyst.isAuthorised(sd, request, request.getRemoteUser());
		// End Authorisation
		
		PreparedStatement pstmt = null;
		try {
			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);

			/*
			 * Parse the request
			 */
			FileItem bannerLogoItem = null;
			String bannerFileName = null;
			String settings = null;
			List<?> items = uploadHandler.parseRequest(request);
			Iterator<?> itr = items.iterator();
	
			while(itr.hasNext()) {
				FileItem item = (FileItem) itr.next();
				
				if(item.isFormField()) {
					log.info("Form field:" + item.getFieldName() + " - " + item.getString());
				
					
					if(item.getFieldName().equals("settings")) {
						try {
							settings = item.getString();
						} catch (Exception e) {
							
						}
					}
					
					
				} else if(!item.isFormField()) {
					// Handle Uploaded files.
					log.info("Field Name = "+item.getFieldName()+
						", File Name = "+item.getName()+
						", Content type = "+item.getContentType()+
						", File Size = "+item.getSize());
					
					if(item.getSize() > 0) {
						String fieldName = item.getFieldName();
						if(fieldName != null) {
							if(fieldName.equals("banner_logo")) {
								bannerLogoItem = item;
								bannerFileName = item.getName().replaceAll(" ", "_"); // Remove spaces from file name
							} 
						}
						
					}
					
				}
			}
			
			Gson gson = new GsonBuilder().disableHtmlEscaping().create();		
			WebformOptions webform = gson.fromJson(settings, WebformOptions.class);
			
			/*
			 * Validate options
			 * Objective is to prevent sql injection
			 */
			Pattern pattern;
			Matcher matcher;
	
			String hexRegex = "^#([A-Fa-f0-9]{6}|[A-Fa-f0-9]{3})$";
			pattern = Pattern.compile(hexRegex);
	
			if(webform.page_background_color != null && webform.page_background_color.trim().length() > 0) {
				matcher = pattern.matcher(webform.page_background_color);
				if(!matcher.matches()) {
					throw new ApplicationException("Invalid hex color: " + webform.page_background_color);
				}
			}	
			if(webform.paper_background_color != null && webform.paper_background_color.trim().length() > 0) {
				matcher = pattern.matcher(webform.paper_background_color);
				if(!matcher.matches()) {
					throw new ApplicationException("Invalid hex color: " + webform.paper_background_color);
				}
			}
			if(webform.button_background_color != null && webform.button_background_color.trim().length() > 0) {
				matcher = pattern.matcher(webform.button_background_color);
				if(!matcher.matches()) {
					throw new ApplicationException("Invalid hex color: " + webform.button_background_color);
				}
			}
			if(webform.button_text_color != null && webform.button_text_color.trim().length() > 0) {
				matcher = pattern.matcher(webform.button_text_color);
				if(!matcher.matches()) {
					throw new ApplicationException("Invalid hex color: " + webform.button_text_color);
				}
			}
			if(webform.header_text_color != null && webform.header_text_color.trim().length() > 0) {
				matcher = pattern.matcher(webform.header_text_color);
				if(!matcher.matches()) {
					throw new ApplicationException("Invalid hex color: " + webform.header_text_color);
				}
			}
		
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());
			String sql = "update organisation set " +			
					" webform = ? " +
					" where " +
					" id = ?";
		
			pstmt = sd.prepareStatement(sql);
			pstmt.setString(1, gson.toJson(webform));
			pstmt.setInt(2, oId);
					
			log.info("Update organisation with webform details: " + pstmt.toString());
			pstmt.executeUpdate();
			
			// Save the banner logo, if it has been passed
			if(bannerFileName != null) {
				OrganisationManager om = new OrganisationManager(localisation);
				om.writeLogo(bannerFileName, bannerLogoItem, oId, 
						GeneralUtilityMethods.getBasePath(request), 
						request.getRemoteUser(), 
						request.getRequestURL().toString(), "bannerLogo");
			} else if(webform.resetPressed){
				// If reset was pressed and no new logo has been added remove the organisation specific logo
				OrganisationManager om = new OrganisationManager(localisation);
				om.deleteLogo(oId, 
						GeneralUtilityMethods.getBasePath(request), 
						request.getRemoteUser(), 
						request.getRequestURL().toString(), "bannerLogo");
				
			}
			
			response = Response.ok().build();
	
		} catch (Exception e) {
			log.log(Level.SEVERE, "Exception", e);
			response = Response.serverError().entity(e.getMessage()).build();
		} finally {			
			try {if (pstmt != null) {pstmt.close();} } catch (SQLException e) {	}		
			SDDataSource.closeConnection(connectionString, sd);
		}
		
		return response;
	}
	
	@POST
	@Path("/appearance")
	public Response updateAppearanceSettings(@Context HttpServletRequest request) throws ApplicationException {
		
		// Check for Ajax and reject if not
		if (!"XMLHttpRequest".equals(request.getHeader("X-Requested-With")) ){
			log.info("Error: Non ajax request");
	        throw new AuthorisationException();   
		} 
		
		Response response = null;
		
		DiskFileItemFactory  fileItemFactory = DiskFileItemFactory.builder().get();	
		JakartaServletFileUpload uploadHandler = new JakartaServletFileUpload(fileItemFactory);

		
		String connectionString = "surveyKPI-OrganisationList-updateAppearanceSettings";
		// Authorisation - Access
		Connection sd = SDDataSource.getConnection(connectionString);
		aAdmin.isAuthorised(sd, request, request.getRemoteUser());
		// End Authorisation
		

	
		String sql = "update organisation set "			
				+ "set_as_theme = ?, "
				+ "navbar_color = ?, "
				+ "navbar_text_color = ?, "
				+ "css = ? "
				+ "where id = ?";
	
		PreparedStatement pstmt = null;
		
		try {
			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);

			/*
			 * Parse the request
			 */
			FileItem mainLogoItem = null;
			String mainLogoFileName = null;
			String settings = null;
			List<?> items = null;
			items = uploadHandler.parseRequest(request);
			
			Iterator<?> itr = items.iterator();

			while(itr.hasNext()) {
				FileItem item = (FileItem) itr.next();
				
				if(item.isFormField()) {
					log.info("Form field:" + item.getFieldName() + " - " + item.getString());
				
					
					if(item.getFieldName().equals("settings")) {
						try {
							settings = item.getString();
						} catch (Exception e) {
							
						}
					}
				} else if(!item.isFormField()) {
					// Handle Uploaded files.
					log.info("Field Name = "+item.getFieldName()+
						", File Name = "+item.getName()+
						", Content type = "+item.getContentType()+
						", File Size = "+item.getSize());
					
					if(item.getSize() > 0) {
						String fieldName = item.getFieldName();
						if(fieldName != null) {
							if(fieldName.equals("main_logo")) {
								mainLogoItem = item;
								mainLogoFileName = item.getName().replaceAll(" ", "_"); // Remove spaces from file name
							} 
						}
						
					}	
				}
			}
			
			Gson gson = new GsonBuilder().disableHtmlEscaping().create();		
			AppearanceOptions ao = gson.fromJson(settings, AppearanceOptions.class);
			
			/*
			 * Validate options
			 * Objective is to prevent sql injection
			 */
			Pattern pattern;
			Matcher matcher;

			String hexRegex = "^#([A-Fa-f0-9]{6}|[A-Fa-f0-9]{3})$";
			pattern = Pattern.compile(hexRegex);

			if(ao.navbar_color != null && ao.navbar_color.trim().length() > 0) {
				matcher = pattern.matcher(ao.navbar_color);
				if(!matcher.matches()) {
					throw new ApplicationException("Invalid hex color: " + ao.navbar_color);
				}
			}
			if(ao.navbar_text_color != null && ao.navbar_text_color.trim().length() > 0) {
				matcher = pattern.matcher(ao.navbar_text_color);
				if(!matcher.matches()) {
					throw new ApplicationException("Invalid hex color: " + ao.navbar_text_color);
				}
			}	
			
			CssManager cm = new CssManager(GeneralUtilityMethods.getBasePath(request), localisation);
			cm.checkName(ao.css);
			
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());
			pstmt = sd.prepareStatement(sql);
			pstmt.setBoolean(1, ao.set_as_theme);
			pstmt.setString(2, ao.navbar_color);
			pstmt.setString(3, ao.navbar_text_color);
			pstmt.setString(4, HtmlSanitise.checkCleanName(ao.css, localisation));
			pstmt.setInt(5, oId);
					
			log.info("Update organisation with appearance details: " + pstmt.toString());
			pstmt.executeUpdate();
			
			// Set the css custom styling file
			cm.setCurrentCssFile(ao.css, oId);
			
			// Save the main logo, if it has been passed
			if(mainLogoFileName != null) {
				OrganisationManager om = new OrganisationManager(localisation);
				om.writeLogo(mainLogoFileName, mainLogoItem, oId, 
						GeneralUtilityMethods.getBasePath(request), 
						request.getRemoteUser(), 
						request.getRequestURL().toString(), "mainLogo");
			}
			
			response = Response.ok().build();
	
		} catch (Exception e) {
			log.log(Level.SEVERE, "Exception", e);
			response = Response.serverError().entity(e.getMessage()).build();
		} finally {			
			try {if (pstmt != null) {pstmt.close();} } catch (SQLException e) {	}		
			SDDataSource.closeConnection(connectionString, sd);
		}
		
		return response;
	}
	
	/*
	 * Delete an organisation
	 */
	@DELETE
	@Consumes(MediaType.APPLICATION_FORM_URLENCODED)
	public Response delOrganisation(@Context HttpServletRequest request, @FormParam("organisations") String organisations) { 
		
		Response response = null;
		String connectionString = "surveyKPI-OrganisationList-delOrganisation";
		
		// Authorisation - Access
		Connection sd = SDDataSource.getConnection(connectionString);
		aAdminOrg.isAuthorised(sd, request, request.getRemoteUser());
		// End Authorisation
		
		Type type = new TypeToken<ArrayList<Organisation>>(){}.getType();		
		ArrayList<Organisation> oArray = new Gson().fromJson(organisations, type);
		
		PreparedStatement pstmt = null;
		PreparedStatement pstmtDrop = null;
		try {	
			
			// Get the users locale
			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
			
			String sql = null;
			sd.setAutoCommit(false);
				
			String basePath = GeneralUtilityMethods.getBasePath(request);
			
			for(int i = 0; i < oArray.size(); i++) {
				Organisation o = oArray.get(i);
				aAdminOrg.isOrganisationInEnterprise(sd, request.getRemoteUser(), o.id);
				aAdminOrg.canUserUpdateOrganisation(sd, request.getRemoteUser(), o.id);
				
				/*
				 * Ensure that there are no undeleted projects with surveys in this organisation
				 */
				if(GeneralUtilityMethods.orgSurveyCount(sd, o.id) > 0) {
					String msg = localisation.getString("msg_undel_orgs");
					msg = msg.replace("%s1", o.name);
					throw new Exception(msg);
				}
				
			    // Delete any users in this organisation.  If the user is in multiple organisations
				// then just their connection to the deleted organisation should be removed
				UserManager um = new UserManager(localisation);				
				ArrayList<User> users = um.getUserList(sd, o.id, false, false, false, request.getRemoteUser());
				for(User u : users) {
					um.deleteUser(sd, request.getRemoteUser(), 
							basePath, u.id, o.id, false);	
				}
					
				sql = "delete from organisation where id = ?";						
				if(pstmt != null) try{pstmt.close();}catch(Exception e) {}
				pstmt = sd.prepareStatement(sql);
				pstmt.setInt(1, o.id);
				log.info("Delete organisation: " + pstmt.toString());
				pstmt.executeUpdate();
				
				sql = "delete from log where o_id = ?";						
				if(pstmt != null) try{pstmt.close();}catch(Exception e) {}
				pstmt = sd.prepareStatement(sql);
				pstmt.setInt(1, o.id);
				log.info("Delete organisation logs: " + pstmt.toString());
				pstmt.executeUpdate();

				// The audit of the organisation's erased data goes with it
				new AuditManager().purgeOrganisation(sd, o.id);
				
			    // Delete the organisation shared resources - not necessary
			    CsvTableManager tm = new CsvTableManager(sd, localisation);
			    tm.delete(o.id, 0, null);	
			    
				// Delete the organisation folder
				String fileFolder = basePath + "/media/organisation/" + o.id;
			    File folder = new File(fileFolder);
			    try {
			    	log.info("Deleting organisation folder: " + fileFolder);
					FileUtils.deleteDirectory(folder);
				} catch (IOException e) {
					log.info("Error deleting organisation folder:" + fileFolder + " : " + e.getMessage());
				}

				// Its copy in S3 is removed later, so it can be restored with a database backup until then
				new org.smap.sdal.managers.StoragePurgeManager().recordOrganisation(sd, o.id);
				// Report files sent to the Ingest module
				try {
					FileUtils.deleteDirectory(org.smap.sdal.ingest.ReportUploadManager.orgFolder(basePath, o.id));
				} catch (IOException e) {
					log.info("Error deleting report files of organisation " + o.id + " : " + e.getMessage());
				}
			}
			
			response = Response.ok().build();
			sd.commit();
				
		} catch (SQLException e) {
			String state = e.getSQLState();
			log.info("Delete organisation: sql state:" + state);
			response = Response.serverError().entity(e.getMessage()).build();
			log.log(Level.SEVERE,"Error", e);
			try { sd.rollback();} catch (Exception ex){log.log(Level.SEVERE,"", ex);}
			
		} catch (Exception ex) {
			log.info(ex.getMessage());
			response = Response.serverError().entity(ex.getMessage()).build();
			
			try{
				sd.rollback();
			} catch(Exception e2) {
				
			}
			
		} finally {
			
			try {if (pstmt != null) {pstmt.close();}} catch (SQLException e) {}
			try {if (pstmtDrop != null) {pstmtDrop.close();}} catch (SQLException e) {}
			
			SDDataSource.closeConnection(connectionString, sd);
		}
		
		return response;
	}
	
	/*
	 * Change the organisation a user or project belongs to
	 */
	@POST
	@Path("/setOrganisation")
	@Consumes(MediaType.APPLICATION_FORM_URLENCODED)
	public Response changeOrganisation(@Context HttpServletRequest request,
			@FormParam("orgId") int orgId,
			@FormParam("users") String users,
			@FormParam("projects") String projects) throws SQLException { 
		
		// Check for Ajax and reject if not
		if (!"XMLHttpRequest".equals(request.getHeader("X-Requested-With")) ){
			log.info("Error: Non ajax request");
	        throw new AuthorisationException();   
		} 
		
		Response response = null;
		String connectionString = "surveyKPI-OrganisationList-setOrganisation";
		
		// Authorisation - Access
		Connection sd = SDDataSource.getConnection(connectionString);
		aAdminOrg.isAuthorised(sd, request, request.getRemoteUser());
		// If the user is not an enterprise administrator make sure they can access this organisation
		if(!GeneralUtilityMethods.hasSecurityGroup(sd, request.getRemoteUser(), Authorise.ENTERPRISE_ID)) {
			aAdminOrg.isOrganisationInEnterprise(sd, request.getRemoteUser(), orgId);
			aAdminOrg.canUserUpdateOrganisation(sd, request.getRemoteUser(), orgId);
		}

		// Only users and projects in the caller's own organisation can be moved
		ArrayList<User> uArray = null;
		ArrayList<Project> pArray = null;
		try {
			uArray = users == null ? null : new Gson().fromJson(users, new TypeToken<ArrayList<User>>(){}.getType());
			pArray = projects == null ? null : new Gson().fromJson(projects, new TypeToken<ArrayList<Project>>(){}.getType());
			int callerOrgId = GeneralUtilityMethods.getOrganisationId(sd, request.getRemoteUser());
			if(uArray != null) {
				for(User u : uArray) {
					aAdminOrg.isValidUser(sd, request.getRemoteUser(), u.id);
				}
			}
			if(pArray != null) {
				for(Project p : pArray) {
					if(GeneralUtilityMethods.getOrganisationIdForProject(sd, p.id) != callerOrgId) {
						log.info("Move refused, project " + p.id + " is not in the organisation of " + request.getRemoteUser());
						throw new AuthorisationException();
					}
				}
			}
		} catch (AuthorisationException e) {
			SDDataSource.closeConnection(connectionString, sd);
			throw e;
		} catch (Exception e) {
			SDDataSource.closeConnection(connectionString, sd);
			return Response.status(Status.BAD_REQUEST).build();
		}
		// End Authorisation
			
		PreparedStatement pstmtProj = null;
		PreparedStatement pstmtPrjUsers = null;
		PreparedStatement pstmtUser = null;
		try {	
			
			/*
			 * Validate the target organisation.  orgId will be 0 if the client did not
			 * send one, for example if the organisation select was empty
			 */
			if(orgId <= 0 || GeneralUtilityMethods.getOrganisationName(sd, orgId) == null) {
				Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
				ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
				return Response.status(Status.BAD_REQUEST).entity(localisation.getString("msg_no_org_sel")).build();
			}
			
			sd.setAutoCommit(false);
					
			String sql3 = "update project set o_id =  ? where id = ?";			
			String sql4 = "delete from user_project where p_id = ? and " +
					"u_id not in (select id from users where o_id = ?)";	
			String sqlUser = "update users set o_id = ? where id = ?";
			
			pstmtProj = sd.prepareStatement(sql3);	
			pstmtPrjUsers = sd.prepareStatement(sql4);	
			pstmtUser = sd.prepareStatement(sqlUser);	
			
			/*
			 * Move Projects
			 */
			if(projects != null) {
				
				if(pArray != null) {
					for(int i = 0; i < pArray.size(); i++) {
						pstmtProj.setInt(1, orgId);
						pstmtProj.setInt(2, pArray.get(i).id);
						
						log.info("Move Project: " + pstmtProj.toString());
						pstmtProj.executeUpdate();
						
						log.info("userevent: " + request.getRemoteUser() + " : move project : " + pArray.get(i).id + " to: " + orgId);
					}
					
					// Remove users from the moved projects if they are in a different organisation
					for(int i = 0; i < pArray.size(); i++) {							
						pstmtPrjUsers.setInt(1, pArray.get(i).id);
						pstmtPrjUsers.setInt(2, orgId);
						log.info("Delete Links to users: " + pstmtPrjUsers.toString());
						pstmtPrjUsers.executeUpdate();			
					}
				}
			}
			
			/*
			 * Move Users
			 */
			if(users != null) {
				
				if(uArray != null) {
					for(int i = 0; i < uArray.size(); i++) {
						pstmtUser.setInt(1, orgId);
						pstmtUser.setInt(2, uArray.get(i).id);
						
						log.info("Move User: " + pstmtUser.toString());
						pstmtUser.executeUpdate();
						
						log.info("userevent: " + request.getRemoteUser() + " : move user : " + uArray.get(i).id + " to: " + orgId);
					}
				}
			}
			
			response = Response.ok().build();
			sd.commit();
				
		} catch (SQLException e) {
			String state = e.getSQLState();
			log.info("Change organisation. sql state:" + state);
			response = Response.serverError().entity(e.getMessage()).build();
			log.log(Level.SEVERE,"Error", e);
			try { sd.rollback();} catch (Exception ex){log.log(Level.SEVERE,"", ex);}
			
		} catch (Exception ex) {
			log.info(ex.getMessage());
			response = Response.serverError().entity(ex.getMessage()).build();			
			try{	sd.rollback();	} catch(Exception e2) {}
			
		} finally {
			
			try {if (pstmtProj != null) {pstmtProj.close();}} catch (SQLException e) {}
			try {if (pstmtPrjUsers != null) {pstmtPrjUsers.close();}	} catch (SQLException e) {}
			try {if (pstmtUser != null) {pstmtUser.close();}} catch (SQLException e) {}
			
			SDDataSource.closeConnection(connectionString, sd);
		}
		
		return response;
	}
	
	/*
	 * Change the enterprise an organisation belongs to
	 */
	@POST
	@Path("/setEnterprise")
	@Consumes(MediaType.APPLICATION_FORM_URLENCODED)
	public Response changeEnterprise(@Context HttpServletRequest request,
			@FormParam("orgId") int orgId,
			@FormParam("entId") int entId) throws SQLException { 
		
		// Check for Ajax and reject if not
		if (!"XMLHttpRequest".equals(request.getHeader("X-Requested-With")) ){
			log.info("Error: Non ajax request");
	        throw new AuthorisationException();   
		} 
		
		Response response = null;
		
		String connectionString = "surveyKPI-OrganisationList-setEnterprise";
		
		// Authorisation - Access
		Connection sd = SDDataSource.getConnection(connectionString);
		a.isAuthorised(sd, request, request.getRemoteUser());
		// End Authorisation	
		
		PreparedStatement pstmt = null;
	
		try {	
			
			// Get the users locale
			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
			
			/*
			 * Validate the source organisation and the target enterprise.  An id will be 0
			 * if the client did not send it, for example if a select was empty.
			 * A target enterprise with no organisations is valid
			 */
			String orgName = GeneralUtilityMethods.getOrganisationName(sd, orgId);
			if(orgId <= 0 || orgName == null) {
				return Response.status(Status.BAD_REQUEST).entity(localisation.getString("msg_no_org_sel")).build();
			}
			if(entId <= 0 || GeneralUtilityMethods.getEnterpriseName(sd, entId) == null) {
				return Response.status(Status.BAD_REQUEST).entity(localisation.getString("msg_no_ent_sel")).build();
			}

			String sql = "update organisation set e_id =  ? " +
					" WHERE id = ?; ";

			pstmt = sd.prepareStatement(sql);
			pstmt.setInt(1,  entId);
			pstmt.setInt(2, orgId);
			pstmt.executeUpdate();
			log.info("Move organisation: " + pstmt.toString());

			String entName = GeneralUtilityMethods.getEnterpriseName(sd, entId);
			String msg = localisation.getString("org_move")
					.replace("%s1", orgName)
					.replace("%s2", entName);
			lm.writeLog(sd, -1, request.getRemoteUser(), LogManager.MOVE_ORGANISATION, msg, 0, request.getServerName());
			
			response = Response.ok().build();
				
		} finally {
			
			try {if (pstmt != null) {pstmt.close();}	} catch (SQLException e) {}
			
			SDDataSource.closeConnection(connectionString, sd);
		}
		
		return response;
	}
	
	/*
	 * Get the usage for the current month of an organisation
	 */
	@GET
	@Path("/usage/{org}")
	@Produces("application/json")
	public String getCurentUsage(@Context HttpServletRequest request,			
			@PathParam("org") int oId) throws Exception { 
	
		String connectionString = "surveyKPI-Billing-getCurrentUsage";
		
		LocalDate d = LocalDate.now();
		int month = d.getMonth().getValue();
		int year = d.getYear();
		
		// Authorisation - Access
		Connection sd = SDDataSource.getConnection(connectionString);
		a.isAuthorised(sd, request, request.getRemoteUser());
		// End Authorisation
		
		HashMap<String, Integer> usage = new HashMap<> ();
		
		Gson gson =  new GsonBuilder().disableHtmlEscaping().setDateFormat("yyyy-MM-dd").create();
		
		try {
					
			ResourceManager rm = new ResourceManager();
			
			usage.put(LogManager.SUBMISSION, rm.getUsage(sd, oId, LogManager.SUBMISSION, month, year));
			usage.put(LogManager.REKOGNITION, rm.getUsage(sd, oId, LogManager.REKOGNITION, month, year));
			usage.put(LogManager.TRANSLATE, rm.getUsage(sd, oId, LogManager.TRANSLATE, month, year));
			usage.put(LogManager.TRANSCRIBE, rm.getUsage(sd, oId, LogManager.TRANSCRIBE, month, year));
			usage.put(LogManager.TRANSCRIBE_MEDICAL, rm.getUsage(sd, oId, LogManager.TRANSCRIBE_MEDICAL, month, year));
			usage.put(LogManager.SENTIMENT, rm.getUsage(sd, oId, LogManager.SENTIMENT, month, year));
			
		} catch (Exception e) {
			e.printStackTrace();
			throw new Exception(e.getMessage());
		} finally {
			
			SDDataSource.closeConnection(connectionString, sd);
		}

		return gson.toJson(usage);
	}

}

