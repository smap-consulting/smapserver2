package surveyKPI;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.FormParam;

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

import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.Application;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.Response.Status;

import org.smap.sdal.Utilities.AuthorisationException;
import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.Utilities.SDDataSource;
import org.smap.sdal.managers.CssManager;
import org.smap.sdal.managers.ServerManager;
import org.smap.sdal.model.ServerData;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

import java.sql.*;
import java.util.ArrayList;
import java.util.Locale;
import java.util.ResourceBundle;
import java.util.logging.Level;
import java.util.logging.Logger;

@Path("/server")
public class Server extends Application {

	Authorise aServerLevel = new Authorise(null, Authorise.OWNER);
	Authorise aUserLevel = null;
	
	private static Logger log =
			 Logger.getLogger(Server.class.getName());
		
	public Server() {
		ArrayList<String> authorisations = new ArrayList<String> ();	
		authorisations.add(Authorise.ANALYST);
		authorisations.add(Authorise.VIEW_DATA);
		authorisations.add(Authorise.MANAGE);
		authorisations.add(Authorise.MANAGE_TASKS);
		authorisations.add(Authorise.ADMIN);
		aUserLevel = new Authorise(authorisations, null);
	}
	
	/*
	 * Return the server settings
	 */
	@GET
	@Produces("application/json")
	public Response getServerSettings(@Context HttpServletRequest request) { 

		Response response = null;
		String connectionString = "SurveyKPI-getServerSettings";
		
		// Authorisation - Access
		Connection sd = SDDataSource.getConnection(connectionString);
		aServerLevel.isAuthorised(sd, request, request.getRemoteUser());
		// End role based authorisation

		try {
			
			// Localisation			
			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
			
			ServerManager sm = new ServerManager();
			ServerData data = sm.getServer(sd, localisation);
			data.hideSecrets();		// Never sent to the browser
			
			Gson gson = new GsonBuilder().disableHtmlEscaping().create();
			String resp = gson.toJson(data);
			response = Response.ok(resp).build();
			
			
		}  catch (Exception e) {
			log.log(Level.SEVERE, "Exception", e);
			response = Response.serverError().build();
		} finally {
			
			SDDataSource.closeConnection(connectionString, sd);
			
		}

		return response;
	}
	
	/*
	 * Only the three registration policies mean anything.  Anything else, including a null from an
	 * older console that does not know about the setting, falls back to the default rather than
	 * being written through to the database.
	 */
	private static String mcpRegistration(ServerData data) {
		String v = data.mcp_client_registration;
		if("cimd".equals(v) || "cimd+dcr".equals(v) || "off".equals(v)) {
			return v;
		}
		return "cimd+dcr";
	}

	/*
	 * A zero or negative token lifetime would issue tokens that are already expired
	 */
	private static int mcpTokenTtl(ServerData data) {
		return data.mcp_token_ttl > 0 ? data.mcp_token_ttl : 3600;
	}

	/*
	 * Save updated server settings
	 */
	@POST
	public Response saveServerSettings(@Context HttpServletRequest request,
			@FormParam("settings") String settings) { 

		// Check for Ajax and reject if not
		if (!"XMLHttpRequest".equals(request.getHeader("X-Requested-With")) ){
			log.info("Error: Non ajax request");
	        throw new AuthorisationException();   
		} 
		
		Response response = null;
		String connectionString = "surveyKPI-SaveServerSettings";
		
		// Authorisation - Access
		Connection sd = SDDataSource.getConnection(connectionString);
		aServerLevel.isAuthorised(sd, request, request.getRemoteUser());
		// End role based authorisation
		
		ServerData data = new Gson().fromJson(settings, ServerData.class);
		
		String sql = "update server set "
				+ "smtp_host = ?,"
				+ "email_domain = ?,"
				+ "email_user = ?,"
				+ "email_password = ?,"
				+ "email_port = ?,"
				+ "mapbox_default = ?,"
				+ "google_key = ?,"
				+ "maptiler_key = ?,"
				+ "vonage_application_id = ?,"
				+ "vonage_webhook_secret = ?,"
				+ "sms_url = ?,"
				+ "max_rate = ?,"
				+ "password_strength = ?,"
				+ "css = ?,"
				+ "email_type = ?,"
				+ "aws_region = ?,"
				+ "sec_mgr_del = ?,"
				+ "api_max_records = ?,"
				+ "turnstile_site_key = ?,"
				+ "turnstile_secret_key = ?,"
				+ "mcp_enabled = ?,"
				+ "mcp_client_registration = ?,"
				+ "mcp_max_rows = ?,"
				+ "mcp_token_ttl = ?,"
				+ "mcp_allow_access = ?,"
				+ "wa_access_token = ?,"
				+ "wa_app_secret = ?,"
				+ "wa_verify_token = ?,"
				+ "wa_api_version = ?,"
				+ "self_registration = ?, "
				+ "keep_audit_years = ? ";

		PreparedStatement pstmt = null;

		String sqlInsert = "insert into server(smtp_host, email_domain, email_user, email_password,"
				+ "email_port, mapbox_default, google_key, maptiler_key, vonage_application_id,"
				+ "vonage_webhook_secret, sms_url, max_rate, password_strength, css,"
				+ "email_type, aws_region, sec_mgr_del, api_max_records, turnstile_site_key, turnstile_secret_key,"
				+ "mcp_enabled, mcp_client_registration, mcp_max_rows, mcp_token_ttl, mcp_allow_access,"
				+ "wa_access_token, wa_app_secret, wa_verify_token, wa_api_version, self_registration, keep_audit_years)"
				+ " values(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
		PreparedStatement pstmtInsert = null;
		
		try {
			
			// Localisation			
			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
			
			CssManager cm = new CssManager(GeneralUtilityMethods.getBasePath(request), localisation);
			cm.checkName(data.css);
			
			// The browser only has a placeholder for a secret that it did not change
			data.keepSecrets(new ServerManager().getServer(sd, localisation));

			// The audit of erased data must be kept for a while, it cannot be switched off
			if(data.keep_audit_years < 1 || data.keep_audit_years > 100) {
				throw new Exception(localisation.getString("audit_years"));
			}
			String logKeep = data.checkLogRetention();
			if(logKeep != null) {
				throw new Exception(localisation.getString(logKeep));
			}
			
			// Add the updated data
			pstmt = sd.prepareStatement(sql);
			pstmt.setString(1, data.smtp_host);
			pstmt.setString(2, data.email_domain);
			pstmt.setString(3, data.email_user);
			pstmt.setString(4, data.email_password);
			pstmt.setInt(5, data.email_port);
			pstmt.setString(6, data.mapbox_default);
			pstmt.setString(7, data.google_key);
			pstmt.setString(8, data.maptiler_key);
			pstmt.setString(9, data.vonage_application_id);
			pstmt.setString(10, data.vonage_webhook_secret);
			pstmt.setString(11, data.sms_url);
			pstmt.setInt(12, data.ratelimit);
			pstmt.setDouble(13, data.password_strength);
			pstmt.setString(14, data.css);
			pstmt.setString(15, data.email_type);
			pstmt.setString(16, data.aws_region);
			pstmt.setBoolean(17, data.sec_mgr_del);
			pstmt.setInt(18, data.getMaxRecords());
			pstmt.setString(19, data.turnstile_site_key);
			pstmt.setString(20, data.turnstile_secret_key);
			pstmt.setBoolean(21, data.mcp_enabled);
			pstmt.setString(22, mcpRegistration(data));
			pstmt.setInt(23, data.mcp_max_rows);
			pstmt.setInt(24, mcpTokenTtl(data));
			pstmt.setBoolean(25, data.mcp_allow_access);
			pstmt.setString(26, data.wa_access_token);
			pstmt.setString(27, data.wa_app_secret);
			pstmt.setString(28, data.wa_verify_token);
			pstmt.setString(29, data.wa_api_version);
			pstmt.setBoolean(30, data.self_registration);
			pstmt.setInt(31, data.keep_audit_years);
			int count = pstmt.executeUpdate();

			if(count == 0) {
				pstmtInsert = sd.prepareStatement(sqlInsert);
				pstmtInsert.setString(1, data.smtp_host);
				pstmtInsert.setString(2, data.email_domain);
				pstmtInsert.setString(3, data.email_user);
				pstmtInsert.setString(4, data.email_password);
				pstmtInsert.setInt(5, data.email_port);
				pstmtInsert.setString(6, data.mapbox_default);
				pstmtInsert.setString(7, data.google_key);
				pstmtInsert.setString(8, data.maptiler_key);
				pstmtInsert.setString(9, data.vonage_application_id);
				pstmtInsert.setString(10, data.vonage_webhook_secret);
				pstmtInsert.setString(11, data.sms_url);
				pstmtInsert.setInt(12, data.ratelimit);
				pstmtInsert.setDouble(13, data.password_strength);
				pstmtInsert.setString(14, data.css);
				pstmtInsert.setString(15, data.email_type);
				pstmtInsert.setString(16, data.aws_region);
				pstmtInsert.setBoolean(17, data.sec_mgr_del);
				pstmtInsert.setInt(18, data.getMaxRecords());
				pstmtInsert.setString(19, data.turnstile_site_key);
				pstmtInsert.setString(20, data.turnstile_secret_key);
				pstmtInsert.setBoolean(21, data.mcp_enabled);
				pstmtInsert.setString(22, mcpRegistration(data));
				pstmtInsert.setInt(23, data.mcp_max_rows);
				pstmtInsert.setInt(24, mcpTokenTtl(data));
				pstmtInsert.setBoolean(25, data.mcp_allow_access);
				pstmtInsert.setString(26, data.wa_access_token);
				pstmtInsert.setString(27, data.wa_app_secret);
				pstmtInsert.setString(28, data.wa_verify_token);
				pstmtInsert.setString(29, data.wa_api_version);
				pstmtInsert.setBoolean(30, data.self_registration);
				pstmtInsert.setInt(31, data.keep_audit_years);
				pstmtInsert.executeUpdate();
			}
			
			new ServerManager().updateLogRetention(sd, data, request.getRemoteUser());

			// Set the css custom styling file
			cm.setCurrentCssFile(data.css, 0);

		} catch (Exception e) {
			String msg = e.getMessage();
			log.log(Level.SEVERE,msg, e);
			response = Response.status(Status.INTERNAL_SERVER_ERROR).entity(msg).build();	
			
		} finally {
			try {if (pstmt != null) {pstmt.close();}} catch (SQLException e) {}
			try {if (pstmtInsert != null) {pstmtInsert.close();}} catch (SQLException e) {}
		
			SDDataSource.closeConnection(connectionString, sd);
		}
		
		return response;
	}
	
	/*
	 * Get the mapbox key
	 */
	@GET
	@Path("/mapbox")
	@Produces("text/html")
	public Response getMapboxKey(@Context HttpServletRequest request) {

		Response response = null;
		String connectionString = "SurveyKPI-getMapboxKey";
		
		// Authorisation - Access
		Connection sd = SDDataSource.getConnection(connectionString);
		aUserLevel.isAuthorised(sd, request, request.getRemoteUser());
		// End role based authorisation

		String sql = "select mapbox_default from server;";
		PreparedStatement pstmt = null;
		
		try {
		
			pstmt = sd.prepareStatement(sql);
			ResultSet rs = pstmt.executeQuery();
			String key = "";
			if(rs.next()) {
				key = rs.getString(1);
			}
			response = Response.ok(key).build();
			
			
		}  catch (Exception e) {
			log.log(Level.SEVERE, "Exception", e);
			response = Response.serverError().build();
		} finally {
			
			try {if (pstmt != null) {pstmt.close();	}} catch (Exception e) {	}
			SDDataSource.closeConnection("connectionString", sd);
			
		}

		return response;
	}
	
	/*
	 * Return the type of sms that is enabled for this server
	 */
	@GET
	@Path("/sms")
	@Produces("text/html")
	public Response getAwsSMS(@Context HttpServletRequest request) {

		Response response = null;
		String connectionString = "SurveyKPI-getSMS";
		
		// Authorisation - Access
		Connection sd = SDDataSource.getConnection(connectionString);
		aUserLevel.isAuthorised(sd, request, request.getRemoteUser());
		// End role based authorisation

		String sql = "select sms_url from server;";
		PreparedStatement pstmt = null;
		
		try {
		
			pstmt = sd.prepareStatement(sql);
			ResultSet rs = pstmt.executeQuery();
			String key = "none";
			if(rs.next()) {
				String sms_url = rs.getString(1);
				if(sms_url != null) {
					if(sms_url.equals("aws")) {
						key = "aws";
					} else {
						key = "external";
					}
				}
			}
			response = Response.ok(key).build();
			
			
		}  catch (Exception e) {
			log.log(Level.SEVERE, "Exception", e);
			response = Response.serverError().build();
		} finally {
			
			try {if (pstmt != null) {pstmt.close();	}} catch (Exception e) {	}
			SDDataSource.closeConnection("connectionString", sd);
			
		}

		return response;
	}
	
	/*
	 * Get the google key
	 */
	@GET
	@Path("/googlemaps")
	@Produces("text/html")
	public Response getGoogleKey(@Context HttpServletRequest request) {

		Response response = null;
		String connectionString = "SurveyKPI-getGoogleKey";
		
		// Authorisation - Access
		Connection sd = SDDataSource.getConnection(connectionString);
		aUserLevel.isAuthorised(sd, request, request.getRemoteUser());
		// End role based authorisation

		String sql = "select google_key from server;";
		PreparedStatement pstmt = null;
		
		try {
		
			pstmt = sd.prepareStatement(sql);
			ResultSet rs = pstmt.executeQuery();
			String key = "";
			if(rs.next()) {
				key = rs.getString(1);
			}
			response = Response.ok(key).build();
			
			
		}  catch (Exception e) {
			log.log(Level.SEVERE, "Exception", e);
			response = Response.serverError().build();
		} finally {
			
			try {if (pstmt != null) {pstmt.close();	}} catch (Exception e) {	}
			SDDataSource.closeConnection(connectionString, sd);
			
		}

		return response;
	}

	/*
	 * Get the version
	 */
	@GET
	@Path("/version")
	@Produces("text/html")
	public Response getVersion(@Context HttpServletRequest request) {

		Response response = null;
		String connectionString = "SurveyKPI-getServerVersion";
		
		// Authorisation - Access
		// No authorisation required
		// End role based authorisation

		Connection sd = SDDataSource.getConnection(connectionString);
		String sql = "select version from server;";
		PreparedStatement pstmt = null;
		
		try {
		
			pstmt = sd.prepareStatement(sql);
			ResultSet rs = pstmt.executeQuery();
			String v = "";
			if(rs.next()) {
				v = rs.getString(1);
			}
			response = Response.ok(v).build();
			
			
		}  catch (Exception e) {
			log.log(Level.SEVERE, "Exception", e);
			response = Response.serverError().build();
		} finally {
			
			try {if (pstmt != null) {pstmt.close();	}} catch (Exception e) {	}
			SDDataSource.closeConnection(connectionString, sd);
			
		}

		return response;
	}
}

