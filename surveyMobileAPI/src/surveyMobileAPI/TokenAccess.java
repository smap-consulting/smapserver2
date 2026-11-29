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

package surveyMobileAPI;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Locale;
import java.util.ResourceBundle;
import java.util.logging.Level;
import java.util.logging.Logger;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.HEAD;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.Application;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;

import org.smap.sdal.Utilities.ApplicationException;
import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.Utilities.RequestIdentity;
import org.smap.sdal.Utilities.SDDataSource;
import org.smap.sdal.Utilities.ServerSettings;
import org.smap.sdal.managers.AssignmentsManager;
import org.smap.sdal.managers.LookupManager;
import org.smap.sdal.managers.SharedResourceManager;
import org.smap.sdal.managers.TaskManager;
import org.smap.sdal.managers.UserManager;
import org.smap.sdal.model.TaskListGeoJson;
import org.smap.sdal.model.TaskProperties;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

import surveyMobileAPI.managers.FormListManager;
import surveyMobileAPI.managers.ManifestManager;
import surveyMobileAPI.managers.UploadManager;
import surveyMobileAPI.managers.WebFormManager;

/*
 * Entry point for fieldTask requests using a token
 */
@Path("/token")
public class TokenAccess extends Application {
	
	private static Logger log = Logger.getLogger(TokenAccess.class.getName());
	Authorise a = new Authorise(null, Authorise.ENUM);
	
	// Respond with XML 
	@GET
	@Path("/formList")
	@Produces({MediaType.TEXT_XML, MediaType.APPLICATION_XML})   
	public Response getFormListToken(@Context HttpServletRequest request) throws IOException, ApplicationException {
		
		FormListManager flm = new FormListManager();
		return flm.getFormList(request);
	}
	
	@GET
	@Path("/formXML")
	@Produces(MediaType.TEXT_XML)  
	public String getFormToken(@Context HttpServletRequest request,
			@QueryParam("key") String templateName,
			@QueryParam("deviceID") String deviceId) {
		
		FormListManager flm = new FormListManager();
		return flm.getForm(request, templateName, deviceId);
	}
 
	@GET
	@Path("/refresh")
	@Produces("application/json")
	public Response getTasksCredentials(@Context HttpServletRequest request,
			@QueryParam("noprojects") boolean noProjects, 
			@QueryParam("orgs") boolean getOrgs,
			@QueryParam("linked") boolean getLinkedRefDefns, 
			@QueryParam("manifests") boolean getManifests)
			throws SQLException, ApplicationException {
		
		AssignmentsManager am = new AssignmentsManager();
		// Null - everything under /token is granted by Apache, so getTasks resolves the
		// caller from the x-api-key header rather than from REMOTE_USER
		return am.getTasks(request, null, noProjects, getOrgs,
				getLinkedRefDefns, getManifests, true);
	}
	
	@GET
	@Path("/webForm/instance/{ident}/{updateid}")
	@Produces("application/json")
	public Response getInstanceDataEndPoint(@Context HttpServletRequest request,
			@PathParam("ident") String formIdent,
			@PathParam("updateid") String updateid // Unique id of instance data
			) throws SQLException, ApplicationException {
		
		Response resp = null;
		String requester = "surveyMobileAPI-Webform-token";
		Connection sd = SDDataSource.getConnection(requester);

		try {
			String user = RequestIdentity.requireIdent(sd, request, null, RequestIdentity.SCOPE_APP);

			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, user));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
			log.info("Requesting instance as: " + user);
			WebFormManager wfm = new WebFormManager(localisation, "UTC");
			resp = wfm.getInstanceData(sd, request, formIdent, updateid, 0, user, true);
		} catch (Exception e) {
			e.printStackTrace();
		} finally {
			SDDataSource.closeConnection(requester, sd);
		}

		return resp;
	}

	/*
	 * Get task data
	 * The data is identified by the form and the unique updateid for the record
	 * The json includes an instance XML as a string
	 */
	@GET
	@Path("/webForm/instance/{ident}/task/{taskid}")
	@Produces(MediaType.APPLICATION_JSON)
	public Response getTaskDataJsonNoKey(
			@Context HttpServletRequest request, 
			@PathParam("ident") String formIdent,
			@PathParam("taskid") int taskId
	) throws IOException {

		log.info("Requesting json instance no key");

		Response resp = null;
		String requester = "surveyMobileAPI-Webform-task-token";
		Connection sd = SDDataSource.getConnection(requester);

		try {
			String user = RequestIdentity.requireIdent(sd, request, null, RequestIdentity.SCOPE_APP);

			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, user));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
			log.info("Requesting instance as: " + user);
			WebFormManager wfm = new WebFormManager(localisation, "UTC");
			resp = wfm.getInstanceData(sd, request, formIdent, null, taskId, user, true);
		} catch (Exception e) {
			e.printStackTrace();
		} finally {
			SDDataSource.closeConnection(requester, sd);
		}

		return resp;
	}

	
	/*
	 * Head request to return the actual URL to submit data to
	 * This is required by the Java Rosa protocol
	 */
	@HEAD
	@Path("/submission")
	@Produces(MediaType.TEXT_XML)
	public void getHead(@Context HttpServletRequest request,  @Context HttpServletResponse resp) {

		UploadManager ulm = new UploadManager();
		ulm.setHeaderResponse(request, resp);

	}
	
	/*
	 * Update
	 */
	@POST
	@Path("/submission")
	@Consumes(MediaType.MULTIPART_FORM_DATA)
	public Response postUpdateInstance(
			@Context HttpServletRequest request,
			@QueryParam("deviceID") String deviceId
	       ) throws IOException {
		
		UploadManager ulm = new UploadManager();
		return ulm.submission(request, null, null, deviceId);
	}
	
	/*
	 * Manifest
	 */
	@GET
	@Path("/xformsManifest")
	@Produces(MediaType.TEXT_XML)
	public String getManifest(
			@QueryParam("key") String key, 
			@Context HttpServletRequest request, 
			@Context HttpServletResponse resp
	       ) throws IOException {
		
		ManifestManager mm = new ManifestManager();
		return mm.getManifest(request, resp, key);
	}
	
	/*
	 * Survey Resource
	 */
	@GET
	@Path("/resource/{filename}/survey/{sId}")
	@Produces("application/x-download")
	public Response getSurveyFile(
			@Context HttpServletRequest request, 
			@Context HttpServletResponse response,
			@PathParam("filename") String filename,
			@PathParam("sId") int sId,
			@QueryParam("thumbs") boolean thumbs,
			@QueryParam("linked") boolean linked
	       ) throws IOException {
		
		log.info("Get Resource: " + filename + " for survey: " + sId);
		SharedResourceManager srm = new SharedResourceManager(null, null);
		return srm.getSurveyFile(request, response,filename, sId, thumbs, linked);	
	}
	
	/*
	 * Organisation Resource
	 */
	@GET
	@Path("/resource/{filename}/organisation")
	@Produces("application/x-download")
	public Response getOrganisationFile(
			@Context HttpServletRequest request, 
			@Context HttpServletResponse response,
			@PathParam("filename") String filename,
			@QueryParam("settings") boolean settings,
			@QueryParam("thumbs") boolean thumbs,
			@QueryParam("org") int requestedOrgId
	       ) throws IOException {
		
		SharedResourceManager srm = new SharedResourceManager(null, null);
		return srm.getOrganisationFile(request, response, null, requestedOrgId, filename, settings, false, thumbs);
	}
	
	@GET
	@Path("/login")
	public Response login(@Context HttpServletRequest request) throws ApplicationException {
		String connectionString = "surveyMobileAPI-token login";
		Connection sd = null;
		Response response = null;
		
		try {
			sd = SDDataSource.getConnection(connectionString);
			String user = RequestIdentity.requireIdent(sd, request, null, RequestIdentity.SCOPE_APP);
			a.isAuthorisedNoClose(sd, user);	// Authorisation - Access; the finally block closes the connection
			response = Response.ok("{}").build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
		}
		return response;
	}
	
	/*
	 * Get a record from the reference data identified by the filename and key column
	 */
	@GET
	@Path("/lookup/{survey_ident}/{filename}/{key_column}/{key_value}")
	@Produces(MediaType.APPLICATION_JSON)
	public Response lookup(@Context HttpServletRequest request,
			@PathParam("survey_ident") String surveyIdent,		// Survey that needs to lookup some data
			@PathParam("filename") String fileName,				// CSV filename, could be the identifier of another survey
			@PathParam("key_column") String keyColumn,
			@PathParam("key_value") String keyValue,
			@QueryParam("index") String indexFn,
			@QueryParam("searchType") String searchType,
			@QueryParam("expression") String expression
			) throws IOException, ApplicationException {

		LookupManager lm = new LookupManager();
		return lm.lookup(request, surveyIdent, fileName, keyColumn, 
				keyValue, indexFn, searchType, expression);
	}
	
	/*
	 * Get external choices
	 */
	@GET
	@Path("/lookup/choices/{survey_ident}/{filename}/{value_column}/{label_columns}")
	@Produces(MediaType.APPLICATION_JSON)
	public Response choices(@Context HttpServletRequest request,
			@PathParam("survey_ident") String surveyIdent,		// Survey that needs to lookup some data
			@PathParam("filename") String fileName,				// CSV filename, could be the identifier of another survey
			@PathParam("value_column") String valueColumn,
			@PathParam("label_columns") String labelColumns,
			@QueryParam("search_type") String searchType,
			@QueryParam("q_column") String qColumn,
			@QueryParam("q_value") String qValue,
			@QueryParam("f_column") String fColumn,
			@QueryParam("f_value") String fValue,
			@QueryParam("expression") String expression
			) throws IOException, ApplicationException {

		LookupManager lm = new LookupManager();
		return lm.choices(request, surveyIdent, fileName, valueColumn, 
				labelColumns, searchType, qColumn, qValue, fColumn, fValue,
				expression);	
	}
	
	/*
	 * Get external choices (Multi Language Version)
	 */
	@GET
	@Path("/lookup/mlchoices/{survey_ident}/{filename}/{question}")
	@Produces(MediaType.APPLICATION_JSON)
	public Response mlchoices(@Context HttpServletRequest request,
			@PathParam("survey_ident") String surveyIdent,		// Survey that needs to lookup some data
			@PathParam("filename") String fileName,				// CSV filename, could be the identifier of another survey
			@PathParam("question") String questionName,
			@QueryParam("search_type") String searchType,
			@QueryParam("q_column") String qColumn,
			@QueryParam("q_value") String qValue,
			@QueryParam("f_column") String fColumn,
			@QueryParam("f_value") String fValue,
			@QueryParam("expression") String expression	
			) throws IOException, ApplicationException {

		LookupManager lm = new LookupManager();
		return lm.mlchoices(request, surveyIdent, fileName, questionName, 
				searchType, qColumn, qValue, fColumn, fValue,
				expression);
	}
	
	/*
	 * Returns a single task
	 */
	@GET
	@Path("/api/v1/tasks/{id}")
	@Produces("application/json")
	public Response getTask(@Context HttpServletRequest request,
			@PathParam("id") int taskId,
			@QueryParam("tz") String tz					// Timezone
			) throws ApplicationException, Exception { 
		
		String connectionString = "surveyMobileAPI-token - get Task";
		
		// Authorisation - Access - Allow enumerators access
		Connection sd = SDDataSource.getConnection(connectionString);
		String user = null;
		try {
			user = RequestIdentity.requireIdent(sd, request, null, RequestIdentity.SCOPE_APP);
		} catch (RuntimeException e) {
			SDDataSource.closeConnection(connectionString, sd);
			throw e;
		}
		a.isAuthorised(sd, request, user);		// these close the connection themselves when they refuse
		a.isValidTask(sd, user, taskId);
		// End authorisation

		Response response = null;
		
		try {
			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, user));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
			
			String urlprefix = request.getScheme() + "://" + request.getServerName();
			
			// Get assignments
			TaskManager tm = new TaskManager(localisation, tz);
			TaskListGeoJson t = tm.getTasks(
					sd, 
					urlprefix,
					0,		// Organisation id 
					0, 		// task group id
					taskId,
					0,		// Assignment id
					true, 
					0,		// userId 
					null, 
					null,	// period 
					0,		// start 
					0,		// limit
					null,	// sort
					null,
					true);	// sort direction	
			
			if(t != null && t.features.size() > 0) {
				TaskProperties tp = t.features.get(0).properties;
				
				// Return task to calling program
				Gson gson = new GsonBuilder().disableHtmlEscaping().setDateFormat("yyyy-MM-dd HH:mm:ss").create();
				String resp = gson.toJson(tp);	
				response = Response.ok(resp).build();	
			} else {
				response = Response.serverError().entity(localisation.getString("mf_nf")).build();
			}
			
		} catch(Exception ex) {
			log.log(Level.SEVERE,ex.getMessage(), ex);
			response = Response.serverError().entity(ex.getMessage()).build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
		}
		
		return response;
	}
	
	/*
	 * Change the current organisation of the user identified by the token
	 * Same as /api/v1/users/organisation/{org} for users who log in with a password
	 */
	@GET
	@Path("/api/v1/users/organisation/{org}")
	@Produces("application/json")
	public Response setUserOrganisation(@Context HttpServletRequest request,
			@PathParam("org") String orgName) throws ApplicationException {

		String connectionString = "surveyMobileAPI-token - set organisation";
		Connection sd = SDDataSource.getConnection(connectionString);

		// Authentication and authorisation outside the try block, so a bad token is a 401 not a 500.
		// Membership of the new organisation is checked by the switch
		String user = null;
		try {
			user = RequestIdentity.requireIdent(sd, request, null, RequestIdentity.SCOPE_APP);
		} catch (RuntimeException e) {
			SDDataSource.closeConnection(connectionString, sd);
			throw e;
		}
		a.isAuthorised(sd, request, user);		// closes the connection itself when it refuses

		Response response = null;
		try {
			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, user));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);

			ServerSettings.setBasePath(request);
			UserManager um = new UserManager(localisation);
			int newOrgId = GeneralUtilityMethods.getOrganisationIdfromName(sd, orgName);
			um.switchUsersOrganisation(sd, newOrgId, user, true);
			GeneralUtilityMethods.clearUserContext(request);
			response = Response.ok("{}").build();

		} catch (ApplicationException e) {
			throw e;
		} catch (Exception e) {
			log.log(Level.SEVERE, e.getMessage(), e);
			response = Response.serverError().entity("{\"msg\": \"organisation not changed\"}").build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
		}

		return response;
	}

	/*
	 * Update
	 * No Key provided login required
	 */
	@POST
	@Path("/submission/{instanceId}")
	@Consumes(MediaType.MULTIPART_FORM_DATA)
	public Response postUpdateInstance(
			@Context HttpServletRequest request,
			@QueryParam("deviceID") String deviceId,
	        @PathParam("instanceId") String instanceId) throws IOException {
		
		log.info("Update submssion: " + instanceId);
		UploadManager ulm = new UploadManager();
		return ulm.submission(request, instanceId, null, deviceId);
	}
}


