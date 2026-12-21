package koboToolboxApi;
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
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Locale;
import java.util.ResourceBundle;
import java.util.logging.Level;
import java.util.logging.Logger;

import jakarta.ws.rs.Consumes;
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

import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.Utilities.SDDataSource;
import org.smap.sdal.Utilities.ServerSettings;
import org.smap.sdal.managers.LogManager;
import org.smap.sdal.managers.UserLocationManager;
import org.smap.sdal.managers.BackgroundReportsManager;
import org.smap.sdal.managers.UserManager;
import org.smap.sdal.managers.UserTrailManager;
import org.smap.sdal.model.Trail;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

/*
 * Provides access to user information
 */
@Path("/v1/users")
public class Users extends Application {
	
	Authorise a = null;
	Authorise aTrail = null;
	private static Logger log =
			Logger.getLogger(UserLocationManager.class.getName());

	LogManager lm = new LogManager();		// Application log

	public Users() {
		ArrayList<String> authorisations = new ArrayList<String> ();	
		authorisations.add(Authorise.ANALYST);
		authorisations.add(Authorise.ADMIN);
		authorisations.add(Authorise.VIEW_DATA);
		a = new Authorise(authorisations, null);

		// Trails are personal location history: same roles as the console trail page, not view data
		ArrayList<String> trailAuthorisations = new ArrayList<String> ();
		trailAuthorisations.add(Authorise.ANALYST);
		trailAuthorisations.add(Authorise.ADMIN);
		aTrail = new Authorise(trailAuthorisations, null);
	}

	/*
	 * Returns a list of user locations in geojson
	 */
	@GET
	@Path("/locations")
	@Produces("application/json")
	public Response getUserLocation(@Context HttpServletRequest request,
			@QueryParam("project") int pId,				// Project Id
			@QueryParam("tz") String tz) { 

		Response response = null;
		String connectionString = "API - getUserLocations";

		// Authorisation - Access
		Connection sd = SDDataSource.getConnection(connectionString);
		a.isAuthorised(sd, request, request.getRemoteUser());
		
		tz = (tz == null) ? "UTC" : tz;
		
		try {
			// Get the users locale
			String language = GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser());
			Locale locale = new Locale(language);
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
			
			UserLocationManager ulm = new UserLocationManager(localisation, tz);
			ulm.setKeys(GeneralUtilityMethods.getApiV1Keys(localisation, language));
			response = Response.ok(ulm.getUserLocations(sd, 
					pId,
					0,
					0,
					request.getRemoteUser(),
					false
					)).build();
			
		} catch (SQLException e) {
			e.printStackTrace();
			response = Response.serverError().build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
		}

		return response;
	}
	
	/*
	 * Update a users location
	 */
	@POST
	@Path("/location")
	@Consumes(MediaType.APPLICATION_FORM_URLENCODED)
	@Produces("application/json")
	public Response updateUserLocation(@Context HttpServletRequest request,
			@FormParam("lat") String latString,
			@FormParam("lon") String lonString) { 

		Response response = null;
		String connectionString = "API - updateUserLocation";

		// Authorisation not required as a user only updates their own location
		Connection sd = SDDataSource.getConnection(connectionString);
		
		try {
			// Get the users locale
			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
			
			UserLocationManager ulm = new UserLocationManager(localisation, "UTC");
			Double lat = 0.0;
			Double lon = 0.0;
			try {
				lat = Double.valueOf(latString);
				lon = Double.valueOf(lonString);
			} catch (Exception e) {
				log.log(Level.SEVERE, "invalid lat or lon value: " + latString + " : " + lonString, e);
			}
			if(!(lat == 0.0 && lon == 0.0)) {
				int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());
				ulm.recordRefresh(sd, oId, request.getRemoteUser(), lat, lon, 
						0L, null, null, null, false);
				// log.info("User Location update: " + latString + " : " + lonString);
			} else {
				// log.info("++++++++++++++++++++++++++++++++++++++++++++++++++++++++++ User Location 0.0 0.0: ");
			}
			
			response = Response.ok().build();
			
		} catch (Exception e) {
			log.log(Level.SEVERE, e.getMessage(), e);
			response = Response.serverError().build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
		}

		return response;
	}
	
	private static final long MAX_TRAIL_MILLIS = 366L * 24L * 3600L * 1000L;	// longest period one request may cover

	/*
	 * Returns the location trail recorded by FieldTask for a user, as points in Web Mercator (EPSG:3857)
	 * Same data as the console's /surveyKPI/usertrail/trail, for API clients using basic authentication
	 *  startDate, endDate: epoch milliseconds, required, at most a year apart
	 * Authorisation: analyst or admin, and the user must belong to the caller's organisation
	 */
	@GET
	@Path("/{ident}/trail")
	@Produces("application/json")
	public Response getUserTrail(@Context HttpServletRequest request,
			@PathParam("ident") String userIdent,
			@QueryParam("startDate") long startDate,
			@QueryParam("endDate") long endDate,
			@QueryParam("tz") String tz) {

		String connectionString = "API - getUserTrail";

		// Authorisation - Access.  Done before the try block as a failure closes the connection
		Connection sd = SDDataSource.getConnection(connectionString);
		aTrail.isAuthorised(sd, request, request.getRemoteUser());
		int uId = 0;
		try {
			uId = GeneralUtilityMethods.getUserId(sd, userIdent);
		} catch (SQLException e) {
			log.log(Level.SEVERE, e.getMessage(), e);
		}
		aTrail.isValidUser(sd, request.getRemoteUser(), uId);	// unknown users fail here too, so idents cannot be probed
		// End Authorisation

		Response response = null;
		try {
			if(startDate <= 0 || endDate <= startDate || endDate - startDate > MAX_TRAIL_MILLIS) {
				return Response.status(Response.Status.BAD_REQUEST)
						.entity("{\"msg\": \"startDate and endDate are required, in epoch milliseconds, at most a year apart\"}")
						.build();
			}
			tz = (tz == null || !GeneralUtilityMethods.isValidTimezone(sd, tz)) ? "UTC" : tz;

			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);

			HashMap<String, String> params = new HashMap<>();
			params.put(BackgroundReportsManager.PARAM_START_DATE, String.valueOf(startDate));
			params.put(BackgroundReportsManager.PARAM_END_DATE, String.valueOf(endDate));
			params.put(BackgroundReportsManager.PARAM_USER_ID, String.valueOf(uId));
			params.put(BackgroundReportsManager.PARAM_MPS, "200");

			UserTrailManager utm = new UserTrailManager(localisation, tz);
			Trail trail = new Trail();
			trail.features = utm.generateGeoJson(sd, 0, params, false);

			Gson gson = new GsonBuilder().disableHtmlEscaping().setDateFormat("yyyy-MM-dd HH:mm:ss").create();
			response = Response.ok(gson.toJson(trail)).build();

		} catch (Exception e) {
			log.log(Level.SEVERE, e.getMessage(), e);
			response = Response.serverError().entity("{\"msg\": \"trail not available\"}").build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
		}

		return response;
	}

	/*
	 * Changes a user current organisation
	 */
	@GET
	@Path("/organisation/{org}")
	@Produces("application/json")
	public Response setUserOrganisation(@Context HttpServletRequest request,
			@PathParam("org") String orgName) { 

		Response response = null;
		String connectionString = "API - setUserOrganisation";

		// Authorisation - Not required the current organisation for the authenticated user will be changed

		Connection sd = SDDataSource.getConnection(connectionString);
		try {
			// Get the users locale
			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
			
			ServerSettings.setBasePath(request);
			// log.info("New organisation name: " + orgName);
			UserManager um = new UserManager(localisation);
			int newOrgId = GeneralUtilityMethods.getOrganisationIdfromName(sd, orgName);
			um.switchUsersOrganisation(sd, newOrgId, request.getRemoteUser(), true);
			// The user just changed their own organisation, so drop the context loaded
			// before the switch
			GeneralUtilityMethods.clearUserContext(request);
			response = Response.ok("{}").build();
		} catch (Exception e) {
			e.printStackTrace();
			response = Response.serverError().entity("{msg: \"" + e.getMessage() + "\"}").build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
		}

		return response;
	}

}

