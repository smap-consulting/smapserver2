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

import java.sql.Connection;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Locale;
import java.util.ResourceBundle;
import java.util.logging.Level;
import java.util.logging.Logger;

import jakarta.servlet.http.HttpServletRequest;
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

import org.smap.sdal.Utilities.AuthorisationException;
import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.Utilities.ResultsDataSource;
import org.smap.sdal.Utilities.SDDataSource;
import org.smap.sdal.managers.RetentionManager;
import org.smap.sdal.model.RetentionStatus;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

/*
 * Retention of a bundle's cases
 *
 * GET  /retention/{sId}?months=&action=&tz=   the bundle's retention and the cases due; months and action preview a
 *                                             setting before it is saved
 * POST /retention/{sId}/run  asOf=yyyy-mm-dd  dispose of the cases due as of a date, the server owner only, for testing
 */
@Path("/retention")
@Produces(MediaType.APPLICATION_JSON)
public class Retention extends Application {

	private static Logger log = Logger.getLogger(Retention.class.getName());

	Authorise a = new Authorise(new ArrayList<>(Arrays.asList(Authorise.ADMIN, Authorise.ANALYST)), null);
	Authorise aOwner = new Authorise(null, Authorise.OWNER);
	Gson gson = new GsonBuilder().disableHtmlEscaping().create();

	@GET
	@Path("/{sId}")
	public Response getStatus(@Context HttpServletRequest request,
			@PathParam("sId") int sId,
			@QueryParam("months") Integer months,
			@QueryParam("action") String action,
			@QueryParam("tz") String tz) {

		String connectionString = "surveyKPI-Retention-status";
		Connection sd = SDDataSource.getConnection(connectionString);
		Connection cResults = null;
		try {
			a.isAuthorised(sd, request, request.getRemoteUser());
			a.isValidSurvey(sd, request.getRemoteUser(), sId, false,
					GeneralUtilityMethods.isSuperUser(sd, request, request.getRemoteUser()));
			if(months != null && (months < 0 || months > 1200)) {
				months = null;
			}
			cResults = ResultsDataSource.getConnection(connectionString);
			RetentionStatus status = new RetentionManager(localisation(sd, request))
					.getStatus(sd, cResults, sId, months, action, (tz == null || tz.trim().isEmpty()) ? "UTC" : tz);
			return Response.ok(gson.toJson(status)).build();
		} catch (AuthorisationException e) {
			throw e;
		} catch (Exception e) {
			log.log(Level.SEVERE, "Retention status", e);
			return Response.status(Status.INTERNAL_SERVER_ERROR).build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
			ResultsDataSource.closeConnection(connectionString, cResults);
		}
	}

	@POST
	@Path("/{sId}/run")
	@Produces(MediaType.TEXT_PLAIN)
	public Response run(@Context HttpServletRequest request,
			@PathParam("sId") int sId,
			@FormParam("asOf") String asOf) {

		String connectionString = "surveyKPI-Retention-run";
		Connection sd = SDDataSource.getConnection(connectionString);
		Connection cResults = null;
		try {
			aOwner.isAuthorised(sd, request, request.getRemoteUser());
			aOwner.isValidSurvey(sd, request.getRemoteUser(), sId, false, true);
			Timestamp when;
			try {
				when = asOf == null || asOf.trim().isEmpty() ? new Timestamp(System.currentTimeMillis())
						: Timestamp.valueOf(LocalDate.parse(asOf.trim()).atStartOfDay());
			} catch (Exception e) {
				return Response.status(Status.BAD_REQUEST).entity("asOf must be a date yyyy-mm-dd").build();
			}
			cResults = ResultsDataSource.getConnection(connectionString);
			int count = new RetentionManager(localisation(sd, request)).dispose(sd, cResults,
					GeneralUtilityMethods.getGroupSurveyIdent(sd, sId), when, request.getRemoteUser(),
					GeneralUtilityMethods.getBasePath(request));
			return Response.ok(String.valueOf(count)).build();
		} catch (AuthorisationException e) {
			throw e;
		} catch (Exception e) {
			log.log(Level.SEVERE, "Retention run", e);
			return Response.status(Status.INTERNAL_SERVER_ERROR).build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
			ResultsDataSource.closeConnection(connectionString, cResults);
		}
	}

	private ResourceBundle localisation(Connection sd, HttpServletRequest request) throws Exception {
		Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
		return ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
	}
}
