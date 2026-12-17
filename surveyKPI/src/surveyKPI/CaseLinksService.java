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

import org.smap.sdal.Utilities.ApplicationException;
import org.smap.sdal.Utilities.AuthorisationException;
import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.Utilities.ResultsDataSource;
import org.smap.sdal.Utilities.SDDataSource;
import org.smap.sdal.managers.CaseLinkManager;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

/*
 * Links between cases
 *
 * GET  /caselinks/{sId}?instanceid=&tz=            the links of a case
 * GET  /caselinks/search/{sId}?q=&tz=              records of a survey's bundle to link to
 * POST /caselinks  sId, instanceid, toSId, toInstanceid, type, note   link two cases
 * POST /caselinks/{id}/remove                      remove a link
 */
@Path("/caselinks")
@Produces(MediaType.APPLICATION_JSON)
public class CaseLinksService extends Application {

	private static Logger log = Logger.getLogger(CaseLinksService.class.getName());

	Authorise aView = new Authorise(new ArrayList<>(Arrays.asList(Authorise.ANALYST, Authorise.ADMIN, Authorise.MANAGE,
			Authorise.VIEW_DATA)), null);
	Authorise aEdit = new Authorise(new ArrayList<>(Arrays.asList(Authorise.ANALYST, Authorise.ADMIN, Authorise.MANAGE)), null);
	Gson gson = new GsonBuilder().disableHtmlEscaping().create();

	@GET
	@Path("/{sId}")
	public Response getLinks(@Context HttpServletRequest request,
			@PathParam("sId") int sId,
			@QueryParam("instanceid") String instanceId,
			@QueryParam("tz") String tz) {

		String connectionString = "surveyKPI-CaseLinks-get";
		Connection sd = SDDataSource.getConnection(connectionString);
		Connection cResults = null;
		try {
			aView.isAuthorised(sd, request, request.getRemoteUser());
			aView.isValidSurvey(sd, request.getRemoteUser(), sId, false,
					GeneralUtilityMethods.isSuperUser(sd, request, request.getRemoteUser()));
			cResults = ResultsDataSource.getConnection(connectionString);
			return Response.ok(gson.toJson(new CaseLinkManager(localisation(sd, request))
					.getLinks(sd, cResults, sId, instanceId, request.getRemoteUser(), tz(tz)))).build();
		} catch (AuthorisationException e) {
			throw e;
		} catch (ApplicationException e) {
			return Response.status(Status.BAD_REQUEST).entity(e.getMessage()).build();
		} catch (Exception e) {
			log.log(Level.SEVERE, "Case links", e);
			return Response.status(Status.INTERNAL_SERVER_ERROR).build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
			ResultsDataSource.closeConnection(connectionString, cResults);
		}
	}

	@GET
	@Path("/search/{sId}")
	public Response search(@Context HttpServletRequest request,
			@PathParam("sId") int sId,
			@QueryParam("q") String q,
			@QueryParam("tz") String tz) {

		String connectionString = "surveyKPI-CaseLinks-search";
		Connection sd = SDDataSource.getConnection(connectionString);
		Connection cResults = null;
		try {
			aEdit.isAuthorised(sd, request, request.getRemoteUser());
			aEdit.isValidSurvey(sd, request.getRemoteUser(), sId, false,
					GeneralUtilityMethods.isSuperUser(sd, request, request.getRemoteUser()));
			cResults = ResultsDataSource.getConnection(connectionString);
			return Response.ok(gson.toJson(new CaseLinkManager(localisation(sd, request))
					.search(sd, cResults, sId, q, request.getRemoteUser(), tz(tz)))).build();
		} catch (AuthorisationException e) {
			throw e;
		} catch (Exception e) {
			log.log(Level.SEVERE, "Case link search", e);
			return Response.status(Status.INTERNAL_SERVER_ERROR).build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
			ResultsDataSource.closeConnection(connectionString, cResults);
		}
	}

	@POST
	@Produces(MediaType.TEXT_PLAIN)
	public Response add(@Context HttpServletRequest request,
			@FormParam("sId") int sId,
			@FormParam("instanceid") String instanceId,
			@FormParam("toSId") int toSId,
			@FormParam("toInstanceid") String toInstanceId,
			@FormParam("type") String type,
			@FormParam("note") String note,
			@FormParam("tz") String tz) {

		String connectionString = "surveyKPI-CaseLinks-add";
		Connection sd = SDDataSource.getConnection(connectionString);
		Connection cResults = null;
		try {
			aEdit.isAuthorised(sd, request, request.getRemoteUser());
			boolean superUser = GeneralUtilityMethods.isSuperUser(sd, request, request.getRemoteUser());
			aEdit.isValidSurvey(sd, request.getRemoteUser(), sId, false, superUser);
			aEdit.isValidSurvey(sd, request.getRemoteUser(), toSId, false, superUser);
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request.getRemoteUser());
			cResults = ResultsDataSource.getConnection(connectionString);
			int id = new CaseLinkManager(localisation(sd, request)).add(sd, cResults, oId, sId, instanceId, toSId,
					toInstanceId, type, note, request.getRemoteUser(), tz(tz));
			return Response.ok(String.valueOf(id)).build();
		} catch (AuthorisationException e) {
			throw e;
		} catch (ApplicationException e) {
			return Response.status(Status.BAD_REQUEST).entity(e.getMessage()).build();
		} catch (Exception e) {
			log.log(Level.SEVERE, "Add case link", e);
			return Response.status(Status.INTERNAL_SERVER_ERROR).build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
			ResultsDataSource.closeConnection(connectionString, cResults);
		}
	}

	@POST
	@Path("/{id}/remove")
	@Produces(MediaType.TEXT_PLAIN)
	public Response remove(@Context HttpServletRequest request,
			@PathParam("id") int id,
			@FormParam("tz") String tz) {

		String connectionString = "surveyKPI-CaseLinks-remove";
		Connection sd = SDDataSource.getConnection(connectionString);
		Connection cResults = null;
		try {
			aEdit.isAuthorised(sd, request, request.getRemoteUser());
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request.getRemoteUser());
			cResults = ResultsDataSource.getConnection(connectionString);
			new CaseLinkManager(localisation(sd, request)).remove(sd, cResults, oId, id, request.getRemoteUser(), tz(tz));
			return Response.ok("").build();
		} catch (AuthorisationException e) {
			throw e;
		} catch (ApplicationException e) {
			return Response.status(Status.BAD_REQUEST).entity(e.getMessage()).build();
		} catch (Exception e) {
			log.log(Level.SEVERE, "Remove case link", e);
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

	private String tz(String tz) {
		return (tz == null || tz.trim().isEmpty()) ? "UTC" : tz;
	}
}
