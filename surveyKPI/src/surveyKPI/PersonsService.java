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
import org.smap.sdal.managers.PersonIndexManager;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

/*
 * The people mentioned in cases
 *
 * GET  /persons?q=&tz=                          people matching a name, phone, id number or email; with no q
 *                                               the people with suggestions to review
 * GET  /persons/{id}?tz=                        a person, the cases they are in and suggestions
 * GET  /persons/case/{sId}?instanceid=&tz=      the people in a case
 * POST /persons/match/{id}  same=true|false     confirm or reject a suggestion
 * POST /persons/mention/{id}/separate           a mention is somebody else
 * GET  /persons/questions/{sId}                 the bundle's forms and questions, for the roles editor
 * GET  /persons/status/{sId}                    how far indexing of the bundle's records has got
 */
@Path("/persons")
@Produces(MediaType.APPLICATION_JSON)
public class PersonsService extends Application {

	private static Logger log = Logger.getLogger(PersonsService.class.getName());

	Authorise aPeople = new Authorise(new ArrayList<>(Arrays.asList(Authorise.ANALYST, Authorise.ADMIN)), null);
	Authorise aView = new Authorise(new ArrayList<>(Arrays.asList(Authorise.ANALYST, Authorise.ADMIN, Authorise.MANAGE,
			Authorise.VIEW_DATA)), null);
	Authorise aAdmin = new Authorise(new ArrayList<>(Arrays.asList(Authorise.ADMIN)), null);
	Gson gson = new GsonBuilder().disableHtmlEscaping().create();

	@GET
	public Response search(@Context HttpServletRequest request,
			@QueryParam("q") String q,
			@QueryParam("tz") String tz) {

		String connectionString = "surveyKPI-Persons-search";
		Connection sd = SDDataSource.getConnection(connectionString);
		Connection cResults = null;
		try {
			aPeople.isAuthorised(sd, request, request.getRemoteUser());
			cResults = ResultsDataSource.getConnection(connectionString);
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request.getRemoteUser());
			return Response.ok(gson.toJson(new PersonIndexManager(localisation(sd, request))
					.search(sd, cResults, oId, q, request.getRemoteUser(), tz(tz)))).build();
		} catch (AuthorisationException e) {
			throw e;
		} catch (Exception e) {
			log.log(Level.SEVERE, "People search", e);
			return Response.status(Status.INTERNAL_SERVER_ERROR).build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
			ResultsDataSource.closeConnection(connectionString, cResults);
		}
	}

	@GET
	@Path("/{id}")
	public Response getPerson(@Context HttpServletRequest request,
			@PathParam("id") int id,
			@QueryParam("tz") String tz) {

		String connectionString = "surveyKPI-Persons-get";
		Connection sd = SDDataSource.getConnection(connectionString);
		Connection cResults = null;
		try {
			aPeople.isAuthorised(sd, request, request.getRemoteUser());
			cResults = ResultsDataSource.getConnection(connectionString);
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request.getRemoteUser());
			return Response.ok(gson.toJson(new PersonIndexManager(localisation(sd, request))
					.getPerson(sd, cResults, oId, id, request.getRemoteUser(), tz(tz)))).build();
		} catch (AuthorisationException e) {
			throw e;
		} catch (ApplicationException e) {
			return Response.status(Status.NOT_FOUND).entity(e.getMessage()).build();
		} catch (Exception e) {
			log.log(Level.SEVERE, "Person", e);
			return Response.status(Status.INTERNAL_SERVER_ERROR).build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
			ResultsDataSource.closeConnection(connectionString, cResults);
		}
	}

	@GET
	@Path("/case/{sId}")
	public Response forCase(@Context HttpServletRequest request,
			@PathParam("sId") int sId,
			@QueryParam("instanceid") String instanceId,
			@QueryParam("tz") String tz) {

		String connectionString = "surveyKPI-Persons-case";
		Connection sd = SDDataSource.getConnection(connectionString);
		Connection cResults = null;
		try {
			aView.isAuthorised(sd, request, request.getRemoteUser());
			aView.isValidSurvey(sd, request.getRemoteUser(), sId, false,
					GeneralUtilityMethods.isSuperUser(sd, request, request.getRemoteUser()));
			cResults = ResultsDataSource.getConnection(connectionString);
			return Response.ok(gson.toJson(new PersonIndexManager(localisation(sd, request))
					.forCase(sd, cResults, sId, instanceId, request.getRemoteUser(), tz(tz)))).build();
		} catch (AuthorisationException e) {
			throw e;
		} catch (Exception e) {
			log.log(Level.SEVERE, "People in case", e);
			return Response.status(Status.INTERNAL_SERVER_ERROR).build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
			ResultsDataSource.closeConnection(connectionString, cResults);
		}
	}

	@POST
	@Path("/match/{id}")
	@Produces(MediaType.TEXT_PLAIN)
	public Response decide(@Context HttpServletRequest request,
			@PathParam("id") int id,
			@FormParam("same") boolean same,
			@FormParam("tz") String tz) {

		if (!"XMLHttpRequest".equals(request.getHeader("X-Requested-With"))) {
			throw new AuthorisationException();
		}
		String connectionString = "surveyKPI-Persons-decide";
		Connection sd = SDDataSource.getConnection(connectionString);
		Connection cResults = null;
		try {
			aPeople.isAuthorised(sd, request, request.getRemoteUser());
			cResults = ResultsDataSource.getConnection(connectionString);
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request.getRemoteUser());
			new PersonIndexManager(localisation(sd, request)).decide(sd, cResults, oId, id, same,
					request.getRemoteUser(), tz(tz));
			return Response.ok().build();
		} catch (AuthorisationException e) {
			throw e;
		} catch (ApplicationException e) {
			return Response.status(Status.BAD_REQUEST).entity(e.getMessage()).build();
		} catch (Exception e) {
			log.log(Level.SEVERE, "Person match", e);
			return Response.status(Status.INTERNAL_SERVER_ERROR).build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
			ResultsDataSource.closeConnection(connectionString, cResults);
		}
	}

	@POST
	@Path("/mention/{id}/separate")
	public Response separate(@Context HttpServletRequest request,
			@PathParam("id") int id,
			@FormParam("tz") String tz) {

		if (!"XMLHttpRequest".equals(request.getHeader("X-Requested-With"))) {
			throw new AuthorisationException();
		}
		String connectionString = "surveyKPI-Persons-separate";
		Connection sd = SDDataSource.getConnection(connectionString);
		Connection cResults = null;
		try {
			aPeople.isAuthorised(sd, request, request.getRemoteUser());
			cResults = ResultsDataSource.getConnection(connectionString);
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request.getRemoteUser());
			int person = new PersonIndexManager(localisation(sd, request)).separate(sd, cResults, oId, id,
					request.getRemoteUser(), tz(tz));
			return Response.ok("{\"person\":" + person + "}").build();
		} catch (AuthorisationException e) {
			throw e;
		} catch (ApplicationException e) {
			return Response.status(Status.BAD_REQUEST).entity(e.getMessage()).build();
		} catch (Exception e) {
			log.log(Level.SEVERE, "Person separate", e);
			return Response.status(Status.INTERNAL_SERVER_ERROR).build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
			ResultsDataSource.closeConnection(connectionString, cResults);
		}
	}

	@GET
	@Path("/questions/{sId}")
	public Response questions(@Context HttpServletRequest request, @PathParam("sId") int sId) {

		String connectionString = "surveyKPI-Persons-questions";
		Connection sd = SDDataSource.getConnection(connectionString);
		try {
			aAdmin.isAuthorised(sd, request, request.getRemoteUser());
			aAdmin.isValidSurvey(sd, request.getRemoteUser(), sId, false,
					GeneralUtilityMethods.isSuperUser(sd, request, request.getRemoteUser()));
			String group = GeneralUtilityMethods.getGroupSurveyIdent(sd, sId);
			return Response.ok(gson.toJson(new PersonIndexManager(localisation(sd, request)).getQuestions(sd, group))).build();
		} catch (AuthorisationException e) {
			throw e;
		} catch (Exception e) {
			log.log(Level.SEVERE, "People questions", e);
			return Response.status(Status.INTERNAL_SERVER_ERROR).build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
		}
	}

	@GET
	@Path("/status/{sId}")
	public Response status(@Context HttpServletRequest request, @PathParam("sId") int sId) {

		String connectionString = "surveyKPI-Persons-status";
		Connection sd = SDDataSource.getConnection(connectionString);
		try {
			aAdmin.isAuthorised(sd, request, request.getRemoteUser());
			aAdmin.isValidSurvey(sd, request.getRemoteUser(), sId, false,
					GeneralUtilityMethods.isSuperUser(sd, request, request.getRemoteUser()));
			String group = GeneralUtilityMethods.getGroupSurveyIdent(sd, sId);
			return Response.ok(gson.toJson(new PersonIndexManager(localisation(sd, request)).getStatus(sd, group))).build();
		} catch (AuthorisationException e) {
			throw e;
		} catch (Exception e) {
			log.log(Level.SEVERE, "People index status", e);
			return Response.status(Status.INTERNAL_SERVER_ERROR).build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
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
