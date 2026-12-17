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
import org.smap.sdal.managers.LegalHoldManager;
import org.smap.sdal.model.LegalHold;
import org.smap.sdal.model.LegalHoldStatus;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

/*
 * Legal holds on a bundle or a case
 *
 * GET  /legalhold?released=true             the organisation's holds, security managers and organisation administrators
 * GET  /legalhold/bundles                  the organisation's bundles with a current hold
 * GET  /legalhold/status/{sId}              whether the survey's bundle or its cases are held, anyone who can see the survey
 * POST /legalhold      sId, instanceid, reason   place a hold, on the case when instanceid is given, security managers
 * POST /legalhold/{id}/release  reason      release a hold, security managers
 */
@Path("/legalhold")
@Produces(MediaType.APPLICATION_JSON)
public class LegalHolds extends Application {

	private static Logger log = Logger.getLogger(LegalHolds.class.getName());

	Authorise aSecurity = new Authorise(null, Authorise.SECURITY);
	Authorise aList = new Authorise(new ArrayList<>(Arrays.asList(Authorise.SECURITY, Authorise.ORG)), null);
	Authorise aStatus = new Authorise(new ArrayList<>(Arrays.asList(Authorise.ANALYST, Authorise.ADMIN, Authorise.MANAGE,
			Authorise.VIEW_DATA, Authorise.SECURITY)), null);
	Gson gson = new GsonBuilder().disableHtmlEscaping().create();

	@GET
	public Response getHolds(@Context HttpServletRequest request,
			@QueryParam("released") boolean released,
			@QueryParam("sId") int sId,
			@QueryParam("tz") String tz) {

		String connectionString = "surveyKPI-LegalHolds-list";
		Connection sd = SDDataSource.getConnection(connectionString);
		try {
			aList.isAuthorised(sd, request, request.getRemoteUser());
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request.getRemoteUser());
			String groupIdent = null;
			if(sId > 0) {
				aList.isValidSurvey(sd, request.getRemoteUser(), sId, false,
						GeneralUtilityMethods.isSuperUser(sd, request, request.getRemoteUser()));
				groupIdent = GeneralUtilityMethods.getGroupSurveyIdent(sd, sId);
			}
			ArrayList<LegalHold> holds = new LegalHoldManager(localisation(sd, request))
					.getHolds(sd, oId, groupIdent, released, tz(tz));
			return Response.ok(gson.toJson(holds)).build();
		} catch (AuthorisationException e) {
			throw e;
		} catch (Exception e) {
			log.log(Level.SEVERE, "Legal holds", e);
			return Response.status(Status.INTERNAL_SERVER_ERROR).build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
		}
	}

	@GET
	@Path("/bundles")
	public Response getHeldBundles(@Context HttpServletRequest request) {

		String connectionString = "surveyKPI-LegalHolds-bundles";
		Connection sd = SDDataSource.getConnection(connectionString);
		try {
			aStatus.isAuthorised(sd, request, request.getRemoteUser());
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request.getRemoteUser());
			return Response.ok(gson.toJson(new LegalHoldManager(localisation(sd, request)).getHeldBundles(sd, oId))).build();
		} catch (AuthorisationException e) {
			throw e;
		} catch (Exception e) {
			log.log(Level.SEVERE, "Held bundles", e);
			return Response.status(Status.INTERNAL_SERVER_ERROR).build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
		}
	}

	@GET
	@Path("/status/{sId}")
	public Response getStatus(@Context HttpServletRequest request,
			@PathParam("sId") int sId) {

		String connectionString = "surveyKPI-LegalHolds-status";
		Connection sd = SDDataSource.getConnection(connectionString);
		try {
			aStatus.isAuthorised(sd, request, request.getRemoteUser());
			aStatus.isValidSurvey(sd, request.getRemoteUser(), sId, false,
					GeneralUtilityMethods.isSuperUser(sd, request, request.getRemoteUser()));
			LegalHoldStatus status = new LegalHoldManager(localisation(sd, request)).getStatus(sd, sId);
			return Response.ok(gson.toJson(status)).build();
		} catch (AuthorisationException e) {
			throw e;
		} catch (Exception e) {
			log.log(Level.SEVERE, "Legal hold status", e);
			return Response.status(Status.INTERNAL_SERVER_ERROR).build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
		}
	}

	@POST
	@Produces(MediaType.TEXT_PLAIN)
	public Response place(@Context HttpServletRequest request,
			@FormParam("sId") int sId,
			@FormParam("instanceid") String instanceId,
			@FormParam("reason") String reason) {

		String connectionString = "surveyKPI-LegalHolds-place";
		Connection sd = SDDataSource.getConnection(connectionString);
		Connection cResults = null;
		try {
			aSecurity.isAuthorised(sd, request, request.getRemoteUser());
			aSecurity.isValidSurvey(sd, request.getRemoteUser(), sId, false,
					GeneralUtilityMethods.isSuperUser(sd, request, request.getRemoteUser()));
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request.getRemoteUser());
			LegalHoldManager lhm = new LegalHoldManager(localisation(sd, request));
			int id;
			reason = reason == null ? null : reason.trim();
			if(instanceId != null && !instanceId.trim().isEmpty()) {
				cResults = ResultsDataSource.getConnection(connectionString);
				id = lhm.placeCase(sd, cResults, oId, sId, instanceId.trim(), reason, request.getRemoteUser());
			} else {
				id = lhm.placeBundle(sd, oId, sId, reason, request.getRemoteUser());
			}
			return Response.ok(String.valueOf(id)).build();
		} catch (AuthorisationException e) {
			throw e;
		} catch (ApplicationException e) {
			return Response.status(Status.BAD_REQUEST).entity(e.getMessage()).build();
		} catch (Exception e) {
			log.log(Level.SEVERE, "Place legal hold", e);
			return Response.status(Status.INTERNAL_SERVER_ERROR).build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
			ResultsDataSource.closeConnection(connectionString, cResults);
		}
	}

	@POST
	@Path("/{id}/release")
	@Produces(MediaType.TEXT_PLAIN)
	public Response release(@Context HttpServletRequest request,
			@PathParam("id") int id,
			@FormParam("reason") String reason) {

		String connectionString = "surveyKPI-LegalHolds-release";
		Connection sd = SDDataSource.getConnection(connectionString);
		Connection cResults = null;
		try {
			aSecurity.isAuthorised(sd, request, request.getRemoteUser());
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request.getRemoteUser());
			cResults = ResultsDataSource.getConnection(connectionString);
			new LegalHoldManager(localisation(sd, request)).release(sd, cResults, oId, id,
					reason == null ? null : reason.trim(), request.getRemoteUser());
			return Response.ok("").build();
		} catch (AuthorisationException e) {
			throw e;
		} catch (ApplicationException e) {
			return Response.status(Status.BAD_REQUEST).entity(e.getMessage()).build();
		} catch (Exception e) {
			log.log(Level.SEVERE, "Release legal hold", e);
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
