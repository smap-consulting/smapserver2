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
import java.util.logging.Level;
import java.util.logging.Logger;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.GET;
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
import org.smap.sdal.Utilities.SDDataSource;
import org.smap.sdal.managers.AuditManager;
import org.smap.sdal.managers.LogManager;
import org.smap.sdal.managers.RecordEventManager;
import org.smap.sdal.model.AuditCaseSummary;
import org.smap.sdal.model.AuditErasure;
import org.smap.sdal.model.DataItemChangeEvent;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

/*
 * The audit kept of erased data, for organisation administrators
 * Each view is logged
 *
 * GET /erased                              the erasures of the user's organisation
 * GET /erased/{id}                         the cases kept for an erasure
 * GET /erased/{id}/history?thread=         the history kept for a case, without its content
 */
@Path("/erased")
@Produces(MediaType.APPLICATION_JSON)
public class ErasedData extends Application {

	private static Logger log = Logger.getLogger(ErasedData.class.getName());

	Authorise a = new Authorise(null, Authorise.SECURITY);
	LogManager lm = new LogManager();
	Gson gson = new GsonBuilder().disableHtmlEscaping().create();

	@GET
	public Response getErasures(@Context HttpServletRequest request,
			@QueryParam("tz") String tz) {

		String connectionString = "surveyKPI-ErasedData-list";
		Connection sd = SDDataSource.getConnection(connectionString);
		try {
			a.isAuthorised(sd, request, request.getRemoteUser());
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request.getRemoteUser());

			ArrayList<AuditErasure> list = new AuditManager().getErasures(sd, oId, tz(tz));
			lm.writeLogOrganisation(sd, oId, request.getRemoteUser(), LogManager.ERASED_DATA_VIEW,
					"List of erasures", list.size());
			return Response.ok(gson.toJson(list)).build();

		} catch (AuthorisationException e) {
			throw e;
		} catch (Exception e) {
			log.log(Level.SEVERE, "Erased data", e);
			return Response.status(Status.INTERNAL_SERVER_ERROR).build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
		}
	}

	@GET
	@Path("/{id}")
	public Response getCases(@Context HttpServletRequest request,
			@PathParam("id") int id,
			@QueryParam("tz") String tz) {

		String connectionString = "surveyKPI-ErasedData-cases";
		Connection sd = SDDataSource.getConnection(connectionString);
		try {
			a.isAuthorised(sd, request, request.getRemoteUser());
			int oId = checkErasure(sd, request, id);

			ArrayList<AuditCaseSummary> cases = new AuditManager().getCases(sd, id, tz(tz));
			lm.writeLogOrganisation(sd, oId, request.getRemoteUser(), LogManager.ERASED_DATA_VIEW,
					"Cases of erasure " + id, cases.size());
			return Response.ok(gson.toJson(cases)).build();

		} catch (AuthorisationException e) {
			throw e;
		} catch (Exception e) {
			log.log(Level.SEVERE, "Erased data", e);
			return Response.status(Status.INTERNAL_SERVER_ERROR).build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
		}
	}

	@GET
	@Path("/{id}/history")
	public Response getHistory(@Context HttpServletRequest request,
			@PathParam("id") int id,
			@QueryParam("thread") String thread,
			@QueryParam("tz") String tz) {

		String connectionString = "surveyKPI-ErasedData-history";
		Connection sd = SDDataSource.getConnection(connectionString);
		try {
			a.isAuthorised(sd, request, request.getRemoteUser());
			int oId = checkErasure(sd, request, id);
			if(thread == null || thread.trim().isEmpty()) {
				return Response.status(Status.BAD_REQUEST).build();
			}

			ArrayList<DataItemChangeEvent> events = new RecordEventManager().getErasedEvents(sd, tz(tz), id, thread);
			lm.writeLogOrganisation(sd, oId, request.getRemoteUser(), LogManager.ERASED_DATA_VIEW,
					"History of a case of erasure " + id, events.size());
			return Response.ok(gson.toJson(events)).build();

		} catch (AuthorisationException e) {
			throw e;
		} catch (Exception e) {
			log.log(Level.SEVERE, "Erased data", e);
			return Response.status(Status.INTERNAL_SERVER_ERROR).build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
		}
	}

	/*
	 * The erasure must be of the user's organisation
	 */
	private int checkErasure(Connection sd, HttpServletRequest request, int id) throws Exception {
		int oId = GeneralUtilityMethods.getOrganisationId(sd, request.getRemoteUser());
		int erasureOrg = new AuditManager().getErasureOrganisation(sd, id);
		if(erasureOrg <= 0 || erasureOrg != oId) {
			throw new AuthorisationException();
		}
		return oId;
	}

	private String tz(String tz) {
		return (tz == null || tz.trim().isEmpty()) ? "UTC" : tz;
	}
}
