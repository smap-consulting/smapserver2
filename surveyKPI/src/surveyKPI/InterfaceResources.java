package surveyKPI;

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

import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.DELETE;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.PUT;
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
import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.Utilities.SDDataSource;
import org.smap.sdal.managers.CsvTableManager;
import org.smap.sdal.managers.InterfaceResourceManager;
import org.smap.sdal.model.CsvHeader;
import org.smap.sdal.model.InterfaceResource;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Locale;
import java.util.ResourceBundle;
import java.util.logging.Level;
import java.util.logging.Logger;

/*
 * Reference data read from the organisation's interfaces and cached as CSV
 * Replaces /sharepoint/listmaps and /dhis2/maps
 */
@Path("/interfaces/resources")
public class InterfaceResources extends Application {

	private static Logger log = Logger.getLogger(InterfaceResources.class.getName());

	private static final int SAMPLE_ROWS = 20;		// Enough to see the shape of the data

	Authorise adminAuth;

	public InterfaceResources() {
		ArrayList<String> auth = new ArrayList<>();
		auth.add(Authorise.ADMIN);
		adminAuth = new Authorise(auth, null);
	}

	/*
	 * Also used by the form editor to list what a question can refer to
	 */
	@GET
	@Produces(MediaType.APPLICATION_JSON)
	public Response list(@Context HttpServletRequest request) {

		String conn = "surveyKPI-InterfaceResources-list";
		Connection sd = SDDataSource.getConnection(conn);
		adminAuth.isAuthorised(sd, request, request.getRemoteUser());

		try {
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());
			Gson gson = new GsonBuilder().disableHtmlEscaping().create();
			return Response.ok(gson.toJson(new InterfaceResourceManager().list(sd, oId))).build();
		} catch (Exception e) {
			log.log(Level.SEVERE, e.getMessage(), e);
			return Response.serverError().build();
		} finally {
			SDDataSource.closeConnection(conn, sd);
		}
	}

	@POST
	@Produces(MediaType.APPLICATION_JSON)
	public Response create(@Context HttpServletRequest request, String body) {
		return save(request, body, 0);
	}

	@PUT
	@Path("/{id}")
	@Produces(MediaType.APPLICATION_JSON)
	public Response update(@Context HttpServletRequest request, @PathParam("id") int id, String body) {
		return save(request, body, id);
	}

	@DELETE
	@Path("/{id}")
	public Response delete(@Context HttpServletRequest request, @PathParam("id") int id) {

		String conn = "surveyKPI-InterfaceResources-delete";
		Connection sd = SDDataSource.getConnection(conn);
		adminAuth.isAuthorised(sd, request, request.getRemoteUser());

		try {
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());
			new InterfaceResourceManager().delete(sd, oId, id, GeneralUtilityMethods.getBasePath(request),
					getLocalisation(sd, request));
			return Response.ok().build();
		} catch (ApplicationException e) {
			return Response.status(Status.BAD_REQUEST).entity(message(e)).build();
		} catch (Exception e) {
			log.log(Level.SEVERE, e.getMessage(), e);
			return Response.serverError().build();
		} finally {
			SDDataSource.closeConnection(conn, sd);
		}
	}

	/*
	 * Read the data now.  A failure is recorded against the resource and reported
	 */
	@POST
	@Path("/{id}/sync")
	@Produces(MediaType.APPLICATION_JSON)
	public Response sync(@Context HttpServletRequest request, @PathParam("id") int id) {

		String conn = "surveyKPI-InterfaceResources-sync";
		Connection sd = SDDataSource.getConnection(conn);
		adminAuth.isAuthorised(sd, request, request.getRemoteUser());

		try {
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());
			InterfaceResourceManager rm = new InterfaceResourceManager();
			InterfaceResource r = rm.get(sd, oId, id);
			if(r == null) {
				return Response.status(Status.NOT_FOUND).build();
			}
			try {
				int count = rm.syncOne(sd, r, getLocalisation(sd, request));
				HashMap<String, Object> result = new HashMap<>();
				result.put("count", count);
				return Response.ok(new Gson().toJson(result)).build();
			} catch (Exception e) {
				log.info("Interface resource sync failed for " + r.file_name + ": " + e.getMessage());
				rm.updateSyncStatus(sd, r.id, 0, r.row_count, message(e));
				return Response.status(Status.BAD_REQUEST).entity(message(e)).build();
			}
		} catch (Exception e) {
			log.log(Level.SEVERE, e.getMessage(), e);
			return Response.serverError().build();
		} finally {
			SDDataSource.closeConnection(conn, sd);
		}
	}

	/*
	 * The columns and first rows of the cached data, so they can be seen when writing a filter
	 */
	@GET
	@Path("/{id}/data")
	@Produces(MediaType.APPLICATION_JSON)
	public Response data(@Context HttpServletRequest request, @PathParam("id") int id) {

		String conn = "surveyKPI-InterfaceResources-data";
		Connection sd = SDDataSource.getConnection(conn);
		adminAuth.isAuthorised(sd, request, request.getRemoteUser());

		try {
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());
			InterfaceResource r = new InterfaceResourceManager().get(sd, oId, id);
			if(r == null) {
				return Response.status(Status.NOT_FOUND).build();
			}
			CsvTableManager csvMgr = new CsvTableManager(sd, getLocalisation(sd, request), oId, 0, r.file_name);
			ArrayList<String> columns = new ArrayList<>();
			if(csvMgr.getHeaders() != null) {
				for(CsvHeader h : csvMgr.getHeaders()) {
					columns.add(h.fName);
				}
			}
			HashMap<String, Object> result = new HashMap<>();
			result.put("name", r.file_name);
			result.put("columns", columns);
			result.put("rows", csvMgr.getSampleRows(SAMPLE_ROWS));
			result.put("total", r.row_count);
			return Response.ok(new GsonBuilder().disableHtmlEscaping().create().toJson(result)).build();
		} catch (Exception e) {
			log.log(Level.SEVERE, e.getMessage(), e);
			return Response.serverError().build();
		} finally {
			SDDataSource.closeConnection(conn, sd);
		}
	}

	/*
	 * What an interface offers, see InterfaceResourceManager.available
	 */
	@GET
	@Path("/available/{interfaceId}")
	@Produces(MediaType.APPLICATION_JSON)
	public Response available(@Context HttpServletRequest request,
			@PathParam("interfaceId") int interfaceId,
			@QueryParam("resource") String resource) {

		String conn = "surveyKPI-InterfaceResources-available";
		Connection sd = SDDataSource.getConnection(conn);
		adminAuth.isAuthorised(sd, request, request.getRemoteUser());

		try {
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());
			Object a = new InterfaceResourceManager().available(sd, oId, interfaceId, resource);
			return Response.ok(new GsonBuilder().disableHtmlEscaping().create().toJson(a)).build();
		} catch (IllegalArgumentException e) {
			return Response.status(Status.BAD_REQUEST).entity(message(e)).build();
		} catch (Exception e) {
			// Reaching the other system can fail for reasons the user can act on
			log.info("Interface resources could not be listed: " + e.getMessage());
			return Response.status(Status.BAD_REQUEST).entity(message(e)).build();
		} finally {
			SDDataSource.closeConnection(conn, sd);
		}
	}

	private Response save(HttpServletRequest request, String body, int id) {

		String conn = "surveyKPI-InterfaceResources-save";
		Connection sd = SDDataSource.getConnection(conn);
		adminAuth.isAuthorised(sd, request, request.getRemoteUser());

		try {
			InterfaceResource r = new Gson().fromJson(body, InterfaceResource.class);
			if(r == null) {
				return Response.status(Status.BAD_REQUEST).entity("No resource").build();
			}
			r.id = id;
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());
			int newId = new InterfaceResourceManager().save(sd, oId, r);
			return Response.ok("{\"id\":" + newId + "}").build();
		} catch (IllegalArgumentException e) {
			return Response.status(Status.BAD_REQUEST).entity(message(e)).build();
		} catch (Exception e) {
			log.log(Level.SEVERE, e.getMessage(), e);
			return Response.serverError().build();
		} finally {
			SDDataSource.closeConnection(conn, sd);
		}
	}

	private ResourceBundle getLocalisation(Connection sd, HttpServletRequest request) throws Exception {
		Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
		return ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
	}

	/*
	 * Some exceptions carry no message, give the type instead so the reply is never empty
	 */
	private static String message(Exception e) {
		return e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
	}
}
