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

import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.Utilities.SDDataSource;
import org.smap.sdal.managers.InterfaceManager;
import org.smap.sdal.managers.SharePointManager;
import org.smap.sdal.model.Interface;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.logging.Level;
import java.util.logging.Logger;

/*
 * The organisation's interfaces: named connections to SharePoint, DHIS2 and later other systems
 * Secrets are never returned, see InterfaceManager
 */
@Path("/interfaces")
public class Interfaces extends Application {

	private static Logger log = Logger.getLogger(Interfaces.class.getName());

	Authorise adminAuth;
	Authorise notifyAuth;

	public Interfaces() {
		ArrayList<String> auth = new ArrayList<>();
		auth.add(Authorise.ADMIN);
		adminAuth = new Authorise(auth, null);

		ArrayList<String> nAuth = new ArrayList<>();
		nAuth.add(Authorise.ANALYST);
		nAuth.add(Authorise.ADMIN);
		notifyAuth = new Authorise(nAuth, null);
	}

	/*
	 * Names and types only, for choosing an interface when setting up a notification
	 * Analysts set up notifications, so this is open to them and carries no settings
	 */
	@GET
	@Path("/summary")
	@Produces(MediaType.APPLICATION_JSON)
	public Response summary(@Context HttpServletRequest request) {

		String conn = "surveyKPI-Interfaces-summary";
		Connection sd = SDDataSource.getConnection(conn);
		notifyAuth.isAuthorised(sd, request, request.getRemoteUser());

		try {
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());
			ArrayList<HashMap<String, Object>> out = new ArrayList<>();
			for(Interface i : new InterfaceManager().list(sd, oId)) {
				HashMap<String, Object> item = new HashMap<>();
				item.put("id", i.id);
				item.put("name", i.name);
				item.put("type", i.type);
				item.put("enabled", i.enabled);
				out.add(item);
			}
			return Response.ok(new GsonBuilder().disableHtmlEscaping().create().toJson(out)).build();
		} catch (Exception e) {
			log.log(Level.SEVERE, e.getMessage(), e);
			return Response.serverError().build();
		} finally {
			SDDataSource.closeConnection(conn, sd);
		}
	}

	@GET
	@Produces(MediaType.APPLICATION_JSON)
	public Response list(@Context HttpServletRequest request) {

		String conn = "surveyKPI-Interfaces-list";
		Connection sd = SDDataSource.getConnection(conn);
		adminAuth.isAuthorised(sd, request, request.getRemoteUser());

		try {
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());
			Gson gson = new GsonBuilder().disableHtmlEscaping().create();
			return Response.ok(gson.toJson(new InterfaceManager().list(sd, oId))).build();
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

		String conn = "surveyKPI-Interfaces-delete";
		Connection sd = SDDataSource.getConnection(conn);
		adminAuth.isAuthorised(sd, request, request.getRemoteUser());

		try {
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());
			new InterfaceManager().delete(sd, oId, id);
			return Response.ok().build();
		} catch (IllegalArgumentException e) {
			return Response.status(Status.BAD_REQUEST).entity(message(e)).build();
		} catch (Exception e) {
			log.log(Level.SEVERE, e.getMessage(), e);
			return Response.serverError().build();
		} finally {
			SDDataSource.closeConnection(conn, sd);
		}
	}

	/*
	 * Try the stored connection.  Save first, the test uses what is stored
	 */
	@POST
	@Path("/{id}/test")
	@Produces(MediaType.APPLICATION_JSON)
	public Response test(@Context HttpServletRequest request, @PathParam("id") int id) {

		String conn = "surveyKPI-Interfaces-test";
		Connection sd = SDDataSource.getConnection(conn);
		adminAuth.isAuthorised(sd, request, request.getRemoteUser());

		try {
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());
			HashMap<String, Object> result = new InterfaceManager().test(sd, oId, id);
			return Response.ok(new GsonBuilder().disableHtmlEscaping().create().toJson(result)).build();
		} catch (IllegalArgumentException e) {
			return Response.status(Status.BAD_REQUEST).entity(message(e)).build();
		} catch (Exception e) {
			log.log(Level.SEVERE, e.getMessage(), e);
			return Response.serverError().build();
		} finally {
			SDDataSource.closeConnection(conn, sd);
		}
	}

	/*
	 * Discover the SharePoint farm realm GUID from its URL
	 * Needs no SharePoint credentials, so it can be used before the certificate is set up
	 */
	@GET
	@Path("/sharepoint/realm")
	@Produces(MediaType.APPLICATION_JSON)
	public Response sharePointRealm(@Context HttpServletRequest request, @QueryParam("url") String url) {

		String conn = "surveyKPI-Interfaces-realm";
		Connection sd = SDDataSource.getConnection(conn);
		adminAuth.isAuthorised(sd, request, request.getRemoteUser());
		SDDataSource.closeConnection(conn, sd);

		if(url == null || url.trim().isEmpty()) {
			return Response.status(Status.BAD_REQUEST).entity("A URL is required").build();
		}
		String u = url.trim();
		if(!u.toLowerCase().startsWith("http://") && !u.toLowerCase().startsWith("https://")) {
			return Response.status(Status.BAD_REQUEST).entity("The URL must start with http:// or https://").build();
		}
		try {
			HashMap<String, String> result = new HashMap<>();
			result.put("realm", SharePointManager.getRealm(u));
			return Response.ok(new Gson().toJson(result)).build();
		} catch (Exception e) {
			log.warning("SharePoint realm discovery failed: " + e.getMessage());
			return Response.status(Status.BAD_REQUEST).entity("The realm could not be found").build();
		}
	}

	private Response save(HttpServletRequest request, String body, int id) {

		String conn = "surveyKPI-Interfaces-save";
		Connection sd = SDDataSource.getConnection(conn);
		adminAuth.isAuthorised(sd, request, request.getRemoteUser());

		try {
			Interface in = new Gson().fromJson(body, Interface.class);
			if(in == null) {
				return Response.status(Status.BAD_REQUEST).entity("No interface").build();
			}
			in.id = id;
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());
			int newId = new InterfaceManager().save(sd, oId, in);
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

	/*
	 * Some exceptions carry no message, give the type instead so the reply is never empty
	 */
	private static String message(Exception e) {
		return e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
	}
}
