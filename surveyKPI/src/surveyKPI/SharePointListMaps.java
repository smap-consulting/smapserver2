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
import jakarta.ws.rs.core.Application;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.Response.Status;

import org.smap.sdal.Utilities.ApplicationException;
import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.Utilities.SDDataSource;
import org.smap.sdal.managers.InterfaceManager;
import org.smap.sdal.managers.SharePointListMapManager;
import org.smap.sdal.model.SharePointConnection;
import org.smap.sdal.model.SharePointListMap;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.Locale;
import java.util.ResourceBundle;
import java.util.logging.Level;
import java.util.logging.Logger;

/*
 * CRUD + sync-now for SharePoint list mappings.
 * All endpoints are org-scoped (admin only).
 */
@Path("/sharepoint/listmaps")
public class SharePointListMaps extends Application {

	private static Logger log = Logger.getLogger(SharePointListMaps.class.getName());

	Authorise adminAuth;

	public SharePointListMaps() {
		ArrayList<String> auth = new ArrayList<>();
		auth.add(Authorise.ADMIN);
		adminAuth = new Authorise(auth, null);
	}

	// -------------------------------------------------------------------------
	// GET — list all mappings for the caller's org
	// -------------------------------------------------------------------------

	@GET
	@Produces(MediaType.APPLICATION_JSON)
	public Response getMappings(@Context HttpServletRequest request) {

		String conn = "surveyKPI-SharePointListMaps-get";
		Connection sd = SDDataSource.getConnection(conn);
		adminAuth.isAuthorised(sd, request, request.getRemoteUser());

		try {
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());
			ArrayList<SharePointListMap> maps = new SharePointListMapManager().getMappings(sd, oId);
			Gson gson = new GsonBuilder().disableHtmlEscaping().setDateFormat("yyyy-MM-dd HH:mm:ss").create();
			return Response.ok(gson.toJson(maps)).build();
		} catch (Exception e) {
			log.log(Level.SEVERE, e.getMessage(), e);
			return Response.serverError().entity(e.getMessage()).build();
		} finally {
			SDDataSource.closeConnection(conn, sd);
		}
	}

	// -------------------------------------------------------------------------
	// POST — add a new mapping
	// -------------------------------------------------------------------------

	@POST
	@Produces(MediaType.APPLICATION_JSON)
	public Response addMapping(@Context HttpServletRequest request, String body) {

		String conn = "surveyKPI-SharePointListMaps-post";
		Connection sd = SDDataSource.getConnection(conn);
		adminAuth.isAuthorised(sd, request, request.getRemoteUser());

		try {
			SharePointListMap m = new Gson().fromJson(body, SharePointListMap.class);
			if(m.smap_name != null && m.smap_name.contains(" ")) {
				return Response.status(Response.Status.BAD_REQUEST)
						.entity("Smap name must not contain spaces").build();
			}
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());
			int newId = new SharePointListMapManager().addMapping(sd, oId, m);
			if (newId < 0) {
				return Response.serverError().entity("Insert failed").build();
			}
			m.id = newId;
			m.o_id = oId;
			return Response.ok(new Gson().toJson(m)).build();
		} catch (Exception e) {
			log.log(Level.SEVERE, e.getMessage(), e);
			return Response.serverError().entity(e.getMessage()).build();
		} finally {
			SDDataSource.closeConnection(conn, sd);
		}
	}

	// -------------------------------------------------------------------------
	// PUT — update an existing mapping
	// -------------------------------------------------------------------------

	@PUT
	@Path("/{id}")
	public Response updateMapping(@Context HttpServletRequest request,
			@PathParam("id") int id, String body) {

		String conn = "surveyKPI-SharePointListMaps-put";
		Connection sd = SDDataSource.getConnection(conn);
		adminAuth.isAuthorised(sd, request, request.getRemoteUser());

		try {
			SharePointListMap m = new Gson().fromJson(body, SharePointListMap.class);
			m.id = id;
			new SharePointListMapManager().updateMapping(sd, m);
			return Response.ok().build();
		} catch (Exception e) {
			log.log(Level.SEVERE, e.getMessage(), e);
			return Response.serverError().entity(e.getMessage()).build();
		} finally {
			SDDataSource.closeConnection(conn, sd);
		}
	}

	// -------------------------------------------------------------------------
	// DELETE — remove a mapping
	// -------------------------------------------------------------------------

	@DELETE
	@Path("/{id}")
	public Response deleteMapping(@Context HttpServletRequest request,
			@PathParam("id") int id) {

		String conn = "surveyKPI-SharePointListMaps-delete";
		Connection sd = SDDataSource.getConnection(conn);
		adminAuth.isAuthorised(sd, request, request.getRemoteUser());

		try {
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources",
					new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser())));
			new SharePointListMapManager().deleteMapping(sd, id,
					GeneralUtilityMethods.getBasePath(request), localisation);
			return Response.ok().build();
		} catch (ApplicationException e) {
			/*
			 * Still in use is an answer, not a server fault.  Tell the caller plainly so the
			 * page can show which surveys are holding it
			 */
			log.info("Refused delete: " + e.getMessage());
			return Response.status(Response.Status.BAD_REQUEST).entity(e.getMessage()).build();
		} catch (Exception e) {
			log.log(Level.SEVERE, e.getMessage(), e);
			return Response.serverError().entity(e.getMessage()).build();
		} finally {
			SDDataSource.closeConnection(conn, sd);
		}
	}

	// -------------------------------------------------------------------------
	// POST /{id}/sync — trigger an immediate sync for one mapping
	// -------------------------------------------------------------------------

	@POST
	@Path("/{id}/sync")
	public Response syncNow(@Context HttpServletRequest request,
			@PathParam("id") int id) {

		String conn = "surveyKPI-SharePointListMaps-syncNow";
		Connection sd = SDDataSource.getConnection(conn);
		adminAuth.isAuthorised(sd, request, request.getRemoteUser());

		try {
			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);

			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());
			ArrayList<SharePointListMap> maps = new SharePointListMapManager().getMappings(sd, oId);
			SharePointListMap target = null;
			for (SharePointListMap m : maps) {
				if (m.id == id) { target = m; break; }
			}
			if (target == null) {
				return Response.status(Status.NOT_FOUND).entity("Mapping not found").build();
			}

			SharePointConnection sp = new InterfaceManager().getSharePoint(sd, oId);
			if (sp == null) {
				return Response.status(Status.BAD_REQUEST).entity("SharePoint has not been set up").build();
			}
			int count = new SharePointListMapManager().syncOne(sd, target, sp, localisation);
			return Response.ok("{\"count\":" + count + "}").type(MediaType.APPLICATION_JSON).build();
		} catch (Exception e) {
			log.log(Level.SEVERE, e.getMessage(), e);
			return Response.serverError().entity(e.getMessage()).build();
		} finally {
			SDDataSource.closeConnection(conn, sd);
		}
	}
}
