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
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.Application;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;

import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.Utilities.SDDataSource;
import org.smap.sdal.managers.InterfaceManager;
import org.smap.sdal.managers.SharePointManager;
import org.smap.sdal.model.SharePointConnection;
import org.smap.sdal.model.SharePointField;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.logging.Level;
import java.util.logging.Logger;

/*
 * GET /sharepoint/lists — return the titles of all non-hidden lists on the
 * configured SharePoint server for the caller's organisation.
 */
@Path("/sharepoint/lists")
public class SharePointLists extends Application {

	private static Logger log = Logger.getLogger(SharePointLists.class.getName());

	Authorise adminAuth;

	public SharePointLists() {
		ArrayList<String> auth = new ArrayList<>();
		auth.add(Authorise.ANALYST);		// Analysts set up notifications that write to a list
		auth.add(Authorise.ADMIN);
		adminAuth = new Authorise(auth, null);
	}

	@GET
	@Produces(MediaType.APPLICATION_JSON)
	public Response getLists(@Context HttpServletRequest request,
			@QueryParam("interface") int interfaceId) {

		String conn = "surveyKPI-SharePointLists-get";
		Connection sd = SDDataSource.getConnection(conn);
		adminAuth.isAuthorised(sd, request, request.getRemoteUser());

		try {
			SharePointConnection sp = getConnection(sd, request, interfaceId);
			if(sp == null) {
				return notSetUp();
			}
			List<String> titles = SharePointManager.getAvailableLists(sp);
			return Response.ok(new Gson().toJson(titles)).build();
		} catch (Exception e) {
			log.log(Level.SEVERE, e.getMessage(), e);
			return Response.serverError().entity(e.getMessage()).build();
		} finally {
			SDDataSource.closeConnection(conn, sd);
		}
	}

	/*
	 * The non-hidden fields of a list
	 * Used to populate the column-name dropdowns in the notification and resource editors
	 */
	@GET
	@Path("/{listTitle}/fields")
	@Produces(MediaType.APPLICATION_JSON)
	public Response getListFields(@Context HttpServletRequest request,
			@PathParam("listTitle") String listTitle,
			@QueryParam("interface") int interfaceId) {

		String conn = "surveyKPI-SharePointLists-fields";
		Connection sd = SDDataSource.getConnection(conn);
		adminAuth.isAuthorised(sd, request, request.getRemoteUser());

		try {
			SharePointConnection sp = getConnection(sd, request, interfaceId);
			if(sp == null) {
				return notSetUp();
			}
			List<SharePointField> fields = SharePointManager.getListFields(sp, listTitle);
			return Response.ok(new GsonBuilder().disableHtmlEscaping().create().toJson(fields)).build();
		} catch (Exception e) {
			log.log(Level.SEVERE, e.getMessage(), e);
			return Response.serverError().entity(e.getMessage()).build();
		} finally {
			SDDataSource.closeConnection(conn, sd);
		}
	}

	private SharePointConnection getConnection(Connection sd, HttpServletRequest request, int interfaceId) throws Exception {
		int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());
		return new InterfaceManager().getSharePoint(sd, oId, interfaceId);
	}

	private Response notSetUp() {
		return Response.status(Response.Status.BAD_REQUEST).entity("SharePoint has not been set up").build();
	}
}
