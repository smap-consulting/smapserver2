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
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.Application;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;

import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.Utilities.SDDataSource;
import org.smap.sdal.managers.Dhis2Manager;
import org.smap.sdal.managers.Dhis2ServerManager;
import org.smap.sdal.model.Dhis2Server;

import com.google.gson.Gson;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.logging.Logger;

/*
 * What the organisation's DHIS2 connection offers
 * The connection itself is set up as an interface, see Interfaces
 */
@Path("/dhis2/server")
public class Dhis2ServerConfig extends Application {

	private static Logger log = Logger.getLogger(Dhis2ServerConfig.class.getName());

	Authorise adminAuth;

	public Dhis2ServerConfig() {
		ArrayList<String> auth = new ArrayList<>();
		auth.add(Authorise.ADMIN);
		adminAuth = new Authorise(auth, null);
	}

	// -------------------------------------------------------------------------
	// GET optionsets, what the connected instance offers
	// -------------------------------------------------------------------------

	/*
	 * Asked of the DHIS2 instance rather than of Smap, so that someone setting up a resource
	 * chooses from a list rather than having to know a uid
	 */
	@GET
	@Path("/optionsets")
	@Produces(MediaType.APPLICATION_JSON)
	public Response getOptionSets(@Context HttpServletRequest request) {

		String conn = "surveyKPI-Dhis2ServerConfig-optionsets";
		Connection sd = SDDataSource.getConnection(conn);
		adminAuth.isAuthorised(sd, request, request.getRemoteUser());

		try {
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());
			Dhis2Server server = new Dhis2ServerManager().getWithToken(sd, oId);
			if(server == null) {
				return Response.status(Response.Status.BAD_REQUEST)
						.entity("No DHIS2 connection has been set up").build();
			}

			return Response.ok(new Gson().toJson(new Dhis2Manager().listOptionSets(server))).build();

		} catch (Exception e) {
			// Reaching DHIS2 can fail for reasons the user can act on, so pass the reason back
			log.info("DHIS2 option sets could not be read: " + e.getMessage());
			return Response.status(Response.Status.BAD_REQUEST).entity(e.getMessage()).build();
		} finally {
			SDDataSource.closeConnection(conn, sd);
		}
	}
}
