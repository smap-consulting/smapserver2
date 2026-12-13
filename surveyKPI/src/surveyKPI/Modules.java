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
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.Application;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.Response;

import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.Utilities.SDDataSource;
import org.smap.sdal.managers.ModuleManager;
import org.smap.sdal.model.ExternalModule;
import org.smap.sdal.model.UserContext;

import com.google.gson.Gson;

/*
 * The external modules the user can open, for the Modules menu
 * Each module checks access to its own pages and services; this list only decides what is offered
 */
@Path("/modules")
public class Modules extends Application {

	private static Logger log = Logger.getLogger(Modules.class.getName());

	@GET
	@Produces("application/json")
	public Response getModules(@Context HttpServletRequest request) {

		String connectionString = "surveyKPI-Modules";
		Connection sd = SDDataSource.getConnection(connectionString);
		Response response = null;

		try {
			UserContext user = GeneralUtilityMethods.getUserContext(sd, request, request.getRemoteUser());
			ArrayList<ExternalModule> modules = new ModuleManager().getModules(sd, user);
			response = Response.ok(new Gson().toJson(modules)).build();
		} catch (Exception e) {
			log.log(Level.SEVERE, "Getting modules", e);
			response = Response.serverError().entity(e.getMessage()).build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
		}

		return response;
	}
}
