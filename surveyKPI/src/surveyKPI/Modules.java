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
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.GET;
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
import org.smap.sdal.managers.ModuleManager;
import org.smap.sdal.model.ExternalModule;
import org.smap.sdal.model.UserContext;
import org.smap.sdal.model.UserGroup;

import com.google.gson.Gson;
import com.google.gson.JsonSyntaxException;
import com.google.gson.reflect.TypeToken;

/*
 * External modules
 * Each module checks access to its own pages and services against the groups set here
 */
@Path("/modules")
public class Modules extends Application {

	private static Logger log = Logger.getLogger(Modules.class.getName());

	Authorise aAdmin = null;

	private class Access {
		ExternalModule module;
		ArrayList<UserGroup> available;		// Groups that can be chosen
	}

	public Modules() {
		ArrayList<String> authorisations = new ArrayList<String> ();
		authorisations.add(Authorise.ADMIN);
		aAdmin = new Authorise(authorisations, null);
	}

	/*
	 * The modules the user can open, for the Modules menu
	 */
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
			response = Response.serverError().build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
		}

		return response;
	}

	/*
	 * Every registered module with the groups that can open it, for user management
	 */
	@GET
	@Path("/all")
	@Produces("application/json")
	public Response getAllModules(@Context HttpServletRequest request) {

		String connectionString = "surveyKPI-Modules-All";
		Connection sd = SDDataSource.getConnection(connectionString);
		aAdmin.isAuthorised(sd, request, request.getRemoteUser());
		Response response = null;

		try {
			response = Response.ok(new Gson().toJson(new ModuleManager().getAll(sd))).build();
		} catch (Exception e) {
			log.log(Level.SEVERE, "Getting all modules", e);
			response = Response.serverError().build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
		}

		return response;
	}

	/*
	 * The groups that can open a module and the groups that could be chosen
	 */
	@GET
	@Path("/{id}/access")
	@Produces("application/json")
	public Response getAccess(@Context HttpServletRequest request, @PathParam("id") String id) {

		String connectionString = "surveyKPI-Modules-Access";
		Connection sd = SDDataSource.getConnection(connectionString);
		aAdmin.isAuthorised(sd, request, request.getRemoteUser());
		Response response = null;

		try {
			Access access = new Access();
			access.module = new ModuleManager().get(sd, id);
			if(access.module == null) {
				response = Response.status(Status.NOT_FOUND).build();
			} else {
				access.available = GeneralUtilityMethods.getSecurityGroups(sd);
				response = Response.ok(new Gson().toJson(access)).build();
			}
		} catch (Exception e) {
			log.log(Level.SEVERE, "Getting module access", e);
			response = Response.serverError().build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
		}

		return response;
	}

	/*
	 * Set the groups that can open a module, a JSON array of group names.  Admin is always included
	 */
	@PUT
	@Path("/{id}/groups")
	@Consumes(MediaType.APPLICATION_JSON)
	@Produces(MediaType.TEXT_PLAIN)
	public Response setGroups(@Context HttpServletRequest request, @PathParam("id") String id, String body) {

		String connectionString = "surveyKPI-Modules-Groups";
		Connection sd = SDDataSource.getConnection(connectionString);
		aAdmin.isAuthorised(sd, request, request.getRemoteUser());
		Response response = null;

		try {
			ArrayList<String> groups = new Gson().fromJson(body, new TypeToken<ArrayList<String>>() {}.getType());
			new ModuleManager().setGroups(sd, id, groups);
			log.info("Groups for module " + GeneralUtilityMethods.getSafeText(id, true) + " set by " + request.getRemoteUser());
			response = Response.ok("Saved").build();
		} catch (ApplicationException e) {
			response = Response.status(Status.BAD_REQUEST).type("text/plain; charset=UTF-8").entity(e.getMessage()).build();
		} catch (JsonSyntaxException e) {
			response = Response.status(Status.BAD_REQUEST).type("text/plain; charset=UTF-8").entity("Invalid groups").build();
		} catch (Exception e) {
			log.log(Level.SEVERE, "Setting module groups", e);
			response = Response.serverError().build();
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
		}

		return response;
	}
}
