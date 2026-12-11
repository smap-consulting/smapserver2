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
import java.util.Locale;
import java.util.ResourceBundle;
import java.util.logging.Level;
import java.util.logging.Logger;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.core.Application;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;

import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.Utilities.ResultsDataSource;
import org.smap.sdal.Utilities.SDDataSource;
import org.smap.sdal.managers.CodebookFrequencyManager;
import org.smap.sdal.managers.CodebookManager;
import org.smap.sdal.model.Codebook;
import org.smap.sdal.model.CodebookExportFile;
import org.smap.sdal.model.CodebookFrequencies;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

/*
 * The codebook for a survey, built from the survey definition
 *  json:	the codebook shown on the codebook page
 *  pdf:	the same as a pdf
 *  export:	DDI Codebook 2.5 or a Frictionless Data Package describing the exported data
 *  frequencies:	counts of the answers, json
 */
@Path("/codebook/{sId}")
public class CodebookService extends Application {

	private static Logger log = Logger.getLogger(CodebookService.class.getName());

	Authorise a = null;
	Authorise aData = null;		// Frequencies read the data

	public CodebookService() {
		// The same access as downloading the survey definition
		ArrayList<String> authorisations = new ArrayList<String> ();
		authorisations.add(Authorise.ANALYST);
		authorisations.add(Authorise.VIEW_DATA);
		authorisations.add(Authorise.ADMIN);
		a = new Authorise(authorisations, null);

		ArrayList<String> dataAuthorisations = new ArrayList<String> ();
		dataAuthorisations.add(Authorise.ANALYST);
		dataAuthorisations.add(Authorise.VIEW_DATA);
		aData = new Authorise(dataAuthorisations, null);
	}

	@GET
	@Produces(MediaType.APPLICATION_JSON)
	public Response getCodebook(@Context HttpServletRequest request,
			@PathParam("sId") int sId,
			@QueryParam("language") String language,
			@QueryParam("bundle") boolean bundle,
			@QueryParam("tz") String tz) {

		String connectionString = "surveyKPI-Codebook-json";
		Connection sd = SDDataSource.getConnection(connectionString);
		Connection cResults = null;
		Response response = null;
		try {
			authorise(sd, request, sId);
			cResults = ResultsDataSource.getConnection(connectionString);

			Codebook cb = getCodebook(getManager(sd, request, tz), sd, cResults, request, sId, language,
					isSuperUser(sd, request), bundle);
			Gson gson = new GsonBuilder().disableHtmlEscaping().create();
			response = Response.ok(gson.toJson(cb)).build();

		} catch (Exception e) {
			response = error(e);
		} finally {
			ResultsDataSource.closeConnection(connectionString, cResults);
			SDDataSource.closeConnection(connectionString, sd);
		}
		return response;
	}

	@GET
	@Path("/pdf")
	public Response getCodebookPdf(@Context HttpServletRequest request,
			@Context HttpServletResponse resp,
			@PathParam("sId") int sId,
			@QueryParam("language") String language,
			@QueryParam("landscape") boolean landscape,
			@QueryParam("frequencies") boolean frequencies,
			@QueryParam("bundle") boolean bundle,
			@QueryParam("tz") String tz) {

		String connectionString = "surveyKPI-Codebook-pdf";
		Connection sd = SDDataSource.getConnection(connectionString);
		Connection cResults = null;
		Response response = null;
		try {
			authorise(sd, request, sId);
			cResults = ResultsDataSource.getConnection(connectionString);

			boolean superUser = isSuperUser(sd, request);
			CodebookManager cm = getManager(sd, request, tz);
			Codebook cb = getCodebook(cm, sd, cResults, request, sId, language, superUser, bundle);
			CodebookFrequencyManager.Plan plan = frequencies ? planFrequencies(sd, cResults, request, sId, cm, cb, superUser) : null;
			SDDataSource.closeConnection(connectionString, sd);		// Not needed while counting
			sd = null;
			CodebookFrequencies fr = (plan == null) ? null : frequencyManager(cm).run(cResults, plan);

			resp.setContentType("application/pdf");
			GeneralUtilityMethods.setFilenameInResponse(getFilename(cb, "pdf"), resp);
			cm.writePdf(cb, fr, resp.getOutputStream(), landscape);
			response = Response.ok("").build();

		} catch (Exception e) {
			response = error(e);
		} finally {
			ResultsDataSource.closeConnection(connectionString, cResults);
			SDDataSource.closeConnection(connectionString, sd);
		}
		return response;
	}

	@GET
	@Path("/export")
	public Response getCodebookExport(@Context HttpServletRequest request,
			@Context HttpServletResponse resp,
			@PathParam("sId") int sId,
			@QueryParam("standard") String standard,
			@QueryParam("language") String language,
			@QueryParam("frequencies") boolean frequencies,
			@QueryParam("bundle") boolean bundle,
			@QueryParam("tz") String tz) {

		if(!CodebookManager.DDI.equals(standard) && !CodebookManager.DATA_PACKAGE.equals(standard)) {
			return Response.status(Response.Status.BAD_REQUEST).entity("Unknown standard").build();
		}

		String connectionString = "surveyKPI-Codebook-export";
		Connection sd = SDDataSource.getConnection(connectionString);
		Connection cResults = null;
		Response response = null;
		try {
			authorise(sd, request, sId);
			cResults = ResultsDataSource.getConnection(connectionString);

			boolean superUser = isSuperUser(sd, request);
			CodebookManager cm = getManager(sd, request, tz);
			Codebook cb = getCodebook(cm, sd, cResults, request, sId, language, superUser, bundle);
			ArrayList<CodebookExportFile> files = cm.getExportFiles(sd, cResults, cb, request.getRemoteUser(), superUser);

			if(CodebookManager.DDI.equals(standard)) {
				resp.setContentType("application/xml; charset=UTF-8");
				CodebookFrequencyManager.Plan plan = frequencies ? planFrequencies(sd, cResults, request, sId, cm, cb, superUser) : null;
				SDDataSource.closeConnection(connectionString, sd);		// Not needed while counting
				sd = null;
				CodebookFrequencies fr = (plan == null) ? null : frequencyManager(cm).run(cResults, plan);
				GeneralUtilityMethods.setFilenameInResponse(getFilename(cb, "ddi.xml"), resp);
				cm.writeDdi(cb, files, fr, resp.getOutputStream());
			} else {
				resp.setContentType("application/json; charset=UTF-8");
				GeneralUtilityMethods.setFilenameInResponse(getFilename(cb, "datapackage.json"), resp);
				cm.writeDataPackage(cb, files, resp.getOutputStream());
			}
			response = Response.ok("").build();

		} catch (Exception e) {
			response = error(e);
		} finally {
			ResultsDataSource.closeConnection(connectionString, cResults);
			SDDataSource.closeConnection(connectionString, sd);
		}
		return response;
	}

	/*
	 * Frequencies of the answers, over the records the user can see
	 * Counts from 1 to 4 are hidden unless showSmall is set
	 */
	@GET
	@Path("/frequencies")
	@Produces(MediaType.APPLICATION_JSON)
	public Response getFrequencies(@Context HttpServletRequest request,
			@PathParam("sId") int sId,
			@QueryParam("showSmall") boolean showSmall,
			@QueryParam("bundle") boolean bundle,
			@QueryParam("tz") String tz) {

		String connectionString = "surveyKPI-Codebook-frequencies";
		Connection sd = SDDataSource.getConnection(connectionString);
		Connection cResults = null;
		Response response = null;
		try {
			aData.isAuthorised(sd, request, request.getRemoteUser());
			boolean superUser = isSuperUser(sd, request);
			aData.isValidSurvey(sd, request.getRemoteUser(), sId, false, superUser);
			cResults = ResultsDataSource.getConnection(connectionString);

			CodebookManager cm = getManager(sd, request, tz);
			Codebook cb = getCodebook(cm, sd, cResults, request, sId, null, superUser, bundle);
			CodebookFrequencyManager fm = frequencyManager(cm);
			CodebookFrequencyManager.Plan plan = fm.prepare(sd, cResults, cm, cb, request.getRemoteUser(), superUser, !showSmall);
			SDDataSource.closeConnection(connectionString, sd);		// Not needed while counting
			sd = null;
			CodebookFrequencies fr = fm.run(cResults, plan);
			Gson gson = new GsonBuilder().disableHtmlEscaping().create();
			response = Response.ok(gson.toJson(fr)).build();

		} catch (Exception e) {
			response = error(e);
		} finally {
			ResultsDataSource.closeConnection(connectionString, cResults);
			SDDataSource.closeConnection(connectionString, sd);
		}
		return response;
	}

	/*
	 * Frequencies for the pdf or DDI, which need access to the data
	 * Small counts are always hidden in a file that can be passed on
	 */
	private CodebookFrequencyManager.Plan planFrequencies(Connection sd, Connection cResults, HttpServletRequest request, int sId,
			CodebookManager cm, Codebook cb, boolean superUser) throws Exception {
		aData.isAuthorised(sd, request, request.getRemoteUser());
		aData.isValidSurvey(sd, request.getRemoteUser(), sId, false, superUser);
		return frequencyManager(cm).prepare(sd, cResults, cm, cb, request.getRemoteUser(), superUser, true);
	}

	/*
	 * The codebook of the survey, or of the whole bundle it is in
	 */
	private Codebook getCodebook(CodebookManager cm, Connection sd, Connection cResults, HttpServletRequest request,
			int sId, String language, boolean superUser, boolean bundle) throws Exception {
		if(bundle) {
			return cm.getBundle(sd, cResults, request.getRemoteUser(), sId, language, superUser,
					GeneralUtilityMethods.getBasePath(request));
		}
		return cm.get(sd, cResults, request.getRemoteUser(), sId, language, superUser,
				GeneralUtilityMethods.getBasePath(request));
	}

	private CodebookFrequencyManager frequencyManager(CodebookManager cm) {
		return new CodebookFrequencyManager(cm.getLocalisation(), cm.getTz());
	}

	/*
	 * Throws an authorisation exception if the user cannot see the survey
	 */
	private void authorise(Connection sd, HttpServletRequest request, int sId) throws Exception {
		a.isAuthorised(sd, request, request.getRemoteUser());
		a.isValidSurvey(sd, request.getRemoteUser(), sId, false, isSuperUser(sd, request));
	}

	private boolean isSuperUser(Connection sd, HttpServletRequest request) {
		try {
			return GeneralUtilityMethods.isSuperUser(sd, request, request.getRemoteUser());
		} catch (Exception e) {
			return false;
		}
	}

	private CodebookManager getManager(Connection sd, HttpServletRequest request, String tz) throws Exception {
		Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
		ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
		if(tz == null || !GeneralUtilityMethods.isValidTimezone(sd, tz)) {
			tz = "UTC";
		}
		return new CodebookManager(localisation, tz);
	}

	private String getFilename(Codebook cb, String ext) {
		return GeneralUtilityMethods.convertDisplayNameToDownloadName(cb.bundle ? cb.bundleName : cb.surveyName) + (cb.bundle ? "_bundle" : "") + "_" + (ext.endsWith("pdf") ? "codebook." : "") + ext;
	}

	/*
	 * Authorisation exceptions are passed on so that they get their normal response.
	 * Other errors are logged and reported without echoing any request input.
	 */
	private Response error(Exception e) {
		if(e instanceof WebApplicationException) {
			throw (WebApplicationException) e;
		}
		if(e instanceof CodebookFrequencyManager.Unavailable) {
			// Busy or too slow, the message is from the resources not the request
			return Response.status(Response.Status.SERVICE_UNAVAILABLE).type("text/plain; charset=UTF-8")
					.entity(e.getMessage()).build();
		}
		log.log(Level.SEVERE, e.getMessage(), e);
		return Response.serverError().entity("Error creating codebook").build();
	}
}
