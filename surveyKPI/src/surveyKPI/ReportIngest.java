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

import java.io.File;
import java.nio.file.Files;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.ResourceBundle;
import java.util.logging.Level;
import java.util.logging.Logger;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.DELETE;
import jakarta.ws.rs.FormParam;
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

import org.apache.commons.fileupload2.core.DiskFileItemFactory;
import org.apache.commons.fileupload2.core.FileItem;
import org.apache.commons.fileupload2.jakarta.servlet6.JakartaServletFileUpload;
import org.smap.sdal.Utilities.ApplicationException;
import org.smap.sdal.Utilities.AuthorisationException;
import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.Utilities.ResultsDataSource;
import org.smap.sdal.Utilities.SDDataSource;
import org.smap.sdal.ingest.IngestResult;
import org.smap.sdal.ingest.RecordBuilder;
import org.smap.sdal.ingest.ReportFile;
import org.smap.sdal.ingest.ReportFileReader;
import org.smap.sdal.ingest.ReportMapping;
import org.smap.sdal.ingest.ReportMappingManager;
import org.smap.sdal.ingest.TemplateMatcher;
import org.smap.sdal.managers.LogManager;

/*
 * Ingest module: mappings from report files to surveys, and a dry run of a file against a mapping
 */
@Path("/ingest")
public class ReportIngest extends Application {

	private static Logger log = Logger.getLogger(ReportIngest.class.getName());

	private static final int MAX_TEST_RECORDS = 200;		// Records returned by a test, all are counted

	Authorise aAdmin = null;		// Change mappings and test them
	Authorise aIngest = null;		// List mappings, submit files

	LogManager lm = new LogManager();

	/*
	 * What a test returns
	 */
	private class TestResult {
		String mapping;					// Name of the mapping used
		int mappingVersion;
		ArrayList<String> problems;		// Problems with the mapping itself
		String ruleFailed;				// The file is not this mapping's template, and why
		ArrayList<IngestResult.IngestError> errors;
		boolean errorsTruncated;
		int creates;
		int updates;
		int recordCount;
		List<IngestResult.Record> records;
	}

	public ReportIngest() {
		ArrayList<String> authorisations = new ArrayList<> ();
		authorisations.add(Authorise.ADMIN);
		aAdmin = new Authorise(authorisations, null);

		authorisations = new ArrayList<> ();
		authorisations.add(Authorise.ADMIN);
		authorisations.add(Authorise.TEMPLATE_SUBMIT);
		aIngest = new Authorise(authorisations, null);
	}

	/*
	 * The organisation's mappings.  Administrators get each mapping in full with anything that stops it being used.
	 * Others get the names, for choosing the template of a file they submit
	 */
	@GET
	@Path("/mappings")
	@Produces(MediaType.APPLICATION_JSON)
	public Response getMappings(@Context HttpServletRequest request) {

		String connectionString = "surveyKPI-ingest-mappings";
		Connection sd = SDDataSource.getConnection(connectionString);
		aIngest.isAuthorised(sd, request, request.getRemoteUser());

		Response response = null;
		try {
			ResourceBundle localisation = getLocalisation(sd, request);
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());
			boolean admin = GeneralUtilityMethods.hasSecurityGroup(sd, request.getRemoteUser(), Authorise.ADMIN_ID);
			ReportMappingManager mm = new ReportMappingManager(localisation);
			ArrayList<ReportMapping> mappings = mm.getMappings(sd, oId);
			for(ReportMapping m : mappings) {
				if(admin) {
					m.problems = mm.validate(sd, oId, m);
				} else {
					m.definition = null;
					m.changedBy = null;
				}
			}
			response = Response.ok(mm.toJson(mappings)).build();
		} catch (Exception e) {
			log.log(Level.SEVERE, "Error", e);
			response = serverError(sd, request);
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
		}
		return response;
	}

	@GET
	@Path("/mappings/{id}")
	@Produces(MediaType.APPLICATION_JSON)
	public Response getMapping(@Context HttpServletRequest request,
			@PathParam("id") int id) {

		String connectionString = "surveyKPI-ingest-mapping";
		Connection sd = SDDataSource.getConnection(connectionString);
		aAdmin.isAuthorised(sd, request, request.getRemoteUser());

		Response response = null;
		try {
			ResourceBundle localisation = getLocalisation(sd, request);
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());
			ReportMappingManager mm = new ReportMappingManager(localisation);
			ReportMapping m = mm.getMapping(sd, oId, id);
			if(m == null) {
				response = Response.status(Response.Status.NOT_FOUND).build();
			} else {
				m.problems = mm.validate(sd, oId, m);
				response = Response.ok(mm.toJson(m)).build();
			}
		} catch (Exception e) {
			log.log(Level.SEVERE, "Error", e);
			response = serverError(sd, request);
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
		}
		return response;
	}

	@POST
	@Path("/mappings")
	@Produces(MediaType.APPLICATION_JSON)
	public Response createMapping(@Context HttpServletRequest request,
			@FormParam("mapping") String mappingString) {

		requireAjax(request);
		String connectionString = "surveyKPI-ingest-create";
		Connection sd = SDDataSource.getConnection(connectionString);
		aAdmin.isAuthorised(sd, request, request.getRemoteUser());

		Response response = null;
		try {
			ResourceBundle localisation = getLocalisation(sd, request);
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());
			ReportMappingManager mm = new ReportMappingManager(localisation);
			ReportMapping m = mm.fromJson(mappingString);
			int id = mm.create(sd, oId, request.getRemoteUser(), m);
			lm.writeLogOrganisation(sd, oId, request.getRemoteUser(), LogManager.INGEST,
					localisation.getString("ing_log_create").replace("%s1", m.name), 0);
			HashMap<String, Integer> created = new HashMap<> ();
			created.put("id", id);
			response = Response.ok(mm.toJson(created)).build();
		} catch (ApplicationException e) {
			response = badRequest(e);
		} catch (Exception e) {
			log.log(Level.SEVERE, "Error", e);
			response = serverError(sd, request);
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
		}
		return response;
	}

	@PUT
	@Path("/mappings/{id}")
	public Response updateMapping(@Context HttpServletRequest request,
			@PathParam("id") int id,
			@FormParam("mapping") String mappingString) {

		requireAjax(request);
		String connectionString = "surveyKPI-ingest-update";
		Connection sd = SDDataSource.getConnection(connectionString);
		aAdmin.isAuthorised(sd, request, request.getRemoteUser());

		Response response = null;
		try {
			ResourceBundle localisation = getLocalisation(sd, request);
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());
			ReportMappingManager mm = new ReportMappingManager(localisation);
			ReportMapping m = mm.fromJson(mappingString);
			if(mm.update(sd, oId, request.getRemoteUser(), id, m)) {
				lm.writeLogOrganisation(sd, oId, request.getRemoteUser(), LogManager.INGEST,
						localisation.getString("ing_log_update").replace("%s1", m.name), 0);
				response = Response.ok().build();
			} else {
				response = Response.status(Response.Status.NOT_FOUND).build();
			}
		} catch (ApplicationException e) {
			response = badRequest(e);
		} catch (Exception e) {
			log.log(Level.SEVERE, "Error", e);
			response = serverError(sd, request);
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
		}
		return response;
	}

	@DELETE
	@Path("/mappings/{id}")
	public Response deleteMapping(@Context HttpServletRequest request,
			@PathParam("id") int id) {

		requireAjax(request);
		String connectionString = "surveyKPI-ingest-delete";
		Connection sd = SDDataSource.getConnection(connectionString);
		aAdmin.isAuthorised(sd, request, request.getRemoteUser());

		Response response = null;
		try {
			ResourceBundle localisation = getLocalisation(sd, request);
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());
			ReportMappingManager mm = new ReportMappingManager(localisation);
			ReportMapping m = mm.getMapping(sd, oId, id);
			if(m != null && mm.delete(sd, oId, id)) {
				lm.writeLogOrganisation(sd, oId, request.getRemoteUser(), LogManager.INGEST,
						localisation.getString("ing_log_delete").replace("%s1", m.name), 0);
				response = Response.ok().build();
			} else {
				response = Response.status(Response.Status.NOT_FOUND).build();
			}
		} catch (Exception e) {
			log.log(Level.SEVERE, "Error", e);
			response = serverError(sd, request);
		} finally {
			SDDataSource.closeConnection(connectionString, sd);
		}
		return response;
	}

	/*
	 * Dry run of a file.  The mapping is the one being edited (mapping, as json), a saved one (mappingId), or
	 * if neither is given the one active mapping whose rules the file passes.  Nothing is written
	 */
	@POST
	@Path("/test")
	@Produces(MediaType.APPLICATION_JSON)
	public Response test(@Context HttpServletRequest request) {

		requireAjax(request);
		String connectionString = "surveyKPI-ingest-test";
		Connection sd = SDDataSource.getConnection(connectionString);
		aAdmin.isAuthorised(sd, request, request.getRemoteUser());

		Connection cResults = null;
		File tempFile = null;
		Response response = null;
		try {
			ResourceBundle localisation = getLocalisation(sd, request);
			String user = request.getRemoteUser();
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, user);
			ReportMappingManager mm = new ReportMappingManager(localisation);

			/*
			 * Read the request
			 */
			DiskFileItemFactory factory = DiskFileItemFactory.builder().get();
			JakartaServletFileUpload upload = new JakartaServletFileUpload(factory);
			upload.setFileSizeMax(ReportFileReader.MAX_FILE_SIZE);
			upload.setSizeMax(ReportFileReader.MAX_FILE_SIZE + 1024 * 1024);
			List<FileItem> items = upload.parseRequest(request);

			String mappingString = null;
			int mappingId = 0;
			String fileType = null;
			for(FileItem item : items) {
				if(item.isFormField()) {
					if("mapping".equals(item.getFieldName())) {
						mappingString = item.getString();
					} else if("mappingId".equals(item.getFieldName())) {
						try {
							mappingId = Integer.parseInt(item.getString().trim());
						} catch (NumberFormatException e) {
							mappingId = 0;
						}
					}
				} else if("file".equals(item.getFieldName()) && tempFile == null) {
					fileType = ReportFileReader.getFileType(item.getName());
					if(fileType == null) {
						throw new ApplicationException(localisation.getString("ing_type"));
					}
					tempFile = Files.createTempFile("ingest", "." + fileType).toFile();
					item.write(tempFile.toPath());
				}
			}
			if(tempFile == null) {
				throw new ApplicationException(localisation.getString("ing_no_file"));
			}

			ReportFile file = new ReportFileReader(localisation).read(tempFile, fileType);

			/*
			 * The mapping
			 */
			TestResult tr = new TestResult();
			ReportMapping m = null;
			if(mappingString != null && mappingString.trim().length() > 0) {
				m = mm.fromJson(mappingString);
			} else if(mappingId > 0) {
				m = mm.getMapping(sd, oId, mappingId);
				if(m == null) {
					throw new ApplicationException(localisation.getString("ing_no_mapping"));
				}
			} else {
				m = new TemplateMatcher(localisation).identify(file, mm.getMappings(sd, oId));
			}
			tr.mapping = m.name;
			tr.mappingVersion = m.version;
			tr.problems = mm.validate(sd, oId, m);

			ArrayList<String> noAccess = mm.inaccessibleSurveys(sd, oId, user,
					GeneralUtilityMethods.isSuperUser(sd, request, user), m);
			if(!noAccess.isEmpty()) {
				throw new ApplicationException(localisation.getString("ing_no_access").replace("%s1", String.join(", ", noAccess)));
			}

			if(tr.problems.isEmpty()) {
				tr.ruleFailed = new TemplateMatcher(localisation).failedRule(file, m);
				cResults = ResultsDataSource.getConnection(connectionString);
				IngestResult result = new RecordBuilder(localisation).build(sd, cResults, oId, file, m);
				tr.errors = result.errors;
				tr.errorsTruncated = result.errorsTruncated;
				tr.creates = result.creates;
				tr.updates = result.updates;
				tr.recordCount = result.records.size();
				tr.records = result.records.size() > MAX_TEST_RECORDS ? result.records.subList(0, MAX_TEST_RECORDS) : result.records;
			}
			response = Response.ok(mm.toJson(tr)).build();

		} catch (ApplicationException e) {
			response = badRequest(e);
		} catch (Exception e) {
			log.log(Level.SEVERE, "Error", e);
			response = serverError(sd, request);
		} finally {
			if(tempFile != null) {
				try {Files.deleteIfExists(tempFile.toPath());} catch (Exception e) {}
			}
			SDDataSource.closeConnection(connectionString, sd);
			ResultsDataSource.closeConnection(connectionString, cResults);
		}
		return response;
	}

	private void requireAjax(HttpServletRequest request) {
		if (!"XMLHttpRequest".equals(request.getHeader("X-Requested-With")) ){
			log.info("Error: Non ajax request");
			throw new AuthorisationException();
		}
	}

	/*
	 * Messages can repeat what was sent, such as a mapping name, so they are encoded
	 */
	private Response badRequest(ApplicationException e) {
		return Response.status(Response.Status.BAD_REQUEST)
				.entity(GeneralUtilityMethods.getSafeText(e.getMessage(), true)).build();
	}

	/*
	 * The details of an unexpected error, which can include sql and table names, go to the log and not to the browser
	 */
	private Response serverError(Connection sd, HttpServletRequest request) {
		String msg = "The request failed, the details have been written to the server log";
		try {
			msg = getLocalisation(sd, request).getString("c_err_log");
		} catch (Exception e) {
		}
		return Response.serverError().entity(msg).build();
	}

	private ResourceBundle getLocalisation(Connection sd, HttpServletRequest request) throws SQLException {
		Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
		return ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
	}
}
