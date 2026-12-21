package koboToolboxApi;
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

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

import java.io.PrintWriter;
import java.sql.Connection;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Locale;
import java.util.ResourceBundle;
import java.util.logging.Level;
import java.util.logging.Logger;

import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.Application;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.Response;

import org.codehaus.jettison.json.JSONObject;
import org.smap.sdal.Utilities.ApplicationException;
import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.Utilities.SDDataSource;
import org.smap.sdal.managers.LogManager;
import org.smap.sdal.managers.SubmissionsManager;

/*
 * Provides access to collected data 
 */
@Path("/v1/submissions")
public class Submissions extends Application {

	// Under the Cloudflare origin timeout of 100 seconds, after which nobody is waiting for the answer
	private static final int QUERY_TIMEOUT_SECS = 90;

	Authorise a = null;
	Authorise aSuper = null;

	boolean forDevice = true;	// Attachment URL prefixes for API should have the device/API format
	
	private static Logger log =
			Logger.getLogger(Submissions.class.getName());

	LogManager lm = new LogManager();		// Application log

	public Submissions() {
		ArrayList<String> authorisations = new ArrayList<String> ();	
		authorisations.add(Authorise.ANALYST);
		authorisations.add(Authorise.ADMIN);
		a = new Authorise(authorisations, null);
	}

	/*
	 * Get submission records in JSON formats
	 */
	@GET
	@Produces("application/json")
	public Response getDataRecordsService(@Context HttpServletRequest request,
			@Context HttpServletResponse response,
			@QueryParam("survey_ident") String survey_ident,				// Filter by survey
			@QueryParam("start") int start,				// Primary key to start from
			@QueryParam("limit") int limit,				// Number of records to return
			@QueryParam("tz") String tz,					// Timezone
			@QueryParam("geojson") String geojson,		// if set to yes then format as geoJson
			@QueryParam("startDate") Date startDate,
			@QueryParam("endDate") Date endDate,
			@QueryParam("stopat") int stopat,
			@QueryParam("user") String user,
			@QueryParam("links") String links,
			@QueryParam("processedAfter") String processedAfter	// Only submissions processed after this time
			) throws ApplicationException, Exception { 
		
		getSubmissions(request, response, start, limit,  tz, geojson, 
				startDate,
				endDate,
				user,
				links,
				stopat,
				survey_ident,
				processedAfter);
		
		return Response.ok().build();
	}
	

	
	/*
	 * KoboToolBox API version 1 /data
	 * Get records for an individual survey in JSON format
	 */
	private void getSubmissions(HttpServletRequest request,
			HttpServletResponse response,
			int start,				// Primary key to start from
			int limit,				// Number of records to return
			String tz,				// Timezone
			String geoJson,
			Date startDate,
			Date endDate,
			String user,
			String links,
			int stopat,
			String survey_ident,
			String processedAfter
			) throws ApplicationException, Exception { 

		String connectionString = "koboToolboxApi - get data records";
		
		// Authorisation - Access
		Connection sd = SDDataSource.getConnection(connectionString);
		a.isAuthorised(sd, request, request.getRemoteUser());
		// End Authorisation
		
		PreparedStatement pstmt = null;
		ResultSet rs = null;
		
		boolean isGeoJson = false;
		if(geoJson != null && (geoJson.equals("yes") || geoJson.equals("true"))) {
			isGeoJson = true;
		}
		
		boolean incLinks = false;
		if(links != null && (links.equals("yes") || links.equals("true"))) {
			incLinks = true;
		}
		
		if(tz == null) {
			tz = GeneralUtilityMethods.getOrganisationTZ(sd, 
					GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser()));
		}
		tz = (tz == null) ? "UTC" : tz;
		
		int dateId = 1;			// Upload time
		
		// Expand the supplied dates to cover the whole of the first and last day in the user's timezone
		Timestamp startTime = GeneralUtilityMethods.filterStartTime(startDate, null, tz);
		Timestamp endTime = GeneralUtilityMethods.filterEndTime(endDate, null, tz);

		PrintWriter outWriter = null;
		ResourceBundle localisation = null;
		try {
		
			response.setContentType("application/json; charset=UTF-8");
			response.setCharacterEncoding("UTF-8");
			outWriter = response.getWriter();
			
			String language = GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser());
			Locale locale = new Locale(language);
			localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
			
			if(!GeneralUtilityMethods.isApiEnabled(sd, request.getRemoteUser())) {
				throw new ApplicationException(localisation.getString("susp_api"));
			}
			
			Timestamp processedAfterTime = null;
			if(processedAfter != null && processedAfter.trim().length() > 0) {
				try {
					processedAfterTime = parseTime(processedAfter, tz);
				} catch (DateTimeParseException e) {
					response.setStatus(HttpServletResponse.SC_BAD_REQUEST);
					outWriter.print(localisation.getString("api_bad_processed_after"));	// Request value not echoed
					return;
				}
			}

			if(isGeoJson) {
				outWriter.print("{\"type\":\"FeatureCollection\",");		// type
																		// TODO metadata
				outWriter.print("\"features\":");						// Features
			}
			
			// Add feature data
			outWriter.print("[");
			
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());
			SubmissionsManager subMgr = new SubmissionsManager(localisation, tz);
			subMgr.setProcessedAfter(processedAfterTime);		// Before the where clause is built
			subMgr.setIncProcessedTime(true);
			subMgr.setKeys(GeneralUtilityMethods.getApiV1Keys(localisation, language));
			String whereClause = subMgr.getWhereClause(user, oId, dateId, startTime, endTime, stopat, survey_ident);	
				
			// page the results to reduce memory usage
			log.info("---------------------- paging results to postgres");
			sd.setAutoCommit(false);		
			pstmt = subMgr.getSubmissionsStatement(
					sd, 
					limit, 
					start, 
					whereClause,
					user,		// user to filter on
					oId,			// oId to filter on
					request.getRemoteUser(),
					dateId,
					startTime,
					endTime,
					stopat,
					survey_ident);
			pstmt.setFetchSize(100);	
			pstmt.setQueryTimeout(QUERY_TIMEOUT_SECS);		// Cancel the query on the database if the request is abandoned
			
			log.info("Get submissions: " + pstmt.toString());
			rs = pstmt.executeQuery();
			
			int index = 0;
			String urlprefix = GeneralUtilityMethods.getUrlPrefix(request);
			while(rs.next()) {
				
				JSONObject jo  =  subMgr.getRecord(rs, isGeoJson, false, true, incLinks, urlprefix);
				if(jo != null) {
					if(index > 0) {
						outWriter.print(",");
					}
					outWriter.print(jo.toString());
				}
				
				index++;
				if (limit > 0 && index >= limit) {
					break;
				}

			}
			
			sd.setAutoCommit(true);		// page the results to reduce memory
			
			outWriter.print("]");
			
			
			if(isGeoJson) {
				outWriter.print("}");	// close
			}

		} catch (SQLException e) {
			try {sd.setAutoCommit(true);} catch(Exception ex) {};
			log.log(Level.SEVERE, "Exception", e);
			if("57014".equals(e.getSQLState()) && !response.isCommitted()) {	// Cancelled by the query timeout
				response.resetBuffer();
				response.setStatus(HttpServletResponse.SC_SERVICE_UNAVAILABLE);
				outWriter.print(localisation != null ? localisation.getString("api_sub_timeout") : "timeout");
			} else {
				outWriter.print(e.getMessage());
			}
		} catch (Exception e) {
			try {sd.setAutoCommit(true);} catch(Exception ex) {};
			log.log(Level.SEVERE, "Exception", e);
			outWriter.print(e.getMessage());
		} finally {

			outWriter.flush(); 
			outWriter.close();
			
			try {if (pstmt != null) {pstmt.close();	}} catch (SQLException e) {	}
				
			SDDataSource.closeConnection(connectionString, sd);
		}

		//return response;

	}


	/*
	 * Parse an ISO 8601 date and time.  With an offset or Z it is exact, without one it is taken
	 * to be in the request's timezone.  A space may stand in for the T, and for the + of an
	 * offset, which arrives as a space when the client does not encode it.
	 */
	private static Timestamp parseTime(String value, String tz) throws DateTimeParseException {
		String v = value.trim();
		if(v.length() > 10 && v.charAt(10) == ' ') {
			v = v.substring(0, 10) + "T" + v.substring(11);
		}
		v = v.replaceFirst(" (\\d{2}(:?\\d{2})?)$", "+$1");
		try {
			return Timestamp.from(OffsetDateTime.parse(v).toInstant());
		} catch (DateTimeParseException e) {
			ZoneId zone;
			try {
				zone = ZoneId.of(tz);
			} catch (Exception ex) {
				zone = ZoneOffset.UTC;
			}
			return Timestamp.from(LocalDateTime.parse(v).atZone(zone).toInstant());
		}
	}

}
