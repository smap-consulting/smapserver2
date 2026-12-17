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

import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.Application;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.Response.Status;

import model.Filter;
import org.codehaus.jettison.json.JSONArray;
import org.codehaus.jettison.json.JSONException;
import org.codehaus.jettison.json.JSONObject;
import org.smap.sdal.Utilities.ApplicationException;
import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.Utilities.OptionInfo;
import org.smap.sdal.Utilities.QuestionInfo;
import org.smap.sdal.Utilities.ResultsDataSource;
import org.smap.sdal.Utilities.SDDataSource;
import org.smap.sdal.Utilities.Tables;
import org.smap.sdal.managers.LogManager;
import org.smap.sdal.managers.ServerExpressionValidator;
import org.smap.sdal.managers.RegionManager;
import org.smap.sdal.managers.RoleManager;
import org.smap.sdal.model.Form;
import org.smap.sdal.model.SqlFrag;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.reflect.TypeToken;

import utilities.FeatureInfo;

import java.lang.reflect.Type;
import java.sql.*;
import java.text.DateFormat;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.ResourceBundle;
import java.util.logging.Level;
import java.util.logging.Logger;

/*
 * Provides results of surveys
 * Accepts
 *   List of question ids to return data for
 *   Grouping question id (can be a geometry question)
 *    If geometry can include some additional parameters such as an external table to get the geometry from
 *   Order question id (can be a date question, in which case the data can be "played back")
 *   order
 *   constraints, ie "gender = male"
 */


@Path("/results/{sId}")
public class Results extends Application {
	
	Authorise a = null;
	
	private static Logger log =
			 Logger.getLogger(Results.class.getName());

	// Temporary table holding the polygons a map is grouped by, dropped at the end of the request
	private static final String REGION_TABLE = "smap_map_regions";
	
	LogManager lm = new LogManager();		// Application log
	
	public Results() {
		ArrayList<String> authorisations = new ArrayList<String> ();	
		authorisations.add(Authorise.ANALYST);
		authorisations.add(Authorise.VIEW_DATA);
		a = new Authorise(authorisations, null);
	}
	private class RecordValues {
		public String key;
		public double value;
		
		public RecordValues(String k, double v) {
			key = k;
			value = v;
		}
	}

	static DateFormat dfHour = new SimpleDateFormat("yyyy-MM-dd H");
	static DateFormat dfDay = new SimpleDateFormat("yyyy-MM-dd");
	static DateFormat dfMonth = new SimpleDateFormat("yyyy-MM");
	static DateFormat dfMonthOnly = new SimpleDateFormat("MM");
	static DateFormat dfYear = new SimpleDateFormat("yyyy");
	static long MS_IN_HOUR = 86400000 / 24;
	static long MS_IN_DAY = 86400000;
	static long MS_IN_WEEK = 86400000 * 7;
	
	// Return results for a question in geoJson
	@GET
	@Produces("application/json")
	public Response getResults(@Context HttpServletRequest request,
			@PathParam("sId") int sId,				// Survey Id
			@QueryParam("fn") String fn,			// function
			@QueryParam("dateId") int dateId,		// Id of question containing the date to sort by
			@QueryParam("groupId") int groupId,		// Id of question for grouping
			@QueryParam("group_t") String group_t,	// Type of group geometry("internal || contains" || "name") non geometry("normal")
			@QueryParam("timeGroup") String timeGroup,	// none, day, week, month, year
			@QueryParam("qId") int qId,				// Question
			@QueryParam("qId_is_calc") boolean qId_is_calc,	// Server Side Calculate Question
			@QueryParam("lang") String lang,		// Language
			@QueryParam("regionId") int regionId,			// Group a map's records by the cells of this grid
			@QueryParam("regionShape") String regionShape,	// Or by the polygons of this geoshape question
			@QueryParam("regionSurvey") String regionSurvey,	// In this survey of the bundle, default this survey
			@QueryParam("regionLabel") String regionLabel,	// Question that labels those polygons
			@QueryParam("regionOverlay") int regionOverlay,	// Or by the polygons of this map overlay
			@QueryParam("regionMatch") String regionMatch,	// Matched by this question's answer, by location if not set
			@QueryParam("geomname") boolean geomname,	// If true return the name of the geometry instead of geojson
			@QueryParam("rId") int rId,				// Restrict results to a single record
			@QueryParam("startDate") Date startDate,
			@QueryParam("endDate") Date endDate,
			@QueryParam("dateRange") String dateRange,	// Relative range, last day / week / month, measured back from now
			@QueryParam("filter") String sFilter,
			@QueryParam("advanced_filter") String advanced_filter,
			@QueryParam("selected_geom_question") String selectedGeomQuestion
			) { 
	
		Response response = null;
		Date fromDate = null;			// Date of first record
		Date toDate = null;
		boolean hasGroup = false;
		boolean hasTimeGroup = false;
		boolean hasGeo = true;
		String regionSource = null;		// Sub query giving the polygons to group by
		ArrayList<SqlFrag> regionRbac = null;	// Role row filters on the survey holding the polygons
		boolean regionShapes = false;		// The regions are polygons from a survey, see REGION_TABLE
		boolean regionTableMade = false;
		HashMap<String, String> regionLabels = new HashMap<> ();
		QuestionInfo date = null;
		QuestionInfo group = null;
		QuestionInfo fQ = null;
		Tables tables = new Tables(sId);
		ArrayList<QuestionInfo> q = new ArrayList<> ();
		HashMap<String, String> groupList = new HashMap<> ();
		HashMap<String, String> uniqueColumnNames = new HashMap <> ();	// Ensure column name list has unique names
		JSONArray results = new JSONArray();
		Connection sd = null;
		Connection cResults = null;
		PreparedStatement pstmt = null;
		ResultSet resultSet = null;

		String urlprefix = request.getScheme() + "://" + request.getServerName() + "/";

		String tz = "UTC";		// default to UTC
		
		// The date filter is either a relative range measured back from now or the supplied dates
		Timestamp startTime = GeneralUtilityMethods.filterStartTime(startDate, dateRange, tz);
		Timestamp endTime = GeneralUtilityMethods.filterEndTime(endDate, dateRange, tz);
		
		if(groupId != 0) {
			hasGroup = true;
		}
		
		if(group_t != null) {
			group_t = group_t.replace("'", "''"); 
			if(group_t.equals("normal") || group_t.equals("string")) {
				hasGeo=false;
			}
		} else {
			group_t = "normal";	// Default to no geometry data and no group
			hasGeo = false;
		}
		
		if(timeGroup != null) {
			timeGroup = timeGroup.replace("'", "''");
			if(timeGroup.equals("hour") || timeGroup.equals("day") || timeGroup.equals("week") || timeGroup.equals("month") || timeGroup.equals("year")) {
				hasTimeGroup = true;
			} else {
				timeGroup = "none";
			}
		} else {
			timeGroup = "none";
		}

		try {
			// Authorisation - Access
			sd = SDDataSource.getConnection("surveyKPI-Results");
			boolean superUser = false;
			try {
				superUser = GeneralUtilityMethods.isSuperUser(sd, request, request.getRemoteUser());
			} catch (Exception e) {
			}
			a.isAuthorised(sd, request, request.getRemoteUser());
			a.isValidSurvey(sd, request.getRemoteUser(), sId, false, superUser);	// Validate that the user can access this survey
			// End Authorisation

			cResults = ResultsDataSource.getConnection("surveyKPI-Results");

			// Localisation			
			Locale locale = new Locale(GeneralUtilityMethods.getUserLanguage(sd, request, request.getRemoteUser()));
			ResourceBundle localisation = ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
			
			int oId = GeneralUtilityMethods.getOrganisationId(sd, request, request.getRemoteUser());
			
			/*
			 * Check that mandatory parameters have been set
			 */	
			if(lang == null) {
				throw new Exception("Language must be set &lang=xxx");
			}
			if(fn == null) {
				throw new Exception("Function must be set &fn=none || percent || average || count || total");
			}

			// A map without a question that is grouped by regions counts the records in each region
			boolean countOnly = qId <= 0 && (regionId > 0 || regionOverlay > 0 || (regionShape != null && regionShape.length() > 0));
			boolean matchByName = regionOverlay > 0 && regionMatch != null && regionMatch.length() > 0;
			String recordsKey = localisation.getString("rg_records");
			if(countOnly) {
				fn = "count";
			}
			
			// Get date column information
			if(dateId != 0 && dateId != -1) {
				date = new QuestionInfo(localisation, tz,
						sId, dateId, sd, cResults, request.getRemoteUser(), false, lang, urlprefix, oId);
				checkQuestion(date, dateId, localisation);
				q.add(date);
				tables.add(date.getTableName(), date.getFId(), date.getParentFId());
				log.info("Date name: " + date.getColumnName() + " Date Table: " + date.getTableName());
			}
			
			// Get group column information
			if(hasGroup) {
				group = new QuestionInfo(localisation, tz, sId, groupId, sd,cResults, request.getRemoteUser(), hasGeo, lang, urlprefix, oId);
				checkQuestion(group, groupId, localisation);
				q.add(group);
				tables.add(group.getTableName(), group.getFId(), group.getParentFId());
			}
			
			if(selectedGeomQuestion != null) {
				// Add geom question
				try {
					groupId = GeneralUtilityMethods.getQuestionIdFromName(sd, sId, selectedGeomQuestion);
					if(groupId > 0) {
						hasGeo = true;
						hasGroup = true;
						group = new QuestionInfo(localisation, tz, sId, groupId, sd,cResults, request.getRemoteUser(), hasGeo, lang, urlprefix, oId);	
						q.add(group);
					}
				} catch (SQLException e) {
					// TODO Auto-generated catch block
					e.printStackTrace();
				}
			}

			/*
			 * Regions to group a map's records by, the tables and columns come from the database not the request
			 */
			QuestionInfo matchQ = null;		// The question whose answer names a record's overlay polygon
			if(matchByName) {
				matchQ = getRegionQuestion(sd, cResults, sId, regionMatch, localisation, tz, request.getRemoteUser(), lang, urlprefix, oId);
				if(matchQ == null || GeneralUtilityMethods.isGeometry(matchQ.getType()) || "select".equals(matchQ.getType())) {
					throw new ApplicationException(localisation.getString("ov_match").replace("%s1", GeneralUtilityMethods.getSafeText(regionMatch, true)));
				}
				group = matchQ;		// The answer places each record, a map's location question is not needed
				hasGeo = true;		// Each area is returned with its polygon
				groupId = matchQ.getQId();
				hasGroup = true;
				q.add(matchQ);
				tables.add(matchQ.getTableName(), matchQ.getFId(), matchQ.getParentFId());
				regionSource = new org.smap.sdal.managers.MapOverlayManager(localisation).getRegionSource(sd, oId, regionOverlay);
				if(regionSource == null) {
					log.info("Map overlay " + regionOverlay + " not found for survey " + sId + ", records not grouped");
				}
			} else if(regionOverlay > 0) {
				if(group == null || !GeneralUtilityMethods.isGeometry(group.getType())) {
					throw new ApplicationException(localisation.getString("rg_shape").replace("%s1", GeneralUtilityMethods.getSafeText(selectedGeomQuestion, true)));
				}
				tables.add(group.getTableName(), group.getFId(), group.getParentFId());
				regionSource = new org.smap.sdal.managers.MapOverlayManager(localisation).getRegionSource(sd, oId, regionOverlay);
				if(regionSource == null) {
					log.info("Map overlay " + regionOverlay + " not found for survey " + sId + ", records not grouped");
				}
			} else if(regionId > 0 || (regionShape != null && regionShape.length() > 0)) {
				if(group == null || !GeneralUtilityMethods.isGeometry(group.getType())) {
					throw new ApplicationException(localisation.getString("rg_shape").replace("%s1", GeneralUtilityMethods.getSafeText(selectedGeomQuestion, true)));
				}
				tables.add(group.getTableName(), group.getFId(), group.getParentFId());
				if(regionId > 0) {
					String gridTable = new RegionManager(localisation).getGridTable(sd, oId,
							RegionManager.getBundleIdent(sd, sId), regionId);
					if(gridTable == null) {
						// Deleted from another panel, show the records ungrouped rather than fail
						log.info("Map grid " + regionId + " not found for survey " + sId + ", records not grouped");
					} else {
						regionSource = "(select gid::text as region_key, name as region_label, the_geom as region_geom from " + gridTable + ")";
					}
				} else {
					/*
					 * The polygons can be in this survey or another survey of its bundle that the user can access
					 */
					int shapeSId = sId;
					boolean shapeFound = true;
					if(regionSurvey != null && regionSurvey.length() > 0) {
						shapeSId = GeneralUtilityMethods.getSurveyId(sd, regionSurvey, true);
						if(shapeSId <= 0) {
							shapeFound = false;		// The survey holding the polygons has been deleted
						} else {
							String bundle = RegionManager.getBundleIdent(sd, sId);
							if(bundle == null || !bundle.equals(RegionManager.getBundleIdent(sd, shapeSId))) {
								throw new ApplicationException(localisation.getString("rg_shape").replace("%s1", GeneralUtilityMethods.getSafeText(regionShape, true)));
							}
							a.isValidSurvey(sd, request.getRemoteUser(), shapeSId, false, superUser);
						}
					}
					QuestionInfo shape = shapeFound ? getRegionQuestion(sd, cResults, shapeSId, regionShape, localisation, tz, request.getRemoteUser(), lang, urlprefix, oId) : null;
					if(shape != null && !"geoshape".equals(shape.getType())) {
						throw new ApplicationException(localisation.getString("rg_shape").replace("%s1", GeneralUtilityMethods.getSafeText(regionShape, true)));
					}
					if(shape == null) {
						// Deleted since the panel was set up, show the records ungrouped rather than fail
						log.info("Map polygons " + regionSurvey + " " + regionShape + " not found for survey " + sId + ", records not grouped");
					} else {
						String shapeTable = shape.getTableName();
						String labelColumn = shapeTable + ".prikey::text";
						if(regionLabel != null && regionLabel.length() > 0) {
							QuestionInfo label = getRegionQuestion(sd, cResults, shapeSId, regionLabel, localisation, tz, request.getRemoteUser(), lang, urlprefix, oId);
							if(label != null && !shapeTable.equals(label.getTableName())) {
								throw new ApplicationException(localisation.getString("rg_label").replace("%s1", GeneralUtilityMethods.getSafeText(regionLabel, true)));
							}
							if(label != null) {		// A deleted label question leaves the polygons labelled by their keys
								labelColumn = "coalesce(" + shapeTable + "." + label.getColumnName() + "::text, " + labelColumn + ")";
							}
						}

						// Only the polygons the user's roles let them see
						Tables shapeTables = new Tables(shapeSId);
						shapeTables.add(shapeTable, shape.getFId(), shape.getParentFId());
						StringBuilder shapeFilter = new StringBuilder("");
						if(!superUser) {
							regionRbac = new RoleManager(localisation).getSurveyRowFilter(sd,
									GeneralUtilityMethods.getSurveyIdent(sd, shapeSId), request.getRemoteUser());
							shapeFilter.append(shapeTables.addRowFilters(sd, regionRbac));
						}
						shapeTables.addIntermediateTables(sd);
						String shapeJoin = shapeTables.getTableJoinSQL();

						regionSource = "(select " + shapeTable + ".prikey::text as region_key, " + labelColumn + " as region_label, "
								+ shapeTable + "." + shape.getColumnName() + " as region_geom from " + shapeTables.getTablesSQL()
								+ " where " + shapeTables.getNoBadClause()
								+ (shapeJoin.trim().length() > 0 ? " and " + shapeJoin : "")
								+ " and " + shapeTable + "." + shape.getColumnName() + " is not null"
								+ (shapeFilter.length() > 0 ? " and (" + shapeFilter + ")" : "")
								+ ")";
						regionShapes = true;
					}
				}
			}
	
			/*
			 * Get information about the survey
			 */
			String displayName = GeneralUtilityMethods.getSurveyName(sd, sId);
			String sIdent = GeneralUtilityMethods.getSurveyIdent(sd, sId);
			
			/*
			 * Add the the main question to the array of questions
			 */
			QuestionInfo aQ = null;
			if(countOnly) {
				// The location question stands in for the question, it gives the records' keys and tables
				aQ = new QuestionInfo(localisation, tz, sId, groupId, sd, cResults, request.getRemoteUser(), false, lang, urlprefix, oId);
			} else if(qId_is_calc) {
				aQ = new QuestionInfo(sId, qId, sd, false, lang, qId_is_calc, urlprefix);
			} else {
				aQ = new QuestionInfo(localisation, tz, sId, qId, sd, cResults, request.getRemoteUser(), false, lang, urlprefix, oId);
			}
			checkQuestion(aQ, countOnly ? groupId : qId, localisation);
			q.add(aQ);
			tables.add(aQ.getTableName(), aQ.getFId(),  aQ.getParentFId());
			
			lm.writeLog(sd, sId, request.getRemoteUser(), LogManager.VIEW, "View results for question " + aQ.getName(), 0, request.getServerName());
			
			 // Get the filter by value
			Filter filter = null;
			SqlFrag filterFrag = null;
			StringBuilder sqlFilter = new StringBuilder("");
			if(sFilter != null) {
				Type type = new TypeToken<Filter>(){}.getType();
				Gson gson =  new GsonBuilder().setDateFormat("yyyy-MM-dd").create();
				filter = gson.fromJson(sFilter, type);

				fQ = new QuestionInfo(localisation, tz, sId, filter.qId, sd, cResults, request.getRemoteUser(),  hasGeo, lang, urlprefix, oId);
				checkQuestion(fQ, filter.qId, localisation);
				q.add(fQ);
				tables.add(fQ.getTableName(), fQ.getFId(), fQ.getParentFId());
				filterFrag = fQ.getFilterFrag(filter.value, null);
				sqlFilter.append(" and ").append(filterFrag.sql);
			}
				
			/*
			 * Validate the advanced filter and convert to an SQL Fragment
			 */
			SqlFrag advancedFilterFrag = null;
			if(advanced_filter != null && advanced_filter.length() > 0) {

				advancedFilterFrag = new SqlFrag(GeneralUtilityMethods.getColumnMap(sd, sId));
				advancedFilterFrag.addSqlFragment(advanced_filter, false, localisation, 0);

				for(String filterCol : advancedFilterFrag.humanNames) {
					if(GeneralUtilityMethods.getColumnName(sd, sId, filterCol) == null) {
						String msg = localisation.getString("inv_qn_misc");
						msg = msg.replace("%s1", filterCol);
						throw new ApplicationException(msg);
					}
				}
				new ServerExpressionValidator(localisation).validateFilter(sd, cResults, sId, advanced_filter);
			}
			
			// Add the advanced filter fragment
			if(advancedFilterFrag != null) {
				sqlFilter.append(" and ").append("(").append(advancedFilterFrag.sql).append(")");
				
				for(int i = 0; i < advancedFilterFrag.columns.size(); i++) {
					int rqId = GeneralUtilityMethods.getQuestionIdFromName(sd, sId, advancedFilterFrag.humanNames.get(i));
					if(rqId > 0) {
						QuestionInfo qaf = new QuestionInfo(sId, rqId, sd);
						tables.add(qaf.getTableName(), qaf.getFId(), qaf.getParentFId());
					} else {
						// assume meta and hence include main table
						Form tlf = GeneralUtilityMethods.getTopLevelForm(sd, sId);
						tables.add(tlf.tableName, tlf.id, tlf.parentform);
					}
				}
			}		
			
			/*
			 * Add row filtering performed by RBAC
			 */
			RoleManager rm = new RoleManager(localisation);
			boolean hasRbacRowFilter = false;
			ArrayList<SqlFrag> rfArray = null;
			if(!superUser) {
				rfArray = rm.getSurveyRowFilter(sd, sIdent, request.getRemoteUser());
				String rfString = tables.addRowFilters(sd, rfArray);
				if(rfString.length() > 0) {
					sqlFilter.append(" and ").append("(").append(rfString).append(")");
					hasRbacRowFilter = true;
				}
			}
				
			// Add any tables required to complete the join
			tables.addIntermediateTables(sd);

			/*
			 * Polygons from a survey have no spatial index, and finding the region of each record means
			 * testing it against every polygon.  Copy them, after the role filters, to a temporary table
			 * with an index.  Grids already have one.
			 */
			if(regionShapes) {
				try (PreparedStatement pstmtRegion = cResults.prepareStatement("drop table if exists " + REGION_TABLE)) {
					pstmtRegion.executeUpdate();
				}
				regionTableMade = true;
				try (PreparedStatement pstmtRegion = cResults.prepareStatement("create temp table " + REGION_TABLE
						+ " as select * from " + regionSource + " s")) {
					GeneralUtilityMethods.setArrayFragParams(pstmtRegion, regionRbac, 1, tz);
					pstmtRegion.executeUpdate();
				}
				try (PreparedStatement pstmtRegion = cResults.prepareStatement("create index on " + REGION_TABLE + " using gist(region_geom)")) {
					pstmtRegion.executeUpdate();
				}
				try (PreparedStatement pstmtRegion = cResults.prepareStatement("analyze " + REGION_TABLE)) {
					pstmtRegion.executeUpdate();
				}
				regionSource = REGION_TABLE;
				regionRbac = null;		// Applied when the table was made
			}

			/*
			 * Create the sql statement
			 */
			boolean doneWhere = false;
			String sqlSelect = getSelect(q);
			if(regionSource != null) {
				sqlSelect += ", rg.region_key, rg.region_label, ST_AsGeoJSON(rg.region_geom) as region_geom";
			}
			String sqlTables = tables.getTablesSQL();
			if(regionSource != null) {
				/*
				 * Each record is counted in one region.  A line or polygon location is reduced to a point on it,
				 * and a point on the edge shared by two regions goes to the one with the lower key
				 */
				if(matchByName) {
					// The record's answer is the polygon's name, compared ignoring case and surrounding spaces
					sqlTables += ", lateral (select r.region_key, r.region_label, r.region_geom from " + regionSource + " r"
							+ " where lower(trim(r.region_name)) = lower(trim(" + group.getTableName() + "." + group.getColumnName() + "::text))"
							+ " order by r.region_key limit 1) rg";
				} else {
					sqlTables += ", lateral (select r.region_key, r.region_label, r.region_geom from " + regionSource + " r"
							+ " where ST_Intersects(r.region_geom, ST_PointOnSurface(" + group.getTableName() + "." + group.getColumnName() + "))"
							+ " order by r.region_key limit 1) rg";
				}
			}
			String sqlTableJoin = tables.getTableJoinSQL();
			String sqlNoBad = tables.getNoBadClause();
			String sqlRestrictToRecordId = restrictToRecordId(aQ, rId);
			String sqlRestrictToDateRange = "";
			if(date != null) {
				sqlRestrictToDateRange = GeneralUtilityMethods.getDateRange(startTime, endTime, date.getColumnName());
			} 
			StringBuffer sql = new StringBuffer("select ").append(sqlSelect).append(" from ").append(sqlTables);
			if(sqlTableJoin.trim().length() > 0) {
				sql.append(" where ").append(sqlTableJoin);
				doneWhere = true;
			}

			// Add clause remove bad records
			if(doneWhere) {
				sql.append(" and ");
			} else {
				sql.append(" where ");
			}
			sql.append(sqlNoBad);
			
			sql.append(sqlRestrictToRecordId);
			if(sqlRestrictToDateRange.trim().length() > 0) {
				sql.append(" and ");
			}
			sql.append(sqlRestrictToDateRange);
			sql.append(sqlFilter);
			if(dateId != 0 && dateId != -1) {
				sql.append(" order by ").append(date.getTableName()).append(".").append(date.getColumnName()).append(" asc");
			} else {
				sql.append(" order by ").append(aQ.getTableName()).append(".prikey asc");
			}
				
			pstmt = cResults.prepareStatement(sql.toString());
			int attribIdx = 1;
			if(regionSource != null && regionRbac != null) {		// The region sub query is in the from clause, before the other parameters
				attribIdx = GeneralUtilityMethods.setArrayFragParams(pstmt, regionRbac, attribIdx, tz);
			}
			if(dateId != 0 && dateId != -1) {
				if(startTime != null) {
					pstmt.setTimestamp(attribIdx++, startTime);
				}
				if(endTime != null) {
					pstmt.setTimestamp(attribIdx++, endTime);
				}
			}
			
			if(filterFrag != null) {
				attribIdx = GeneralUtilityMethods.setFragParams(pstmt, filterFrag, attribIdx, tz);
			}
			if(advancedFilterFrag != null) {
				attribIdx = GeneralUtilityMethods.setFragParams(pstmt, advancedFilterFrag, attribIdx, tz);
			}
			// RBAC row filter
			if(hasRbacRowFilter) {
				attribIdx = GeneralUtilityMethods.setArrayFragParams(pstmt, rfArray, attribIdx, tz);
			}
			log.info("Get results select: " + pstmt.toString());
			resultSet = pstmt.executeQuery();

			/*
			 * Collect the data
			 */
			Map<String, FeatureInfo> featureHash = new HashMap<String, FeatureInfo>();
			
			JSONObject featureCollection = new JSONObject();
			JSONArray featuresArray = new JSONArray();
			JSONArray columns = new JSONArray();
			JSONArray types = new JSONArray();
			JSONArray groups = new JSONArray();

			results.put(featureCollection);
			featureCollection.put("type", "FeatureCollection");
			featureCollection.put("source", "question");
			featureCollection.put("fn", fn);
			if(sFilter != null) {
				featureCollection.put("filter", sFilter);				
			}
			if(countOnly) {
				featureCollection.put("question", recordsKey);
			} else if(qId_is_calc) {
				featureCollection.put("question", aQ.getColumnName());
			} else {
				featureCollection.put("question", aQ.getLabel());
			}
			featureCollection.put("qtype", countOnly ? "count" : aQ.getType());
			featureCollection.put("survey", displayName);
			featureCollection.put("cols", columns);
			featureCollection.put("types", types);
			if(aQ.getUnits() != null) {
				featureCollection.put("units", aQ.getUnits());
			}

			if(group != null) {
				String groupLabel = group.getLabel();
				if(groupLabel == null) {
					groupLabel = group.getColumnName();
				}
				if(groupLabel!= null && groupLabel.trim().length() > 0) {
					featureCollection.put("group", groupLabel);
				}
			}
			featureCollection.put("features", featuresArray);
			
			if(hasTimeGroup) {
				featureCollection.put("interval", timeGroup);
			}

			/*
			 * Loop through each record
			 */
			int totalRecordCount = 0;
			int featureIndex = -1;
			boolean firstTime = true;
			long firstHour = 0;
			long firstDay = 0;
			long firstWeek = 0;
			long firstMonth = 0;
			long firstYear = 0;
			int timeIdx = 0;
			int maxTimeIdx = 0;
			
			while(resultSet.next()) {
				
				totalRecordCount++;
				
				// Find out which groups this record is a member of. 
				// A record can be part of multiple groups when the group by is a select multiple
				ArrayList<String> matchingGroups = new ArrayList<String>();
				String theGeom = null;
				String groupValue = null;		// The key to the group, that is the value of the question that is acting as the group
				String timeValue = "";
				// Get the time interval to add to the group
				if(hasTimeGroup) {
					Timestamp groupDate = resultSet.getTimestamp(date.getColumnName());
					if(groupDate != null) {
						long ms = groupDate.getTime();
						long day = Math.round(ms / MS_IN_DAY);
					
						if(timeGroup.equals("hour")) {
							long hour = Math.round(ms / MS_IN_HOUR);
							timeValue = dfHour.format(groupDate);
							if(totalRecordCount == 1) {
								firstHour = hour;
							}
							timeIdx = (int) (hour - firstHour);
							
						} else if(timeGroup.equals("day")) {
							timeValue = dfDay.format(groupDate);
							if(totalRecordCount == 1) {
								firstDay = day;
							}
							timeIdx = (int) (day - firstDay);
						} else if(timeGroup.equals("week")) {
							
							long week = Math.round(ms / MS_IN_WEEK);
							if(totalRecordCount == 1) {
								firstWeek = week;
							}
							timeIdx = (int) (week - firstWeek);
							timeValue = String.valueOf(timeIdx);
							
						} else if(timeGroup.equals("month")) {
							
							long month = Long.parseLong(dfYear.format(groupDate)) * 12 + Long.parseLong(dfMonthOnly.format(groupDate));
							if(totalRecordCount == 1) {
								firstMonth = month;
							}
							timeIdx = (int) (month - firstMonth);
							timeValue = dfMonth.format(groupDate);
							
						} else if(timeGroup.equals("year")) {
							long year = Long.parseLong(dfYear.format(groupDate));
							if(totalRecordCount == 1) {
								firstYear = year;
							}
							timeIdx = (int) (year - firstYear);
							timeValue = dfYear.format(groupDate);
						}
					}
				}
				
				if(hasGroup) {
					
					if(matchByName && regionSource != null) {
						// Placed by its answer naming an overlay polygon, records whose answer names none are left out
						theGeom = resultSet.getString("region_geom");
						groupValue = resultSet.getString("region_key");
						regionLabels.put(groupValue, resultSet.getString("region_label"));
						if(groupValue != null && groupValue.trim().length() > 0) {
							matchingGroups.add(timeValue + groupValue);
						}
					} else if(group.getType().equals("select") && !group.isCompressed()) {
						ArrayList<OptionInfo> options = group.getOptions();
						for(int i = 0; i < options.size(); i++) {
							OptionInfo anOption = options.get(i);
							groupValue = anOption.getColumnName();
							if(groupValue != null && groupValue.trim().length() > 0) {
								String oResult = resultSet.getString(groupValue);
								if(oResult.equals("1")) {
									matchingGroups.add(timeValue + groupValue);
								}
							}
						}
					} else if(group.getType().equals("select") && group.isCompressed()) {
						ArrayList<OptionInfo> options = group.getOptions();
						groupValue = resultSet.getString(group.getColumnName());
						if(groupValue != null) {
							String [] grpValueArray = groupValue.split(" ");
						
							if(grpValueArray.length > 0) {
								for(int i = 0; i < options.size(); i++) {
									OptionInfo anOption = options.get(i);
									groupValue = anOption.getValue();
									if(groupValue != null && groupValue.trim().length() > 0) {
										for(int j = 0; j < grpValueArray.length; j++) {
											if(grpValueArray[j].equals(groupValue.trim())) {
												matchingGroups.add(timeValue + groupValue);
											}
										}
									}
								}
							}
						}
					} else if(group.getType().equals("select1")) {
						groupValue = resultSet.getString(group.getColumnName());	// TODO add table names to cater for non unique names
						if(groupValue != null && groupValue.trim().length() > 0) {
							matchingGroups.add(timeValue + groupValue);
						}
					} else if(GeneralUtilityMethods.isGeometry(group.getType())) {
						theGeom = resultSet.getString(group.getColumnName());
						if(regionSource != null) {
							theGeom = resultSet.getString("region_geom");
							groupValue = resultSet.getString("region_key");
							regionLabels.put(groupValue, resultSet.getString("region_label"));
						} else {
							String table = aQ.getTableName();			
							groupValue = table.substring(table.indexOf('_') + 1) + " " + totalRecordCount;
						}
						if(groupValue != null && groupValue.trim().length() > 0) {
							matchingGroups.add(timeValue + groupValue);
						}					
					} else if(group.getType().equals("string") || group.getType().equals("int") || group.getType().equals("calculate")
							|| group.getType().equals("note")) {
						groupValue = resultSet.getString(group.getColumnName());
						if(groupValue != null  && groupValue.trim().length() > 0) {
							matchingGroups.add(timeValue + groupValue);
						}
					} else {
						log.info("Unknown group type:" +  group.getType());
					}
				} else {
					// Create a dummy group
					if(fn.equals("none")) {
						matchingGroups.add(timeValue + String.valueOf(totalRecordCount));	// A dummy group for every record
					} else {
						matchingGroups.add(timeValue + "dummy");							// A single dummy group
					}
				}
					

				// Create any Group / Feature objects that this record belongs to and that have not already been created
				for(int i = 0; i < matchingGroups.size(); i++) {
					groupValue = matchingGroups.get(i);
						
					/*
					 * If the group hasn't been created yet then create it
					 */
					if(featureHash.get(groupValue) == null) {
						featureIndex++;
							
						JSONObject feature = new JSONObject();
						JSONObject featureProps = new JSONObject();
						JSONArray prikeys = new JSONArray();
						featuresArray.put(feature);
							
						if(hasGeo && theGeom != null && !geomname) {
							JSONObject jg = new JSONObject(theGeom);
							feature.put("geometry", jg);
						}
						feature.put("properties", featureProps);
						feature.put("type", "feature");
						if(timeValue != null  && timeValue.trim().length() > 0) {
							featureProps.put("period", timeValue);
							featureProps.put("timeIdx", timeIdx);
							maxTimeIdx = timeIdx;
						}
						featureProps.put("prikeys", prikeys);
							
						String groupName = null;
						String groupLabel = null;
						String nonPeriodGroupValue = null;
						
						if(timeValue != null  && timeValue.trim().length() > 0) {
							nonPeriodGroupValue = groupValue.substring(timeValue.length());
						} else {
							 nonPeriodGroupValue = groupValue;
						}
						if(group != null) {
							if(regionSource != null) {
								groupName = "region" + nonPeriodGroupValue;
								groupLabel = regionLabels.get(nonPeriodGroupValue);
							} else if(GeneralUtilityMethods.isGeometry(group.getType())) {
								groupName = "geom" + featureIndex;	// Make up a dummy geometry name
							} else if(group.getType().startsWith("select")) {
								groupName = nonPeriodGroupValue;
								groupLabel = group.getOptionLabelForName(groupName);
							} else {
								groupName = nonPeriodGroupValue;
								groupLabel = nonPeriodGroupValue;
							}
							featureProps.put("group_name", groupName);
							featureProps.put("group_label", groupLabel);
							featureProps.put("group_value", nonPeriodGroupValue);
							groupList.put(groupLabel, groupLabel);	// add to array of all groups
						}	
							
						// Keep info on this feature in a hash table so it can be reused 
						FeatureInfo info = new FeatureInfo();
						info.featureProps = featureProps;
						featureHash.put(groupValue, info);
		
					} 
				}
								
				/*
				 * Add this record to all the groups that it matches 
				 */
				for(int i = 0; i < matchingGroups.size(); i++) {
					groupValue = matchingGroups.get(i);
					
					FeatureInfo groupInfo = featureHash.get(groupValue);
					groupInfo.incRecordCount();
					ArrayList<RecordValues> values = new ArrayList<RecordValues> ();

					// Add the primary key		
					JSONArray prikeys = (JSONArray) groupInfo.featureProps.get("prikeys");
					prikeys.put(resultSet.getString("prikey"));
					
					/*
					 * A region holds many records, list each with its answer so they can be looked at one by
					 * one, as the points of a cluster can
					 */
					if(regionSource != null) {
						if(!groupInfo.featureProps.has("records")) {
							groupInfo.featureProps.put("records", new JSONArray());
							groupInfo.featureProps.put("sourceData", new JSONArray());
						}
						groupInfo.featureProps.getJSONArray("records").put(resultSet.getString("prikey"));
						groupInfo.featureProps.getJSONArray("sourceData").put(countOnly ? "" : getAnswer(aQ, resultSet));
					}
					
					
					if(countOnly) {
						values.add(new RecordValues(recordsKey, 1));
					} else if(!aQ.isGeom()) {	// Ignore external geometry tables
						
						if(aQ.getType().startsWith("select")) {
							
							ArrayList<OptionInfo> options = aQ.getOptions();
							for(int k = 0; k < options.size(); k++) {
								String optionValue = null;
								OptionInfo oi = options.get(k);
								String value = null;
								if(aQ.getType().equals("select") && !aQ.isCompressed()) {
									value = resultSet.getString(oi.getColumnName());
								} else if(aQ.getType().equals("select") && aQ.isCompressed()) {
									optionValue = resultSet.getString(aQ.getColumnName());
									if(optionValue != null) {
										String [] selMulVals = optionValue.split(" ");
										value = "0";
										for(int m = 0; m < selMulVals.length; m++) {
											if(selMulVals[m].equals(oi.getValue())) {
												value = "1";
											}
										}
									}
									//value = resultSet.getString(oi.getColumnName());
								} else {
									optionValue = resultSet.getString(aQ.getColumnName());
									if(optionValue != null && optionValue.equals(oi.getValue())) {
										value = "1";
									} else {
										value = "0";
									}
								}
								
								// Add to the values array
								if(fn.equals("none")) {
									if(firstTime) {		// Store the column names in an array
										if(!aQ.isCompressed()) {
											columns.put(oi.getLabel());   // Store the column names in an array
											types.put("");
										} else {
											columns.put(aQ.getColumnName());
											types.put(aQ.getType());
										}
									}
									if(hasGroup) {
										// Grouped results without an aggregating function - put in an array
										JSONArray propArray = null;
										try {
											propArray = (JSONArray) groupInfo.featureProps.get(oi.getLabel());
										} catch (JSONException e) {
											propArray = new JSONArray();
											groupInfo.featureProps.put(oi.getLabel(), propArray);
										}
										
										propArray.put(value);
									} else {
										groupInfo.featureProps.put(oi.getLabel(), value);
										
									}
								} else {
									int aVal = 0;
									try {
										aVal = Integer.parseInt(value);	
									} catch (Exception e) {
									}
									values.add(new RecordValues(oi.getLabel(), aVal));
								}		
								
								if(optionValue != null) {
									groupInfo.featureProps.put("oname", optionValue);
								}

							}
							firstTime = false;
						
						} else {
							String value = resultSet.getString(aQ.getColumnName());
							
							if(fn.equals("none")) {
								if(firstTime) {		// Store the column names in an array
									columns.put(aQ.getColumnName());
									types.put(aQ.getType());
								}
								if(hasGroup) {
									// Grouped results without an aggregating function - put in an array
									JSONArray propArray = null;
									try {
										propArray = (JSONArray) groupInfo.featureProps.get(aQ.getColumnName());
									} catch (JSONException e) {
										propArray = new JSONArray();
										groupInfo.featureProps.put(aQ.getColumnName(), propArray);
									}
									propArray.put(value);
								} else {
									groupInfo.featureProps.put(aQ.getColumnName(), value);
								}
								
							} else if(aQ.getType().equals("calculate") || aQ.getType().equals("string") 
									|| aQ.getType().equals("server_calculate")) {									
								
								if(value != null && value.trim().length() > 0) {
									values.add(new RecordValues(value, 1.0 ));
								}
								
							} else {	
								double aVal = 0.0;
								try {
									aVal = Double.parseDouble(value);
								} catch (Exception e) {
									
								}
								values.add(new RecordValues(aQ.getColumnName(), aVal ));
							}
						}
						firstTime = false;
					}
					
					for (int j = 0; j < values.size(); j++) {
					    String key = values.get(j).key;
					    double value = values.get(j).value;
						groupInfo.addItem(key, value);
					}
					

				}
				
				// If this is the first record then set the fromDate
				if(dateId != 0 && dateId != -1) {
					if(totalRecordCount == 1) {
						fromDate = resultSet.getDate(date.getColumnName());
					} else {
						toDate = resultSet.getDate(date.getColumnName());
					}
				}

			}
			
			/*
			 * Add the group array
			 */
			featureCollection.put("groups", groups);
			for(String gName : groupList.values()) {
				groups.put(gName);
			}
			
			/*
			 * Add from to dates to JSON output
			 */
			if(date != null) {
				featureCollection.put("date_question", date.getColumnName());
			}
			DateFormat df = DateFormat.getDateInstance();
			if(fromDate != null) {
				featureCollection.put("start", df.format(fromDate));
			}
			if(toDate != null) {
				featureCollection.put("end", df.format(toDate));
			}
			if(hasTimeGroup) {
				featureCollection.put("maxTimeIdx", maxTimeIdx);
			}
			
			/*
			 * If an aggregating function was used then add the aggregates to the results
			 */
			firstTime = true;
			if(!fn.equals("none")) {
				for (FeatureInfo fi : featureHash.values()) {		
				    fi.addTotalsToJSONObject(fi.featureProps, fn, columns, uniqueColumnNames);
				    firstTime = false;
				}	
			}
			
			/*
			 * Clean the features
			 */

			// 1. Remove groups with no data
			if(featuresArray.length() > 0) {
				for(int i = featuresArray.length() - 1; i >= 0; i--) {
					JSONObject o = (JSONObject) featuresArray.get(i);
					JSONObject prop = (JSONObject) o.getJSONObject("properties");
					// Remove if prikeys array is empty (no records matched this group)
					if(prop.has("prikeys")) {
						JSONArray prikeys = (JSONArray) prop.get("prikeys");
						if(prikeys.length() == 0) {
							featuresArray.remove(o);
							if(prop.has("group_name")) {
								log.info("+++ remove: " + prop.get("group_name") );
							}
						}
					}
				}
			}
			
			response = Response.ok(results.toString()).build();
		
		} catch (ApplicationException e) {
		    log.info("Message=" + e.getMessage());		
		    response = Response.status(Status.INTERNAL_SERVER_ERROR).entity(e.getMessage()).build();
			
		} catch (SQLException e) {
		    log.info("Message=" + e.getMessage());
		    String msg = e.getMessage();
			if(!msg.contains("does not exist")) {	// Don't do a stack dump if the table did not exist that just means no one has submitted results yet
				log.log(Level.SEVERE,"SQL Error", e);
				response = Response.status(Status.INTERNAL_SERVER_ERROR).entity(msg).build();
			} else {
				response = Response.status(Status.NOT_FOUND).entity(msg).build();
			}

		} catch (Exception e) {
			log.log(Level.SEVERE,"Exception", e);
			response = Response.status(Status.INTERNAL_SERVER_ERROR).entity(e.getMessage()).build();
		} finally {

			try {if (resultSet != null) {resultSet.close();}} catch (SQLException e) {}
			try {if (pstmt != null) {pstmt.close();}} catch (SQLException e) {}
			if(regionTableMade) {
				// The connection goes back to the pool, so the session and its temporary tables live on
				try (PreparedStatement pstmtRegion = cResults.prepareStatement("drop table if exists " + REGION_TABLE)) {
					pstmtRegion.executeUpdate();
				} catch (SQLException e) {
					log.log(Level.WARNING, "Could not drop " + REGION_TABLE, e);
				}
			}

			SDDataSource.closeConnection("surveyKPI-Results", sd);
			ResultsDataSource.closeConnection("surveyKPI-Results", cResults);
		}


		return response;

	}
	

	/*
	 * Returns the SQL fragment that makes up the select
	 */
	/*
	 * Validate that a requested question resolved to a real column/table.
	 * A stale question id (deleted or from a replaced survey) leaves the
	 * QuestionInfo fields null, which would otherwise build invalid SQL
	 * containing literal "null" table/column references.
	 */
	private void checkQuestion(QuestionInfo qi, int qId, ResourceBundle localisation) throws ApplicationException {
		if(qi == null || qi.getTableName() == null || qi.getColumnName() == null) {
			String msg = localisation.getString("inv_qn_misc");
			msg = msg.replace("%s1", String.valueOf(qId));
			throw new ApplicationException(msg);
		}
	}

	private String getSelect(ArrayList<QuestionInfo> q) {
		String sqlFrag = "";
		
		log.info("getSelect length is:" + q.size());
		int count = 0;
		for(int i = 0; i < q.size(); i++) {
			QuestionInfo aQuestion = q.get(i);
			if(count++ > 0) {
				sqlFrag += ",";
			}
			sqlFrag += aQuestion.getSelect();
		}
		return sqlFrag;
	}

	/*
	 * Get a question of the survey that defines or labels the regions, null if it does not exist
	 */
	private QuestionInfo getRegionQuestion(Connection sd, Connection cResults, int sId, String name, ResourceBundle localisation,
			String tz, String user, String lang, String urlprefix, int oId) throws Exception {
		int id = GeneralUtilityMethods.getQuestionIdFromName(sd, sId, name, true);
		if(id <= 0) {
			return null;		// Not in the survey, or deleted
		}
		QuestionInfo qi = new QuestionInfo(localisation, tz, sId, id, sd, cResults, user, false, lang, urlprefix, oId);
		return (qi.getTableName() == null || qi.getColumnName() == null) ? null : qi;
	}
	


	/*
	 * Returns the SQL fragment that restricts results to a specific record
	 */
	/*
	 * A record's answer to the question as it is shown, choices by their labels
	 */
	private String getAnswer(QuestionInfo q, ResultSet rs) throws SQLException {
		if(q.isGeom()) {
			return "";
		}
		String type = q.getType();
		StringBuilder answer = new StringBuilder("");
		if(type.equals("select") && !q.isCompressed()) {
			for(OptionInfo oi : q.getOptions()) {
				if("1".equals(rs.getString(oi.getColumnName()))) {
					answer.append(answer.length() > 0 ? ", " : "").append(oi.getLabel());
				}
			}
		} else if(type.startsWith("select")) {
			String v = rs.getString(q.getColumnName());
			if(v != null) {
				for(String name : v.trim().split(" ")) {
					if(name.length() > 0) {
						String label = q.getOptionLabelForName(name);
						answer.append(answer.length() > 0 ? ", " : "").append(label == null ? name : label);
					}
				}
			}
		} else {
			String v = rs.getString(q.getColumnName());
			answer.append(v == null ? "" : v);
		}
		return answer.toString();
	}
	
	private String restrictToRecordId(QuestionInfo q, int rId) {
		String sqlFrag = "";
		
		if(rId > 0) {
			sqlFrag += " and " + q.getTableName() + ".prikey = " + rId;
		}
		
		return sqlFrag;
	}

}

