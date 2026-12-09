package org.smap.sdal.managers;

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

import java.lang.reflect.Type;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.ResourceBundle;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.regex.Pattern;

import org.smap.sdal.Utilities.ApplicationException;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.Utilities.OrgCachedResource;
import org.smap.sdal.model.CsvHeader;
import org.smap.sdal.model.Dhis2Server;
import org.smap.sdal.model.Interface;
import org.smap.sdal.model.InterfaceResource;
import org.smap.sdal.model.SharePointConnection;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;

/*
 * Reference data read from an interface and cached as an organisation level CSV
 *
 * Whatever the source, the rows land in a table in the csv schema through CsvTableManager, so
 * lookups, the manifest and offline delivery to FieldTask work the same for all of them.  Only
 * reading the rows differs by interface type.
 */
public class InterfaceResourceManager {

	private static Logger log = Logger.getLogger(InterfaceResourceManager.class.getName());

	public static final String DHIS2_ORGUNITS = "orgunits";
	public static final String DHIS2_OPTIONSET = "optionset";

	private static final int SP_MAX_ROWS = 5000;
	private static final Pattern NAME = Pattern.compile("^[A-Za-z0-9_\\-]{1,64}$");

	private static final String COLS = "r.id, r.o_id, r.interface_id, r.smap_name, r.resource, r.params, "
			+ "r.refresh_minutes, to_char(r.last_sync, 'YYYY-MM-DD HH24:MI:SS') as last_sync, "
			+ "r.last_sync_result, coalesce(r.row_count, 0) as row_count, "
			+ "coalesce(r.csv_table_id, 0) as csv_table_id, r.enabled, "
			+ "i.name as interface_name, i.type as interface_type, ct.headers";
	private static final String FROM = " from interface_resource r "
			+ "join interface i on i.id = r.interface_id "
			+ "left join csvtable ct on ct.id = r.csv_table_id ";

	private static final Type MAP_TYPE = new TypeToken<HashMap<String, String>>() {}.getType();
	private static final Type HEADERS_TYPE = new TypeToken<ArrayList<CsvHeader>>() {}.getType();

	// -------------------------------------------------------------------------
	// CRUD
	// -------------------------------------------------------------------------

	public ArrayList<InterfaceResource> list(Connection sd, int oId) throws SQLException {
		return query(sd, "select " + COLS + FROM + "where r.o_id = ? order by i.name, r.smap_name", oId, null);
	}

	public InterfaceResource get(Connection sd, int oId, int id) throws SQLException {
		ArrayList<InterfaceResource> l = query(sd, "select " + COLS + FROM + "where r.o_id = ? and r.id = ?", oId, id);
		return l.isEmpty() ? null : l.get(0);
	}

	/*
	 * The resource a form refers to by file name, null if there is none
	 */
	public InterfaceResource getByFileName(Connection sd, int oId, String fileName) throws SQLException {
		String sql = "select " + COLS + FROM + "where r.o_id = ? and (i.name || '_' || r.smap_name) = ?";
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setInt(1, oId);
			pstmt.setString(2, OrgCachedResource.baseName(fileName));
			ResultSet rs = pstmt.executeQuery();
			return rs.next() ? fromResultSet(rs) : null;
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(SQLException e) {}}
		}
	}

	/*
	 * Create or update, returns the id
	 * The name and the interface cannot change while a form uses the resource
	 */
	public int save(Connection sd, int oId, InterfaceResource r) throws Exception {

		r.smap_name = r.smap_name == null ? "" : r.smap_name.trim();
		if(!NAME.matcher(r.smap_name).matches()) {
			throw new IllegalArgumentException("The name may use letters, digits, - and _ only, at most 64");
		}
		Interface i = new InterfaceManager().get(sd, oId, r.interface_id);
		if(i == null) {
			throw new IllegalArgumentException("Interface not found");
		}
		validate(i, r);

		InterfaceResource existing = null;
		if(r.id > 0) {
			existing = get(sd, oId, r.id);
			if(existing == null) {
				throw new IllegalArgumentException("Resource not found");
			}
			boolean renamed = existing.interface_id != r.interface_id || !existing.smap_name.equals(r.smap_name);
			if(renamed && GeneralUtilityMethods.getSurveysUsingSharedResource(sd, oId, existing.file_name).size() > 0) {
				throw new IllegalArgumentException("The name cannot be changed because a form uses it");
			}
		}

		String params = new Gson().toJson(r.params == null ? new HashMap<String, String>() : r.params);
		int refresh = r.refresh_minutes > 0 ? r.refresh_minutes : 1440;
		String sql;
		if(existing == null) {
			sql = "insert into interface_resource (interface_id, smap_name, resource, params, "
					+ "refresh_minutes, enabled, o_id) values (?, ?, ?, ?::jsonb, ?, ?, ?) returning id";
		} else {
			sql = "update interface_resource set interface_id = ?, smap_name = ?, resource = ?, "
					+ "params = ?::jsonb, refresh_minutes = ?, enabled = ? where o_id = ? and id = ? returning id";
		}
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setInt(1, r.interface_id);
			pstmt.setString(2, r.smap_name);
			pstmt.setString(3, r.resource);
			pstmt.setString(4, params);
			pstmt.setInt(5, refresh);
			pstmt.setBoolean(6, r.enabled);
			pstmt.setInt(7, oId);
			if(existing != null) {
				pstmt.setInt(8, r.id);
			}
			ResultSet rs = pstmt.executeQuery();
			rs.next();
			return rs.getInt(1);
		} catch(SQLException e) {
			if("23505".equals(e.getSQLState())) {
				throw new IllegalArgumentException("This interface already has a resource with this name");
			}
			throw e;
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(SQLException e) {}}
		}
	}

	/*
	 * Remove a resource and everything it created: the csv table, its registry entry and the
	 * CSV file.  Refused while a form uses it, the form would keep working from data that is
	 * never refreshed again
	 */
	public void delete(Connection sd, int oId, int id, String basePath, ResourceBundle localisation)
			throws SQLException, ApplicationException {

		InterfaceResource r = get(sd, oId, id);
		if(r == null) {
			return;
		}
		ArrayList<String> using = GeneralUtilityMethods.getSurveysUsingSharedResource(sd, oId, r.file_name);
		if(using.size() > 0) {
			throw new ApplicationException(localisation.getString("sr_iu")
					.replace("%s1", r.file_name)
					.replace("%s2", String.join(", ", using)));
		}

		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement("delete from interface_resource where o_id = ? and id = ?");
			pstmt.setInt(1, oId);
			pstmt.setInt(2, id);
			pstmt.executeUpdate();
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(SQLException e) {}}
		}

		try {
			new CsvTableManager(sd, localisation).delete(oId, 0, r.file_name);
		} catch(Exception e) {
			log.log(Level.SEVERE, "Deleting csv table for " + r.file_name, e);
		}
		if(basePath != null) {
			try {
				ExternalFileManager efm = new ExternalFileManager(localisation);
				java.io.File f = new java.io.File(efm.getOrgCachedDirPath(basePath, oId)
						+ java.io.File.separator + r.file_name + ".csv");
				if(f.exists() && !f.delete()) {
					log.warning("Could not delete " + f.getAbsolutePath());
				}
			} catch(Exception e) {
				log.log(Level.SEVERE, "Deleting cached file for " + r.file_name, e);
			}
		}
		try {
			new MessagingManager(localisation).resourceChange(sd, oId, r.file_name);
		} catch(Exception e) {
			log.log(Level.SEVERE, "Notifying devices of removal of " + r.file_name, e);
		}
	}

	// -------------------------------------------------------------------------
	// Sync
	// -------------------------------------------------------------------------

	/*
	 * Sync every enabled resource whose cache has expired
	 * A failure is recorded against the resource and waits for the next refresh
	 */
	public void syncDue(Connection sd, ResourceBundle localisation) {
		ArrayList<InterfaceResource> due;
		try {
			due = query(sd, "select " + COLS + FROM + "where r.enabled and i.enabled "
					+ "and (r.last_sync is null "
					+ "or r.last_sync < now() - (r.refresh_minutes || ' minutes')::interval)", null, null);
		} catch(Exception e) {
			log.log(Level.SEVERE, "Interface resource sync: " + e.getMessage(), e);
			return;
		}
		for(InterfaceResource r : due) {
			try {
				syncOne(sd, r, localisation);
			} catch(Exception e) {
				log.log(Level.WARNING, "Interface resource sync failed for " + r.file_name + ": " + e.getMessage());
				try {
					updateSyncStatus(sd, r.id, 0, r.row_count,
							e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage());
				} catch(Exception ex) {
					log.log(Level.SEVERE, ex.getMessage(), ex);
				}
			}
		}
	}

	/*
	 * Read the rows now and replace the cache.  Returns the number of rows
	 */
	public int syncOne(Connection sd, InterfaceResource r, ResourceBundle localisation) throws Exception {

		Interface i = new InterfaceManager().get(sd, r.o_id, r.interface_id);
		if(i == null) {
			throw new Exception("Interface not found");
		}
		if(!i.enabled) {
			throw new Exception("The interface is disabled");
		}

		List<Map<String, String>> rows = readRows(i, r);
		if(rows.isEmpty()) {
			/*
			 * Refuse to replace a working list with nothing.  An empty result is more likely a
			 * filter or permission problem than a list that really became empty, and the cost of
			 * being wrong is every form losing its choices
			 */
			throw new Exception("No rows were returned, the cached list has been left unchanged");
		}

		String fileName = i.name + "_" + r.smap_name;
		CsvTableManager csvMgr = new CsvTableManager(sd, localisation, r.o_id, 0, fileName);
		csvMgr.updateTableFromRows(rows);
		updateSyncStatus(sd, r.id, csvMgr.getTableId(), rows.size(), null);

		log.info("Interface resource sync: wrote " + rows.size() + " rows to " + fileName);
		return rows.size();
	}

	public void updateSyncStatus(Connection sd, int id, int csvTableId, int rowCount, String error)
			throws SQLException {
		String sql = "update interface_resource set last_sync = now(), last_sync_result = ?, "
				+ "row_count = ?, csv_table_id = case when ? > 0 then ? else csv_table_id end "
				+ "where id = ?";
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setString(1, error == null ? "OK" : error);
			pstmt.setInt(2, rowCount);
			pstmt.setInt(3, csvTableId);
			pstmt.setInt(4, csvTableId);
			pstmt.setInt(5, id);
			pstmt.executeUpdate();
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(SQLException e) {}}
		}
	}

	/*
	 * When the cached data last changed, so a generated CSV file older than that is rebuilt
	 */
	public Timestamp getLastSync(Connection sd, int oId, String fileName) throws SQLException {
		String sql = "select r.last_sync from interface_resource r join interface i on i.id = r.interface_id "
				+ "where r.o_id = ? and (i.name || '_' || r.smap_name) = ?";
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setInt(1, oId);
			pstmt.setString(2, OrgCachedResource.baseName(fileName));
			ResultSet rs = pstmt.executeQuery();
			return rs.next() ? rs.getTimestamp(1) : null;
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(SQLException e) {}}
		}
	}

	/*
	 * What an interface offers, so a resource can be chosen rather than typed
	 *   sharepoint: list titles
	 *   dhis2: option sets, as {id, name}
	 *   wfp_gateway: the lists in the response of resource
	 */
	public Object available(Connection sd, int oId, int interfaceId, String resource) throws Exception {
		Interface i = new InterfaceManager().get(sd, oId, interfaceId);
		if(i == null) {
			throw new IllegalArgumentException("Interface not found");
		}
		if(Interface.TYPE_SHAREPOINT.equals(i.type)) {
			return SharePointManager.getAvailableLists(SharePointConnection.fromInterface(i));
		} else if(Interface.TYPE_DHIS2.equals(i.type)) {
			return new Dhis2Manager().listOptionSets(Dhis2ServerManager.fromInterface(i, true));
		} else if(Interface.TYPE_WFP.equals(i.type)) {
			return new WfpGatewayManager().getPaths(i, resource);
		}
		return new ArrayList<String>();
	}

	// -------------------------------------------------------------------------
	// Helpers
	// -------------------------------------------------------------------------

	private List<Map<String, String>> readRows(Interface i, InterfaceResource r) throws Exception {
		if(Interface.TYPE_SHAREPOINT.equals(i.type)) {
			return SharePointManager.getListItems(SharePointConnection.fromInterface(i), r.resource, SP_MAX_ROWS);
		} else if(Interface.TYPE_DHIS2.equals(i.type)) {
			Dhis2Server server = Dhis2ServerManager.fromInterface(i, true);
			Dhis2Manager dhis2 = new Dhis2Manager();
			if(DHIS2_ORGUNITS.equals(r.resource)) {
				return dhis2.getOrgUnits(server, r.getParam("ou_filter"));
			} else if(DHIS2_OPTIONSET.equals(r.resource)) {
				return dhis2.getOptionSetOptions(server, r.getParam("dhis2_ref"));
			}
			throw new Exception("DHIS2 resource type not supported: " + r.resource);
		} else if(Interface.TYPE_WFP.equals(i.type)) {
			return new WfpGatewayManager().getRows(i, r.resource, r.getParam("path"));
		}
		throw new Exception("Unknown interface type");
	}

	private void validate(Interface i, InterfaceResource r) {
		if(r.params == null) {
			r.params = new HashMap<>();
		}
		if(Interface.TYPE_SHAREPOINT.equals(i.type)) {
			if(r.resource == null || r.resource.trim().isEmpty()) {
				throw new IllegalArgumentException("A SharePoint list is required");
			}
			r.params.clear();
		} else if(Interface.TYPE_DHIS2.equals(i.type)) {
			if(DHIS2_OPTIONSET.equals(r.resource)) {
				if(empty(r.getParam("dhis2_ref"))) {
					throw new IllegalArgumentException("An option set is required");
				}
				r.params.remove("ou_filter");
			} else if(DHIS2_ORGUNITS.equals(r.resource)) {
				r.params.remove("dhis2_ref");
			} else {
				throw new IllegalArgumentException("Unknown DHIS2 resource type");
			}
		} else if(Interface.TYPE_WFP.equals(i.type)) {
			if(!WfpGatewayManager.RESOURCE_DATALINK.equals(r.resource)
					&& !WfpGatewayManager.RESOURCE_LOCATIONS.equals(r.resource)) {
				throw new IllegalArgumentException("Unknown WFP resource");
			}
			String path = r.getParam("path");
			r.params.clear();
			if(path != null) {
				r.params.put("path", path.trim());
			}
		}
	}

	private ArrayList<InterfaceResource> query(Connection sd, String sql, Integer oId, Integer id) throws SQLException {
		ArrayList<InterfaceResource> items = new ArrayList<>();
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			int idx = 1;
			if(oId != null) {
				pstmt.setInt(idx++, oId);
			}
			if(id != null) {
				pstmt.setInt(idx++, id);
			}
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				items.add(fromResultSet(rs));
			}
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(SQLException e) {}}
		}
		return items;
	}

	private InterfaceResource fromResultSet(ResultSet rs) throws SQLException {
		Gson gson = new Gson();
		InterfaceResource r = new InterfaceResource();
		r.id = rs.getInt("id");
		r.o_id = rs.getInt("o_id");
		r.interface_id = rs.getInt("interface_id");
		r.smap_name = rs.getString("smap_name");
		r.resource = rs.getString("resource");
		String p = rs.getString("params");
		if(p != null) {
			r.params = gson.fromJson(p, MAP_TYPE);
		}
		r.refresh_minutes = rs.getInt("refresh_minutes");
		r.last_sync = rs.getString("last_sync");
		r.last_sync_result = rs.getString("last_sync_result");
		r.row_count = rs.getInt("row_count");
		r.csv_table_id = rs.getInt("csv_table_id");
		r.enabled = rs.getBoolean("enabled");
		r.interface_name = rs.getString("interface_name");
		r.interface_type = rs.getString("interface_type");
		r.file_name = r.interface_name + "_" + r.smap_name;
		String h = rs.getString("headers");
		if(h != null) {
			r.headers = gson.fromJson(h, HEADERS_TYPE);
		}
		return r;
	}

	private static boolean empty(String s) {
		return s == null || s.trim().isEmpty();
	}
}
