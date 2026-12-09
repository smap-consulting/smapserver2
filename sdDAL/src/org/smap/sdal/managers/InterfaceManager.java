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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.logging.Logger;
import java.util.regex.Pattern;

import org.smap.sdal.Utilities.OrgCachedResource;
import org.smap.sdal.Utilities.Secrets;
import org.smap.sdal.model.Dhis2ConnectionTest;
import org.smap.sdal.model.Dhis2Server;
import org.smap.sdal.model.Interface;
import org.smap.sdal.model.SharePointConnection;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;

/*
 * Interfaces: named connections from an organisation to another system
 *
 * Each type lists the config and secret keys it accepts, anything else sent is dropped.  Secrets
 * never leave the server: a stored one is sent as a placeholder, and a placeholder coming back
 * keeps the stored value.
 */
public class InterfaceManager {

	private static Logger log = Logger.getLogger(InterfaceManager.class.getName());

	private static final Pattern NAME = Pattern.compile("^[a-z][a-z0-9]{0,29}$");

	// Prefixes that already mean something in a file name
	private static final Set<String> RESERVED = new HashSet<>(Arrays.asList(
			"linked", "chart", "geopolygon", "geolinestring", "csv", "media", "interface"));

	private static final Map<String, List<String>> CONFIG_KEYS = new HashMap<>();
	private static final Map<String, List<String>> SECRET_KEYS = new HashMap<>();
	static {
		CONFIG_KEYS.put(Interface.TYPE_SHAREPOINT,
				Arrays.asList("url", "auth_type", "client_id", "realm", "domain", "username"));
		SECRET_KEYS.put(Interface.TYPE_SHAREPOINT, Arrays.asList("cert_pem", "password"));

		CONFIG_KEYS.put(Interface.TYPE_DHIS2, Arrays.asList("base_url", "api_version"));
		SECRET_KEYS.put(Interface.TYPE_DHIS2, Arrays.asList("api_token"));

		// WFP Inter-Agency CFM through the WFP API Gateway.  country is the ISO3 code used by the
		// mapping endpoints, country_id the WFP id used for the location hierarchy
		CONFIG_KEYS.put(Interface.TYPE_WFP, Arrays.asList("env", "country", "country_id", "agency",
				"api_base", "token_url", "client_id", "scope"));
		SECRET_KEYS.put(Interface.TYPE_WFP, Arrays.asList("client_secret"));
	}

	private static final String COLS = "id, o_id, name, type, enabled, config, secrets, "
			+ "to_char(last_tested, 'YYYY-MM-DD HH24:MI:SS') as last_tested, last_test_result";

	private static final Type MAP_TYPE = new TypeToken<HashMap<String, String>>() {}.getType();

	public static boolean isType(String type) {
		return type != null && CONFIG_KEYS.containsKey(type);
	}

	/*
	 * The organisation's interfaces, secrets hidden
	 */
	public ArrayList<Interface> list(Connection sd, int oId) throws SQLException {
		ArrayList<Interface> items = new ArrayList<>();
		String sql = "select " + COLS + " from interface where o_id = ? order by name";
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setInt(1, oId);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				Interface i = fromResultSet(rs);
				i.in_use = inUse(sd, i);
				hideSecrets(i);
				items.add(i);
			}
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(SQLException e) {}}
		}
		return items;
	}

	/*
	 * One interface with its secrets, for making a request
	 * Never hand the result to anything that serialises to a client
	 */
	public Interface get(Connection sd, int oId, int id) throws SQLException {
		String sql = "select " + COLS + " from interface where o_id = ? and id = ?";
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setInt(1, oId);
			pstmt.setInt(2, id);
			ResultSet rs = pstmt.executeQuery();
			return rs.next() ? fromResultSet(rs) : null;
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(SQLException e) {}}
		}
	}

	/*
	 * The organisation's interface of a type, with its secrets.  Null if there is none
	 * Until resources name the interface they come from there is at most one of each type
	 */
	public Interface getByType(Connection sd, int oId, String type) throws SQLException {
		String sql = "select " + COLS + " from interface where o_id = ? and type = ? order by id limit 1";
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setInt(1, oId);
			pstmt.setString(2, type);
			ResultSet rs = pstmt.executeQuery();
			return rs.next() ? fromResultSet(rs) : null;
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(SQLException e) {}}
		}
	}

	/*
	 * The SharePoint connection of an organisation, null if it has none or it is switched off
	 */
	public SharePointConnection getSharePoint(Connection sd, int oId) throws SQLException {
		Interface i = getByType(sd, oId, Interface.TYPE_SHAREPOINT);
		if(i == null || !i.enabled || empty(i.getConfig("url"))) {
			return null;
		}
		return SharePointConnection.fromInterface(i);
	}

	/*
	 * Create or update.  Returns the id
	 * Throws with a message for the user if the interface is not valid
	 */
	public int save(Connection sd, int oId, Interface in) throws Exception {

		Interface existing = null;
		if(in.id > 0) {
			existing = get(sd, oId, in.id);
			if(existing == null) {
				throw new IllegalArgumentException("Interface not found");
			}
			// The type is fixed, what it means for the stored settings would be unclear
			in.type = existing.type;
		}

		if(!isType(in.type)) {
			throw new IllegalArgumentException("Unknown interface type");
		}
		in.name = in.name == null ? "" : in.name.trim();
		if(!NAME.matcher(in.name).matches() || RESERVED.contains(in.name)) {
			throw new IllegalArgumentException("The name must start with a lower case letter and "
					+ "use only lower case letters and digits, at most 30");
		}
		if(existing != null && !existing.name.equals(in.name) && inUse(sd, existing)) {
			throw new IllegalArgumentException("The name cannot be changed because it is in use");
		}
		if(nameTaken(sd, oId, in.name, in.id)) {
			throw new IllegalArgumentException("Another interface already has this name");
		}
		if(existing == null && getByType(sd, oId, in.type) != null) {
			throw new IllegalArgumentException("This organisation already has an interface of this type");
		}

		HashMap<String, String> config = keep(in.config, CONFIG_KEYS.get(in.type));
		HashMap<String, String> secrets = keep(in.secrets, SECRET_KEYS.get(in.type));
		for(String k : SECRET_KEYS.get(in.type)) {
			String stored = existing == null ? null : existing.getSecret(k);
			String v = Secrets.keep(secrets.get(k), stored);
			if(empty(v)) {
				secrets.remove(k);
			} else {
				secrets.put(k, v);
			}
		}
		validate(in.type, config);

		Gson gson = new Gson();
		String sql;
		if(existing == null) {
			sql = "insert into interface (name, enabled, config, secrets, o_id, type) "
					+ "values (?, ?, ?::jsonb, ?::jsonb, ?, ?) returning id";
		} else {
			sql = "update interface set name = ?, enabled = ?, config = ?::jsonb, secrets = ?::jsonb "
					+ "where o_id = ? and id = ? returning id";
		}
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setString(1, in.name);
			pstmt.setBoolean(2, in.enabled);
			pstmt.setString(3, gson.toJson(config));
			pstmt.setString(4, gson.toJson(secrets));
			pstmt.setInt(5, oId);
			if(existing == null) {
				pstmt.setString(6, in.type);
			} else {
				pstmt.setInt(6, in.id);
			}
			log.info("Save interface " + in.name + " for organisation " + oId);
			ResultSet rs = pstmt.executeQuery();
			rs.next();
			int id = rs.getInt(1);
			WfpGatewayManager.clearToken(id);
			OrgCachedResource.invalidate();
			return id;
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(SQLException e) {}}
		}
	}

	public void delete(Connection sd, int oId, int id) throws Exception {
		Interface existing = get(sd, oId, id);
		if(existing == null) {
			throw new IllegalArgumentException("Interface not found");
		}
		if(inUse(sd, existing)) {
			throw new IllegalArgumentException("The interface cannot be deleted because it is in use");
		}
		String sql = "delete from interface where o_id = ? and id = ?";
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setInt(1, oId);
			pstmt.setInt(2, id);
			pstmt.executeUpdate();
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(SQLException e) {}}
		}
		WfpGatewayManager.clearToken(id);
		OrgCachedResource.invalidate();
	}

	/*
	 * Try the connection and record a one line summary.  The result goes back to the browser
	 */
	public HashMap<String, Object> test(Connection sd, int oId, int id) throws Exception {
		Interface i = get(sd, oId, id);
		if(i == null) {
			throw new IllegalArgumentException("Interface not found");
		}

		HashMap<String, Object> result = new HashMap<>();
		String summary;
		boolean ok;

		if(Interface.TYPE_DHIS2.equals(i.type)) {
			Dhis2Manager dhis2 = new Dhis2Manager();
			Dhis2ConnectionTest t = dhis2.test(Dhis2ServerManager.fromInterface(i, true));
			summary = dhis2.summarise(t);
			ok = t.reachable && t.authenticated;
			result.put("dhis2", t);
		} else if(Interface.TYPE_WFP.equals(i.type)) {
			try {
				summary = new WfpGatewayManager().test(i);
				ok = true;
			} catch (Exception e) {
				summary = e.getMessage();
				ok = false;
			}
		} else {
			try {
				List<String> lists = SharePointManager.getAvailableLists(SharePointConnection.fromInterface(i));
				summary = "SharePoint: " + lists.size() + " list" + (lists.size() == 1 ? "" : "s");
				ok = true;
			} catch (Exception e) {
				summary = "SharePoint: " + e.getMessage();
				ok = false;
			}
		}

		String sql = "update interface set last_tested = now(), last_test_result = ? where o_id = ? and id = ?";
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setString(1, summary);
			pstmt.setInt(2, oId);
			pstmt.setInt(3, id);
			pstmt.executeUpdate();
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(SQLException e) {}}
		}

		result.put("ok", ok);
		result.put("summary", summary);
		return result;
	}

	/*
	 * True if anything refers to this interface, so its name cannot change and it cannot be deleted
	 */
	public boolean inUse(Connection sd, Interface i) throws SQLException {
		String notificationTarget = null;
		boolean exports = false;
		if(Interface.TYPE_SHAREPOINT.equals(i.type)) {
			notificationTarget = "sharepoint_list";
		} else if(Interface.TYPE_DHIS2.equals(i.type)) {
			notificationTarget = "dhis2";
			exports = true;
		}

		StringBuilder sql = new StringBuilder("select exists (select 1 from interface_resource where interface_id = ?)");
		if(exports) {
			sql.append(" or exists (select 1 from dhis2_export where o_id = ?)");
		}
		if(notificationTarget != null) {
			sql.append(" or exists (select 1 from forward f "
				+ "left outer join survey s on s.s_id = f.s_id "
				+ "left outer join project p on p.id = coalesce(f.p_id, s.p_id) "
				+ "where f.target = ? and p.o_id = ?)");
		}

		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql.toString());
			int idx = 1;
			pstmt.setInt(idx++, i.id);
			if(exports) {
				pstmt.setInt(idx++, i.o_id);
			}
			if(notificationTarget != null) {
				pstmt.setString(idx++, notificationTarget);
				pstmt.setInt(idx++, i.o_id);
			}
			ResultSet rs = pstmt.executeQuery();
			return rs.next() && rs.getBoolean(1);
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(SQLException e) {}}
		}
	}

	/*
	 * Names and types of every interface, by organisation.  Used to recognise a cached resource
	 * from its file name
	 */
	public HashMap<Integer, HashMap<String, String>> getAllNames(Connection sd) throws SQLException {
		HashMap<Integer, HashMap<String, String>> names = new HashMap<>();
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement("select o_id, name, type from interface");
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				names.computeIfAbsent(rs.getInt(1), k -> new HashMap<>()).put(rs.getString(2), rs.getString(3));
			}
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(SQLException e) {}}
		}
		return names;
	}

	/*
	 * Any SharePoint interface on the server, for the server summary
	 */
	public boolean anyOfType(Connection sd, String type) throws SQLException {
		String sql = "select exists (select 1 from interface where type = ?)";
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setString(1, type);
			ResultSet rs = pstmt.executeQuery();
			return rs.next() && rs.getBoolean(1);
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(SQLException e) {}}
		}
	}

	// -------------------------------------------------------------------------
	// Helpers
	// -------------------------------------------------------------------------

	private void validate(String type, HashMap<String, String> config) {
		if(Interface.TYPE_DHIS2.equals(type)) {
			String url = normaliseDhis2Url(config.get("base_url"));
			checkUrl(url);
			config.put("base_url", url);
		} else if(Interface.TYPE_WFP.equals(type)) {
			checkUrl(config.get("token_url") == null ? null : config.get("token_url").trim());
			String base = config.get("api_base");
			if(!empty(base)) {
				checkUrl(base.trim());
			}
			String env = config.get("env");
			if(!"dev".equals(env) && !"qa".equals(env) && !"prod".equals(env)) {
				throw new IllegalArgumentException("The environment must be dev, qa or prod");
			}
			if(empty(config.get("country"))) {
				throw new IllegalArgumentException("The country is required");
			}
			for(String k : new String[] {"country", "agency"}) {
				if(config.get(k) != null) {
					config.put(k, config.get(k).trim().toLowerCase());
				}
			}
		} else if(Interface.TYPE_SHAREPOINT.equals(type)) {
			String url = config.get("url") == null ? null : config.get("url").trim();
			checkUrl(url);
			config.put("url", url);
			String auth = config.get("auth_type");
			if(!"ntlm".equals(auth)) {
				config.put("auth_type", "s2s");
			}
		}
	}

	private void checkUrl(String url) {
		if(empty(url)) {
			throw new IllegalArgumentException("A URL is required");
		}
		String u = url.toLowerCase();
		if(!u.startsWith("http://") && !u.startsWith("https://")) {
			throw new IllegalArgumentException("The URL must start with http:// or https://");
		}
	}

	/*
	 * A trailing slash or an included /api is the common mistake, there is no reason to make
	 * the user fix it
	 */
	private String normaliseDhis2Url(String url) {
		if(url == null) {
			return null;
		}
		String u = url.trim();
		while(u.endsWith("/")) {
			u = u.substring(0, u.length() - 1);
		}
		if(u.endsWith("/api")) {
			u = u.substring(0, u.length() - "/api".length());
		}
		return u;
	}

	private boolean nameTaken(Connection sd, int oId, String name, int id) throws SQLException {
		String sql = "select exists (select 1 from interface where o_id = ? and name = ? and id != ?)";
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setInt(1, oId);
			pstmt.setString(2, name);
			pstmt.setInt(3, id);
			ResultSet rs = pstmt.executeQuery();
			return rs.next() && rs.getBoolean(1);
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(SQLException e) {}}
		}
	}

	private HashMap<String, String> keep(HashMap<String, String> in, List<String> keys) {
		HashMap<String, String> out = new HashMap<>();
		if(in != null) {
			for(String k : keys) {
				String v = in.get(k);
				if(v != null) {
					out.put(k, v);
				}
			}
		}
		return out;
	}

	private void hideSecrets(Interface i) {
		HashMap<String, String> hidden = new HashMap<>();
		if(i.secrets != null) {
			for(Map.Entry<String, String> e : i.secrets.entrySet()) {
				hidden.put(e.getKey(), Secrets.hide(e.getValue()));
			}
		}
		i.secrets = hidden;
	}

	private Interface fromResultSet(ResultSet rs) throws SQLException {
		Gson gson = new Gson();
		Interface i = new Interface();
		i.id = rs.getInt("id");
		i.o_id = rs.getInt("o_id");
		i.name = rs.getString("name");
		i.type = rs.getString("type");
		i.enabled = rs.getBoolean("enabled");
		String config = rs.getString("config");
		String secrets = rs.getString("secrets");
		if(config != null) {
			i.config = gson.fromJson(config, MAP_TYPE);
		}
		if(secrets != null) {
			i.secrets = gson.fromJson(secrets, MAP_TYPE);
		}
		i.last_tested = rs.getString("last_tested");
		i.last_test_result = rs.getString("last_test_result");
		return i;
	}

	private static boolean empty(String s) {
		return s == null || s.trim().isEmpty();
	}
}
