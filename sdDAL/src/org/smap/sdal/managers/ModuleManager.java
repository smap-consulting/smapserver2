package org.smap.sdal.managers;

import java.lang.reflect.Type;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.regex.Pattern;

import org.smap.sdal.Utilities.ApplicationException;
import org.smap.sdal.model.ExternalModule;
import org.smap.sdal.model.UserContext;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;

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

/*
 * External modules are deployed separately from the core, each as its own web application
 * served at /module/<id>/.  A module calls register() when it starts and stopped() when it
 * stops, so the Modules menu lists only the modules that are running.  The row is kept when
 * a module stops so that its settings survive a redeploy.
 */
public class ModuleManager {

	private static final Pattern ID_PATTERN = Pattern.compile("[a-z][a-z0-9_]{0,39}");
	private static final Pattern HOME_PATTERN = Pattern.compile("[A-Za-z0-9_\\-]+(/[A-Za-z0-9_\\-]+)*\\.html");

	private static final Type GROUP_LIST = new TypeToken<ArrayList<String>>() {}.getType();

	/*
	 * Record a module as running, keeping any settings it already has
	 */
	public void register(Connection sd, ExternalModule m) throws SQLException, ApplicationException {

		checkId(m.id);
		if(m.home == null || !HOME_PATTERN.matcher(m.home).matches()) {
			throw new ApplicationException("Module " + m.id + ": home must be an html page within the module");
		}
		if(m.groups == null) {
			m.groups = new ArrayList<> ();
		}

		String sql = "insert into module (id, name, version, home, groups, running, registered_ts) "
				+ "values (?, ?, ?, ?, ?, true, now()) "
				+ "on conflict (id) do update set "
				+ "name = excluded.name, "
				+ "version = excluded.version, "
				+ "home = excluded.home, "
				+ "groups = excluded.groups, "
				+ "running = true, "
				+ "registered_ts = now()";

		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setString(1, m.id);
			pstmt.setString(2, m.name);
			pstmt.setString(3, m.version);
			pstmt.setString(4, m.home);
			pstmt.setString(5, new Gson().toJson(m.groups));
			pstmt.executeUpdate();
		}
	}

	/*
	 * Record that a module has stopped, so it is no longer offered in the menu
	 */
	public void stopped(Connection sd, String id) throws SQLException {
		String sql = "update module set running = false where id = ?";
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setString(1, id);
			pstmt.executeUpdate();
		}
	}

	/*
	 * The running modules that a user can open
	 */
	public ArrayList<ExternalModule> getModules(Connection sd, UserContext user) throws SQLException {

		ArrayList<ExternalModule> modules = new ArrayList<> ();
		Gson gson = new Gson();

		String sql = "select id, name, version, home, groups from module where running order by name asc";
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				ExternalModule m = new ExternalModule();
				m.id = rs.getString("id");
				m.name = rs.getString("name");
				m.version = rs.getString("version");
				m.home = rs.getString("home");
				String groups = rs.getString("groups");
				m.groups = groups == null ? new ArrayList<> () : gson.fromJson(groups, GROUP_LIST);

				if(user.inAnyGroup(m.groups)) {
					m.url = "/module/" + m.id + "/" + m.home;
					modules.add(m);
				}
			}
		}
		return modules;
	}

	/*
	 * A module's settings, a JSON object that only the module interprets.  Null if none have been saved
	 */
	public String getSettings(Connection sd, String id) throws SQLException {
		String settings = null;
		String sql = "select settings from module where id = ?";
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setString(1, id);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				settings = rs.getString(1);
			}
		}
		return settings;
	}

	public void saveSettings(Connection sd, String id, String settings) throws SQLException {
		String sql = "update module set settings = ? where id = ?";
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setString(1, settings);
			pstmt.setString(2, id);
			pstmt.executeUpdate();
		}
	}

	private void checkId(String id) throws ApplicationException {
		if(id == null || !ID_PATTERN.matcher(id).matches()) {
			throw new ApplicationException("Module id must be lower case letters, digits and underscore, starting with a letter");
		}
	}
}
