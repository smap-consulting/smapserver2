package org.smap.sdal.managers;

import java.lang.reflect.Type;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

import org.smap.sdal.Utilities.ApplicationException;
import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.constants.SmapModules;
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
 * served at /module/<id>/.  To the user they are modules like any other: listed in the Modules
 * menu, hidden per user, chosen as a start module (see SmapModules).
 *
 * The server owner chooses the security groups and the organisations that can use each module.  A user can
 * use a module when one of their groups is chosen and their current organisation is, or no organisations are chosen.
 *
 * A module calls register() when it starts and stopped() when it stops, so only running modules
 * are offered.  The row is kept when a module stops so that its settings, and the security groups
 * an administrator has chosen for it, survive a redeploy.
 */
public class ModuleManager {

	private static final Pattern ID_PATTERN = Pattern.compile("[a-z][a-z0-9_]{0,39}");
	private static final Pattern HOME_PATTERN = Pattern.compile("[A-Za-z0-9_\\-]+(/[A-Za-z0-9_\\-]+)*\\.html");

	private static final Type GROUP_LIST = new TypeToken<ArrayList<String>>() {}.getType();
	private static final Type ORG_LIST = new TypeToken<ArrayList<Integer>>() {}.getType();

	/*
	 * Record a module as running, keeping any settings it already has
	 * The groups in module.json are used only when the module is first registered, after that they are
	 * the ones the server owner has chosen
	 */
	public void register(Connection sd, ExternalModule m) throws SQLException, ApplicationException {

		checkId(m.id);
		if(SmapModules.isModule(m.id)) {
			throw new ApplicationException("Module " + m.id + ": the id is used by a core module");
		}
		if(m.home == null || !HOME_PATTERN.matcher(m.home).matches()) {
			throw new ApplicationException("Module " + m.id + ": home must be an html page within the module");
		}

		String sql = "insert into module (id, name, version, home, groups, running, registered_ts) "
				+ "values (?, ?, ?, ?, ?, true, now()) "
				+ "on conflict (id) do update set "
				+ "name = excluded.name, "
				+ "version = excluded.version, "
				+ "home = excluded.home, "
				+ "groups = coalesce(module.groups, excluded.groups), "
				+ "running = true, "
				+ "registered_ts = now()";

		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setString(1, m.id);
			pstmt.setString(2, m.name);
			pstmt.setString(3, m.version);
			pstmt.setString(4, m.home);
			pstmt.setString(5, new Gson().toJson(cleanGroups(m.groups)));
			pstmt.executeUpdate();
		}
	}

	/*
	 * Record that a module has stopped, so it is no longer offered
	 */
	public void stopped(Connection sd, String id) throws SQLException {
		String sql = "update module set running = false where id = ?";
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setString(1, id);
			pstmt.executeUpdate();
		}
	}

	/*
	 * Every registered module, running or not, in menu order
	 */
	public ArrayList<ExternalModule> getAll(Connection sd) throws SQLException {

		ArrayList<ExternalModule> modules = new ArrayList<> ();
		Gson gson = new Gson();

		String sql = "select id, name, version, home, groups, orgs, running from module order by name asc";
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				ExternalModule m = new ExternalModule();
				m.id = rs.getString("id");
				m.name = rs.getString("name");
				m.version = rs.getString("version");
				m.home = rs.getString("home");
				String groups = rs.getString("groups");
				m.groups = cleanGroups(groups == null ? null : gson.fromJson(groups, GROUP_LIST));
				m.groupIds = SmapModules.groupIds(m.groups);
				String orgs = rs.getString("orgs");
				m.orgs = orgs == null ? null : gson.fromJson(orgs, ORG_LIST);
				m.running = rs.getBoolean("running");
				modules.add(m);
			}
		}
		return modules;
	}

	/*
	 * The registered modules an organisation can use
	 */
	public ArrayList<ExternalModule> getForOrg(Connection sd, int oId) throws SQLException {
		ArrayList<ExternalModule> modules = new ArrayList<> ();
		for(ExternalModule m : getAll(sd)) {
			if(inOrg(m, oId)) {
				modules.add(m);
			}
		}
		return modules;
	}

	/*
	 * A registered module, null if there is none with this id
	 */
	public ExternalModule get(Connection sd, String id) throws SQLException {
		for(ExternalModule m : getAll(sd)) {
			if(m.id.equals(id)) {
				return m;
			}
		}
		return null;
	}

	/*
	 * The running modules a user can open and has not had hidden from them, for the Modules menu
	 */
	public ArrayList<ExternalModule> getModules(Connection sd, UserContext user) throws SQLException {

		List<String> hidden = SmapModules.parse(getHiddenModules(sd, user.ident));

		ArrayList<ExternalModule> modules = new ArrayList<> ();
		for(ExternalModule m : getForOrg(sd, user.oId)) {
			if(m.running && isAllowed(m, user) && !hidden.contains(m.id)) {
				m.url = "/module/" + m.id + "/" + m.home;
				modules.add(m);
			}
		}
		return modules;
	}

	/*
	 * True if the user's security groups and current organisation give access to the module.  For a module's own services
	 */
	public boolean isAllowed(Connection sd, String id, UserContext user) throws SQLException {
		ExternalModule m = get(sd, id);
		return m != null && isAllowed(m, user);
	}

	private boolean isAllowed(ExternalModule m, UserContext user) {
		return user.inAnyGroup(m.groups) && inOrg(m, user.oId);
	}

	private boolean inOrg(ExternalModule m, int oId) {
		return m.orgs == null || m.orgs.isEmpty() || m.orgs.contains(oId);
	}

	/*
	 * Set the organisations that can use a module.  Empty or null for all organisations
	 */
	public void setOrgs(Connection sd, String id, List<Integer> orgs) throws SQLException, ApplicationException {
		ArrayList<Integer> clean = new ArrayList<> ();
		if(orgs != null) {
			String sqlOrg = "select count(*) from organisation where id = ?";
			try (PreparedStatement pstmt = sd.prepareStatement(sqlOrg)) {
				for(Integer o : orgs) {
					if(o == null || clean.contains(o)) {
						continue;
					}
					pstmt.setInt(1, o);
					ResultSet rs = pstmt.executeQuery();
					if(!rs.next() || rs.getInt(1) == 0) {
						throw new ApplicationException("Unknown organisation");
					}
					clean.add(o);
				}
			}
		}
		String sql = "update module set orgs = ? where id = ?";
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setString(1, clean.isEmpty() ? null : new Gson().toJson(clean));
			pstmt.setString(2, id);
			if(pstmt.executeUpdate() == 0) {
				throw new ApplicationException("Unknown module");
			}
		}
	}

	/*
	 * Set the security groups that can open a module.  Server Owner is always included
	 */
	public void setGroups(Connection sd, String id, List<String> groups) throws SQLException, ApplicationException {
		if(groups != null) {
			for(String g : groups) {
				if(Authorise.getGroupId(g) < 0) {
					throw new ApplicationException("Unknown security group");
				}
			}
		}
		String sql = "update module set groups = ? where id = ?";
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setString(1, new Gson().toJson(cleanGroups(groups)));
			pstmt.setString(2, id);
			if(pstmt.executeUpdate() == 0) {
				throw new ApplicationException("Unknown module");
			}
		}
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

	/*
	 * Known groups only, no repeats, Server Owner always first
	 */
	private ArrayList<String> cleanGroups(List<String> groups) {
		ArrayList<String> out = new ArrayList<> ();
		out.add(Authorise.OWNER);
		if(groups != null) {
			for(String g : groups) {
				if(g != null && Authorise.getGroupId(g) > 0 && !out.contains(g)) {
					out.add(g);
				}
			}
		}
		return out;
	}

	private String getHiddenModules(Connection sd, String ident) throws SQLException {
		String hidden = null;
		String sql = "select hidden_modules from users where ident = ?";
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setString(1, ident);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				hidden = rs.getString(1);
			}
		}
		return hidden;
	}

	private void checkId(String id) throws ApplicationException {
		if(id == null || !ID_PATTERN.matcher(id).matches()) {
			throw new ApplicationException("Module id must be lower case letters, digits and underscore, starting with a letter");
		}
	}
}
