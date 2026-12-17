package org.smap.sdal.managers;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.ResourceBundle;
import java.util.logging.Level;
import java.util.logging.Logger;

import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.model.CMS;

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
 * References from case links.  When a bundle's case setting linkedReferences is on, the people a case of that
 * bundle is assigned to get a reference (read only access) to each case it is linked to as related, parent or
 * child, whichever way round the link was made.  Duplicate links give nothing.
 *
 * These references are record_user rows with access 'reference' and source 'link'.  They are worked out again
 * from the links and owners whenever either changes, so they are taken away when the case is reassigned or
 * closed, the link is removed or the setting is turned off.  References added any other way are never touched,
 * and an owner of a case is never also given a reference to it.
 *
 * A reference is only given to somebody who could open the linked case anyway: a member of a project holding a
 * survey of its bundle, and allowed to see its record by the survey's roles and row filters.  Only one step is
 * followed, the links of a linked case are not.
 */
public class LinkReferenceManager {

	private static Logger log = Logger.getLogger(LinkReferenceManager.class.getName());

	public static final String SOURCE_LINK = "link";

	private ResourceBundle localisation;

	// Case settings by bundle, read once per change
	private HashMap<String, Boolean> enabled = new HashMap<> ();

	public LinkReferenceManager(ResourceBundle l) {
		localisation = l != null ? l : ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources");
	}

	/*
	 * A case, by its bundle, main results table and thread
	 */
	public static class CaseRef {
		String group;
		String table;
		String thread;
		String survey;		// The survey the case is opened with, if known
		public CaseRef(String group, String table, String thread, String survey) {
			this.group = group;
			this.table = table;
			this.thread = thread;
			this.survey = survey;
		}
		String id() { return group + "|" + thread; }
	}

	/*
	 * The owners of a case changed: bring its references, and those of the cases linked to it, up to date
	 */
	public void syncAround(Connection sd, Connection cResults, String group, String table, String thread,
			String user) throws Exception {
		if(group == null || table == null || thread == null) {
			return;
		}
		CaseRef self = new CaseRef(group, table, thread, null);
		LinkedHashMap<String, CaseRef> cases = new LinkedHashMap<> ();
		cases.put(self.id(), self);
		for(Link l : links(sd, self)) {
			cases.putIfAbsent(l.other.id(), l.other);
		}
		for(CaseRef c : cases.values()) {
			syncCase(sd, cResults, c, user);
		}
	}

	/*
	 * Bring the link references of one case up to date
	 */
	public void syncCase(Connection sd, Connection cResults, CaseRef c, String user) throws Exception {

		// Who should have a reference, and the survey of the linked case that gives it to them
		LinkedHashMap<String, String> wanted = new LinkedHashMap<> ();
		for(Link l : links(sd, c)) {
			if(!isEnabled(sd, l.other.group)) {
				continue;
			}
			for(String owner : owners(sd, l.other)) {
				wanted.putIfAbsent(owner, l.other.survey != null ? l.other.survey : l.other.group);
			}
		}
		List<String> owners = owners(sd, c);
		for(String o : owners) {
			wanted.remove(o);
		}

		List<String> have = linkReferences(sd, c);
		String instanceId = null;
		String caseSurvey = null;

		// Take away those no longer wanted
		List<String> gone = new ArrayList<> ();
		for(String u : have) {
			if(!wanted.containsKey(u)) {
				gone.add(u);
			}
		}
		if(!gone.isEmpty()) {
			try (PreparedStatement pstmt = sd.prepareStatement("delete from record_user "
					+ "where group_survey_ident = ? and thread = ? and assignee_ident = ? "
					+ "and access = 'reference' and source = ?")) {
				for(String u : gone) {
					pstmt.setString(1, c.group);
					pstmt.setString(2, c.thread);
					pstmt.setString(3, u);
					pstmt.setString(4, SOURCE_LINK);
					if(pstmt.executeUpdate() > 0) {
						if(instanceId == null) {
							instanceId = currentInstance(cResults, c.table, c.thread);
						}
						event(sd, cResults, c, instanceId, user, localisation.getString("c_unref_link").replace("%s1", u));
					}
				}
			}
		}

		// Give the rest, if they may open the case
		List<String> added = new ArrayList<> ();
		for(Map.Entry<String, String> e : wanted.entrySet()) {
			if(!have.contains(e.getKey())) {
				added.add(e.getKey());
			}
		}
		if(added.isEmpty()) {
			return;
		}
		if(instanceId == null) {
			instanceId = currentInstance(cResults, c.table, c.thread);
		}
		if(instanceId == null) {
			return;		// Deleted, or not there
		}
		caseSurvey = c.survey != null ? c.survey : currentCaseSurvey(cResults, c.table, c.thread, c.group);
		RoleManager rm = new RoleManager(localisation);
		try (PreparedStatement pstmt = sd.prepareStatement("insert into record_user "
				+ "(assignee, assignee_ident, group_survey_ident, survey_ident, thread, access, read_only, created_by, "
				+ "source, via_link) "
				+ "values ((select id from users where ident = ?), ?, ?, ?, ?, 'reference', true, ?, ?, ?) "
				+ "on conflict (assignee_ident, group_survey_ident, thread) do nothing")) {
			for(String u : added) {
				if(!inProject(sd, c.group, u)
						|| !rm.canAccessRecord(sd, cResults, c.group, c.table, instanceId, u, "UTC")) {
					log.info("Link reference: " + u + " is not permitted to open case " + c.thread + " in " + c.group);
					continue;
				}
				pstmt.setString(1, u);
				pstmt.setString(2, u);
				pstmt.setString(3, c.group);
				pstmt.setString(4, caseSurvey);
				pstmt.setString(5, c.thread);
				pstmt.setString(6, user);
				pstmt.setString(7, SOURCE_LINK);
				pstmt.setString(8, wanted.get(u));
				if(pstmt.executeUpdate() > 0) {
					String name = GeneralUtilityMethods.getSurveyNameFromIdent(sd, wanted.get(u));
					event(sd, cResults, c, instanceId, user, localisation.getString("c_ref_link")
							.replace("%s1", u).replace("%s2", name == null ? "" : name));
				}
			}
		}
	}

	/*
	 * The setting was turned on or off for a bundle: every case linked to one of its cases
	 */
	public void syncBundle(Connection sd, Connection cResults, String group, String user) throws Exception {
		LinkedHashMap<String, CaseRef> cases = new LinkedHashMap<> ();
		try (PreparedStatement pstmt = sd.prepareStatement("select a_group, a_table, a_thread, a_survey, "
				+ "b_group, b_table, b_thread, b_survey from case_link "
				+ "where removed_at is null and link_type != ? and (a_group = ? or b_group = ?)")) {
			pstmt.setString(1, CaseLinkManager.DUPLICATE);
			pstmt.setString(2, group);
			pstmt.setString(3, group);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				CaseRef a = new CaseRef(rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4));
				CaseRef b = new CaseRef(rs.getString(5), rs.getString(6), rs.getString(7), rs.getString(8));
				cases.putIfAbsent(a.id(), a);
				cases.putIfAbsent(b.id(), b);
			}
		}
		// References that came from links which have since gone, or from cases no longer in a table
		try (PreparedStatement pstmt = sd.prepareStatement("select distinct ru.group_survey_ident, ru.thread "
				+ "from record_user ru, survey s "
				+ "where ru.source = ? and ru.access = 'reference' and s.ident = ru.via_link and s.group_survey_ident = ?")) {
			pstmt.setString(1, SOURCE_LINK);
			pstmt.setString(2, group);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				String g = rs.getString(1);
				String table = GeneralUtilityMethods.getMainResultsTableSurveyIdent(sd, cResults, g);
				CaseRef c = new CaseRef(g, table, rs.getString(2), null);
				cases.putIfAbsent(c.id(), c);
			}
		}
		for(CaseRef c : cases.values()) {
			if(c.table == null) {
				// No results table: nothing to open, so nothing to refer to
				try (PreparedStatement pstmt = sd.prepareStatement("delete from record_user "
						+ "where group_survey_ident = ? and thread = ? and access = 'reference' and source = ?")) {
					pstmt.setString(1, c.group);
					pstmt.setString(2, c.thread);
					pstmt.setString(3, SOURCE_LINK);
					pstmt.executeUpdate();
				}
				continue;
			}
			syncCase(sd, cResults, c, user);
		}
	}

	/*
	 * The same, catching errors, for callers where a failure must not stop the change that caused it
	 */
	public void syncQuietly(Connection sd, Connection cResults, CaseRef[] cases, String user) {
		for(CaseRef c : cases) {
			try {
				syncAround(sd, cResults, c.group, c.table, c.thread, user);
			} catch (Exception e) {
				log.log(Level.SEVERE, "Link references", e);
			}
		}
	}

	private class Link {
		CaseRef other;
	}

	/*
	 * The cases linked to a case, other than as duplicates
	 */
	private List<Link> links(Connection sd, CaseRef c) throws SQLException {
		List<Link> out = new ArrayList<> ();
		try (PreparedStatement pstmt = sd.prepareStatement("select a_group, a_table, a_thread, a_survey, "
				+ "b_group, b_table, b_thread, b_survey from case_link "
				+ "where removed_at is null and link_type != ? "
				+ "and ((a_group = ? and a_thread = ?) or (b_group = ? and b_thread = ?))")) {
			pstmt.setString(1, CaseLinkManager.DUPLICATE);
			pstmt.setString(2, c.group);
			pstmt.setString(3, c.thread);
			pstmt.setString(4, c.group);
			pstmt.setString(5, c.thread);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				boolean meIsA = c.group.equals(rs.getString(1)) && c.thread.equals(rs.getString(3));
				Link l = new Link();
				l.other = meIsA
						? new CaseRef(rs.getString(5), rs.getString(6), rs.getString(7), rs.getString(8))
						: new CaseRef(rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4));
				out.add(l);
			}
		}
		return out;
	}

	private boolean isEnabled(Connection sd, String group) throws SQLException {
		Boolean on = enabled.get(group);
		if(on == null) {
			CMS cms = new CaseManager(localisation).getCaseManagementSettings(sd, group);
			on = cms != null && cms.settings != null && cms.settings.allowsLinkedReferences();
			enabled.put(group, on);
		}
		return on;
	}

	private List<String> owners(Connection sd, CaseRef c) throws SQLException {
		List<String> out = new ArrayList<> ();
		try (PreparedStatement pstmt = sd.prepareStatement("select assignee_ident from record_user "
				+ "where group_survey_ident = ? and thread = ? and access = 'owner' order by assignee_ident")) {
			pstmt.setString(1, c.group);
			pstmt.setString(2, c.thread);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				out.add(rs.getString(1));
			}
		}
		return out;
	}

	private List<String> linkReferences(Connection sd, CaseRef c) throws SQLException {
		List<String> out = new ArrayList<> ();
		try (PreparedStatement pstmt = sd.prepareStatement("select assignee_ident from record_user "
				+ "where group_survey_ident = ? and thread = ? and access = 'reference' and source = ?")) {
			pstmt.setString(1, c.group);
			pstmt.setString(2, c.thread);
			pstmt.setString(3, SOURCE_LINK);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				out.add(rs.getString(1));
			}
		}
		return out;
	}

	/*
	 * Whether a user is a member of a project holding a survey of the bundle
	 */
	private boolean inProject(Connection sd, String group, String user) throws Exception {
		try (PreparedStatement pstmt = sd.prepareStatement("select count(*) from survey s "
				+ "join user_project up on up.p_id = s.p_id "
				+ "join users u on u.id = up.u_id "
				+ "where s.group_survey_ident = ? and u.ident = ? and not s.deleted")) {
			pstmt.setString(1, group);
			pstmt.setString(2, user);
			ResultSet rs = pstmt.executeQuery();
			return rs.next() && rs.getInt(1) > 0;
		}
	}

	private String currentInstance(Connection cResults, String table, String thread) throws SQLException {
		if(table == null || !GeneralUtilityMethods.tableExists(cResults, table)) {
			return null;
		}
		try (PreparedStatement pstmt = cResults.prepareStatement("select instanceid from " + table
				+ " where _thread = ? and not _bad order by prikey desc limit 1")) {
			pstmt.setString(1, thread);
			ResultSet rs = pstmt.executeQuery();
			return rs.next() ? rs.getString(1) : null;
		}
	}

	private String currentCaseSurvey(Connection cResults, String table, String thread, String group) throws SQLException {
		if(GeneralUtilityMethods.hasColumn(cResults, table, "_case_survey")) {
			try (PreparedStatement pstmt = cResults.prepareStatement("select _case_survey from " + table
					+ " where _thread = ? and not _bad limit 1")) {
				pstmt.setString(1, thread);
				ResultSet rs = pstmt.executeQuery();
				if(rs.next() && rs.getString(1) != null) {
					return rs.getString(1);
				}
			}
		}
		return group;
	}

	private void event(Connection sd, Connection cResults, CaseRef c, String instanceId, String user, String details) {
		if(instanceId == null) {
			return;
		}
		try {
			new RecordEventManager().writeEvent(sd, cResults, RecordEventManager.ASSIGNED, "success", user,
					c.table, instanceId, null, null, null, null, details, 0, null, 0, 0);
		} catch (Exception e) {
			log.log(Level.SEVERE, "Link reference event", e);
		}
	}
}
