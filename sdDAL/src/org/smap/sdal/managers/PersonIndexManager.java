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

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.text.Normalizer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.ResourceBundle;
import java.util.logging.Level;
import java.util.logging.Logger;

import org.smap.sdal.Utilities.ApplicationException;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.model.CMS;
import org.smap.sdal.model.Person;
import org.smap.sdal.model.PersonMention;
import org.smap.sdal.model.PersonRole;
import org.smap.sdal.model.PersonSearchResult;
import org.smap.sdal.model.PersonSuggestion;

/*
 * The people mentioned in cases
 *
 * A bundle's person roles say which questions of which form hold a person: a complainant in the main form, the
 * suspects in a repeat.  After each submission the case's mentions are read from those questions, normalised and
 * kept in person_mention, one row per role per repeat row.  A mention keeps its identity, and so the person it
 * belongs to, as the case is updated.  Existing records are indexed in the background when a bundle's roles are
 * set or changed.
 *
 * Mentions with the same person_id are one person.  The same id number or phone joins two people automatically,
 * unless the value is shared by so many names that it cannot identify anybody.  A similar name, helped by the same
 * date of birth or email, is suggested for somebody to confirm or reject.  A rejected pair is never suggested or
 * joined again.
 *
 * Only questions flagged as personal data can be used, and the index is deleted with the records it was read
 * from: redaction, disposal, erasing results and deleting the organisation.  It is not the contacts of the
 * campaign module, the people table, although a person's email can be one of them.
 */
public class PersonIndexManager {

	private static Logger log = Logger.getLogger(PersonIndexManager.class.getName());

	public static final String SUGGESTED = "suggested";
	public static final String CONFIRMED = "confirmed";
	public static final String REJECTED = "rejected";

	public static final int MAX_SHARED = 10;		// Names using one id or phone before it no longer joins people
	private static final int SUGGEST_LIMIT = 5;		// Suggestions for one new mention
	private static final int BATCH = 500;			// Cases indexed in one go by a background build
	private static final int MAX_ROLES = 20;
	private static final float NAME_SIMILARITY = 0.6f;	// Names any less similar are not considered
	private static final float SUGGEST_SCORE = 0.8f;
	private static final int SEARCH_PEOPLE = 50;
	private static final int LOCK = 72619045;		// One background build at a time

	private static final HashSet<String> NOT_NAMES = new HashSet<>(java.util.Arrays.asList(
			"unknown", "not known", "n a", "na", "none", "nil", "anonymous", "anon", "no name", "redacted", "test",
			"not given", "not stated", "unnamed"));

	private ResourceBundle localisation;

	public PersonIndexManager(ResourceBundle l) {
		localisation = l != null ? l : ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources");
	}

	/*
	 * A mention as stored
	 */
	private static class Mention {
		int id;
		int personId;
		String sIdent;
		String mainTable;
		String thread;
		String table;
		String roleKey;
		String rowKey;
		String role;
		String name;
		String nameNorm;
		String dob;
		String phone;
		String idNumber;
		String email;

		String key() {
			return table + "|" + roleKey + "|" + rowKey;
		}

		boolean sameIdentity(Mention o) {
			return eq(nameNorm, o.nameNorm) && eq(dob, o.dob) && eq(phone, o.phone) && eq(idNumber, o.idNumber)
					&& eq(email, o.email);
		}

		boolean hasIdentity() {
			return nameNorm != null || phone != null || idNumber != null || email != null;
		}
	}

	/*
	 * A case's current record
	 */
	private static class Rec {
		String instanceid;
		int prikey;
		boolean deleted;
		String key;
		boolean closed;
		int sId;			// The form the case was started with, 0 if not known
	}

	/*
	 * --------------------------------------------------------------------------------------------------------
	 * Roles
	 * --------------------------------------------------------------------------------------------------------
	 */

	/*
	 * Each role must name a form of the bundle, something to identify the person by, and only questions of that
	 * form flagged as personal data
	 */
	public void checkRoles(Connection sd, String group, List<PersonRole> roles) throws SQLException, ApplicationException {
		if(roles == null) {
			return;
		}
		if(roles.size() > MAX_ROLES) {
			throw new ApplicationException(localisation.getString("pi_max_roles").replace("%s1", String.valueOf(MAX_ROLES)));
		}
		HashSet<String> keys = new HashSet<>();
		for(PersonRole r : roles) {
			r.name = r.name == null || r.name.trim().isEmpty() ? null : r.name.trim();
			r.roleQuestion = r.roleQuestion == null || r.roleQuestion.trim().isEmpty() ? null : r.roleQuestion.trim();
			r.form = r.form == null || r.form.trim().isEmpty() ? "main" : r.form.trim();
			if(r.name != null && r.name.length() > 100) {
				r.name = r.name.substring(0, 100);
			}
			if(r.name == null && r.roleQuestion == null) {
				throw new ApplicationException(localisation.getString("pi_role_name"));
			}
			if(formPath(sd, group, r.form) == null) {
				throw new ApplicationException(localisation.getString("pi_no_form")
						.replace("%s1", GeneralUtilityMethods.getSafeText(r.form, true)));
			}
			boolean identifies = false;
			if(r.nameQuestions != null) {
				r.nameQuestions.removeIf(n -> n == null || n.trim().isEmpty());
				identifies = !r.nameQuestions.isEmpty();
			}
			identifies = identifies || notEmpty(r.phoneQuestion) || notEmpty(r.idQuestion) || notEmpty(r.emailQuestion);
			if(!identifies) {
				throw new ApplicationException(localisation.getString("pi_identify")
						.replace("%s1", GeneralUtilityMethods.getSafeText(label(r), true)));
			}
			for(String col : r.columns()) {
				if(!GeneralUtilityMethods.isValidQuestionName(col) || !isPiiQuestion(sd, group, r.form, col)) {
					throw new ApplicationException(localisation.getString("pi_not_pii")
							.replace("%s1", GeneralUtilityMethods.getSafeText(col, true)));
				}
			}
			if(r.roleQuestion != null && (!GeneralUtilityMethods.isValidQuestionName(r.roleQuestion)
					|| !isQuestion(sd, group, r.form, r.roleQuestion))) {
				throw new ApplicationException(localisation.getString("pi_no_q")
						.replace("%s1", GeneralUtilityMethods.getSafeText(r.roleQuestion, true)));
			}
			if(!keys.add(r.key())) {
				throw new ApplicationException(localisation.getString("pi_dup_role")
						.replace("%s1", GeneralUtilityMethods.getSafeText(label(r), true)));
			}
		}
	}

	/*
	 * The roles of a bundle were saved: index its existing records again, or remove its index when it has none
	 */
	public void rolesChanged(Connection sd, String group, List<PersonRole> roles) throws SQLException {
		int oId = GeneralUtilityMethods.getOrganisationIdForGroupSurveyIdent(sd, group);
		if(roles == null || roles.isEmpty()) {
			try (PreparedStatement pstmt = sd.prepareStatement("delete from person_mention where group_survey_ident = ?")) {
				pstmt.setString(1, group);
				pstmt.executeUpdate();
			}
			try (PreparedStatement pstmt = sd.prepareStatement("delete from person_index_job where group_survey_ident = ?")) {
				pstmt.setString(1, group);
				pstmt.executeUpdate();
			}
			return;
		}
		try (PreparedStatement pstmt = sd.prepareStatement("insert into person_index_job "
				+ "(group_survey_ident, o_id, requested_at, last_prikey, done_cases, total_cases, finished_at) "
				+ "values (?, ?, clock_timestamp(), 0, 0, 0, null) "
				+ "on conflict (group_survey_ident) do update set requested_at = clock_timestamp(), last_prikey = 0, "
				+ "done_cases = 0, total_cases = 0, finished_at = null")) {
			pstmt.setString(1, group);
			pstmt.setInt(2, oId);
			pstmt.executeUpdate();
		}
	}

	/*
	 * The forms of a bundle and their questions, for the roles editor: form name, then each question's column name,
	 * label name, type and whether it is personal data.  A question in several surveys of the bundle is listed once.
	 */
	public ArrayList<HashMap<String, Object>> getQuestions(Connection sd, String group) throws SQLException {
		LinkedHashMap<String, HashMap<String, Object>> forms = new LinkedHashMap<>();
		try (PreparedStatement pstmt = sd.prepareStatement("select case when f.parentform = 0 then 'main' else f.name end, "
				+ "q.column_name, q.qname, q.qtype, bool_or(q.pii is not null and q.pii != '') "
				+ "from question q join form f on f.f_id = q.f_id join survey s on s.s_id = f.s_id "
				+ "where s.group_survey_ident = ? and not s.deleted and not q.soft_deleted "
				+ "and q.qtype not in ('begin repeat', 'begin group', 'end group', 'note', 'calculate_server') "
				+ "and q.column_name is not null and q.column_name not like '\\_%' "
				+ "group by 1, 2, 3, 4 order by 1, min(q.seq)")) {
			pstmt.setString(1, group);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				String form = rs.getString(1);
				HashMap<String, Object> f = forms.computeIfAbsent(form, k -> {
					HashMap<String, Object> h = new HashMap<>();
					h.put("form", k);
					h.put("questions", new ArrayList<HashMap<String, Object>>());
					return h;
				});
				HashMap<String, Object> q = new HashMap<>();
				q.put("column", rs.getString(2));
				q.put("name", rs.getString(3));
				q.put("type", rs.getString(4));
				q.put("pii", rs.getBoolean(5));
				@SuppressWarnings("unchecked")
				ArrayList<HashMap<String, Object>> qs = (ArrayList<HashMap<String, Object>>) f.get("questions");
				boolean dup = false;
				for(HashMap<String, Object> e : qs) {
					if(e.get("column").equals(q.get("column"))) {
						dup = true;
						if((boolean) q.get("pii")) {
							e.put("pii", true);
						}
					}
				}
				if(!dup) {
					qs.add(q);
				}
			}
		}
		return new ArrayList<>(forms.values());
	}

	/*
	 * How far the index of a bundle's existing records has got
	 */
	public HashMap<String, Object> getStatus(Connection sd, String group) throws SQLException {
		HashMap<String, Object> status = new HashMap<>();
		try (PreparedStatement pstmt = sd.prepareStatement("select done_cases, total_cases, finished_at is not null "
				+ "from person_index_job where group_survey_ident = ?")) {
			pstmt.setString(1, group);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				status.put("done", rs.getInt(1));
				status.put("total", rs.getInt(2));
				status.put("finished", rs.getBoolean(3));
			}
		}
		try (PreparedStatement pstmt = sd.prepareStatement("select count(*), count(distinct person_id) "
				+ "from person_mention where group_survey_ident = ?")) {
			pstmt.setString(1, group);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				status.put("mentions", rs.getInt(1));
				status.put("people", rs.getInt(2));
			}
		}
		return status;
	}

	/*
	 * --------------------------------------------------------------------------------------------------------
	 * Indexing
	 * --------------------------------------------------------------------------------------------------------
	 */

	/*
	 * Index the case a submission made or changed
	 */
	public void indexSubmission(Connection sd, Connection cResults, String sIdent, String thread, String instanceId) {
		try {
			if(sIdent == null) {
				return;
			}
			String group = GeneralUtilityMethods.getGroupSurveyIdent(sd, GeneralUtilityMethods.getSurveyId(sd, sIdent));
			List<PersonRole> roles = getRoles(sd, group);
			if(roles != null && !roles.isEmpty()) {
				if(thread == null && instanceId != null) {
					String mainTable = GeneralUtilityMethods.getMainResultsTableSurveyIdent(sd, cResults, group);
					thread = mainTable == null ? null : GeneralUtilityMethods.getThread(cResults, mainTable, instanceId);
				}
				if(thread == null) {
					return;
				}
				indexCase(sd, cResults, group, sIdent, roles, thread);
			}
		} catch (Exception e) {
			log.log(Level.SEVERE, "Person index of " + thread, e);
		}
	}

	/*
	 * The mentions of one case, read again from its current record.  Mentions that are still there keep their
	 * id and person, those that are gone are removed.
	 */
	private void indexCase(Connection sd, Connection cResults, String group, String sIdent, List<PersonRole> roles,
			String thread) throws Exception {

		String mainTable = GeneralUtilityMethods.getMainResultsTableSurveyIdent(sd, cResults, group);
		if(mainTable == null || !GeneralUtilityMethods.hasColumn(cResults, mainTable, "_thread")) {
			return;
		}
		int oId = GeneralUtilityMethods.getOrganisationIdForGroupSurveyIdent(sd, group);

		// The case's current record
		int mainPrikey = 0;
		try (PreparedStatement pstmt = cResults.prepareStatement("select prikey from " + mainTable
				+ " where _thread = ? and not _bad order by prikey desc limit 1")) {
			pstmt.setString(1, thread);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				mainPrikey = rs.getInt(1);
			}
		}

		// What is there now
		LinkedHashMap<String, Mention> found = new LinkedHashMap<>();
		if(mainPrikey > 0) {
			for(PersonRole role : roles) {
				readRole(sd, cResults, group, mainTable, mainPrikey, role, found);
			}
		}

		// What was there before
		HashMap<String, Mention> existing = new HashMap<>();
		try (PreparedStatement pstmt = sd.prepareStatement(SELECT_MENTION + "where main_table = ? and thread = ?")) {
			pstmt.setString(1, mainTable);
			pstmt.setString(2, thread);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				Mention m = readMention(rs);
				existing.put(m.key(), m);
			}
		}

		for(Mention m : found.values()) {
			m.sIdent = sIdent;
			m.mainTable = mainTable;
			m.thread = thread;
			Mention old = existing.remove(m.key());
			if(old != null) {
				m.id = old.id;
				m.personId = old.personId;
				update(sd, m);
				if(!m.sameIdentity(old)) {
					match(sd, oId, m);
				}
			} else {
				m.personId = nextPerson(sd);
				insert(sd, oId, group, m);
				match(sd, oId, m);
			}
		}

		// Gone from the record
		if(!existing.isEmpty()) {
			ArrayList<Integer> ids = new ArrayList<>();
			for(Mention m : existing.values()) {
				ids.add(m.id);
			}
			try (PreparedStatement pstmt = sd.prepareStatement("delete from person_mention where id = any(?)")) {
				pstmt.setArray(1, sd.createArrayOf("integer", ids.toArray()));
				pstmt.executeUpdate();
			}
		}
	}

	/*
	 * The mentions a role finds in one record: one for the main form, one for each row of a repeat
	 */
	private void readRole(Connection sd, Connection cResults, String group, String mainTable, int mainPrikey,
			PersonRole role, LinkedHashMap<String, Mention> found) throws SQLException {

		List<String> path = formPath(sd, group, role.form);
		if(path == null) {
			return;
		}
		String table = path.get(path.size() - 1);
		if(!GeneralUtilityMethods.tableExists(cResults, table)) {
			return;
		}
		boolean main = path.size() == 1;

		// Columns that exist, others are read as null
		String alias = "t" + (path.size() - 1);
		ArrayList<String> names = new ArrayList<>();
		if(role.nameQuestions != null) {
			for(String n : role.nameQuestions) {
				names.add(col(cResults, table, alias, n));
			}
		}
		String nameExpr = names.isEmpty() ? "null" : "concat_ws(' ', " + String.join(", ", names) + ")";
		boolean hasRowId = !main && GeneralUtilityMethods.hasColumn(cResults, table, "_row_id");

		StringBuilder sql = new StringBuilder("select t").append(path.size() - 1).append(".prikey, ")
				.append(hasRowId ? "t" + (path.size() - 1) + "._row_id" : "null").append(" as row_id, ")
				.append(role.roleQuestion == null ? "null" : col(cResults, table, alias, role.roleQuestion)).append(" as role, ")
				.append(nameExpr).append(" as name, ")
				.append(col(cResults, table, alias, role.dobQuestion)).append(" as dob, ")
				.append(col(cResults, table, alias, role.phoneQuestion)).append(" as phone, ")
				.append(col(cResults, table, alias, role.idQuestion)).append(" as idn, ")
				.append(col(cResults, table, alias, role.emailQuestion)).append(" as email ")
				.append("from ").append(path.get(0)).append(" t0 ");
		for(int i = 1; i < path.size(); i++) {
			sql.append("join ").append(path.get(i)).append(" t").append(i).append(" on t").append(i)
					.append(".parkey = t").append(i - 1).append(".prikey ");
		}
		sql.append("where t0.prikey = ? ");
		sql.append("order by t").append(path.size() - 1).append(".prikey");

		String q = sql.toString();
		try (PreparedStatement pstmt = cResults.prepareStatement(q)) {
			pstmt.setInt(1, mainPrikey);
			ResultSet rs = pstmt.executeQuery();
			int n = 0;
			while(rs.next()) {
				n++;
				Mention m = new Mention();
				m.table = table;
				m.roleKey = role.key();
				String rowId = rs.getString("row_id");
				m.rowKey = main ? "main" : (rowId != null && !rowId.isEmpty() ? rowId : "n" + n);
				m.role = role.name != null ? role.name : clean(rs.getString("role"));
				if(m.role == null) {
					m.role = "";
				}
				m.name = clean(rs.getString("name"));
				m.nameNorm = normName(m.name);
				if(m.nameNorm == null) {
					m.name = null;
				}
				m.dob = normDob(rs.getString("dob"));
				m.phone = normPhone(rs.getString("phone"));
				m.idNumber = normId(rs.getString("idn"));
				m.email = normEmail(rs.getString("email"));
				if(m.hasIdentity()) {
					found.put(m.key(), m);
				}
			}
		}
	}

	/*
	 * A question's column in the role's table, qualified with its alias, or null when the table does not have it
	 */
	private String col(Connection cResults, String table, String alias, String column) throws SQLException {
		if(column == null || column.trim().isEmpty() || !GeneralUtilityMethods.isValidQuestionName(column.trim())
				|| !GeneralUtilityMethods.hasColumn(cResults, table, column.trim())) {
			return "null";
		}
		return alias + ".\"" + column.trim() + "\"::text";
	}

	/*
	 * The tables from the main form down to the named form
	 */
	private List<String> formPath(Connection sd, String group, String formName) throws SQLException {
		int fId = 0;
		int parent = 0;
		String table = null;
		try (PreparedStatement pstmt = sd.prepareStatement("select f.f_id, f.parentform, f.table_name "
				+ "from form f join survey s on s.s_id = f.s_id "
				+ "where s.group_survey_ident = ? and not s.deleted "
				+ "and (f.name = ? or (? = 'main' and f.parentform = 0)) "
				+ "order by s.s_id limit 1")) {
			pstmt.setString(1, group);
			pstmt.setString(2, formName);
			pstmt.setString(3, formName);
			ResultSet rs = pstmt.executeQuery();
			if(!rs.next()) {
				return null;
			}
			fId = rs.getInt(1);
			parent = rs.getInt(2);
			table = rs.getString(3);
		}
		ArrayList<String> path = new ArrayList<>();
		path.add(0, table);
		int guard = 0;
		try (PreparedStatement pstmt = sd.prepareStatement("select parentform, table_name from form where f_id = ?")) {
			while(parent > 0 && guard++ < 20) {
				pstmt.setInt(1, parent);
				ResultSet rs = pstmt.executeQuery();
				if(!rs.next()) {
					return null;
				}
				parent = rs.getInt(1);
				path.add(0, rs.getString(2));
			}
		}
		for(String t : path) {
			if(t == null || !t.matches("[a-z0-9_]+")) {
				return null;
			}
		}
		return fId > 0 ? path : null;
	}

	/*
	 * --------------------------------------------------------------------------------------------------------
	 * Matching
	 * --------------------------------------------------------------------------------------------------------
	 */

	/*
	 * Join the mention's person to others with the same id or phone, then suggest people with a similar name
	 */
	private void match(Connection sd, int oId, Mention m) throws SQLException {
		for(String[] k : new String[][] {{"id_norm", m.idNumber}, {"phone_norm", m.phone}}) {
			if(k[1] == null) {
				continue;
			}
			if(isShared(sd, oId, k[0], k[1])) {
				continue;
			}
			ArrayList<Integer> others = new ArrayList<>();
			try (PreparedStatement pstmt = sd.prepareStatement("select distinct person_id from person_mention "
					+ "where o_id = ? and " + k[0] + " = ? and person_id <> ?")) {
				pstmt.setInt(1, oId);
				pstmt.setString(2, k[1]);
				pstmt.setInt(3, m.personId);
				ResultSet rs = pstmt.executeQuery();
				while(rs.next()) {
					others.add(rs.getInt(1));
				}
			}
			for(int other : others) {
				if(!pairExists(sd, m.personId, other, REJECTED)) {
					m.personId = merge(sd, m.personId, other);
				}
			}
		}
		suggest(sd, oId, m);
	}

	/*
	 * A value used by more than MAX_SHARED different names, such as an office phone, does not identify anybody
	 */
	private boolean isShared(Connection sd, int oId, String column, String value) throws SQLException {
		try (PreparedStatement pstmt = sd.prepareStatement("select count(distinct name_norm) from person_mention "
				+ "where o_id = ? and " + column + " = ?")) {
			pstmt.setInt(1, oId);
			pstmt.setString(2, value);
			ResultSet rs = pstmt.executeQuery();
			return rs.next() && rs.getInt(1) > MAX_SHARED;
		}
	}

	private void suggest(Connection sd, int oId, Mention m) throws SQLException {
		if(m.nameNorm == null || m.nameNorm.indexOf(' ') < 0 || m.nameNorm.length() < 5) {
			return;
		}
		// The best mention of each other person with a similar name
		LinkedHashMap<Integer, Object[]> best = new LinkedHashMap<>();
		try (PreparedStatement pstmt = sd.prepareStatement("select set_limit(?)")) {
			pstmt.setFloat(1, NAME_SIMILARITY);
			pstmt.executeQuery();
		}
		try (PreparedStatement pstmt = sd.prepareStatement("select id, person_id, dob, email_norm, "
				+ "similarity(name_norm, ?) as sim from person_mention "
				+ "where o_id = ? and person_id <> ? and name_norm % ? "
				+ "order by sim desc limit 50")) {
			pstmt.setString(1, m.nameNorm);
			pstmt.setInt(2, oId);
			pstmt.setInt(3, m.personId);
			pstmt.setString(4, m.nameNorm);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				String dob = rs.getString("dob");
				if(m.dob != null && dob != null && !m.dob.equals(dob)) {
					continue;		// Different people
				}
				float score = rs.getFloat("sim");
				if(m.dob != null && m.dob.equals(dob)) {
					score += 0.2f;
				}
				String email = rs.getString("email_norm");
				if(m.email != null && m.email.equals(email)) {
					score += 0.15f;
				}
				if(score < SUGGEST_SCORE) {
					continue;
				}
				int person = rs.getInt("person_id");
				Object[] b = best.get(person);
				if(b == null || (float) b[1] < score) {
					best.put(person, new Object[] {rs.getInt("id"), score});
				}
			}
		}
		ArrayList<Map.Entry<Integer, Object[]>> list = new ArrayList<>(best.entrySet());
		list.sort((a, b) -> Float.compare((float) b.getValue()[1], (float) a.getValue()[1]));
		int count = 0;
		for(Map.Entry<Integer, Object[]> e : list) {
			if(count >= SUGGEST_LIMIT) {
				break;
			}
			if(pairExists(sd, m.personId, e.getKey(), null)) {
				continue;
			}
			try (PreparedStatement pstmt = sd.prepareStatement("insert into person_match "
					+ "(o_id, mention_a, mention_b, score, status, created_at) values (?, ?, ?, ?, ?, now())")) {
				pstmt.setInt(1, oId);
				pstmt.setInt(2, m.id);
				pstmt.setInt(3, (int) e.getValue()[0]);
				pstmt.setFloat(4, Math.min(1f, (float) e.getValue()[1]));
				pstmt.setString(5, SUGGESTED);
				pstmt.executeUpdate();
			}
			count++;
		}
	}

	/*
	 * Whether two people have a match of the status, any status when null
	 */
	private boolean pairExists(Connection sd, int personA, int personB, String status) throws SQLException {
		String sql = "select count(*) from person_match pm "
				+ "join person_mention a on a.id = pm.mention_a "
				+ "join person_mention b on b.id = pm.mention_b "
				+ "where ((a.person_id = ? and b.person_id = ?) or (a.person_id = ? and b.person_id = ?)) "
				+ (status == null ? "" : "and pm.status = ? ");
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setInt(1, personA);
			pstmt.setInt(2, personB);
			pstmt.setInt(3, personB);
			pstmt.setInt(4, personA);
			if(status != null) {
				pstmt.setString(5, status);
			}
			ResultSet rs = pstmt.executeQuery();
			return rs.next() && rs.getInt(1) > 0;
		}
	}

	/*
	 * Two people become one, the lower id is kept
	 */
	private int merge(Connection sd, int a, int b) throws SQLException {
		int keep = Math.min(a, b);
		int gone = Math.max(a, b);
		try (PreparedStatement pstmt = sd.prepareStatement("update person_mention set person_id = ? where person_id = ?")) {
			pstmt.setInt(1, keep);
			pstmt.setInt(2, gone);
			pstmt.executeUpdate();
		}
		return keep;
	}

	private int nextPerson(Connection sd) throws SQLException {
		try (PreparedStatement pstmt = sd.prepareStatement("select nextval('person_seq')")) {
			ResultSet rs = pstmt.executeQuery();
			rs.next();
			return rs.getInt(1);
		}
	}

	/*
	 * --------------------------------------------------------------------------------------------------------
	 * Background index of existing records
	 * --------------------------------------------------------------------------------------------------------
	 */

	/*
	 * Index the next batch of cases of a bundle whose roles were set or changed.  Called by the background
	 * processing that applies submission events, so it shares its pace with them.
	 */
	public void processJobs(Connection sd, Connection cResults) {
		boolean locked = false;
		try {
			try (PreparedStatement pstmt = sd.prepareStatement("select pg_try_advisory_lock(?)")) {
				pstmt.setInt(1, LOCK);
				ResultSet rs = pstmt.executeQuery();
				locked = rs.next() && rs.getBoolean(1);
			}
			if(!locked) {
				return;
			}
			String group = null;
			int lastPrikey = 0;
			int total = 0;
			java.sql.Timestamp requested = null;
			try (PreparedStatement pstmt = sd.prepareStatement("select group_survey_ident, last_prikey, total_cases, "
					+ "requested_at from person_index_job where finished_at is null order by requested_at limit 1")) {
				ResultSet rs = pstmt.executeQuery();
				if(!rs.next()) {
					return;
				}
				group = rs.getString(1);
				lastPrikey = rs.getInt(2);
				total = rs.getInt(3);
				requested = rs.getTimestamp(4);
			}
			List<PersonRole> roles = getRoles(sd, group);
			String mainTable = GeneralUtilityMethods.getMainResultsTableSurveyIdent(sd, cResults, group);
			if(roles == null || roles.isEmpty() || mainTable == null
					|| !GeneralUtilityMethods.hasColumn(cResults, mainTable, "_thread")) {
				finishJob(sd, group, null, null);
				return;
			}
			String sIdent = liveSurvey(sd, group);
			if(total == 0 && lastPrikey == 0) {
				try (PreparedStatement pstmt = cResults.prepareStatement("select count(distinct _thread) from "
						+ mainTable + " where not _bad")) {
					ResultSet rs = pstmt.executeQuery();
					total = rs.next() ? rs.getInt(1) : 0;
				}
			}

			int n = 0;
			int last = lastPrikey;
			try (PreparedStatement pstmt = cResults.prepareStatement("select prikey, _thread from " + mainTable
					+ " where not _bad and prikey > ? order by prikey limit " + BATCH)) {
				pstmt.setInt(1, lastPrikey);
				ResultSet rs = pstmt.executeQuery();
				while(rs.next()) {
					n++;
					last = rs.getInt(1);
					String thread = rs.getString(2);
					if(thread == null) {
						continue;
					}
					try {
						indexCase(sd, cResults, group, sIdent, roles, thread);
					} catch (Exception e) {
						log.log(Level.SEVERE, "Person index of " + thread, e);
					}
				}
			}
			try (PreparedStatement pstmt = sd.prepareStatement("update person_index_job set last_prikey = ?, "
					+ "done_cases = done_cases + ?, total_cases = ? where group_survey_ident = ?")) {
				pstmt.setInt(1, last);
				pstmt.setInt(2, n);
				pstmt.setInt(3, total);
				pstmt.setString(4, group);
				pstmt.executeUpdate();
			}
			if(n < BATCH) {
				finishJob(sd, group, mainTable, requested);
			}
		} catch (Exception e) {
			log.log(Level.SEVERE, "Person index", e);
		} finally {
			if(locked) {
				try (PreparedStatement pstmt = sd.prepareStatement("select pg_advisory_unlock(?)")) {
					pstmt.setInt(1, LOCK);
					pstmt.executeQuery();
				} catch (SQLException e) {
					log.log(Level.SEVERE, "Person index unlock", e);
				}
			}
		}
	}

	/*
	 * Mentions the build did not reach belong to cases that are gone
	 */
	private void finishJob(Connection sd, String group, String mainTable, java.sql.Timestamp requested) throws SQLException {
		if(mainTable != null && requested != null) {
			try (PreparedStatement pstmt = sd.prepareStatement("delete from person_mention "
					+ "where group_survey_ident = ? and updated_at < ?")) {
				pstmt.setString(1, group);
				pstmt.setTimestamp(2, requested);
				pstmt.executeUpdate();
			}
		}
		try (PreparedStatement pstmt = sd.prepareStatement("update person_index_job set finished_at = now(), "
				+ "done_cases = greatest(done_cases, total_cases) where group_survey_ident = ?")) {
			pstmt.setString(1, group);
			pstmt.executeUpdate();
		}
	}

	/*
	 * --------------------------------------------------------------------------------------------------------
	 * Reading, for users who can see the cases
	 * --------------------------------------------------------------------------------------------------------
	 */

	/*
	 * The people mentioned in a case, identified by any version of its record
	 */
	public ArrayList<PersonMention> forCase(Connection sd, Connection cResults, int sId, String instanceId,
			String user, String tz) throws Exception {
		String group = GeneralUtilityMethods.getGroupSurveyIdent(sd, sId);
		String mainTable = GeneralUtilityMethods.getMainResultsTableSurveyIdent(sd, cResults, group);
		String thread = mainTable == null || instanceId == null ? null
				: GeneralUtilityMethods.getThread(cResults, mainTable, instanceId.trim());
		ArrayList<PersonMention> list = new ArrayList<>();
		if(thread == null) {
			return list;
		}
		ArrayList<Mention> mine = load(sd, "where main_table = ? and thread = ? order by id", mainTable, thread);
		if(mine.isEmpty()) {
			return list;
		}
		HashSet<Integer> persons = new HashSet<>();
		for(Mention m : mine) {
			persons.add(m.personId);
		}
		// The cases each person is in that the user can see
		ArrayList<Mention> all = loadPersons(sd, persons);
		int[] hidden = new int[1];
		ArrayList<PersonMention> visible = visible(sd, cResults, all, user, tz, hidden);
		HashMap<Integer, HashSet<String>> casesOf = new HashMap<>();
		for(PersonMention pm : visible) {
			casesOf.computeIfAbsent(pm.personId, k -> new HashSet<>()).add(pm.sId + "|" + pm.instanceid);
		}
		for(PersonMention pm : visible) {
			if(pm.instanceid != null && thread.equals(threadOf(all, pm))) {
				HashSet<String> cases = casesOf.get(pm.personId);
				pm.otherCases = cases == null ? 0 : cases.size() - 1;
				list.add(pm);
			}
		}
		return list;
	}

	private String threadOf(ArrayList<Mention> all, PersonMention pm) {
		for(Mention m : all) {
			if(m.id == pm.id) {
				return m.thread;
			}
		}
		return null;
	}

	/*
	 * People whose name, phone, id number or email match the search, or with suggestions to review when it is empty
	 */
	public ArrayList<PersonSearchResult> search(Connection sd, Connection cResults, int oId, String q, String user,
			String tz) throws Exception {
		q = q == null ? "" : q.trim();
		LinkedHashMap<Integer, Boolean> persons = new LinkedHashMap<>();
		if(q.isEmpty()) {
			try (PreparedStatement pstmt = sd.prepareStatement("select a.person_id, b.person_id from person_match pm "
					+ "join person_mention a on a.id = pm.mention_a join person_mention b on b.id = pm.mention_b "
					+ "where pm.o_id = ? and pm.status = ? and a.person_id <> b.person_id " + DOB_OK + ""
					+ "order by pm.score desc limit 200")) {
				pstmt.setInt(1, oId);
				pstmt.setString(2, SUGGESTED);
				ResultSet rs = pstmt.executeQuery();
				while(rs.next()) {
					persons.put(rs.getInt(1), true);
					persons.put(rs.getInt(2), true);
				}
			}
		} else {
			/*
			 * A name only when the query is mostly letters and long enough to mean something, so that an id
			 * number or phone does not also find every name containing its letters
			 */
			String name = normName(q);
			long digits = q.chars().filter(Character::isDigit).count();
			if(name != null && (name.replace(" ", "").length() < 3 || digits >= 4)) {
				name = null;
			}
			String phone = normPhone(q);
			String idn = normId(q);
			String email = normEmail(q);
			if(name == null && phone == null && idn == null && email == null) {
				return new ArrayList<>();
			}
			if(name != null) {
				try (PreparedStatement pstmt = sd.prepareStatement("select set_limit(?)")) {
					pstmt.setFloat(1, NAME_SIMILARITY);
					pstmt.executeQuery();
				}
			}
			StringBuilder sql = new StringBuilder("select person_id from person_mention where o_id = ? and (false ");
			if(name != null) {
				sql.append("or name_norm like ? escape '\\' or name_norm % ? ");
			}
			if(phone != null) {
				sql.append("or phone_norm = ? ");
			}
			if(idn != null) {
				sql.append("or id_norm = ? ");
			}
			if(email != null) {
				sql.append("or email_norm = ? ");
			}
			// Exact identifiers first, then by how close the name is
			sql.append(") group by person_id order by max(case when false ");
			if(phone != null) {
				sql.append("or phone_norm = ? ");
			}
			if(idn != null) {
				sql.append("or id_norm = ? ");
			}
			if(email != null) {
				sql.append("or email_norm = ? ");
			}
			sql.append("then 2 else ").append(name != null ? "similarity(name_norm, ?)" : "0").append(" end) desc limit 200");
			try (PreparedStatement pstmt = sd.prepareStatement(sql.toString())) {
				int idx = 1;
				pstmt.setInt(idx++, oId);
				if(name != null) {
					pstmt.setString(idx++, "%" + name.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%");
					pstmt.setString(idx++, name);
				}
				for(int pass = 0; pass < 2; pass++) {
					if(phone != null) {
						pstmt.setString(idx++, phone);
					}
					if(idn != null) {
						pstmt.setString(idx++, idn);
					}
					if(email != null) {
						pstmt.setString(idx++, email);
					}
				}
				if(name != null) {
					pstmt.setString(idx++, name);
				}
				ResultSet rs = pstmt.executeQuery();
				while(rs.next()) {
					persons.put(rs.getInt(1), false);
				}
			}
		}
		ArrayList<PersonSearchResult> results = new ArrayList<>();
		if(persons.isEmpty()) {
			return results;
		}
		HashSet<Integer> suggested = suggestedPeople(sd, oId, persons.keySet());
		ArrayList<PersonMention> visible = visible(sd, cResults, loadPersons(sd, persons.keySet()), user, tz, new int[1]);
		LinkedHashMap<Integer, PersonSearchResult> byPerson = new LinkedHashMap<>();
		HashMap<Integer, HashSet<String>> cases = new HashMap<>();
		HashMap<Integer, java.util.TreeSet<String>> roles = new HashMap<>();
		for(int p : persons.keySet()) {
			for(PersonMention pm : visible) {
				if(pm.personId != p) {
					continue;
				}
				PersonSearchResult r = byPerson.computeIfAbsent(p, k -> new PersonSearchResult());
				r.id = p;
				if(r.name == null && pm.name != null) {
					r.name = pm.name;
				}
				cases.computeIfAbsent(p, k -> new HashSet<>()).add(pm.sId + "|" + pm.instanceid);
				if(pm.role != null && !pm.role.isEmpty()) {
					roles.computeIfAbsent(p, k -> new java.util.TreeSet<>()).add(pm.role);
				}
			}
		}
		for(PersonSearchResult r : byPerson.values()) {
			r.cases = cases.get(r.id).size();
			r.roles = roles.containsKey(r.id) ? String.join(", ", roles.get(r.id)) : "";
			r.suggested = suggested.contains(r.id);
			if(r.name == null) {
				r.name = "";
			}
			results.add(r);
			if(results.size() >= SEARCH_PEOPLE) {
				break;
			}
		}
		return results;
	}

	/*
	 * A person: the cases the user can see them in, and suggestions that they are somebody the user can also see
	 */
	public Person getPerson(Connection sd, Connection cResults, int oId, int personId, String user, String tz)
			throws Exception {
		HashSet<Integer> ids = new HashSet<>();
		ids.add(personId);
		ArrayList<Mention> mentions = loadPersons(sd, ids);
		if(mentions.isEmpty() || orgOf(sd, mentions.get(0).id) != oId) {
			throw new ApplicationException(localisation.getString("pi_none"));
		}
		Person p = new Person();
		p.id = personId;
		int[] hidden = new int[1];
		p.mentions = visible(sd, cResults, mentions, user, tz, hidden);
		p.hidden = hidden[0];
		if(p.mentions.isEmpty()) {
			throw new ApplicationException(localisation.getString("pi_none"));
		}
		for(PersonMention pm : p.mentions) {
			if(pm.name != null) {
				p.name = pm.name;
				break;
			}
		}

		// Suggestions with people the user can see
		try (PreparedStatement pstmt = sd.prepareStatement("select pm.id, pm.score, a.person_id, b.person_id, "
				+ "to_char(timezone(?, pm.created_at), 'YYYY-MM-DD HH24:MI') "
				+ "from person_match pm join person_mention a on a.id = pm.mention_a "
				+ "join person_mention b on b.id = pm.mention_b "
				+ "where pm.status = ? and a.person_id <> b.person_id " + DOB_OK + "and (a.person_id = ? or b.person_id = ?) "
				+ "order by pm.score desc")) {
			pstmt.setString(1, tz);
			pstmt.setString(2, SUGGESTED);
			pstmt.setInt(3, personId);
			pstmt.setInt(4, personId);
			ResultSet rs = pstmt.executeQuery();
			HashSet<Integer> seen = new HashSet<>();
			while(rs.next()) {
				int a = rs.getInt(3);
				int b = rs.getInt(4);
				int other = a == personId ? b : a;
				if(!seen.add(other)) {
					continue;
				}
				HashSet<Integer> otherIds = new HashSet<>();
				otherIds.add(other);
				ArrayList<PersonMention> otherMentions = visible(sd, cResults, loadPersons(sd, otherIds), user, tz, new int[1]);
				if(otherMentions.isEmpty()) {
					continue;
				}
				String otherName = "";
				for(PersonMention om : otherMentions) {
					if(om.name != null) {
						otherName = om.name;
						break;
					}
				}
				PersonSuggestion s = new PersonSuggestion();
				s.id = rs.getInt(1);
				s.score = rs.getFloat(2);
				s.personA = personId;
				s.nameA = p.name;
				s.personB = other;
				s.nameB = otherName;
				s.mentionsB = otherMentions;
				s.created = rs.getString(5);
				p.suggestions.add(s);
			}
		}

		// The person's email as a contact of the campaign module
		for(Mention m : mentions) {
			if(m.email != null) {
				p.contactStatus = contactStatus(sd, oId, m.email);
				if(p.contactStatus != null) {
					String key = p.contactStatus.equals("unsubscribed") ? "c_unsubscribed"
							: p.contactStatus.equals("subscribed") ? "c_s2"
							: p.contactStatus.equals("pending") ? "c_pending" : "c_new";
					p.contactLabel = localisation.getString(key);
					break;
				}
			}
		}
		return p;
	}

	/*
	 * The name of a form of the same bundle as a survey, null if it is deleted or in another bundle
	 */
	private String[] formName(Connection sd, int sId, String sIdent, HashMap<Integer, String[]> cache) throws SQLException {
		if(cache.containsKey(sId)) {
			return cache.get(sId);
		}
		String[] out = null;
		try (PreparedStatement pstmt = sd.prepareStatement("select s.display_name from survey s, survey t "
				+ "where s.s_id = ? and not s.deleted and t.ident = ? and s.group_survey_ident = t.group_survey_ident")) {
			pstmt.setInt(1, sId);
			pstmt.setString(2, sIdent);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				out = new String[] {rs.getString(1)};
			}
		}
		cache.put(sId, out);
		return out;
	}

	/*
	 * The name of a person shown to a user who can see at least one of their cases, null otherwise
	 */
	public String visibleName(Connection sd, Connection cResults, int personId, String user, String tz) throws Exception {
		HashSet<Integer> ids = new HashSet<>();
		ids.add(personId);
		ArrayList<PersonMention> v = visible(sd, cResults, loadPersons(sd, ids), user, tz, new int[1]);
		for(PersonMention pm : v) {
			if(pm.name != null) {
				return pm.name;
			}
		}
		return v.isEmpty() ? null : "";
	}

	private String contactStatus(Connection sd, int oId, String email) throws SQLException {
		try (PreparedStatement pstmt = sd.prepareStatement("select unsubscribed, opted_in, opted_in_sent is not null "
				+ "from people where o_id = ? and lower(email) = ?")) {
			pstmt.setInt(1, oId);
			pstmt.setString(2, email);
			ResultSet rs = pstmt.executeQuery();
			if(!rs.next()) {
				return null;
			}
			if(rs.getBoolean(1)) {
				return "unsubscribed";
			} else if(rs.getBoolean(2)) {
				return "subscribed";
			} else if(rs.getBoolean(3)) {
				return "pending";
			}
			return "new";
		}
	}

	/*
	 * --------------------------------------------------------------------------------------------------------
	 * Decisions
	 * --------------------------------------------------------------------------------------------------------
	 */

	/*
	 * Confirm or reject a suggestion.  The user must be able to see both people.
	 */
	public void decide(Connection sd, Connection cResults, int oId, int matchId, boolean same, String user, String tz)
			throws Exception {
		int a;
		int b;
		try (PreparedStatement pstmt = sd.prepareStatement("select ma.person_id, mb.person_id from person_match pm "
				+ "join person_mention ma on ma.id = pm.mention_a join person_mention mb on mb.id = pm.mention_b "
				+ "where pm.id = ? and pm.o_id = ? and pm.status = ?")) {
			pstmt.setInt(1, matchId);
			pstmt.setInt(2, oId);
			pstmt.setString(3, SUGGESTED);
			ResultSet rs = pstmt.executeQuery();
			if(!rs.next()) {
				throw new ApplicationException(localisation.getString("pi_no_match"));
			}
			a = rs.getInt(1);
			b = rs.getInt(2);
		}
		if(visibleName(sd, cResults, a, user, tz) == null || visibleName(sd, cResults, b, user, tz) == null) {
			throw new ApplicationException(localisation.getString("pi_no_match"));
		}
		if(same && a != b) {
			if(pairExists(sd, a, b, REJECTED)) {
				throw new ApplicationException(localisation.getString("pi_rejected"));
			}
			merge(sd, a, b);
		}
		try (PreparedStatement pstmt = sd.prepareStatement("update person_match set status = ?, decided_by = ?, "
				+ "decided_at = now() where id = ?")) {
			pstmt.setString(1, same ? CONFIRMED : REJECTED);
			pstmt.setString(2, user);
			pstmt.setInt(3, matchId);
			pstmt.executeUpdate();
		}
	}

	/*
	 * Take a mention out of its person, as somebody else.  The two are not suggested or joined again.
	 */
	public int separate(Connection sd, Connection cResults, int oId, int mentionId, String user, String tz)
			throws Exception {
		ArrayList<Mention> ms = load(sd, "where id = ?", mentionId);
		if(ms.isEmpty() || orgOf(sd, mentionId) != oId) {
			throw new ApplicationException(localisation.getString("pi_none"));
		}
		Mention m = ms.get(0);
		ArrayList<PersonMention> v = visible(sd, cResults, ms, user, tz, new int[1]);
		if(v.isEmpty()) {
			throw new ApplicationException(localisation.getString("pi_none"));
		}
		// Another mention of the person, to record that they are not the same
		int other = 0;
		try (PreparedStatement pstmt = sd.prepareStatement("select id from person_mention where person_id = ? and id <> ? "
				+ "order by id limit 1")) {
			pstmt.setInt(1, m.personId);
			pstmt.setInt(2, m.id);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				other = rs.getInt(1);
			}
		}
		if(other == 0) {
			return m.personId;		// Already on their own
		}
		int person = nextPerson(sd);
		try (PreparedStatement pstmt = sd.prepareStatement("update person_mention set person_id = ? where id = ?")) {
			pstmt.setInt(1, person);
			pstmt.setInt(2, m.id);
			pstmt.executeUpdate();
		}
		try (PreparedStatement pstmt = sd.prepareStatement("insert into person_match "
				+ "(o_id, mention_a, mention_b, score, status, created_at, decided_by, decided_at) "
				+ "values (?, ?, ?, 0, ?, now(), ?, now())")) {
			pstmt.setInt(1, oId);
			pstmt.setInt(2, m.id);
			pstmt.setInt(3, other);
			pstmt.setString(4, REJECTED);
			pstmt.setString(5, user);
			pstmt.executeUpdate();
		}
		return person;
	}

	/*
	 * --------------------------------------------------------------------------------------------------------
	 * Issues
	 * --------------------------------------------------------------------------------------------------------
	 */

	/*
	 * Open suggestions in an organisation: match id, the two names, score
	 */
	public ArrayList<Object[]> getSuggestions(Connection sd, int oId, int limit) throws SQLException {
		ArrayList<Object[]> list = new ArrayList<>();
		try (PreparedStatement pstmt = sd.prepareStatement("select pm.id, a.person_id, a.name, b.person_id, b.name, "
				+ "pm.score, a.s_ident, a.main_table, a.thread, pm.created_at from person_match pm "
				+ "join person_mention a on a.id = pm.mention_a join person_mention b on b.id = pm.mention_b "
				+ "where pm.o_id = ? and pm.status = ? and a.person_id <> b.person_id " + DOB_OK + ""
				+ "order by pm.score desc limit ?")) {
			pstmt.setInt(1, oId);
			pstmt.setString(2, SUGGESTED);
			pstmt.setInt(3, limit);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				list.add(new Object[] {rs.getInt(1), rs.getInt(2), rs.getString(3), rs.getInt(4), rs.getString(5),
						rs.getFloat(6), rs.getString(7), rs.getTimestamp(10)});
			}
		}
		return list;
	}

	/*
	 * Phones and id numbers used by too many names to join people: column, how many names, a person with it
	 */
	public ArrayList<Object[]> getSharedValues(Connection sd, int oId, int limit) throws SQLException {
		ArrayList<Object[]> list = new ArrayList<>();
		for(String col : new String[] {"phone_norm", "id_norm"}) {
			try (PreparedStatement pstmt = sd.prepareStatement("select count(distinct name_norm), min(person_id) "
					+ "from person_mention where o_id = ? and " + col + " is not null group by " + col
					+ " having count(distinct name_norm) > ? order by 1 desc limit ?")) {
				pstmt.setInt(1, oId);
				pstmt.setInt(2, MAX_SHARED);
				pstmt.setInt(3, limit);
				ResultSet rs = pstmt.executeQuery();
				while(rs.next()) {
					list.add(new Object[] {col.equals("phone_norm") ? "phone" : "id", rs.getInt(1), rs.getInt(2)});
				}
			}
		}
		return list;
	}

	/*
	 * --------------------------------------------------------------------------------------------------------
	 * Data protection
	 * --------------------------------------------------------------------------------------------------------
	 */

	/*
	 * Mentions that hold the identifier, for a data subject access request: role, name, date of birth, phone,
	 * id number, email, survey name, thread
	 */
	public ArrayList<String[]> forDsar(Connection sd, int oId, String identifier) throws SQLException {
		ArrayList<String[]> rows = new ArrayList<>();
		if(identifier == null || identifier.trim().isEmpty()) {
			return rows;
		}
		String name = normName(identifier);
		try (PreparedStatement pstmt = sd.prepareStatement("select m.role, m.name, m.dob, m.phone_norm, m.id_norm, "
				+ "m.email_norm, s.display_name, m.thread from person_mention m "
				+ "left join survey s on s.ident = m.s_ident "
				+ "where m.o_id = ? and (m.name_norm = ? or m.phone_norm = ? or m.id_norm = ? or m.email_norm = ?) "
				+ "order by m.id")) {
			pstmt.setInt(1, oId);
			pstmt.setString(2, name);
			pstmt.setString(3, normPhone(identifier));
			pstmt.setString(4, normId(identifier));
			pstmt.setString(5, normEmail(identifier));
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				String[] r = new String[8];
				for(int i = 0; i < 8; i++) {
					r[i] = rs.getString(i + 1);
				}
				rows.add(r);
			}
		}
		return rows;
	}

	/*
	 * Remove the mentions of cases that are redacted or disposed of
	 */
	public void deleteForThreads(Connection sd, String mainTable, Collection<String> threads) throws SQLException {
		if(mainTable == null || threads == null || threads.isEmpty()) {
			return;
		}
		try (PreparedStatement pstmt = sd.prepareStatement("delete from person_mention "
				+ "where (main_table = ? or table_name = ?) and thread = any(?)")) {
			pstmt.setString(1, mainTable);
			pstmt.setString(2, mainTable);
			pstmt.setArray(3, sd.createArrayOf("text", threads.toArray()));
			pstmt.executeUpdate();
		}
	}

	/*
	 * Remove the mentions read from tables that are erased
	 */
	public void deleteForTables(Connection sd, Collection<String> tables) throws SQLException {
		if(tables == null || tables.isEmpty()) {
			return;
		}
		try (PreparedStatement pstmt = sd.prepareStatement("delete from person_mention "
				+ "where main_table = any(?) or table_name = any(?)")) {
			java.sql.Array arr = sd.createArrayOf("text", tables.toArray());
			pstmt.setArray(1, arr);
			pstmt.setArray(2, arr);
			pstmt.executeUpdate();
		}
	}

	public void deleteForOrganisation(Connection sd, int oId) throws SQLException {
		try (PreparedStatement pstmt = sd.prepareStatement("delete from person_mention where o_id = ?")) {
			pstmt.setInt(1, oId);
			pstmt.executeUpdate();
		}
		try (PreparedStatement pstmt = sd.prepareStatement("delete from person_match where o_id = ?")) {
			pstmt.setInt(1, oId);
			pstmt.executeUpdate();
		}
		try (PreparedStatement pstmt = sd.prepareStatement("delete from person_index_job where o_id = ?")) {
			pstmt.setInt(1, oId);
			pstmt.executeUpdate();
		}
	}

	/*
	 * --------------------------------------------------------------------------------------------------------
	 * Helpers
	 * --------------------------------------------------------------------------------------------------------
	 */

	/*
	 * A suggestion is not shown once the two people have different dates of birth, as they can when one of them was
	 * joined to somebody else after it was made.  a and b are the two mentions.
	 */
	private static final String DOB_OK = "and not exists (select 1 from person_mention x join person_mention y "
			+ "on x.dob <> y.dob where x.person_id = a.person_id and y.person_id = b.person_id) ";

	private static final String SELECT_MENTION = "select id, person_id, s_ident, main_table, table_name, thread, "
			+ "role_key, row_key, role, name, name_norm, dob, phone_norm, id_norm, email_norm from person_mention ";

	private Mention readMention(ResultSet rs) throws SQLException {
		Mention m = new Mention();
		m.id = rs.getInt("id");
		m.personId = rs.getInt("person_id");
		m.sIdent = rs.getString("s_ident");
		m.mainTable = rs.getString("main_table");
		m.table = rs.getString("table_name");
		m.thread = rs.getString("thread");
		m.roleKey = rs.getString("role_key");
		m.rowKey = rs.getString("row_key");
		m.role = rs.getString("role");
		m.name = rs.getString("name");
		m.nameNorm = rs.getString("name_norm");
		m.dob = rs.getString("dob");
		m.phone = rs.getString("phone_norm");
		m.idNumber = rs.getString("id_norm");
		m.email = rs.getString("email_norm");
		return m;
	}

	private ArrayList<Mention> load(Connection sd, String where, Object... params) throws SQLException {
		ArrayList<Mention> list = new ArrayList<>();
		try (PreparedStatement pstmt = sd.prepareStatement(SELECT_MENTION + where)) {
			for(int i = 0; i < params.length; i++) {
				if(params[i] instanceof Integer) {
					pstmt.setInt(i + 1, (Integer) params[i]);
				} else {
					pstmt.setString(i + 1, (String) params[i]);
				}
			}
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				list.add(readMention(rs));
			}
		}
		return list;
	}

	private ArrayList<Mention> loadPersons(Connection sd, Collection<Integer> persons) throws SQLException {
		ArrayList<Mention> list = new ArrayList<>();
		if(persons.isEmpty()) {
			return list;
		}
		try (PreparedStatement pstmt = sd.prepareStatement(SELECT_MENTION + "where person_id = any(?) order by id")) {
			pstmt.setArray(1, sd.createArrayOf("integer", persons.toArray()));
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				list.add(readMention(rs));
			}
		}
		return list;
	}

	private int orgOf(Connection sd, int mentionId) throws SQLException {
		try (PreparedStatement pstmt = sd.prepareStatement("select o_id from person_mention where id = ?")) {
			pstmt.setInt(1, mentionId);
			ResultSet rs = pstmt.executeQuery();
			return rs.next() ? rs.getInt(1) : -1;
		}
	}

	private HashSet<Integer> suggestedPeople(Connection sd, int oId, Collection<Integer> persons) throws SQLException {
		HashSet<Integer> set = new HashSet<>();
		try (PreparedStatement pstmt = sd.prepareStatement("select a.person_id, b.person_id from person_match pm "
				+ "join person_mention a on a.id = pm.mention_a join person_mention b on b.id = pm.mention_b "
				+ "where pm.o_id = ? and pm.status = ? and a.person_id <> b.person_id " + DOB_OK + ""
				+ "and (a.person_id = any(?) or b.person_id = any(?))")) {
			java.sql.Array arr = sd.createArrayOf("integer", persons.toArray());
			pstmt.setInt(1, oId);
			pstmt.setString(2, SUGGESTED);
			pstmt.setArray(3, arr);
			pstmt.setArray(4, arr);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				set.add(rs.getInt(1));
				set.add(rs.getInt(2));
			}
		}
		return set;
	}

	/*
	 * The mentions in cases the user can see: the survey in one of their projects and allowed by its roles, and
	 * the case's current record allowed by their row filters.  One query for each survey and table, not for each
	 * mention.  The others are counted.
	 */
	private ArrayList<PersonMention> visible(Connection sd, Connection cResults, List<Mention> mentions, String user,
			String tz, int[] hidden) throws Exception {
		ArrayList<PersonMention> list = new ArrayList<>();
		boolean superUser = GeneralUtilityMethods.isSuperUser(sd, user);
		RoleManager rm = new RoleManager(localisation);
		HashMap<Integer, String[]> formNames = new HashMap<>();

		// Group by survey and table
		LinkedHashMap<String, ArrayList<Mention>> groups = new LinkedHashMap<>();
		for(Mention m : mentions) {
			groups.computeIfAbsent(m.sIdent + "|" + m.mainTable, k -> new ArrayList<>()).add(m);
		}
		for(ArrayList<Mention> ms : groups.values()) {
			String sIdent = ms.get(0).sIdent;
			String mainTable = ms.get(0).mainTable;
			if(sIdent == null || mainTable == null || !canSeeSurvey(sd, user, sIdent, superUser)
					|| !GeneralUtilityMethods.tableExists(cResults, mainTable)) {
				hidden[0] += ms.size();
				continue;
			}
			HashSet<String> threads = new HashSet<>();
			for(Mention m : ms) {
				threads.add(m.thread);
			}
			HashMap<String, Rec> recs = readRecords(cResults, mainTable, threads);
			ArrayList<String> ids = new ArrayList<>();
			for(Rec r : recs.values()) {
				if(!r.deleted) {
					ids.add(r.instanceid);
				}
			}
			HashSet<String> ok = ids.isEmpty() ? new HashSet<>()
					: rm.filterAccessibleRecords(sd, cResults, sIdent, mainTable, ids, user, tz);
			int sId = GeneralUtilityMethods.getSurveyIdFromIdentOrId(sd, sIdent);
			String surveyName = GeneralUtilityMethods.getSurveyNameFromIdent(sd, sIdent);
			for(Mention m : ms) {
				Rec r = recs.get(m.thread);
				if(r == null || r.deleted || !ok.contains(r.instanceid)) {
					hidden[0]++;
					continue;
				}
				PersonMention pm = new PersonMention();
				pm.id = m.id;
				pm.personId = m.personId;
				pm.role = m.role;
				pm.name = m.name;
				pm.dob = m.dob;
				pm.phone = m.phone;
				pm.idNumber = m.idNumber;
				pm.email = m.email;
				// The form the case was started with, when it is still there, as a bundle shares one table
				String[] own = r.sId > 0 && r.sId != sId ? formName(sd, r.sId, sIdent, formNames) : null;
				pm.sId = own != null ? r.sId : sId;
				pm.surveyName = own != null ? own[0] : surveyName;
				pm.instanceid = r.instanceid;
				pm.prikey = r.prikey;
				pm.key = r.key;
				pm.closed = r.closed;
				list.add(pm);
			}
		}
		return list;
	}

	/*
	 * The current record of each case, or its last version when it is deleted
	 */
	private HashMap<String, Rec> readRecords(Connection cResults, String table, Collection<String> threads)
			throws SQLException {
		HashMap<String, Rec> recs = new HashMap<>();
		boolean hasKey = GeneralUtilityMethods.hasColumn(cResults, table, "_hrk");
		boolean hasCase = GeneralUtilityMethods.hasColumn(cResults, table, "_case_closed");
		boolean hasSurvey = GeneralUtilityMethods.hasColumn(cResults, table, "_s_id");
		String sql = "select distinct on (_thread) _thread, instanceid, prikey, _bad, "
				+ (hasKey ? "_hrk" : "null") + " as hrk, "
				+ (hasCase ? "_case_closed is not null" : "false") + " as closed, "
				+ (hasSurvey ? "first_value(_s_id) over (partition by _thread order by prikey)" : "0") + " as s_id "
				+ "from " + table + " where _thread = any(?) "
				+ "order by _thread, _bad, prikey desc";
		try (PreparedStatement pstmt = cResults.prepareStatement(sql)) {
			pstmt.setArray(1, cResults.createArrayOf("text", threads.toArray()));
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				Rec r = new Rec();
				r.instanceid = rs.getString("instanceid");
				r.prikey = rs.getInt("prikey");
				r.deleted = rs.getBoolean("_bad");
				r.key = rs.getString("hrk");
				r.closed = rs.getBoolean("closed");
				r.sId = rs.getInt("s_id");
				recs.put(rs.getString("_thread"), r);
			}
		}
		return recs;
	}

	private boolean canSeeSurvey(Connection sd, String user, String sIdent, boolean superUser) throws SQLException {
		StringBuilder sql = new StringBuilder("select count(*) from survey s, users u, user_project up "
				+ "where u.id = up.u_id and s.p_id = up.p_id and s.ident = ? and u.ident = ? and not s.deleted ");
		if(!superUser) {
			sql.append(GeneralUtilityMethods.getSurveyRBAC());
		}
		try (PreparedStatement pstmt = sd.prepareStatement(sql.toString())) {
			pstmt.setString(1, sIdent);
			pstmt.setString(2, user);
			if(!superUser) {
				pstmt.setString(3, user);
			}
			ResultSet rs = pstmt.executeQuery();
			return rs.next() && rs.getInt(1) > 0;
		}
	}

	private List<PersonRole> getRoles(Connection sd, String group) throws SQLException {
		CMS cms = new CaseManager(localisation).getCaseManagementSettings(sd, group);
		return cms == null || cms.settings == null ? null : cms.settings.personRoles;
	}

	/*
	 * A survey of the bundle that is not deleted, the bundle's own when it can be
	 */
	private String liveSurvey(Connection sd, String group) throws SQLException {
		try (PreparedStatement pstmt = sd.prepareStatement("select ident from survey where group_survey_ident = ? "
				+ "and not deleted order by (ident = group_survey_ident) desc, s_id limit 1")) {
			pstmt.setString(1, group);
			ResultSet rs = pstmt.executeQuery();
			return rs.next() ? rs.getString(1) : group;
		}
	}

	private boolean isPiiQuestion(Connection sd, String group, String form, String column) throws SQLException {
		return questionCount(sd, group, form, column, true) > 0;
	}

	private boolean isQuestion(Connection sd, String group, String form, String column) throws SQLException {
		return questionCount(sd, group, form, column, false) > 0;
	}

	private int questionCount(Connection sd, String group, String form, String column, boolean pii) throws SQLException {
		try (PreparedStatement pstmt = sd.prepareStatement("select count(*) from question q "
				+ "join form f on f.f_id = q.f_id join survey s on s.s_id = f.s_id "
				+ "where s.group_survey_ident = ? and not s.deleted and not q.soft_deleted "
				+ "and (f.name = ? or (? = 'main' and f.parentform = 0)) and q.column_name = ? "
				+ (pii ? "and q.pii is not null and q.pii != '' " : ""))) {
			pstmt.setString(1, group);
			pstmt.setString(2, form);
			pstmt.setString(3, form);
			pstmt.setString(4, column);
			ResultSet rs = pstmt.executeQuery();
			return rs.next() ? rs.getInt(1) : 0;
		}
	}

	private void insert(Connection sd, int oId, String group, Mention m) throws SQLException {
		try (PreparedStatement pstmt = sd.prepareStatement("insert into person_mention "
				+ "(o_id, person_id, group_survey_ident, s_ident, main_table, table_name, thread, role_key, row_key, "
				+ "role, name, name_norm, dob, phone_norm, id_norm, email_norm, updated_at) "
				+ "values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, clock_timestamp()) returning id")) {
			pstmt.setInt(1, oId);
			pstmt.setInt(2, m.personId);
			pstmt.setString(3, group);
			pstmt.setString(4, m.sIdent);
			pstmt.setString(5, m.mainTable);
			pstmt.setString(6, m.table);
			pstmt.setString(7, m.thread);
			pstmt.setString(8, m.roleKey);
			pstmt.setString(9, m.rowKey);
			pstmt.setString(10, m.role);
			pstmt.setString(11, m.name);
			pstmt.setString(12, m.nameNorm);
			pstmt.setString(13, m.dob);
			pstmt.setString(14, m.phone);
			pstmt.setString(15, m.idNumber);
			pstmt.setString(16, m.email);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				m.id = rs.getInt(1);
			}
		}
	}

	private void update(Connection sd, Mention m) throws SQLException {
		try (PreparedStatement pstmt = sd.prepareStatement("update person_mention set s_ident = ?, role = ?, name = ?, "
				+ "name_norm = ?, dob = ?, phone_norm = ?, id_norm = ?, email_norm = ?, updated_at = clock_timestamp() "
				+ "where id = ?")) {
			pstmt.setString(1, m.sIdent);
			pstmt.setString(2, m.role);
			pstmt.setString(3, m.name);
			pstmt.setString(4, m.nameNorm);
			pstmt.setString(5, m.dob);
			pstmt.setString(6, m.phone);
			pstmt.setString(7, m.idNumber);
			pstmt.setString(8, m.email);
			pstmt.setInt(9, m.id);
			pstmt.executeUpdate();
		}
	}

	private String label(PersonRole r) {
		return r.name != null ? r.name : (r.roleQuestion == null ? "" : r.roleQuestion);
	}

	private static boolean notEmpty(String s) {
		return s != null && !s.trim().isEmpty();
	}

	private static boolean eq(String a, String b) {
		return a == null ? b == null : a.equals(b);
	}

	/*
	 * A value as entered, without redacted or empty answers
	 */
	static String clean(String s) {
		if(s == null) {
			return null;
		}
		s = s.trim().replaceAll("\\s+", " ");
		if(s.isEmpty() || s.contains("[REDACTED]")) {
			return null;
		}
		return s.length() > 200 ? s.substring(0, 200) : s;
	}

	/*
	 * Lower case letters without accents, separated by single spaces.  Placeholders are not names.
	 */
	public static String normName(String s) {
		s = clean(s);
		if(s == null) {
			return null;
		}
		s = Normalizer.normalize(s, Normalizer.Form.NFD).replaceAll("\\p{M}", "").toLowerCase();
		s = s.replaceAll("[^\\p{L}]+", " ").trim();
		if(s.length() < 2 || NOT_NAMES.contains(s)) {
			return null;
		}
		return s;
	}

	/*
	 * The last 9 digits, so a number written with or without the country code is the same
	 */
	public static String normPhone(String s) {
		s = clean(s);
		if(s == null) {
			return null;
		}
		String digits = s.replaceAll("[^0-9]", "");
		if(digits.length() < 7 || digits.chars().distinct().count() == 1) {
			return null;
		}
		return digits.length() > 9 ? digits.substring(digits.length() - 9) : digits;
	}

	public static String normId(String s) {
		s = clean(s);
		if(s == null) {
			return null;
		}
		s = s.toUpperCase().replaceAll("[^\\p{L}\\p{N}]", "");
		if(s.length() < 4 || s.chars().distinct().count() == 1) {
			return null;
		}
		return s;
	}

	public static String normEmail(String s) {
		s = clean(s);
		if(s == null) {
			return null;
		}
		s = s.toLowerCase();
		return s.matches("[^@\\s]+@[^@\\s]+\\.[^@\\s]+") ? s : null;
	}

	public static String normDob(String s) {
		s = clean(s);
		if(s == null || s.length() < 10) {
			return null;
		}
		s = s.substring(0, 10);
		return s.matches("\\d{4}-\\d{2}-\\d{2}") ? s : null;
	}
}
